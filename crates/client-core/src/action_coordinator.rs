//! Constructing and dispatching validated session actions.
//!
//! Preparation happens against a resolved [`OperationTarget`], which the
//! coordinator derives from the owning server's catalog. Dispatch consumes the
//! prepared value, so the captured target and the operation identity cannot be
//! swapped for another session between validation and the network call.
//!
//! The prepared values are deliberately small and non-generic: they carry only
//! the wire request, its authority and the exact target.

use std::future::Future;
use std::time::Duration;

use harness_api::FormAnswer;
use harness_api::ModelRef;
use harness_api::PermissionReply;
use harness_api::PromptDraft;
use identity::OperationTarget;
use identity::SessionKey;
use interactions::FormKey;
use interactions::PermissionKey;
use runtime::InteractionReplyOutcome;
use runtime::ServerCommand;
use runtime::ServerHandle;
use runtime::SideQuestionOutcome;
use runtime::SubmissionOutcome;

use crate::composer_action::ComposerAction;
use crate::draft_coordinator::DraftCoordinator;
use crate::operation::OperationId;
use crate::operation::OperationKind;
use crate::operation::OperationOutcome;
use std::fmt;

/// Issues monotonic operation identities.
#[derive(Debug, Default)]
pub struct ActionCoordinator {
    issued: u64,
}

impl ActionCoordinator {
    /// Creates a coordinator at the initial identity.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Issues one identity.
    ///
    /// # Panics
    ///
    /// Panics when the identity space is exhausted. Issuing at the
    /// ceiling would reissue `u64::MAX` forever and later operations
    /// would share an identity, so the duplicate guard would refuse
    /// their prompts; exhaustion needs one user action per value in
    /// the whole `u64` range and is a programming error, not a runtime
    /// condition callers can recover from.
    pub fn issue(&mut self) -> OperationId {
        self.issued = self
            .issued
            .checked_add(1)
            .expect("operation identity exhausted at the u64 ceiling");
        OperationId::new(self.issued)
    }
}

/// A validated prompt ready to dispatch.
///
/// Dropping a preparation leaves admission unchanged. Once dispatch begins,
/// its outcome must be settled even if the visible conversation changes.
#[must_use]
pub struct PreparedPrompt<'client, D> {
    operation: OperationId,
    session: SessionKey,
    target: OperationTarget,
    action: ComposerAction,
    prompt: PromptDraft,
    handle: ServerHandle,
    draft: D,
    drafts: &'client mut DraftCoordinator<D>,
}

impl<'client, D> fmt::Debug for PreparedPrompt<'client, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedPrompt").finish_non_exhaustive()
    }
}

impl<'client, D> PreparedPrompt<'client, D> {
    pub(crate) fn new(
        operation: OperationId,
        session: SessionKey,
        target: OperationTarget,
        action: ComposerAction,
        prompt: PromptDraft,
        handle: ServerHandle,
        recovery: (D, &'client mut DraftCoordinator<D>),
    ) -> Self {
        Self {
            operation,
            session,
            target,
            action,
            prompt,
            handle,
            draft: recovery.0,
            drafts: recovery.1,
        }
    }

    /// The identity assigned before dispatch.
    #[must_use]
    pub const fn operation(&self) -> OperationId {
        self.operation
    }

    /// The session the prompt was captured against.
    #[must_use]
    pub const fn session(&self) -> &SessionKey {
        &self.session
    }

    /// The composer decision that produced the delivery.
    #[must_use]
    pub const fn action(&self) -> ComposerAction {
        self.action
    }

    /// The exact target that will be sent.
    #[must_use]
    pub const fn target(&self) -> &OperationTarget {
        &self.target
    }

    /// Registers the draft and returns the dispatch future with its origin identity.
    ///
    /// Poll the returned future to completion and settle its result with the
    /// coordinator. The future owns the request and can run on another task.
    /// Dropping it early leaves the draft for
    /// [`crate::ClientCoordinator::retire_dropped`].
    ///
    /// # Panics
    ///
    /// Panics only if the operation identity is reused, which the coordinator counter prevents.
    pub fn dispatch(
        self,
    ) -> impl Future<Output = OperationOutcome<SubmissionOutcome>> + Send + use<D> {
        // Identities come from this coordinator's own counter, so a
        // duplicate here would mean the counter itself was reused.
        let _registered = self
            .drafts
            .begin_submission(self.operation, self.session.clone(), self.draft)
            .expect(
                "operation identities are unique: a duplicate means the issuing                  coordinator reused its counter, so settlement would have no                  pending submission to retire",
            );
        // Created outside the future so that dropping it unpolled is reported.
        let mut guard = self.drafts.guard(self.operation);
        let Self {
            operation,
            session,
            target,
            prompt,
            handle,
            ..
        } = self;
        async move {
            guard.sending();
            let result = handle.submit_prompt(target, prompt).await;
            guard.completed();
            OperationOutcome::new(operation, OperationKind::Prompt, Some(session), result)
        }
    }
}

/// A validated interrupt ready to dispatch.
#[must_use]
pub struct PreparedInterrupt {
    operation: OperationId,
    session: SessionKey,
    target: OperationTarget,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedInterrupt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedInterrupt").finish_non_exhaustive()
    }
}

impl PreparedInterrupt {
    pub(crate) fn new(
        operation: OperationId,
        session: SessionKey,
        target: OperationTarget,
        handle: ServerHandle,
    ) -> Self {
        Self {
            operation,
            session,
            target,
            handle,
        }
    }

    /// The identity assigned before dispatch.
    #[must_use]
    pub const fn operation(&self) -> OperationId {
        self.operation
    }

    /// The session the interrupt was captured against.
    #[must_use]
    pub const fn session(&self) -> &SessionKey {
        &self.session
    }

    /// Sends the interrupt.
    pub async fn dispatch(self) -> OperationOutcome<()> {
        let result = self
            .handle
            .send(ServerCommand::Interrupt {
                target: self.target,
            })
            .await;
        OperationOutcome::new(
            self.operation,
            OperationKind::Interrupt,
            Some(self.session),
            result,
        )
    }
}

/// A validated transient side question ready to dispatch.
#[must_use]
pub struct PreparedSideQuestion {
    operation: OperationId,
    session: SessionKey,
    target: OperationTarget,
    question: String,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedSideQuestion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedSideQuestion")
            .finish_non_exhaustive()
    }
}

impl PreparedSideQuestion {
    pub(crate) fn new(
        operation: OperationId,
        session: SessionKey,
        target: OperationTarget,
        question: String,
        handle: ServerHandle,
    ) -> Self {
        Self {
            operation,
            session,
            target,
            question,
            handle,
        }
    }

    /// The identity assigned before dispatch.
    #[must_use]
    pub const fn operation(&self) -> OperationId {
        self.operation
    }

    /// The session whose context answers the question.
    #[must_use]
    pub const fn session(&self) -> &SessionKey {
        &self.session
    }

    /// The exact question captured before dispatch.
    #[must_use]
    pub fn question(&self) -> &str {
        &self.question
    }

    /// Sends the question without admitting a turn.
    pub async fn dispatch(self) -> OperationOutcome<SideQuestionOutcome> {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let sent = self
            .handle
            .send(ServerCommand::SideQuestion {
                target: self.target,
                question: self.question,
                completion: sender,
            })
            .await;
        let result = match sent {
            Ok(()) => await_side_question(receiver, SIDE_QUESTION_TIMEOUT).await,
            Err(error) => Err(error),
        };
        OperationOutcome::new(
            self.operation,
            OperationKind::SideQuestion,
            Some(self.session),
            result,
        )
    }
}

/// How long a side-question dispatch waits for the supervisor's answer.
///
/// The transport bounds one generation request at 30s; this bound gives the
/// supervisor's queueing and completion path the same again before the
/// dispatch is given up as stopped, instead of hanging forever on a sender
/// a wedged supervisor never completes or drops.
const SIDE_QUESTION_TIMEOUT: Duration = Duration::from_secs(60);

async fn await_side_question(
    receiver: tokio::sync::oneshot::Receiver<SideQuestionOutcome>,
    bound: Duration,
) -> Result<SideQuestionOutcome, runtime::RuntimeError> {
    match tokio::time::timeout(bound, receiver).await {
        Ok(Ok(outcome)) => Ok(outcome),
        Ok(Err(_)) | Err(_) => Err(runtime::RuntimeError::SupervisorStopped),
    }
}

/// A validated permission reply ready to dispatch.
#[must_use]
pub struct PreparedPermissionReply {
    operation: OperationId,
    session: SessionKey,
    key: PermissionKey,
    target: OperationTarget,
    reply: PermissionReply,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedPermissionReply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedPermissionReply")
            .finish_non_exhaustive()
    }
}

impl PreparedPermissionReply {
    pub(crate) fn new(
        operation: OperationId,
        session: SessionKey,
        key: PermissionKey,
        target: OperationTarget,
        reply: PermissionReply,
        handle: ServerHandle,
    ) -> Self {
        Self {
            operation,
            session,
            key,
            target,
            reply,
            handle,
        }
    }

    /// The identity assigned before dispatch.
    #[must_use]
    pub const fn operation(&self) -> OperationId {
        self.operation
    }

    /// The session the reply was captured against.
    #[must_use]
    pub const fn session(&self) -> &SessionKey {
        &self.session
    }

    /// Sends the reply.
    pub async fn dispatch(self) -> OperationOutcome<InteractionReplyOutcome> {
        let result = self
            .handle
            .reply_permission(self.key, self.target, self.reply)
            .await;
        OperationOutcome::new(
            self.operation,
            OperationKind::PermissionReply,
            Some(self.session),
            result,
        )
    }
}

/// A validated form reply ready to dispatch.
#[must_use]
pub struct PreparedFormReply {
    operation: OperationId,
    session: SessionKey,
    key: FormKey,
    target: OperationTarget,
    answer: FormAnswer,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedFormReply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedFormReply").finish_non_exhaustive()
    }
}

impl PreparedFormReply {
    pub(crate) fn new(
        operation: OperationId,
        session: SessionKey,
        key: FormKey,
        target: OperationTarget,
        answer: FormAnswer,
        handle: ServerHandle,
    ) -> Self {
        Self {
            operation,
            session,
            key,
            target,
            answer,
            handle,
        }
    }

    /// The identity assigned before dispatch.
    #[must_use]
    pub const fn operation(&self) -> OperationId {
        self.operation
    }

    /// The session the reply was captured against.
    #[must_use]
    pub const fn session(&self) -> &SessionKey {
        &self.session
    }

    /// Sends the answer.
    pub async fn dispatch(self) -> OperationOutcome<InteractionReplyOutcome> {
        let result = self
            .handle
            .reply_form(self.key, self.target, self.answer)
            .await;
        OperationOutcome::new(
            self.operation,
            OperationKind::FormReply,
            Some(self.session),
            result,
        )
    }
}

/// A validated location-form answer ready to dispatch.
#[must_use]
pub struct PreparedLocationFormReply {
    operation: OperationId,
    key: interactions::LocationFormKey,
    target: identity::LocationTarget,
    answer: FormAnswer,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedLocationFormReply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedLocationFormReply")
            .finish_non_exhaustive()
    }
}

impl PreparedLocationFormReply {
    pub(crate) fn new(
        operation: OperationId,
        key: interactions::LocationFormKey,
        target: identity::LocationTarget,
        answer: FormAnswer,
        handle: ServerHandle,
    ) -> Self {
        Self {
            operation,
            key,
            target,
            answer,
            handle,
        }
    }

    /// The identity assigned before dispatch.
    #[must_use]
    pub const fn operation(&self) -> OperationId {
        self.operation
    }

    /// Sends the answer.
    pub async fn dispatch(self) -> OperationOutcome<InteractionReplyOutcome> {
        let result = self
            .handle
            .reply_location_form(self.key, self.target, self.answer)
            .await;
        OperationOutcome::new(
            self.operation,
            OperationKind::LocationFormReply,
            None,
            result,
        )
    }
}

/// A validated location-form cancellation ready to dispatch.
#[must_use]
pub struct PreparedLocationFormCancel {
    operation: OperationId,
    key: interactions::LocationFormKey,
    target: identity::LocationTarget,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedLocationFormCancel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedLocationFormCancel")
            .finish_non_exhaustive()
    }
}

impl PreparedLocationFormCancel {
    pub(crate) fn new(
        operation: OperationId,
        key: interactions::LocationFormKey,
        target: identity::LocationTarget,
        handle: ServerHandle,
    ) -> Self {
        Self {
            operation,
            key,
            target,
            handle,
        }
    }

    /// The identity assigned before dispatch.
    #[must_use]
    pub const fn operation(&self) -> OperationId {
        self.operation
    }

    /// Sends the cancellation.
    pub async fn dispatch(self) -> OperationOutcome<InteractionReplyOutcome> {
        let result = self
            .handle
            .cancel_location_form(self.key, self.target)
            .await;
        OperationOutcome::new(
            self.operation,
            OperationKind::LocationFormCancel,
            None,
            result,
        )
    }
}

/// A validated session-form cancellation ready to dispatch.
#[must_use]
pub struct PreparedFormCancel {
    operation: OperationId,
    session: SessionKey,
    key: FormKey,
    target: OperationTarget,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedFormCancel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedFormCancel").finish_non_exhaustive()
    }
}

impl PreparedFormCancel {
    pub(crate) fn new(
        operation: OperationId,
        session: SessionKey,
        key: FormKey,
        target: OperationTarget,
        handle: ServerHandle,
    ) -> Self {
        Self {
            operation,
            session,
            key,
            target,
            handle,
        }
    }

    /// The identity assigned before dispatch.
    #[must_use]
    pub const fn operation(&self) -> OperationId {
        self.operation
    }

    /// Sends the cancellation.
    pub async fn dispatch(self) -> OperationOutcome<InteractionReplyOutcome> {
        let result = self.handle.cancel_form(self.key, self.target).await;
        OperationOutcome::new(
            self.operation,
            OperationKind::FormCancel,
            Some(self.session),
            result,
        )
    }
}

/// A validated model switch ready to dispatch.
#[must_use]
pub struct PreparedModelSwitch {
    operation: OperationId,
    session: SessionKey,
    target: OperationTarget,
    model: ModelRef,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedModelSwitch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedModelSwitch")
            .finish_non_exhaustive()
    }
}

impl PreparedModelSwitch {
    pub(crate) fn new(
        operation: OperationId,
        session: SessionKey,
        target: OperationTarget,
        model: ModelRef,
        handle: ServerHandle,
    ) -> Self {
        Self {
            operation,
            session,
            target,
            model,
            handle,
        }
    }

    /// The identity assigned before dispatch.
    #[must_use]
    pub const fn operation(&self) -> OperationId {
        self.operation
    }

    /// The session the switch was captured against.
    #[must_use]
    pub const fn session(&self) -> &SessionKey {
        &self.session
    }

    /// Sends the switch.
    pub async fn dispatch(self) -> OperationOutcome<Result<(), String>> {
        let result = self.handle.switch_model(self.target, self.model).await;
        OperationOutcome::new(
            self.operation,
            OperationKind::ModelSwitch,
            Some(self.session),
            result,
        )
    }
}

/// A validated typed session change (file undo or redo, or the permission
/// mode) ready to dispatch.
#[must_use]
pub struct PreparedSessionAction {
    operation: OperationId,
    session: SessionKey,
    target: OperationTarget,
    action: runtime::SessionAction,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedSessionAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedSessionAction")
            .finish_non_exhaustive()
    }
}

impl PreparedSessionAction {
    /// Captures a validated session change.
    pub fn new(
        operation: OperationId,
        session: SessionKey,
        target: OperationTarget,
        action: runtime::SessionAction,
        handle: ServerHandle,
    ) -> Self {
        Self {
            operation,
            session,
            target,
            action,
            handle,
        }
    }

    /// The identity assigned before dispatch.
    #[must_use]
    pub const fn operation(&self) -> OperationId {
        self.operation
    }

    /// The session the change was captured against.
    #[must_use]
    pub const fn session(&self) -> &SessionKey {
        &self.session
    }

    /// The operation kind this change settles as.
    #[must_use]
    pub const fn kind(&self) -> OperationKind {
        match self.action {
            runtime::SessionAction::UndoFileChanges { .. } => OperationKind::FileUndo,
            runtime::SessionAction::RedoFileChanges => OperationKind::FileRedo,
            runtime::SessionAction::SetPermissionMode(_) => OperationKind::PermissionMode,
            runtime::SessionAction::SetPermissionPolicy(_) => OperationKind::PermissionPolicySet,
        }
    }

    /// Sends the change.
    pub async fn dispatch(self) -> OperationOutcome<Result<(), String>> {
        let kind = self.kind();
        let result = self.handle.session_action(self.target, self.action).await;
        OperationOutcome::new(self.operation, kind, Some(self.session), result)
    }
}

/// A validated agent switch ready to dispatch.
#[must_use]
pub struct PreparedAgentSwitch {
    operation: OperationId,
    session: SessionKey,
    target: OperationTarget,
    agent: String,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedAgentSwitch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedAgentSwitch")
            .finish_non_exhaustive()
    }
}

impl PreparedAgentSwitch {
    pub(crate) fn new(
        operation: OperationId,
        session: SessionKey,
        target: OperationTarget,
        agent: String,
        handle: ServerHandle,
    ) -> Self {
        Self {
            operation,
            session,
            target,
            agent,
            handle,
        }
    }

    /// The identity assigned before dispatch.
    #[must_use]
    pub const fn operation(&self) -> OperationId {
        self.operation
    }

    /// The session the switch was captured against.
    #[must_use]
    pub const fn session(&self) -> &SessionKey {
        &self.session
    }

    /// Sends the switch.
    pub async fn dispatch(self) -> OperationOutcome<Result<(), String>> {
        let result = self.handle.switch_agent(self.target, self.agent).await;
        OperationOutcome::new(
            self.operation,
            OperationKind::AgentSwitch,
            Some(self.session),
            result,
        )
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use runtime::SideQuestionOutcome;

    use super::await_side_question;
    use super::ActionCoordinator;

    #[test]
    fn operation_identities_are_monotonic_and_unique() {
        let mut actions = ActionCoordinator::new();
        let first = actions.issue();
        let second = actions.issue();
        assert!(second > first, "identities must increase");
        assert_ne!(first, second);
        // The last issuable identity is the ceiling itself.
        let mut actions = ActionCoordinator::new();
        actions.issued = u64::MAX - 1;
        assert_eq!(
            actions.issue(),
            crate::operation::OperationId::new(u64::MAX)
        );
    }

    #[tokio::test]
    async fn a_wedged_supervisor_cannot_hang_a_side_question_forever() {
        let (_sender, receiver) = tokio::sync::oneshot::channel::<SideQuestionOutcome>();
        let result = await_side_question(receiver, Duration::from_millis(10)).await;
        assert_eq!(
            result,
            Err(runtime::RuntimeError::SupervisorStopped),
            "a sender that never completes settles as stopped at the bound"
        );
    }

    #[tokio::test]
    async fn a_completed_side_question_passes_through_the_bound() {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        sender
            .send(SideQuestionOutcome::Refused {
                reason: "question is empty".into(),
            })
            .expect("receiver is waiting");
        assert_eq!(
            await_side_question(receiver, Duration::from_secs(5)).await,
            Ok(SideQuestionOutcome::Refused {
                reason: "question is empty".into(),
            })
        );
    }

    #[test]
    #[should_panic(expected = "operation identity exhausted at the u64 ceiling")]
    fn issuing_past_the_ceiling_refuses_instead_of_reissuing() {
        let mut actions = ActionCoordinator::new();
        actions.issued = u64::MAX;
        actions.issue();
    }
}
