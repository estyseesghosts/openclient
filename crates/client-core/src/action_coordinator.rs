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
    pub fn dispatch(
        self,
    ) -> impl Future<Output = OperationOutcome<SubmissionOutcome>> + Send + use<D> {
        // Identities come from this coordinator's own counter, so a
        // duplicate here would mean the counter itself was reused.
        let _registered =
            self.drafts
                .begin_submission(self.operation, self.session.clone(), self.draft);
        debug_assert!(_registered.is_some(), "operation identities are unique");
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
            Ok(()) => receiver
                .await
                .map_err(|_| runtime::RuntimeError::SupervisorStopped),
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

/// A validated agent switch ready to dispatch.
#[must_use]
pub struct PreparedAgentSwitch {
    operation: OperationId,
    session: SessionKey,
    target: OperationTarget,
    agent: String,
    handle: ServerHandle,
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

    #[test]
    #[should_panic(expected = "operation identity exhausted at the u64 ceiling")]
    fn issuing_past_the_ceiling_refuses_instead_of_reissuing() {
        let mut actions = ActionCoordinator::new();
        actions.issued = u64::MAX;
        actions.issue();
    }
}
