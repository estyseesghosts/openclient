//! Portable preparation and dispatch of commands and durable queue changes.
//!
//! Each prepared action captures the resolved server handle and session target.
//! The runtime revalidates that target before sending the request.

use harness_api::Delivery;
use harness_api::PromptDraft;
use harness_api::RewindModel;
use identity::MessageId;
use identity::OperationTarget;
use identity::SessionKey;
use runtime::CommandOutcome;
use runtime::InboxMutationOutcome;
use runtime::JobCancelOutcome;
use runtime::RevertAction;
use runtime::RevertOutcome;
use runtime::ServerHandle;

use crate::action_origin::DraftActionOrigin;
use crate::composer_action::InboxSupport;
use crate::operation::OperationId;
use crate::operation::OperationKind;
use crate::operation::OperationOutcome;
use std::fmt;

/// A named command and the draft whose successful execution may clear it.
#[must_use]
pub struct PreparedNamedCommand {
    operation: OperationId,
    target: OperationTarget,
    origin: DraftActionOrigin,
    name: String,
    draft: PromptDraft,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedNamedCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedNamedCommand")
            .finish_non_exhaustive()
    }
}

impl PreparedNamedCommand {
    pub(crate) fn new(
        operation: OperationId,
        target: OperationTarget,
        origin: DraftActionOrigin,
        name: String,
        draft: PromptDraft,
        handle: ServerHandle,
    ) -> Self {
        Self {
            operation,
            target,
            origin,
            name,
            draft,
            handle,
        }
    }

    /// The captured draft identity used by `command_draft_disposition`.
    #[must_use]
    pub const fn origin(&self) -> &DraftActionOrigin {
        &self.origin
    }

    /// Dispatches once and retains the operation and session in the outcome.
    ///
    /// Named commands do not support the prompt-only `resume` field.
    pub async fn dispatch(self) -> OperationOutcome<CommandOutcome> {
        let result = self
            .handle
            .run_command(
                self.target,
                self.name,
                self.draft.text,
                self.draft.files,
                self.draft.agents,
                self.draft.delivery,
            )
            .await;
        OperationOutcome::new(
            self.operation,
            OperationKind::NamedCommand,
            Some(self.origin.session),
            result,
        )
    }
}

/// A compaction request captured against the owning session and server.
#[must_use]
pub struct PreparedCompaction {
    operation: OperationId,
    session: SessionKey,
    target: OperationTarget,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedCompaction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedCompaction").finish_non_exhaustive()
    }
}

impl PreparedCompaction {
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

    /// Dispatches once. `Succeeded` reports that the server queued the
    /// request; the snapshot's compaction phase reports what happened next.
    pub async fn dispatch(self) -> OperationOutcome<CommandOutcome> {
        let result = self.handle.compact(self.target).await;
        OperationOutcome::new(
            self.operation,
            OperationKind::Compaction,
            Some(self.session),
            result,
        )
    }
}

/// One revert step captured against the owning session and server.
#[must_use]
pub struct PreparedRevert {
    operation: OperationId,
    session: SessionKey,
    target: OperationTarget,
    action: RevertAction,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedRevert {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedRevert").finish_non_exhaustive()
    }
}

impl PreparedRevert {
    pub(crate) fn new(
        operation: OperationId,
        session: SessionKey,
        target: OperationTarget,
        action: RevertAction,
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

    /// Builds the backend-staged revert only for a harness whose
    /// reported model goes through the backend stage/commit mechanism:
    /// staged-files (commit applies the staged file revert) and
    /// fork-checkpoint (stage resolves the boundary's checkpoint and
    /// commit forks and restores it). A history-revert harness drops
    /// turns directly and a `None` harness offers nothing, so neither
    /// prepares here.
    #[must_use]
    pub fn new_gated(
        operation: OperationId,
        session: SessionKey,
        target: OperationTarget,
        action: RevertAction,
        handle: ServerHandle,
        model: RewindModel,
    ) -> Option<Self> {
        crate::history_choice::RewindRoute::from_model(model)
            .uses_backend_stage()
            .then(|| Self::new(operation, session, target, action, handle))
    }

    /// The rewind options this step carries: the files mode staged
    /// or committed under, and (for a commit) whether conflicts are
    /// forced. A plain commit carries none: the staged mode applies.
    #[must_use]
    pub fn options(&self) -> Option<harness_api::RewindOptions> {
        match &self.action {
            RevertAction::Stage { options, .. } => Some(*options),
            RevertAction::Commit { options, .. } => *options,
            RevertAction::Clear => None,
        }
    }

    /// Dispatches once. An unknown result is reported, never retried.
    pub async fn dispatch(self) -> OperationOutcome<RevertOutcome> {
        let result = self.handle.revert(self.target, self.action).await;
        OperationOutcome::new(
            self.operation,
            OperationKind::Revert,
            Some(self.session),
            result,
        )
    }
}

/// A history revert captured against the owning session and server.
///
/// The history-revert counterpart of [`PreparedRevert`]: drops the turn
/// holding `before` and everything after it from the conversation. Files
/// are not changed.
#[must_use]
pub struct PreparedHistoryRevert {
    operation: OperationId,
    session: SessionKey,
    target: OperationTarget,
    before: MessageId,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedHistoryRevert {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedHistoryRevert")
            .finish_non_exhaustive()
    }
}

impl PreparedHistoryRevert {
    pub(crate) fn new(
        operation: OperationId,
        session: SessionKey,
        target: OperationTarget,
        before: MessageId,
        handle: ServerHandle,
    ) -> Self {
        Self {
            operation,
            session,
            target,
            before,
            handle,
        }
    }

    /// Dispatches once. An unknown result is reported, never retried.
    pub async fn dispatch(self) -> OperationOutcome<runtime::SessionMutationOutcome> {
        let result = self.handle.revert_history(self.target, self.before).await;
        OperationOutcome::new(
            self.operation,
            OperationKind::HistoryRevert,
            Some(self.session),
            result,
        )
    }
}

/// One rewind prepared under the model the session's harness reported.
///
/// Staged-files and fork-checkpoint both stage first and commit later
/// through the backend mechanism; they differ in what commit does on
/// the harness (apply the staged file revert, or fork and restore the
/// resolved checkpoint). A plain session fork is never a rewind
/// preparation: it copies history without restoring files. A
/// history-revert harness drops the later turns directly. `None` is not
/// a variant: a harness reporting no rewind model prepares nothing.
#[must_use]
#[derive(Debug)]
pub enum PreparedRewind {
    /// A backend stage step (staged-files or fork-checkpoint), to be
    /// followed by its commit under the same reported model.
    Staged(PreparedRevert),
    /// A history drop on a history-revert harness.
    HistoryRevert(PreparedHistoryRevert),
}

/// What a dispatched [`PreparedRewind`] settled as, by the path it took.
#[non_exhaustive]
#[derive(Debug)]
pub enum PreparedRewindOutcome {
    /// The backend stage step settled.
    Staged(OperationOutcome<RevertOutcome>),
    /// The history revert settled.
    HistoryRevert(OperationOutcome<runtime::SessionMutationOutcome>),
}

impl PreparedRewind {
    /// Dispatches once along the path this preparation captured.
    pub async fn dispatch(self) -> PreparedRewindOutcome {
        match self {
            Self::Staged(step) => PreparedRewindOutcome::Staged(step.dispatch().await),
            Self::HistoryRevert(step) => {
                PreparedRewindOutcome::HistoryRevert(step.dispatch().await)
            }
        }
    }
}

/// A shell command captured against the owning session and server.
#[must_use]
pub struct PreparedShell {
    operation: OperationId,
    session: SessionKey,
    target: OperationTarget,
    command: String,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedShell {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedShell").finish_non_exhaustive()
    }
}

impl PreparedShell {
    pub(crate) fn new(
        operation: OperationId,
        session: SessionKey,
        target: OperationTarget,
        command: String,
        handle: ServerHandle,
    ) -> Self {
        Self {
            operation,
            session,
            target,
            command,
            handle,
        }
    }

    /// Dispatches once. An unknown result is reported, never retried.
    pub async fn dispatch(self) -> OperationOutcome<CommandOutcome> {
        let result = self.handle.run_shell(self.target, self.command).await;
        OperationOutcome::new(
            self.operation,
            OperationKind::Shell,
            Some(self.session),
            result,
        )
    }
}

/// The exact durable inbox item and mutation requested by the reader.
#[derive(Clone, Debug)]
pub enum QueueMutation {
    /// Change the delivery of an undelivered item.
    SetDelivery {
        /// Identity from the owning session's inbox.
        inbox_id: MessageId,
        /// New delivery mode.
        delivery: Delivery,
    },
    /// Cancel an undelivered item.
    Cancel {
        /// Identity from the owning session's inbox.
        inbox_id: MessageId,
    },
}

/// One explicit job-cancel request captured against the owning session.
#[must_use]
pub struct PreparedJobCancel {
    operation: OperationId,
    session: SessionKey,
    target: OperationTarget,
    job_id: String,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedJobCancel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedJobCancel").finish_non_exhaustive()
    }
}

impl PreparedJobCancel {
    pub(crate) fn new(
        operation: OperationId,
        session: SessionKey,
        target: OperationTarget,
        job_id: String,
        handle: ServerHandle,
    ) -> Self {
        Self {
            operation,
            session,
            target,
            job_id,
            handle,
        }
    }

    /// Dispatches once. A finished job may legitimately no-op; an unknown
    /// acknowledgement is never retried.
    pub async fn dispatch(self) -> OperationOutcome<JobCancelOutcome> {
        let result = self.handle.cancel_job(self.target, self.job_id).await;
        OperationOutcome::new(
            self.operation,
            OperationKind::JobCancel,
            Some(self.session),
            result,
        )
    }
}

/// A queue mutation captured against the owning session and server.
#[must_use]
pub struct PreparedQueueMutation {
    operation: OperationId,
    session: SessionKey,
    target: OperationTarget,
    mutation: QueueMutation,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedQueueMutation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedQueueMutation")
            .finish_non_exhaustive()
    }
}

impl PreparedQueueMutation {
    pub(crate) fn new(
        operation: OperationId,
        session: SessionKey,
        target: OperationTarget,
        mutation: QueueMutation,
        handle: ServerHandle,
    ) -> Self {
        Self {
            operation,
            session,
            target,
            mutation,
            handle,
        }
    }

    /// Builds the queue mutation only when the harness has a durable
    /// inbox. Without one nothing is prepared; the steer path carries
    /// the draft instead.
    #[must_use]
    pub fn new_gated(
        operation: OperationId,
        session: SessionKey,
        target: OperationTarget,
        mutation: QueueMutation,
        handle: ServerHandle,
        inbox_supported: InboxSupport,
    ) -> Option<Self> {
        // Every queue mutation needs a durable server inbox: a harness
        // that only steers has no parked item to retarget or cancel, so
        // nothing is prepared without one.
        (inbox_supported == InboxSupport::Supported)
            .then(|| Self::new(operation, session, target, mutation, handle))
    }

    /// Dispatches once and returns the runtime's classified outcome.
    pub async fn dispatch(self) -> OperationOutcome<InboxMutationOutcome> {
        let result = match self.mutation {
            QueueMutation::SetDelivery { inbox_id, delivery } => {
                self.handle
                    .update_inbox_delivery(self.target, inbox_id, delivery)
                    .await
            }
            QueueMutation::Cancel { inbox_id } => {
                self.handle.cancel_inbox(self.target, inbox_id).await
            }
        };
        OperationOutcome::new(
            self.operation,
            OperationKind::QueueMutation,
            Some(self.session),
            result,
        )
    }
}

#[cfg(test)]
mod tests {
    use identity::BindingRevision;
    use identity::ConnectionEpoch;
    use identity::MessageId;
    use identity::OperationTarget;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::PreparedQueueMutation;
    use super::QueueMutation;
    use crate::composer_action::InboxSupport;
    use crate::operation::OperationId;

    #[tokio::test]
    async fn without_a_durable_inbox_no_queue_mutation_is_prepared() {
        let fake = fake_opencode::FakeServer::start(fake_opencode::server::FakeConfig::default())
            .await
            .expect("fake server");
        let server = ServerId::new();
        let session = SessionKey::new(server, SessionId::try_new("ses_a").expect("session id"));
        let target = OperationTarget::new(
            session.clone(),
            BindingRevision::INITIAL,
            ConnectionEpoch::INITIAL,
        );
        let endpoint = transport::ServerEndpoint::parse(
            &fake.base_url(),
            transport::TransportSecurity::AllowPlaintext,
        )
        .expect("endpoint");
        let handle = runtime::spawn(runtime::SupervisorConfig {
            server,
            connection: runtime::ConnectionSpec {
                connector: backend_opencode::OpenCodeConnector::shared(
                    endpoint,
                    None,
                    transport::ClientLimits::default(),
                ),
            },
            initial_session: None,
            storage: None,
            residency: runtime::ResidencyBudget::default(),
        });
        let mutation = QueueMutation::Cancel {
            inbox_id: MessageId::try_new("msg_1").expect("message id"),
        };

        assert!(
            PreparedQueueMutation::new_gated(
                OperationId::new(1),
                session.clone(),
                target.clone(),
                mutation.clone(),
                handle.clone(),
                InboxSupport::Unsupported,
            )
            .is_none(),
            "without a durable inbox nothing is prepared"
        );
        assert!(
            PreparedQueueMutation::new_gated(
                OperationId::new(2),
                session,
                target,
                mutation,
                handle.clone(),
                InboxSupport::Supported,
            )
            .is_some(),
            "with a durable inbox the mutation is prepared"
        );

        handle.shutdown().await;
        fake.shutdown();
    }
}
