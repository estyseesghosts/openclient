//! Portable preparation and dispatch of commands and durable queue changes.
//!
//! Each prepared action captures the resolved server handle and session target.
//! The runtime revalidates that target before sending the request.

use harness_api::Delivery;
use harness_api::PromptDraft;
use identity::MessageId;
use identity::OperationTarget;
use identity::SessionKey;
use runtime::CommandOutcome;
use runtime::InboxMutationOutcome;
use runtime::JobCancelOutcome;
use runtime::RevertAction;
use runtime::ServerHandle;

use crate::action_origin::DraftActionOrigin;
use crate::operation::OperationId;
use crate::operation::OperationKind;
use crate::operation::OperationOutcome;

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

    /// Dispatches once. An unknown result is reported, never retried.
    pub async fn dispatch(self) -> OperationOutcome<CommandOutcome> {
        let result = self.handle.revert(self.target, self.action).await;
        OperationOutcome::new(
            self.operation,
            OperationKind::Revert,
            Some(self.session),
            result,
        )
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
