//! The cloneable server handle and the supervisor's spawn function.

use super::{
    Actor, ConnectionSpec, RequestCounters, RequestStats, RuntimeError, SupervisorConfig,
    ADVISORY_QUEUE, COMPLETION_QUEUE, SCENARIO_CONCURRENCY, SCENARIO_PENDING_LIMIT,
    URGENT_CONCURRENCY, URGENT_PENDING_LIMIT,
};
use crate::commands::ChildrenOutcome;
use crate::commands::CommandOutcome;
use crate::commands::CreateSessionOutcome;
use crate::commands::DiffOutcome;
use crate::commands::HistoryOutcome;
use crate::commands::InboxMutationOutcome;
use crate::commands::InboxOutcome;
use crate::commands::InspectionOutcome;
use crate::commands::InteractionReplyOutcome;
use crate::commands::ServerCommand;
use crate::commands::SessionAction;
use crate::commands::SessionMutationOutcome;
use crate::commands::ShellOutputOutcome;
use crate::commands::SubmissionOutcome;
use crate::commands::VcsReadOutcome;
use crate::commands::VcsReadRequest;
use crate::import::SessionImportSource;
use crate::snapshot::Capabilities;
use crate::snapshot::ConnectionStatus;
use crate::snapshot::ServerSnapshot;
use ::interactions::FormKey;
use ::interactions::PermissionKey;
use harness_api::Delivery;
use harness_api::ModelRef;
use harness_api::PermissionReply;
use harness_api::PromptDraft;
use identity::ConnectionEpoch;
use identity::LocationKey;
use identity::MessageId;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionKey;
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;

/// A cloneable handle to one server supervisor.
#[derive(Clone, Debug)]
pub struct ServerHandle {
    server: ServerId,
    commands: mpsc::Sender<ServerCommand>,
    updates: watch::Receiver<Arc<ServerSnapshot>>,
    updates_tx: watch::Sender<Arc<ServerSnapshot>>,
    requests: Arc<RequestCounters>,
    /// The actor task, taken by the first [`Self::shutdown`] caller so the
    /// actor is joined instead of detached and outliving its registry.
    actor: Arc<tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>>,
}

impl ServerHandle {
    /// The owning server.
    #[must_use]
    pub const fn server(&self) -> ServerId {
        self.server
    }

    /// The prompt policy the connected harness reported, from the latest
    /// published snapshot; the fail-closed default until it reports one.
    #[must_use]
    pub fn prompt_policy(&self) -> harness_api::PromptPolicy {
        self.snapshot().prompt_policy
    }

    /// How the connected harness rewinds, as reported on its prompt policy.
    #[must_use]
    pub fn rewind_model(&self) -> harness_api::RewindModel {
        self.snapshot().rewind_model()
    }

    /// Whether the supervisor mailbox is closed (the actor has stopped).
    ///
    /// Non-mutating: unlike probing with a real command, this never queues
    /// work ahead of a pending shutdown.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.commands.is_closed()
    }

    /// Whether two handles send commands to the same supervisor instance.
    #[must_use]
    pub fn same_supervisor(&self, other: &Self) -> bool {
        self.commands.same_channel(&other.commands)
    }

    /// Stops the supervisor and joins its actor task.
    ///
    /// The first caller takes and awaits the join handle (bounded, then
    /// aborted); later calls are no-ops. A panicked or wedged actor is
    /// logged and the published snapshot is forced to `Stopped`, so a dead
    /// supervisor never hides behind a live-looking snapshot.
    pub async fn shutdown(&self) {
        // Take the join handle first and never block on an unbounded send:
        // a wedged actor with a full mailbox would otherwise make the
        // bounded abort below unreachable. A failed try_send (full or
        // closed) falls through to the bounded join/abort, which stops
        // the actor regardless.
        let handle = {
            let mut slot = self.actor.lock().await;
            slot.take()
        };
        if handle.is_some() {
            match self.commands.try_send(ServerCommand::Shutdown) {
                Ok(()) => {}
                Err(error) => {
                    tracing::error!(
                        server = %self.server,
                        "shutdown signal could not be queued ({error}); abort path will stop the actor"
                    );
                }
            }
        }
        let Some(mut handle) = handle else {
            return;
        };
        tokio::select! {
            result = &mut handle => {
                if let Err(error) = result {
                    tracing::error!(
                        server = %self.server,
                        "supervisor actor ended with an error: {error}"
                    );
                }
            }
            _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => {
                tracing::error!(
                    server = %self.server,
                    "supervisor actor did not stop within 5s; aborting it"
                );
                handle.abort();
            }
        }
        self.updates_tx.send_modify(|snapshot| {
            let mut stopped = (**snapshot).clone();
            stopped.status = ConnectionStatus::Stopped;
            *snapshot = Arc::new(stopped);
        });
    }

    /// Sends a command. Fails only when the supervisor has stopped.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor has stopped and cannot accept the command.
    pub async fn send(&self, command: ServerCommand) -> Result<(), RuntimeError> {
        self.commands
            .send(command)
            .await
            .map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Acquires a session-specific detail stream without changing the server's
    /// compatibility selection. Clones of the returned receiver share a lease;
    /// dropping the last receiver releases it on the supervisor's next tick.
    ///
    /// # Errors
    ///
    /// Returns [`crate::SessionViewError::ForeignServer`] or [`crate::SessionViewError::UnknownSession`] when the server refuses the session, and [`crate::SessionViewError::SupervisorStopped`] if the supervisor stops before it replies.
    pub async fn subscribe_session(
        &self,
        session: SessionKey,
    ) -> Result<watch::Receiver<Arc<crate::SessionViewSnapshot>>, crate::SessionViewError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::SubscribeSession {
            session,
            completion,
        })
        .await
        .map_err(|_| crate::SessionViewError::SupervisorStopped)?;
        outcome
            .await
            .map_err(|_| crate::SessionViewError::SupervisorStopped)?
    }

    /// Opts in to (or out of) bounded running-child activity facts for one
    /// parent session (A8).
    ///
    /// While enabled, the supervisor keeps a lightweight subscription to each
    /// of the parent's children that has a running job — at most 8 — and
    /// publishes each child's newest running tool label, its category and its
    /// tool-call count in `ServerSnapshot::child_activity`. Only the newest
    /// history page of each child is read; full child histories are never
    /// loaded for the watch. The subscription ends when the job ends, when
    /// `enabled` turns false, or when the parent changes. Opening a watched
    /// child as the active session reuses the same resident view and its
    /// existing subscription rather than creating a second one.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor has stopped and cannot accept the command.
    pub async fn watch_children(
        &self,
        parent: SessionKey,
        enabled: ChildWatching,
    ) -> Result<(), RuntimeError> {
        let enabled = enabled == ChildWatching::Watch;
        self.send(ServerCommand::WatchChildren { parent, enabled })
            .await
    }

    /// Replaces endpoint and credential under the same stable server identity.
    ///
    /// The supervisor aborts the old event pump and in-flight reads, advances
    /// the connection epoch, reconnects and reconciles sessions. Cached state,
    /// drafts and the storage namespace stay under the same [`ServerId`].
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor has stopped and cannot accept the command.
    pub async fn replace_connection(&self, spec: ConnectionSpec) -> Result<(), RuntimeError> {
        self.send(ServerCommand::ReplaceConnection { spec }).await
    }

    /// Asks the running backend service to re-read its configuration.
    ///
    /// This does not reconnect. The connection generation is unchanged, and a
    /// backend without a documented reload route refuses with its reason.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops
    /// before it accepts the command or before it replies.
    pub async fn reload_service(&self) -> Result<CommandOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::ReloadService { completion })
            .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Stops and starts the backend service with the same configuration.
    ///
    /// Only a service whose process this client owns can restart. An attached
    /// server is refused with its reason; reconnecting is a separate call.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops
    /// before it accepts the command or before it replies.
    pub async fn restart_service(&self) -> Result<CommandOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::RestartService { completion })
            .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Submits one prompt and waits for the server-proved outcome.
    ///
    /// This never retries. A dropped completion means the supervisor stopped
    /// before it could classify the attempt; callers must treat that as
    /// unknown, not as a rejection.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn submit_prompt(
        &self,
        target: OperationTarget,
        draft: PromptDraft,
    ) -> Result<SubmissionOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::SendPrompt {
            target,
            draft,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Creates one session in an explicit project location.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor has stopped and cannot accept the command.
    pub async fn create_session(
        &self,
        directory: identity::LocationKey,
        model: Option<ModelRef>,
        title: Option<String>,
    ) -> Result<CreateSessionOutcome, RuntimeError> {
        self.create_session_at(self.snapshot().epoch, directory, (model, None), title)
            .await
    }

    /// Creates a session only if the actor still has the captured connection.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn create_session_at(
        &self,
        expected_connection: ConnectionEpoch,
        directory: identity::LocationKey,
        (model, agent): (Option<ModelRef>, Option<String>),
        title: Option<String>,
    ) -> Result<CreateSessionOutcome, RuntimeError> {
        self.create_session_with_policy_at(
            expected_connection,
            directory,
            (model, agent),
            None,
            title,
        )
        .await
    }

    /// Creates a session with a requested permission policy, only if the
    /// actor still has the captured connection.
    ///
    /// The policy is the harness's own vocabulary; the adapter refuses one
    /// it does not interpret instead of substituting a default.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn create_session_with_policy_at(
        &self,
        expected_connection: ConnectionEpoch,
        directory: identity::LocationKey,
        (model, agent): (Option<ModelRef>, Option<String>),
        policy: Option<harness_api::PermissionPolicy>,
        title: Option<String>,
    ) -> Result<CreateSessionOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::CreateSession {
            agent,
            expected_connection,
            directory,
            model,
            policy,
            title,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Loads one older page of the active conversation.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn load_older(
        &self,
        target: OperationTarget,
    ) -> Result<HistoryOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::LoadOlderHistory { target, completion })
            .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Schedules an authoritative history tail read for one resident session.
    /// The result acknowledges scheduling, not completion. Observe the session
    /// subscription for the resulting data or error. An in-flight read gets a
    /// coalesced follow-up so this request is not satisfied by an older page.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn refresh_session(
        &self,
        target: OperationTarget,
    ) -> Result<crate::HistoryRefreshOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::RefreshSessionHistory { target, completion })
            .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Reads unbounded text for one tool or shell row.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn inspect_item(
        &self,
        target: OperationTarget,
        item: projection::TranscriptItemId,
    ) -> Result<InspectionOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::InspectItem {
            target,
            item,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Answers one permission and waits for the typed reply outcome.
    ///
    /// A dropped completion means the supervisor stopped before classifying the
    /// reply; callers must treat that as unknown, not as rejection.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn reply_permission(
        &self,
        key: PermissionKey,
        target: OperationTarget,
        reply: PermissionReply,
    ) -> Result<InteractionReplyOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::ReplyPermission {
            key,
            target,
            reply,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Answers one form and waits for the typed reply outcome.
    ///
    /// A dropped completion means the supervisor stopped before classifying the
    /// reply; callers must treat that as unknown, not as rejection.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn reply_form(
        &self,
        key: FormKey,
        target: OperationTarget,
        answer: harness_api::FormAnswer,
    ) -> Result<InteractionReplyOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::ReplyForm {
            key,
            target,
            answer,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Reads one form by identity.
    ///
    /// This is read only and never answers the form. A harness that cannot
    /// report one form refuses with its reason instead.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn form_get(
        &self,
        key: FormKey,
    ) -> Result<Result<harness_api::FormInfo, String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::FormGet { key, completion })
            .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Answers one location-owned form and waits for the typed reply outcome.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn reply_location_form(
        &self,
        key: interactions::LocationFormKey,
        target: identity::LocationTarget,
        answer: harness_api::FormAnswer,
    ) -> Result<InteractionReplyOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::ReplyLocationForm {
            key,
            target,
            answer,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Cancels one location-owned form.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn cancel_location_form(
        &self,
        key: interactions::LocationFormKey,
        target: identity::LocationTarget,
    ) -> Result<InteractionReplyOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::CancelLocationForm {
            key,
            target,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Cancels one session-owned form.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn cancel_form(
        &self,
        key: FormKey,
        target: OperationTarget,
    ) -> Result<InteractionReplyOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::CancelForm {
            key,
            target,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Kills and removes one server-owned background shell. A running
    /// command ends as `killed`; the job list then reports it finished.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn remove_shell(
        &self,
        target: OperationTarget,
        shell_id: String,
    ) -> Result<Result<(), String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::RemoveShell {
            target,
            shell_id,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Reads one page of a server-owned shell's retained output.
    ///
    /// The cursor is an absolute byte offset. Callers use it for the Output
    /// inspector; the transcript's live tail is maintained by the supervisor
    /// itself and does not require UI polling.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn read_shell_output(
        &self,
        target: OperationTarget,
        shell_id: String,
        cursor: Option<u64>,
        limit: Option<u64>,
    ) -> Result<ShellOutputOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::ReadShellOutput {
            target,
            shell_id,
            cursor,
            limit,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Lists the shells at one location.
    ///
    /// An empty list is a real answer: the location has no shells. A harness
    /// that cannot report them refuses with its reason instead.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn list_shells(
        &self,
        directory: String,
    ) -> Result<Result<Vec<harness_api::ShellRecord>, String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::ListShells {
            directory,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Reads one shell's final status and exit at a location.
    ///
    /// This is metadata only. Output stays behind [`Self::read_shell_output`].
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn read_shell(
        &self,
        directory: String,
        shell_id: String,
    ) -> Result<Result<harness_api::ShellRecord, String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::ReadShell {
            directory,
            shell_id,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Reads the active session's durable inbox.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn load_inbox(&self, target: OperationTarget) -> Result<InboxOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::LoadInbox { target, completion })
            .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Changes one inbox item's delivery mode and waits for the server.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn update_inbox_delivery(
        &self,
        target: OperationTarget,
        inbox_id: MessageId,
        delivery: Delivery,
    ) -> Result<InboxMutationOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::UpdateInboxDelivery {
            target,
            inbox_id,
            delivery,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Cancels one undelivered inbox item and waits for the server.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn cancel_inbox(
        &self,
        target: OperationTarget,
        inbox_id: MessageId,
    ) -> Result<InboxMutationOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::CancelInbox {
            target,
            inbox_id,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Selects the session's agent and waits for the server.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn switch_agent(
        &self,
        target: OperationTarget,
        agent: String,
    ) -> Result<Result<(), String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::SwitchAgent {
            target,
            agent,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Selects the session's model and waits for the server.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn switch_model(
        &self,
        target: OperationTarget,
        model: ModelRef,
    ) -> Result<Result<(), String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::SwitchModel {
            target,
            model,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Applies a typed session change the harness makes in place.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn session_action(
        &self,
        target: OperationTarget,
        action: SessionAction,
    ) -> Result<Result<(), String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::SessionAction {
            target,
            action,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Reads the server-reported diff for the open session.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn session_diff(
        &self,
        target: OperationTarget,
        from: Option<MessageId>,
        to: Option<MessageId>,
        context: Option<u32>,
    ) -> Result<DiffOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::SessionDiff {
            target,
            from,
            to,
            context,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Exports the open session to a local file without reading rendered rows.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn export_session(
        &self,
        target: OperationTarget,
        destination: std::path::PathBuf,
        format: crate::export::ExportFormat,
        include_reasoning: crate::export::ReasoningInclusion,
    ) -> Result<crate::export::ExportOutcome, RuntimeError> {
        let include_reasoning = include_reasoning == crate::export::ReasoningInclusion::Include;
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::ExportSession {
            target,
            destination,
            format,
            include_reasoning,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Reads aggregate session activity for one range.
    ///
    /// An all-zero answer is a real, empty range. A harness without the route
    /// refuses with its reason instead.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn session_stats(
        &self,
        query: harness_api::StatsQuery,
    ) -> Result<Result<harness_api::SessionStats, String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::SessionStats { query, completion })
            .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Opens one session's durable event log.
    ///
    /// The returned source is pulled by its owner. `after` is an exclusive
    /// sequence and the mode chooses the stored tail or a stream that stays
    /// open past it. A failed pull is the server's own error; nothing is
    /// retried.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn session_log(
        &self,
        session: SessionKey,
        after: Option<u64>,
        mode: harness_api::SessionLogMode,
    ) -> Result<Result<crate::commands::SessionLogHandle, String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::SessionLog {
            session,
            after,
            mode,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Imports one previously exported session.
    ///
    /// Only a server export can be imported. This is a mutation: it is sent at
    /// most once, and a lost acknowledgement is reported as
    /// [`SessionMutationOutcome::Unknown`], never retried.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn import_session(
        &self,
        export: harness_api::SessionExport,
        location: Option<LocationKey>,
    ) -> Result<SessionMutationOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::ImportSession {
            export: Box::new(export),
            location,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Imports one server export document read from a path or text.
    ///
    /// The document is parsed before dispatch, and a read or parse failure is
    /// a refusal, not a server attempt. This is a mutation: it is sent at most
    /// once, and a lost acknowledgement is reported as
    /// [`SessionMutationOutcome::Unknown`], never retried.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn import_session_document(
        &self,
        source: SessionImportSource,
        location: Option<LocationKey>,
    ) -> Result<SessionMutationOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::ImportSessionDocument {
            source,
            location,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Requests every catalog for one location, for example a background
    /// session's project. Loaded and in-flight catalogs are not read again.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor has stopped and cannot accept the command.
    pub async fn load_catalogs(&self, location: identity::LocationKey) -> Result<(), RuntimeError> {
        self.send(ServerCommand::LoadCatalogs { location }).await
    }

    /// Reads the MCP resources and URI templates one location reports.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own reason when the location cannot answer.
    pub async fn mcp_resources(
        &self,
        directory: String,
    ) -> Result<Result<harness_api::McpResourceCatalog, String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::McpResources {
            directory,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Installs or replaces one MCP server at a location.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn add_mcp_server(
        &self,
        directory: String,
        config: harness_api::McpServerConfig,
    ) -> Result<CommandOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::AddMcpServer {
            directory,
            config,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Removes one MCP server from a location's runtime set.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn remove_mcp_server(
        &self,
        directory: String,
        name: String,
    ) -> Result<CommandOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::RemoveMcpServer {
            directory,
            name,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Connects one MCP server at runtime.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn connect_mcp_server(
        &self,
        directory: String,
        name: String,
    ) -> Result<CommandOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::ConnectMcpServer {
            directory,
            name,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Disconnects one MCP server at runtime.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn disconnect_mcp_server(
        &self,
        directory: String,
        name: String,
    ) -> Result<CommandOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::DisconnectMcpServer {
            directory,
            name,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Reads one file of a published skill, bounded by `max_bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own reason when the file cannot be read.
    pub async fn skill_file(
        &self,
        directory: String,
        skill: String,
        path: String,
        max_bytes: usize,
    ) -> Result<Result<harness_api::FsFileContent, String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::SkillFile {
            directory,
            skill,
            path,
            max_bytes,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Activates one published skill in a session.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn activate_skill(
        &self,
        target: OperationTarget,
        skill: String,
        resume: Option<bool>,
    ) -> Result<CommandOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::ActivateSkill {
            target,
            skill,
            resume,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Enables or disables one published skill at a location.
    ///
    /// The selector names exactly one skill, by published name or server path.
    /// The write is sent at most once: a lost acknowledgement is
    /// [`crate::SkillWriteOutcome::Unknown`], never retried.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn set_skill_enabled(
        &self,
        directory: String,
        selector: harness_api::SkillSelector,
        enabled: bool,
    ) -> Result<crate::SkillWriteOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::SetSkillEnabled {
            directory,
            selector,
            enabled,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Replaces the extra roots searched for skills at a location.
    ///
    /// The list is authoritative: a root left out is removed, and an empty
    /// list clears them. The write is sent at most once: a lost
    /// acknowledgement is [`crate::SkillWriteOutcome::Unknown`], never
    /// retried.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn set_skill_extra_roots(
        &self,
        directory: String,
        roots: Vec<String>,
    ) -> Result<crate::SkillWriteOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::SetSkillExtraRoots {
            directory,
            roots,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Reads one session's parent link from the server.
    ///
    /// This is evidence for ancestry verification only; it never changes the
    /// session catalog. Callers cache [`crate::ParentLookup::Found`] and
    /// [`crate::ParentLookup::Missing`] per connection epoch.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn session_parent(
        &self,
        session: SessionKey,
    ) -> Result<crate::commands::ParentLookup, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::SessionParent {
            session,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Lists one parent session's children from the server.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn list_children(
        &self,
        parent: SessionKey,
        filter: harness_api::SessionFilter,
    ) -> Result<ChildrenOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::ListChildren {
            parent,
            filter,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Lists children against a captured parent binding and connection.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn list_children_at(
        &self,
        target: OperationTarget,
        filter: harness_api::SessionFilter,
    ) -> Result<ChildrenOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::ListChildrenAt {
            target,
            filter,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Interrupts a child session without opening its transcript.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn interrupt_child(
        &self,
        target: OperationTarget,
    ) -> Result<Result<(), String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::InterruptChild { target, completion })
            .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Reads or changes a client-owned queue and waits for the commit.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn queue(
        &self,
        target: OperationTarget,
        request: crate::QueueRequest,
    ) -> Result<Result<crate::ClientQueue, String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::Queue {
            target,
            request,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Recalls one local queue entry and publishes the committed queue.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn recall_local_queue(
        &self,
        target: OperationTarget,
        draft_scope: String,
        id: u64,
        revision: u64,
    ) -> Result<crate::QueueRecallOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::RecallLocalQueue {
            target,
            draft_scope,
            id,
            revision,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Reads the account's usage limits at one location.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn usage_limits(
        &self,
        directory: String,
    ) -> Result<Result<Option<harness_api::UsageReport>, String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::UsageLimits {
            directory,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Reads the permission policy the harness applies at a location.
    ///
    /// This only asks the harness what it is configured to do; it never
    /// changes the policy or widens any approval scope.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn permission_policy(
        &self,
        directory: String,
    ) -> Result<Result<harness_api::PermissionPolicy, String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::PermissionPolicy {
            directory,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Reads the permission ruleset the harness applies at one location.
    ///
    /// This is read only; it never changes saved rules. An `Incompatible`
    /// error means the harness has no ruleset concept, while an empty ruleset
    /// means it has one and applies no rules.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn permission_rules(
        &self,
        directory: String,
    ) -> Result<Result<harness_api::PermissionRuleset, String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::PermissionRules {
            directory,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Performs one VCS read at one location.
    ///
    /// The read never mutates the repository. An empty status list is a clean
    /// repository, not a refused read.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn vcs_read(
        &self,
        directory: String,
        request: VcsReadRequest,
    ) -> Result<Result<VcsReadOutcome, String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::VcsRead {
            directory,
            request,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Drops the turn holding `before` and everything after it. Files are not
    /// changed. Callers confirm with the person first.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn revert_history(
        &self,
        target: OperationTarget,
        before: identity::MessageId,
    ) -> Result<SessionMutationOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::RevertHistory {
            target,
            before,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Renames one session and waits for the authoritative summary.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn rename_session(
        &self,
        target: OperationTarget,
        title: String,
    ) -> Result<SessionMutationOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::RenameSession {
            target,
            title,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Archives or restores one session.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn archive_session(
        &self,
        target: OperationTarget,
        archived: ArchiveChange,
    ) -> Result<SessionMutationOutcome, RuntimeError> {
        let archived = archived == ArchiveChange::Archive;
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::ArchiveSession {
            target,
            archived,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Deletes one session and its server-cascaded descendants.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn delete_session(
        &self,
        target: OperationTarget,
    ) -> Result<SessionMutationOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::DeleteSession { target, completion })
            .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Forks one session and returns the server-created child.
    ///
    /// The target carries the expected connection and binding; a fork from a
    /// moved or replaced session is refused instead of being redirected.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn fork_session(
        &self,
        target: OperationTarget,
        before: Option<MessageId>,
    ) -> Result<SessionMutationOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::ForkSession {
            target,
            before,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Moves one session to another project directory.
    ///
    /// An idle session moves immediately; a working or unproven one is queued
    /// for the next step boundary. The target carries the expected connection
    /// and binding, so a moved or replaced session is refused.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn move_session(
        &self,
        target: OperationTarget,
        destination: LocationKey,
    ) -> Result<SessionMutationOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::MoveSession {
            target,
            destination,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Moves blocking foreground tools into background observation.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn background_tools(
        &self,
        target: OperationTarget,
    ) -> Result<Result<(), String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::BackgroundTools { target, completion })
            .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Executes one named OpenCode command.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn run_command(
        &self,
        target: OperationTarget,
        name: String,
        text: String,
        files: Vec<harness_api::PromptFileAttachment>,
        agents: Vec<harness_api::PromptAgentAttachment>,
        delivery: Option<harness_api::Delivery>,
    ) -> Result<CommandOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::RunCommand {
            target,
            name,
            text,
            files,
            agents,
            delivery,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Applies an explicit goal action to the captured session.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn change_native_goal(
        &self,
        target: OperationTarget,
        action: harness_api::NativeGoalAction,
    ) -> Result<CommandOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::ChangeNativeGoal {
            target,
            action,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Starts the confirmed native review. Success reports turn admission.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn start_confirmed_review(
        &self,
        target: OperationTarget,
        changes: harness_api::NativeReviewTarget,
    ) -> Result<CommandOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::StartNativeReview {
            target,
            changes,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Queues a compaction. `Succeeded` reports admission only.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn compact(&self, target: OperationTarget) -> Result<CommandOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::Compact { target, completion })
            .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Asks the server which model it would use by default at a location.
    ///
    /// The inner result distinguishes a failed read (`Err`) from a
    /// server that reports no default (`Ok(None)`).
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn default_model(
        &self,
        directory: String,
    ) -> Result<Result<Option<harness_api::ModelInfo>, String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::DefaultModel {
            directory,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Searches files and folders on the server, never on this machine.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn find_files(
        &self,
        directory: String,
        query: String,
    ) -> Result<Result<Vec<harness_api::FsEntry>, String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::FindFiles {
            directory,
            query,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Lists one directory on the server, never on this machine.
    ///
    /// An empty list is a real answer: the directory has no entries. A
    /// harness that cannot list files refuses with its reason instead.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn list_files(
        &self,
        directory: String,
        path: String,
    ) -> Result<Result<Vec<harness_api::FsEntry>, String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::ListFiles {
            directory,
            path,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Reads one server file, bounded by `max_bytes`.
    ///
    /// An oversize file is an error, never a truncated read. A harness that
    /// cannot read files refuses with its reason instead.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies. The inner `Err` is the supervisor's own failure message for the request.
    pub async fn read_file(
        &self,
        directory: String,
        path: String,
        max_bytes: usize,
    ) -> Result<Result<harness_api::FsFileContent, String>, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::ReadFile {
            directory,
            path,
            max_bytes,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Sends one shell command. Never repeated automatically.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn run_shell(
        &self,
        target: OperationTarget,
        command: String,
    ) -> Result<CommandOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::Shell {
            target,
            command,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Records that one observed idle transition was presented to a reader.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn mark_viewed(
        &self,
        target: OperationTarget,
        idle: f64,
    ) -> Result<crate::commands::MarkViewedOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::MarkViewed {
            target,
            idle,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Requests cancellation of one known background job. Never repeated
    /// automatically; an unknown acknowledgement is reported as unknown.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn cancel_job(
        &self,
        target: OperationTarget,
        job_id: String,
    ) -> Result<crate::commands::JobCancelOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::CancelJob {
            target,
            job_id,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Performs one revert step. Never repeated automatically.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn revert(
        &self,
        target: OperationTarget,
        action: crate::commands::RevertAction,
    ) -> Result<crate::commands::RevertOutcome, RuntimeError> {
        let (completion, outcome) = oneshot::channel();
        self.send(ServerCommand::Revert {
            target,
            action,
            completion,
        })
        .await?;
        outcome.await.map_err(|_| RuntimeError::SupervisorStopped)
    }

    /// Copies the latest snapshot.
    #[must_use]
    pub fn snapshot(&self) -> Arc<ServerSnapshot> {
        self.updates.borrow().clone()
    }

    /// Lightweight ownership records for every catalog session.
    ///
    /// Each record says whether a detailed transcript is materialized,
    /// summarized or released, and whether the queue is unread, loading,
    /// current, stale or unavailable. Rendering does not need to infer any of
    /// those states from the selected conversation.
    #[must_use]
    pub fn resources(&self) -> Arc<[crate::snapshot::SessionResource]> {
        self.snapshot().resources.clone()
    }

    /// One session's ownership record, if it is still in the catalog.
    #[must_use]
    pub fn resource(&self, session: &SessionKey) -> Option<crate::snapshot::SessionResource> {
        self.snapshot()
            .resources
            .iter()
            .find(|resource| &resource.key == session)
            .cloned()
    }

    /// Builds the authoritative action target for one session.
    ///
    /// The target is derived from the latest published catalog, not from the
    /// displayed conversation or a caller-supplied path. A session absent from
    /// the catalog has no target. Dispatch revalidates the binding and epoch,
    /// so a move or reconnect after this call is refused rather than applied.
    #[must_use]
    pub fn action_target(&self, session: &SessionKey) -> Option<OperationTarget> {
        if session.server() != self.server {
            return None;
        }
        let snapshot = self.snapshot();
        let summary = snapshot
            .sessions
            .iter()
            .find(|summary| &summary.key == session)?;
        Some(OperationTarget::new(
            session.clone(),
            summary.binding,
            snapshot.epoch,
        ))
    }

    /// Subscribes to future snapshots.
    #[must_use]
    pub fn subscribe(&self) -> watch::Receiver<Arc<ServerSnapshot>> {
        self.updates.clone()
    }

    /// Returns the current request-lifetime counters.
    ///
    /// `in_flight` excludes completed, aborted and panicked tasks once the
    /// actor has observed their settlement. It is a diagnostic, not a
    /// synchronization primitive: a request may settle immediately after a
    /// read.
    #[must_use]
    pub fn request_stats(&self) -> RequestStats {
        use std::sync::atomic::Ordering::Relaxed;

        RequestStats {
            in_flight: self.requests.in_flight.load(Relaxed),
            issued: self.requests.issued.load(Relaxed),
            retired: self.requests.retired.load(Relaxed),
            active: super::NETWORK_CONCURRENCY
                .saturating_sub(self.requests.budget.available_permits()),
            waiting: self.requests.waiting.load(Relaxed),
            urgent_waiting: URGENT_PENDING_LIMIT
                .saturating_sub(self.requests.urgent_queue.available_permits()),
            scenario_waiting: SCENARIO_PENDING_LIMIT
                .saturating_sub(self.requests.scenario_queue.available_permits()),
            urgent_active: URGENT_CONCURRENCY
                .saturating_sub(self.requests.urgent_budget.available_permits()),
            scenario_active: SCENARIO_CONCURRENCY
                .saturating_sub(self.requests.scenario_budget.available_permits()),
            local_overloads: self.requests.local_overloads.load(Relaxed),
            completion_depth: self.requests.completion_depth.load(Relaxed),
            max_dispatch_ns: self.requests.max_dispatch_ns.load(Relaxed),
            advisory_backpressure: self.requests.advisory_backpressure.load(Relaxed),
        }
    }
}

/// Starts one independent server supervisor.
///
/// The task owns the client, canonical conversation, projection and pending
/// interactions. UI code only receives immutable snapshots and sends typed
/// commands through the returned handle.
#[must_use]
pub fn spawn(config: SupervisorConfig) -> ServerHandle {
    let server = config.server;
    let initial = Arc::new(ServerSnapshot {
        server,
        epoch: ConnectionEpoch::INITIAL,
        status: ConnectionStatus::Connecting,
        version: None,
        server_now_ms: 0,
        sessions: Arc::from(Vec::new()),
        resources: Arc::from(Vec::new()),
        models: Arc::from(Vec::new()),
        agents: Arc::from(Vec::new()),
        commands: Arc::from(Vec::new()),
        mcp_servers: Arc::from(Vec::new()),
        location_catalogs: std::sync::Arc::from(Vec::new()),
        capabilities: Capabilities::default(),
        prompt_policy: harness_api::PromptPolicy::default(),
        inbox: Arc::from(Vec::new()),
        active: None,
        compaction: None,
        goal: Default::default(),
        jobs: Default::default(),
        queue: None,
        turn_work: None,
        live: None,
        live_revision: 0,
        revert_phase: None,
        permissions: Arc::from(Vec::new()),
        location_forms: Arc::from(Vec::new()),
        forms: Arc::from(Vec::new()),
        shell_outputs: Arc::from(Vec::new()),
        last_error: None,
        diagnostics: Arc::from(Vec::new()),
        child_activity: BTreeMap::new(),
        transcript_revision: 0,
        sessions_revision: 0,
        resources_revision: 0,
        interactions_revision: 0,
        inbox_revision: 0,
        catalog_revision: 0,
        shell_output_revision: 0,
        connection_revision: 0,
        publication_revision: 0,
    });
    let (updates, updates_rx) = watch::channel(initial);
    let (commands, commands_rx) = mpsc::channel(64);
    let (inputs, inputs_rx) = mpsc::channel(512);
    let (completions, completions_rx) = mpsc::channel(COMPLETION_QUEUE);
    let (advisories, advisories_rx) = mpsc::channel(ADVISORY_QUEUE);
    let requests = Arc::new(RequestCounters::default());
    let updates_tx = updates.clone();
    let actor = Actor::new(
        config,
        updates,
        inputs,
        completions,
        advisories,
        requests.clone(),
    );
    let actor = Arc::new(tokio::sync::Mutex::new(Some(tokio::spawn(actor.run(
        commands_rx,
        inputs_rx,
        completions_rx,
        advisories_rx,
    )))));
    ServerHandle {
        server,
        commands,
        updates: updates_rx,
        updates_tx,
        requests,
        actor,
    }
}

/// Whether a parent session's child activity is watched.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChildWatching {
    Watch,
    Unwatch,
}

/// Whether a session is archived or restored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArchiveChange {
    Archive,
    Restore,
}
