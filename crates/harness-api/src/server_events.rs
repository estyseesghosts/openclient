//! The harness-neutral live event stream a supervisor consumes.
//!
//! One `ServerEvent` is one native event. An adapter decodes its own wire
//! format; the supervisor only decides what to re-read and what to apply.

use identity::FormId;
use identity::MessageId;
use identity::PermissionId;
use identity::ProjectId;
use identity::SessionId;

use crate::conversation::ConversationEvent;
use crate::conversation::DataValue;
use crate::conversation::Diagnostic;
use crate::conversation::TextKind;
use crate::interactions::FormInfo;
use crate::interactions::PermissionRequest;
use crate::models::McpStatus;
use crate::session_values::Delivery;
use crate::session_values::GoalState;
use crate::session_values::RevertState;

/// Server-reported activity of one session.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SessionStatus {
    /// No active execution.
    Idle,
    /// The server is running the session.
    Busy,
    /// The server will retry after a provider failure.
    Retry {
        /// Attempt number.
        attempt: u64,
        /// Human-readable reason.
        message: String,
        /// Millisecond timestamp of the next attempt.
        next_ms: u64,
    },
    /// A status this build does not interpret.
    Unknown,
}

/// A step in an execution's lifecycle.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExecutionPhase {
    /// Execution began.
    Started,
    /// Execution succeeded.
    Succeeded,
    /// Execution failed.
    Failed,
    /// Execution was interrupted.
    Interrupted,
}

/// Why translating content failed. An error means the owner must
/// re-read history; provenance stays in the type instead of a bare
/// string (OC-13#13).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ContentUpdateError {
    message: String,
}

impl ContentUpdateError {
    /// Builds a translation failure from its diagnostic text.
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
    /// The diagnostic text.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl std::fmt::Display for ContentUpdateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for ContentUpdateError {}
impl From<String> for ContentUpdateError {
    fn from(message: String) -> Self {
        Self::new(message)
    }
}
impl From<&str> for ContentUpdateError {
    fn from(message: &str) -> Self {
        Self::new(message)
    }
}

/// Why a ContentUpdate or ServerEvent is inconsistent.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EventMismatch {
    /// The translated change or event change belongs to another session.
    ChangeSession,
}

impl std::fmt::Display for EventMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ChangeSession => f.write_str("content change belongs to another session"),
        }
    }
}
impl std::error::Error for EventMismatch {}

/// Transcript content carried by an event.
///
/// Fields are public because adapters and tests across the workspace
/// construct and read these values directly; the session invariant
/// is owned by [`ContentUpdate::new`], which every adapter producer
/// now uses, and re-checked by [`ContentUpdate::validate`] at the
/// supervisor boundary. Literal construction must call `validate`.
#[derive(Clone, Debug, PartialEq)]
pub struct ContentUpdate {
    /// Owning session.
    pub session: SessionId,
    /// Owning message.
    pub message: MessageId,
    /// Whether this is a streamed fragment, which changes no usage figure.
    pub streamed: bool,
    /// The translated change. An error means the owner must re-read history;
    /// it is reported only for a session the client knows.
    pub event: Result<Option<ConversationEvent>, ContentUpdateError>,
}

/// How a [`ContentUpdate`] was delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartDelivery {
    /// A streamed fragment, which changes no usage figure.
    Streamed,
    /// A complete part, not a streamed fragment.
    Complete,
}

impl ContentUpdate {
    /// Builds an update, rejecting a translated change that belongs
    /// to another session (OC-13#13). The message id is the upstream
    /// native id and carries no session, so the session field is
    /// checked against the translated change when there is one.
    ///
    /// # Errors
    ///
    /// Returns [`EventMismatch::ChangeSession`] when the translated change
    /// belongs to another session than `session`.
    pub fn new(
        session: SessionId,
        message: MessageId,
        delivery: PartDelivery,
        event: Result<Option<ConversationEvent>, ContentUpdateError>,
    ) -> Result<Self, EventMismatch> {
        let update = Self {
            session,
            message,
            streamed: delivery == PartDelivery::Streamed,
            event,
        };
        update.validate()?;
        Ok(update)
    }

    /// Re-checks a literal-built update for session agreement.
    ///
    /// # Errors
    ///
    /// Returns [`EventMismatch::ChangeSession`] when the translated change
    /// belongs to another session.
    pub fn validate(&self) -> Result<(), EventMismatch> {
        if let Ok(Some(event)) = &self.event {
            if let Some(key) = event.change().session() {
                if key.session() != &self.session {
                    return Err(EventMismatch::ChangeSession);
                }
            }
        }
        Ok(())
    }
}

/// How serious a server notice is, as the server reports it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[non_exhaustive]
pub enum NoticeSeverity {
    /// Informational; never presented as a failure.
    Info,
    /// Something went wrong but the server kept going.
    Warning,
    /// A failure the person may need to act on.
    Error,
}

/// A server catalog a non-session event reports as changed.
///
/// Catalogs are per location, and the event names no location, so an owner
/// re-reads the kind for every location it caches.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CatalogChangeKind {
    /// The chat model catalog.
    Models,
    /// The agent catalog.
    Agents,
    /// The named-command catalog.
    Commands,
    /// The MCP server catalog. `mcp.resources.changed` shares this kind
    /// today: the runtime caches MCP server status but no per-location
    /// resource catalog, so a distinct kind would have no consumer yet.
    Mcp,
    /// The per-location skill catalog, as `skills/changed` or
    /// `skill.updated` reports it.
    Skills,
    /// A catalog-shaped event this build does not refresh. The string is the
    /// server's event kind, retained for diagnostics.
    Other(String),
}

/// What an event means for client state other than transcript content.
#[derive(Clone, Debug, PartialEq)]
pub enum ServerChange {
    /// A session asked for a permission.
    PermissionAsked(PermissionRequest),
    /// A permission request was answered.
    PermissionReplied {
        /// Owning session.
        session: SessionId,
        /// Answered request.
        request: PermissionId,
    },
    /// A session asked a form.
    FormCreated(FormInfo),
    /// A form of a session was answered.
    FormReplied {
        /// Owning session.
        session: SessionId,
        /// Answered form.
        form: FormId,
    },
    /// A form of a session was cancelled.
    FormCancelled {
        /// Owning session.
        session: SessionId,
        /// Cancelled form.
        form: FormId,
    },
    /// Forms owned by a location rather than a session changed. The event does
    /// not name the location, so every known location is listed again.
    LocationFormsChanged {
        /// Whether a form appeared, which proves the server reports them live.
        created: bool,
    },
    /// An input entered a session's server queue.
    InboxEnqueued {
        /// Owning session.
        session: SessionId,
    },
    /// A queued input was delivered to the transcript.
    InboxDelivered {
        /// Owning session.
        session: SessionId,
        /// Delivered input, whose message reuses the identity.
        input: MessageId,
    },
    /// A queued input was cancelled.
    InboxCancelled {
        /// Owning session.
        session: SessionId,
        /// Cancelled input.
        input: MessageId,
    },
    /// A queued input changed delivery mode.
    InboxDeliveryChanged {
        /// Owning session.
        session: SessionId,
        /// Changed input.
        input: MessageId,
        /// New mode, or `None` for one this build does not interpret.
        delivery: Option<Delivery>,
    },
    /// A session's queue changed in a way the server did not name per
    /// input (its queued and steered counts moved, or a prompt was
    /// admitted). The owner re-reads the session's queue; nothing else is
    /// implied.
    InboxChanged {
        /// Owning session.
        session: SessionId,
    },
    /// A rewind was staged.
    RevertStaged {
        /// Owning session.
        session: SessionId,
        /// Staged state.
        revert: RevertState,
    },
    /// A staged rewind was cleared.
    RevertCleared {
        /// Owning session.
        session: SessionId,
    },
    /// A staged rewind was committed.
    RevertCommitted {
        /// Owning session.
        session: SessionId,
    },
    /// A shell started or ended.
    ShellChanged {
        /// Owning session.
        session: SessionId,
    },
    /// A session's goal changed or was cleared.
    GoalChanged {
        /// Owning session.
        session: SessionId,
        /// New goal.
        goal: Option<GoalState>,
    },
    /// A session's token-accounted goal changed or was cleared.
    NativeGoalChanged {
        session: SessionId,
        goal: Option<crate::NativeGoal>,
    },
    /// The permission mode a session runs under changed, whoever changed it.
    PermissionModeChanged {
        /// Owning session.
        session: SessionId,
        /// The mode now in effect.
        mode: crate::PermissionMode,
    },
    /// Lifetime session usage changed. Carries the whole figure, so the
    /// latest reading replaces the previous one rather than adding to it.
    UsageUpdated {
        /// Owning session.
        session: SessionId,
        /// Lifetime cost.
        cost: f64,
        /// Lifetime tokens.
        tokens: crate::conversation::Usage,
    },
    /// A message's canonical content changed after it was delivered. Only
    /// that message is stale; the rest of the session is still current.
    MessageStale {
        /// Owning session.
        session: SessionId,
        /// The message to re-read.
        message: MessageId,
    },
    /// A session's canonical messages changed without naming one message
    /// (for example a durable tool call saved at start). Only that session's
    /// transcript needs re-reading.
    SessionMessagesStale {
        /// Owning session.
        session: SessionId,
    },
    /// Summary text of a running compaction, streamed ephemerally. It is
    /// progress only; the committed result arrives as `CompactionEnded`.
    CompactionProgress {
        /// Owning session.
        session: SessionId,
        /// Incremental summary text.
        text: String,
    },
    /// A compaction began.
    CompactionStarted {
        /// Owning session.
        session: SessionId,
        /// Queued input it came from, when requested.
        input: Option<MessageId>,
    },
    /// A compaction replaced the context.
    CompactionEnded {
        /// Owning session.
        session: SessionId,
    },
    /// A compaction failed.
    CompactionFailed {
        /// Owning session.
        session: SessionId,
        /// Server reason.
        reason: String,
        /// Queued input it came from, when requested.
        input: Option<MessageId>,
    },
    /// A session's activity was reported.
    SessionStatus {
        /// Owning session.
        session: SessionId,
        /// Reported activity.
        status: SessionStatus,
    },
    /// A session's execution lifecycle advanced.
    SessionExecution {
        /// Owning session.
        session: SessionId,
        /// Reached phase.
        phase: ExecutionPhase,
    },
    /// A session was created.
    SessionCreated,
    /// A session moved to another project or directory.
    SessionMoved {
        /// Moved session.
        session: SessionId,
        /// New project.
        project: ProjectId,
        /// New directory, in the harness's spelling.
        directory: String,
    },
    /// A session was deleted.
    SessionDeleted {
        /// Deleted session.
        session: SessionId,
    },
    /// A session was archived or restored.
    SessionArchived {
        /// Owning session.
        session: SessionId,
        /// Whether it is now archived.
        archived: bool,
    },
    /// A session was renamed.
    SessionRenamed {
        /// Owning session.
        session: SessionId,
        /// New title.
        title: String,
    },
    /// A session's turn ended.
    SessionIdle {
        /// Owning session.
        session: SessionId,
    },
    /// A tool was called, which can start a background job.
    ToolCalled {
        /// Owning session.
        session: SessionId,
    },
    /// A tool finished, which can end a background job.
    ToolFinished {
        /// Owning session.
        session: SessionId,
    },
    /// The plan of one turn, replacing any earlier one.
    TurnPlan {
        /// Owning session.
        session: SessionId,
        /// Turn the plan belongs to.
        turn: String,
        /// Why the plan changed, when said.
        explanation: Option<String>,
        /// Steps in order.
        steps: Vec<PlanStep>,
    },
    /// The file changes of one turn so far, replacing any earlier snapshot.
    TurnDiff {
        /// Owning session.
        session: SessionId,
        /// Turn the changes belong to.
        turn: String,
        /// Unified diff text, possibly truncated.
        diff: String,
    },
    /// Ephemeral streamed text of the in-flight response. Live frames carry
    /// no message or part identity, so this is not transcript content: it
    /// updates a live region and is replaced by the committed entry when the
    /// response lands. The kind says whether the block is answer text or
    /// reasoning. The turn is the running turn when the adapter knows one,
    /// else None (for example after attaching mid-turn). Arrival order is
    /// preserved across live variants.
    LiveTextDelta {
        /// Owning session.
        session: SessionId,
        /// Running turn, when known.
        turn: Option<String>,
        /// Block index within the in-flight response.
        block_index: u32,
        /// Answer text or reasoning.
        kind: TextKind,
        /// Appended text.
        delta: String,
    },
    /// One streamed fragment of a tool call's partial input. The first
    /// fragment for a block starts the call on a live region; later ones
    /// extend it. There is no live finished frame: the committed tool
    /// events settle the call.
    LiveToolInputDelta {
        /// Owning session.
        session: SessionId,
        /// Running turn, when known.
        turn: Option<String>,
        /// Block index within the in-flight response.
        block_index: u32,
        /// Tool name for the block, when the server sent one.
        tool_name: Option<String>,
        /// Appended partial input (often partial JSON).
        delta: String,
    },
    /// Output produced by a running tool, streamed while it runs. The
    /// committed tool result supplies canonical output later, so this is a
    /// tail for a live region, not stored content.
    LiveToolOutput {
        /// Owning session.
        session: SessionId,
        /// Running turn, when known.
        turn: Option<String>,
        /// Native tool call id the output belongs to.
        tool_call_id: String,
        /// Output chunk.
        delta: String,
    },
    /// The session's live activity line changed, or was cleared when the
    /// text is None.
    LiveActivity {
        /// Owning session.
        session: SessionId,
        /// Running turn, when known.
        turn: Option<String>,
        /// New activity text, or None to clear.
        text: Option<String>,
    },
    /// A background task's live activity line changed, or was cleared when
    /// the text is None.
    LiveTaskActivity {
        /// Owning session.
        session: SessionId,
        /// Running turn, when known.
        turn: Option<String>,
        /// Native background task id.
        task: String,
        /// New activity text, or None to clear.
        text: Option<String>,
    },
    /// A new model response began streaming. Live blocks shown for the
    /// previous response are discarded.
    LiveStreamStarted {
        /// Owning session.
        session: SessionId,
        /// Running turn, when known.
        turn: Option<String>,
    },
    /// The in-flight stream was discarded (for example on retry). Live
    /// blocks shown since the stream started are discarded; later deltas
    /// rebuild them.
    LiveStreamReset {
        /// Owning session.
        session: SessionId,
        /// Running turn, when known.
        turn: Option<String>,
    },
    /// Renderable output a core command produced outside the transcript: a
    /// text view, a diff view that names no known turn, or a view kind this
    /// build does not interpret. A diff view with a known turn and a
    /// non-empty body goes to TurnDiff instead. Nothing here is stored as
    /// history; a consumer renders it (for example as a transient
    /// command-output region) and may discard it.
    CommandOutput {
        /// Owning session.
        session: SessionId,
        /// Running turn, when known.
        turn: Option<String>,
        /// What kind of view this is.
        kind: CommandOutputKind,
        /// View title as the server sent it.
        title: String,
        /// View body as the server sent it (already truncated by the server
        /// where it truncates).
        body: String,
        /// Free-form view metadata, in neutral form.
        meta: DataValue,
    },
    /// An MCP server of a session changed state, so a server dying
    /// mid-session is visible without re-listing the catalog.
    McpServerChanged {
        /// Owning session.
        session: SessionId,
        /// Native MCP server name.
        server: String,
        /// Reported state, in neutral words.
        status: McpStatus,
        /// Failure or other detail, when reported.
        detail: Option<String>,
        /// Tool count after a successful start, when reported.
        tool_count: Option<u64>,
    },
    /// A long-lived resource of a session started or ended
    /// (a process, a worktree, and kinds this build does not name).
    /// Child-session resources keep the ToolCalled/ToolFinished hint.
    ResourceChanged {
        /// Owning session.
        session: SessionId,
        /// Resource kind as reported (proc, worktree, ...).
        kind: String,
        /// Resource identity as reported.
        id: String,
        /// Human name, on start when reported.
        name: Option<String>,
        /// Outcome word (exited, killed, failed, ...), on end.
        outcome: Option<String>,
    },
    /// A note a harness injected into a conversation at a step
    /// boundary. It is a system-to-agent note, not transcript
    /// content: history projection does not turn it into an entry,
    /// but the live event carries it so a consumer may show it.
    TurnNote {
        /// Owning session.
        session: SessionId,
        /// Note source as reported (bg-shell, subagent, mcp, ...).
        source: String,
        /// Reference the note names, when any.
        reference: Option<String>,
        /// Note text.
        text: String,
    },
    /// A plan was proposed in a session. The plan is free text,
    /// not steps, so it does not become a TurnPlan.
    PlanProposed {
        /// Owning session.
        session: SessionId,
        /// Plan identity.
        plan_id: String,
        /// Plan text as proposed.
        text: String,
        /// Tool call that proposed the plan.
        tool_call_id: String,
    },
    /// A session's core process exited.
    CoreExited {
        /// Owning session.
        session: SessionId,
        /// Exit code, when the core exited normally.
        exit_code: Option<i64>,
        /// Signal number, when the core was killed.
        signal: Option<i64>,
        /// Whether a turn was running at the time.
        during_turn: bool,
    },
    /// A working-tree checkpoint was taken in a session.
    CheckpointTaken {
        /// Owning session.
        session: SessionId,
        /// Checkpoint identity.
        checkpoint_id: String,
        /// Why the checkpoint was taken.
        reason: String,
        /// Turn the checkpoint belongs to, when reported.
        turn_id: Option<String>,
    },
    /// Files were restored to a checkpoint (an undo, or a redo
    /// when redo is true).
    CheckpointRestored {
        /// Owning session.
        session: SessionId,
        /// Checkpoint restored from.
        from_checkpoint: String,
        /// Checkpoint whose tree was restored.
        to_checkpoint: String,
        /// True for a redo.
        redo: bool,
        /// Whether conflicts were overridden.
        forced: bool,
        /// Conflicting paths named by the server.
        conflicts: Vec<String>,
    },
    /// A session was rewound by forking.
    SessionRewound {
        /// Owning session (the source).
        session: SessionId,
        /// Turn rewound to.
        to_turn_id: String,
        /// Fork point seq in the source session.
        fork_seq: i64,
        /// New forked session id, in native spelling, when forked.
        new_sid: Option<String>,
        /// Checkpoint restored in the new session, when any.
        restored_checkpoint: Option<String>,
    },
    /// A server catalog changed outside any session. The owner re-reads
    /// that kind for each location it caches instead of reloading all server
    /// state; a kind with no catalog here is retained and ignored.
    CatalogChanged {
        /// Which catalog changed.
        kind: CatalogChangeKind,
        /// Native MCP server name, when the event names one.
        server: Option<String>,
    },
    /// The account the server acts under changed.
    AccountChanged,
    /// Server state changed broadly enough to re-read it.
    Reload,
    /// A notice the server sent this connection outside any transcript
    /// entry. An error is the connection's own last error; a lesser
    /// severity stays a bounded diagnostic.
    Notice {
        /// How serious the server says the notice is.
        severity: NoticeSeverity,
        /// The notice text as the server sent it.
        text: String,
    },
    /// A known event kind whose payload did not decode.
    Undecodable(String),
    /// An event kind the adapter does not recognize. The string is the
    /// server's event `type`, retained so the diagnostic can name it; the
    /// payload itself is never carried here.
    Unknown(String),
    /// A bounded diagnostic about one session's live stream: a frame the
    /// adapter could not place, which the session's store records beside its
    /// transcript instead of dropping it silently.
    SessionDiagnostic {
        /// Owning session.
        session: SessionId,
        /// What the adapter could not place.
        diagnostic: Diagnostic,
    },
    /// Nothing beyond any transcript content.
    Other,
}

impl ServerChange {
    /// The session this change names, when it names one.
    #[must_use]
    pub fn session(&self) -> Option<&SessionId> {
        match self {
            Self::PermissionAsked(request) => Some(&request.session_id),
            Self::PermissionReplied { session, .. }
            | Self::FormReplied { session, .. }
            | Self::FormCancelled { session, .. }
            | Self::InboxEnqueued { session, .. }
            | Self::SessionDiagnostic { session, .. } => Some(session),
            Self::FormCreated(form) => Some(&form.session_id),
            _ => None,
        }
    }
}

/// One live event.
///
/// Fields are public on the same terms as [`ContentUpdate`]: the
/// change/content session agreement is owned by
/// [`ServerEvent::new`], used by every adapter producer, and
/// re-checked by [`ServerEvent::validate`] when the supervisor
/// ingests the event. Literal construction must call `validate`.
#[derive(Clone, Debug, PartialEq)]
pub struct ServerEvent {
    /// Server timestamp in milliseconds, when provided.
    pub created: Option<f64>,
    /// State the event changes.
    pub change: ServerChange,
    /// Transcript content the event carries.
    pub content: Option<ContentUpdate>,
}

impl ServerEvent {
    /// Builds an event, rejecting content that disagrees with the
    /// change about which session it belongs to (OC-13#13).
    ///
    /// # Errors
    ///
    /// Returns [`EventMismatch`] when the content or its change belongs to
    /// another session.
    pub fn new(
        created: Option<f64>,
        change: ServerChange,
        content: Option<ContentUpdate>,
    ) -> Result<Self, EventMismatch> {
        let event = Self {
            created,
            change,
            content,
        };
        event.validate()?;
        Ok(event)
    }

    /// Re-checks a literal-built event for session agreement.
    ///
    /// # Errors
    ///
    /// Returns [`EventMismatch`] when the content fails its own check or
    /// belongs to another session than the change.
    pub fn validate(&self) -> Result<(), EventMismatch> {
        if let Some(content) = &self.content {
            content.validate()?;
            if let Some(session) = self.change.session() {
                if session != &content.session {
                    return Err(EventMismatch::ChangeSession);
                }
            }
        }
        Ok(())
    }

    /// The session whose canonical messages may have changed without this
    /// event carrying them.
    #[must_use]
    pub const fn history_hint(&self) -> Option<&SessionId> {
        match &self.change {
            ServerChange::InboxDelivered { session, .. }
            | ServerChange::SessionIdle { session }
            | ServerChange::ShellChanged { session }
            | ServerChange::PermissionModeChanged { session, .. }
            | ServerChange::CompactionStarted { session, .. }
            | ServerChange::CompactionEnded { session }
            | ServerChange::CompactionFailed { session, .. }
            | ServerChange::RevertCommitted { session }
            | ServerChange::CheckpointRestored { session, .. }
            | ServerChange::SessionRewound { session, .. }
            | ServerChange::CoreExited { session, .. } => Some(session),
            _ => None,
        }
    }
}

/// What kind of command-output view a server sent.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CommandOutputKind {
    /// Plain text.
    Text,
    /// A git-style unified diff.
    Diff,
    /// A view kind this build does not interpret. The string is the
    /// server's kind, retained so a consumer can still render the body.
    Other(String),
}
/// Where one plan step stands.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PlanStepStatus {
    /// Not started.
    Pending,
    /// Being worked on.
    InProgress,
    /// Done.
    Completed,
}

/// One step of a turn's plan.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlanStep {
    /// What the step is.
    pub text: String,
    /// Where it stands.
    pub status: PlanStepStatus,
}

#[cfg(test)]
mod tests {
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::*;

    fn key(session: &str) -> SessionKey {
        SessionKey::new(
            ServerId::new(),
            SessionId::try_new(session).expect("session id"),
        )
    }

    #[test]
    fn constructors_reject_session_disagreement() {
        // Regression for OC-13#13.
        let first = key("ses_one");
        let second = key("ses_two");
        let message = MessageId::try_new("msg").expect("message");
        // A translated change for ses_two inside a ses_one update.
        let foreign = crate::conversation::ConversationEvent::new(
            None,
            crate::conversation::ConversationChange::EntryRemoved(
                crate::identity::ItemId::try_new(second.clone(), None, "item").expect("item"),
            ),
        )
        .expect("event");
        let wrong = ContentUpdate::new(
            first.session().clone(),
            message.clone(),
            PartDelivery::Complete,
            Ok(Some(foreign)),
        );
        assert_eq!(wrong, Err(EventMismatch::ChangeSession));
        let content = ContentUpdate::new(
            first.session().clone(),
            message,
            PartDelivery::Complete,
            Ok(None),
        )
        .expect("agreeing update");
        let event = ServerEvent::new(
            None,
            ServerChange::InboxEnqueued {
                session: second.session().clone(),
            },
            Some(content),
        );
        assert_eq!(event, Err(EventMismatch::ChangeSession));
        let agreeing = ServerEvent::new(
            None,
            ServerChange::InboxEnqueued {
                session: first.session().clone(),
            },
            Some(
                ContentUpdate::new(
                    first.session().clone(),
                    MessageId::try_new("msg").expect("message"),
                    PartDelivery::Complete,
                    Ok(None),
                )
                .expect("agreeing update"),
            ),
        );
        assert!(agreeing.is_ok());
    }

    #[test]
    fn session_diagnostics_name_their_session() {
        let diagnostic = Diagnostic::new("tool-output".to_owned(), "call-1".to_owned(), false)
            .expect("small diagnostic");
        let change = ServerChange::SessionDiagnostic {
            session: SessionId::try_new("s1").expect("session id"),
            diagnostic,
        };
        assert_eq!(
            change.session().map(SessionId::as_str),
            Some("s1"),
            "a session diagnostic must route to its session"
        );
    }
}
