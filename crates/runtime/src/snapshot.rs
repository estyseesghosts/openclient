//! Immutable snapshots published by a server supervisor.

use harness_api::Feature;
use std::collections::BTreeMap;
use std::sync::Arc;

use harness_api::AgentInfo;
use harness_api::CommandInfo;
use harness_api::FormInfo;
use harness_api::InboxUser;
use harness_api::McpServerInfo;
use harness_api::MentionDialect;
use harness_api::ModelInfo;
use harness_api::ModelRef;
use harness_api::PermissionRequest;
use harness_api::PromptPolicy;
use harness_api::RewindModel;
use harness_api::SessionOutcome;
use harness_api::SkillSummary;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::LocationKey;
use identity::LocationTarget;
use identity::OperationTarget;
use identity::ProjectId;
use identity::ServerId;
use identity::SessionKey;

/// Availability of one server connection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectionStatus {
    /// A connection attempt is in progress.
    Connecting,
    /// The connection is live.
    Ready,
    /// The connection failed and a reconnect is scheduled.
    Offline,
    /// The credential was rejected.
    Unauthorized,
    /// The server does not speak the pinned v2 contract.
    Incompatible,
    /// The supervisor was shut down.
    Stopped,
}

/// How far one feature can be relied on right now.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Capability {
    /// The harness does not offer it.
    Unsupported,
    /// Offered, but there is no connection to use it on.
    Offline,
    /// Offered and connected; no use of it has succeeded yet.
    Unproven,
    /// It has returned a usable result from this server.
    Ready,
}

/// The capability masks hold one bit per [`Feature`] in a `u64`. Adding a
/// variant past the sixty-fourth would shift by sixty-four or more, which
/// panics in debug builds and aliases silently in release ones, so the count
/// is a compile-time obligation here rather than a runtime surprise. The
/// masks were widened from `u32` when the thirty-third feature arrived.
/// Sixty-four variants still fit: their discriminants run from zero to
/// sixty-three.
const _: () = assert!(
    harness_api::FEATURES.len() <= u64::BITS as usize,
    "capability bitmask overflow: Feature variants must fit in a u64 mask"
);

/// The bit for one feature, or zero when the discriminant no longer fits.
const fn feature_bit(feature: Feature) -> u64 {
    match 1_u64.checked_shl(feature as u32) {
        Some(bit) => bit,
        None => 0,
    }
}

impl Capability {
    /// Why the feature cannot be used, when it cannot.
    #[must_use]
    pub const fn reason(self) -> Option<&'static str> {
        match self {
            Self::Unsupported => Some("this harness does not support the action"),
            Self::Offline => Some("server is offline"),
            Self::Unproven | Self::Ready => None,
        }
    }
}

/// Per-feature support, evidence and readiness of one server.
///
/// Support is declared by the adapter. Evidence is never a version-number
/// guess: it is recorded only after the operation returned a usable result.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Capabilities {
    supported: u64,
    proven: u64,
    online: bool,
}

impl Capabilities {
    /// The state of one feature.
    #[must_use]
    pub const fn state(self, feature: Feature) -> Capability {
        let bit = feature_bit(feature);
        if self.supported & bit == 0 {
            Capability::Unsupported
        } else if !self.online {
            Capability::Offline
        } else if self.proven & bit == 0 {
            Capability::Unproven
        } else {
            Capability::Ready
        }
    }

    pub(crate) fn declare(&mut self, feature: Feature, supported: Support) {
        let supported = supported == Support::Supported;
        set_bit(&mut self.supported, feature, supported);
    }

    pub(crate) fn record(&mut self, feature: Feature, proven: Proof) {
        let proven = proven == Proof::Proven;
        set_bit(&mut self.proven, feature, proven);
    }

    pub(crate) fn connected(mut self, online: bool) -> Self {
        self.online = online;
        self
    }
}

fn set_bit(mask: &mut u64, feature: Feature, value: bool) {
    let bit = feature_bit(feature);
    if value {
        *mask |= bit;
    } else {
        *mask &= !bit;
    }
}

/// Current activity of one session as reported by the server.
///
/// This is owned by the runtime, never inferred by a renderer from a spinner,
/// the selected conversation or a pending prompt. `Unknown` is deliberately
/// distinct from `Idle`: a client that has no status observation must not claim
/// the session is finished.
#[non_exhaustive]
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum SessionActivity {
    /// The server reports no active execution.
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
    /// No observation for this connection generation, or an uninterpreted
    /// status family.
    #[default]
    Unknown,
}

impl SessionActivity {
    /// Whether the session is currently doing work (including a scheduled
    /// retry).
    #[must_use]
    pub const fn is_working(&self) -> bool {
        matches!(self, Self::Busy | Self::Retry { .. })
    }

    /// Converts one reported status.
    #[must_use]
    pub fn from_status(status: &harness_api::SessionStatus) -> Self {
        match status {
            harness_api::SessionStatus::Idle => Self::Idle,
            harness_api::SessionStatus::Busy => Self::Busy,
            harness_api::SessionStatus::Retry {
                attempt,
                message,
                next_ms,
            } => Self::Retry {
                attempt: *attempt,
                message: message.clone(),
                next_ms: *next_ms,
            },
            harness_api::SessionStatus::Unknown => Self::Unknown,
        }
    }
}

/// Terminal result of the last execution, separate from current activity.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExecutionResult {
    /// The execution succeeded.
    Succeeded,
    /// The execution failed.
    Failed,
    /// The execution was interrupted.
    Interrupted,
    /// A result family this build does not interpret.
    Unknown,
}

impl ExecutionResult {
    /// Converts a decoded execution phase; `Started` has no terminal result.
    #[must_use]
    pub const fn from_phase(phase: harness_api::ExecutionPhase) -> Option<Self> {
        match phase {
            harness_api::ExecutionPhase::Started => None,
            harness_api::ExecutionPhase::Succeeded => Some(Self::Succeeded),
            harness_api::ExecutionPhase::Failed => Some(Self::Failed),
            harness_api::ExecutionPhase::Interrupted => Some(Self::Interrupted),
        }
    }

    /// Converts the outcome advertised in a session summary.
    #[must_use]
    pub const fn from_outcome(outcome: harness_api::SessionOutcome) -> Self {
        match outcome {
            harness_api::SessionOutcome::Succeeded => Self::Succeeded,
            harness_api::SessionOutcome::Failed => Self::Failed,
            harness_api::SessionOutcome::Interrupted => Self::Interrupted,
            harness_api::SessionOutcome::Unknown => Self::Unknown,
        }
    }
}

/// Kind of a benign protocol diagnostic retained on the snapshot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DiagnosticKind {
    /// The server sent an event kind this build does not recognize.
    UnknownEvent,
    /// An adapter reported a session-scoped diagnostic while that session had
    /// no loaded view, so it is kept on the connection rather than the
    /// transcript.
    SessionDiagnostic,
    /// The server sent an info or warning notice. Errors are never filed
    /// here; they become the connection's last error instead.
    DaemonNotice,
}

/// One bounded diagnostic for `/status` and logs. Never a user notice:
/// carrying the event's `type` string lets a later build implement it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Diagnostic {
    /// What happened.
    pub kind: DiagnosticKind,
    /// Safe text: the event type, never its payload.
    pub text: String,
    /// Server clock reading when it was observed, epoch milliseconds.
    pub at_ms: i64,
}

/// What a running child session is doing right now, published only while
/// its parent opts into child watching (`ServerHandle::watch_children`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChildActivity {
    /// Qualified child session.
    pub session: SessionKey,
    /// Label of the newest running tool in the child's projection.
    pub label: Option<String>,
    /// Category of that tool, when known.
    pub category: Option<projection::ToolCategory>,
    /// Tool calls counted from the child's loaded messages.
    pub tool_calls: u64,
}

/// One session summary in the server's list order.
#[derive(Clone, Debug, PartialEq)]
pub struct SessionSummary {
    /// Staged, uncommitted revert, when the server holds one.
    pub revert: Option<harness_api::RevertState>,
    /// Qualified session identity.
    pub key: SessionKey,
    /// Display title.
    pub title: String,
    /// Server project identifier.
    pub project_id: ProjectId,
    /// Server location spelling.
    pub location: String,
    /// Parent session for a subagent session.
    pub parent: Option<identity::SessionId>,
    /// Last update time, milliseconds since the epoch.
    pub updated_ms: i64,
    /// Server-reported selected agent.
    pub agent: Option<String>,
    /// Server-reported selected model.
    pub model: Option<ModelRef>,
    /// Effective permission policy, when the harness reported one.
    pub permission_policy: Option<harness_api::PermissionPolicy>,
    /// Agent switch recorded but not yet in effect, when the
    /// server reports one; applied by the next user message.
    pub pending_agent: Option<String>,
    /// Model switch recorded but not yet in effect, when the
    /// server reports one; applied by the next user message.
    pub pending_model: Option<ModelRef>,
    /// Accumulated cost in US dollars, when the harness reports one.
    /// `None` means not reported, never a reported zero.
    pub cost: Option<f64>,
    /// Accumulated token usage.
    pub tokens: harness_api::Usage,
    /// Terminal outcome of the last execution, when settled.
    pub outcome: Option<SessionOutcome>,
    /// Whether the server has recorded a view.
    pub viewed: bool,
    /// The server-reported idle transition a view receipt must name.
    ///
    /// A view recorded against an older transition cannot mark a newer idle
    /// state as read.
    pub idle_ms: Option<f64>,
    /// When the server reports the current execution began, in milliseconds
    /// since the epoch; `None` when not reported.
    pub busy_ms: Option<f64>,
    /// Current server-reported activity.
    pub activity: SessionActivity,
    /// Terminal result of the last execution, when the server reported one.
    pub last_execution: Option<ExecutionResult>,
    /// Server event time that produced `activity`; zero means the initial
    /// reconcile or an event without a timestamp.
    pub status_observed_ms: i64,
    /// Whether the server currently reports the session as busy.
    ///
    /// Compatibility projection over `activity`; new code should read
    /// `activity` directly.
    pub busy: bool,
    /// Whether the session is archived.
    pub archived: bool,
    /// Current project/location binding revision for this session.
    ///
    /// Captured targets for a non-active session use this value so one
    /// session's move cannot invalidate a sibling's action.
    pub binding: BindingRevision,
    /// The permission mode the server reported for this session, when any.
    pub permission_mode: Option<harness_api::PermissionMode>,
}

/// How one session's detailed transcript is currently owned.
///
/// The catalog summary always survives; a detailed store, projection and
/// rendered rows exist only for a session that has been explicitly acquired.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum TranscriptState {
    /// Only the lightweight catalog summary is retained.
    #[default]
    Summarized,
    /// A detailed transcript view is materialized for this session.
    Materialized,
    /// The session's detailed view is resident but another route is selected.
    Resident,
    /// A first-page read is populating the selected detailed view.
    Loading,
    /// A retained view belongs to an older connection or binding revision.
    Stale,
    /// A detailed view was materialized and then released; reload on demand.
    Released,
}

/// Freshness of one session's durable inbox.
///
/// `NotLoaded` is deliberately distinct from an authoritative empty inbox. A
/// renderer must not present an unread queue as empty.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum InboxState {
    /// The queue has never been read for this generation.
    #[default]
    NotLoaded,
    /// An authoritative read is in flight.
    Loading,
    /// The last read belongs to the current connection and binding.
    Loaded,
    /// The last read is older than the connection or binding, or an event
    /// invalidated it; a reload is required before treating it as authoritative.
    Stale,
    /// The last read failed; the queue state is unknown.
    Unavailable,
}

/// A revert request in flight, or one needing attention. The staged boundary
/// itself is [`SessionSummary::revert`].
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RevertPhase {
    /// Stage sent.
    Staging,
    /// Commit sent.
    Committing,
    /// Clear sent.
    Clearing,
    /// The server refused.
    Failed {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The result is not known; nothing is resent.
    Unknown {
        /// Safe diagnostic text.
        reason: String,
    },
}

/// The server's background jobs for one session, with their freshness.
#[non_exhaustive]
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum JobsState {
    /// Not read yet on this connection.
    #[default]
    Unavailable,
    /// The server has no job list. This is not the same as zero jobs.
    Unsupported,
    /// As the server last answered.
    Confirmed(Vec<harness_api::JobInfo>),
    /// Seen earlier; a newer answer has not arrived.
    Stale(Vec<harness_api::JobInfo>),
}

/// What is known about a session's native goal.
#[non_exhaustive]
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum NativeGoalState {
    /// Not read.
    #[default]
    Unknown,
    /// First read in flight.
    Loading,
    /// The server confirmed there is no goal.
    None,
    /// The server's current goal.
    Verified(harness_api::GoalState),
    /// The server confirmed a goal with token and time accounting.
    VerifiedTokenGoal(harness_api::NativeGoal),
    /// The current token-accounted goal could not be read.
    TokenGoalUnavailable {
        last_verified: harness_api::NativeGoal,
        reason: String,
    },
    /// The read failed. A previous goal may be shown, as out of date.
    Unavailable {
        /// The last goal the server confirmed, if it had one.
        last_verified: Option<harness_api::GoalState>,
        /// Safe diagnostic text.
        reason: String,
    },
}

/// What the server has proved about the latest compaction of one session.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CompactionPhase {
    /// Asked for or waiting in the inbox. Nothing has run yet.
    Requested,
    /// The summary is being produced.
    Running,
    /// The context was replaced.
    Completed,
    /// The context was not replaced.
    Failed {
        /// The server's reason.
        reason: String,
    },
    /// A lost reply or connection gap hides the outcome.
    Unknown,
}

/// Whether one session's captured actions can currently be dispatched.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionReadiness {
    /// The session is known and the connection can accept an action.
    Ready,
    /// No client is available.
    Offline,
    /// The catalog binding no longer matches the published session.
    Stale,
}

/// Lightweight ownership record for one session.
///
/// This is published for every catalog entry, whether or not its transcript is
/// materialized. It holds identity, binding, activity, pending-input summary,
/// operation readiness and unresolved work, never message history or rendered
/// rows.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SessionResource {
    /// Qualified session identity.
    pub key: SessionKey,
    /// Project/location binding revision the summary belongs to.
    pub binding: BindingRevision,
    /// Current server-reported activity.
    pub activity: SessionActivity,
    /// Detailed transcript ownership.
    pub transcript: TranscriptState,
    /// Last per-session history failure, if retained pages are stale.
    pub history_error: Option<String>,
    /// Inbox freshness.
    pub inbox: InboxState,
    /// Queued items when the inbox is authoritative; `None` when unread.
    pub queued: Option<usize>,
    /// Running background jobs, counted from the server's job list for this
    /// session. `None` means unknown: never read on this connection, stale,
    /// or unsupported by the server. `Some(0)` is a confirmed empty list.
    pub running_jobs: Option<usize>,
    /// Pending permissions for this session.
    pub pending_permissions: usize,
    /// Pending forms for this session.
    pub pending_forms: usize,
    /// Freshness of the session's permission and form lists, by category.
    pub pending_reads: PendingReads,
    /// Whether unresolved work needs attention before the session is settled.
    pub unresolved_work: bool,
    /// Whether a captured action can be dispatched now.
    pub readiness: SessionReadiness,
}

/// The currently open conversation. Cloning shares the row chunks and the
/// usage and response indexes, so a client can take a copy with different
/// rows (for a local echo) without copying the transcript.
#[derive(Clone)]
pub struct ActiveConversation {
    /// Qualified session identity.
    pub key: SessionKey,
    /// Target the UI must send with actions for this conversation.
    pub target: OperationTarget,
    /// Projection items in transcript order, shared in fixed-size chunks.
    pub items: projection::TranscriptRows,
    /// Whether an older history page can still be requested.
    pub older_available: bool,
    /// Usage figures read from the loaded messages.
    pub usage: Arc<projection::usage::MessageUsage>,
    /// Execution boundaries and complete responses over canonical history.
    pub responses: Arc<projection::responses::ResponseIndex>,
    /// Whether reconciliation is required before dangerous actions.
    pub requires_reconciliation: bool,
}

/// Immutable detail for one subscribed session. The chunked row sequence is
/// shared with the canonical resident projection and remains valid after later
/// updates.
#[derive(Clone, Debug)]
pub struct SessionViewSnapshot {
    /// Qualified session identity.
    pub key: SessionKey,
    /// Current ownership and freshness, or `None` after authoritative deletion.
    pub resource: Option<SessionResource>,
    /// Current captured operation target, absent after deletion.
    pub target: Option<OperationTarget>,
    /// Canonical projected rows, empty until history is loaded.
    pub items: projection::TranscriptRows,
    /// Whether an authoritative history page has been applied.
    pub history_loaded: bool,
    /// Whether older history can be requested.
    pub older_available: bool,
    /// Usage derived from this session's loaded canonical messages.
    pub usage: Arc<projection::usage::MessageUsage>,
    /// Execution boundaries and complete responses over canonical history.
    pub responses: Arc<projection::responses::ResponseIndex>,
    /// Whether the canonical store requires reconciliation.
    pub requires_reconciliation: bool,
    /// Last known jobs for this session.
    pub jobs: JobsState,
    /// Ephemeral live state of this session's in-flight turn, when one is
    /// streaming. Never transcript rows: the committed entry replaces it
    /// and a turn ending clears it.
    pub live: Option<Arc<LiveState>>,
    /// Monotonic revision of this subscription's observable state.
    pub revision: u64,
    /// Monotonic revision of its transcript rows.
    pub transcript_revision: u64,
}

/// A session view cannot be acquired for an unrecognized or foreign key.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum SessionViewError {
    /// The session is owned by a different server.
    #[error("session belongs to another server")]
    ForeignServer,
    /// The session is absent from the authoritative catalog.
    #[error("session is not in the server catalog")]
    UnknownSession,
    /// The supervisor stopped before completing the request.
    #[error("server supervisor has stopped")]
    SupervisorStopped,
}

impl std::fmt::Debug for ActiveConversation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ActiveConversation")
            .field("key", &self.key)
            .field("target", &self.target)
            .field("item_count", &self.items.len())
            .field("requires_reconciliation", &self.requires_reconciliation)
            .finish()
    }
}

/// A pending permission with the exact target required to answer it.
#[derive(Clone, Debug, PartialEq)]
pub struct PermissionView {
    /// Qualified request.
    pub request: PermissionRequest,
    /// Captured target for the reply.
    pub target: OperationTarget,
    /// Whether this record came from a replaced connection.
    pub stale: bool,
}

/// A pending location-owned form with the exact target required to answer it.
#[derive(Clone, Debug, PartialEq)]
pub struct LocationFormView {
    /// Qualified form.
    pub form: FormInfo,
    /// Location that owns the request.
    pub directory: LocationKey,
    /// Captured target for the reply.
    pub target: LocationTarget,
    /// Whether this record came from a replaced connection.
    pub stale: bool,
}

/// A pending form with the exact target required to answer it.
#[derive(Clone, Debug, PartialEq)]
pub struct FormView {
    /// Qualified form.
    pub form: FormInfo,
    /// Captured target for the reply.
    pub target: OperationTarget,
    /// Whether this record came from a replaced connection.
    pub stale: bool,
}

/// One live shell-output tail cached by the supervisor.
///
/// The key is the qualified session plus the server shell id, because two
/// servers may reuse the same shell id. `tail` is bounded for transcript
/// presentation; the inspector reads retained server output independently.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShellOutputView {
    /// Qualified owning session.
    pub session: SessionKey,
    /// Server shell identifier.
    pub shell_id: String,
    /// Bounded rolling tail used by the transcript row.
    pub tail: String,
    /// Absolute byte cursor after the last consumed output.
    pub cursor: u64,
    /// Total retained server size at the last read.
    pub size: u64,
    /// Whether the server truncated its retained output.
    pub truncated: bool,
}

/// Immutable view of one server, published after every material change.
#[derive(Clone, Debug)]
pub struct ServerSnapshot {
    /// Owning server.
    pub server: ServerId,
    /// Connection generation.
    pub epoch: ConnectionEpoch,
    /// Connection availability.
    pub status: ConnectionStatus,
    /// Server version, when known.
    pub version: Option<String>,
    /// Latest server-reported event time in epoch milliseconds, or zero while
    /// none has arrived. Time-of-day decisions use this, never the local clock.
    pub server_now_ms: i64,
    /// Session list in server order.
    pub sessions: Arc<[SessionSummary]>,
    /// Lightweight per-session ownership records, in catalog order.
    pub resources: Arc<[SessionResource]>,
    /// Chat model catalog for the active session's location.
    pub models: Arc<[ModelInfo]>,
    /// Agent catalog for the active session's location.
    pub agents: Arc<[AgentInfo]>,
    /// Named OpenCode command catalog for the active location.
    pub commands: Arc<[CommandInfo]>,
    /// MCP servers reported for the active location.
    pub mcp_servers: Arc<[McpServerInfo]>,
    /// Catalogs per location, for any session; most recently used last.
    pub location_catalogs: Arc<[LocationCatalog]>,
    /// Feature availability learned from this server.
    pub capabilities: Capabilities,
    /// Prompt admission, mention dialect and rewind model this harness
    /// reported for the current connection generation.
    ///
    /// Before a connection reports one, and for a harness that reports
    /// nothing, this is the fail-closed default: no attachments, typed
    /// text unchanged, no rewind. Frontends derive mention building and
    /// rewind preparation from it instead of assuming another harness'
    /// dialect.
    pub prompt_policy: PromptPolicy,
    /// Not-yet-delivered user inputs for the active session, oldest first.
    pub inbox: Arc<[InboxUser]>,
    /// Client-owned queue of the open conversation, once it has been read.
    pub queue: Option<ClientQueue>,
    /// Latest turn plan and changes of the open conversation.
    pub turn_work: Option<Arc<TurnWork>>,
    /// Ephemeral live state of the open conversation's in-flight turn
    /// (streamed text and tool input, running tool output, activity and
    /// task lines, and transient command output), when one is streaming.
    /// Never transcript rows or stored history.
    pub live: Option<Arc<LiveState>>,
    /// Bumped only when the open conversation's live state changes.
    pub live_revision: u64,
    /// Open conversation, if any.
    pub active: Option<Arc<ActiveConversation>>,
    /// Revert request state of the open conversation.
    pub revert_phase: Option<RevertPhase>,
    /// Background jobs of the open conversation.
    pub jobs: JobsState,
    /// Native goal of the open conversation.
    pub goal: NativeGoalState,
    /// Latest compaction of the open conversation, if one is known.
    pub compaction: Option<CompactionPhase>,
    /// Pending permissions.
    pub permissions: Arc<[PermissionView]>,
    /// Pending forms.
    pub forms: Arc<[FormView]>,
    /// Pending forms owned by a location rather than a session.
    pub location_forms: Arc<[LocationFormView]>,
    /// Bounded live tails for shells the supervisor is watching.
    pub shell_outputs: Arc<[ShellOutputView]>,
    /// Last sanitized error message, if any. Never includes response bodies.
    pub last_error: Option<String>,
    /// Activity of watched running child sessions, by qualified child key.
    ///
    /// Populated only while `ServerHandle::watch_children` is enabled for a
    /// parent; empty otherwise. Bounded to 8 children.
    pub child_activity: BTreeMap<SessionKey, ChildActivity>,
    /// Bounded benign protocol diagnostics, oldest first (at most 16).
    ///
    /// These are for `/status` and logs, not for notices: an event kind this
    /// client does not recognize is recorded here with its server `type`
    /// string instead of becoming a user-facing error. Payloads are never
    /// retained, only the type and its size class.
    pub diagnostics: Arc<[Diagnostic]>,
    /// Bumped only when the transcript rows change.
    pub transcript_revision: u64,
    /// Bumped only when the session list changes.
    pub sessions_revision: u64,
    /// Bumped only when a per-session ownership record changes.
    pub resources_revision: u64,
    /// Bumped only when pending permissions/forms change.
    pub interactions_revision: u64,
    /// Bumped only when the active session's inbox changes.
    pub inbox_revision: u64,
    /// Bumped only when the model or agent catalog changes.
    pub catalog_revision: u64,
    /// Bumped only when a watched shell's visible tail changes.
    pub shell_output_revision: u64,
    /// Bumped only when status, epoch, version or last_error changes.
    pub connection_revision: u64,
    /// Monotonic publication identity for this supervisor.
    ///
    /// Two snapshots from one supervisor are ordered by this value; a registry
    /// observation with a lower value is older even if delivery was reordered.
    pub publication_revision: u64,
}

/// What one streamed live block carries.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LiveBlockKind {
    /// Answer or reasoning text; the inner kind says which.
    Text(harness_api::TextKind),
    /// Partial input of a tool call, still streaming.
    ToolInput,
}

/// One accumulated streamed block of the in-flight response, in arrival
/// order. A block is created by its first delta and extended by later ones
/// with the same block index and kind.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LiveBlock {
    /// Index of the block within the in-flight response.
    pub block_index: u32,
    /// Text or tool-input content.
    pub kind: LiveBlockKind,
    /// Tool name of a tool-input block, when the server sent one.
    pub tool_name: Option<String>,
    /// Accumulated text, capped by the supervisor.
    pub text: String,
}

/// Output tail of one running tool, keyed by its native tool call id.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LiveToolTail {
    /// Native tool call id the output belongs to.
    pub tool_call_id: String,
    /// Accumulated output tail, capped by the supervisor.
    pub tail: String,
}

/// Activity line of one background task.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LiveTaskActivity {
    /// Native background task id.
    pub task: String,
    /// Current activity text.
    pub text: String,
}

/// Renderable output a core command produced outside the transcript,
/// carried intact from the harness-neutral event. Transient: a consumer
/// renders it and may discard it; it is never stored history.
#[derive(Clone, Debug, PartialEq)]
pub struct CommandOutputView {
    /// Running turn the output belongs to, when known.
    pub turn: Option<String>,
    /// What kind of view this is.
    pub kind: harness_api::CommandOutputKind,
    /// View title as the server sent it.
    pub title: String,
    /// View body as the server sent it.
    pub body: String,
    /// Free-form view metadata, in neutral form.
    pub meta: harness_api::DataValue,
}

/// Ephemeral state of one session's in-flight turn: the fold of its live
/// events since the last stream start, in arrival order.
///
/// This is the snapshot form of the harness-neutral live and
/// command-output events. It is never written to the transcript or to
/// storage; the committed entries replace it, and the session going idle
/// (or a terminal execution) clears it whole.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LiveState {
    /// Running turn these contents belong to, when one is known.
    pub turn: Option<String>,
    /// Current session activity line, when the server reports one.
    pub activity: Option<String>,
    /// Streamed answer, reasoning and tool-input blocks, in arrival order.
    pub blocks: Vec<LiveBlock>,
    /// Running tools' output tails, in first-output order.
    pub tool_tails: Vec<LiveToolTail>,
    /// Background task activity lines, most recently updated last.
    pub task_activities: Vec<LiveTaskActivity>,
    /// Transient command outputs of this turn, in arrival order.
    pub command_outputs: Vec<CommandOutputView>,
}

/// The latest plan and file changes a harness reported for one turn.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TurnWork {
    /// The turn both belong to.
    pub turn: String,
    /// Why the plan changed, when said.
    pub explanation: Option<String>,
    /// Plan steps in order.
    pub plan: Vec<harness_api::PlanStep>,
    /// Unified diff of the turn's file changes, possibly truncated.
    pub diff: Option<String>,
}

/// A client-owned queue as published.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClientQueue {
    /// The stored queue.
    pub record: Arc<storage_redb::QueueRecord>,
    /// Why nothing is being sent, including that nobody resumed it here.
    pub paused: Option<storage_redb::QueuePause>,
}

/// Whether one category of a session's pending input has been read.
///
/// `Unread` and `Failed` are distinct from a confirmed empty list: neither is
/// evidence that nothing is pending, and previously confirmed requests are
/// kept across a failure.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum PendingReadStatus {
    /// No list has been read for this session on this connection.
    #[default]
    Unread,
    /// The last list read succeeded; the published requests are authoritative.
    Confirmed,
    /// The last list read failed; published requests are the last confirmed
    /// ones plus anything learned from events since.
    Failed {
        /// HTTP status, when the server answered.
        status: Option<u16>,
        /// Transport or server diagnostic.
        message: String,
    },
}

/// Per-category pending-input read state for one session.
///
/// Permissions and forms come from independent endpoints, so one failing
/// never changes the other's status or contents.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PendingReads {
    /// Permission list freshness.
    pub permissions: PendingReadStatus,
    /// Session-owned form list freshness.
    pub forms: PendingReadStatus,
}

/// Freshness of one location's catalog.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum CatalogStatus {
    /// Never read on this connection. Any items are hints from an older read.
    #[default]
    Unloaded,
    /// A read is in flight.
    Loading,
    /// The last read succeeded; the items are authoritative for the location.
    Loaded,
    /// The last read failed; the items are the last loaded ones, if any.
    Failed {
        /// Safe diagnostic text.
        message: String,
    },
}

/// One catalog for one location, with its freshness.
#[derive(Clone, Debug, PartialEq)]
pub struct CatalogView<T> {
    /// Whether `items` is authoritative.
    pub status: CatalogStatus,
    /// Catalog entries in server order.
    pub items: Arc<[T]>,
}

impl<T> CatalogView<T> {
    /// The items, only when they are authoritative for the location.
    #[must_use]
    pub fn loaded(&self) -> Option<&[T]> {
        (self.status == CatalogStatus::Loaded).then_some(&*self.items)
    }
}

/// Every catalog known for one location on one server.
#[derive(Clone, Debug, PartialEq)]
pub struct LocationCatalog {
    /// Location the catalogs were read for, compared exactly.
    pub location: identity::LocationKey,
    /// Chat models.
    pub models: CatalogView<ModelInfo>,
    /// Agents.
    pub agents: CatalogView<AgentInfo>,
    /// Named commands.
    pub commands: CatalogView<CommandInfo>,
    /// MCP servers.
    pub mcp_servers: CatalogView<McpServerInfo>,
    /// Published skills.
    pub skills: CatalogView<SkillSummary>,
}

impl ServerSnapshot {
    /// The prompt policy this harness reported for this connection.
    #[must_use]
    pub const fn prompt_policy(&self) -> PromptPolicy {
        self.prompt_policy
    }

    /// How this harness rewinds, as reported on its prompt policy.
    #[must_use]
    pub const fn rewind_model(&self) -> RewindModel {
        self.prompt_policy.rewind_model
    }

    /// How typed `@` references reach this harness.
    #[must_use]
    pub const fn mention_dialect(&self) -> MentionDialect {
        self.prompt_policy.mention_dialect
    }

    /// Cached catalogs for one location, if any were requested.
    #[must_use]
    pub fn catalog_for_location(
        &self,
        location: &identity::LocationKey,
    ) -> Option<&LocationCatalog> {
        self.location_catalogs
            .iter()
            .find(|catalog| &catalog.location == location)
    }

    /// Cached catalogs for a session's location.
    #[must_use]
    pub fn catalog_for(&self, session: &SessionKey) -> Option<&LocationCatalog> {
        if session.server() != self.server {
            return None;
        }
        let summary = self
            .sessions
            .iter()
            .find(|summary| &summary.key == session)?;
        self.location_catalogs
            .iter()
            .find(|catalog| catalog.location.as_str() == summary.location)
    }
}

/// One child (subagent) session of a parent, as the server relates them.
///
/// Identity is the qualified key from the server's parent link, never a tool
/// label or title; two children may share a title.
#[derive(Clone, Debug, PartialEq)]
pub struct ChildThread {
    /// Qualified child session; also the navigation target.
    pub key: SessionKey,
    /// Display title, not unique.
    pub title: String,
    /// Server-selected agent, when reported.
    pub agent: Option<String>,
    /// Current server-reported activity.
    pub activity: SessionActivity,
    /// Binding revision for building an action target.
    pub binding: BindingRevision,
}

impl ServerSnapshot {
    /// Children of `parent` known to the catalog, in catalog order.
    ///
    /// Only sessions whose server-reported parent is `parent` appear. A child
    /// not yet listed appears after [`crate::ServerHandle::list_children`].
    #[must_use]
    pub fn children_of(&self, parent: &SessionKey) -> Vec<ChildThread> {
        if parent.server() != self.server {
            return Vec::new();
        }
        self.sessions
            .iter()
            .filter(|summary| summary.parent.as_ref() == Some(parent.session()))
            .map(|summary| ChildThread {
                key: summary.key.clone(),
                title: summary.title.clone(),
                agent: summary.agent.clone(),
                activity: summary.activity.clone(),
                binding: summary.binding,
            })
            .collect()
    }
}

/// What is known about a shell whose foreground wait timed out.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TimedOutShell {
    /// The job list is unread, stale or unsupported: background state unknown.
    Unknown,
    /// The server lists a running job for this shell.
    RunningInBackground,
    /// The server lists the shell's job as finished, or lists no job for it.
    Stopped,
}

impl JobsState {
    /// Background truth for one timed-out shell, from a confirmed job list
    /// only. A stale or missing list never claims either way.
    #[must_use]
    pub fn timed_out_shell(&self, shell_id: &str) -> TimedOutShell {
        let Self::Confirmed(jobs) = self else {
            return TimedOutShell::Unknown;
        };
        match jobs
            .iter()
            .find(|job| job.kind == "shell" && job.shell_id.as_deref() == Some(shell_id))
        {
            Some(job) if job.status == "running" => TimedOutShell::RunningInBackground,
            _ => TimedOutShell::Stopped,
        }
    }
}

/// Whether a feature is supported by the connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Support {
    Supported,
    Unsupported,
}

/// Whether a feature has been proven to work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Proof {
    Proven,
    Unproven,
}
