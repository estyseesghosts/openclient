//! One per-server serialized supervisor.
//!
//! `Actor` is the only mutable owner. Its state is grouped into cohesive
//! sub-states so each field changes for one reason, while every mutation still
//! happens on the actor thread:
//!
//! - `ConnectionState` — endpoint, generation, transport, reconnect and error.
//! - `RequestState` — request counter, in-flight tasks and completion mailbox.
//! - `SessionCatalog` — session list, active session and binding revision.
//! - `CatalogState` — models/agents/commands and learned capabilities.
//! - `InteractionState` — authoritative pending interactions and inbox.
//! - `ConversationState` — history, store, projection, items and persistence.
//! - `ShellState` — server-qualified shell polling and published tails.
//! - `PublicationState` — revisions, last signature and the snapshot sender.
//!
//! There is no `Arc<Mutex<..>>` and no second actor per subcomponent; the
//! single-actor concurrency model is unchanged. Completion handling is a thin
//! dispatch over capability methods (`complete_history`, `complete_submission`,
//! `complete_inbox`, `complete_catalogs`, `complete_session_diff`,
//! `complete_shell_output`, `complete_interaction_reply`, …), all of which run
//! on the actor thread in arrival order. Settled diff ranges are owned by
//! `DiffCache`, never by a renderer.

mod session_inbox;

mod location_catalogs;
mod session_view;
pub use session_view::ResidencyBudget;

mod requests;

mod actor;

mod handle;

pub use handle::spawn;
pub use handle::ArchiveChange;
pub use handle::ChildWatching;
pub use handle::ServerHandle;
pub use requests::RequestStats;

use requests::CallerSettlement;
use requests::RequestClass;
use requests::RequestCounters;
use requests::RequestId;
use requests::TrackedCompletion;

mod connection;

mod events;

mod catalogs;

mod shells;

mod sessions;

mod history;

mod persistence;

mod prompts;

mod client_queue;
mod live;
mod turn_work;

mod inbox;

mod interactions;

mod inspection;

mod compaction;
mod job_control;
mod read_receipt;

mod generation;

mod goals;
mod revert;
mod shell;

mod child_activity;
mod publish;

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;

use self::history::MessagePageRead;
use self::session_inbox::InboxStates;
use self::session_view::ConversationState;
use self::session_view::SessionLedger;
use self::sessions::summary_from_info;
use self::shells::ShellPoll;

use ::interactions::FormKey;
use ::interactions::InteractionStore;
use ::interactions::PermissionKey;
use harness_api::AgentInfo;
use harness_api::BackendError;
use harness_api::CommandInfo;
use harness_api::Connection;
use harness_api::Connector;
use harness_api::Delivery;
use harness_api::FileDiff;
use harness_api::InboxUser;
use harness_api::ModelInfo;
use harness_api::PermissionRequest;
use harness_api::ServerEvent;
use harness_api::SessionFilter;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::MessageId;
use identity::ServerId;
use identity::SessionKey;
use storage_redb::StorageHandle;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::commands::ChildrenOutcome;
use crate::commands::CommandOutcome;
use crate::commands::CreateSessionOutcome;
use crate::commands::DiffOutcome;
use crate::commands::HistoryOutcome;
use crate::commands::InboxMutationOutcome;
use crate::commands::InboxOutcome;
use crate::commands::InspectionOutcome;
use crate::commands::InteractionReplyOutcome;
use crate::commands::SessionMutationOutcome;
use crate::commands::ShellOutputOutcome;
use crate::commands::SubmissionId;
use crate::commands::SubmissionOutcome;
use crate::snapshot::Capabilities;
use crate::snapshot::ConnectionStatus;
use crate::snapshot::FormView;
use crate::snapshot::PermissionView;
use crate::snapshot::ServerSnapshot;
use crate::snapshot::SessionSummary;
use crate::snapshot::ShellOutputView;

/// Mutable connection material for one supervisor.
///
/// The stable [`ServerId`], storage namespace, limits and session ownership do
/// not change when a local daemon is replaced. Only this value is swapped.
#[derive(Clone, Debug)]
pub struct ConnectionSpec {
    /// Builds the adapter connection for that generation.
    pub connector: Arc<dyn Connector>,
}

/// Immutable configuration for one supervisor.
#[derive(Clone, Debug)]
pub struct SupervisorConfig {
    /// Locally generated server identity.
    pub server: ServerId,
    /// Initial mutable connection material.
    pub connection: ConnectionSpec,
    /// Session to open after the first successful connection.
    pub initial_session: Option<SessionKey>,
    /// Optional local cache writer. Sessions and loaded messages are offered
    /// here; the supervisor never waits for a cache commit.
    pub storage: Option<StorageHandle>,
    /// Retention of detailed views no reader currently holds.
    pub residency: ResidencyBudget,
}

/// Supervisor startup or channel failure.
#[derive(Clone, Copy, Debug, Eq, thiserror::Error, PartialEq)]
pub enum RuntimeError {
    /// The supervisor task has stopped.
    #[error("server supervisor has stopped")]
    SupervisorStopped,
}

enum Input {
    Event {
        epoch: ConnectionEpoch,
        event: Box<ServerEvent>,
    },
    PumpError {
        epoch: ConnectionEpoch,
        error: BackendError,
    },
    StreamEnded {
        epoch: ConnectionEpoch,
    },
    Reconnect,
}

impl Completion {
    /// Whether this result is a replaceable advisory update rather than an
    /// operation acknowledgement.
    ///
    /// Advisory completions use a separate bounded queue so a burst of history
    /// or shell-output results can apply backpressure to itself without ever
    /// delaying a prompt, mutation or permission reply.
    fn is_advisory(&self) -> bool {
        matches!(
            self,
            Self::HistoryTail { .. }
                | Self::Sessions { .. }
                | Self::Models { .. }
                | Self::Agents { .. }
                | Self::CommandsCatalog { .. }
                | Self::ShellOutput { .. }
                | Self::Pending { .. }
                | Self::Interrupt { .. }
        )
    }
}

/// Session mutation the completion must classify.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SessionMutationKind {
    Rename,
    Archive,
    Delete,
    Fork,
    RevertHistory,
}

/// A network result returned to the actor from a tracked task.
///
/// The actor is the only owner of canonical state; tasks never mutate it.
/// Every completion carries the epoch (and session where relevant) it was
/// issued under, so a late reply cannot apply to a replacement connection or
/// another conversation.
enum Completion {
    UsageLimits {
        completion: oneshot::Sender<Result<Vec<harness_api::UsageLimit>, String>>,
        result: Result<Vec<harness_api::UsageLimit>, BackendError>,
    },
    PermissionPolicy {
        completion: oneshot::Sender<Result<harness_api::PermissionPolicy, String>>,
        result: Result<harness_api::PermissionPolicy, BackendError>,
    },
    Queue {
        session: SessionKey,
        done: Box<client_queue::QueueDone>,
    },
    HistoryTail {
        epoch: ConnectionEpoch,
        binding: BindingRevision,
        session: SessionKey,
        generation: identity::ViewGeneration,
        ticket: conversations::SnapshotTicket,
        result: Result<MessagePageRead, BackendError>,
    },
    HistoryRetry {
        epoch: ConnectionEpoch,
        binding: BindingRevision,
        session: SessionKey,
        generation: identity::ViewGeneration,
        attempt: u8,
    },
    HistoryOlderRetry {
        epoch: ConnectionEpoch,
        binding: BindingRevision,
        session: SessionKey,
        generation: identity::ViewGeneration,
        cursor: String,
        attempt: u8,
    },
    HistoryOlder {
        epoch: ConnectionEpoch,
        binding: BindingRevision,
        session: SessionKey,
        generation: identity::ViewGeneration,
        cursor: String,
        ticket: conversations::SnapshotTicket,
        completion: Option<oneshot::Sender<HistoryOutcome>>,
        result: Result<MessagePageRead, BackendError>,
    },
    DeliveredMessage {
        epoch: ConnectionEpoch,
        session: SessionKey,
        message: MessageId,
        after: Option<harness_api::ItemId>,
        ticket: conversations::SnapshotTicket,
        result: Result<harness_api::HistoryRecord, BackendError>,
    },
    Prompt {
        epoch: ConnectionEpoch,
        /// The session the prompt was addressed to. An error carries no inbox
        /// object, so this is the only record of which session to reconcile.
        session: SessionKey,
        submission: SubmissionId,
        completion: oneshot::Sender<SubmissionOutcome>,
        result: Result<InboxUser, BackendError>,
    },
    /// One read receipt and its authoritative acknowledgement.
    MarkViewed {
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<crate::commands::MarkViewedOutcome>,
        result: Result<(), BackendError>,
    },
    /// One job-cancel request and its authoritative acknowledgement.
    CancelJob {
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<crate::commands::JobCancelOutcome>,
        result: Result<(), BackendError>,
    },
    /// A transient side question answered by the server.
    SideQuestion {
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<crate::commands::SideQuestionOutcome>,
        result: Result<harness_api::Generated, BackendError>,
    },
    /// Background call triggered after an admitted steer.
    SteerBackground {
        epoch: ConnectionEpoch,
        result: Result<(), BackendError>,
    },
    Interrupt {
        epoch: ConnectionEpoch,
        session: SessionKey,
        result: Result<bool, BackendError>,
    },
    PermissionReply {
        epoch: ConnectionEpoch,
        key: PermissionKey,
        /// Instance generation the answer was reserved against.
        generation: u64,
        result: Result<(), BackendError>,
        /// Typed outcome back to the caller.
        completion: oneshot::Sender<InteractionReplyOutcome>,
    },
    FormReply {
        epoch: ConnectionEpoch,
        key: FormKey,
        /// Instance generation the answer was reserved against.
        generation: u64,
        result: Result<(), BackendError>,
        /// Typed outcome back to the caller.
        completion: oneshot::Sender<InteractionReplyOutcome>,
    },
    Pending {
        epoch: ConnectionEpoch,
        session: SessionKey,
        /// The session's read ticket; a newer read supersedes this one.
        ticket: u64,
        /// The session's pending-input changes seen when the lists were
        /// requested.
        observed_changes: u64,
        permissions: Result<Vec<PermissionRequest>, BackendError>,
        forms: Result<Vec<harness_api::FormInfo>, BackendError>,
    },
    LocationForms {
        epoch: ConnectionEpoch,
        directory: identity::LocationKey,
        /// Live interaction changes seen when the list was requested.
        observed_changes: u64,
        result: Result<Vec<harness_api::FormInfo>, BackendError>,
    },
    LocationFormReply {
        epoch: ConnectionEpoch,
        key: ::interactions::LocationFormKey,
        generation: u64,
        result: Result<(), BackendError>,
        completion: oneshot::Sender<InteractionReplyOutcome>,
    },
    LocationFormCancel {
        epoch: ConnectionEpoch,
        key: ::interactions::LocationFormKey,
        generation: u64,
        result: Result<(), BackendError>,
        completion: oneshot::Sender<InteractionReplyOutcome>,
    },
    FormCancel {
        epoch: ConnectionEpoch,
        key: ::interactions::FormKey,
        generation: u64,
        result: Result<(), BackendError>,
        completion: oneshot::Sender<InteractionReplyOutcome>,
    },
    McpCatalog {
        epoch: ConnectionEpoch,
        location: String,
        result: Result<Vec<harness_api::McpServerInfo>, BackendError>,
    },
    Sessions {
        epoch: ConnectionEpoch,
        /// Catalog generation when the list request began. Local observations
        /// newer than this survive the response.
        started_generation: u64,
        result: Result<SessionListing, BackendError>,
    },
    CreateSession {
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<CreateSessionOutcome>,
        result: Result<harness_api::SessionRecord, BackendError>,
    },
    Models {
        epoch: ConnectionEpoch,
        location: String,
        result: Result<Vec<ModelInfo>, BackendError>,
    },
    Agents {
        epoch: ConnectionEpoch,
        location: String,
        result: Result<Vec<AgentInfo>, BackendError>,
    },
    CommandsCatalog {
        epoch: ConnectionEpoch,
        location: String,
        result: Result<Vec<CommandInfo>, BackendError>,
    },
    Background {
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<Result<(), String>>,
        result: Result<(), BackendError>,
    },
    Compact {
        request: RequestId,
        epoch: ConnectionEpoch,
        session: SessionKey,
        completion: oneshot::Sender<CommandOutcome>,
        result: Result<compaction::CompactionRequest, BackendError>,
    },
    CompactionEvidence {
        epoch: ConnectionEpoch,
        session: SessionKey,
        result: Result<compaction::CompactionEvidence, BackendError>,
    },
    Revert {
        request: RequestId,
        epoch: ConnectionEpoch,
        session: SessionKey,
        action: crate::commands::RevertAction,
        completion: oneshot::Sender<crate::commands::RevertOutcome>,
        result: Result<
            (
                Option<harness_api::RevertState>,
                Option<identity::SessionId>,
            ),
            BackendError,
        >,
    },
    RemoveShell {
        completion: oneshot::Sender<Result<(), String>>,
        result: Result<(), BackendError>,
    },
    DefaultModel {
        completion: oneshot::Sender<Result<Option<harness_api::ModelInfo>, String>>,
        result: Result<Option<harness_api::ModelInfo>, BackendError>,
    },
    Files {
        completion: oneshot::Sender<Result<Vec<harness_api::FsEntry>, String>>,
        result: Result<Vec<harness_api::FsEntry>, BackendError>,
    },
    JobsProbe {
        epoch: ConnectionEpoch,
        session: SessionKey,
    },
    Jobs {
        epoch: ConnectionEpoch,
        session: SessionKey,
        result: Result<Vec<harness_api::JobInfo>, BackendError>,
    },
    Shell {
        epoch: ConnectionEpoch,
        session: SessionKey,
        completion: oneshot::Sender<CommandOutcome>,
        result: Result<(), BackendError>,
    },
    Goal {
        epoch: ConnectionEpoch,
        binding: BindingRevision,
        session: SessionKey,
        ticket: u64,
        result: Result<Option<harness_api::NativeGoal>, BackendError>,
    },
    NativeGoalMutation {
        target: identity::OperationTarget,
        ticket: u64,
        completion: oneshot::Sender<CommandOutcome>,
        result: Result<Option<harness_api::NativeGoal>, BackendError>,
    },
    CommandRun {
        /// Set for the native goal command, whose effect is then re-read.
        goal_session: Option<SessionKey>,
        feature: harness_api::Feature,
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<CommandOutcome>,
        result: Result<(), BackendError>,
    },
    SwitchAgent {
        epoch: ConnectionEpoch,
        session: SessionKey,
        agent: String,
        completion: oneshot::Sender<Result<(), String>>,
        result: Result<(), BackendError>,
    },
    SwitchModel {
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<Result<(), String>>,
        result: Result<(), BackendError>,
    },
    InboxLoad {
        epoch: ConnectionEpoch,
        session: SessionKey,
        /// Ticket that uniquely identifies this read.
        ticket: u64,
        completion: oneshot::Sender<InboxOutcome>,
        result: Result<Vec<InboxUser>, BackendError>,
    },
    InboxMutation {
        epoch: ConnectionEpoch,
        session: SessionKey,
        inbox_id: MessageId,
        delivery: Option<Delivery>,
        completion: oneshot::Sender<InboxMutationOutcome>,
        result: Result<(), BackendError>,
    },
    SessionDiff {
        epoch: ConnectionEpoch,
        session: SessionKey,
        from: Option<MessageId>,
        to: Option<MessageId>,
        context: Option<u32>,
        completion: oneshot::Sender<DiffOutcome>,
        result: Result<Vec<FileDiff>, BackendError>,
    },
    ShellOutput {
        epoch: ConnectionEpoch,
        key: (SessionKey, String),
        completion: Option<oneshot::Sender<ShellOutputOutcome>>,
        /// `cursor` the request started from, used to detect a stalled poll.
        cursor: u64,
        result: Result<harness_api::ShellOutput, BackendError>,
    },
    Inspection {
        epoch: ConnectionEpoch,
        item: projection::TranscriptItemId,
        completion: oneshot::Sender<InspectionOutcome>,
        result: Result<harness_api::ShellOutput, BackendError>,
    },
    Export {
        completion: oneshot::Sender<crate::export::ExportOutcome>,
        result: crate::export::ExportOutcome,
    },
    Children {
        target: Option<identity::OperationTarget>,
        parent: SessionKey,
        epoch: ConnectionEpoch,
        started_generation: u64,
        completion: oneshot::Sender<ChildrenOutcome>,
        result: Result<ChildListing, BackendError>,
    },
    ParentLookup {
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<crate::commands::ParentLookup>,
        result: Result<harness_api::SessionRecord, BackendError>,
    },
    InterruptChild {
        completion: oneshot::Sender<Result<(), String>>,
        result: Result<bool, BackendError>,
    },
    SessionMutation {
        epoch: ConnectionEpoch,
        session: SessionKey,
        kind: SessionMutationKind,
        completion: oneshot::Sender<SessionMutationOutcome>,
        result: Box<Result<Option<harness_api::SessionRecord>, BackendError>>,
    },
    /// A cache flush settled off the actor thread.
    FlushCache {
        session: SessionKey,
        result: Result<(), String>,
    },
}

/// Externally-visible shape of the published snapshot.
///
/// `publish()` is called by many internal helpers. Two publications that agree
/// on every field the UI can observe must not allocate or wake subscribers, so
/// this signature is compared before a snapshot is built. It deliberately
/// includes reconciliation/history state that has no revision counter.
#[derive(Clone, Debug, PartialEq)]
struct PublicationSignature {
    capabilities: crate::snapshot::Capabilities,
    prompt_policy: harness_api::PromptPolicy,
    jobs: crate::snapshot::JobsState,
    revert: (
        Option<crate::snapshot::RevertPhase>,
        Option<(identity::MessageId, usize)>,
    ),
    goal: crate::snapshot::NativeGoalState,
    compaction: Option<crate::snapshot::CompactionPhase>,
    transcript_revision: u64,
    usage_revision: Option<conversations::ConversationRevision>,
    sessions_revision: u64,
    resources_revision: u64,
    interactions_revision: u64,
    inbox_revision: u64,
    catalog_revision: u64,
    shell_output_revision: u64,
    connection_revision: u64,
    active_key: Option<SessionKey>,
    binding: BindingRevision,
    epoch: ConnectionEpoch,
    history_loaded: bool,
    older_available: bool,
    requires_reconciliation: bool,
    queue: Option<crate::snapshot::ClientQueue>,
    turn_work: Option<std::sync::Arc<crate::snapshot::TurnWork>>,
    live: Option<std::sync::Arc<crate::snapshot::LiveState>>,
    live_revision: u64,
    diagnostics_revision: u64,
    child_activity:
        std::sync::Arc<std::collections::BTreeMap<SessionKey, crate::snapshot::ChildActivity>>,
}

/// Bounded opt-in watch on one parent's running child sessions (A8).
///
/// While enabled, each child with a running job holds a
/// [`session_view::CHILD_VIEW_READER`] lease and a tail-only history subscription;
/// the map published in `child_activity` is recomputed from those resident
/// views. At most [`child_activity::MAX_WATCHED_CHILDREN`] children are ever
/// watched: a ninth running child stays unsubscribed until a slot frees.
/// Unsubscribing happens when the job ends, the watch is disabled, or the
/// parent changes, so finished children are never retained.
#[derive(Debug, Default)]
struct ChildWatch {
    /// Parent whose children are watched, when the watch is on.
    parent: Option<SessionKey>,
    /// Children currently subscribed (lease held), in subscription order.
    watched: Vec<SessionKey>,
    /// Last published activity per watched child, for change detection.
    activities: std::collections::BTreeMap<SessionKey, crate::snapshot::ChildActivity>,
}

/// Connection and reconnect state for the current generation.
///
/// Invariant: `spec`, `client` and `pump` all belong to `epoch`. Replacing the
/// connection aborts the old pump and advances `epoch`, so a completion from the
/// old generation is discarded. `last_error` is the connection-level diagnostic.
struct ConnectionState {
    spec: ConnectionSpec,
    epoch: ConnectionEpoch,
    status: ConnectionStatus,
    version: Option<String>,
    /// Prompt policy reported by `client` for this generation; the
    /// fail-closed default until a connection reports one.
    prompt_policy: harness_api::PromptPolicy,
    /// Latest server-reported event time, in epoch milliseconds. Zero until the
    /// server sends one; the UI must not substitute the local clock.
    server_now_ms: i64,
    client: Option<Arc<dyn Connection>>,
    pump: Option<JoinHandle<()>>,
    reconnect_pending: bool,
    reconnect_attempt: u32,
    last_error: Option<String>,
    /// Permits bounding concurrent dials, including dials abandoned by a
    /// timeout whose blocking connector call may never return. An
    /// abandoned dial holds its permit until the blocking call finishes,
    /// so repeated timeouts cannot accumulate blocking-pool threads
    /// without limit; a dial that finds no permit fails fast instead.
    dial_permits: Arc<tokio::sync::Semaphore>,
    /// Bounded benign diagnostics (oldest first); see
    /// [`crate::snapshot::Diagnostic`]. Kept out of `last_error` so an
    /// unrecognized event never reads as a failure.
    diagnostics: std::collections::VecDeque<crate::snapshot::Diagnostic>,
    /// Event types already diagnosed this epoch, so a burst of one unknown
    /// kind records one entry rather than sixteen duplicates.
    diagnosed_kinds: std::collections::HashSet<String>,
}

/// One older-page history read, with same-cursor callers joined to its result.
struct OlderHistoryFlight {
    request: RequestId,
    cursor: String,
    completion: Option<oneshot::Sender<HistoryOutcome>>,
    waiters: Vec<oneshot::Sender<HistoryOutcome>>,
    retries: u8,
}

/// Request and in-flight lifecycle bookkeeping.
///
/// Invariant: `request_seq` is monotonic; every entry in `in_flight` is a tracked
/// task issued under the current epoch; history reads have independent tail and
/// older-page identities per qualified session.
struct RequestState {
    completions: mpsc::Sender<TrackedCompletion>,
    advisories: mpsc::Sender<TrackedCompletion>,
    budget: Arc<tokio::sync::Semaphore>,
    urgent_budget: Arc<tokio::sync::Semaphore>,
    scenario_budget: Arc<tokio::sync::Semaphore>,
    urgent_queue: Arc<tokio::sync::Semaphore>,
    scenario_queue: Arc<tokio::sync::Semaphore>,
    in_flight: HashMap<RequestId, TrackedHandle>,
    request_seq: u64,
    /// Set once `request_seq` can no longer advance: further work is
    /// refused at the action gate instead of reusing a request id.
    request_seq_exhausted: bool,
    history_tails: HashMap<SessionKey, RequestId>,
    history_older: HashMap<SessionKey, OlderHistoryFlight>,
    history_dirty: std::collections::HashSet<SessionKey>,
    history_retry_attempts: HashMap<SessionKey, u8>,
    counters: Arc<RequestCounters>,
}

/// How a connection-level abort treats an acknowledgement still in flight.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AbortScope {
    /// Cancel every request, including acknowledgements whose caller is
    /// still waiting.
    All,
    /// Cancel replaceable work but let acknowledgements that prove a
    /// dispatched operation settle, so their callers receive a typed result
    /// instead of a dropped channel.
    KeepDurable,
}

/// One spawned task and whether it produced a completion before finishing.
struct TrackedHandle {
    handle: tokio::task::JoinHandle<()>,
    settled: Arc<std::sync::atomic::AtomicBool>,
    /// A dispatched operation whose result is still meaningful after the
    /// connection that started it is replaced.
    durable: bool,
}

/// Why a session-targeted action may not be dispatched.
///
/// This is server-operation authority, independent of which conversation a
/// renderer currently displays.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ActionBlock {
    /// The target names another server.
    ForeignServer,
    /// The session is no longer in the authoritative catalog.
    UnknownSession,
    /// The connection epoch or binding revision changed.
    StaleTarget,
    /// No client is available.
    Offline,
    /// The harness does not offer the action.
    Unsupported,
}

impl ActionBlock {
    pub(super) const fn message(self) -> &'static str {
        match self {
            Self::ForeignServer => "the target belongs to another server",
            Self::UnknownSession => "the session is no longer in the session list",
            Self::StaleTarget => "the target is stale; reselect the session",
            Self::Offline => "server is offline",
            Self::Unsupported => "this harness does not support the action",
        }
    }
}

/// Session catalog and the current binding.
///
/// Invariant: `active_key` (when set) names a session on this server; `binding`
/// advances whenever the active session changes so captured operation targets go
/// stale; `shared` is the last published session list.
struct SessionCatalog {
    all: Vec<SessionSummary>,
    shared: Arc<[SessionSummary]>,
    active_key: Option<SessionKey>,
    /// Binding revision of the active session, projected for publication.
    binding: BindingRevision,
    /// Authoritative per-session binding revisions. A move bumps only its own
    /// session; no frontend keeps a second binding map.
    bindings: HashMap<SessionKey, BindingRevision>,
    /// Monotonic clock for catalog observations. Event and refresh ordering is
    /// decided by this generation, never by a zero or missing timestamp.
    generation: u64,
    /// Per-session field observations. A list response may only replace a
    /// field that it is newer than.
    observations: HashMap<SessionKey, CatalogObservation>,
    /// One session-list request is allowed at a time. A request made while one
    /// is pending is coalesced into a single follow-up.
    refresh_pending: bool,
    /// Identity of the in-flight list task, when one is pending. A task that
    /// dies without completing is reaped by this id, so its pending flag is
    /// cleared instead of wedging every later refresh.
    refresh_request: Option<RequestId>,
    refresh_again: bool,
}

impl SessionCatalog {
    /// Clears the pending flag when the list task named by the given id
    /// died without completing. Returns whether that task owned the
    /// pending refresh.
    fn reap_refresh(&mut self, id: RequestId) -> bool {
        if self.refresh_request != Some(id) {
            return false;
        }
        self.refresh_pending = false;
        self.refresh_request = None;
        true
    }
}

/// One independently versioned catalog field.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CatalogField {
    Activity,
    Binding,
    Title,
    Archive,
    Deletion,
    Creation,
}

/// Freshness marks for independently owned catalog fields.
///
/// Each mark is the catalog generation observed for that field. Zero means the
/// field has never been observed outside a list response.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct CatalogObservation {
    activity: u64,
    binding: u64,
    title: u64,
    archive: u64,
    /// Tombstone: the session was deleted at this generation.
    deletion: u64,
    /// A local creation completion inserted this session at this generation.
    creation: u64,
}

/// Server catalogs (models, agents, commands) and learned capabilities.
///
/// Invariant: each `*_shared` is the last published `Arc`; each `*_requested`
/// records the location of an in-flight fetch so a duplicate is not spawned.
struct CatalogState {
    /// Compatibility copies of the active location's catalogs.
    models: Arc<[ModelInfo]>,
    models_shared: Arc<[ModelInfo]>,
    agents: Arc<[AgentInfo]>,
    agents_shared: Arc<[AgentInfo]>,
    commands: Arc<[CommandInfo]>,
    commands_shared: Arc<[CommandInfo]>,
    mcp_servers: Arc<[harness_api::McpServerInfo]>,
    mcp_shared: Arc<[harness_api::McpServerInfo]>,
    /// Authoritative per-location catalogs.
    locations: location_catalogs::LocationCatalogs,
    locations_shared: Arc<[crate::snapshot::LocationCatalog]>,
    capabilities: Capabilities,
}

/// Pending interactions and the durable inbox for the active session.
///
/// Invariant: `store` is the authoritative owner of pending input; `permissions`,
/// `forms` and `inbox` are the last published projections of it and of the active
/// session.
struct InteractionState {
    store: InteractionStore,
    inboxes: InboxStates,
    /// Published authoritative queue for the active session.
    inbox: Arc<[InboxUser]>,
    permissions: Arc<[PermissionView]>,
    forms: Arc<[FormView]>,
    location_forms: Arc<[crate::snapshot::LocationFormView]>,
    /// Locations whose form list is currently in flight, by request id, so
    /// one refresh does not queue duplicates and a dead read can be reaped.
    location_forms_requested: std::collections::BTreeMap<String, RequestId>,
    /// Interaction replies in flight, by request id, so a dead task's
    /// `answering` reservation in the store can be released by identity.
    answering: HashMap<RequestId, AnsweringRequest>,
    /// Counts pending-input changes learned from events and settled replies.
    /// A list requested before such a change may not describe it, so it must
    /// not be allowed to remove or resurrect requests.
    live_changes: u64,
    /// Per-session pending list read tickets, change counters and statuses.
    pending_reads: HashMap<SessionKey, SessionPendingReads>,
}

/// One interaction reply in flight and the store reservation it owns.
pub(super) enum AnsweringRequest {
    Permission(PermissionKey, u64),
    Form(FormKey, u64),
    LocationForm(::interactions::LocationFormKey, u64),
}

/// Read bookkeeping for one session's permission and form lists.
///
/// Invariant: only the completion carrying `ticket` may apply, and only when
/// no session-owned change arrived after it was requested (`changes`).
#[derive(Debug, Default)]
struct SessionPendingReads {
    ticket: u64,
    changes: u64,
    status: crate::snapshot::PendingReads,
    /// The read currently in flight, if any. A second request while one is
    /// running coalesces into `again` instead of spawning another task that
    /// would queue unboundedly behind a saturated bulk pool.
    in_flight: Option<RequestId>,
    /// A request arrived while a read was in flight; one follow-up read is
    /// owed when the current one settles.
    again: bool,
}

impl SessionPendingReads {
    /// Claims the single read slot for `id`, or reports that one is taken.
    fn claim(&mut self, id: RequestId) -> bool {
        if self.in_flight.is_some() {
            self.again = true;
            false
        } else {
            self.in_flight = Some(id);
            true
        }
    }

    /// Releases the read slot for `id` and reports whether a follow-up read
    /// is owed. A stale completion never releases a newer read's slot.
    fn settle(&mut self, id: RequestId) -> bool {
        if self.in_flight == Some(id) {
            self.in_flight = None;
            std::mem::take(&mut self.again)
        } else {
            false
        }
    }
}

/// Shell watch/poll state and published live tails.
///
/// Invariant: every key is a server-qualified `(session, shell_id)`; at most one
/// poll per shell is in flight; `background_next` is a one-shot intent that never
/// survives its run, session, binding or connection.
struct ShellState {
    watch: HashMap<(SessionKey, String), ()>,
    polls: HashMap<(SessionKey, String), ShellPoll>,
    in_flight: HashMap<(SessionKey, String), RequestId>,
    views: Vec<ShellOutputView>,
    views_shared: Arc<[ShellOutputView]>,
    background_next: Option<BackgroundNextShell>,
    transitions: ShellTransitionWatch,
}

impl ShellState {
    /// Estimates the shell buffers and entries attributable to one session.
    ///
    /// Each live map entry is charged its key/value size plus one control byte;
    /// spare table capacity, allocator overhead and snapshots retained by other
    /// owners are not attributable to a particular session. Session ID lengths
    /// approximate their private string capacities. Both owned and published
    /// copies of shell views are counted because they retain separate payloads.
    fn estimated_retained_bytes(&self, session: &SessionKey) -> usize {
        let mut bytes = 0usize;
        for (key, shell_id) in self.watch.keys() {
            if key == session {
                bytes = bytes.saturating_add(
                    std::mem::size_of::<((SessionKey, String), ())>()
                        + 1
                        + key.session().as_str().len()
                        + shell_id.capacity(),
                );
            }
        }
        for ((key, shell_id), poll) in &self.polls {
            if key == session {
                bytes = bytes.saturating_add(
                    std::mem::size_of::<((SessionKey, String), ShellPoll)>()
                        + 1
                        + key.session().as_str().len()
                        + shell_id.capacity(),
                );
                bytes = bytes.saturating_add(poll.estimated_payload_bytes());
            }
        }
        for (key, shell_id) in self.in_flight.keys() {
            if key == session {
                bytes = bytes.saturating_add(
                    std::mem::size_of::<((SessionKey, String), RequestId)>()
                        + 1
                        + key.session().as_str().len()
                        + shell_id.capacity(),
                );
            }
        }
        for view in self.views.iter().chain(self.views_shared.iter()) {
            if &view.session == session {
                bytes = bytes.saturating_add(std::mem::size_of::<ShellOutputView>());
                bytes = bytes.saturating_add(view.session.session().as_str().len());
                bytes = bytes.saturating_add(view.shell_id.capacity());
                bytes = bytes.saturating_add(view.tail.capacity());
            }
        }
        bytes
    }
}

/// Publication revisions and the shape of the last published snapshot.
///
/// Invariant: a revision advances only when its observable data changes, and the
/// signature is compared before a snapshot is allocated or sent.
struct PublicationState {
    transcript_revision: u64,
    sessions_revision: u64,
    resources_revision: u64,
    interactions_revision: u64,
    inbox_revision: u64,
    catalog_revision: u64,
    connection_revision: u64,
    shell_output_revision: u64,
    live_revision: u64,
    diagnostics_revision: u64,
    last_live: Option<Arc<crate::snapshot::LiveState>>,
    last_interaction_revision: u64,
    publication_revision: u64,
    last_connection: Option<(ConnectionStatus, u64, Option<String>, Option<String>)>,
    published_items: Option<projection::TranscriptRows>,
    resources_shared: Arc<[crate::snapshot::SessionResource]>,
    child_activity:
        std::sync::Arc<std::collections::BTreeMap<SessionKey, crate::snapshot::ChildActivity>>,
    published_signature: Option<PublicationSignature>,
    updates: watch::Sender<Arc<ServerSnapshot>>,
    details: HashMap<SessionKey, watch::Sender<Arc<crate::SessionViewSnapshot>>>,
}

/// One server's serialized actor. It remains the only mutable owner; the
/// sub-states exist so each field changes for one reason, not so mutation can be
/// shared across threads.
struct Actor {
    config: SupervisorConfig,
    storage: Option<StorageHandle>,
    inputs: mpsc::Sender<Input>,
    deferred_inputs: VecDeque<Input>,
    connection: ConnectionState,
    requests: RequestState,
    sessions: SessionCatalog,
    catalogs: CatalogState,
    interactions: InteractionState,
    conversation: ConversationState,
    ledger: SessionLedger,
    shell: ShellState,
    compactions: compaction::Compactions,
    goals: goals::Goals,
    jobs: shell::Jobs,
    reverts: revert::Reverts,
    queues: client_queue::ClientQueues,
    turn_work: turn_work::TurnWorks,
    live: live::LiveStates,
    publication: PublicationState,
    children: ChildWatch,
}

/// Identity carried by the one-shot "background the next shell" intent.
///
/// The intent never survives its run, session, binding or connection.
#[derive(Clone, Debug, Eq, PartialEq)]
struct BackgroundNextShell {
    /// Session whose run armed the intent.
    session: SessionKey,
    /// Connection generation that admitted the steer.
    epoch: ConnectionEpoch,
    /// Binding revision that admitted the steer.
    binding: BindingRevision,
    /// Steer that armed it, for diagnostics and identity.
    armed_by: SteerOrigin,
}

/// Which steer path armed an intent.
#[derive(Clone, Debug, Eq, PartialEq)]
enum SteerOrigin {
    /// A newly submitted steer (Alt+Enter, the button, or the command).
    Submission(SubmissionId),
    /// A queued prompt promoted to steer.
    Queued(MessageId),
}

/// Tracks running foreground work so a shell that *starts* after a steer can
/// be distinguished from one that was already running.
#[derive(Debug, Default)]
struct ShellTransitionWatch {
    seen: BTreeSet<String>,
    armed: bool,
}

impl ShellTransitionWatch {
    /// Arms against the work already running, so only a later start fires.
    fn arm(&mut self, running: BTreeSet<String>) {
        self.armed = true;
        self.seen = running;
    }

    fn disarm(&mut self) {
        self.armed = false;
        self.seen.clear();
    }

    /// Records the current set and reports whether a new foreground item
    /// started while armed. One-shot: a fired watch disarms itself.
    fn observe(&mut self, running: &BTreeSet<String>) -> bool {
        let started = self.armed && running.iter().any(|item| !self.seen.contains(item));
        self.seen = running.clone();
        if started {
            self.armed = false;
        }
        started
    }
}

/// Per-server network budget for bulk reads.
///
/// Chosen from the stress workload: enough permits that history, catalogs and
/// a handful of shell polls progress concurrently, while leaving headroom for
/// control work that bypasses the budget.
const NETWORK_CONCURRENCY: usize = 8;

/// Urgent control requests (interrupt, permission/form replies) in flight.
pub const URGENT_CONCURRENCY: usize = 8;

/// Urgent requests allowed to wait locally before a typed overload.
pub const URGENT_PENDING_LIMIT: usize = 32;

/// Scenario requests (prompt, command, mutation, switch) in flight.
pub const SCENARIO_CONCURRENCY: usize = 8;

/// Scenario requests allowed to wait locally before a typed overload.
pub const SCENARIO_PENDING_LIMIT: usize = 64;

/// Deadline for network work the actor awaits inline (the connect barrier
/// and direct reads), matching the adapters' own request budgets. Without
/// it one hung call freezes command, input and completion processing, and
/// `Shutdown` sits unprocessed in the mailbox behind it.
pub(super) const ACTOR_NETWORK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Deadline for storage work the actor awaits inline. A wedged storage
/// worker must surface as an error, not freeze the actor.
pub(super) const ACTOR_STORAGE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Deadline for the whole inline connect sequence (dial, info, session
/// listing and event-stream open). Each step keeps its own per-call bound,
/// but a slow server must not be able to spend one full bound per step and
/// freeze the actor for minutes: the sequence as a whole is bounded.
pub(super) const ACTOR_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// Reliable completion queue. Every operation acknowledgement has a reserved
/// path here; bounded capacity applies backpressure instead of dropping.
const COMPLETION_QUEUE: usize = 256;

/// Advisory completion queue. Bounded separately so a burst of history or
/// shell-output results can only slow other advisory work.
const ADVISORY_QUEUE: usize = 32;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
        })
}

/// Inspector read page size.
const SHELL_INSPECT_LIMIT: u64 = 64 * 1024;

const SESSION_PAGE_LIMIT: u32 = 200;
const MAX_SESSION_PAGES: usize = 10;

/// Root session listing. `complete` is false when the page cap stopped the
/// walk, so a root missing from `sessions` proves nothing.
pub(super) struct SessionListing {
    pub(super) sessions: Vec<SessionSummary>,
    pub(super) complete: bool,
}

/// Lists every session by following the server's page cursor.
///
/// The cap keeps a misbehaving server from making discovery unbounded; ten
/// pages of two hundred is far beyond the product target, and hitting the cap
/// still leaves a usable, explicitly partial list marked incomplete.
async fn fetch_sessions(
    client: &dyn Connection,
    server: ServerId,
    deadline: std::time::Instant,
) -> Result<SessionListing, BackendError> {
    let mut sessions = Vec::new();
    let mut cursor = None;
    for _ in 0..MAX_SESSION_PAGES {
        let query = SessionFilter {
            limit: Some(SESSION_PAGE_LIMIT),
            cursor: cursor.clone(),
            parent: None,
        };
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            return Err(harness_api::BackendError::new(
                harness_api::ErrorKind::Timeout,
                "listing sessions timed out",
            ));
        }
        let page = match tokio::time::timeout(remaining, client.list_sessions(&query)).await {
            Ok(page) => page?,
            Err(_) => {
                return Err(harness_api::BackendError::new(
                    harness_api::ErrorKind::Timeout,
                    "listing sessions timed out",
                ));
            }
        };
        sessions.extend(
            page.sessions
                .into_iter()
                .map(|session| summary_from_info(server, session)),
        );
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    Ok(SessionListing {
        sessions,
        complete: cursor.is_none(),
    })
}

/// Lists direct children of one session, following server cursors.
/// Children of one parent. `complete` is false when the page cap stopped the
/// walk, so a child missing from `sessions` proves nothing.
pub(super) struct ChildListing {
    pub(super) sessions: Vec<SessionSummary>,
    pub(super) complete: bool,
}

async fn fetch_children(
    client: &dyn Connection,
    server: ServerId,
    parent: &SessionKey,
) -> Result<ChildListing, BackendError> {
    let mut sessions = Vec::new();
    let mut cursor = None;
    for _ in 0..MAX_SESSION_PAGES {
        let query = SessionFilter {
            limit: Some(SESSION_PAGE_LIMIT),
            cursor: cursor.clone(),
            parent: Some(parent.session().clone()),
        };
        let page =
            match tokio::time::timeout(ACTOR_NETWORK_TIMEOUT, client.list_sessions(&query)).await {
                Ok(page) => page?,
                Err(_) => {
                    return Err(harness_api::BackendError::new(
                        harness_api::ErrorKind::Timeout,
                        "listing sessions timed out",
                    ));
                }
            };
        sessions.extend(
            page.sessions
                .into_iter()
                .map(|session| summary_from_info(server, session)),
        );
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    Ok(ChildListing {
        sessions,
        complete: cursor.is_none(),
    })
}
