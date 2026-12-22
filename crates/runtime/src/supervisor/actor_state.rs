use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;

use harness_api::AgentInfo;
use harness_api::CommandInfo;
use harness_api::Connection;
use harness_api::InboxUser;
use harness_api::ModelInfo;
use harness_api::SessionFilter;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::MessageId;
use identity::MessageKey;
use identity::SessionKey;
use storage_redb::StorageHandle;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use super::client_queue;
use super::compaction;
use super::config::ConnectionSpec;
use super::config::SupervisorConfig;
use super::goals;
use super::live;
use super::location_catalogs;
use super::messages::Input;
use super::requests::RequestCounters;
use super::requests::RequestId;
use super::requests::TrackedCompletion;
use super::revert;
use super::session_inbox::InboxStates;
use super::session_view::ConversationState;
use super::session_view::SessionLedger;
use super::shell;
use super::shells::ShellPoll;
use super::turn_work;
use crate::commands::HistoryOutcome;
use crate::commands::SubmissionId;
use crate::snapshot::Capabilities;
use crate::snapshot::ConnectionStatus;
use crate::snapshot::FormView;
use crate::snapshot::PermissionView;
use crate::snapshot::ServerSnapshot;
use crate::snapshot::SessionSummary;
use crate::snapshot::ShellOutputView;
use ::interactions::FormKey;
use ::interactions::InteractionStore;
use ::interactions::PermissionKey;

/// Externally-visible shape of the published snapshot.
///
/// `publish()` is called by many internal helpers. Two publications that agree
/// on every field the UI can observe must not allocate or wake subscribers, so
/// this signature is compared before a snapshot is built. It deliberately
/// includes reconciliation/history state that has no revision counter.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct PublicationSignature {
    pub(super) capabilities: crate::snapshot::Capabilities,
    pub(super) prompt_policy: harness_api::PromptPolicy,
    pub(super) jobs: crate::snapshot::JobsState,
    pub(super) revert: (
        Option<crate::snapshot::RevertPhase>,
        Option<(identity::MessageId, usize)>,
    ),
    pub(super) goal: crate::snapshot::NativeGoalState,
    pub(super) compaction: Option<crate::snapshot::CompactionPhase>,
    pub(super) transcript_revision: u64,
    pub(super) usage_revision: Option<conversations::ConversationRevision>,
    pub(super) sessions_revision: u64,
    pub(super) resources_revision: u64,
    pub(super) interactions_revision: u64,
    pub(super) inbox_revision: u64,
    pub(super) catalog_revision: u64,
    pub(super) shell_output_revision: u64,
    pub(super) connection_revision: u64,
    pub(super) active_key: Option<SessionKey>,
    pub(super) binding: BindingRevision,
    pub(super) epoch: ConnectionEpoch,
    pub(super) history_loaded: bool,
    pub(super) older_available: bool,
    pub(super) requires_reconciliation: bool,
    pub(super) queue: Option<crate::snapshot::ClientQueue>,
    pub(super) turn_work: Option<std::sync::Arc<crate::snapshot::TurnWork>>,
    pub(super) live: Option<std::sync::Arc<crate::snapshot::LiveState>>,
    pub(super) live_revision: u64,
    pub(super) diagnostics_revision: u64,
    pub(super) child_activity:
        std::sync::Arc<std::collections::BTreeMap<SessionKey, crate::snapshot::ChildActivity>>,
}

/// Bounded opt-in watch on one parent's running child sessions (A8).
///
/// While enabled, each child with a running job holds a
/// [`super::session_view::CHILD_VIEW_READER`] lease and a tail-only history subscription;
/// the map published in `child_activity` is recomputed from those resident
/// views. At most [`super::child_activity::MAX_WATCHED_CHILDREN`] children are ever
/// watched: a ninth running child stays unsubscribed until a slot frees.
/// Unsubscribing happens when the job ends, the watch is disabled, or the
/// parent changes, so finished children are never retained.
#[derive(Debug, Default)]
pub(super) struct ChildWatch {
    /// Parent whose children are watched, when the watch is on.
    pub(super) parent: Option<SessionKey>,
    /// Children currently subscribed (lease held), in subscription order.
    pub(super) watched: Vec<SessionKey>,
    /// Last published activity per watched child, for change detection.
    pub(super) activities: std::collections::BTreeMap<SessionKey, crate::snapshot::ChildActivity>,
}

/// Connection and reconnect state for the current generation.
///
/// Invariant: `spec`, `client` and `pump` all belong to `epoch`. Replacing the
/// connection aborts the old pump and advances `epoch`, so a completion from the
/// old generation is discarded. `last_error` is the connection-level diagnostic.
pub(super) struct ConnectionState {
    pub(super) spec: ConnectionSpec,
    pub(super) epoch: ConnectionEpoch,
    pub(super) status: ConnectionStatus,
    pub(super) version: Option<String>,
    /// Prompt policy reported by `client` for this generation; the
    /// fail-closed default until a connection reports one.
    pub(super) prompt_policy: harness_api::PromptPolicy,
    /// Latest server-reported event time, in epoch milliseconds. Zero until the
    /// server sends one; the UI must not substitute the local clock.
    pub(super) server_now_ms: i64,
    pub(super) client: Option<Arc<dyn Connection>>,
    pub(super) pump: Option<JoinHandle<()>>,
    pub(super) reconnect_pending: bool,
    /// Whether a connection attempt is running and has not settled.
    pub(super) connecting: bool,
    pub(super) reconnect_attempt: u32,
    pub(super) last_error: Option<String>,
    /// The error a failed inbox read left on `last_error`, while it is
    /// still that error. A later inbox read that succeeds or the
    /// session's next turn starting supersedes it; a different error
    /// that still applies is left alone.
    pub(super) inbox_error: Option<String>,
    /// Permits bounding concurrent dials, including dials abandoned by a
    /// timeout whose blocking connector call may never return. An
    /// abandoned dial holds its permit until the blocking call finishes,
    /// so repeated timeouts cannot accumulate blocking-pool threads
    /// without limit; a dial that finds no permit fails fast instead.
    pub(super) dial_permits: Arc<tokio::sync::Semaphore>,
    /// Bounded benign diagnostics (oldest first); see
    /// [`crate::snapshot::Diagnostic`]. Kept out of `last_error` so an
    /// unrecognized event never reads as a failure.
    pub(super) diagnostics: std::collections::VecDeque<crate::snapshot::Diagnostic>,
    /// Event types already diagnosed this epoch, so a burst of one unknown
    /// kind records one entry rather than sixteen duplicates.
    pub(super) diagnosed_kinds: std::collections::HashSet<String>,
}

/// One older-page history read, with same-cursor callers joined to its result.
pub(super) struct OlderHistoryFlight {
    pub(super) request: RequestId,
    pub(super) cursor: String,
    pub(super) completion: Option<oneshot::Sender<HistoryOutcome>>,
    pub(super) waiters: Vec<oneshot::Sender<HistoryOutcome>>,
    pub(super) retries: u8,
}

/// Request and in-flight lifecycle bookkeeping.
///
/// Invariant: `request_seq` is monotonic; every entry in `in_flight` is a tracked
/// task issued under the current epoch; history reads have independent tail and
/// older-page identities per qualified session.
pub(super) struct RequestState {
    pub(super) completions: mpsc::Sender<TrackedCompletion>,
    pub(super) advisories: mpsc::Sender<TrackedCompletion>,
    pub(super) budget: Arc<tokio::sync::Semaphore>,
    pub(super) urgent_budget: Arc<tokio::sync::Semaphore>,
    pub(super) scenario_budget: Arc<tokio::sync::Semaphore>,
    pub(super) urgent_queue: Arc<tokio::sync::Semaphore>,
    pub(super) scenario_queue: Arc<tokio::sync::Semaphore>,
    pub(super) in_flight: HashMap<RequestId, TrackedHandle>,
    pub(super) request_seq: u64,
    /// Set once `request_seq` can no longer advance: further work is
    /// refused at the action gate instead of reusing a request id.
    pub(super) request_seq_exhausted: bool,
    pub(super) history_tails: HashMap<SessionKey, RequestId>,
    pub(super) history_older: HashMap<SessionKey, OlderHistoryFlight>,
    pub(super) history_dirty: std::collections::HashSet<SessionKey>,
    pub(super) history_retry_attempts: HashMap<SessionKey, u8>,
    /// One single-message read in flight per stale message; a newer stale
    /// notice for the same message queues exactly one follow-up read.
    pub(super) message_reads: HashMap<MessageKey, RequestId>,
    pub(super) message_reads_dirty: std::collections::HashSet<MessageKey>,
    pub(super) counters: Arc<RequestCounters>,
}

/// How a connection-level abort treats an acknowledgement still in flight.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum AbortScope {
    /// Cancel every request, including acknowledgements whose caller is
    /// still waiting.
    All,
    /// Cancel replaceable work but let acknowledgements that prove a
    /// dispatched operation settle, so their callers receive a typed result
    /// instead of a dropped channel.
    KeepDurable,
}

/// One spawned task and whether it produced a completion before finishing.
pub(super) struct TrackedHandle {
    pub(super) handle: tokio::task::JoinHandle<()>,
    pub(super) settled: Arc<std::sync::atomic::AtomicBool>,
    /// A dispatched operation whose result is still meaningful after the
    /// connection that started it is replaced.
    pub(super) durable: bool,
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
pub(super) struct SessionCatalog {
    pub(super) all: Vec<SessionSummary>,
    pub(super) shared: Arc<[SessionSummary]>,
    pub(super) active_key: Option<SessionKey>,
    /// Binding revision of the active session, projected for publication.
    pub(super) binding: BindingRevision,
    /// Authoritative per-session binding revisions. A move bumps only its own
    /// session; no frontend keeps a second binding map.
    pub(super) bindings: HashMap<SessionKey, BindingRevision>,
    /// Monotonic clock for catalog observations. Event and refresh ordering is
    /// decided by this generation, never by a zero or missing timestamp.
    pub(super) generation: u64,
    /// Per-session field observations. A list response may only replace a
    /// field that it is newer than.
    pub(super) observations: HashMap<SessionKey, CatalogObservation>,
    /// Server timestamp of the newest usage reading applied from an event.
    /// A list response carries no usage timestamp, so generation marks
    /// protect it from a list started earlier; this protects it from an
    /// older event.
    pub(super) usage_observed_ms: HashMap<SessionKey, i64>,
    /// One session-list request is allowed at a time. A request made while one
    /// is pending is coalesced into a single follow-up.
    pub(super) refresh_pending: bool,
    /// Identity of the in-flight list task, when one is pending. A task that
    /// dies without completing is reaped by this id, so its pending flag is
    /// cleared instead of wedging every later refresh.
    pub(super) refresh_request: Option<RequestId>,
    pub(super) refresh_again: bool,
    /// Filter of the catalog listing, kept across refreshes so an event-driven
    /// refresh does not silently widen a filtered view.
    pub(super) refresh_filter: SessionFilter,
}

impl SessionCatalog {
    /// Clears the pending flag when the list task named by the given id
    /// died without completing. Returns whether that task owned the
    /// pending refresh.
    pub(super) fn reap_refresh(&mut self, id: RequestId) -> bool {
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
pub(super) enum CatalogField {
    Activity,
    Binding,
    Title,
    Archive,
    Usage,
    Deletion,
    Creation,
}

/// Freshness marks for independently owned catalog fields.
///
/// Each mark is the catalog generation observed for that field. Zero means the
/// field has never been observed outside a list response.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct CatalogObservation {
    pub(super) activity: u64,
    pub(super) binding: u64,
    pub(super) title: u64,
    pub(super) archive: u64,
    pub(super) usage: u64,
    /// Tombstone: the session was deleted at this generation.
    pub(super) deletion: u64,
    /// A local creation completion inserted this session at this generation.
    pub(super) creation: u64,
}

/// Server catalogs (models, agents, commands) and learned capabilities.
///
/// Invariant: each `*_shared` is the last published `Arc`; each `*_requested`
/// records the location of an in-flight fetch so a duplicate is not spawned.
pub(super) struct CatalogState {
    /// Compatibility copies of the active location's catalogs.
    pub(super) models: Arc<[ModelInfo]>,
    pub(super) models_shared: Arc<[ModelInfo]>,
    pub(super) agents: Arc<[AgentInfo]>,
    pub(super) agents_shared: Arc<[AgentInfo]>,
    pub(super) commands: Arc<[CommandInfo]>,
    pub(super) commands_shared: Arc<[CommandInfo]>,
    pub(super) mcp_servers: Arc<[harness_api::McpServerInfo]>,
    pub(super) mcp_shared: Arc<[harness_api::McpServerInfo]>,
    /// Authoritative per-location catalogs.
    pub(super) locations: location_catalogs::LocationCatalogs,
    pub(super) locations_shared: Arc<[crate::snapshot::LocationCatalog]>,
    /// Bounds how many catalog reads run at once across every location.
    pub(super) refresh_budget: Arc<tokio::sync::Semaphore>,
    pub(super) capabilities: Capabilities,
}

/// Pending interactions and the durable inbox for the active session.
///
/// Invariant: `store` is the authoritative owner of pending input; `permissions`,
/// `forms` and `inbox` are the last published projections of it and of the active
/// session.
pub(super) struct InteractionState {
    pub(super) store: InteractionStore,
    pub(super) inboxes: InboxStates,
    /// Published authoritative queue for the active session.
    pub(super) inbox: Arc<[InboxUser]>,
    pub(super) permissions: Arc<[PermissionView]>,
    pub(super) forms: Arc<[FormView]>,
    pub(super) location_forms: Arc<[crate::snapshot::LocationFormView]>,
    /// Locations whose form list is currently in flight, by request id, so
    /// one refresh does not queue duplicates and a dead read can be reaped.
    pub(super) location_forms_requested: std::collections::BTreeMap<String, RequestId>,
    /// Locations the server answered as not found. They are not queried again
    /// until the connection changes, so one stale project is not re-read on
    /// every session-list refresh.
    pub(super) location_forms_missing: std::collections::BTreeSet<String>,
    /// Interaction replies in flight, by request id, so a dead task's
    /// `answering` reservation in the store can be released by identity.
    pub(super) answering: HashMap<RequestId, AnsweringRequest>,
    /// Counts pending-input changes learned from events and settled replies.
    /// A list requested before such a change may not describe it, so it must
    /// not be allowed to remove or resurrect requests.
    pub(super) live_changes: u64,
    /// Per-session pending list read tickets, change counters and statuses.
    pub(super) pending_reads: HashMap<SessionKey, SessionPendingReads>,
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
pub(super) struct SessionPendingReads {
    pub(super) ticket: u64,
    pub(super) changes: u64,
    pub(super) status: crate::snapshot::PendingReads,
    /// The read currently in flight, if any. A second request while one is
    /// running coalesces into `again` instead of spawning another task that
    /// would queue unboundedly behind a saturated bulk pool.
    pub(super) in_flight: Option<RequestId>,
    /// A request arrived while a read was in flight; one follow-up read is
    /// owed when the current one settles.
    pub(super) again: bool,
}

impl SessionPendingReads {
    /// Claims the single read slot for `id`, or reports that one is taken.
    pub(super) fn claim(&mut self, id: RequestId) -> bool {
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
    pub(super) fn settle(&mut self, id: RequestId) -> bool {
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
pub(super) struct ShellState {
    pub(super) watch: HashMap<(SessionKey, String), ()>,
    pub(super) polls: HashMap<(SessionKey, String), ShellPoll>,
    pub(super) in_flight: HashMap<(SessionKey, String), RequestId>,
    pub(super) views: Vec<ShellOutputView>,
    pub(super) views_shared: Arc<[ShellOutputView]>,
    pub(super) background_next: Option<BackgroundNextShell>,
    pub(super) transitions: ShellTransitionWatch,
}

impl ShellState {
    /// Estimates the shell buffers and entries attributable to one session.
    ///
    /// Each live map entry is charged its key/value size plus one control byte;
    /// spare table capacity, allocator overhead and snapshots retained by other
    /// owners are not attributable to a particular session. Session ID lengths
    /// approximate their private string capacities. Both owned and published
    /// copies of shell views are counted because they retain separate payloads.
    pub(super) fn estimated_retained_bytes(&self, session: &SessionKey) -> usize {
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
pub(super) struct PublicationState {
    pub(super) transcript_revision: u64,
    pub(super) sessions_revision: u64,
    pub(super) resources_revision: u64,
    pub(super) interactions_revision: u64,
    pub(super) inbox_revision: u64,
    pub(super) catalog_revision: u64,
    pub(super) connection_revision: u64,
    pub(super) shell_output_revision: u64,
    pub(super) live_revision: u64,
    pub(super) diagnostics_revision: u64,
    pub(super) last_live: Option<Arc<crate::snapshot::LiveState>>,
    pub(super) last_interaction_revision: u64,
    pub(super) publication_revision: u64,
    pub(super) last_connection: Option<(ConnectionStatus, u64, Option<String>, Option<String>)>,
    pub(super) published_items: Option<projection::TranscriptRows>,
    pub(super) resources_shared: Arc<[crate::snapshot::SessionResource]>,
    pub(super) child_activity:
        std::sync::Arc<std::collections::BTreeMap<SessionKey, crate::snapshot::ChildActivity>>,
    pub(super) published_signature: Option<PublicationSignature>,
    pub(super) updates: watch::Sender<Arc<ServerSnapshot>>,
    pub(super) details: HashMap<SessionKey, watch::Sender<Arc<crate::SessionViewSnapshot>>>,
}

/// One server's serialized actor. It remains the only mutable owner; the
/// sub-states exist so each field changes for one reason, not so mutation can be
/// shared across threads.
pub(super) struct Actor {
    pub(super) config: SupervisorConfig,
    pub(super) storage: Option<StorageHandle>,
    pub(super) inputs: mpsc::Sender<Input>,
    pub(super) deferred_inputs: VecDeque<Input>,
    /// Commands that arrived during a connection attempt and need its result.
    pub(super) waiting_commands: VecDeque<crate::commands::ServerCommand>,
    pub(super) connection: ConnectionState,
    pub(super) requests: RequestState,
    pub(super) sessions: SessionCatalog,
    pub(super) catalogs: CatalogState,
    pub(super) interactions: InteractionState,
    pub(super) conversation: ConversationState,
    pub(super) ledger: SessionLedger,
    pub(super) shell: ShellState,
    pub(super) compactions: compaction::Compactions,
    pub(super) goals: goals::Goals,
    pub(super) jobs: shell::Jobs,
    pub(super) reverts: revert::Reverts,
    pub(super) queues: client_queue::ClientQueues,
    pub(super) turn_work: turn_work::TurnWorks,
    pub(super) live: live::LiveStates,
    pub(super) publication: PublicationState,
    pub(super) children: ChildWatch,
}

/// Identity carried by the one-shot "background the next shell" intent.
///
/// The intent never survives its run, session, binding or connection.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BackgroundNextShell {
    /// Session whose run armed the intent.
    pub(super) session: SessionKey,
    /// Connection generation that admitted the steer.
    pub(super) epoch: ConnectionEpoch,
    /// Binding revision that admitted the steer.
    pub(super) binding: BindingRevision,
    /// Steer that armed it, for diagnostics and identity.
    pub(super) armed_by: SteerOrigin,
}

/// Which steer path armed an intent.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum SteerOrigin {
    /// A newly submitted steer (Alt+Enter, the button, or the command).
    Submission(SubmissionId),
    /// A queued prompt promoted to steer.
    Queued(MessageId),
}

/// Tracks running foreground work so a shell that *starts* after a steer can
/// be distinguished from one that was already running.
#[derive(Debug, Default)]
pub(super) struct ShellTransitionWatch {
    pub(super) seen: BTreeSet<String>,
    pub(super) armed: bool,
}

impl ShellTransitionWatch {
    /// Arms against the work already running, so only a later start fires.
    pub(super) fn arm(&mut self, running: BTreeSet<String>) {
        self.armed = true;
        self.seen = running;
    }

    pub(super) fn disarm(&mut self) {
        self.armed = false;
        self.seen.clear();
    }

    /// Records the current set and reports whether a new foreground item
    /// started while armed. One-shot: a fired watch disarms itself.
    pub(super) fn observe(&mut self, running: &BTreeSet<String>) -> bool {
        let started = self.armed && running.iter().any(|item| !self.seen.contains(item));
        self.seen = running.clone();
        if started {
            self.armed = false;
        }
        started
    }
}

pub(super) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
        })
}
