//! The Amaretto connection: sessions, history, prompts, interactions
//! and catalogs over one daemon socket.
//!
//! Every daemon call goes through the transport's typed request
//! helper. History is an attach snapshot: its committed events
//! project to canonical records, its prompt, status and commands seed
//! the interaction and catalog reads, its live frames become ephemeral
//! live changes (never provisional rows), and its view frames become a
//! TurnDiff or renderable command output.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use amaretto_proto::client::Attachment as ProtoAttachment;
use amaretto_proto::client::BlobAbortReq;
use amaretto_proto::client::BlobAppendReq;
use amaretto_proto::client::BlobAppendRes;
use amaretto_proto::client::BlobBeginReq;
use amaretto_proto::client::BlobBeginRes;
use amaretto_proto::client::BlobCommitReq;
use amaretto_proto::client::BlobCommitRes;
use amaretto_proto::client::CommandInfo;
use amaretto_proto::client::CommandsNotif;
use amaretto_proto::client::DaemonStatusRes;
use amaretto_proto::client::EmptyBody;
use amaretto_proto::client::EventNotif;
use amaretto_proto::client::LiveNotif;
use amaretto_proto::client::NoticeNotif;
use amaretto_proto::client::PromptKind;
use amaretto_proto::client::PromptNotif;
use amaretto_proto::client::PromptResolvedNotif;
use amaretto_proto::client::QueueDelivery;
use amaretto_proto::client::SessionAgentsListRes;
use amaretto_proto::client::SessionAttachReq;
use amaretto_proto::client::SessionAttachRes;
use amaretto_proto::client::SessionCommandReq;
use amaretto_proto::client::SessionCreateReq;
use amaretto_proto::client::SessionCreateRes;
use amaretto_proto::client::SessionDiffReq;
use amaretto_proto::client::SessionDiffRes;
use amaretto_proto::client::SessionFilesSearchReq;
use amaretto_proto::client::SessionFilesSearchRes;
use amaretto_proto::client::SessionGoalRes;
use amaretto_proto::client::SessionGoalSetReq;
use amaretto_proto::client::SessionInputReq;
use amaretto_proto::client::SessionListReq;
use amaretto_proto::client::SessionListRes;
use amaretto_proto::client::SessionMcpListRes;
use amaretto_proto::client::SessionQueueCancelReq;
use amaretto_proto::client::SessionQueueCancelRes;
use amaretto_proto::client::SessionQueueListRes;
use amaretto_proto::client::SessionQueueUpdateReq;
use amaretto_proto::client::SessionQueueUpdateRes;
use amaretto_proto::client::SessionRespondReq;
use amaretto_proto::client::SessionRespondRes;
use amaretto_proto::client::SessionSteerReq;
use amaretto_proto::client::SessionSteerRes;
use amaretto_proto::client::SessionSwitchFrame;
use amaretto_proto::client::StateNotif;
use amaretto_proto::client::StatusNotif;
use amaretto_proto::client::SteerDeliveredAs;
use amaretto_proto::client::TurnState;
use amaretto_proto::client::ViewFrame;
use amaretto_proto::events::NoticeLevel;
use harness_api::AttachmentKind;
use harness_api::BackendError;
use harness_api::BackendInfo;
use harness_api::CatalogBackend;
use harness_api::Connection;
use harness_api::Delivery;
use harness_api::ErrorKind;
use harness_api::EventSource;
use harness_api::Feature;
use harness_api::GoalModel;
use harness_api::HistoryPage;
use harness_api::HistoryQuery;
use harness_api::HistoryRecord;
use harness_api::InboxBackend;
use harness_api::InboxCompaction;
use harness_api::InboxFile;
use harness_api::InboxTime;
use harness_api::InboxUser;
use harness_api::InboxUserPayload;
use harness_api::InspectionBackend;
use harness_api::InteractionBackend;
use harness_api::ManagementBackend;
use harness_api::NativeGoal;
use harness_api::NativeGoalAction;
use harness_api::NewSession;
use harness_api::NoticeSeverity;
use harness_api::PageOrder;
use harness_api::Pending;
use harness_api::PermissionReply;
use harness_api::PromptFileAttachment;
use harness_api::PromptPolicy;
use harness_api::ServerChange;
use harness_api::ServerEvent;
use harness_api::SessionBackend;
use harness_api::SessionFilter;
use harness_api::SessionFilterSupport;
use harness_api::SessionPage;
use harness_api::SessionRecord;
use harness_api::SessionStatus;
use identity::ConnectionEpoch;
use identity::FormId;
use identity::MessageKey;
use identity::OperationTarget;
use identity::PermissionId;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use serde_json::json;
use serde_json::Value;
use tokio::net::UnixStream;
use tokio::sync::broadcast;

use crate::catalog;
use crate::conversation;
use crate::conversation::LiveTranslator;
use crate::interactions;
use crate::interactions::PromptAnswer;
use crate::transport::RawNotif;
use crate::transport::SharedState;
use crate::transport::Transport;
use crate::transport::ATTACH_LIVE;

/// Builds a ServerEvent through its validating constructor; a
/// session mismatch (an adapter bug, never trusted wire data alone)
/// degrades to the bare change with no content, so the supervisor
/// re-reads instead of applying mismatched content.
fn checked_server_event(
    created: Option<f64>,
    change: harness_api::ServerChange,
    content: Option<harness_api::ContentUpdate>,
) -> harness_api::ServerEvent {
    match harness_api::ServerEvent::new(created, change.clone(), content) {
        Ok(event) => event,
        Err(_) => harness_api::ServerEvent::new(created, change, None)
            .expect("a content-less event cannot mismatch"),
    }
}

/// How many events one history read asks the daemon to replay. The
/// daemon caps attach replays at this same bound (2000).
pub(crate) const HISTORY_REPLAY_LIMIT: u64 = 2000;
/// Default session list page when the caller names no limit.
const DEFAULT_LIST_LIMIT: u64 = 100;
/// Hard bound on one list fetch, cursor offset included. The
/// daemon clamps one `session.list` read to 1,000 rows, so a
/// larger bound would end the catalog cleanly at 1,000 with
/// every later session invisible.
const MAX_LIST_FETCH: u64 = 1_000;
/// How long a caller waits for the reconnect lock before the
/// call fails instead of queueing behind a wedged reconnect.
const RECONNECT_LOCK_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a caller waits for the agent-switch lock before the
/// call fails instead of queueing behind a switch whose round
/// trip is bounded by the transport timeout anyway.
const SWITCH_LOCK_TIMEOUT: Duration = RECONNECT_LOCK_TIMEOUT;
/// How many sessions one reconnect re-attaches at once. Kept
/// well under the writer queue depth (64) so re-attach sends
/// never sit queued past their budget.
const REATTACH_CONCURRENCY: usize = 8;
/// How long one re-attached session may take on reconnect.
/// The transport bounds each request at the same span; naming
/// it here keeps the reconnect loop's worst case readable:
/// one parallel round of this length, not one per session.
const REATTACH_TIMEOUT: Duration = Duration::from_secs(30);
/// Bound on pages one history/compaction/message read will
/// fetch. The edge-advance guards stop a stuck daemon; this
/// stops an inventive one fabricating ever-advancing seqs
/// with has_more set from paging the client forever.
const MAX_HISTORY_PAGES: usize = 10_000;

/// Wire types of a chunked blob upload. Same catalogue gap as fork.
const BLOB_BEGIN: &str = "blob.begin";
const BLOB_APPEND: &str = "blob.append";
const BLOB_COMMIT: &str = "blob.commit";
const BLOB_ABORT: &str = "blob.abort";
/// Largest attachment the daemon accepts (32 MiB, DM-03).
const MAX_ATTACHMENT_BYTES: u64 = 32 * 1024 * 1024;
/// Raw bytes per blob.append chunk (4 MiB encoded fits the 8 MiB
/// frame cap), matching the daemon's per-chunk limit.
const UPLOAD_CHUNK_BYTES: usize = 4 * 1024 * 1024;
/// Media types the daemon's allow-list admits to a model (CT-07).
const ADMITTED_MEDIA_TYPES: &[&str] = &[
    "image/png",
    "image/jpeg",
    "image/gif",
    "image/webp",
    "application/pdf",
    "audio/wav",
    "audio/mpeg",
];
/// Attachment kinds the prompt policy reports: exactly the daemon's
/// allow-list above, sniffed by the client before a draft is built.
const ADMITTED_KINDS: &[AttachmentKind] = &[
    AttachmentKind::Png,
    AttachmentKind::Jpeg,
    AttachmentKind::Gif,
    AttachmentKind::WebP,
    AttachmentKind::Pdf,
    AttachmentKind::Wav,
    AttachmentKind::Mp3,
];

/// Creation-time agent choices not yet applied, keyed by session
/// id. `session.agent.set` boots a core, so creation records the
/// choice here and the first user message applies it through the
/// same deferred switch a mid-session switch uses; an entry
/// survives until that switch is recorded.
///
/// Owned by the connector and shared (`Arc`) by every connection
/// it builds, so a choice survives a reconnect, when the
/// supervisor builds a fresh connection from the same connector.
/// It does not survive a process restart: a fresh connector starts
/// empty and the session takes the daemon's default agent, the
/// same fall-back as a session created without a chosen agent.
/// The daemon holds no copy, because recording the choice there
/// is exactly the core boot creation must avoid.
///
/// `switch_lock` serialises every recorded agent switch (the
/// deferred application and explicit switches alike): both read
/// and mutate this map around a wire round trip, and without the
/// lock a deferred application could send its older choice after
/// a newer explicit switch had already been recorded.
#[derive(Debug, Default)]
pub(crate) struct DeferredAgents {
    by_session: Mutex<HashMap<String, String>>,
    /// Highest committed event seq seen per session, shared with
    /// every connection this connector builds so a reconnect can
    /// tell whether events landed while the client was disconnected.
    seen_seqs: Arc<Mutex<HashMap<String, i64>>>,
    pub(crate) switch_lock: tokio::sync::Mutex<()>,
}

impl DeferredAgents {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn seen_seqs(&self) -> Arc<Mutex<HashMap<String, i64>>> {
        Arc::clone(&self.seen_seqs)
    }

    /// Acquires the switch lock with the standard bound, so no
    /// caller queues without limit behind a holder whose wire
    /// round trip already has its own transport timeout.
    pub(crate) async fn lock_switch(
        &self,
    ) -> Result<tokio::sync::MutexGuard<'_, ()>, BackendError> {
        self.lock_switch_within(SWITCH_LOCK_TIMEOUT).await
    }

    async fn lock_switch_within(
        &self,
        timeout: Duration,
    ) -> Result<tokio::sync::MutexGuard<'_, ()>, BackendError> {
        tokio::time::timeout(timeout, self.switch_lock.lock())
            .await
            .map_err(|_| {
                BackendError::new(
                    ErrorKind::Timeout,
                    "timed out waiting for the amaretto agent-switch lock",
                )
            })
    }

    // Poison policy: never answer success-shaped data (None,
    // a dropped insert) from a poisoned lock. These helpers
    // return no Result, so poison propagates as a panic with
    // the invariant named.
    fn get(&self, sid: &str) -> Option<String> {
        self.by_session
            .lock()
            .expect("deferred-agents lock poisoned")
            .get(sid)
            .cloned()
    }

    fn insert(&self, sid: &str, agent: &str) {
        self.by_session
            .lock()
            .expect("deferred-agents lock poisoned")
            .insert(sid.to_owned(), agent.to_owned());
    }

    pub(crate) fn remove(&self, sid: &str) {
        self.by_session
            .lock()
            .expect("deferred-agents lock poisoned")
            .remove(sid);
    }

    /// Drops the entry only if it still names `agent`: a newer
    /// choice recorded while a switch was in flight must not be
    /// dropped by the older switch completing behind it.
    fn remove_if_match(&self, sid: &str, agent: &str) {
        let mut agents = self
            .by_session
            .lock()
            .expect("deferred-agents lock poisoned");
        if agents.get(sid).is_some_and(|current| current == agent) {
            agents.remove(sid);
        }
    }
}

/// One compact request awaiting its compaction event: the
/// session it ran in, the last seq seen when it was sent, and
/// when it was sent. The event that settles it is the first
/// compaction outcome event with a seq past `after_seq`.
#[derive(Debug, Clone)]
pub(crate) struct CompactRequest {
    pub(crate) sid: String,
    after_seq: i64,
    created_ms: f64,
}

/// What a session's reported `compacting` flag means for the runtime.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CompactionStateSignal {
    /// A compaction became running.
    Started,
    /// A compaction stopped without an outcome event or frame reaching us.
    EndedWithoutOutcome,
}

/// Tracks `SessionState.compacting` across attach replies and state frames so
/// the runtime learns a compaction started midway, and so a stop with no
/// outcome on this connection makes it re-read the evidence instead of keeping
/// a stale running phase.
#[derive(Debug, Default)]
struct CompactionWatch {
    compacting: HashMap<String, bool>,
    outcome_seen: HashMap<String, bool>,
    attach_events: std::collections::VecDeque<ServerEvent>,
}

impl CompactionWatch {
    fn note_started(&mut self, sid: &str) {
        self.compacting.insert(sid.to_owned(), true);
        self.outcome_seen.insert(sid.to_owned(), false);
    }

    fn note_outcome(&mut self, sid: &str) {
        self.compacting.insert(sid.to_owned(), false);
        self.outcome_seen.insert(sid.to_owned(), true);
    }

    fn note_compacting(&mut self, sid: &str, compacting: bool) -> Option<CompactionStateSignal> {
        let was = self.compacting.get(sid).copied().unwrap_or(false);
        if compacting {
            self.compacting.insert(sid.to_owned(), true);
            if !was {
                self.outcome_seen.insert(sid.to_owned(), false);
                return Some(CompactionStateSignal::Started);
            }
            return None;
        }
        self.compacting.insert(sid.to_owned(), false);
        let saw_outcome = self.outcome_seen.get(sid).copied().unwrap_or(false);
        (was && !saw_outcome).then_some(CompactionStateSignal::EndedWithoutOutcome)
    }
}

/// One Amaretto connection. The stream is taken on first use, when a
/// Tokio runtime exists to spawn the reader and writer tasks.
pub struct AmarettoConnection {
    pub(crate) server: ServerId,
    epoch: Mutex<ConnectionEpoch>,
    version: Mutex<String>,
    socket: Option<PathBuf>,
    /// Shared with the live event source, which prunes a
    /// session archived or deleted by another client so a later
    /// reconnect does not re-attach (and fail on) a session the
    /// daemon will refuse.
    pub(crate) attached: Arc<Mutex<BTreeSet<String>>>,
    /// Unused sessions the daemon detached on request. Sending to one
    /// attaches it again first, or its replies would not arrive.
    released: Mutex<BTreeSet<String>>,
    /// Job id to the sessions holding that id, as last listed or
    /// started on this connection. Job ids repeat across
    /// sessions (`p1` everywhere), so the value is a set and a
    /// multi-session id is ambiguous by construction.
    /// `JobBackend::cancel` names only the job, so this is how a
    /// kill finds its session envelope, or refuses to guess.
    /// Finished jobs are pruned when observed finished.
    pub(crate) job_sessions: Mutex<HashMap<String, BTreeSet<String>>>,
    /// Child (subagent) sessions this connection listed as jobs. A
    /// child's job id is its session id, which never collides with a
    /// shell or call id, so this set is how `JobBackend::cancel` knows
    /// it names a subagent rather than a process.
    pub(crate) subagents: Mutex<BTreeSet<String>>,
    /// The reason a child's last ended turn gave, keyed by child
    /// session id, with the event seq it was read at. A read is reused
    /// only while the child's seq is unchanged.
    pub(crate) subagent_outcomes: Mutex<HashMap<String, (i64, Option<String>)>>,
    /// The parent each listed child belonged to, so a listing
    /// that no longer shows the child prunes it from the two
    /// maps above instead of growing them per child ever seen.
    pub(crate) subagent_parents: Mutex<HashMap<String, String>>,
    /// Creation-time agent choices deferred to the first user
    /// message, shared with sibling connections from the same
    /// connector so they survive reconnects. See
    /// [`DeferredAgents`] for ownership and the restart boundary.
    pub(crate) deferred_agents: Arc<DeferredAgents>,
    /// Compact requests this connection sent, keyed by the
    /// alias id `compact` returned. The daemon names no
    /// compaction queue and the history entry carries its own
    /// seq-derived id, so the alias is resolved here against
    /// the first compaction outcome event past the request point,
    /// successful or failed. An entry leaves the map when that
    /// resolution happens, when a later compact finds it already
    /// settled, or when a live compaction.failed frame or durable
    /// compaction-failed event settles it as failed. Shared with
    /// the live event source, which is where those arrive.
    pub(crate) compact_requests: Arc<Mutex<HashMap<String, CompactRequest>>>,
    /// Session compacting state shared with the live event source.
    compaction_watch: Arc<Mutex<CompactionWatch>>,
    /// Wakes the live event source when an attach reply queues a state change.
    compaction_notify: Arc<tokio::sync::Notify>,
    reconnect_lock: tokio::sync::Mutex<()>,
    #[cfg(unix)]
    pending_hello: Mutex<Option<Arc<PendingHello>>>,
    #[cfg(unix)]
    stream: Mutex<Option<UnixStream>>,
    #[cfg(not(unix))]
    _platform: (),
    transport: Mutex<Option<Transport>>,
}

impl std::fmt::Debug for AmarettoConnection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AmarettoConnection")
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

/// Outcome of an outstanding hello handshake, completed by the
/// spawned handshake task. Waiting here is async: a caller on a
/// current-thread runtime never blocks its only thread while an
/// in-process daemon needs that same thread to answer.
#[cfg(unix)]
type HelloOutcome = Result<(String, Option<UnixStream>), BackendError>;

#[cfg(unix)]
pub(crate) struct PendingHello {
    outcome: Mutex<Option<HelloOutcome>>,
    ready: tokio::sync::Notify,
}

#[cfg(unix)]
impl PendingHello {
    pub(crate) fn new() -> Self {
        Self {
            outcome: Mutex::new(None),
            ready: tokio::sync::Notify::new(),
        }
    }

    pub(crate) fn complete(&self, result: Result<(String, UnixStream), BackendError>) {
        let stored = result.map(|(daemon, stream)| (daemon, Some(stream)));
        if let Ok(mut outcome) = self.outcome.lock() {
            *outcome = Some(stored);
        }
        self.ready.notify_waiters();
    }

    /// Whether the handshake already failed, if it has finished.
    pub(crate) fn failed(&self) -> bool {
        match self.outcome.lock() {
            Ok(guard) => matches!(&*guard, Some(Err(_))),
            Err(_) => true,
        }
    }

    /// The daemon version, once the handshake settles.
    pub(crate) async fn await_outcome(&self) -> Result<String, BackendError> {
        loop {
            let notified = self.ready.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            match self.outcome.lock() {
                Ok(guard) => match &*guard {
                    Some(Ok((daemon, _))) => return Ok(daemon.clone()),
                    Some(Err(error)) => return Err(error.clone()),
                    None => {}
                },
                Err(_) => {
                    return Err(BackendError::new(
                        ErrorKind::Transport,
                        "amaretto handshake lock poisoned",
                    ));
                }
            }
            notified.await;
        }
    }

    /// Takes the post-hello stream once. Callers serialise this
    /// through the connection reconnect lock.
    pub(crate) fn take_stream(&self) -> Result<UnixStream, BackendError> {
        let mut guard = self.outcome.lock().map_err(|_| {
            BackendError::new(ErrorKind::Transport, "amaretto handshake lock poisoned")
        })?;
        match &mut *guard {
            Some(Ok((_, stream))) => stream.take().ok_or_else(|| {
                BackendError::new(ErrorKind::Transport, "amaretto connection is closed")
            }),
            Some(Err(error)) => Err(error.clone()),
            None => Err(BackendError::new(
                ErrorKind::Transport,
                "amaretto handshake has not settled",
            )),
        }
    }
}
impl AmarettoConnection {
    /// Builds a connection around the post-hello stream.
    #[cfg(unix)]
    pub(crate) fn new(
        server: ServerId,
        epoch: ConnectionEpoch,
        version: String,
        stream: UnixStream,
        socket: Option<PathBuf>,
        deferred_agents: Arc<DeferredAgents>,
    ) -> Self {
        Self {
            server,
            epoch: Mutex::new(epoch),
            version: Mutex::new(version),
            socket,
            attached: Arc::new(Mutex::new(BTreeSet::new())),
            released: Mutex::new(BTreeSet::new()),
            job_sessions: Mutex::new(HashMap::new()),
            subagents: Mutex::new(BTreeSet::new()),
            subagent_outcomes: Mutex::new(HashMap::new()),
            subagent_parents: Mutex::new(HashMap::new()),
            deferred_agents,
            compact_requests: Arc::new(Mutex::new(HashMap::new())),
            compaction_watch: Arc::new(Mutex::new(CompactionWatch::default())),
            compaction_notify: Arc::new(tokio::sync::Notify::new()),
            reconnect_lock: tokio::sync::Mutex::new(()),
            pending_hello: Mutex::new(None),
            stream: Mutex::new(Some(stream)),
            transport: Mutex::new(None),
        }
    }

    /// Builds a connection whose hello exchange is still running
    /// on the runtime. The first async use awaits it instead of
    /// blocking the calling thread on socket I/O.
    #[cfg(unix)]
    pub(crate) fn new_lazy(
        server: ServerId,
        epoch: ConnectionEpoch,
        pending: Arc<PendingHello>,
        socket: Option<PathBuf>,
        deferred_agents: Arc<DeferredAgents>,
    ) -> Self {
        Self {
            server,
            epoch: Mutex::new(epoch),
            version: Mutex::new(String::new()),
            socket,
            attached: Arc::new(Mutex::new(BTreeSet::new())),
            released: Mutex::new(BTreeSet::new()),
            job_sessions: Mutex::new(HashMap::new()),
            subagents: Mutex::new(BTreeSet::new()),
            subagent_outcomes: Mutex::new(HashMap::new()),
            subagent_parents: Mutex::new(HashMap::new()),
            deferred_agents,
            compact_requests: Arc::new(Mutex::new(HashMap::new())),
            compaction_watch: Arc::new(Mutex::new(CompactionWatch::default())),
            compaction_notify: Arc::new(tokio::sync::Notify::new()),
            reconnect_lock: tokio::sync::Mutex::new(()),
            pending_hello: Mutex::new(Some(pending)),
            stream: Mutex::new(None),
            transport: Mutex::new(None),
        }
    }

    #[cfg(unix)]
    fn pending_hello_arc(&self) -> Option<Arc<PendingHello>> {
        self.pending_hello
            .lock()
            .expect("pending-hello lock poisoned")
            .clone()
    }

    #[cfg(unix)]
    fn clear_pending_hello(&self) {
        *self
            .pending_hello
            .lock()
            .expect("pending-hello lock poisoned") = None;
    }

    /// Awaits the outstanding hello, if any, and installs its
    /// stream and transport. Serialised so concurrent first uses
    /// settle exactly once.
    ///
    /// Failure semantics: the waiter that observes a failed hello
    /// gets that stored error, and the pending slot is cleared.
    /// The connection is not wedged on the failure: the next
    /// live call falls into the reconnect redial path and either
    /// handshakes cleanly or fails fresh. Success installs the
    /// transport before the slot is cleared, so no caller can
    /// observe a settled slot with no transport behind it.
    #[cfg(unix)]
    async fn resolve_pending_hello(&self) -> Result<(), BackendError> {
        if self.pending_hello_arc().is_none() {
            return Ok(());
        }
        let _guard = self.reconnect_lock.lock().await;
        let Some(pending) = self.pending_hello_arc() else {
            return Ok(());
        };
        match pending.await_outcome().await {
            Ok(version) => {
                if let Ok(mut slot) = self.version.lock() {
                    *slot = version;
                }
                let installed = (|| {
                    let stream = pending.take_stream()?;
                    {
                        let mut slot = self.stream.lock().map_err(|_| {
                            BackendError::new(
                                ErrorKind::Transport,
                                "amaretto connection lock poisoned",
                            )
                        })?;
                        *slot = Some(stream);
                    }
                    self.transport()
                })();
                // Clear even when installing the stream failed:
                // a wedged slot would re-await a settled outcome
                // forever, while a cleared one sends the next live
                // call down the reconnect redial path.
                self.clear_pending_hello();
                installed.map(|_| ())
            }
            Err(error) => {
                self.clear_pending_hello();
                Err(error)
            }
        }
    }
    /// Resolves the transport, spawning its tasks on first use. Must
    /// be called from inside a Tokio runtime.
    pub(crate) fn transport(&self) -> Result<Transport, BackendError> {
        let mut slot = self.transport.lock().map_err(|_| {
            BackendError::new(ErrorKind::Transport, "amaretto connection lock poisoned")
        })?;
        if let Some(transport) = slot.as_ref() {
            return Ok(transport.clone());
        }
        #[cfg(unix)]
        {
            let stream = {
                let mut stream = self.stream.lock().map_err(|_| {
                    BackendError::new(ErrorKind::Transport, "amaretto connection lock poisoned")
                })?;
                stream.take()
            };
            let stream = stream.ok_or_else(|| {
                BackendError::new(ErrorKind::Transport, "amaretto connection is closed")
            })?;
            let shared = Arc::new(Mutex::new(SharedState::with_seen(
                self.deferred_agents.seen_seqs(),
            )));
            let transport = Transport::spawn_with_shared(stream, shared);
            *slot = Some(transport.clone());
            Ok(transport)
        }
        #[cfg(not(unix))]
        {
            drop(&self.version);
            Err(BackendError::new(
                ErrorKind::Incompatible,
                "amaretto sockets are only available on Unix platforms",
            ))
        }
    }

    fn current_epoch(&self) -> Result<ConnectionEpoch, BackendError> {
        self.epoch.lock().map(|epoch| *epoch).map_err(|_| {
            BackendError::new(ErrorKind::Transport, "amaretto connection lock poisoned")
        })
    }

    /// The live transport, reconnecting first when the socket has
    /// dropped. A reconnect redials the connector socket, bumps
    /// the connection epoch (invalidating targets captured under
    /// the old generation), inherits the previous cache, and
    /// re-attaches every session this connection had attached
    /// (in parallel, each bounded by REATTACH_TIMEOUT). The
    /// daemon takes no from-seq on attach, so each replay is
    /// its recent window. A session the daemon no longer knows,
    /// or refuses as busy because another client archived it,
    /// is forgotten locally instead of failing the reconnect.
    pub(crate) async fn live_transport(&self) -> Result<Transport, BackendError> {
        #[cfg(unix)]
        self.resolve_pending_hello().await?;
        if let Ok(transport) = self.transport() {
            if !transport.is_closed() {
                return Ok(transport);
            }
        }
        // Bounded acquisition: callers must not queue without
        // limit behind a reconnect wedged on a hung daemon.
        let _guard = tokio::time::timeout(RECONNECT_LOCK_TIMEOUT, self.reconnect_lock.lock())
            .await
            .map_err(|_| {
                BackendError::new(
                    ErrorKind::Timeout,
                    "timed out waiting for the amaretto reconnect lock",
                )
            })?;
        if let Ok(transport) = self.transport() {
            if !transport.is_closed() {
                return Ok(transport);
            }
        }
        #[cfg(not(unix))]
        {
            Err(BackendError::new(
                ErrorKind::Transport,
                "amaretto connection is closed",
            ))
        }
        #[cfg(unix)]
        {
            let socket = self.socket.clone().ok_or_else(|| {
                BackendError::new(ErrorKind::Transport, "amaretto connection is closed")
            })?;
            let shared = self
                .transport()
                .ok()
                .map(|transport| transport.shared_state());
            let (daemon, stream) = crate::connector::handshake_async(&socket).await?;
            {
                let mut epoch = self.epoch.lock().map_err(|_| {
                    BackendError::new(ErrorKind::Transport, "amaretto connection lock poisoned")
                })?;
                let next = epoch.checked_next().ok_or_else(|| {
                    BackendError::new(
                        ErrorKind::Conflict,
                        "the amaretto connection epoch overflowed",
                    )
                })?;
                *epoch = next;
            }
            {
                let mut version = self.version.lock().map_err(|_| {
                    BackendError::new(ErrorKind::Transport, "amaretto connection lock poisoned")
                })?;
                *version = daemon;
            }
            let shared = shared.unwrap_or_else(|| {
                Arc::new(Mutex::new(SharedState::with_seen(
                    self.deferred_agents.seen_seqs(),
                )))
            });
            let transport = Transport::spawn_with_shared(stream, shared);
            {
                let mut slot = self.transport.lock().map_err(|_| {
                    BackendError::new(ErrorKind::Transport, "amaretto connection lock poisoned")
                })?;
                *slot = Some(transport.clone());
            }
            // A poisoned attached lock must fail this reconnect,
            // not hand out a healthy transport that re-attached
            // nothing.
            let attached: Vec<String> = self
                .attached
                .lock()
                .map(|set| set.iter().cloned().collect())
                .map_err(|_| {
                    BackendError::new(ErrorKind::Transport, "amaretto connection lock poisoned")
                })?;
            // Re-attach in bounded parallel: serially, each
            // session could hold the reconnect lock for a full
            // request timeout, and every caller queues behind
            // all of it. Unbounded, past roughly the writer
            // queue depth (64) the re-attach sends sit in the
            // writer queue inside the 30s budget, time out, and
            // wedge every later reconnect into the same wall.
            // Eight in flight keeps the queue draining.
            let permits = std::sync::Arc::new(tokio::sync::Semaphore::new(REATTACH_CONCURRENCY));
            let mut refused: Option<BackendError> = None;
            let mut missed = false;
            let mut tasks = tokio::task::JoinSet::new();
            for sid in attached {
                let transport = transport.clone();
                let permits = std::sync::Arc::clone(&permits);
                tasks.spawn(async move {
                    let _permit = permits
                        .acquire_owned()
                        .await
                        .expect("re-attach semaphore is never closed while held");
                    let body = json!({
                        "replay_limit": HISTORY_REPLAY_LIMIT,
                        "env": {},
                    });
                    let result = match tokio::time::timeout(
                        REATTACH_TIMEOUT,
                        transport.request_typed::<SessionAttachRes>(
                            amaretto_proto::client::SESSION_ATTACH,
                            Some(&sid),
                            body,
                        ),
                    )
                    .await
                    {
                        Ok(result) => result,
                        Err(_) => Err(BackendError::new(
                            ErrorKind::Timeout,
                            "re-attaching a session timed out",
                        )),
                    };
                    (sid, result)
                });
            }
            while let Some(joined) = tasks.join_next().await {
                match joined {
                    Ok((sid, Ok(_))) => match transport.take_missed_events(&sid) {
                        Ok(gap) => missed |= gap,
                        Err(error) => {
                            refused.get_or_insert(error);
                        }
                    },
                    Ok((sid, Err(error)))
                        if error.kind == ErrorKind::NotFound || error.kind == ErrorKind::Busy =>
                    {
                        // Gone, or archived by another client:
                        // archiving makes attach refuse with
                        // busy. Forgotten locally either way
                        // (the session cache is kept); failing
                        // here would wedge every later call,
                        // delete included, on this generation.
                        // A poisoned attached lock fails this
                        // reconnect (mark_closed + Err below)
                        // rather than silently keeping a
                        // session the daemon refused.
                        match self.attached.lock() {
                            Ok(mut set) => {
                                set.remove(&sid);
                            }
                            Err(_) => {
                                refused.get_or_insert(BackendError::new(
                                    ErrorKind::Transport,
                                    "amaretto connection lock poisoned",
                                ));
                            }
                        }
                    }
                    Ok((_, Err(error))) => {
                        refused.get_or_insert(error);
                    }
                    Err(error) => {
                        refused.get_or_insert(BackendError::new(
                            ErrorKind::Transport,
                            format!("a re-attach task failed: {error}"),
                        ));
                    }
                }
            }
            if let Some(error) = refused {
                // This generation is missing a session it was asked to
                // re-attach, so it must not be handed out as healthy.
                // Closing it makes the next call reconnect and retry.
                transport.mark_closed();
                return Err(error);
            }
            if missed {
                self.queue_reload();
            }
            Ok(transport)
        }
    }
    pub(crate) fn own_session(&self, session: &SessionKey) -> Result<String, BackendError> {
        if session.server() != self.server {
            return Err(BackendError::new(
                ErrorKind::InvalidRequest,
                "the session belongs to another connection",
            ));
        }
        Ok(session.session().as_str().to_owned())
    }

    pub(crate) fn own_target(&self, target: &OperationTarget) -> Result<String, BackendError> {
        if target.expected_connection() != self.current_epoch()? {
            return Err(BackendError::new(
                ErrorKind::Conflict,
                "the connection changed since this action was prepared",
            ));
        }
        self.own_session(target.session())
    }

    fn is_closed(&self) -> bool {
        #[cfg(unix)]
        if let Some(pending) = self.pending_hello_arc() {
            return pending.failed();
        }
        let Ok(slot) = self.transport.lock() else {
            return true;
        };
        match slot.as_ref() {
            Some(transport) => transport.is_closed(),
            None => {
                #[cfg(unix)]
                {
                    self.stream.lock().is_ok_and(|stream| stream.is_none())
                }
                #[cfg(not(unix))]
                {
                    true
                }
            }
        }
    }

    /// Attaches to one session and caches the snapshot on success.
    pub(crate) async fn attach(
        &self,
        sid: &str,
        replay_limit: u64,
    ) -> Result<SessionAttachRes, BackendError> {
        let transport = self.live_transport().await?;
        let body = serde_json::to_value(SessionAttachReq {
            replay_limit,
            env: std::collections::HashMap::new(),
        })
        .map_err(|error| BackendError::decode(error.to_string()))?;
        let mut attach: SessionAttachRes = transport
            .request_typed(amaretto_proto::client::SESSION_ATTACH, Some(sid), body)
            .await?;
        if transport.take_missed_events(sid)? {
            self.queue_reload();
        }
        // The turn may have moved on while the reply waited to be read.
        if let Some(cache) = transport.session_cache(sid)? {
            attach.state = cache.state.unwrap_or(attach.state);
            attach.status = cache.status.or(attach.status);
        }
        // A poisoned attached lock must fail loudly: silently
        // skipping the insert leaves the session unregistered
        // for every later reconnect while looking attached now.
        self.attached
            .lock()
            .map_err(|_| {
                BackendError::new(ErrorKind::Transport, "amaretto connection lock poisoned")
            })?
            .insert(sid.to_owned());
        if let Ok(mut released) = self.released.lock() {
            released.remove(sid);
        }
        self.note_attached_compaction_state(&transport, sid)?;
        Ok(attach)
    }

    /// Attaches a session again that was released while unused.
    pub(crate) async fn rejoin_released(&self, sid: &str) -> Result<(), BackendError> {
        let released = self
            .released
            .lock()
            .is_ok_and(|released| released.contains(sid));
        if released {
            self.attach(sid, 0).await?;
        }
        Ok(())
    }

    /// Queues a reload for the runtime after an attach reply showed
    /// committed events the live stream did not deliver.
    fn queue_reload(&self) {
        let queued = match self.compaction_watch.lock() {
            Ok(mut watch) => {
                watch.attach_events.push_back(checked_server_event(
                    None,
                    ServerChange::Reload,
                    None,
                ));
                true
            }
            Err(_) => false,
        };
        if queued {
            self.compaction_notify.notify_one();
        }
    }

    /// Surfaces the compacting flag from an attach reply on the event stream:
    /// a running compaction becomes `CompactionStarted`, and one that stopped
    /// without an outcome event asks the runtime to re-read evidence.
    ///
    /// The flag is read from the session cache while the watch is locked. The
    /// reader updates the cache before the event source sees a frame, so a
    /// compaction that ended since the reply is never reported as running.
    fn note_attached_compaction_state(
        &self,
        transport: &Transport,
        sid: &str,
    ) -> Result<(), BackendError> {
        let Ok(session_id) = SessionId::try_new(sid) else {
            return Ok(());
        };
        let mut queued = false;
        if let Ok(mut watch) = self.compaction_watch.lock() {
            let compacting = transport
                .session_cache(sid)?
                .and_then(|cache| cache.state)
                .is_some_and(|state| state.compacting);
            match watch.note_compacting(sid, compacting) {
                Some(CompactionStateSignal::Started) => {
                    watch.attach_events.push_back(checked_server_event(
                        None,
                        ServerChange::CompactionStarted {
                            session: session_id,
                            input: None,
                        },
                        None,
                    ));
                    queued = true;
                }
                Some(CompactionStateSignal::EndedWithoutOutcome) => {
                    watch.attach_events.push_back(checked_server_event(
                        None,
                        ServerChange::Reload,
                        None,
                    ));
                    queued = true;
                }
                None => {}
            }
        }
        if queued {
            self.compaction_notify.notify_one();
        }
        Ok(())
    }

    /// The pending prompts of one session, refreshed by an attach
    /// when the cache knows none. Prompts are kept per owning
    /// session, so a relayed child prompt answers against the
    /// child, never against whichever prompt arrived last.
    async fn pending_prompts(
        &self,
        sid: &str,
    ) -> Result<Vec<amaretto_proto::client::Prompt>, BackendError> {
        let transport = self.live_transport().await?;
        if let Some(cache) = transport.session_cache(sid)? {
            if !cache.prompts.is_empty() {
                return Ok(cache.prompts);
            }
        }
        Ok(self.attach(sid, 0).await?.prompt.into_iter().collect())
    }

    /// The pending prompt with `prompt_id` of one session. A
    /// cache hit answers directly. On a miss the lookup always
    /// asks the daemon by attach: an attach carries a single
    /// prompt and resets the eviction flag, so a non-empty,
    /// non-evicted cache never proves the named prompt is gone
    /// (it may predate every live frame on this connection and
    /// not be the one attach carried). Answering `None` from
    /// the cache alone surfaced as a false "no longer pending".
    async fn pending_prompt_for(
        &self,
        sid: &str,
        prompt_id: &str,
    ) -> Result<Option<amaretto_proto::client::Prompt>, BackendError> {
        let transport = self.live_transport().await?;
        if let Some(cache) = transport.session_cache(sid)? {
            if let Some(prompt) = cache.prompt_by_id(prompt_id) {
                return Ok(Some(prompt.clone()));
            }
            // On a miss, fall through to attach below: see the
            // doc comment on why the cache alone proves nothing.
        }
        Ok(self
            .attach(sid, 0)
            .await?
            .prompt
            .filter(|prompt| prompt.prompt_id == prompt_id))
    }

    /// Sends one `session.respond`. A response that is not the first
    /// is a conflict, never silent success.
    async fn respond(
        &self,
        sid: &str,
        prompt_id: &str,
        answer: PromptAnswer,
    ) -> Result<(), BackendError> {
        let transport = self.live_transport().await?;
        let body = serde_json::to_value(SessionRespondReq {
            prompt_id: prompt_id.to_owned(),
            choice: answer.choice,
            text: answer.text,
            answers: answer.answers,
        })
        .map_err(|error| BackendError::decode(error.to_string()))?;
        let reply: SessionRespondRes = transport
            .request_typed(amaretto_proto::client::SESSION_RESPOND, Some(sid), body)
            .await?;
        if reply.accepted {
            Ok(())
        } else {
            Err(BackendError::new(
                ErrorKind::Conflict,
                "the prompt was already answered or is no longer pending",
            ))
        }
    }

    /// The first compaction outcome event of `sid` past `after_seq`,
    /// paging history forward from the request point. A failed or interrupted
    /// compaction is an outcome too, so it settles the request exactly like a
    /// successful compaction. `None` when the log past the point carries none.
    async fn compaction_event_after(
        &self,
        sid: &str,
        after_seq: i64,
    ) -> Result<Option<amaretto_proto::events::Event>, BackendError> {
        let transport = self.live_transport().await?;
        let mut cursor = Some(after_seq);
        let mut pages = 0usize;
        loop {
            pages += 1;
            if pages > MAX_HISTORY_PAGES {
                return Err(BackendError::decode(
                    "amaretto history paging exceeded the page bound",
                ));
            }
            let body = serde_json::to_value(amaretto_proto::client::SessionHistoryReq {
                direction: amaretto_proto::client::HistoryDirection::Newer,
                cursor,
                limit: 500,
            })
            .map_err(|error| BackendError::decode(error.to_string()))?;
            let reply: amaretto_proto::client::SessionHistoryRes = transport
                .request_typed(amaretto_proto::client::SESSION_HISTORY, Some(sid), body)
                .await?;
            if let Some(event) = reply.events.iter().find(|event| {
                event.kind == amaretto_proto::events::COMPACTION
                    || event.kind == amaretto_proto::events::COMPACTION_FAILED
            }) {
                return Ok(Some(event.clone()));
            }
            let Some(last) = reply.events.last() else {
                return Ok(None);
            };
            if !reply.has_more {
                return Ok(None);
            }
            if !history_edge_advances(false, cursor, last.seq) {
                return Err(BackendError::decode(
                    "amaretto history paging stopped advancing",
                ));
            }
            cursor = Some(last.seq);
        }
    }

    /// Drops this session's tracked compact requests whose
    /// compaction event has landed. Called before a new compact
    /// so a settled alias never blocks or shadows the next one.
    async fn prune_completed_compactions(&self, sid: &str) -> Result<(), BackendError> {
        let tracked: Vec<(String, i64)> = self
            .compact_requests
            .lock()
            .map(|map| {
                map.iter()
                    .filter(|(_, request)| request.sid == sid)
                    .map(|(alias, request)| (alias.clone(), request.after_seq))
                    .collect()
            })
            .unwrap_or_default();
        for (alias, after_seq) in tracked {
            if self.compaction_event_after(sid, after_seq).await?.is_some() {
                if let Ok(mut map) = self.compact_requests.lock() {
                    map.remove(&alias);
                }
            }
        }
        Ok(())
    }

    /// Sends one typed request to one session and decodes its
    /// reply. Every catalog surface below rides this helper so
    /// the frame, session and body travel together.
    pub(crate) async fn session_typed<T>(
        &self,
        sid: &str,
        frame: &str,
        body: Value,
    ) -> Result<T, BackendError>
    where
        T: serde::de::DeserializeOwned,
    {
        let transport = self.live_transport().await?;
        transport.request_typed(frame, Some(sid), body).await
    }

    /// Sends one directory-keyed catalog request (`catalog.*`)
    /// and decodes its reply. The daemon answers these from a
    /// session-less catalog core for the directory, so no
    /// session need exist; the reply shapes are the same as the
    /// session-scoped catalog frames.
    pub(crate) async fn catalog_typed<T>(
        &self,
        frame: &str,
        directory: &str,
    ) -> Result<T, BackendError>
    where
        T: serde::de::DeserializeOwned,
    {
        let transport = self.live_transport().await?;
        let body = json_body(&amaretto_proto::client::CatalogDirectoryReq {
            directory: directory.to_owned(),
        })?;
        transport.request_typed(frame, None, body).await
    }

    /// Reads one page of session history while keeping each record's
    /// producing seq. Shared by `history`, `message`, and the
    /// message-id lookups diff and fork need.
    async fn history_decoded(
        &self,
        session: &SessionKey,
        query: &HistoryQuery,
    ) -> Result<(Vec<conversation::DecodedRecord>, Option<String>), BackendError> {
        let sid = self.own_session(session)?;
        let descending = query.order == Some(PageOrder::Descending);
        let mut cursor = history_cursor(query.cursor.as_deref())?;
        let limit = u64::from(query.limit.unwrap_or(HISTORY_PAGE_LIMIT));
        if cursor.is_none() {
            // The first page of a view also subscribes this connection to
            // the session's live frames, as the replay-based read did.
            // Later cursor pages are plain reads.
            self.attach(&sid, 0).await?;
        }
        let transport = self.live_transport().await?;
        let mut pages = 0usize;
        loop {
            pages += 1;
            if pages > MAX_HISTORY_PAGES {
                return Err(BackendError::decode(
                    "amaretto history paging exceeded the page bound",
                ));
            }
            let body = serde_json::to_value(amaretto_proto::client::SessionHistoryReq {
                direction: if descending {
                    amaretto_proto::client::HistoryDirection::Older
                } else {
                    amaretto_proto::client::HistoryDirection::Newer
                },
                cursor,
                limit,
            })
            .map_err(|error| BackendError::decode(error.to_string()))?;
            let reply: amaretto_proto::client::SessionHistoryRes = transport
                .request_typed(
                    amaretto_proto::client::SESSION_HISTORY,
                    Some(sid.as_str()),
                    body,
                )
                .await?;
            // The edge is the seq the next page continues from: the
            // oldest event for a descending read, the newest otherwise.
            let edge = if descending {
                reply.events.first()
            } else {
                reply.events.last()
            }
            .map(|event| event.seq);
            let mut records = conversation::decode_events(session, &reply.events);
            if descending {
                records.reverse();
            }
            let next = match edge {
                Some(seq) if reply.has_more => Some(seq),
                _ => None,
            };
            match next {
                Some(seq) if records.is_empty() => {
                    // A page that folds to no records is skipped
                    // by continuing from its edge, but only while
                    // the edge actually moves: a daemon handing
                    // back the same edge forever would hang this
                    // read at full request rate.
                    if !history_edge_advances(descending, cursor, seq) {
                        return Err(BackendError::decode(
                            "amaretto history paging stopped advancing",
                        ));
                    }
                    cursor = Some(seq)
                }
                _ => return Ok((records, next.map(|seq| seq.to_string()))),
            }
        }
    }

    /// Finds the first history record naming `wanted` (message native id or
    /// item native id) by paging the whole session log.
    async fn find_message_record(
        &self,
        session: &SessionKey,
        wanted: &str,
    ) -> Result<conversation::DecodedRecord, BackendError> {
        let is_wanted = |record: &HistoryRecord| match record {
            HistoryRecord::Entry(entry) => {
                let by_message = entry
                    .message()
                    .is_some_and(|message| message.native() == wanted);
                by_message || entry.item().native() == wanted
            }
            HistoryRecord::Diagnostic(_) => false,
        };
        let mut query = HistoryQuery::default();
        // Every cursor handed back so far: a daemon repeating
        // an edge (or cycling back to an earlier one) would
        // otherwise refetch the same pages forever, because
        // the guard inside history only fires on the
        // zero-record fold it skips itself.
        let mut seen_cursors: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut pages = 0usize;
        loop {
            pages += 1;
            if pages > MAX_HISTORY_PAGES {
                return Err(BackendError::decode(
                    "amaretto message paging exceeded the page bound",
                ));
            }
            let (records, next) = self.history_decoded(session, &query).await?;
            if let Some(record) = records.into_iter().find(|record| is_wanted(&record.record)) {
                return Ok(record);
            }
            match next {
                Some(next) => {
                    if !paging_progresses(&mut seen_cursors, &next) {
                        return Err(BackendError::decode(
                            "amaretto message paging stopped advancing",
                        ));
                    }
                    query.cursor = Some(next);
                }
                None => break,
            }
        }
        Err(BackendError::new(
            ErrorKind::NotFound,
            "amaretto has no such message in the session history",
        ))
    }

    /// Resolves a message id (or item id) to its history seq by paging the
    /// whole log, as `message` does.
    pub(crate) async fn message_seq(
        &self,
        session: &SessionKey,
        message: &identity::MessageId,
    ) -> Result<i64, BackendError> {
        Ok(self
            .find_message_record(session, message.as_str())
            .await?
            .seq)
    }

    /// The last turn-ended seq strictly before `before_seq`, found by paging
    /// the log from the start so a boundary older than the attach replay
    /// window is not missed.
    pub(crate) async fn turn_boundary_before(
        &self,
        session: &SessionKey,
        before_seq: i64,
    ) -> Result<i64, BackendError> {
        let sid = self.own_session(session)?;
        let transport = self.live_transport().await?;
        let mut cursor = None;
        let mut boundary = 0i64;
        let mut pages = 0usize;
        loop {
            pages += 1;
            if pages > MAX_HISTORY_PAGES {
                return Err(BackendError::decode(
                    "amaretto history paging exceeded the page bound",
                ));
            }
            let body = serde_json::to_value(amaretto_proto::client::SessionHistoryReq {
                direction: amaretto_proto::client::HistoryDirection::Newer,
                cursor,
                limit: u64::from(HISTORY_PAGE_LIMIT),
            })
            .map_err(|error| BackendError::decode(error.to_string()))?;
            let reply: amaretto_proto::client::SessionHistoryRes = transport
                .request_typed(
                    amaretto_proto::client::SESSION_HISTORY,
                    Some(sid.as_str()),
                    body,
                )
                .await?;
            for event in &reply.events {
                if event.seq >= before_seq {
                    return Ok(boundary);
                }
                if event.kind == amaretto_proto::events::TURN_ENDED {
                    boundary = event.seq;
                }
            }
            let Some(last) = reply.events.last() else {
                return Ok(boundary);
            };
            if !reply.has_more {
                return Ok(boundary);
            }
            if !history_edge_advances(false, cursor, last.seq) {
                return Err(BackendError::decode(
                    "amaretto history paging stopped advancing",
                ));
            }
            cursor = Some(last.seq);
        }
    }

    /// The creation-time agent still deferred for one session.
    pub(crate) fn deferred_agent(&self, sid: &str) -> Option<String> {
        self.deferred_agents.get(sid)
    }

    /// Surfaces a still-deferred creation agent as the record's
    /// pending agent when the daemon has reported none: the
    /// daemon cannot report a switch it was never sent, and
    /// sending it at creation would boot a core.
    pub(crate) fn overlay_deferred_agent(&self, record: &mut SessionRecord) {
        if record.pending_agent.is_none() {
            record.pending_agent = self.deferred_agent(record.id.as_str());
        }
    }

    /// Applies the creation-time agent deferred for one session,
    /// through the same `set_agent` path a mid-session switch
    /// takes, so the daemon records it as the pending switch the
    /// next user message applies. Called at the head of the
    /// first message send: a slow core boot or a refused agent
    /// fails that message, never a creation that already
    /// succeeded on the daemon. The entry is dropped only once
    /// the switch is recorded, so a failed first message keeps
    /// the choice for the next attempt.
    pub(crate) async fn apply_deferred_agent(&self, sid: &str) -> Result<(), BackendError> {
        // The switch lock is held across the round trip and the
        // map is read only after acquiring it, so an explicit
        // switch that completed first has already cleared (or
        // replaced) the entry, and one that starts later waits
        // until this older choice is recorded before recording
        // its own. Wire order then always ends at the newest
        // choice, never at a stale deferred one.
        let _switch = self.deferred_agents.lock_switch().await?;
        let Some(agent) = self.deferred_agents.get(sid) else {
            return Ok(());
        };
        self.set_agent(sid, &agent)
            .await
            .map_err(|error| BackendError {
                kind: error.kind,
                status: error.status,
                message: format!(
                    "amaretto session {sid} could not set agent {agent}: {}",
                    error.message
                ),
                too_large: error.too_large,
                conflicts: Vec::new(),
            })?;
        self.deferred_agents.remove_if_match(sid, &agent);
        Ok(())
    }

    /// Finds a session to ask directory-keyed catalog questions
    /// of. Agent and MCP catalogs have directory-keyed frames
    /// (`catalog.*`) with the same reply shapes, used when no
    /// session exists here; file search is session-scoped only.
    /// A location read through a session uses a cached one first
    /// (the first-seen), else the newest session the daemon
    /// lists for the directory. With no session there and no
    /// directory frame for the question, there is no honest
    /// answer to give.
    async fn session_for_directory(&self, directory: &str) -> Result<String, BackendError> {
        let transport = self.live_transport().await?;
        if let Some(sid) = transport.session_in_directory(directory)? {
            return Ok(sid);
        }
        let body = json_body(&SessionListReq {
            cwd: Some(directory.to_owned()),
            limit: 1,
            parent: None,
            include_children: false,
            include_archived: false,
        })?;
        let reply: SessionListRes = transport
            .request_typed(amaretto_proto::client::SESSION_LIST, None, body)
            .await?;
        reply
            .sessions
            .into_iter()
            .next()
            .map(|meta| meta.id)
            .ok_or_else(|| {
                BackendError::new(
                    ErrorKind::NotFound,
                    "amaretto has no session in that directory to ask",
                )
            })
    }
}

/// Serialises one typed request body. A serialisation failure
/// here is our own value refusing the wire shape, so it decodes
/// as a backend decode error rather than a transport failure.
pub(crate) fn json_body<T: serde::Serialize>(value: &T) -> Result<Value, BackendError> {
    serde_json::to_value(value).map_err(|error| BackendError::decode(error.to_string()))
}

fn now_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |elapsed| elapsed.as_millis() as f64)
}

fn cursor_offset(cursor: Option<&str>) -> Result<u64, BackendError> {
    match cursor {
        None | Some("") => Ok(0),
        Some(text) => text.parse::<u64>().map_err(|_| {
            BackendError::new(ErrorKind::InvalidRequest, "invalid session list cursor")
        }),
    }
}

/// The fetch size for one list read: cursor offset plus page
/// limit, never past the window. Saturating, because the offset
/// arrives parsed from a caller-held cursor string.
fn list_fetch(offset: u64, limit: u64) -> u64 {
    offset.saturating_add(limit).min(MAX_LIST_FETCH)
}

/// Whether a session page reaches the window one session.list
/// read can return. When the window is full and the page ends at
/// or past its edge, the rows beyond it are unknown: the page must
/// fail rather than report the catalog as ended.
fn list_window_exceeded(total: u64, offset: u64, limit: u64) -> bool {
    total >= MAX_LIST_FETCH && offset.saturating_add(limit) >= MAX_LIST_FETCH
}

/// The error a full listing window reports instead of an end: a
/// page that reaches the clamp cannot tell an exactly-full catalog
/// from a larger one the daemon cut, so ending silently there
/// would hide every session past the window.
fn list_window_error() -> BackendError {
    BackendError::new(
        ErrorKind::Unknown,
        format!(
            "amaretto reads session lists in windows of {MAX_LIST_FETCH}; \
             this page lies past the window"
        ),
    )
}

/// One draft file attachment decoded and validated for upload.
struct DecodedAttachment {
    /// Inline bytes from the data URI.
    bytes: Vec<u8>,
    /// Declared media type from the data URI, lowercased.
    media_type: String,
    /// Display name the daemon stores.
    name: String,
}

/// An upper bound on the size `encoded` decodes to, from its
/// length and trailing padding alone: every four characters
/// carry three bytes. `None` when the text carries no base64
/// alphabet characters at all is left to the decoder to refuse.
fn decoded_size_upper_bound(encoded: &str) -> Option<u64> {
    if encoded.is_empty() {
        return None;
    }
    let padding = encoded
        .bytes()
        .rev()
        .take_while(|byte| *byte == b'=')
        .count() as u64;
    let groups = (encoded.len() as u64).saturating_add(3) / 4;
    Some(groups.saturating_mul(3).saturating_sub(padding))
}

/// Decodes one PromptDraft file. Only inline base64 data URIs of an
/// allow-listed media type under the daemon's 32 MiB cap pass;
/// anything else fails before any frame is sent, so a draft is
/// never half-uploaded because a later file was refused.
fn decode_attachment(file: &PromptFileAttachment) -> Result<DecodedAttachment, BackendError> {
    use base64::Engine as _;
    let uri = file.uri.trim();
    let Some(rest) = uri.strip_prefix("data:") else {
        return Err(BackendError::unsupported(
            "prompt file references; only inline attachments upload",
        ));
    };
    let Some((header, data)) = rest.split_once(',') else {
        return Err(BackendError::new(
            ErrorKind::InvalidRequest,
            "the attachment data URI has no payload",
        ));
    };
    let mut parts = header.split(';');
    let media_type = parts.next().unwrap_or_default().trim().to_ascii_lowercase();
    let is_base64 = parts
        .next_back()
        .is_some_and(|part| part.trim().eq_ignore_ascii_case("base64"));
    if !is_base64 {
        return Err(BackendError::unsupported("non-base64 inline attachments"));
    }
    if !ADMITTED_MEDIA_TYPES.contains(&media_type.as_str()) {
        return Err(BackendError::new(
            ErrorKind::InvalidRequest,
            format!("the daemon does not admit {media_type} attachments"),
        ));
    }
    // Refuse an over-cap attachment from its encoded length
    // before allocating the decoded vec: base64 expands by
    // roughly a third, so the encoded length bounds the decoded
    // size within a couple of bytes of padding.
    let encoded = data.trim();
    if let Some(estimate) = decoded_size_upper_bound(encoded) {
        if estimate > MAX_ATTACHMENT_BYTES {
            return Err(BackendError {
                kind: ErrorKind::InvalidRequest,
                status: None,
                message: format!(
                    "the attachment is about {estimate} bytes and the daemon limit is {MAX_ATTACHMENT_BYTES}"
                ),
                too_large: true,
                conflicts: Vec::new(),
            });
        }
    }
    let bytes = base64::prelude::BASE64_STANDARD
        .decode(encoded)
        .map_err(|_| {
            BackendError::new(
                ErrorKind::InvalidRequest,
                "the attachment bytes are not valid base64",
            )
        })?;
    if bytes.is_empty() {
        return Err(BackendError::new(
            ErrorKind::InvalidRequest,
            "the attachment is empty",
        ));
    }
    if bytes.len() as u64 > MAX_ATTACHMENT_BYTES {
        return Err(BackendError {
            kind: ErrorKind::InvalidRequest,
            status: None,
            message: format!(
                "the attachment is {} bytes and the daemon limit is {MAX_ATTACHMENT_BYTES}",
                bytes.len()
            ),
            too_large: true,
            conflicts: Vec::new(),
        });
    }
    let name = file
        .name
        .as_deref()
        .map(|name| name.rsplit(['/', '\\']).next().unwrap_or(name).trim())
        .filter(|name| !name.is_empty())
        .unwrap_or("attachment")
        .to_owned();
    Ok(DecodedAttachment {
        bytes,
        media_type,
        name,
    })
}

/// One attachment the daemon committed, with the image dimensions
/// it reported when it sniffed an image. The harness inbox echo
/// has no dimension slot, so dimensions are carried here for the
/// mapping and its tests, not invented into the prompt payload.
struct UploadedAttachment {
    /// Wire attachment for session.input / session.steer.
    wire: ProtoAttachment,
}

/// Maps one blob.commit result to the wire attachment, checking
/// the committed size against what was declared for the upload.
fn committed_attachment(
    commit: &BlobCommitRes,
    name: &str,
    declared_size: u64,
) -> Result<UploadedAttachment, BackendError> {
    if commit.handle.is_empty() || commit.media_type.is_empty() {
        return Err(BackendError::decode(
            "amaretto committed an attachment with no handle or media type".to_owned(),
        ));
    }
    if commit.size < 0 || commit.size as u64 != declared_size {
        return Err(BackendError::decode(format!(
            "amaretto committed {} bytes for a {declared_size}-byte upload",
            commit.size
        )));
    }
    Ok(UploadedAttachment {
        wire: ProtoAttachment {
            handle: commit.handle.clone(),
            media_type: commit.media_type.clone(),
            name: name.to_owned(),
        },
    })
}

/// Uploads one decoded attachment through blob.begin/append/commit.
/// A failure after begin aborts the upload best-effort so no
/// in-flight upload is left to expire on its own.
async fn upload_attachment(
    transport: &Transport,
    decoded: &DecodedAttachment,
) -> Result<UploadedAttachment, BackendError> {
    use base64::Engine as _;
    // Cancellation guard: if this future is dropped after
    // begin (caller cancels mid-upload), the explicit error
    // paths below never run, so the guard spawns the abort on
    // drop. Disarmed once an explicit abort has run or the
    // commit reply has landed.
    struct UploadAbortGuard {
        transport: Option<Transport>,
        upload_id: String,
    }
    impl UploadAbortGuard {
        fn disarm(&mut self) {
            self.transport = None;
        }
    }
    impl Drop for UploadAbortGuard {
        fn drop(&mut self) {
            if let Some(transport) = self.transport.take() {
                let upload_id = self.upload_id.clone();
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    handle.spawn(async move {
                        let body = serde_json::to_value(BlobAbortReq { upload_id })
                            .unwrap_or_else(|_| json!({}));
                        drop(
                            transport
                                .request_typed::<Value>(BLOB_ABORT, None, body)
                                .await,
                        );
                    });
                }
            }
        }
    }
    let declared_size = decoded.bytes.len() as u64;
    let begin_body = serde_json::to_value(BlobBeginReq {
        size: declared_size,
        media_type: decoded.media_type.clone(),
        name: decoded.name.clone(),
    })
    .map_err(|error| BackendError::decode(error.to_string()))?;
    let begin: BlobBeginRes = transport
        .request_typed(BLOB_BEGIN, None, begin_body)
        .await?;
    let upload_id = begin.upload_id;
    let mut abort_guard = UploadAbortGuard {
        transport: Some(transport.clone()),
        upload_id: upload_id.clone(),
    };
    let abort = |transport: &Transport, upload_id: String| {
        let transport = transport.clone();
        async move {
            let body =
                serde_json::to_value(BlobAbortReq { upload_id }).unwrap_or_else(|_| json!({}));
            drop(
                transport
                    .request_typed::<Value>(BLOB_ABORT, None, body)
                    .await,
            );
        }
    };
    let mut offset = 0usize;
    while offset < decoded.bytes.len() {
        let end = (offset + UPLOAD_CHUNK_BYTES).min(decoded.bytes.len());
        let body = match serde_json::to_value(BlobAppendReq {
            upload_id: upload_id.clone(),
            offset: offset as u64,
            data: base64::prelude::BASE64_STANDARD.encode(&decoded.bytes[offset..end]),
        }) {
            Ok(body) => body,
            Err(error) => {
                abort(transport, upload_id.clone()).await;
                abort_guard.disarm();
                return Err(BackendError::decode(error.to_string()));
            }
        };
        let appended: BlobAppendRes = match transport.request_typed(BLOB_APPEND, None, body).await {
            Ok(appended) => appended,
            Err(error) => {
                abort(transport, upload_id.clone()).await;
                abort_guard.disarm();
                return Err(error);
            }
        };
        if appended.received != end as u64 {
            abort(transport, upload_id.clone()).await;
            abort_guard.disarm();
            return Err(BackendError::decode(format!(
                "amaretto received {} of {} uploaded bytes",
                appended.received, end
            )));
        }
        offset = end;
    }
    let commit_body = match serde_json::to_value(BlobCommitReq {
        upload_id: upload_id.clone(),
    }) {
        Ok(body) => body,
        Err(error) => {
            abort(transport, upload_id.clone()).await;
            abort_guard.disarm();
            return Err(BackendError::decode(error.to_string()));
        }
    };
    let commit: BlobCommitRes = match transport
        .request_typed(BLOB_COMMIT, None, commit_body)
        .await
    {
        Ok(commit) => commit,
        Err(error) => {
            abort(transport, upload_id.clone()).await;
            abort_guard.disarm();
            return Err(error);
        }
    };
    // The commit reply landed: the upload is no longer ours
    // to abort, whatever validation of the reply says next.
    abort_guard.disarm();
    committed_attachment(&commit, &decoded.name, declared_size)
}

/// Records one session's queue counts and reports whether they moved
/// from the last values seen. A session seen for the first time counts
/// from zero, so an empty queue is not a change.
fn queue_counts_moved(
    seen: &mut HashMap<String, (u64, u64)>,
    sid: &str,
    counts: (u64, u64),
) -> bool {
    seen.insert(sid.to_owned(), counts).unwrap_or((0, 0)) != counts
}

/// Live event source: one broadcast subscription plus the stateful
/// translator for committed events.
struct LiveEvents {
    server: ServerId,
    /// The connection's attached set, shared so an archive or
    /// delete notice from another client prunes the session
    /// here: a reconnect must not re-attach a session the
    /// daemon now refuses.
    attached: Arc<Mutex<BTreeSet<String>>>,
    receiver: broadcast::Receiver<RawNotif>,
    translator: LiveTranslator,
    /// Translator events queued behind the one just returned (a
    /// parent settle queued behind its script children's synthetic
    /// failures), handed out before the next frame is read.
    pending: std::collections::VecDeque<harness_api::ServerEvent>,
    /// Last reported (steer, deferred) queue counts per amaretto
    /// session id. A change here is what tells the runtime its
    /// cached inbox is stale.
    queue_counts: HashMap<String, (u64, u64)>,
    /// Last permission mode reported per amaretto session id, so only a
    /// status that changes it raises an event.
    modes_seen: HashMap<String, harness_api::PermissionMode>,
    /// Last command list per amaretto session id, mirroring the
    /// transport cache so an identical COMMANDS push reports
    /// nothing while a changed one refreshes the catalog.
    commands_seen: HashMap<String, Vec<CommandInfo>>,
    /// The connection's tracked compact requests, shared so a
    /// live compaction.failed frame can settle (drop) the entry
    /// it finished: no committed event ever lands for a failure.
    compact_requests: Arc<Mutex<HashMap<String, CompactRequest>>>,
    /// Session compacting state shared with the connection.
    compaction_watch: Arc<Mutex<CompactionWatch>>,
    /// Wakes this stream when an attach reply queues a state change.
    compaction_notify: Arc<tokio::sync::Notify>,
}

impl LiveEvents {
    fn session_key(&self, sid: &str) -> Result<SessionKey, BackendError> {
        let session = SessionId::try_new(sid)
            .map_err(|_| BackendError::decode("amaretto sent an invalid session identifier"))?;
        Ok(SessionKey::new(self.server, session))
    }

    /// Queues the parts of a stream that was already running at an attach.
    fn seed_from_attach(&mut self, raw: &RawNotif) {
        let Some(sid) = raw.sid.as_deref() else {
            return;
        };
        let Ok(key) = self.session_key(sid) else {
            return;
        };
        // The attach request itself reports a reply it cannot decode.
        if let Some(live) = raw.body.get("live") {
            if let Ok(live) = serde_json::from_value(live.clone()) {
                let events = self.translator.seed_stream(&key, &live);
                self.pending.extend(events);
            }
        }
        let commands = raw
            .body
            .get("commands")
            .and_then(|commands| serde_json::from_value(commands.clone()).ok())
            .unwrap_or_default();
        self.commands_seen.insert(sid.to_owned(), commands);
    }

    /// Drops the oldest tracked compact request for this
    /// session that the failure can settle: a durable event must
    /// be past the request point, while a live frame names no seq
    /// and settles the oldest. Keeping it would report the
    /// compaction pending forever (its alias resolving NotFound
    /// on every read, the map growing, and every pending check
    /// rescanning history for an event that will never land). The
    /// failure itself still reaches the runtime as the
    /// CompactionFailed change, so dropping here loses nothing.
    fn settle_failed_compaction(&self, sid: &str, seq: Option<i64>) {
        if let Ok(mut map) = self.compact_requests.lock() {
            let oldest = map
                .iter()
                .filter(|(_, request)| {
                    request.sid == sid && seq.is_none_or(|seq| request.after_seq < seq)
                })
                .min_by(|(_, left), (_, right)| {
                    left.after_seq.cmp(&right.after_seq).then_with(|| {
                        left.created_ms
                            .partial_cmp(&right.created_ms)
                            .unwrap_or(std::cmp::Ordering::Equal)
                    })
                })
                .map(|(alias, _)| alias.clone());
            if let Some(alias) = oldest {
                map.remove(&alias);
            }
        }
    }

    fn note_compaction_started(&self, sid: &str) {
        if let Ok(mut watch) = self.compaction_watch.lock() {
            watch.note_started(sid);
        }
    }

    fn note_compaction_outcome(&self, sid: &str) {
        if let Ok(mut watch) = self.compaction_watch.lock() {
            watch.note_outcome(sid);
        }
    }

    fn translate(&mut self, raw: RawNotif) -> ServerEvent {
        let plain = |change: ServerChange| checked_server_event(None, change, None);
        match raw.t.as_str() {
            amaretto_proto::client::EVENT => {
                let Some(sid) = raw.sid.as_deref() else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                let Ok(key) = self.session_key(sid) else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                let Ok(notif) = serde_json::from_value::<EventNotif>(raw.body) else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                let event = self.translator.translate(&key, &notif.event);
                match &event.change {
                    ServerChange::CompactionEnded { .. } => self.note_compaction_outcome(sid),
                    ServerChange::CompactionFailed { .. } => {
                        self.note_compaction_outcome(sid);
                        self.settle_failed_compaction(sid, Some(notif.event.seq));
                    }
                    _ => {}
                }
                event
            }
            amaretto_proto::client::PROMPT => {
                let Ok(notif) = serde_json::from_value::<PromptNotif>(raw.body) else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                let sid_text = raw
                    .sid
                    .clone()
                    .or_else(|| notif.sid.clone())
                    .or_else(|| notif.prompt.via_child.clone())
                    .unwrap_or_default();
                self.translator
                    .note_prompt(&notif.prompt.prompt_id, &sid_text, notif.prompt.kind);
                let Ok(key) = self.session_key(&sid_text) else {
                    return plain(ServerChange::Other);
                };
                match notif.prompt.kind {
                    PromptKind::Approval => {
                        match interactions::permission_request(&key, &notif.prompt) {
                            Ok(request) => plain(ServerChange::PermissionAsked(request)),
                            Err(_) => plain(ServerChange::Undecodable(
                                amaretto_proto::client::PROMPT.to_owned(),
                            )),
                        }
                    }
                    PromptKind::Question => match interactions::form_info(&key, &notif.prompt) {
                        Ok(form) => plain(ServerChange::FormCreated(form)),
                        Err(_) => plain(ServerChange::Undecodable(
                            amaretto_proto::client::PROMPT.to_owned(),
                        )),
                    },
                }
            }
            amaretto_proto::client::PROMPT_RESOLVED => {
                let Ok(notif) = serde_json::from_value::<PromptResolvedNotif>(raw.body) else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                // Prompt ids repeat across sessions, so the take
                // is scoped by the envelope session when the
                // frame named one; the id-only fallback covers a
                // session-less envelope.
                let known = match raw.sid.as_deref() {
                    Some(sid) => self
                        .translator
                        .take_prompt(sid, &notif.prompt_id)
                        .map(|kind| (sid.to_owned(), kind)),
                    None => self.translator.take_prompt_any(&notif.prompt_id),
                };
                let sid_text = raw
                    .sid
                    .clone()
                    .or_else(|| known.as_ref().map(|(sid, _)| sid.clone()));
                let Some(sid_text) = sid_text else {
                    return plain(ServerChange::Other);
                };
                let Ok(session_id) = SessionId::try_new(sid_text) else {
                    return plain(ServerChange::Other);
                };
                match known.map(|(_, kind)| kind) {
                    Some(PromptKind::Approval) => match PermissionId::try_new(&notif.prompt_id) {
                        Ok(request) => plain(ServerChange::PermissionReplied {
                            session: session_id,
                            request,
                        }),
                        Err(_) => plain(ServerChange::Other),
                    },
                    Some(PromptKind::Question) => match FormId::try_new(&notif.prompt_id) {
                        Ok(form) => plain(ServerChange::FormReplied {
                            session: session_id,
                            form,
                        }),
                        Err(_) => plain(ServerChange::Other),
                    },
                    None => plain(ServerChange::Other),
                }
            }
            amaretto_proto::client::STATE => {
                let Ok(notif) = serde_json::from_value::<StateNotif>(raw.body) else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                let Some(sid) = raw.sid.as_deref() else {
                    return plain(ServerChange::Other);
                };
                let Ok(session_id) = SessionId::try_new(sid) else {
                    return plain(ServerChange::Other);
                };
                let turn_change = if notif.state.turn == TurnState::Idle {
                    ServerChange::SessionIdle {
                        session: session_id.clone(),
                    }
                } else {
                    ServerChange::SessionStatus {
                        session: session_id.clone(),
                        status: SessionStatus::Busy,
                    }
                };
                let signal = self
                    .compaction_watch
                    .lock()
                    .ok()
                    .and_then(|mut watch| watch.note_compacting(sid, notif.state.compacting));
                match signal {
                    Some(CompactionStateSignal::Started) => {
                        // The turn change arrives first, so a settled idle turn
                        // cannot cancel the compaction that just started.
                        self.pending.push_back(plain(turn_change));
                        plain(ServerChange::CompactionStarted {
                            session: session_id,
                            input: None,
                        })
                    }
                    Some(CompactionStateSignal::EndedWithoutOutcome) => {
                        if notif.state.turn != TurnState::Idle {
                            self.pending.push_back(plain(ServerChange::Reload));
                        }
                        plain(turn_change)
                    }
                    None => plain(turn_change),
                }
            }
            amaretto_proto::client::VIEW => {
                // A view is a live, unstored notification naming no turn.
                // The translator turns a diff view into a TurnDiff only
                // when it knows the running turn; every other view reaches
                // the client as renderable CommandOutput.
                let Some(sid) = raw.sid.as_deref() else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                let Ok(key) = self.session_key(sid) else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                let Ok(view) = serde_json::from_value::<ViewFrame>(raw.body) else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                self.translator.translate_view(&key, view)
            }
            amaretto_proto::client::SESSION_SWITCH => {
                // A rewind (or other daemon fork-and-switch) created
                // a new session for this client. The harness has no
                // switch-to change variant, so the honest closest
                // signal is SessionCreated, which makes the runtime
                // re-list and surface the forked session instead of
                // hiding it behind the source session.
                match serde_json::from_value::<SessionSwitchFrame>(raw.body) {
                    Ok(frame)
                        if SessionId::try_new(&frame.to_sid).is_ok()
                            && SessionId::try_new(&frame.from_sid).is_ok() =>
                    {
                        plain(ServerChange::SessionCreated)
                    }
                    _ => plain(ServerChange::Undecodable(raw.t)),
                }
            }
            amaretto_proto::client::NOTICE => {
                // The text is the daemon's own wording. The runtime decides
                // what a severity means to the person, so nothing is dropped
                // here.
                let Ok(notif) = serde_json::from_value::<NoticeNotif>(raw.body) else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                let severity = match notif.level {
                    NoticeLevel::Info => NoticeSeverity::Info,
                    NoticeLevel::Warn => NoticeSeverity::Warning,
                    NoticeLevel::Error => NoticeSeverity::Error,
                };
                plain(ServerChange::Notice {
                    severity,
                    text: notif.text,
                })
            }
            amaretto_proto::client::SESSION_CHANGED => {
                // The daemon's rename, archive and delete notice, sent to
                // every connection, so other clients see the same change
                // the editing client did.
                let Ok(notif) =
                    serde_json::from_value::<amaretto_proto::client::SessionChangedNotif>(raw.body)
                else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                let Ok(session) = SessionId::try_new(&notif.session) else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                // An archive or delete by another client ends
                // this connection's attachment: drop it from the
                // set a reconnect re-attaches. Unarchiving keeps
                // whatever attachment state already holds.
                let prune = matches!(
                    &notif.change,
                    amaretto_proto::client::SessionChange::Deleted
                        | amaretto_proto::client::SessionChange::Archived { archived: true }
                );
                if prune {
                    if let Ok(mut set) = self.attached.lock() {
                        set.remove(notif.session.as_str());
                    }
                }
                plain(match notif.change {
                    amaretto_proto::client::SessionChange::Renamed { title } => {
                        ServerChange::SessionRenamed { session, title }
                    }
                    amaretto_proto::client::SessionChange::Archived { archived } => {
                        ServerChange::SessionArchived { session, archived }
                    }
                    amaretto_proto::client::SessionChange::Deleted => {
                        ServerChange::SessionDeleted { session }
                    }
                })
            }
            amaretto_proto::client::LIVE => {
                let Some(sid) = raw.sid.as_deref() else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                let Ok(key) = self.session_key(sid) else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                let Ok(notif) = serde_json::from_value::<LiveNotif>(raw.body) else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                let event = self.translator.translate_live(&key, notif.live);
                match &event.change {
                    ServerChange::CompactionStarted { .. } => self.note_compaction_started(sid),
                    ServerChange::CompactionFailed { .. } => {
                        self.note_compaction_outcome(sid);
                        self.settle_failed_compaction(sid, None);
                    }
                    _ => {}
                }
                event
            }
            amaretto_proto::client::STATUS => {
                let Some(sid) = raw.sid.as_deref() else {
                    return plain(ServerChange::Other);
                };
                let Ok(key) = self.session_key(sid) else {
                    return plain(ServerChange::Other);
                };
                let Ok(notif) = serde_json::from_value::<StatusNotif>(raw.body) else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                // The status is the only report of a mode change, and one
                // status can carry both that and a moved queue.
                if let Some(mode) =
                    harness_api::PermissionMode::from_wire(&notif.status.permission_mode)
                {
                    if self.modes_seen.insert(sid.to_owned(), mode) != Some(mode) {
                        self.pending
                            .push_back(plain(ServerChange::PermissionModeChanged {
                                session: key.session().clone(),
                                mode,
                            }));
                    }
                }
                // The status carries the queue counts, not the entries.
                // A moved count means the queue changed, so the runtime
                // re-reads it. Steers and deferred messages are counted
                // separately, so a cancel shows as a count change too.
                let counts = (notif.status.steer_queued, notif.status.deferred_queued);
                if queue_counts_moved(&mut self.queue_counts, sid, counts) {
                    plain(ServerChange::InboxChanged {
                        session: key.session().clone(),
                    })
                } else {
                    plain(ServerChange::Other)
                }
            }
            amaretto_proto::client::COMMANDS => {
                let Some(sid) = raw.sid.as_deref() else {
                    return plain(ServerChange::Other);
                };
                let Ok(notif) = serde_json::from_value::<CommandsNotif>(raw.body) else {
                    return plain(ServerChange::Other);
                };
                let changed = self
                    .commands_seen
                    .insert(sid.to_owned(), notif.commands.clone())
                    .as_ref()
                    != Some(&notif.commands);
                if changed {
                    plain(ServerChange::CatalogChanged {
                        kind: harness_api::CatalogChangeKind::Commands,
                        server: None,
                    })
                } else {
                    plain(ServerChange::Other)
                }
            }
            other => plain(ServerChange::Unknown(other.to_owned())),
        }
    }
}

impl EventSource for LiveEvents {
    fn next(&mut self) -> harness_api::NextEvent<'_> {
        Box::pin(async move {
            let attached = match self.compaction_watch.lock() {
                Ok(mut watch) => std::mem::take(&mut watch.attach_events),
                Err(_) => {
                    return Some(Err(BackendError::new(
                        ErrorKind::Transport,
                        "amaretto connection lock poisoned",
                    )))
                }
            };
            self.pending.extend(attached);
            if let Some(event) = self.pending.pop_front() {
                return Some(Ok(event));
            }
            loop {
                let notify = Arc::clone(&self.compaction_notify);
                let notified = notify.notified();
                let attached = match self.compaction_watch.lock() {
                    Ok(mut watch) => std::mem::take(&mut watch.attach_events),
                    Err(_) => {
                        return Some(Err(BackendError::new(
                            ErrorKind::Transport,
                            "amaretto connection lock poisoned",
                        )))
                    }
                };
                if !attached.is_empty() {
                    self.pending.extend(attached);
                    return Some(Ok(self
                        .pending
                        .pop_front()
                        .expect("attach events were just queued")));
                }
                tokio::select! {
                    biased;
                    () = notified => continue,
                    result = self.receiver.recv() => match result {
                        Ok(raw) if raw.t == ATTACH_LIVE => {
                            self.seed_from_attach(&raw);
                            if let Some(event) = self.pending.pop_front() {
                                return Some(Ok(event));
                            }
                        }
                        Ok(raw) => {
                            let event = self.translate(raw);
                            self.pending.push_back(event);
                            self.pending.extend(self.translator.take_pending());
                            return Some(Ok(self
                                .pending
                                .pop_front()
                                .expect("pending was just extended")));
                        }
                        Err(broadcast::error::RecvError::Lagged(lagged)) => {
                            return Some(Err(BackendError::new(
                                ErrorKind::Transport,
                                format!(
                                    "amaretto event stream lagged by {lagged} frames; re-read history"
                                ),
                            )));
                        }
                        Err(broadcast::error::RecvError::Closed) => return None,
                    }
                }
            }
        })
    }
}

/// Page size when a history query names none. The daemon clamps any request
/// to its own maximum, so this only shapes the common case.
const HISTORY_PAGE_LIMIT: u32 = 200;

/// Whether a next cursor is new to this paging loop. The
/// first sighting records it and advances; a repeat means the
/// daemon handed back an edge this loop already followed, so
/// continuing would refetch the same page forever.
fn paging_progresses(seen: &mut std::collections::HashSet<String>, next: &str) -> bool {
    seen.insert(next.to_owned())
}

/// Whether a history page edge moves past the cursor the page
/// was asked from: upward for a newer read, downward for an
/// older one. No cursor yet always advances.
fn history_edge_advances(descending: bool, cursor: Option<i64>, edge: i64) -> bool {
    match cursor {
        None => true,
        Some(from) if descending => edge < from,
        Some(from) => edge > from,
    }
}

/// Parses a history cursor. Amaretto cursors are the seq of a page edge; an
/// absent or empty cursor starts from the appropriate end of the log.
fn history_cursor(cursor: Option<&str>) -> Result<Option<i64>, BackendError> {
    match cursor {
        None | Some("") => Ok(None),
        Some(text) => text
            .parse::<i64>()
            .map(Some)
            .map_err(|_| BackendError::new(ErrorKind::InvalidRequest, "invalid history cursor")),
    }
}

/// Amaretto's session list filters by exact cwd, parent and archived
/// state, newest first. Search and project have no wire field, and the
/// daemon cannot reverse its order, so those are refused.
const SESSION_FILTER_SUPPORT: SessionFilterSupport = SessionFilterSupport {
    search: false,
    archived: true,
    directory: true,
    project: false,
    ascending_order: false,
};

impl SessionBackend for AmarettoConnection {
    fn info(&self) -> Pending<'_, BackendInfo> {
        Box::pin(async move {
            // Awaits an outstanding hello without installing its
            // stream (that stays resolve_pending_hello's job, on
            // the first live call): success reports the version
            // and leaves the pending slot for the installer. A
            // failure settles with the stored error and clears
            // the slot, so the next live call redials cleanly
            // instead of re-reading the stored failure forever,
            // and a later successful reconnect is not
            // contradicted by it here.
            #[cfg(unix)]
            if let Some(pending) = self.pending_hello_arc() {
                match pending.await_outcome().await {
                    Ok(version) => return Ok(BackendInfo { version }),
                    Err(error) => {
                        self.clear_pending_hello();
                        return Err(error);
                    }
                }
            }
            if self.is_closed() {
                Err(BackendError::new(
                    ErrorKind::Transport,
                    "amaretto connection is closed",
                ))
            } else {
                // A poisoned version lock is a failure, never a
                // success-shaped empty version.
                let version = self
                    .version
                    .lock()
                    .map(|version| version.clone())
                    .map_err(|_| {
                        BackendError::new(ErrorKind::Transport, "amaretto connection lock poisoned")
                    })?;
                Ok(BackendInfo { version })
            }
        })
    }

    fn events(&self) -> Pending<'_, Box<dyn EventSource>> {
        let server = self.server;
        Box::pin(async move {
            let transport = self.live_transport().await?;
            let (receiver, early_attaches) = transport.subscribe();
            let mut events = LiveEvents {
                server,
                attached: Arc::clone(&self.attached),
                receiver,
                translator: LiveTranslator::default(),
                pending: std::collections::VecDeque::new(),
                queue_counts: HashMap::new(),
                modes_seen: HashMap::new(),
                commands_seen: HashMap::new(),
                compact_requests: Arc::clone(&self.compact_requests),
                compaction_watch: Arc::clone(&self.compaction_watch),
                compaction_notify: Arc::clone(&self.compaction_notify),
            };
            for live in early_attaches {
                events.seed_from_attach(&live);
            }
            Ok(Box::new(events) as Box<dyn EventSource>)
        })
    }

    fn list_sessions<'a>(&'a self, filter: &'a SessionFilter) -> Pending<'a, SessionPage> {
        Box::pin(async move {
            filter.check_supported(SESSION_FILTER_SUPPORT)?;
            let transport = self.live_transport().await?;
            let offset = cursor_offset(filter.cursor.as_deref())?;
            let limit = filter.limit.map_or(DEFAULT_LIST_LIMIT, u64::from);
            let fetch = list_fetch(offset, limit);
            // The harness filter names a parent or asks for the root
            // catalog; it has no separate include-children flag. A
            // parent query is exactly a children query, so it must
            // include subagent-kind sessions. A root query excludes
            // them, matching the other adapters' root catalogs; the
            // children still arrive through their parent query with
            // SessionRecord.parent set from the daemon metadata.
            let body = serde_json::to_value(SessionListReq {
                cwd: filter.directory.clone(),
                limit: fetch,
                parent: filter
                    .parent
                    .as_ref()
                    .map(|parent| parent.as_str().to_owned()),
                include_children: filter.parent.is_some(),
                // No archived preference keeps the old behavior: ask
                // for archived rows too and carry the daemon's
                // archived_at as SessionRecord.archived. An explicit
                // filter is the caller's to choose.
                include_archived: filter.archived.unwrap_or(true),
            })
            .map_err(|error| BackendError::decode(error.to_string()))?;
            let reply: SessionListRes = transport
                .request_typed(amaretto_proto::client::SESSION_LIST, None, body)
                .await?;
            let total = reply.sessions.len() as u64;
            if list_window_exceeded(total, offset, limit) {
                return Err(list_window_error());
            }
            let mut page: Vec<SessionRecord> = reply
                .sessions
                .iter()
                .skip(usize::try_from(offset).unwrap_or(usize::MAX))
                .take(usize::try_from(limit).unwrap_or(usize::MAX))
                .map(|meta| {
                    // Enrich from the last status/state this connection
                    // saw for the session, the same cache session()
                    // refreshes by attach. A session never attached
                    // or reported on keeps the empty usage rather
                    // than numbers the daemon never sent us.
                    let cache = transport.session_cache(&meta.id)?;
                    catalog::session_record(
                        meta,
                        cache.as_ref().and_then(|cache| cache.status.as_ref()),
                        cache
                            .as_ref()
                            .and_then(|cache| cache.state.map(|state| state.turn)),
                    )
                })
                .collect::<Result<_, _>>()?;
            for record in &mut page {
                record.revert = self.staged_revert(record.id.as_str())?;
                self.overlay_deferred_agent(record);
            }
            let covered = offset.saturating_add(page.len() as u64);
            let next = if total > covered {
                Some(covered.to_string())
            } else {
                None
            };
            Ok(SessionPage {
                sessions: page,
                next,
            })
        })
    }

    fn session<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, SessionRecord> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            match self.attach(&sid, 0).await {
                Ok(attach) => {
                    let mut record = catalog::session_record(
                        &attach.session,
                        attach.status.as_ref(),
                        Some(attach.state.turn),
                    )?;
                    record.revert = self.staged_revert(&sid)?;
                    self.overlay_deferred_agent(&mut record);
                    Ok(record)
                }
                Err(error) if error.kind == ErrorKind::Busy => {
                    // An archived session refuses attach with busy
                    // but stays listable. Read it from the list
                    // (which carries archived_at) instead of
                    // reporting an archived session as unreadable.
                    let transport = self.live_transport().await?;
                    let body = serde_json::to_value(SessionListReq {
                        cwd: None,
                        limit: MAX_LIST_FETCH,
                        parent: None,
                        include_children: true,
                        include_archived: true,
                    })
                    .map_err(|error| BackendError::decode(error.to_string()))?;
                    let reply: SessionListRes = transport
                        .request_typed(amaretto_proto::client::SESSION_LIST, None, body)
                        .await?;
                    let Some(meta) = reply.sessions.iter().find(|meta| meta.id == sid) else {
                        // A full window that does not name this
                        // session may simply have cut it: that is
                        // the window error, not the attach refusal
                        // this fallback started from.
                        if (reply.sessions.len() as u64) >= MAX_LIST_FETCH {
                            return Err(list_window_error());
                        }
                        return Err(error);
                    };
                    let mut record = catalog::session_record(meta, None, None)?;
                    record.revert = self.staged_revert(&sid)?;
                    self.overlay_deferred_agent(&mut record);
                    Ok(record)
                }
                Err(error) => Err(error),
            }
        })
    }

    fn create_session<'a>(&'a self, new: &'a NewSession) -> Pending<'a, SessionRecord> {
        Box::pin(async move {
            if new.title.is_some() {
                return Err(BackendError::unsupported("session titles at creation"));
            }
            if new.policy.is_some() {
                return Err(BackendError::unsupported(
                    "choosing a permission policy at creation",
                ));
            }
            // A blank agent can never be recorded, so refuse it
            // before anything is created rather than after.
            if new
                .agent
                .as_deref()
                .is_some_and(|agent| agent.trim().is_empty())
            {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "the agent name must not be empty",
                ));
            }
            let transport = self.live_transport().await?;
            // `session.create` has no agent field. Sending
            // `session.agent.set` here would boot a Lisp core
            // inside the create call, so a slow or failed boot
            // used to report a creation failure for a session
            // the daemon had already created. Instead the
            // session is reported created and the chosen agent
            // is held as this connection's deferred switch: the
            // first user message applies it through the same
            // `session.agent.set` a mid-session switch sends
            // (see `apply_deferred_agent`), and a refusal there
            // fails that message, not this creation.
            let body = serde_json::to_value(SessionCreateReq {
                cwd: new.directory.as_str().to_owned(),
                model: new.model.as_ref().map(catalog::wire_model_ref),
                profile: None,
                env: std::collections::HashMap::new(),
            })
            .map_err(|error| BackendError::decode(error.to_string()))?;
            let reply: SessionCreateRes = transport
                .request_typed(amaretto_proto::client::SESSION_CREATE, None, body)
                .await?;
            let mut record = catalog::session_record(&reply.session, None, None)?;
            if let Some(agent) = new.agent.as_deref() {
                self.deferred_agents.insert(&reply.session.id, agent);
                record.pending_agent = Some(agent.to_owned());
            }
            Ok(record)
        })
    }

    fn history<'a>(
        &'a self,
        session: &'a SessionKey,
        query: &'a HistoryQuery,
    ) -> Pending<'a, HistoryPage> {
        Box::pin(async move {
            // Reads the whole log in server pages, not just the replay window.
            // A server page is a bounded run of events, and folding events
            // into records can leave it with none; `history_decoded` keeps
            // reading until a page carries a record or the log ends, so a
            // page with `next` set is never empty.
            let (records, next) = self.history_decoded(session, query).await?;
            Ok(HistoryPage {
                records: records.into_iter().map(|record| record.record).collect(),
                next,
            })
        })
    }

    fn message<'a>(&'a self, message: &'a MessageKey) -> Pending<'a, HistoryRecord> {
        Box::pin(async move {
            // The attach replay window (HISTORY_REPLAY_LIMIT) is not
            // the log: a message older than it is only reachable by
            // paging the session history, which `history` reads in full.
            let wanted = message.message().as_str();
            // A compact alias names no history entry: the
            // compaction entry carries its own seq-derived id.
            // Resolve the alias to the compaction event past
            // the request point and drop the tracking entry.
            let alias_after = self.compact_requests.lock().ok().and_then(|map| {
                map.get(wanted)
                    .filter(|request| request.sid == message.session().session().as_str())
                    .map(|request| request.after_seq)
            });
            if let Some(after_seq) = alias_after {
                let sid = message.session().session().as_str().to_owned();
                match self.compaction_event_after(&sid, after_seq).await? {
                    Some(event) => {
                        if let Ok(mut map) = self.compact_requests.lock() {
                            map.remove(wanted);
                        }
                        let mut records = conversation::decode_events(message.session(), &[event])
                            .into_iter()
                            .map(|record| record.record);
                        return records.next().ok_or_else(|| {
                            BackendError::decode("the compaction event did not decode")
                        });
                    }
                    None => {
                        return Err(BackendError::new(
                            ErrorKind::NotFound,
                            "the compaction has not completed yet",
                        ));
                    }
                }
            }
            Ok(self
                .find_message_record(message.session(), wanted)
                .await?
                .record)
        })
    }

    fn send_prompt<'a>(
        &'a self,
        target: &'a OperationTarget,
        draft: &'a harness_api::PromptDraft,
    ) -> Pending<'a, InboxUser> {
        Box::pin(async move {
            if !draft.agents.is_empty() {
                return Err(BackendError::unsupported("agent mentions"));
            }
            if draft.text.trim().is_empty() {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "prompt text is empty",
                ));
            }
            let sid = self.own_target(target)?;
            self.rejoin_released(&sid).await?;
            let session_id = target.session().session().clone();
            // A creation-time agent deferred to this first
            // message: applying it now boots the core ahead of
            // the input that follows, and a refusal fails this
            // message with the choice kept for a retry.
            self.apply_deferred_agent(&sid).await?;
            let transport = self.live_transport().await?;
            // Decode and validate every file before uploading any,
            // then upload each through the blob frames. The input
            // is only admitted once every attachment committed.
            let mut decoded_files: Vec<DecodedAttachment> = Vec::new();
            for file in &draft.files {
                decoded_files.push(decode_attachment(file)?);
            }
            let mut attachments: Vec<ProtoAttachment> = Vec::new();
            let mut inbox_files: Vec<InboxFile> = Vec::new();
            for decoded in &decoded_files {
                let uploaded = upload_attachment(&transport, decoded).await?;
                inbox_files.push(InboxFile {
                    name: Some(uploaded.wire.name.clone()),
                });
                attachments.push(uploaded.wire);
            }
            let steer = draft.delivery == Some(Delivery::Steer);
            let (request_id, delivered) = if steer {
                let body = serde_json::to_value(SessionSteerReq {
                    text: draft.text.clone(),
                    attachments,
                })
                .map_err(|error| BackendError::decode(error.to_string()))?;
                let (id, reply): (u64, SessionSteerRes) = {
                    let (id, value) = transport
                        .request_with_id(amaretto_proto::client::SESSION_STEER, Some(&sid), body)
                        .await?;
                    let reply: SessionSteerRes =
                        serde_json::from_value(value).map_err(|error| {
                            BackendError::decode(format!("invalid session.steer reply: {error}"))
                        })?;
                    (id, reply)
                };
                let delivery = if reply.delivered_as == SteerDeliveredAs::Steer {
                    Delivery::Steer
                } else {
                    Delivery::Queue
                };
                (id, delivery)
            } else {
                let body = serde_json::to_value(SessionInputReq {
                    text: draft.text.clone(),
                    attachments,
                })
                .map_err(|error| BackendError::decode(error.to_string()))?;
                let (id, _) = transport
                    .request_with_id(amaretto_proto::client::SESSION_INPUT, Some(&sid), body)
                    .await?;
                (id, Delivery::Queue)
            };
            let native = format!("amaretto-input-{request_id}");
            let id = identity::MessageId::try_new(native)
                .map_err(|_| BackendError::decode("could not name the admitted prompt"))?;
            Ok(InboxUser {
                id,
                session_id,
                time: InboxTime { created: now_ms() },
                payload: InboxUserPayload {
                    text: draft.text.clone(),
                    files: inbox_files,
                },
                delivery: delivered,
            })
        })
    }

    fn release_session<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            let is_attached = self.attached.lock().is_ok_and(|set| set.contains(&sid));
            if !is_attached {
                return Ok(());
            }
            // Only the daemon knows whether the session was ever used. One
            // too old for this request refuses it and stays attached.
            let reply: amaretto_proto::client::SessionReleaseRes = self
                .live_transport()
                .await?
                .request_typed(
                    amaretto_proto::client::SESSION_RELEASE,
                    Some(&sid),
                    json!({}),
                )
                .await?;
            if reply.released {
                if let Ok(mut set) = self.attached.lock() {
                    set.remove(&sid);
                }
                if let Ok(mut released) = self.released.lock() {
                    released.insert(sid);
                }
            }
            Ok(())
        })
    }

    fn interrupt<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, bool> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            let transport = self.live_transport().await?;
            let known = transport
                .session_cache(&sid)?
                .and_then(|cache| cache.state.map(|state| state.turn));
            let was_running = match known {
                Some(turn) => turn != TurnState::Idle,
                None => {
                    let attach = self.attach(&sid, 0).await?;
                    attach.state.turn != TurnState::Idle
                }
            };
            drop(
                transport
                    .request_typed::<Value>(
                        amaretto_proto::client::SESSION_INTERRUPT,
                        Some(&sid),
                        json!({}),
                    )
                    .await?,
            );
            Ok(was_running)
        })
    }
}

impl Connection for AmarettoConnection {
    fn supports(&self, feature: Feature) -> bool {
        // Every feature listed here has a tested frame mapping in
        // `operations` (or the modules above it); see
        // docs/backend-amaretto/04-adapter-operations.md. Anything
        // not listed stays unadvertised and reports unsupported.
        // UsageLimits stays unadvertised for a plainer reason:
        // amaretto tracks no provider rate-limit windows anywhere,
        // so `session.usage` carries token totals, never a limit
        // window to report. ModelSelection is advertised with the
        // same deferred semantics as agent switching: the daemon
        // records the selection and the core applies it with the
        // next user message.
        // MCP mutation, MCP connection and single-form reads are
        // OpenCode-only capabilities: amaretto exposes none of them,
        // so they stay unadvertised.
        if matches!(
            feature,
            Feature::McpMutation | Feature::McpConnection | Feature::FormGet
        ) {
            return false;
        }
        // Skill files and activation are OpenCode-only capabilities:
        // amaretto exposes a session skill tool, not a skill catalog or
        // lifecycle routes, so they stay unadvertised.
        if matches!(feature, Feature::SkillFiles | Feature::SkillActivation) {
            return false;
        }
        // Skill files, configuration writes and extra roots are Codex
        // surfaces amaretto does not expose, so they stay unadvertised.
        if matches!(
            feature,
            Feature::SkillFiles | Feature::SkillConfigWrite | Feature::SkillExtraRoots
        ) {
            return false;
        }
        // ServiceReload and ServiceRestart stay false: the daemon protocol
        // documents no configuration reload or restart route, and the
        // daemon is an external process this client does not own.
        matches!(
            feature,
            Feature::Models
                | Feature::Agents
                | Feature::AgentSelection
                | Feature::ModelSelection
                | Feature::Mcp
                | Feature::Commands
                | Feature::Interactions
                | Feature::Fork
                | Feature::Compaction
                | Feature::Inbox
                | Feature::Goals
                | Feature::FileSearch
                | Feature::SessionEditing
                | Feature::Diff
                | Feature::Rewind
                | Feature::Jobs
                | Feature::BackgroundTools
                | Feature::Shell
                | Feature::PermissionPolicy
                | Feature::FileUndo
                | Feature::PermissionMode
                | Feature::SessionExport
        )
    }

    fn prompt_policy(&self) -> PromptPolicy {
        // Amaretto goals count continuation rounds (unmet checks)
        // against a strike backstop, which is the Rounds model.
        // Amaretto rewinds by forking at a turn boundary and
        // restoring a checkpoint atomically; it never stages.
        PromptPolicy::new(
            MAX_ATTACHMENT_BYTES as usize,
            ADMITTED_KINDS,
            harness_api::MentionDialect::PlainText,
        )
        .with_goal_model(GoalModel::Rounds)
        .with_rewind_model(harness_api::RewindModel::ForkCheckpoint)
    }

    fn management(&self) -> &dyn ManagementBackend {
        self
    }

    fn catalogs(&self) -> &dyn CatalogBackend {
        self
    }

    fn interactions(&self) -> &dyn InteractionBackend {
        self
    }

    fn inbox(&self) -> &dyn InboxBackend {
        self
    }

    fn jobs(&self) -> &dyn harness_api::JobBackend {
        self
    }

    fn rewind(&self) -> &dyn harness_api::RewindBackend {
        self
    }

    fn inspection(&self) -> &dyn harness_api::InspectionBackend {
        self
    }
}

impl CatalogBackend for AmarettoConnection {
    fn models<'a>(&'a self, _directory: &'a str) -> Pending<'a, Vec<harness_api::ModelInfo>> {
        Box::pin(async move {
            let transport = self.live_transport().await?;
            let body = serde_json::to_value(EmptyBody {})
                .map_err(|error| BackendError::decode(error.to_string()))?;
            let status: DaemonStatusRes = transport
                .request_typed(amaretto_proto::client::DAEMON_STATUS, None, body)
                .await?;
            let auth: std::collections::HashMap<&str, bool> = status
                .providers
                .iter()
                .map(|provider| (provider.name.as_str(), provider.auth_configured))
                .collect();
            Ok(status
                .models
                .iter()
                .map(|model| {
                    let (provider, _) = catalog::split_model_ref(&model.model_ref);
                    // A provider the daemon never reported has no
                    // proven key, so its models stay disabled.
                    let enabled = auth.get(provider.as_str()).copied().unwrap_or(false);
                    catalog::model_info(
                        model,
                        if enabled {
                            catalog::Availability::Enabled
                        } else {
                            catalog::Availability::Disabled
                        },
                    )
                })
                .collect())
        })
    }

    fn commands<'a>(&'a self, directory: &'a str) -> Pending<'a, Vec<harness_api::CommandInfo>> {
        Box::pin(async move {
            // Commands are pushed per session core, so the read
            // bridges through a session in this directory and
            // answers from that session cache. The last-pushed
            // list would name whichever session spoke most
            // recently, whatever directory was asked about. With
            // no session there, the directory-keyed catalog frame
            // answers with the same reply shape from a session-less
            // catalog core instead of failing NotFound.
            let commands = match self.session_for_directory(directory).await {
                Ok(sid) => {
                    let transport = self.live_transport().await?;
                    match transport.commands_for_session(&sid)? {
                        Some(commands) => commands,
                        None => {
                            return Err(BackendError::unsupported(
                                "command catalogs until the daemon pushes commands",
                            ));
                        }
                    }
                }
                Err(error) if error.kind == ErrorKind::NotFound => {
                    let reply: amaretto_proto::client::CommandsNotif = self
                        .catalog_typed(amaretto_proto::client::CATALOG_COMMANDS_LIST, directory)
                        .await?;
                    reply.commands
                }
                Err(error) => return Err(error),
            };
            Ok(commands.iter().map(catalog::command_info).collect())
        })
    }

    fn agents<'a>(&'a self, directory: &'a str) -> Pending<'a, Vec<harness_api::AgentInfo>> {
        Box::pin(async move {
            // A session in the directory carries the live core's
            // definitions, so it is asked first. With no session
            // there, the directory-keyed catalog frame answers
            // with the same reply shape from a session-less
            // catalog core instead of failing NotFound.
            let reply: SessionAgentsListRes = match self.session_for_directory(directory).await {
                Ok(sid) => {
                    match self
                        .session_typed(
                            &sid,
                            amaretto_proto::client::SESSION_AGENTS_LIST,
                            json_body(&EmptyBody {})?,
                        )
                        .await
                    {
                        Ok(reply) => reply,
                        // The session exists but its core will not
                        // answer this frame; the directory catalog
                        // frame covers the same question.
                        Err(error) if error.kind == ErrorKind::NotFound => {
                            self.catalog_typed(
                                amaretto_proto::client::CATALOG_AGENTS_LIST,
                                directory,
                            )
                            .await?
                        }
                        Err(error) => return Err(error),
                    }
                }
                Err(error) if error.kind == ErrorKind::NotFound => {
                    self.catalog_typed(amaretto_proto::client::CATALOG_AGENTS_LIST, directory)
                        .await?
                }
                Err(error) => return Err(error),
            };
            Ok(reply.agents.iter().map(catalog::agent_info).collect())
        })
    }

    fn mcp_servers<'a>(
        &'a self,
        directory: &'a str,
    ) -> Pending<'a, Vec<harness_api::McpServerInfo>> {
        Box::pin(async move {
            // As with agents: the session-scoped frame carries
            // the live core's mounted state and is asked first
            // when a session exists; the directory-keyed catalog
            // frame (same reply shape) covers a directory with
            // no session yet.
            let reply: SessionMcpListRes = match self.session_for_directory(directory).await {
                Ok(sid) => {
                    match self
                        .session_typed(
                            &sid,
                            amaretto_proto::client::SESSION_MCP_LIST,
                            json_body(&EmptyBody {})?,
                        )
                        .await
                    {
                        Ok(reply) => reply,
                        Err(error) if error.kind == ErrorKind::NotFound => {
                            self.catalog_typed(amaretto_proto::client::CATALOG_MCP_LIST, directory)
                                .await?
                        }
                        Err(error) => return Err(error),
                    }
                }
                Err(error) if error.kind == ErrorKind::NotFound => {
                    self.catalog_typed(amaretto_proto::client::CATALOG_MCP_LIST, directory)
                        .await?
                }
                Err(error) => return Err(error),
            };
            Ok(reply.servers.iter().map(catalog::mcp_server_info).collect())
        })
    }
}

impl InteractionBackend for AmarettoConnection {
    fn permissions<'a>(
        &'a self,
        session: &'a SessionKey,
    ) -> Pending<'a, Vec<harness_api::PermissionRequest>> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            let mut requests = Vec::new();
            for prompt in self.pending_prompts(&sid).await? {
                if interactions::is_approval(&prompt) {
                    requests.push(interactions::permission_request(session, &prompt)?);
                }
            }
            Ok(requests)
        })
    }

    fn reply_permission<'a>(
        &'a self,
        target: &'a OperationTarget,
        request: &'a PermissionId,
        reply: PermissionReply,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            let Some(prompt) = self.pending_prompt_for(&sid, request.as_str()).await? else {
                return Err(BackendError::new(
                    ErrorKind::Conflict,
                    "the prompt is no longer pending",
                ));
            };
            if prompt.prompt_id != request.as_str() {
                return Err(BackendError::new(
                    ErrorKind::Conflict,
                    "the prompt is no longer pending",
                ));
            }
            if !interactions::is_approval(&prompt) {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "this prompt is a question, not a permission",
                ));
            }
            let Some(choice) = interactions::choice_for_reply(&prompt, reply) else {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "the prompt does not offer that reply",
                ));
            };
            self.respond(&sid, &prompt.prompt_id, PromptAnswer::choice(choice))
                .await
        })
    }

    fn forms<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, Vec<harness_api::FormInfo>> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            let mut forms = Vec::new();
            for prompt in self.pending_prompts(&sid).await? {
                if !interactions::is_approval(&prompt) {
                    forms.push(interactions::form_info(session, &prompt)?);
                }
            }
            Ok(forms)
        })
    }

    fn reply_form<'a>(
        &'a self,
        target: &'a OperationTarget,
        form: &'a FormId,
        answer: &'a harness_api::FormAnswer,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            let Some(prompt) = self.pending_prompt_for(&sid, form.as_str()).await? else {
                return Err(BackendError::new(
                    ErrorKind::Conflict,
                    "the form is no longer pending",
                ));
            };
            if prompt.prompt_id != form.as_str() {
                return Err(BackendError::new(
                    ErrorKind::Conflict,
                    "the form is no longer pending",
                ));
            }
            if interactions::is_approval(&prompt) {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "this prompt is a permission, not a form",
                ));
            }
            let answer = interactions::resolve_form(&prompt, answer)?;
            self.respond(&sid, &prompt.prompt_id, answer).await
        })
    }

    fn cancel_form<'a>(
        &'a self,
        target: &'a OperationTarget,
        form: &'a FormId,
        _message: Option<&'a str>,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            let Some(prompt) = self.pending_prompt_for(&sid, form.as_str()).await? else {
                return Err(BackendError::new(
                    ErrorKind::Conflict,
                    "the form is no longer pending",
                ));
            };
            if prompt.prompt_id != form.as_str() {
                return Err(BackendError::new(
                    ErrorKind::Conflict,
                    "the form is no longer pending",
                ));
            }
            if interactions::is_approval(&prompt) {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "this prompt is a permission, not a form",
                ));
            }
            // The daemon refuses reserved choice ids from clients
            // outright, so there is no cancel response to send.
            // Mirror the real client instead: answer with the
            // cancel choice the prompt itself offers when it
            // offers one, and otherwise interrupt the session,
            // which unwinds the turn the question blocks.
            match interactions::cancel_choice(&prompt) {
                Some(choice) => {
                    self.respond(&sid, &prompt.prompt_id, PromptAnswer::choice(choice))
                        .await
                }
                None => {
                    let transport = self.live_transport().await?;
                    drop(
                        transport
                            .request_typed::<Value>(
                                amaretto_proto::client::SESSION_INTERRUPT,
                                Some(&sid),
                                json!({}),
                            )
                            .await?,
                    );
                    Ok(())
                }
            }
        })
    }
}

/// How often, and how far apart, the queue is asked for while its core
/// starts. Together about 3 seconds, several times a normal start.
const QUEUE_LIST_ATTEMPTS: u32 = 20;
const QUEUE_LIST_RETRY: std::time::Duration = std::time::Duration::from_millis(150);

impl InboxBackend for AmarettoConnection {
    fn list<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, Vec<harness_api::InboxUser>> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            // A core that is starting owns the queue and refuses to guess at
            // it. That lasts a moment, so ask again before reporting it.
            let mut attempts = QUEUE_LIST_ATTEMPTS;
            let reply: SessionQueueListRes = loop {
                attempts -= 1;
                let reply = self
                    .session_typed(
                        &sid,
                        amaretto_proto::client::SESSION_QUEUE_LIST,
                        json_body(&EmptyBody {})?,
                    )
                    .await;
                match reply {
                    Err(error) if error.kind == ErrorKind::ServerFailure && attempts > 0 => {
                        tokio::time::sleep(QUEUE_LIST_RETRY).await;
                    }
                    reply => break reply?,
                }
            };
            let listed_ms = now_ms();
            reply
                .entries
                .iter()
                .map(|entry| catalog::inbox_user(session.session(), entry, listed_ms))
                .collect()
        })
    }

    fn cancel<'a>(
        &'a self,
        target: &'a OperationTarget,
        input: &'a identity::MessageId,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            let _: SessionQueueCancelRes = self
                .session_typed(
                    &sid,
                    amaretto_proto::client::SESSION_QUEUE_CANCEL,
                    json_body(&SessionQueueCancelReq {
                        id: input.as_str().to_owned(),
                    })?,
                )
                .await?;
            // A false `cancelled` means the id was unknown or
            // the entry was already delivered. The daemon's
            // contract makes that a no-op rather than an error,
            // so the reply changes nothing here; callers
            // reconcile by listing again.
            Ok(())
        })
    }

    fn update_delivery<'a>(
        &'a self,
        target: &'a OperationTarget,
        input: &'a identity::MessageId,
        delivery: Delivery,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            let delivery = match delivery {
                Delivery::Steer => QueueDelivery::Steer,
                Delivery::Queue => QueueDelivery::Queue,
            };
            // A false `updated` means the entry was unknown, delivered,
            // or already in that queue. Like cancel, that is a no-op;
            // the caller re-reads the inbox for the outcome.
            let _: SessionQueueUpdateRes = self
                .session_typed(
                    &sid,
                    amaretto_proto::client::SESSION_QUEUE_UPDATE,
                    json_body(&SessionQueueUpdateReq {
                        id: input.as_str().to_owned(),
                        delivery,
                    })?,
                )
                .await?;
            Ok(())
        })
    }

    fn pending_compactions<'a>(
        &'a self,
        session: &'a SessionKey,
    ) -> Pending<'a, Vec<InboxCompaction>> {
        Box::pin(async move {
            // Compaction here is a command the core runs, not a
            // queued inbox item the daemon can list: there is no
            // client frame that reads a compaction queue. What
            // this connection sent and has not yet seen land is
            // reported synthetically, under the alias compact
            // returned, until the compaction event past the
            // request point appears in history.
            let sid = self.own_session(session)?;
            let tracked: Vec<(String, CompactRequest)> = self
                .compact_requests
                .lock()
                .map(|map| {
                    map.iter()
                        .filter(|(_, request)| request.sid == sid)
                        .map(|(alias, request)| (alias.clone(), request.clone()))
                        .collect()
                })
                .unwrap_or_default();
            let mut pending = Vec::new();
            for (alias, request) in tracked {
                if self
                    .compaction_event_after(&sid, request.after_seq)
                    .await?
                    .is_none()
                {
                    let id = identity::MessageId::try_new(alias)
                        .map_err(|_| BackendError::decode("could not name the compaction"))?;
                    pending.push(InboxCompaction {
                        id,
                        session_id: session.session().clone(),
                        time: InboxTime {
                            created: request.created_ms,
                        },
                        delivery: Delivery::Queue,
                    });
                }
                // Completed entries stay tracked: message
                // resolves the alias to that event and drops
                // the entry, and the next compact prunes any
                // the live event settled without a read.
            }
            Ok(pending)
        })
    }

    fn compact<'a>(&'a self, target: &'a OperationTarget) -> Pending<'a, InboxCompaction> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            self.prune_completed_compactions(&sid).await?;
            let transport = self.live_transport().await?;
            // The request point: the first compaction event
            // past the last seq seen now settles this request.
            // Always attach (replay zero) first: a cached seq
            // can be stale (a compaction that landed after it
            // but before /compact must not settle this request),
            // while attach seeds the point from the daemon's
            // current last seq.
            self.attach(&sid, 0).await?;
            let after_seq = self
                .live_transport()
                .await?
                .last_seen_seq(&sid)?
                .unwrap_or(0);
            let body = serde_json::to_value(SessionCommandReq {
                text: "/compact".to_owned(),
                delivery: None,
            })
            .map_err(|error| BackendError::decode(error.to_string()))?;
            let (request_id, _) = transport
                .request_with_id(amaretto_proto::client::SESSION_COMMAND, Some(&sid), body)
                .await?;
            let native = format!("amaretto-compact-{request_id}");
            let created_ms = now_ms();
            if let Ok(mut map) = self.compact_requests.lock() {
                map.insert(
                    native.clone(),
                    CompactRequest {
                        sid: sid.clone(),
                        after_seq,
                        created_ms,
                    },
                );
            }
            let id = identity::MessageId::try_new(native)
                .map_err(|_| BackendError::decode("could not name the compaction"))?;
            Ok(InboxCompaction {
                id,
                session_id: target.session().session().clone(),
                time: InboxTime {
                    created: created_ms,
                },
                // The command is admitted to the session in order,
                // not steered into a running turn.
                delivery: Delivery::Queue,
            })
        })
    }
}

impl InspectionBackend for AmarettoConnection {
    fn goal_model(&self) -> GoalModel {
        GoalModel::Rounds
    }
    fn permission_policy<'a>(
        &'a self,
        directory: &'a str,
    ) -> Pending<'a, harness_api::PermissionPolicy> {
        Box::pin(async move {
            let sid = self.session_for_directory(directory).await?;
            // The mode rides the session's status. A status already
            // cached from a status notification is used as is; otherwise
            // one attach returns the last reported status, the same
            // snapshot `pending_prompt` reads.
            let transport = self.live_transport().await?;
            let cached = transport
                .session_cache(&sid)?
                .and_then(|cache| cache.status);
            let status = match cached {
                Some(status) => Some(status),
                None => self.attach(&sid, 0).await?.status,
            };
            let status = status.ok_or_else(|| {
                BackendError::new(
                    ErrorKind::NotFound,
                    "amaretto has not reported this session's permission mode yet",
                )
            })?;
            Ok(catalog::permission_policy(&status.permission_mode))
        })
    }

    fn find_files<'a>(
        &'a self,
        directory: &'a str,
        query: &'a str,
        limit: u32,
    ) -> Pending<'a, Vec<harness_api::FsEntry>> {
        Box::pin(async move {
            // A zero limit asks for nothing. The daemon would
            // read it as its default page instead, so it never
            // reaches the wire.
            if limit == 0 {
                return Ok(Vec::new());
            }
            let sid = self.session_for_directory(directory).await?;
            let reply: SessionFilesSearchRes = self
                .session_typed(
                    &sid,
                    amaretto_proto::client::SESSION_FILES_SEARCH,
                    json_body(&SessionFilesSearchReq {
                        query: query.to_owned(),
                        limit: Some(u64::from(limit)),
                    })?,
                )
                .await?;
            // The reply's truncated flag has no neutral slot;
            // the paths are reported as returned.
            Ok(reply.paths.into_iter().map(catalog::fs_entry).collect())
        })
    }

    fn goal<'a>(
        &'a self,
        session: &'a SessionKey,
        _directory: &'a str,
    ) -> Pending<'a, Option<harness_api::GoalState>> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            let reply: SessionGoalRes = self
                .session_typed(
                    &sid,
                    amaretto_proto::client::SESSION_GOAL_GET,
                    json_body(&EmptyBody {})?,
                )
                .await?;
            Ok(catalog::goal_state(session.session(), &reply))
        })
    }

    fn change_native_goal<'a>(
        &'a self,
        target: &'a OperationTarget,
        action: &'a NativeGoalAction,
    ) -> Pending<'a, Option<NativeGoal>> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            // Each frame replies with the snapshot after the
            // operation, so the reply itself is the readback:
            // there is no second read to confirm against, and
            // none is invented.
            let reply: SessionGoalRes = match action {
                NativeGoalAction::Set {
                    objective,
                    token_budget,
                } => {
                    // Amaretto goals have no token budget. One
                    // requested here is refused outright rather
                    // than silently dropped from the objective.
                    if token_budget.is_some() {
                        return Err(BackendError::unsupported("goal token budgets"));
                    }
                    // The daemon trims only for its own emptiness
                    // check and forwards the original text, so
                    // the objective goes out verbatim: this
                    // adapter is a pass-through, not an editor.
                    if objective.trim().is_empty() {
                        return Err(BackendError::new(
                            ErrorKind::InvalidRequest,
                            "the goal objective must not be empty",
                        ));
                    }
                    self.session_typed(
                        &sid,
                        amaretto_proto::client::SESSION_GOAL_SET,
                        json_body(&SessionGoalSetReq {
                            text: objective.clone(),
                        })?,
                    )
                    .await?
                }
                NativeGoalAction::Pause => {
                    self.session_typed(
                        &sid,
                        amaretto_proto::client::SESSION_GOAL_PAUSE,
                        json_body(&EmptyBody {})?,
                    )
                    .await?
                }
                NativeGoalAction::Resume => {
                    self.session_typed(
                        &sid,
                        amaretto_proto::client::SESSION_GOAL_RESUME,
                        json_body(&EmptyBody {})?,
                    )
                    .await?
                }
                NativeGoalAction::Clear => {
                    self.session_typed(
                        &sid,
                        amaretto_proto::client::SESSION_GOAL_CLEAR,
                        json_body(&EmptyBody {})?,
                    )
                    .await?
                }
                _ => return Err(BackendError::unsupported("the requested goal action")),
            };
            Ok(catalog::goal_state(target.session().session(), &reply).map(NativeGoal::Rounds))
        })
    }

    fn diff<'a>(
        &'a self,
        session: &'a SessionKey,
        from: Option<&'a identity::MessageId>,
        to: Option<&'a identity::MessageId>,
        context: Option<u32>,
    ) -> Pending<'a, Vec<harness_api::FileDiff>> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            let from_seq = match from {
                None => None,
                Some(message) => Some(self.message_seq(session, message).await?),
            };
            let to_seq = match to {
                None => None,
                Some(message) => Some(self.message_seq(session, message).await?),
            };
            let transport = self.live_transport().await?;
            let body = serde_json::to_value(SessionDiffReq {
                from_seq,
                to_seq,
                turn_id: None,
                from_checkpoint: None,
                to_checkpoint: None,
                paths: None,
                context_lines: context.map(u64::from),
            })
            .map_err(|error| BackendError::decode(error.to_string()))?;
            let reply: SessionDiffRes = transport
                .request_typed(amaretto_proto::client::SESSION_DIFF, Some(&sid), body)
                .await?;
            Ok(reply
                .files
                .iter()
                .map(|file| {
                    crate::operations::file_diff(
                        file,
                        if reply.truncated {
                            crate::operations::DiffCompleteness::Truncated
                        } else {
                            crate::operations::DiffCompleteness::Complete
                        },
                    )
                })
                .collect())
        })
    }
}

#[cfg(all(test, unix))]
mod tests {
    #[test]
    fn queue_count_moves_are_reported_once_per_change() {
        let mut seen = std::collections::HashMap::new();
        assert!(!queue_counts_moved(&mut seen, "s1", (0, 0)), "empty start");
        assert!(queue_counts_moved(&mut seen, "s1", (1, 0)), "steer queued");
        assert!(!queue_counts_moved(&mut seen, "s1", (1, 0)), "same counts");
        assert!(queue_counts_moved(&mut seen, "s1", (0, 1)), "steer moved");
        assert!(queue_counts_moved(&mut seen, "s1", (0, 0)), "cancelled");
        assert!(queue_counts_moved(&mut seen, "s2", (0, 2)), "new session");
        assert!(!queue_counts_moved(&mut seen, "s1", (0, 0)), "still empty");
    }

    use super::*;
    use amaretto_proto::client::SessionState;
    use fake_amaretto::session_meta;
    use fake_amaretto::user_message_event;
    use fake_amaretto::FakeDaemon;
    use fake_amaretto::Scenario;
    use fake_amaretto::SessionScenario;
    use std::time::Duration as StdDuration;

    const SID: &str = "ses_test";

    fn live_events() -> LiveEvents {
        let (_sender, receiver) = tokio::sync::broadcast::channel::<RawNotif>(1);
        LiveEvents {
            server: identity::ServerId::new(),
            attached: Arc::new(Mutex::new(BTreeSet::new())),
            receiver,
            translator: LiveTranslator::default(),
            pending: std::collections::VecDeque::new(),
            queue_counts: HashMap::new(),
            modes_seen: HashMap::new(),
            commands_seen: HashMap::new(),
            compact_requests: Arc::new(Mutex::new(HashMap::new())),
            compaction_watch: Arc::new(Mutex::new(CompactionWatch::default())),
            compaction_notify: Arc::new(tokio::sync::Notify::new()),
        }
    }

    /// A status frame reports a mode change once, and a queue change in the
    /// same frame is not lost to it.
    #[test]
    fn a_status_frame_reports_a_changed_permission_mode() {
        let mut events = live_events();
        let mut changes = |mode: &str, queued: u64| {
            let event = events.translate(RawNotif {
                t: amaretto_proto::client::STATUS.to_owned(),
                sid: Some(SID.to_owned()),
                body: serde_json::json!({ "status": {
                    "provider": "p", "model": "m", "permission_mode": mode,
                    "context_tokens": 0, "context_limit": 0,
                    "input_tokens_total": 0, "output_tokens_total": 0,
                    "deferred_queued": queued,
                }}),
            });
            let mut all: Vec<ServerChange> =
                events.pending.drain(..).map(|event| event.change).collect();
            all.push(event.change);
            all.retain(|change| !matches!(change, ServerChange::Other));
            all
        };
        let mode = |mode| ServerChange::PermissionModeChanged {
            session: SessionId::try_new(SID).expect("session id"),
            mode,
        };
        assert_eq!(changes("ask", 0), [mode(harness_api::PermissionMode::Ask)]);
        assert_eq!(changes("ask", 0), []);
        assert_eq!(
            changes("auto", 1),
            [
                mode(harness_api::PermissionMode::Auto),
                ServerChange::InboxChanged {
                    session: SessionId::try_new(SID).expect("session id"),
                },
            ]
        );
        assert_eq!(changes("some-future-mode", 1), []);
    }

    /// An attach reply counts exactly the live frames sent before it, however
    /// late the event source gets to read them.
    #[tokio::test]
    async fn an_attach_reply_keeps_its_place_among_live_frames() {
        use amaretto_proto::codec::read_frame;
        use amaretto_proto::codec::write_frame;
        use amaretto_proto::codec::Envelope;
        use amaretto_proto::live::LiveFrame;
        use harness_api::ConversationChange;

        let (client_stream, mut daemon) = tokio::net::UnixStream::pair().expect("pair");
        let transport = Transport::spawn(client_stream);
        let mut events = live_events();
        let (receiver, _) = transport.subscribe();
        events.receiver = receiver;
        let attach = || {
            transport.request_typed::<serde_json::Value>(
                amaretto_proto::client::SESSION_ATTACH,
                Some(SID),
                serde_json::json!({}),
            )
        };
        let live = |text: &str| {
            serde_json::json!({"live": {
                "message_id": "m-1",
                "blocks": [{"block_index": 0, "block_type": "text", "text": text}],
            }})
        };
        let delta = |text: &str| {
            let frame = LiveFrame::StreamDelta {
                block_index: 0,
                block_type: "text".to_owned(),
                text: text.to_owned(),
                tool_name: None,
                tool_call_id: None,
            };
            Envelope::notify(
                amaretto_proto::client::LIVE,
                Some(SID.to_owned()),
                serde_json::json!({ "live": frame }),
            )
        };
        let daemon = async {
            for (state, next) in [("he", "ll"), ("hell", "o")] {
                let request = read_frame(&mut daemon).await.expect("read").expect("frame");
                let reply = Envelope::reply_ok(request.id.expect("id"), live(state));
                write_frame(&mut daemon, &reply).await.expect("reply");
                write_frame(&mut daemon, &delta(next)).await.expect("delta");
            }
            let end = Envelope::notify(
                amaretto_proto::client::COMMANDS,
                Some(SID.to_owned()),
                serde_json::json!({}),
            );
            write_frame(&mut daemon, &end).await.expect("end");
        };
        let client = async {
            attach().await.expect("first attach");
            attach().await.expect("second attach");
        };
        tokio::join!(daemon, client);

        let mut text = String::new();
        loop {
            let event = tokio::time::timeout(Duration::from_secs(5), events.next())
                .await
                .expect("an event arrives")
                .expect("the stream is open")
                .expect("a readable event");
            let Some(update) = event.content else {
                break;
            };
            match update.event.expect("no error").expect("a change").change() {
                ConversationChange::TextDelta { delta, .. } => text.push_str(delta),
                ConversationChange::TextFinalized { text: whole, .. } => text = whole.clone(),
                ConversationChange::EntryRemoved(_) => text.clear(),
                _ => {}
            }
        }
        assert_eq!(text, "hello");
    }

    #[test]
    fn a_daemon_notice_keeps_its_severity_and_text() {
        let mut events = live_events();
        let cases = [
            ("error", NoticeSeverity::Error),
            ("warn", NoticeSeverity::Warning),
            ("info", NoticeSeverity::Info),
        ];
        for (level, severity) in cases {
            let raw = RawNotif {
                t: amaretto_proto::client::NOTICE.to_owned(),
                sid: None,
                body: serde_json::json!({"level": level, "text": "core exited"}),
            };
            let event = events.translate(raw);
            assert_eq!(
                event.change,
                ServerChange::Notice {
                    severity,
                    text: "core exited".to_owned(),
                },
                "a {level} notice must keep its severity and its text"
            );
        }
    }

    #[test]
    fn a_daemon_notice_without_a_level_is_undecodable_not_dropped() {
        let mut events = live_events();
        let raw = RawNotif {
            t: amaretto_proto::client::NOTICE.to_owned(),
            sid: None,
            body: serde_json::json!({"text": "no severity"}),
        };
        assert_eq!(
            events.translate(raw).change,
            ServerChange::Undecodable(amaretto_proto::client::NOTICE.to_owned()),
            "a notice the adapter cannot read must surface as a decode failure"
        );
    }

    #[test]
    fn command_pushes_report_only_a_changed_list_as_catalog_changed() {
        let command = |name: &str| serde_json::json!({ "name": name, "description": "desc" });
        let push = |commands: Vec<serde_json::Value>| RawNotif {
            t: amaretto_proto::client::COMMANDS.to_owned(),
            sid: Some(SID.to_owned()),
            body: serde_json::json!({ "commands": commands }),
        };
        let changed = ServerChange::CatalogChanged {
            kind: harness_api::CatalogChangeKind::Commands,
            server: None,
        };

        // The attach snapshot seeds the cached list: a push identical to it
        // reports nothing, and a differing push reports CatalogChanged.
        let mut events = live_events();
        let live = serde_json::to_value(amaretto_proto::live::LiveState::default())
            .expect("live state serialises");
        events.seed_from_attach(&RawNotif {
            t: ATTACH_LIVE.to_owned(),
            sid: Some(SID.to_owned()),
            body: serde_json::json!({
                "live": live,
                "commands": [command("a")],
            }),
        });
        assert_eq!(
            events.translate(push(vec![command("a")])).change,
            ServerChange::Other
        );
        assert_eq!(events.translate(push(vec![command("b")])).change, changed);
        assert_eq!(
            events.translate(push(vec![command("b")])).change,
            ServerChange::Other
        );

        // With no attach baseline the first list differs from an unknown
        // cache, and the same list repeated stays silent.
        let mut fresh = live_events();
        assert_eq!(fresh.translate(push(vec![command("a")])).change, changed);
        assert_eq!(
            fresh.translate(push(vec![command("a")])).change,
            ServerChange::Other
        );
    }

    #[test]
    fn compaction_live_frames_become_compaction_changes() {
        let mut events = live_events();
        let live = |body: serde_json::Value| RawNotif {
            t: amaretto_proto::client::LIVE.to_owned(),
            sid: Some(SID.to_owned()),
            body,
        };
        let session = SessionId::try_new(SID).expect("valid sid");
        assert_eq!(
            events
                .translate(live(
                    serde_json::json!({"live": {"kind": "compaction.started"}})
                ))
                .change,
            ServerChange::CompactionStarted {
                session: session.clone(),
                input: None,
            },
            "a started compaction frame must start the compaction"
        );
        assert_eq!(
            events
                .translate(live(serde_json::json!({
                    "live": {"kind": "compaction.failed", "reason": "boom"}
                })))
                .change,
            ServerChange::CompactionFailed {
                session,
                reason: "boom".to_owned(),
                input: None,
            },
            "a failed compaction frame must keep its bare reason"
        );
        assert_eq!(
            events
                .translate(live(serde_json::json!({"live": {"kind": "stream.start"}})))
                .change,
            ServerChange::LiveStreamStarted {
                session: SessionId::try_new(SID).expect("valid sid"),
                turn: None,
            },
            "stream.start is a live change, not compaction state"
        );
        assert_eq!(
            events
                .translate(live(
                    serde_json::json!({"live": {"kind": "compaction.failed"}})
                ))
                .change,
            ServerChange::Undecodable(amaretto_proto::client::LIVE.to_owned()),
            "a failed compaction frame without a reason must not be read as success"
        );
    }

    #[test]
    fn a_live_compaction_failure_settles_the_tracked_request() {
        let mut events = live_events();
        events.compact_requests.lock().expect("lock").insert(
            "amaretto-compact-7".to_owned(),
            CompactRequest {
                sid: SID.to_owned(),
                after_seq: 3,
                created_ms: 1.0,
            },
        );
        events.compact_requests.lock().expect("lock").insert(
            "amaretto-compact-9".to_owned(),
            CompactRequest {
                sid: SID.to_owned(),
                after_seq: 9,
                created_ms: 2.0,
            },
        );
        let event = events.translate(RawNotif {
            t: amaretto_proto::client::LIVE.to_owned(),
            sid: Some(SID.to_owned()),
            body: serde_json::json!({"live": {"kind": "compaction.failed", "reason": "boom"}}),
        });
        assert!(
            matches!(event.change, ServerChange::CompactionFailed { .. }),
            "the failure still surfaces as finished-failed: {:?}",
            event.change
        );
        let tracked = events.compact_requests.lock().expect("lock");
        assert!(
            !tracked.contains_key("amaretto-compact-7"),
            "the oldest tracked request for the session settles on its failure"
        );
        assert!(
            tracked.contains_key("amaretto-compact-9"),
            "a newer request the failure did not finish stays tracked"
        );
    }

    #[test]
    fn a_durable_compaction_failed_event_settles_the_tracked_request() {
        let mut events = live_events();
        events.compact_requests.lock().expect("lock").insert(
            "amaretto-compact-7".to_owned(),
            CompactRequest {
                sid: SID.to_owned(),
                after_seq: 3,
                created_ms: 1.0,
            },
        );
        let event = events.translate(RawNotif {
            t: amaretto_proto::client::EVENT.to_owned(),
            sid: Some(SID.to_owned()),
            body: serde_json::json!({
                "event": {
                    "seq": 4,
                    "ts": "2026-01-01T00:00:01.000Z",
                    "kind": "compaction-failed",
                    "payload": {
                        "v": 1,
                        "reason": "manual",
                        "outcome": "failed",
                        "detail": "boom"
                    }
                }
            }),
        });
        assert_eq!(
            event.change,
            ServerChange::CompactionFailed {
                session: SessionId::try_new(SID).expect("valid sid"),
                reason: "boom".to_owned(),
                input: None,
            }
        );
        assert!(
            !events
                .compact_requests
                .lock()
                .expect("lock")
                .contains_key("amaretto-compact-7"),
            "a durable failure settles the request even when the live frame was missed"
        );
    }

    #[test]
    fn compacting_state_frames_start_and_settle_without_an_outcome_event() {
        let mut events = live_events();
        let session = SessionId::try_new(SID).expect("valid sid");
        let state = |compacting: bool| RawNotif {
            t: amaretto_proto::client::STATE.to_owned(),
            sid: Some(SID.to_owned()),
            body: serde_json::json!({
                "state": {
                    "core": "ready",
                    "turn": "running",
                    "compacting": compacting
                }
            }),
        };
        let started = events.translate(state(true));
        assert_eq!(
            started.change,
            ServerChange::CompactionStarted {
                session: session.clone(),
                input: None,
            }
        );
        let mut changes: Vec<ServerChange> = std::mem::take(&mut events.pending)
            .into_iter()
            .map(|event| event.change)
            .collect();
        let stopped = events.translate(state(false));
        changes.push(stopped.change);
        changes.extend(
            std::mem::take(&mut events.pending)
                .into_iter()
                .map(|event| event.change),
        );
        assert!(
            changes.contains(&ServerChange::Reload),
            "a compacting state that ends without an outcome event asks the runtime to re-read evidence: {changes:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn attach_with_compacting_true_reports_a_running_compaction() {
        let session = SessionScenario::new(session_meta(SID)).state(SessionState {
            core: amaretto_proto::client::CorePresence::Ready,
            turn: TurnState::Idle,
            compacting: true,
        });
        let daemon = FakeDaemon::start(Scenario::default().with_session(session))
            .await
            .expect("bind fake");
        let connection = connection_to(&daemon).await;
        let key = SessionKey::new(
            connection.server,
            SessionId::try_new(SID).expect("valid sid"),
        );
        let mut source = connection.events().await.expect("events");
        drop(
            connection
                .history(&key, &HistoryQuery::default())
                .await
                .expect("attach"),
        );
        let event = tokio::time::timeout(StdDuration::from_secs(5), source.next())
            .await
            .expect("event timeout")
            .expect("stream open")
            .expect("event ok");
        assert_eq!(
            event.change,
            ServerChange::CompactionStarted {
                session: SessionId::try_new(SID).expect("valid sid"),
                input: None,
            },
            "attaching mid-compaction must tell the runtime a compaction is running"
        );
        daemon.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_missed_live_failure_is_settled_by_the_durable_event() {
        let session = SessionScenario::new(session_meta(SID)).event(fake_amaretto::event(
            5,
            amaretto_proto::events::COMPACTION_FAILED,
            serde_json::json!({
                "v": 1,
                "reason": "manual",
                "outcome": "failed",
                "detail": "boom"
            }),
        ));
        let daemon = FakeDaemon::start(Scenario::default().with_session(session))
            .await
            .expect("bind fake");
        let connection = connection_to(&daemon).await;
        let key = SessionKey::new(
            connection.server,
            SessionId::try_new(SID).expect("valid sid"),
        );
        connection.compact_requests.lock().expect("lock").insert(
            "amaretto-compact-7".to_owned(),
            CompactRequest {
                sid: SID.to_owned(),
                after_seq: 3,
                created_ms: 1.0,
            },
        );
        let pending = connection
            .inbox()
            .pending_compactions(&key)
            .await
            .expect("pending");
        assert!(
            pending.is_empty(),
            "a durable compaction-failed past the request point settles it"
        );
        let record = connection
            .message(&MessageKey::new(
                key,
                identity::MessageId::try_new("amaretto-compact-7").expect("message id"),
            ))
            .await
            .expect("alias resolves to the durable failure");
        let HistoryRecord::Entry(entry) = record else {
            panic!("expected an entry");
        };
        match entry.content {
            harness_api::EntryContent::Compaction(content) => {
                assert_eq!(content.status, harness_api::CompactionStatus::Failed);
                assert_eq!(
                    content.error.as_ref().map(|error| error.message.as_str()),
                    Some("boom")
                );
            }
            other => panic!("expected a compaction entry, got {other:?}"),
        }
        daemon.shutdown().await;
    }

    fn raw(t: &str, body: serde_json::Value) -> RawNotif {
        RawNotif {
            t: t.to_owned(),
            sid: Some(SID.to_owned()),
            body,
        }
    }

    fn turn_started_event(seq: i64) -> RawNotif {
        raw(
            amaretto_proto::client::EVENT,
            serde_json::json!({"event": {"seq": seq, "ts": "2026-01-01T00:00:00.000Z", "kind": "turn-started", "payload": {"turn_id": "t-1", "trigger": "input"}}}),
        )
    }

    #[test]
    fn live_frames_become_live_changes_in_order_between_committed_events() {
        let mut events = live_events();
        let session = SessionId::try_new(SID).expect("valid sid");
        let live = |kind: serde_json::Value| {
            raw(
                amaretto_proto::client::LIVE,
                serde_json::json!({"live": kind}),
            )
        };
        // The committed turn-started names the turn every following live
        // frame carries; the committed turn-ended clears it again.
        let mut changes = vec![events.translate(turn_started_event(1)).change];
        changes.push(
            events
                .translate(live(
                    serde_json::json!({"kind": "activity", "text": "thinking"}),
                ))
                .change,
        );
        changes.push(
            events
                .translate(live(serde_json::json!({"kind": "stream.start"})))
                .change,
        );
        changes.push(
            events
                .translate(live(serde_json::json!({"kind": "stream.delta", "block_index": 0, "block_type": "thinking", "text": "why"})))
                .change,
        );
        changes.push(
            events
                .translate(live(serde_json::json!({"kind": "stream.delta", "block_index": 1, "block_type": "text", "text": "Hel"})))
                .change,
        );
        changes.push(
            events
                .translate(live(serde_json::json!({"kind": "stream.delta", "block_index": 2, "block_type": "tool_use", "tool_name": "read_file", "text": "{\"pa"})))
                .change,
        );
        changes.push(
            events
                .translate(live(serde_json::json!({"kind": "tool.output", "tool_call_id": "call_1", "data": "line\n"})))
                .change,
        );
        changes.push(
            events
                .translate(live(serde_json::json!({"kind": "task.activity", "task": "p1", "text": "running tests"})))
                .change,
        );
        changes.push(
            events
                .translate(live(serde_json::json!({"kind": "stream.reset"})))
                .change,
        );
        changes.push(
            events
                .translate(live(serde_json::json!({"kind": "stream.delta", "block_index": 1, "block_type": "text", "text": "Hello"})))
                .change,
        );
        let ended = events.translate(raw(
            amaretto_proto::client::EVENT,
            serde_json::json!({"event": {"seq": 9, "ts": "2026-01-01T00:00:01.000Z", "kind": "turn-ended", "payload": {"turn_id": "t-1", "reason": "end_turn"}}}),
        ));
        // After the committed turn-ended, a stray delta carries no turn.
        changes.push(ended.change);
        changes.push(
            events
                .translate(live(serde_json::json!({"kind": "stream.delta", "block_index": 1, "block_type": "text", "text": "late"})))
                .change,
        );
        let turn = Some("t-1".to_owned());
        let expected = vec![
            ServerChange::SessionStatus {
                session: session.clone(),
                status: SessionStatus::Busy,
            },
            ServerChange::LiveActivity {
                session: session.clone(),
                turn: turn.clone(),
                text: Some("thinking".to_owned()),
            },
            ServerChange::LiveStreamStarted {
                session: session.clone(),
                turn: turn.clone(),
            },
            // Streamed content rides in the content update of an Other
            // change; the test reads only the primary change.
            ServerChange::Other,
            ServerChange::Other,
            ServerChange::Other,
            // No committed entry has named call_1, so its output waits.
            ServerChange::Other,
            ServerChange::LiveTaskActivity {
                session: session.clone(),
                turn: turn.clone(),
                task: "p1".to_owned(),
                text: Some("running tests".to_owned()),
            },
            ServerChange::LiveStreamReset {
                session: session.clone(),
                turn: turn.clone(),
            },
            ServerChange::Other,
            ServerChange::SessionIdle {
                session: session.clone(),
            },
            ServerChange::Other,
        ];
        assert_eq!(changes, expected);
        assert!(
            ended.content.is_some(),
            "turn-ended still commits its entry"
        );
    }

    #[test]
    fn live_frames_without_a_turn_and_unknown_block_types_are_explicit() {
        let mut events = live_events();
        let session = SessionId::try_new(SID).expect("valid sid");
        let live = |kind: serde_json::Value| {
            raw(
                amaretto_proto::client::LIVE,
                serde_json::json!({"live": kind}),
            )
        };
        assert_eq!(
            events
                .translate(live(serde_json::json!({"kind": "stream.delta", "block_index": 0, "block_type": "text", "text": "hi"})))
                .change,
            ServerChange::Other,
            "a delta before any turn-started is content with no invented turn"
        );
        assert_eq!(
            events
                .translate(live(serde_json::json!({"kind": "stream.delta", "block_index": 1, "block_type": "image", "text": "x"})))
                .change,
            ServerChange::Other,
            "an unrecognised block type has no neutral rendering (documented unmapped)"
        );
        assert_eq!(
            events
                .translate(live(serde_json::json!({"kind": "activity", "text": null})))
                .change,
            ServerChange::LiveActivity {
                session: session.clone(),
                turn: None,
                text: None,
            },
            "a null activity text clears the line, it is not dropped"
        );
        assert_eq!(
            events
                .translate(live(
                    serde_json::json!({"kind": "task.activity", "task": "p1", "text": null})
                ))
                .change,
            ServerChange::LiveTaskActivity {
                session,
                turn: None,
                task: "p1".to_owned(),
                text: None,
            },
            "a null task text clears that task line"
        );
    }

    #[test]
    fn live_and_view_frames_without_a_session_or_with_an_unknown_kind_are_undecodable() {
        let mut events = live_events();
        let no_sid = |t: &str, body: serde_json::Value| RawNotif {
            t: t.to_owned(),
            sid: None,
            body,
        };
        assert_eq!(
            events
                .translate(no_sid(
                    amaretto_proto::client::LIVE,
                    serde_json::json!({"live": {"kind": "stream.start"}}),
                ))
                .change,
            ServerChange::Undecodable(amaretto_proto::client::LIVE.to_owned()),
            "a live frame naming no session cannot be attributed"
        );
        assert_eq!(
            events
                .translate(raw(
                    amaretto_proto::client::LIVE,
                    serde_json::json!({"live": {"kind": "future.frame"}}),
                ))
                .change,
            ServerChange::Undecodable(amaretto_proto::client::LIVE.to_owned()),
            "a live kind this build does not know must not read as success"
        );
        assert_eq!(
            events
                .translate(no_sid(
                    amaretto_proto::client::VIEW,
                    serde_json::json!({"kind": "text", "title": "T", "body": "B"}),
                ))
                .change,
            ServerChange::Undecodable(amaretto_proto::client::VIEW.to_owned()),
            "a view naming no session cannot be attributed"
        );
        assert_eq!(
            events
                .translate(raw(
                    amaretto_proto::client::VIEW,
                    serde_json::json!({"kind": "text", "title": "T"}),
                ))
                .change,
            ServerChange::Undecodable(amaretto_proto::client::VIEW.to_owned()),
            "a view without a body does not decode"
        );
    }

    #[test]
    fn view_frames_become_turn_diff_only_with_a_turn_and_otherwise_command_output() {
        let mut events = live_events();
        let session = SessionId::try_new(SID).expect("valid sid");
        let view = |body: serde_json::Value| raw(amaretto_proto::client::VIEW, body);
        // No turn is running yet: a diff view is renderable command
        // output, never an invented TurnDiff.
        assert_eq!(
            events
                .translate(view(serde_json::json!({"kind": "diff", "title": "Turn 1", "body": "diff --git a/x b/x\n+hi\n", "meta": {"files": ["x"]}})))
                .change,
            ServerChange::CommandOutput {
                session: session.clone(),
                turn: None,
                kind: harness_api::CommandOutputKind::Diff,
                title: "Turn 1".to_owned(),
                body: "diff --git a/x b/x\n+hi\n".to_owned(),
                meta: harness_api::DataValue::Object(
                    [(
                        "files".to_owned(),
                        harness_api::DataValue::Sequence(vec![harness_api::DataValue::Text(
                            "x".to_owned(),
                        )]),
                    )]
                    .into_iter()
                    .collect(),
                ),
            },
        );
        events.translate(turn_started_event(1));
        assert_eq!(
            events
                .translate(view(serde_json::json!({"kind": "diff", "title": "Turn 1", "body": "diff --git a/x b/x\n+hi\n", "meta": {"files": ["x"]}})))
                .change,
            ServerChange::TurnDiff {
                session: session.clone(),
                turn: "t-1".to_owned(),
                diff: "diff --git a/x b/x\n+hi\n".to_owned(),
            },
            "a diff view under a running turn is that turn's diff"
        );
        assert_eq!(
            events
                .translate(view(serde_json::json!({"kind": "text", "title": "Notes", "body": "hello view", "meta": {}})))
                .change,
            ServerChange::CommandOutput {
                session: session.clone(),
                turn: Some("t-1".to_owned()),
                kind: harness_api::CommandOutputKind::Text,
                title: "Notes".to_owned(),
                body: "hello view".to_owned(),
                meta: harness_api::DataValue::Object(Default::default()),
            },
            "a text view reaches the client as command output"
        );
        assert_eq!(
            events
                .translate(view(
                    serde_json::json!({"kind": "diff", "title": "Empty", "body": "", "meta": {}})
                ))
                .change,
            ServerChange::CommandOutput {
                session: session.clone(),
                turn: Some("t-1".to_owned()),
                kind: harness_api::CommandOutputKind::Diff,
                title: "Empty".to_owned(),
                body: String::new(),
                meta: harness_api::DataValue::Object(Default::default()),
            },
            "an empty diff attributes no change but still reaches the client"
        );
        assert_eq!(
            events
                .translate(view(serde_json::json!({"kind": "html", "title": "Page", "body": "<p>hi</p>", "meta": {}})))
                .change,
            ServerChange::CommandOutput {
                session: session.clone(),
                turn: Some("t-1".to_owned()),
                kind: harness_api::CommandOutputKind::Other("html".to_owned()),
                title: "Page".to_owned(),
                body: "<p>hi</p>".to_owned(),
                meta: harness_api::DataValue::Object(Default::default()),
            },
            "an uninterpreted view kind keeps its kind string and body"
        );
        // Once the turn ends, a later diff view names no turn again.
        events.translate(raw(
            amaretto_proto::client::EVENT,
            serde_json::json!({"event": {"seq": 9, "ts": "2026-01-01T00:00:01.000Z", "kind": "turn-ended", "payload": {"turn_id": "t-1", "reason": "end_turn"}}}),
        ));
        assert_eq!(
            events
                .translate(view(serde_json::json!({"kind": "diff", "title": "Late", "body": "diff", "meta": null})))
                .change,
            ServerChange::CommandOutput {
                session: session.clone(),
                turn: None,
                kind: harness_api::CommandOutputKind::Diff,
                title: "Late".to_owned(),
                body: "diff".to_owned(),
                meta: harness_api::DataValue::Null,
            },
        );
    }

    #[test]
    fn session_change_notices_become_session_changes_for_every_client() {
        let mut events = live_events();
        let change = |body: serde_json::Value| RawNotif {
            t: amaretto_proto::client::SESSION_CHANGED.to_owned(),
            sid: None,
            body,
        };
        let session = SessionId::try_new(SID).expect("valid sid");
        assert_eq!(
            events
                .translate(change(serde_json::json!({
                    "session": SID,
                    "change": {"kind": "renamed", "title": "Shared"}
                })))
                .change,
            ServerChange::SessionRenamed {
                session: session.clone(),
                title: "Shared".to_owned(),
            },
        );
        assert_eq!(
            events
                .translate(change(serde_json::json!({
                    "session": SID,
                    "change": {"kind": "archived", "archived": true}
                })))
                .change,
            ServerChange::SessionArchived {
                session: session.clone(),
                archived: true,
            },
        );
        assert_eq!(
            events
                .translate(change(serde_json::json!({
                    "session": SID,
                    "change": {"kind": "deleted"}
                })))
                .change,
            ServerChange::SessionDeleted {
                session: session.clone(),
            },
        );
        assert_eq!(
            events
                .translate(change(serde_json::json!({
                    "session": SID,
                    "change": {"kind": "moved"}
                })))
                .change,
            ServerChange::Undecodable(amaretto_proto::client::SESSION_CHANGED.to_owned()),
            "a change kind this adapter does not know must not be dropped silently"
        );
    }

    #[test]
    fn archive_and_delete_notices_prune_the_attached_set() {
        let mut events = live_events();
        let change = |body: serde_json::Value| RawNotif {
            t: amaretto_proto::client::SESSION_CHANGED.to_owned(),
            sid: None,
            body,
        };
        {
            let mut set = events.attached.lock().expect("attached lock");
            set.insert(SID.to_owned());
            set.insert("ses_other".to_owned());
        }
        events.translate(change(serde_json::json!({
            "session": SID,
            "change": {"kind": "archived", "archived": false}
        })));
        assert!(
            events.attached.lock().expect("lock").contains(SID),
            "an unarchive prunes nothing"
        );
        events.translate(change(serde_json::json!({
            "session": SID,
            "change": {"kind": "archived", "archived": true}
        })));
        let set = events.attached.lock().expect("attached lock");
        assert!(!set.contains(SID), "an archive by another client prunes");
        assert!(set.contains("ses_other"), "other sessions are untouched");
    }

    fn block_texts(live: &amaretto_proto::live::LiveState) -> Vec<String> {
        live.blocks.iter().map(|block| block.text.clone()).collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reconnect_live_cache_equals_the_reattached_snapshot() {
        let session =
            SessionScenario::new(session_meta(SID)).event(user_message_event(1, "before drop"));
        let daemon = FakeDaemon::start(Scenario::default().with_session(session))
            .await
            .expect("bind fake");
        let server = ServerId::new();
        let (daemon_name, stream) = crate::connector::handshake_async(daemon.socket_path())
            .await
            .expect("async hello");
        let connection = AmarettoConnection::new(
            server,
            ConnectionEpoch::new(7),
            daemon_name,
            stream,
            Some(daemon.socket_path().to_path_buf()),
            Arc::new(DeferredAgents::new()),
        );
        let key = SessionKey::new(server, SessionId::try_new(SID).expect("valid sid"));
        connection
            .history(&key, &HistoryQuery::default())
            .await
            .expect("attach");

        daemon.broadcast_live(
            SID,
            &amaretto_proto::live::LiveFrame::StreamDelta {
                block_index: 0,
                block_type: "text".to_owned(),
                text: "partial".to_owned(),
                tool_name: None,
                tool_call_id: None,
            },
        );
        // The reader folds asynchronously; poll the cache until
        // the pre-drop delta is in, so the drop cannot race it.
        let mut folded = false;
        for _ in 0..200 {
            let cached = connection
                .transport()
                .expect("transport")
                .session_cache(SID)
                .expect("shared lock")
                .map(|cache| cache.live);
            if cached.as_ref().map(block_texts) == Some(vec!["partial".to_owned()]) {
                folded = true;
                break;
            }
            tokio::time::sleep(StdDuration::from_millis(10)).await;
        }
        assert!(folded, "reader never folded the pre-drop delta");
        assert_eq!(
            connection
                .transport()
                .expect("transport")
                .session_cache(SID)
                .expect("shared lock")
                .expect("cache")
                .live,
            daemon.live_state(SID).expect("daemon live"),
            "accumulated live state matches the daemon before the drop"
        );

        daemon.drop_client_connections();
        for _ in 0..200 {
            if connection.info().await.is_err() {
                break;
            }
            tokio::time::sleep(StdDuration::from_millis(10)).await;
        }
        let page = connection
            .history(&key, &HistoryQuery::default())
            .await
            .expect("reconnect history");
        assert!(!page.records.is_empty(), "replayed history arrived");

        let cached = connection
            .transport()
            .expect("transport")
            .session_cache(SID)
            .expect("shared lock")
            .expect("cache after reconnect")
            .live;
        let snapshot = daemon.live_state(SID).expect("daemon live");
        assert_eq!(
            cached, snapshot,
            "live cache after reconnect equals the re-attached snapshot"
        );
        assert_eq!(block_texts(&cached), vec!["partial".to_owned()]);
        daemon.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_session_archived_by_another_client_does_not_wedge_reconnect() {
        let session =
            SessionScenario::new(session_meta(SID)).event(user_message_event(1, "before drop"));
        let daemon = FakeDaemon::start(Scenario::default().with_session(session))
            .await
            .expect("bind fake");
        let first = connection_to(&daemon).await;
        let key = SessionKey::new(first.server, SessionId::try_new(SID).expect("valid sid"));
        first
            .history(&key, &HistoryQuery::default())
            .await
            .expect("attach");

        // The connection drops; another client then archives
        // the session (nobody is attached any more, so the
        // daemon accepts), leaving the first connection's
        // attached set naming a session attach will refuse.
        daemon.drop_client_connections();
        let second = connection_to(&daemon).await;
        let second_key =
            SessionKey::new(second.server, SessionId::try_new(SID).expect("valid sid"));
        let second_target = identity::OperationTarget::new(
            second_key,
            identity::BindingRevision::new(1),
            ConnectionEpoch::new(7),
        );
        second
            .update_session(&second_target, None, Some(true))
            .await
            .expect("archive by the other client");

        for _ in 0..200 {
            if first.info().await.is_err() {
                break;
            }
            tokio::time::sleep(StdDuration::from_millis(10)).await;
        }
        let page = first
            .list_sessions(&SessionFilter::default())
            .await
            .expect("reconnect survives a session archived meanwhile");
        let record = page
            .sessions
            .iter()
            .find(|record| record.id.as_str() == SID)
            .expect("the archived session stays listable");
        assert!(record.archived, "the archive is visible in the record");

        // The reconnect bumped the epoch, so the delete target
        // is prepared against the generation now live.
        let target = identity::OperationTarget::new(
            key,
            identity::BindingRevision::new(1),
            first.current_epoch().expect("live epoch"),
        );
        first
            .delete_session(&target)
            .await
            .expect("delete still works after the archived reconnect");
        daemon.shutdown().await;
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_the_socket_ends_the_event_source_without_a_request() {
        let session =
            SessionScenario::new(session_meta(SID)).event(user_message_event(1, "before drop"));
        let daemon = FakeDaemon::start(Scenario::default().with_session(session))
            .await
            .expect("bind fake");
        let connection = connection_to(&daemon).await;
        let key = SessionKey::new(
            connection.server,
            SessionId::try_new(SID).expect("valid sid"),
        );
        connection
            .history(&key, &HistoryQuery::default())
            .await
            .expect("attach");
        let mut source = connection.events().await.expect("events");
        daemon.drop_client_connections();
        let ended = tokio::time::timeout(StdDuration::from_secs(2), source.next())
            .await
            .expect("the closed socket must end the event source promptly");
        assert!(
            matches!(ended, None | Some(Err(_))),
            "the event source must end or fail, not stay subscribed: {ended:?}"
        );
        daemon.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_request_that_replaces_the_transport_ends_the_old_event_source() {
        let session =
            SessionScenario::new(session_meta(SID)).event(user_message_event(1, "before drop"));
        let daemon = FakeDaemon::start(Scenario::default().with_session(session))
            .await
            .expect("bind fake");
        let connection = connection_to(&daemon).await;
        let key = SessionKey::new(
            connection.server,
            SessionId::try_new(SID).expect("valid sid"),
        );
        connection
            .history(&key, &HistoryQuery::default())
            .await
            .expect("attach");
        let mut old_source = connection.events().await.expect("old events");
        daemon.drop_client_connections();
        for _ in 0..200 {
            if connection.transport().expect("transport").is_closed() {
                break;
            }
            tokio::time::sleep(StdDuration::from_millis(10)).await;
        }
        // A request replaces the transport before the old source is read.
        connection
            .list_sessions(&SessionFilter::default())
            .await
            .expect("reconnect through a request");
        let ended = tokio::time::timeout(StdDuration::from_secs(2), old_source.next())
            .await
            .expect("the replaced transport must end its old event source");
        assert!(
            matches!(ended, None | Some(Err(_))),
            "an event source must not stay subscribed to the dead transport: {ended:?}"
        );
        let mut new_source = connection.events().await.expect("new events");
        let event = user_message_event(2, "after replacement");
        daemon
            .append_event(SID, &event.kind, event.payload)
            .expect("append");
        let received = tokio::time::timeout(StdDuration::from_secs(5), new_source.next())
            .await
            .expect("the new source must receive live events")
            .expect("event stream ended")
            .expect("event decoded");
        assert!(
            received.history_hint().is_some() || received.content.is_some(),
            "the new transport's event must reach the new source: {received:?}"
        );
        daemon.shutdown().await;
    }

    async fn wait_transport_closed(connection: &AmarettoConnection) {
        for _ in 0..200 {
            if connection.transport().expect("transport").is_closed() {
                return;
            }
            tokio::time::sleep(StdDuration::from_millis(10)).await;
        }
        panic!("transport never observed the closed socket");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reattach_with_nothing_missed_does_not_emit_a_reload() {
        let session =
            SessionScenario::new(session_meta(SID)).event(user_message_event(1, "before drop"));
        let daemon = FakeDaemon::start(Scenario::default().with_session(session))
            .await
            .expect("bind fake");
        let connection = connection_to(&daemon).await;
        let key = SessionKey::new(
            connection.server,
            SessionId::try_new(SID).expect("valid sid"),
        );
        connection
            .history(&key, &HistoryQuery::default())
            .await
            .expect("attach");
        daemon.drop_client_connections();
        wait_transport_closed(&connection).await;

        // The replay window covers the one event logged while disconnected.
        let event = user_message_event(2, "while away");
        daemon
            .append_event(SID, &event.kind, event.payload)
            .expect("append");
        connection
            .list_sessions(&SessionFilter::default())
            .await
            .expect("reconnect through a request");
        let mut source = connection.events().await.expect("events");
        let quiet = tokio::time::timeout(StdDuration::from_millis(150), source.next()).await;
        assert!(
            quiet.is_err(),
            "nothing was missed, so a reattach must not emit a reload: {quiet:?}"
        );
        daemon.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reattach_whose_replay_window_has_a_gap_emits_a_reload() {
        let session = SessionScenario::new(session_meta(SID))
            .event(user_message_event(1, "one"))
            .event(user_message_event(2, "two"))
            .event(user_message_event(3, "three"));
        let daemon = FakeDaemon::start(Scenario::default().with_session(session))
            .await
            .expect("bind fake");
        let connection = connection_to(&daemon).await;
        let key = SessionKey::new(
            connection.server,
            SessionId::try_new(SID).expect("valid sid"),
        );
        connection
            .history(&key, &HistoryQuery::default())
            .await
            .expect("attach");
        daemon.drop_client_connections();
        wait_transport_closed(&connection).await;

        // More than the attach replay window is logged while disconnected:
        // the replay starts past seq 4, leaving a gap after the seen seq 3.
        for seq in 4..=2_004 {
            let event = user_message_event(seq, &format!("away {seq}"));
            daemon
                .append_event(SID, &event.kind, event.payload)
                .expect("append");
        }
        connection
            .list_sessions(&SessionFilter::default())
            .await
            .expect("reconnect through a request");
        let mut source = connection.events().await.expect("events");
        let event = tokio::time::timeout(StdDuration::from_secs(5), source.next())
            .await
            .expect("the gap must emit a reload promptly")
            .expect("event stream ended")
            .expect("event decoded");
        assert_eq!(
            event.change,
            ServerChange::Reload,
            "a missed replay range must make the runtime re-read history"
        );
        daemon.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reattach_to_a_lower_last_seq_emits_a_reload() {
        let session = SessionScenario::new(session_meta(SID))
            .event(user_message_event(1, "one"))
            .event(user_message_event(2, "two"))
            .event(user_message_event(3, "three"))
            .event(user_message_event(4, "four"))
            .event(user_message_event(5, "five"));
        let daemon = FakeDaemon::start(Scenario::default().with_session(session))
            .await
            .expect("bind fake");
        let socket = daemon.socket_path().to_path_buf();
        let connection = connection_to(&daemon).await;
        let key = SessionKey::new(
            connection.server,
            SessionId::try_new(SID).expect("valid sid"),
        );
        connection
            .history(&key, &HistoryQuery::default())
            .await
            .expect("attach");
        daemon.shutdown().await;
        wait_transport_closed(&connection).await;

        // A restarted daemon serves a different, shorter log for the id.
        let replacement = FakeDaemon::bind(
            socket,
            Scenario::default().with_session(
                SessionScenario::new(session_meta(SID))
                    .event(user_message_event(1, "new one"))
                    .event(user_message_event(2, "new two")),
            ),
        )
        .await
        .expect("bind replacement daemon");
        connection
            .list_sessions(&SessionFilter::default())
            .await
            .expect("reconnect through a request");
        let mut source = connection.events().await.expect("events");
        let event = tokio::time::timeout(StdDuration::from_secs(5), source.next())
            .await
            .expect("a lower last seq must emit a reload promptly")
            .expect("event stream ended")
            .expect("event decoded");
        assert_eq!(
            event.change,
            ServerChange::Reload,
            "a lower last seq means a different log and must reload"
        );
        replacement.shutdown().await;
    }

    async fn connection_to(daemon: &FakeDaemon) -> AmarettoConnection {
        let (daemon_name, stream) = crate::connector::handshake_async(daemon.socket_path())
            .await
            .expect("async hello");
        AmarettoConnection::new(
            ServerId::new(),
            ConnectionEpoch::new(7),
            daemon_name,
            stream,
            Some(daemon.socket_path().to_path_buf()),
            Arc::new(DeferredAgents::new()),
        )
    }

    /// Drops the client socket and waits until the reader sees it.
    async fn drop_and_wait(daemon: &FakeDaemon, connection: &AmarettoConnection) {
        daemon.drop_client_connections();
        for _ in 0..200 {
            if connection.transport().expect("transport").is_closed() {
                return;
            }
            tokio::time::sleep(StdDuration::from_millis(10)).await;
        }
        panic!("the reader never saw the dropped connection");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reconnect_with_a_poisoned_version_lock_reports_failure() {
        let daemon = FakeDaemon::start(Scenario::default())
            .await
            .expect("bind fake");
        let connection = connection_to(&daemon).await;
        drop_and_wait(&daemon, &connection).await;
        std::thread::scope(|scope| {
            let poisoner = scope.spawn(|| {
                let _held = connection.version.lock().expect("version lock");
                panic!("poison the version lock");
            });
            assert!(poisoner.join().is_err(), "the poisoning thread panics");
        });
        let Err(error) = connection.live_transport().await else {
            panic!("a reconnect that cannot store the daemon version must not succeed");
        };
        assert_eq!(error.kind, ErrorKind::Transport);
        daemon.shutdown().await;
    }

    fn attach_reply() -> amaretto_proto::client::SessionAttachRes {
        amaretto_proto::client::SessionAttachRes {
            session: session_meta(SID),
            events: Vec::new(),
            live: amaretto_proto::live::LiveState::default(),
            prompt: None,
            state: amaretto_proto::client::SessionState {
                core: amaretto_proto::client::CorePresence::Ready,
                turn: amaretto_proto::client::TurnState::Idle,
                compacting: false,
            },
            status: None,
            commands: Vec::new(),
        }
    }

    /// Answers one attach on the first connection, then hangs up.
    /// Every later connection refuses attach with `internal`; other
    /// requests get an empty reply.
    fn refusing_reattach_daemon(socket: &std::path::Path) {
        let listener = tokio::net::UnixListener::bind(socket).expect("bind refusing daemon");
        tokio::spawn(async move {
            let mut connections = 0_usize;
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                connections += 1;
                let first = connections == 1;
                tokio::spawn(async move {
                    let Ok(Some(hello)) = amaretto_proto::codec::read_frame(&mut stream).await
                    else {
                        return;
                    };
                    let hello_reply = amaretto_proto::codec::Envelope::reply_ok(
                        hello.id.unwrap_or(1),
                        json!({
                            "protocol": amaretto_proto::PROTOCOL_VERSION,
                            "daemon": "amaretto-daemon/test",
                        }),
                    );
                    if amaretto_proto::codec::write_frame(&mut stream, &hello_reply)
                        .await
                        .is_err()
                    {
                        return;
                    }
                    while let Ok(Some(frame)) = amaretto_proto::codec::read_frame(&mut stream).await
                    {
                        let id = frame.id.unwrap_or(0);
                        let attach = frame.t == amaretto_proto::client::SESSION_ATTACH;
                        let reply = if attach && !first {
                            amaretto_proto::codec::Envelope::reply_err(
                                id,
                                "internal",
                                "refused for a reason",
                            )
                        } else if attach {
                            let body = serde_json::to_value(attach_reply())
                                .expect("attach reply serialises");
                            amaretto_proto::codec::Envelope::reply_ok(id, body)
                        } else {
                            amaretto_proto::codec::Envelope::reply_ok(id, json!({}))
                        };
                        if amaretto_proto::codec::write_frame(&mut stream, &reply)
                            .await
                            .is_err()
                        {
                            return;
                        }
                        if attach && first {
                            return;
                        }
                    }
                });
            }
        });
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_reattach_fails_the_reconnect_instead_of_hiding_the_session() {
        let socket = std::env::temp_dir().join(format!(
            "openclient-refused-reattach-{}.sock",
            std::process::id()
        ));
        // Best-effort cleanup; the file may already be gone.
        drop(std::fs::remove_file(&socket));
        refusing_reattach_daemon(&socket);
        let (daemon_name, stream) = crate::connector::handshake_async(&socket)
            .await
            .expect("async hello");
        let connection = AmarettoConnection::new(
            ServerId::new(),
            ConnectionEpoch::new(7),
            daemon_name,
            stream,
            Some(socket.clone()),
            Arc::new(DeferredAgents::new()),
        );
        connection.attach(SID, 0).await.expect("first attach");
        for _ in 0..200 {
            if connection.transport().expect("transport").is_closed() {
                break;
            }
            tokio::time::sleep(StdDuration::from_millis(10)).await;
        }
        let Err(error) = connection.live_transport().await else {
            panic!("a reconnect whose re-attach was refused must not hand out a healthy transport");
        };
        assert_eq!(error.kind, ErrorKind::ServerFailure);
        // Best-effort cleanup; the file may already be gone.
        drop(std::fs::remove_file(&socket));
    }

    fn approval(prompt_id: &str) -> amaretto_proto::client::Prompt {
        amaretto_proto::client::Prompt {
            prompt_id: prompt_id.to_owned(),
            tool_call_id: "call".to_owned(),
            title: "Run?".to_owned(),
            detail: "ls".to_owned(),
            choices: Vec::new(),
            kind: amaretto_proto::client::PromptKind::Approval,
            allow_text: false,
            text_placeholder: None,
            timeout_s: None,
            via_child: None,
            questions: Vec::new(),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unused_session_is_released_and_rejoined_before_a_prompt() {
        let daemon = FakeDaemon::start(
            Scenario::default().with_session(SessionScenario::new(session_meta(SID))),
        )
        .await
        .expect("bind fake");
        let connection = connection_to(&daemon).await;
        let key = SessionKey::new(
            connection.server,
            SessionId::try_new(SID).expect("valid sid"),
        );
        connection.attach(SID, 0).await.expect("attach");
        let is_attached = || connection.attached.lock().expect("attached").contains(SID);
        let attaches = || {
            daemon
                .received_of_type(amaretto_proto::client::SESSION_ATTACH)
                .len()
        };

        connection.release_session(&key).await.expect("release");
        assert!(!is_attached(), "an unused session is let go");

        connection.rejoin_released(SID).await.expect("rejoin");
        assert!(is_attached(), "sending to it attaches it again");
        let before = attaches();
        connection.rejoin_released(SID).await.expect("rejoin");
        assert_eq!(attaches(), before, "an attached session is left alone");
        daemon.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_used_session_stays_attached_when_released() {
        let session = SessionScenario::new(session_meta(SID)).event(fake_amaretto::event(
            1,
            amaretto_proto::events::USER_MESSAGE,
            serde_json::json!({"content": [{"type": "text", "text": "hi"}]}),
        ));
        let daemon = FakeDaemon::start(Scenario::default().with_session(session))
            .await
            .expect("bind fake");
        let connection = connection_to(&daemon).await;
        let key = SessionKey::new(
            connection.server,
            SessionId::try_new(SID).expect("valid sid"),
        );
        connection.attach(SID, 0).await.expect("attach");
        connection.release_session(&key).await.expect("release");
        assert!(connection.attached.lock().expect("attached").contains(SID));
        daemon.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_evicted_prompt_is_looked_up_on_the_daemon_not_answered_none() {
        let session = SessionScenario::new(session_meta(SID));
        let daemon = FakeDaemon::start(Scenario::default().with_session(session))
            .await
            .expect("bind fake");
        let connection = connection_to(&daemon).await;
        connection.attach(SID, 0).await.expect("attach");

        // The first prompt stays open on the daemon. Pushing enough
        // newer prompts makes the cache drop it.
        daemon.set_prompt(SID, &approval("p-target"));
        daemon.broadcast_prompt(SID, &approval("p-target"));
        for n in 0..16 {
            daemon.broadcast_prompt(SID, &approval(&format!("p-fill-{n}")));
        }
        for _ in 0..200 {
            let evicted = connection
                .transport()
                .expect("transport")
                .session_cache(SID)
                .expect("shared lock")
                .is_some_and(|cache| cache.prompts_evicted);
            if evicted {
                break;
            }
            tokio::time::sleep(StdDuration::from_millis(10)).await;
        }

        let found = connection
            .pending_prompt_for(SID, "p-target")
            .await
            .expect("lookup");
        assert_eq!(
            found.map(|prompt| prompt.prompt_id),
            Some("p-target".to_owned()),
            "a prompt the cache dropped is still open on the daemon"
        );
        daemon.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_message_older_than_the_replay_window_is_found_in_the_history() {
        let mut session = SessionScenario::new(session_meta(SID));
        for seq in 1..=2_100 {
            session = session.event(user_message_event(seq, &format!("message {seq}")));
        }
        let daemon = FakeDaemon::start(Scenario::default().with_session(session))
            .await
            .expect("bind fake");
        let connection = connection_to(&daemon).await;
        let key = SessionKey::new(
            connection.server,
            SessionId::try_new(SID).expect("valid sid"),
        );
        // The oldest message sits outside the 2000-event attach replay.
        let first = connection
            .history(
                &key,
                &HistoryQuery {
                    limit: Some(1),
                    order: None,
                    cursor: None,
                },
            )
            .await
            .expect("first page");
        let Some(HistoryRecord::Entry(entry)) = first.records.first() else {
            panic!("the oldest record is a message entry");
        };
        let native = entry.item().native().to_owned();
        let message = MessageKey::new(
            key.clone(),
            identity::MessageId::try_new(native).expect("message id"),
        );
        let found = connection
            .message(&message)
            .await
            .expect("an older message is found by paging the history");
        assert!(matches!(found, HistoryRecord::Entry(_)));
        daemon.shutdown().await;
    }

    #[test]
    fn a_page_past_the_listing_window_is_an_error_not_an_end() {
        assert!(list_window_exceeded(
            MAX_LIST_FETCH,
            MAX_LIST_FETCH - 10,
            50
        ));
        assert!(
            list_window_exceeded(MAX_LIST_FETCH, MAX_LIST_FETCH - 50, 50),
            "a page ending exactly at a full window is indistinguishable \
             from a clamped larger catalog, so it must fail rather \
             than report the catalog as ended"
        );
        assert!(
            !list_window_exceeded(3, 0, 50),
            "a catalog shorter than the window never trips it"
        );
        assert!(list_window_exceeded(MAX_LIST_FETCH, u64::MAX, 50));
    }

    #[test]
    fn decoded_size_is_bounded_from_the_encoded_length() {
        assert_eq!(decoded_size_upper_bound(""), None);
        assert_eq!(decoded_size_upper_bound("AAAA"), Some(3));
        assert_eq!(decoded_size_upper_bound("AAA="), Some(2));
        assert_eq!(decoded_size_upper_bound("AA=="), Some(1));
        // An encoded length past the cap estimates past it:
        // 32 MiB of decoded bytes needs about 44.7M characters.
        let over = "A".repeat(45_000_000);
        assert!(decoded_size_upper_bound(&over).expect("estimate") > MAX_ATTACHMENT_BYTES);
        let under = "A".repeat(1_000);
        assert!(decoded_size_upper_bound(&under).expect("estimate") <= MAX_ATTACHMENT_BYTES);
    }

    #[tokio::test]
    async fn switch_lock_acquisition_is_bounded() {
        let agents = DeferredAgents::new();
        let _held = agents.switch_lock.lock().await;
        let error = agents
            .lock_switch_within(Duration::from_millis(20))
            .await
            .expect_err("a held switch lock must time out, not queue forever");
        assert_eq!(error.kind, ErrorKind::Timeout);
    }

    #[test]
    #[should_panic(expected = "deferred-agents lock poisoned")]
    fn a_poisoned_deferred_agents_lock_is_not_answered_as_none() {
        let agents = Arc::new(DeferredAgents::new());
        let poisoner = Arc::clone(&agents);
        let handle = std::thread::spawn(move || {
            let _held = poisoner.by_session.lock().expect("lock");
            panic!("poison the deferred-agents lock");
        });
        assert!(handle.join().is_err(), "the poisoning thread panics");
        // Must panic (propagate poison), not return None as if
        // no deferred agent were recorded.
        drop(agents.get(SID));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelling_an_upload_after_begin_aborts_it() {
        use amaretto_proto::codec::Envelope;
        let (client_stream, mut server_stream) = tokio::net::UnixStream::pair().expect("pair");
        let transport = Arc::new(Transport::spawn(client_stream));
        let (append_seen_tx, append_seen_rx) = tokio::sync::oneshot::channel::<()>();
        let (aborted_tx, aborted_rx) = tokio::sync::oneshot::channel::<String>();
        let server = tokio::spawn(async move {
            let begin = amaretto_proto::codec::read_frame(&mut server_stream)
                .await
                .expect("begin read")
                .expect("begin frame");
            assert_eq!(begin.t, BLOB_BEGIN);
            let begin_id = begin.id.expect("begin id");
            let reply = Envelope::reply_ok(
                begin_id,
                serde_json::to_value(BlobBeginRes {
                    upload_id: "u-cancel".to_owned(),
                })
                .expect("begin reply"),
            );
            amaretto_proto::codec::write_frame(&mut server_stream, &reply)
                .await
                .expect("begin reply write");
            // Append arrives but is never answered: the client
            // upload parks here until cancelled.
            let append = amaretto_proto::codec::read_frame(&mut server_stream)
                .await
                .expect("append read")
                .expect("append frame");
            assert_eq!(append.t, BLOB_APPEND);
            // The receiver may already be gone; a closed channel is not an error here.
            let _ = append_seen_tx.send(());
            let abort = amaretto_proto::codec::read_frame(&mut server_stream)
                .await
                .expect("abort read")
                .expect("abort frame");
            assert_eq!(abort.t, BLOB_ABORT);
            let upload_id = abort
                .body
                .pointer("/upload_id")
                .and_then(serde_json::Value::as_str)
                .expect("abort upload id")
                .to_owned();
            // The receiver may already be gone; a closed channel is not an error here.
            drop(aborted_tx.send(upload_id));
            if let Some(id) = abort.id {
                let reply = Envelope::reply_ok(id, serde_json::json!({}));
                // The peer may already have hung up; a failed write is not an error here.
                drop(amaretto_proto::codec::write_frame(&mut server_stream, &reply).await);
            }
        });
        let decoded = DecodedAttachment {
            bytes: b"hello upload".to_vec(),
            media_type: "text/plain".to_owned(),
            name: "note.txt".to_owned(),
        };
        let spawned = Arc::clone(&transport);
        let handle = tokio::spawn(async move { upload_attachment(&spawned, &decoded).await });
        tokio::time::timeout(Duration::from_secs(5), append_seen_rx)
            .await
            .expect("append must arrive within bound")
            .expect("server task signalled append");
        handle.abort();
        drop(handle.await);
        let aborted_id = tokio::time::timeout(Duration::from_secs(5), aborted_rx)
            .await
            .expect("abort must arrive within bound")
            .expect("server task signalled abort");
        assert_eq!(aborted_id, "u-cancel");
        transport.mark_closed();
        drop(server.await);
    }

    #[test]
    fn message_paging_cursors_must_not_repeat() {
        let mut seen = std::collections::HashSet::new();
        assert!(
            paging_progresses(&mut seen, "10"),
            "first sighting advances"
        );
        assert!(paging_progresses(&mut seen, "20"));
        assert!(
            !paging_progresses(&mut seen, "20"),
            "a daemon repeating its edge stops the loop"
        );
        assert!(
            !paging_progresses(&mut seen, "10"),
            "a daemon cycling back to an earlier edge stops the loop"
        );
    }

    #[test]
    fn history_edges_must_advance_past_their_cursor() {
        assert!(history_edge_advances(false, None, 5));
        assert!(history_edge_advances(false, Some(5), 6));
        assert!(
            !history_edge_advances(false, Some(5), 5),
            "a stuck newer edge"
        );
        assert!(
            !history_edge_advances(false, Some(5), 4),
            "a backwards newer edge"
        );
        assert!(history_edge_advances(true, None, 5));
        assert!(history_edge_advances(true, Some(5), 4));
        assert!(
            !history_edge_advances(true, Some(5), 5),
            "a stuck older edge"
        );
        assert!(
            !history_edge_advances(true, Some(5), 6),
            "a backwards older edge"
        );
    }

    #[test]
    fn the_list_window_matches_the_daemons_clamp_and_never_overflows() {
        assert_eq!(
            MAX_LIST_FETCH, 1_000,
            "the daemon clamps one list read to 1,000"
        );
        assert_eq!(list_fetch(0, 100), 100);
        assert_eq!(list_fetch(950, 100), MAX_LIST_FETCH);
        assert_eq!(
            list_fetch(u64::MAX, 50),
            MAX_LIST_FETCH,
            "a cursor at the top of u64 saturates instead of wrapping"
        );
        assert!(
            list_window_exceeded(1_000, 1_000, 1),
            "a page starting at the clamp is past the window and must fail"
        );
    }
}
