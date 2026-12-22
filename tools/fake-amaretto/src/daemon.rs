//! A deterministic, scriptable double for the Amaretto daemon.
//!
//! `FakeDaemon` binds a Unix socket and speaks the real
//! `amaretto-proto` wire protocol: length-prefixed envelopes, typed
//! bodies throughout, the `hello` handshake, attach snapshots with
//! seq-ordered replay, and scripted reactions to client frames.
//! No model runs and nothing touches disk beyond the socket file.
//!
//! Ordering contract for scripted reactions:
//!
//! * `session.input` (and `session.steer`): the reply goes to the
//!   requester first, then a `state` notification (running), then
//!   `event` notifications in seq order: user-message,
//!   turn-started, any scripted input events, then (unless the
//!   scenario reply is `Silent`) assistant-message and
//!   turn-ended `end_turn`, then a final `state` notification
//!   (idle). Notifications go to every client attached to the
//!   session.
//! * `session.respond`: the reply (`accepted` true only for the
//!   first valid response to a pending prompt) goes first, then
//!   an approval-resolved `event`, a `prompt.resolved`
//!   notification, and a `state` notification.
//! * `session.interrupt`: the reply goes first, then a
//!   turn-ended `interrupted` event (only when a turn was open)
//!   and a `state` notification (idle).
//!
//! Every frame a client sends is recorded; see
//! [`FakeDaemon::received_frames`].

use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

use amaretto_proto::client::AgentInfo;
use amaretto_proto::client::AgentKind;
use amaretto_proto::client::BlobAbortReq;
use amaretto_proto::client::BlobAppendReq;
use amaretto_proto::client::BlobAppendRes;
use amaretto_proto::client::BlobBeginReq;
use amaretto_proto::client::BlobBeginRes;
use amaretto_proto::client::BlobCommitReq;
use amaretto_proto::client::BlobCommitRes;
use amaretto_proto::client::CatalogDirectoryReq;
use amaretto_proto::client::CommandInfo;
use amaretto_proto::client::CommandsNotif;
use amaretto_proto::client::CorePresence;
use amaretto_proto::client::DaemonStatusRes;
use amaretto_proto::client::EmptyBody;
use amaretto_proto::client::EventNotif;
use amaretto_proto::client::ForkedFrom;
use amaretto_proto::client::GoalState as ProtoGoalState;
use amaretto_proto::client::HelloReq;
use amaretto_proto::client::HelloRes;
use amaretto_proto::client::JobInfo;
use amaretto_proto::client::JobKind;
use amaretto_proto::client::JobState;
use amaretto_proto::client::LiveNotif;
use amaretto_proto::client::McpServerInfo;
use amaretto_proto::client::NoticeNotif;
use amaretto_proto::client::PromptNotif;
use amaretto_proto::client::PromptResolvedNotif;
use amaretto_proto::client::QueueDelivery;
use amaretto_proto::client::QueueEntry;
use amaretto_proto::client::QueueKind;
use amaretto_proto::client::SessionAgentSetReq;
use amaretto_proto::client::SessionAgentSetRes;
use amaretto_proto::client::SessionAgentsListRes;
use amaretto_proto::client::SessionArchiveRes;
use amaretto_proto::client::SessionAttachReq;
use amaretto_proto::client::SessionAttachRes;
use amaretto_proto::client::SessionCheckpointRewindReq;
use amaretto_proto::client::SessionCheckpointRewindRes;
use amaretto_proto::client::SessionCheckpointsListReq;
use amaretto_proto::client::SessionCheckpointsListRes;
use amaretto_proto::client::SessionCommandReq;
use amaretto_proto::client::SessionCreateReq;
use amaretto_proto::client::SessionCreateRes;
use amaretto_proto::client::SessionDeleteRes;
use amaretto_proto::client::SessionDiffReq;
use amaretto_proto::client::SessionDiffRes;
use amaretto_proto::client::SessionFilesSearchReq;
use amaretto_proto::client::SessionFilesSearchRes;
use amaretto_proto::client::SessionForkReq;
use amaretto_proto::client::SessionForkRes;
use amaretto_proto::client::SessionGoalRes;
use amaretto_proto::client::SessionGoalSetReq;
use amaretto_proto::client::SessionInputReq;
use amaretto_proto::client::SessionJobsDetachReq;
use amaretto_proto::client::SessionJobsDetachRes;
use amaretto_proto::client::SessionJobsKillReq;
use amaretto_proto::client::SessionJobsKillRes;
use amaretto_proto::client::SessionJobsListReq;
use amaretto_proto::client::SessionJobsListRes;
use amaretto_proto::client::SessionJobsOutputReq;
use amaretto_proto::client::SessionJobsOutputRes;
use amaretto_proto::client::SessionListReq;
use amaretto_proto::client::SessionListRes;
use amaretto_proto::client::SessionMcpListRes;
use amaretto_proto::client::SessionMeta;
use amaretto_proto::client::SessionModelSetRes;
use amaretto_proto::client::SessionQueueCancelReq;
use amaretto_proto::client::SessionQueueCancelRes;
use amaretto_proto::client::SessionQueueListRes;
use amaretto_proto::client::SessionQueueUpdateReq;
use amaretto_proto::client::SessionQueueUpdateRes;
use amaretto_proto::client::SessionRenameReq;
use amaretto_proto::client::SessionRenameRes;
use amaretto_proto::client::SessionRespondReq;
use amaretto_proto::client::SessionRespondRes;
use amaretto_proto::client::SessionShellKillRes;
use amaretto_proto::client::SessionShellRunReq;
use amaretto_proto::client::SessionShellRunRes;
use amaretto_proto::client::SessionState;
use amaretto_proto::client::SessionSteerReq;
use amaretto_proto::client::SessionSteerRes;
use amaretto_proto::client::SessionSwitchFrame;
use amaretto_proto::client::SessionUnarchiveRes;
use amaretto_proto::client::SessionUsageRes;
use amaretto_proto::client::StateNotif;
use amaretto_proto::client::Status;
use amaretto_proto::client::StatusNotif;
use amaretto_proto::client::SteerDeliveredAs;
use amaretto_proto::client::TurnState;
use amaretto_proto::client::ViewFrame;
use amaretto_proto::codec::read_frame;
use amaretto_proto::codec::write_frame;
use amaretto_proto::codec::Envelope;
use amaretto_proto::core::ImageInfo;
use amaretto_proto::errors::ErrorCode;
use amaretto_proto::events::ApprovalResolvedPayload;
use amaretto_proto::events::AssistantMessagePayload;
use amaretto_proto::events::CompactionPayload;
use amaretto_proto::events::Event;
use amaretto_proto::events::IrBlock;
use amaretto_proto::events::NoticeLevel;
use amaretto_proto::events::TurnEndedPayload;
use amaretto_proto::events::TurnStartedPayload;
use amaretto_proto::events::Usage;
use amaretto_proto::events::UserMessagePayload;
use amaretto_proto::live::on_event as live_on_event;
use amaretto_proto::live::LiveFrame;
use amaretto_proto::live::LiveState;
use serde::Serialize;
use serde_json::Value;
use tokio::io::split;
use tokio::net::UnixListener;
use tokio::net::UnixStream;
use tokio::sync::watch;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::error::FakeError;
use crate::scenario::deterministic_ts;
use crate::scenario::session_meta;
use crate::scenario::InputReply;
use crate::scenario::Scenario;
use crate::scenario::SessionScenario;

/// Wire type of a fork request. The proto crate names the bodies
/// but has no constant for this frame type; the real daemon
/// dispatches on the literal `"session.fork"`.
pub const SESSION_FORK: &str = "session.fork";
/// Wire type of a blob.begin request (client -> daemon). The proto
/// crate names the bodies but has no constant for these frame types;
/// the real daemon dispatches on the literals.
pub const BLOB_BEGIN: &str = "blob.begin";
/// Wire type of a blob.append request.
pub const BLOB_APPEND: &str = "blob.append";
/// Wire type of a blob.commit request.
pub const BLOB_COMMIT: &str = "blob.commit";
/// Wire type of a blob.abort request.
pub const BLOB_ABORT: &str = "blob.abort";
/// Maximum declared upload size, matching the real daemon (32 MiB).
pub const UPLOAD_MAX_BYTES: u64 = 32 * 1024 * 1024;
/// Maximum decoded bytes in one blob.append chunk (4 MiB).
pub const UPLOAD_CHUNK_MAX: usize = 4 * 1024 * 1024;

/// Serialized-size cap on one history page and one attach
/// reply, matching the real daemon (6 MiB).
pub(crate) const MAX_REPLY_BYTES: usize = 6 * 1024 * 1024;

/// Received frames retained for test inspection. Past this, the
/// oldest frame is dropped: a long-lived fake must not grow
/// its inspection log without bound.
const MAX_RECEIVED_FRAMES: usize = 8_192;

/// Pushes one received frame onto the log, dropping the oldest
/// when the log is at its bound.
fn push_received_frame(received: &mut Vec<Envelope>, frame: Envelope) {
    if received.len() >= MAX_RECEIVED_FRAMES {
        received.remove(0);
    }
    received.push(frame);
}

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

struct SessionRecord {
    meta: SessionMeta,
    events: Vec<Event>,
    live: LiveState,
    prompt: Option<amaretto_proto::client::Prompt>,
    state: SessionState,
    status: Option<Status>,
    commands: Vec<CommandInfo>,
    active_turn: Option<String>,
    // --- ws-adapt-catalog section: see SessionScenario. ---
    agents: Vec<AgentInfo>,
    // Selections recorded by session.agent.set / session.model.set;
    // applied to meta when the next user message arrives.
    pending_agent: Option<String>,
    pending_model: Option<String>,
    mcp_servers: Vec<McpServerInfo>,
    goal: SessionGoalRes,
    goal_mounted: bool,
    mcp_mounted: bool,
    queue: Vec<QueueEntry>,
    queue_times_out: bool,
    queue_core_starting: bool,
    files: Vec<String>,
    // Operations section (scripted diff/checkpoint/job replies).
    diff: Option<SessionDiffRes>,
    checkpoints: Vec<amaretto_proto::client::SessionCheckpointInfo>,
    jobs: Vec<JobInfo>,
    job_outputs: std::collections::HashMap<String, String>,
    rewind_conflicts: Vec<String>,
    rewind_forked_conflicts: Vec<String>,
    session_agents_not_found: bool,
    session_mcp_not_found: bool,
    fork_attach_refused: bool,
}

struct Upload {
    client_id: u64,
    size: u64,
    media_type: String,
    received: Vec<u8>,
}

/// One client's outbound queue. A single writer task drains it
/// in enqueue order, so backpressure delays frames but can
/// never reorder them. The queue is bounded: past the bound
/// the newest frame is dropped rather than letting a client
/// that stops reading grow daemon memory without limit.
#[derive(Clone)]
struct ClientWriter {
    pending: std::sync::Arc<Mutex<VecDeque<Envelope>>>,
    available: std::sync::Arc<Notify>,
}

const WRITER_CAPACITY: usize = 1_024;

impl ClientWriter {
    fn new() -> Self {
        Self {
            pending: std::sync::Arc::new(Mutex::new(VecDeque::new())),
            available: std::sync::Arc::new(Notify::new()),
        }
    }

    fn enqueue(&self, frame: Envelope) {
        {
            let mut pending = self.pending.lock().expect("writer queue poisoned");
            if pending.len() >= WRITER_CAPACITY {
                return;
            }
            pending.push_back(frame);
        }
        self.available.notify_one();
    }

    async fn recv(&self) -> Option<Envelope> {
        loop {
            {
                let mut pending = self.pending.lock().expect("writer queue poisoned");
                if let Some(frame) = pending.pop_front() {
                    return Some(frame);
                }
            }
            self.available.notified().await;
        }
    }
}

struct ClientReg {
    id: u64,
    tx: ClientWriter,
    attached: BTreeSet<String>,
    close: std::sync::Arc<Notify>,
}

#[derive(Default)]
struct State {
    sessions: Vec<SessionRecord>,
    clients: Vec<ClientReg>,
    received: Vec<Envelope>,
    next_client: u64,
    next_turn: u64,
    next_session: u64,
    shutdown: bool,
    uploads: std::collections::HashMap<String, Upload>,
    next_upload: u64,
}

struct Inner {
    scenario: Scenario,
    state: Mutex<State>,
    shutdown: watch::Sender<bool>,
    started: Instant,
}

/// A scriptable Amaretto daemon on one Unix socket.
///
/// The daemon serves until [`FakeDaemon::shutdown`], a
/// `daemon.shutdown` request, or drop. Dropping removes the
/// socket file.
pub struct FakeDaemon {
    socket_path: PathBuf,
    socket_inode: Option<u64>,
    inner: std::sync::Arc<Inner>,
    accept_task: Mutex<Option<JoinHandle<()>>>,
}

impl std::fmt::Debug for FakeDaemon {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FakeDaemon")
            .field("socket_path", &self.socket_path)
            .finish_non_exhaustive()
    }
}

impl FakeDaemon {
    /// Binds `socket_path` and serves `scenario` there.
    ///
    /// Parent directories are created and a stale socket file at
    /// the path is removed first.
    ///
    /// # Errors
    ///
    /// Returns [`FakeError::NoParent`] if `socket_path` has no parent
    /// component, and [`FakeError::Bind`] if the parent directories cannot
    /// be created, a live daemon already owns the path, or the socket
    /// cannot be bound.
    pub async fn bind(
        socket_path: impl AsRef<Path>,
        scenario: Scenario,
    ) -> Result<Self, FakeError> {
        let socket_path = socket_path.as_ref().to_path_buf();
        let parent = socket_path
            .parent()
            .ok_or_else(|| FakeError::NoParent(socket_path.clone()))?;
        if !parent.as_os_str().is_empty() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|source| FakeError::Bind {
                    path: socket_path.clone(),
                    source,
                })?;
        }
        if let Ok(metadata) = tokio::fs::metadata(&socket_path).await {
            use std::os::unix::fs::FileTypeExt as _;
            if !metadata.file_type().is_socket() {
                return Err(FakeError::Bind {
                    path: socket_path.clone(),
                    source: std::io::Error::new(
                        std::io::ErrorKind::AddrInUse,
                        "socket path is not a socket",
                    ),
                });
            }
            if UnixStream::connect(&socket_path).await.is_ok() {
                return Err(FakeError::Bind {
                    path: socket_path.clone(),
                    source: std::io::Error::new(
                        std::io::ErrorKind::AddrInUse,
                        "a live daemon owns this socket path",
                    ),
                });
            }
            drop(tokio::fs::remove_file(&socket_path).await);
        }
        let listener = UnixListener::bind(&socket_path).map_err(|source| FakeError::Bind {
            path: socket_path.clone(),
            source,
        })?;
        let socket_inode = {
            use std::os::unix::fs::MetadataExt as _;
            std::fs::metadata(&socket_path).ok().map(|m| m.ino())
        };

        let records: Vec<SessionRecord> = scenario.sessions.iter().map(session_record).collect();
        let inner = std::sync::Arc::new(Inner {
            scenario,
            state: Mutex::new(State {
                sessions: records,
                ..State::default()
            }),
            shutdown: watch::Sender::new(false),
            started: Instant::now(),
        });
        let accept_inner = inner.clone();
        let accept_task = tokio::spawn(async move {
            accept_loop(listener, accept_inner).await;
        });
        Ok(Self {
            socket_path,
            socket_inode,
            inner,
            accept_task: Mutex::new(Some(accept_task)),
        })
    }

    /// Binds a fresh socket under the system temp directory.
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`FakeDaemon::bind`].
    pub async fn start(scenario: Scenario) -> Result<Self, FakeError> {
        let n = TEMP_COUNTER.fetch_add(1, Ordering::SeqCst);
        let path =
            std::env::temp_dir().join(format!("fake-amaretto-{}-{n}.sock", std::process::id()));
        Self::bind(path, scenario).await
    }

    /// Binds a fresh socket with the default (empty) scenario.
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`FakeDaemon::bind`].
    pub async fn start_default() -> Result<Self, FakeError> {
        Self::start(Scenario::default()).await
    }

    /// The socket clients should dial.
    #[must_use]
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Every frame any client has sent, in arrival order.
    #[must_use]
    pub fn received_frames(&self) -> Vec<Envelope> {
        self.lock().received.clone()
    }

    /// Received frames of one wire type, in arrival order.
    #[must_use]
    pub fn received_of_type(&self, wire_type: &str) -> Vec<Envelope> {
        self.lock()
            .received
            .iter()
            .filter(|frame| frame.t == wire_type)
            .cloned()
            .collect()
    }

    /// Drops the received-frame log.
    pub fn clear_received(&self) {
        self.lock().received.clear();
    }

    /// Resolves when the daemon was asked to shut down, by
    /// `daemon.shutdown`, [`FakeDaemon::request_shutdown`], or
    /// [`FakeDaemon::shutdown`].
    pub async fn wait_shutdown(&self) {
        let mut receiver = self.inner.shutdown.subscribe();
        loop {
            if *receiver.borrow() {
                return;
            }
            if receiver.changed().await.is_err() || *receiver.borrow() {
                return;
            }
        }
    }

    /// Asks the accept loop to stop. Client connections are left
    /// to finish their current frame; call [`FakeDaemon::shutdown`]
    /// for an immediate stop.
    pub fn request_shutdown(&self) {
        signal_shutdown(&self.inner);
    }

    /// Stops accepting, drops every client sender, and removes
    /// the socket file.
    ///
    /// # Panics
    ///
    /// Panics if the accept task lock is poisoned.
    pub async fn shutdown(&self) {
        self.request_shutdown();
        if let Some(task) = self
            .accept_task
            .lock()
            .expect("accept task lock poisoned")
            .take()
        {
            task.abort();
        }
        self.remove_owned_socket();
    }

    /// Sends one envelope to every connected client.
    pub fn broadcast(&self, frame: &Envelope) {
        let senders = {
            let state = self.lock();
            state
                .clients
                .iter()
                .map(|c| c.tx.clone())
                .collect::<Vec<_>>()
        };
        for tx in &senders {
            enqueue(tx, frame.clone());
        }
    }

    /// Sends one envelope to clients attached to `sid`.
    ///
    /// Clients that have not attached (or attached elsewhere)
    /// receive nothing, so tests asserting delivery should attach
    /// first.
    pub fn notify_session(&self, sid: &str, frame: &Envelope) {
        notify_attached(&self.lock(), sid, frame);
    }

    /// Enqueues an `event` notification for clients attached to
    /// `sid`. The event is delivered as given; use
    /// [`FakeDaemon::append_event`] to also commit it to the log.
    pub fn broadcast_event(&self, sid: &str, event: &Event) {
        let mut guard = self.lock();
        if let Some(record) = find_session(&mut guard, sid) {
            live_on_event(&mut record.live, event);
        }
        notify_attached(
            &guard,
            sid,
            &Envelope::notify(
                amaretto_proto::client::EVENT,
                Some(sid.to_owned()),
                body_value(EventNotif {
                    event: event.clone(),
                }),
            ),
        );
    }

    /// Enqueues a `live` notification for clients attached to `sid`.
    pub fn broadcast_live(&self, sid: &str, live: &LiveFrame) {
        let mut guard = self.lock();
        if let Some(record) = find_session(&mut guard, sid) {
            amaretto_proto::live::fold(&mut record.live, live);
        }
        notify_attached(
            &guard,
            sid,
            &Envelope::notify(
                amaretto_proto::client::LIVE,
                Some(sid.to_owned()),
                body_value(LiveNotif { live: live.clone() }),
            ),
        );
    }

    /// The folded live state for `sid`, as an attach snapshot
    /// would carry it right now, when the session exists.
    pub fn live_state(&self, sid: &str) -> Option<LiveState> {
        let state = self.lock();
        state
            .sessions
            .iter()
            .find(|record| record.meta.id == sid)
            .map(|record| record.live.clone())
    }

    /// Enqueues a `prompt` notification for clients attached to `sid`.
    pub fn broadcast_prompt(&self, sid: &str, prompt: &amaretto_proto::client::Prompt) {
        self.notify_session(
            sid,
            &Envelope::notify(
                amaretto_proto::client::PROMPT,
                Some(sid.to_owned()),
                body_value(PromptNotif {
                    prompt: prompt.clone(),
                    sid: None,
                    via_parent: None,
                }),
            ),
        );
    }

    /// Enqueues a `prompt.resolved` notification for clients
    /// attached to `sid`.
    pub fn broadcast_prompt_resolved(&self, sid: &str, prompt_id: &str, choice: &str) {
        self.notify_session(
            sid,
            &Envelope::notify(
                amaretto_proto::client::PROMPT_RESOLVED,
                Some(sid.to_owned()),
                body_value(PromptResolvedNotif {
                    prompt_id: prompt_id.to_owned(),
                    choice: choice.to_owned(),
                }),
            ),
        );
    }

    /// Enqueues a `state` notification for clients attached to `sid`
    /// and stores it as the session state.
    pub fn broadcast_state(&self, sid: &str, state: SessionState) {
        {
            let mut guard = self.lock();
            if let Some(record) = find_session(&mut guard, sid) {
                record.state = state;
            }
        }
        self.notify_session(
            sid,
            &Envelope::notify(
                amaretto_proto::client::STATE,
                Some(sid.to_owned()),
                body_value(StateNotif { state }),
            ),
        );
    }

    /// Enqueues a `status` notification for clients attached to
    /// `sid` and stores it as the session status.
    pub fn broadcast_status(&self, sid: &str, status: Status) {
        {
            let mut guard = self.lock();
            if let Some(record) = find_session(&mut guard, sid) {
                record.status = Some(status.clone());
            }
        }
        self.notify_session(
            sid,
            &Envelope::notify(
                amaretto_proto::client::STATUS,
                Some(sid.to_owned()),
                body_value(StatusNotif { status }),
            ),
        );
    }

    /// Enqueues a `commands` notification for clients attached to
    /// `sid` and stores it as the session command list.
    pub fn broadcast_commands(&self, sid: &str, commands: Vec<CommandInfo>) {
        {
            let mut guard = self.lock();
            if let Some(record) = find_session(&mut guard, sid) {
                record.commands.clone_from(&commands);
            }
        }
        self.notify_session(
            sid,
            &Envelope::notify(
                amaretto_proto::client::COMMANDS,
                Some(sid.to_owned()),
                body_value(CommandsNotif { commands }),
            ),
        );
    }

    /// Enqueues a `notice` notification for clients attached to `sid`.
    pub fn broadcast_notice(&self, sid: &str, level: NoticeLevel, text: &str) {
        self.notify_session(
            sid,
            &Envelope::notify(
                amaretto_proto::client::NOTICE,
                Some(sid.to_owned()),
                body_value(NoticeNotif {
                    level,
                    text: text.to_owned(),
                }),
            ),
        );
    }

    /// Enqueues a `view` notification for clients attached to `sid`.
    pub fn broadcast_view(&self, sid: &str, view: &ViewFrame) {
        self.notify_session(
            sid,
            &Envelope::notify(
                amaretto_proto::client::VIEW,
                Some(sid.to_owned()),
                body_value(view.clone()),
            ),
        );
    }

    /// Enqueues a `session.switch` notification for clients
    /// attached to the frame's `from_sid`.
    pub fn broadcast_session_switch(&self, frame: &SessionSwitchFrame) {
        self.notify_session(
            &frame.from_sid.clone(),
            &Envelope::notify(
                amaretto_proto::client::SESSION_SWITCH,
                Some(frame.from_sid.clone()),
                body_value(frame.clone()),
            ),
        );
    }

    /// Drops every connected client socket while keeping the
    /// listener alive, so a client can reconnect to the same
    /// daemon instance. Attached registrations are forgotten;
    /// session logs and live state survive for the next attach.
    pub fn drop_client_connections(&self) {
        let closes: Vec<std::sync::Arc<Notify>> = {
            let mut state = self.lock();
            let closes = state.clients.iter().map(|c| c.close.clone()).collect();
            state.clients.clear();
            closes
        };
        for close in closes {
            close.notify_one();
        }
    }

    /// Sends one daemon error reply frame with `request_id` to
    /// clients attached to `sid`, as if their request was refused.
    pub fn send_error_reply(&self, sid: &str, request_id: u64, code: ErrorCode, message: &str) {
        self.notify_session(sid, &err_reply(request_id, code, message));
    }
    /// Commits one event to a session log (assigning the next seq
    /// and a deterministic timestamp, folding it into live state)
    /// and broadcasts it to attached clients. Returns the
    /// committed event, or `None` when the session does not exist.
    pub fn append_event(&self, sid: &str, kind: &str, payload: Value) -> Option<Event> {
        let event = {
            let mut guard = self.lock();
            let record = find_session(&mut guard, sid)?;
            commit_event(record, kind.to_owned(), payload)
        };
        self.broadcast_event(sid, &event);
        Some(event)
    }

    /// Adds a session to the running daemon, as a parent's spawn does. Nothing
    /// is broadcast; a caller that needs the adapter to notice it pairs this
    /// with an event on the parent.
    pub fn add_session(&self, session: &SessionScenario) {
        self.lock().sessions.push(session_record(session));
    }

    /// Switches whether queue requests for `sid` answer with the
    /// daemon's core-starting refusal, for tests that let a core
    /// finish starting mid-run.
    pub fn set_queue_core_starting(&self, sid: &str, starting: bool) {
        let mut state = self.lock();
        if let Some(record) = find_session(&mut state, sid) {
            record.queue_core_starting = starting;
        }
    }

    /// Sets the pending prompt of a session and broadcasts it.
    /// `session.respond` accepts only the first valid answer.
    pub fn set_prompt(&self, sid: &str, prompt: &amaretto_proto::client::Prompt) {
        {
            let mut guard = self.lock();
            if let Some(record) = find_session(&mut guard, sid) {
                record.state.turn = match prompt.kind {
                    amaretto_proto::client::PromptKind::Question => TurnState::AwaitingAnswer,
                    amaretto_proto::client::PromptKind::Approval => TurnState::AwaitingApproval,
                };
                record.prompt = Some(prompt.clone());
            }
        }
        self.broadcast_prompt(sid, prompt);
    }

    fn remove_owned_socket(&self) {
        use std::os::unix::fs::MetadataExt as _;
        let owned = self.socket_inode.is_some_and(|inode| {
            std::fs::metadata(&self.socket_path).is_ok_and(|m| m.ino() == inode)
        });
        if owned {
            drop(std::fs::remove_file(&self.socket_path));
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.inner
            .state
            .lock()
            .expect("fake daemon state lock poisoned")
    }
}

impl Drop for FakeDaemon {
    fn drop(&mut self) {
        signal_shutdown(&self.inner);
        if let Some(task) = self
            .accept_task
            .lock()
            .expect("accept task lock poisoned during drop")
            .take()
        {
            task.abort();
        }
        self.remove_owned_socket();
    }
}

fn signal_shutdown(inner: &Inner) {
    let closes: Vec<std::sync::Arc<Notify>> = {
        let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
        state.shutdown = true;
        let closes = state.clients.iter().map(|c| c.close.clone()).collect();
        state.clients.clear();
        closes
    };
    let _ = inner.shutdown.send(true);
    for close in closes {
        close.notify_one();
    }
}

fn find_session<'a>(state: &'a mut State, sid: &str) -> Option<&'a mut SessionRecord> {
    state.sessions.iter_mut().find(|s| s.meta.id == sid)
}

fn body_value<T: Serialize>(body: T) -> Value {
    serde_json::to_value(body).expect("proto frame bodies are plain data and must serialise")
}

fn commit_event(record: &mut SessionRecord, kind: String, payload: Value) -> Event {
    let seq = record.meta.last_seq + 1;
    let event = Event {
        seq,
        ts: deterministic_ts(seq),
        kind,
        payload,
    };
    live_on_event(&mut record.live, &event);
    record.meta.last_seq = seq;
    record.events.push(event.clone());
    event
}

fn err_reply(id: u64, code: ErrorCode, message: &str) -> Envelope {
    Envelope::reply_err(id, code.as_str(), message)
}

fn bad_request(id: u64, message: &str) -> Envelope {
    err_reply(id, ErrorCode::BadRequest, message)
}

fn not_found(id: u64, sid: &str) -> Envelope {
    err_reply(
        id,
        ErrorCode::NotFound,
        &format!("session not found: {sid}"),
    )
}

async fn accept_loop(listener: UnixListener, inner: std::sync::Arc<Inner>) {
    let mut shutdown_rx = inner.shutdown.subscribe();
    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => break,
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else { break };
                let conn_inner = inner.clone();
                tokio::spawn(async move {
                    handle_connection(stream, conn_inner).await;
                });
            }
        }
    }
}

async fn handle_connection(stream: UnixStream, inner: std::sync::Arc<Inner>) {
    let (mut reader, mut writer) = split(stream);
    let tx = ClientWriter::new();
    let writer_queue = tx.clone();
    let writer_task = tokio::spawn(async move {
        while let Some(frame) = writer_queue.recv().await {
            if write_frame(&mut writer, &frame).await.is_err() {
                break;
            }
        }
    });

    let (client_id, close) = {
        let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
        state.next_client += 1;
        let id = state.next_client;
        let close = std::sync::Arc::new(Notify::new());
        state.clients.push(ClientReg {
            id,
            tx: tx.clone(),
            attached: BTreeSet::new(),
            close: close.clone(),
        });
        (id, close)
    };

    let cleanup = |inner: &std::sync::Arc<Inner>| {
        let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
        state.clients.retain(|c| c.id != client_id);
    };

    // Handshake: the first frame must be hello with protocol 1,
    // mirroring the real daemon.
    let Ok(Some(first)) = read_frame(&mut reader).await else {
        cleanup(&inner);
        writer_task.abort();
        return;
    };
    {
        let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
        push_received_frame(&mut state.received, first.clone());
    }
    let hello_id = first.id.unwrap_or(0);
    if first.t != amaretto_proto::client::HELLO {
        enqueue(&tx, bad_request(hello_id, "first frame must be hello"));
        tokio::time::sleep(Duration::from_millis(10)).await;
        cleanup(&inner);
        writer_task.abort();
        return;
    }
    let hello: HelloReq = serde_json::from_value(first.body.clone()).unwrap_or(HelloReq {
        protocol: 0,
        client: String::new(),
    });
    if hello.protocol != amaretto_proto::PROTOCOL_VERSION {
        enqueue(
            &tx,
            err_reply(
                hello_id,
                ErrorCode::ProtocolMismatch,
                &format!(
                    "protocol mismatch: client {}, daemon {}",
                    hello.protocol,
                    amaretto_proto::PROTOCOL_VERSION
                ),
            ),
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
        cleanup(&inner);
        writer_task.abort();
        return;
    }
    enqueue(
        &tx,
        Envelope::reply_ok(
            hello_id,
            body_value(HelloRes {
                protocol: amaretto_proto::PROTOCOL_VERSION,
                daemon: inner.scenario.daemon.clone(),
            }),
        ),
    );

    loop {
        let frame = tokio::select! {
            biased;
            _ = close.notified() => break,
            read = read_frame(&mut reader) => match read {
                Ok(Some(frame)) => frame,
                _ => break,
            },
        };
        {
            let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
            push_received_frame(&mut state.received, frame.clone());
        }
        if inner
            .state
            .lock()
            .expect("fake daemon state lock poisoned")
            .shutdown
        {
            break;
        }
        let stop = dispatch(&inner, client_id, &tx, frame).await;
        if stop {
            break;
        }
    }
    cleanup(&inner);
    writer_task.abort();
}

/// Handles one post-handshake frame. Returns true when the
/// connection should close after this frame.
async fn dispatch(
    inner: &std::sync::Arc<Inner>,
    client_id: u64,
    tx: &ClientWriter,
    frame: Envelope,
) -> bool {
    let req_id = frame.id.unwrap_or(0);
    match frame.t.as_str() {
        amaretto_proto::client::CATALOG_AGENTS_LIST
        | amaretto_proto::client::CATALOG_MCP_LIST => {
            enqueue(tx, handle_catalog(inner, req_id, &frame.t, &frame.body));
            false
        }
        amaretto_proto::client::SESSION_LIST => {
            enqueue(tx, handle_list(inner, req_id, &frame.body));
            false
        }
        amaretto_proto::client::SESSION_CREATE => {
            enqueue(tx, handle_create(inner, req_id, &frame.body));
            false
        }
        SESSION_FORK => {
            enqueue(tx, handle_fork(inner, req_id, &frame.body));
            false
        }
        amaretto_proto::client::DAEMON_STATUS => {
            enqueue(tx, handle_status(inner, req_id));
            false
        }
        amaretto_proto::client::DAEMON_SHUTDOWN => {
            enqueue(tx, Envelope::reply_ok(req_id, body_value(EmptyBody {})));
            tokio::time::sleep(Duration::from_millis(10)).await;
            signal_shutdown(inner);
            true
        }
        BLOB_BEGIN | BLOB_APPEND | BLOB_COMMIT | BLOB_ABORT => {
            enqueue(tx, handle_blob(inner, client_id, req_id, &frame));
            false
        }
        amaretto_proto::client::SESSION_ATTACH
        | amaretto_proto::client::SESSION_HISTORY
        | amaretto_proto::client::SESSION_DETACH
        | amaretto_proto::client::SESSION_RELEASE
        | amaretto_proto::client::SESSION_INPUT
        | amaretto_proto::client::SESSION_STEER
        | amaretto_proto::client::SESSION_COMMAND
        | amaretto_proto::client::SESSION_RESPOND
        | amaretto_proto::client::SESSION_INTERRUPT
        // --- ws-adapt-catalog section: catalog surfaces. ---
        | amaretto_proto::client::SESSION_AGENTS_LIST
        | amaretto_proto::client::SESSION_AGENT_SET
        | amaretto_proto::client::SESSION_MODEL_SET
        | amaretto_proto::client::SESSION_MCP_LIST
        | amaretto_proto::client::SESSION_GOAL_GET
        | amaretto_proto::client::SESSION_GOAL_SET
        | amaretto_proto::client::SESSION_GOAL_PAUSE
        | amaretto_proto::client::SESSION_GOAL_RESUME
        | amaretto_proto::client::SESSION_GOAL_CLEAR
        | amaretto_proto::client::SESSION_QUEUE_LIST
        | amaretto_proto::client::SESSION_QUEUE_CANCEL
        | amaretto_proto::client::SESSION_QUEUE_UPDATE
        | amaretto_proto::client::SESSION_FILES_SEARCH
        | amaretto_proto::client::SESSION_USAGE
        | amaretto_proto::client::SESSION_DIFF
        | amaretto_proto::client::SESSION_CHECKPOINTS_LIST
        | amaretto_proto::client::SESSION_CHECKPOINT_REWIND
        | amaretto_proto::client::SESSION_JOBS_LIST
        | amaretto_proto::client::SESSION_JOBS_OUTPUT
        | amaretto_proto::client::SESSION_JOBS_KILL
        | amaretto_proto::client::SESSION_JOBS_DETACH
        | amaretto_proto::client::SESSION_SHELL_RUN
        | amaretto_proto::client::SESSION_SHELL_KILL
        | amaretto_proto::client::SESSION_RENAME
        | amaretto_proto::client::SESSION_ARCHIVE
        | amaretto_proto::client::SESSION_UNARCHIVE
        | amaretto_proto::client::SESSION_DELETE => {
            handle_session_frame(inner, client_id, tx, req_id, &frame).await;
            false
        }
        other => {
            if frame.id.is_some() {
                enqueue(tx, err_reply(
                    req_id,
                    ErrorCode::UnknownType,
                    &format!("unknown frame type {other:?}"),
                ));
            }
            false
        }
    }
}

/// Sniffs a committed upload the way the real daemon does for the
/// common formats: magic bytes win over the declared type for the
/// allow-listed media, else the declared type is kept. Image
/// dimensions are read for PNG and GIF, the formats tests script.
fn sniff_upload(bytes: &[u8], declared: &str) -> (String, Option<ImageInfo>) {
    if bytes.starts_with(&[0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a]) {
        let image = (bytes.len() >= 24).then(|| {
            let width = u32::from_be_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]);
            let height = u32::from_be_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]);
            ImageInfo { width, height }
        });
        return ("image/png".to_owned(), image);
    }
    if bytes.starts_with(&[0xff, 0xd8, 0xff]) {
        return ("image/jpeg".to_owned(), None);
    }
    if bytes.starts_with(b"GIF8") {
        let image = (bytes.len() >= 10).then(|| {
            let width = u16::from_le_bytes([bytes[6], bytes[7]]);
            let height = u16::from_le_bytes([bytes[8], bytes[9]]);
            ImageInfo {
                width: u32::from(width),
                height: u32::from(height),
            }
        });
        return ("image/gif".to_owned(), image);
    }
    if bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return ("image/webp".to_owned(), None);
    }
    if bytes.starts_with(b"%PDF-") {
        return ("application/pdf".to_owned(), None);
    }
    (declared.to_owned(), None)
}

/// One blob upload frame: begin, append, commit or abort, with the
/// real daemon's caps (32 MiB total, 4 MiB per chunk, in-order
/// offsets, per-connection ownership). Committed handles are
/// deterministic content hashes.
fn handle_blob(inner: &Inner, client_id: u64, req_id: u64, frame: &Envelope) -> Envelope {
    use base64::Engine as _;
    let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
    match frame.t.as_str() {
        BLOB_BEGIN => {
            let req: BlobBeginReq = match serde_json::from_value(frame.body.clone()) {
                Ok(req) => req,
                Err(err) => return bad_request(req_id, &format!("bad blob.begin body: {err}")),
            };
            if req.size > UPLOAD_MAX_BYTES {
                return err_reply(
                    req_id,
                    ErrorCode::TooLarge,
                    &format!("upload is {} bytes (limit {UPLOAD_MAX_BYTES})", req.size),
                );
            }
            state.next_upload += 1;
            let upload_id = format!("u-{:016x}", state.next_upload);
            state.uploads.insert(
                upload_id.clone(),
                Upload {
                    client_id,
                    size: req.size,
                    media_type: req.media_type,
                    received: Vec::new(),
                },
            );
            Envelope::reply_ok(req_id, body_value(BlobBeginRes { upload_id }))
        }
        BLOB_APPEND => {
            let req: BlobAppendReq = match serde_json::from_value(frame.body.clone()) {
                Ok(req) => req,
                Err(err) => return bad_request(req_id, &format!("bad blob.append body: {err}")),
            };
            let chunk = match base64::prelude::BASE64_STANDARD.decode(&req.data) {
                Ok(chunk) => chunk,
                Err(err) => {
                    return bad_request(req_id, &format!("invalid base64 chunk: {err}"));
                }
            };
            if chunk.len() > UPLOAD_CHUNK_MAX {
                return err_reply(
                    req_id,
                    ErrorCode::TooLarge,
                    &format!("chunk is {} bytes (limit {UPLOAD_CHUNK_MAX})", chunk.len()),
                );
            }
            let Some(upload) = state.uploads.get_mut(&req.upload_id) else {
                return err_reply(
                    req_id,
                    ErrorCode::NotFound,
                    &format!("upload not found: {}", req.upload_id),
                );
            };
            if upload.client_id != client_id {
                return err_reply(
                    req_id,
                    ErrorCode::NotFound,
                    &format!("upload not found: {}", req.upload_id),
                );
            }
            if req.offset != upload.received.len() as u64 {
                return bad_request(
                    req_id,
                    &format!(
                        "out-of-order chunk: offset {}, expected {}",
                        req.offset,
                        upload.received.len()
                    ),
                );
            }
            if upload.received.len() as u64 + chunk.len() as u64 > upload.size {
                return err_reply(
                    req_id,
                    ErrorCode::TooLarge,
                    "chunk would exceed the declared upload size",
                );
            }
            upload.received.extend_from_slice(&chunk);
            let received = upload.received.len() as u64;
            Envelope::reply_ok(req_id, body_value(BlobAppendRes { received }))
        }
        BLOB_COMMIT => {
            let req: BlobCommitReq = match serde_json::from_value(frame.body.clone()) {
                Ok(req) => req,
                Err(err) => return bad_request(req_id, &format!("bad blob.commit body: {err}")),
            };
            let Some(upload) = state.uploads.get(&req.upload_id) else {
                return err_reply(
                    req_id,
                    ErrorCode::NotFound,
                    &format!("upload not found: {}", req.upload_id),
                );
            };
            if upload.client_id != client_id {
                return err_reply(
                    req_id,
                    ErrorCode::NotFound,
                    &format!("upload not found: {}", req.upload_id),
                );
            }
            if upload.received.len() as u64 != upload.size {
                return bad_request(
                    req_id,
                    &format!(
                        "upload incomplete: {} of {} bytes",
                        upload.received.len(),
                        upload.size
                    ),
                );
            }
            let upload = state
                .uploads
                .remove(&req.upload_id)
                .expect("upload was present");
            let (media_type, image) = sniff_upload(&upload.received, &upload.media_type);
            let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
            for byte in &upload.received {
                hash ^= u64::from(*byte);
                hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
            }
            let size = i64::try_from(upload.received.len()).unwrap_or(i64::MAX);
            Envelope::reply_ok(
                req_id,
                body_value(BlobCommitRes {
                    handle: format!("b-{hash:016x}"),
                    size,
                    media_type,
                    image,
                }),
            )
        }
        _ => {
            let req: BlobAbortReq = match serde_json::from_value(frame.body.clone()) {
                Ok(req) => req,
                Err(err) => return bad_request(req_id, &format!("bad blob.abort body: {err}")),
            };
            let owned = state
                .uploads
                .get(&req.upload_id)
                .is_some_and(|upload| upload.client_id == client_id);
            if owned {
                state.uploads.remove(&req.upload_id);
                Envelope::reply_ok(req_id, body_value(EmptyBody {}))
            } else {
                err_reply(
                    req_id,
                    ErrorCode::NotFound,
                    &format!("upload not found: {}", req.upload_id),
                )
            }
        }
    }
}

fn handle_list(inner: &Inner, req_id: u64, body: &Value) -> Envelope {
    let req: SessionListReq = match serde_json::from_value(body.clone()) {
        Ok(req) => req,
        Err(err) => return bad_request(req_id, &format!("bad session.list body: {err}")),
    };
    let limit = usize::try_from(req.limit.clamp(1, 1000)).unwrap_or(100);
    let state = inner.state.lock().expect("fake daemon state lock poisoned");
    let mut sessions: Vec<SessionMeta> = state
        .sessions
        .iter()
        .map(|s| s.meta.clone())
        .filter(|meta| req.cwd.as_deref().is_none_or(|cwd| meta.cwd == cwd))
        .filter(|meta| {
            req.parent
                .as_deref()
                .is_none_or(|p| meta.parent_id.as_deref() == Some(p))
        })
        .filter(|meta| req.include_children || meta.kind != "subagent")
        .filter(|meta| req.include_archived || meta.archived_at.is_none())
        .collect();
    sessions.sort_by(|a, b| {
        b.updated_at
            .cmp(&a.updated_at)
            .then_with(|| a.id.cmp(&b.id))
    });
    sessions.truncate(limit);
    Envelope::reply_ok(req_id, body_value(SessionListRes { sessions }))
}

fn fresh_meta(state: &mut State, cwd: String, model: String, profile: String) -> SessionMeta {
    state.next_session += 1;
    let id = format!("fake-session-{:04}", state.next_session);
    let mut meta = session_meta(&id);
    meta.cwd = cwd;
    meta.model = model;
    meta.profile = profile;
    meta
}

fn handle_create(inner: &Inner, req_id: u64, body: &Value) -> Envelope {
    let req: SessionCreateReq = match serde_json::from_value(body.clone()) {
        Ok(req) => req,
        Err(err) => return bad_request(req_id, &format!("bad session.create body: {err}")),
    };
    if req.cwd.trim().is_empty() {
        return bad_request(req_id, "cwd is empty");
    }
    let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
    let meta = fresh_meta(
        &mut state,
        req.cwd,
        req.model.unwrap_or_else(|| "fake/test-model".to_owned()),
        req.profile.unwrap_or_else(|| "default".to_owned()),
    );
    state.sessions.push(SessionRecord {
        meta: meta.clone(),
        events: Vec::new(),
        live: LiveState::default(),
        prompt: None,
        state: SessionState {
            core: CorePresence::Ready,
            turn: TurnState::Idle,
            compacting: false,
        },
        status: None,
        commands: Vec::new(),
        active_turn: None,
        agents: Vec::new(),
        pending_agent: None,
        pending_model: None,
        mcp_servers: Vec::new(),
        goal: SessionGoalRes {
            text: None,
            state: ProtoGoalState::None,
            strikes: 0,
            max_strikes: 3,
        },
        goal_mounted: true,
        mcp_mounted: true,
        queue: Vec::new(),
        queue_times_out: false,
        queue_core_starting: false,
        files: Vec::new(),
        diff: None,
        checkpoints: Vec::new(),
        jobs: Vec::new(),
        job_outputs: std::collections::HashMap::new(),
        rewind_conflicts: Vec::new(),
        rewind_forked_conflicts: Vec::new(),
        session_agents_not_found: false,
        session_mcp_not_found: false,
        fork_attach_refused: false,
    });
    Envelope::reply_ok(req_id, body_value(SessionCreateRes { session: meta }))
}

fn handle_fork(inner: &Inner, req_id: u64, body: &Value) -> Envelope {
    let req: SessionForkReq = match serde_json::from_value(body.clone()) {
        Ok(req) => req,
        Err(err) => return bad_request(req_id, &format!("bad session.fork body: {err}")),
    };
    let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(src_index) = state.sessions.iter().position(|s| s.meta.id == req.sid) else {
        return not_found(req_id, &req.sid);
    };
    let boundaries: Vec<i64> = {
        let src = &state.sessions[src_index];
        src.events
            .iter()
            .filter(|e| e.kind == amaretto_proto::events::TURN_ENDED)
            .map(|e| e.seq)
            .collect()
    };
    let at_seq = match req.at_seq {
        Some(0) => 0,
        Some(seq) if boundaries.contains(&seq) => seq,
        Some(seq) => {
            return bad_request(
                req_id,
                &format!("fork point must be a turn boundary (seq {seq})"),
            );
        }
        None => boundaries.last().copied().unwrap_or(0),
    };
    let (
        events,
        src_cwd,
        src_model,
        src_profile,
        src_title,
        src_parent,
        src_kind,
        state_of_src,
        status,
        commands,
        src_agents,
        src_mcp_servers,
        src_files,
    ) = {
        let src = &state.sessions[src_index];
        (
            src.events
                .iter()
                .filter(|e| e.seq <= at_seq)
                .cloned()
                .collect::<Vec<Event>>(),
            src.meta.cwd.clone(),
            src.meta.model.clone(),
            src.meta.profile.clone(),
            src.meta.title.clone(),
            src.meta.parent_id.clone(),
            src.meta.kind.clone(),
            src.state,
            src.status.clone(),
            src.commands.clone(),
            src.agents.clone(),
            src.mcp_servers.clone(),
            src.files.clone(),
        )
    };
    let fork_refused = state.sessions[src_index].fork_attach_refused;
    let mut meta = fresh_meta(&mut state, src_cwd, src_model, src_profile);
    if fork_refused {
        // Born archived: attaching this fork refuses busy.
        meta.archived_at = Some(crate::scenario::FAKE_TS.to_owned());
    }
    meta.last_seq = at_seq;
    meta.title = Some(format!(
        "fork of {}",
        src_title.as_deref().unwrap_or(&req.sid)
    ));
    meta.parent_id = src_parent;
    meta.kind = src_kind;
    meta.forked_from = Some(ForkedFrom {
        sid: req.sid.clone(),
        seq: at_seq,
    });
    state.sessions.push(SessionRecord {
        meta: meta.clone(),
        events,
        live: LiveState::default(),
        prompt: None,
        state: SessionState {
            core: state_of_src.core,
            // A fork carries no turn and no prompt, so every
            // non-idle source state (running, awaiting, waiting)
            // normalises to idle; awaiting-anything with no prompt
            // would refuse delete/archive forever.
            turn: TurnState::Idle,
            compacting: false,
        },
        status,
        commands,
        active_turn: None,
        agents: src_agents,
        pending_agent: None,
        pending_model: None,
        mcp_servers: src_mcp_servers,
        goal: SessionGoalRes {
            text: None,
            state: ProtoGoalState::None,
            strikes: 0,
            max_strikes: 3,
        },
        goal_mounted: true,
        mcp_mounted: true,
        queue: Vec::new(),
        queue_times_out: false,
        queue_core_starting: false,
        files: src_files,
        diff: None,
        checkpoints: Vec::new(),
        jobs: Vec::new(),
        job_outputs: std::collections::HashMap::new(),
        rewind_conflicts: Vec::new(),
        rewind_forked_conflicts: Vec::new(),
        session_agents_not_found: false,
        session_mcp_not_found: false,
        fork_attach_refused: false,
    });
    Envelope::reply_ok(req_id, body_value(SessionForkRes { session: meta }))
}

fn handle_status(inner: &Inner, req_id: u64) -> Envelope {
    let state = inner.state.lock().expect("fake daemon state lock poisoned");
    let active_cores = state
        .sessions
        .iter()
        .filter(|s| s.state.core == CorePresence::Ready)
        .count();
    Envelope::reply_ok(
        req_id,
        body_value(DaemonStatusRes {
            pid: i64::from(std::process::id()),
            version: inner.scenario.daemon.clone(),
            uptime_s: inner.started.elapsed().as_secs(),
            clients: u64::try_from(state.clients.len()).unwrap_or(0),
            active_cores: u64::try_from(active_cores).unwrap_or(0),
            config_error: None,
            providers: inner.scenario.providers.clone(),
            uploads_in_flight: state.uploads.len() as u64,
            session_procs_running: state
                .sessions
                .iter()
                .flat_map(|s| s.jobs.iter())
                .filter(|j| j.state == JobState::Running)
                .count() as u64,
            children_running: state
                .sessions
                .iter()
                .filter(|s| s.meta.parent_id.is_some() && s.state.turn == TurnState::Running)
                .count() as u64,
            models: inner.scenario.models.clone(),
        }),
    )
}

fn senders_attached(state: &State, sid: &str) -> Vec<ClientWriter> {
    state
        .clients
        .iter()
        .filter(|c| c.attached.contains(sid))
        .map(|c| c.tx.clone())
        .collect()
}

/// Queues one frame for a client's single writer task.
fn enqueue(tx: &ClientWriter, frame: Envelope) {
    tx.enqueue(frame);
}

fn broadcast_to(senders: &[ClientWriter], frame: &Envelope) {
    for tx in senders {
        enqueue(tx, frame.clone());
    }
}

/// Queues one frame for every client attached to `sid`. The caller holds the
/// state lock, so the frame and the state change it reports stay in step, as
/// they do in the real daemon's session actor.
fn notify_attached(state: &State, sid: &str, frame: &Envelope) {
    for client in state.clients.iter().filter(|c| c.attached.contains(sid)) {
        enqueue(&client.tx, frame.clone());
    }
}

fn state_notif(sid: &str, state_value: SessionState) -> Envelope {
    Envelope::notify(
        amaretto_proto::client::STATE,
        Some(sid.to_owned()),
        body_value(StateNotif { state: state_value }),
    )
}

fn event_notif(sid: &str, event: &Event) -> Envelope {
    Envelope::notify(
        amaretto_proto::client::EVENT,
        Some(sid.to_owned()),
        body_value(EventNotif {
            event: event.clone(),
        }),
    )
}

async fn handle_session_frame(
    inner: &std::sync::Arc<Inner>,
    client_id: u64,
    tx: &ClientWriter,
    req_id: u64,
    frame: &Envelope,
) {
    let Some(sid) = frame.sid.clone() else {
        enqueue(tx, bad_request(req_id, "missing sid"));
        return;
    };
    match frame.t.as_str() {
        amaretto_proto::client::SESSION_ATTACH => {
            handle_attach(inner, client_id, tx, req_id, &sid, &frame.body);
        }
        amaretto_proto::client::SESSION_HISTORY => {
            handle_history(inner, tx, req_id, &sid, &frame.body);
        }
        amaretto_proto::client::SESSION_DETACH => {
            {
                let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
                if let Some(client) = state.clients.iter_mut().find(|c| c.id == client_id) {
                    client.attached.remove(&sid);
                }
            }
            enqueue(tx, Envelope::reply_ok(req_id, body_value(EmptyBody {})));
        }
        amaretto_proto::client::SESSION_RELEASE => {
            let released = {
                let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
                let unused =
                    find_session(&mut state, &sid).is_some_and(|session| session.events.is_empty());
                if unused {
                    if let Some(client) = state.clients.iter_mut().find(|c| c.id == client_id) {
                        client.attached.remove(&sid);
                    }
                }
                unused
            };
            let reply = body_value(amaretto_proto::client::SessionReleaseRes { released });
            enqueue(tx, Envelope::reply_ok(req_id, reply));
        }
        amaretto_proto::client::SESSION_INPUT => {
            let req: SessionInputReq = match serde_json::from_value(frame.body.clone()) {
                Ok(req) => req,
                Err(err) => {
                    enqueue(
                        tx,
                        bad_request(req_id, &format!("bad session.input body: {err}")),
                    );
                    return;
                }
            };
            handle_input(inner, tx, req_id, &sid, &req.text, false);
        }
        amaretto_proto::client::SESSION_STEER => {
            let req: SessionSteerReq = match serde_json::from_value(frame.body.clone()) {
                Ok(req) => req,
                Err(err) => {
                    enqueue(
                        tx,
                        bad_request(req_id, &format!("bad session.steer body: {err}")),
                    );
                    return;
                }
            };
            handle_input(inner, tx, req_id, &sid, &req.text, true);
        }
        amaretto_proto::client::SESSION_COMMAND => {
            let req: SessionCommandReq = match serde_json::from_value(frame.body.clone()) {
                Ok(req) => req,
                Err(err) => {
                    enqueue(
                        tx,
                        bad_request(req_id, &format!("bad session.command body: {err}")),
                    );
                    return;
                }
            };
            handle_command(inner, tx, req_id, &sid, &req.text);
        }
        amaretto_proto::client::SESSION_RESPOND => {
            let req: SessionRespondReq = match serde_json::from_value(frame.body.clone()) {
                Ok(req) => req,
                Err(err) => {
                    enqueue(
                        tx,
                        bad_request(req_id, &format!("bad session.respond body: {err}")),
                    );
                    return;
                }
            };
            handle_respond(inner, tx, req_id, &sid, &req);
        }
        amaretto_proto::client::SESSION_INTERRUPT => {
            handle_interrupt(inner, tx, req_id, &sid);
        }
        // --- ws-adapt-catalog section: catalog surfaces. ---
        amaretto_proto::client::SESSION_AGENTS_LIST => {
            handle_agents_list(inner, tx, req_id, &sid);
        }
        amaretto_proto::client::SESSION_MODEL_SET => {
            let req: amaretto_proto::client::SessionModelSetReq =
                match serde_json::from_value(frame.body.clone()) {
                    Ok(req) => req,
                    Err(err) => {
                        enqueue(
                            tx,
                            bad_request(req_id, &format!("bad session.model.set body: {err}")),
                        );
                        return;
                    }
                };
            handle_model_set(inner, tx, req_id, &sid, &req.model);
        }
        amaretto_proto::client::SESSION_AGENT_SET => {
            let req: SessionAgentSetReq = match serde_json::from_value(frame.body.clone()) {
                Ok(req) => req,
                Err(err) => {
                    enqueue(
                        tx,
                        bad_request(req_id, &format!("bad session.agent.set body: {err}")),
                    );
                    return;
                }
            };
            handle_agent_set(inner, tx, req_id, &sid, &req.name);
        }
        amaretto_proto::client::SESSION_MCP_LIST => {
            handle_mcp_list(inner, tx, req_id, &sid);
        }
        amaretto_proto::client::SESSION_GOAL_GET
        | amaretto_proto::client::SESSION_GOAL_PAUSE
        | amaretto_proto::client::SESSION_GOAL_RESUME
        | amaretto_proto::client::SESSION_GOAL_CLEAR => {
            handle_goal(inner, tx, req_id, &sid, &frame.t, None);
        }
        amaretto_proto::client::SESSION_GOAL_SET => {
            let req: SessionGoalSetReq = match serde_json::from_value(frame.body.clone()) {
                Ok(req) => req,
                Err(err) => {
                    enqueue(
                        tx,
                        bad_request(req_id, &format!("bad session.goal.set body: {err}")),
                    );
                    return;
                }
            };
            handle_goal(inner, tx, req_id, &sid, &frame.t, Some(req.text));
        }
        amaretto_proto::client::SESSION_QUEUE_LIST => {
            handle_queue_list(inner, tx, req_id, &sid);
        }
        amaretto_proto::client::SESSION_QUEUE_CANCEL => {
            let req: SessionQueueCancelReq = match serde_json::from_value(frame.body.clone()) {
                Ok(req) => req,
                Err(err) => {
                    enqueue(
                        tx,
                        bad_request(req_id, &format!("bad session.queue.cancel body: {err}")),
                    );
                    return;
                }
            };
            handle_queue_cancel(inner, tx, req_id, &sid, &req.id);
        }
        amaretto_proto::client::SESSION_QUEUE_UPDATE => {
            let req: SessionQueueUpdateReq = match serde_json::from_value(frame.body.clone()) {
                Ok(req) => req,
                Err(err) => {
                    enqueue(
                        tx,
                        bad_request(req_id, &format!("bad session.queue.update body: {err}")),
                    );
                    return;
                }
            };
            handle_queue_update(inner, tx, req_id, &sid, &req.id, req.delivery);
        }
        amaretto_proto::client::SESSION_FILES_SEARCH => {
            let req: SessionFilesSearchReq = match serde_json::from_value(frame.body.clone()) {
                Ok(req) => req,
                Err(err) => {
                    enqueue(
                        tx,
                        bad_request(req_id, &format!("bad session.files.search body: {err}")),
                    );
                    return;
                }
            };
            handle_files_search(inner, tx, req_id, &sid, &req);
        }
        amaretto_proto::client::SESSION_USAGE => {
            handle_usage(inner, tx, req_id, &sid);
        }
        // Operations section: scripted diff/checkpoint/job/session
        // editing replies, each in its own handler below.
        amaretto_proto::client::SESSION_DIFF => {
            handle_diff(inner, tx, req_id, &sid, &frame.body);
        }
        amaretto_proto::client::SESSION_CHECKPOINTS_LIST => {
            handle_checkpoints_list(inner, tx, req_id, &sid, &frame.body);
        }
        amaretto_proto::client::SESSION_CHECKPOINT_REWIND => {
            handle_checkpoint_rewind(inner, tx, req_id, &sid, &frame.body);
        }
        amaretto_proto::client::SESSION_JOBS_LIST => {
            handle_jobs_list(inner, tx, req_id, &sid, &frame.body);
        }
        amaretto_proto::client::SESSION_JOBS_OUTPUT => {
            handle_jobs_output(inner, tx, req_id, &sid, &frame.body);
        }
        amaretto_proto::client::SESSION_JOBS_KILL => {
            handle_jobs_kill(inner, tx, req_id, &sid, &frame.body, false);
        }
        amaretto_proto::client::SESSION_SHELL_KILL => {
            handle_jobs_kill(inner, tx, req_id, &sid, &frame.body, true);
        }
        amaretto_proto::client::SESSION_JOBS_DETACH => {
            handle_jobs_detach(inner, tx, req_id, &sid, &frame.body);
        }
        amaretto_proto::client::SESSION_SHELL_RUN => {
            handle_shell_run(inner, tx, req_id, &sid, &frame.body);
        }
        amaretto_proto::client::SESSION_RENAME => {
            handle_rename(inner, tx, req_id, &sid, &frame.body);
        }
        amaretto_proto::client::SESSION_ARCHIVE => {
            handle_archive(inner, tx, req_id, &sid, true);
        }
        amaretto_proto::client::SESSION_UNARCHIVE => {
            handle_archive(inner, tx, req_id, &sid, false);
        }
        amaretto_proto::client::SESSION_DELETE => {
            handle_delete(inner, tx, req_id, &sid);
        }
        _ => {}
    }
}

/// Serialized size of a history page's events, as its reply
/// carries them (the real daemon's byte-budget measure).
fn history_page_bytes(events: &[Event]) -> usize {
    serde_json::to_string(events).map_or(0, |text| text.len())
}

/// Serves one `session.history` page with the daemon's cursor semantics:
/// `Older` reads below the cursor newest-first, `Newer` above it, and the
/// page comes back ascending with `has_more` when anything lies beyond it.
fn handle_history(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str, body: &Value) {
    let req: amaretto_proto::client::SessionHistoryReq = match serde_json::from_value(body.clone())
    {
        Ok(req) => req,
        Err(err) => {
            enqueue(tx, bad_request(req_id, &format!("bad history body: {err}")));
            return;
        }
    };
    let page = {
        let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
        let Some(record) = find_session(&mut state, sid) else {
            enqueue(tx, not_found(req_id, sid));
            return;
        };
        let limit = usize::try_from(req.limit.clamp(1, 500)).unwrap_or(500);
        let mut matching: Vec<Event> = match req.direction {
            amaretto_proto::client::HistoryDirection::Older => record
                .events
                .iter()
                .rev()
                .filter(|e| req.cursor.is_none_or(|c| e.seq < c))
                .take(limit + 1)
                .cloned()
                .collect(),
            amaretto_proto::client::HistoryDirection::Newer => record
                .events
                .iter()
                .filter(|e| req.cursor.is_none_or(|c| e.seq > c))
                .take(limit + 1)
                .cloned()
                .collect(),
        };
        let mut has_more = matching.len() > limit;
        matching.truncate(limit);
        // The real daemon also cuts the page at its byte budget
        // (6 MiB serialized), dropping from the far side and
        // saying has_more, so large-event paging folds empty
        // pages exactly as against the real daemon.
        while matching.len() > 1 && history_page_bytes(&matching) > MAX_REPLY_BYTES {
            // Both directions drop the far side: Newer's tail is its
            // end, Older's tail (pre-reverse) is its oldest end, so
            // the page stays contiguous with the cursor.
            drop(matching.pop());
            has_more = true;
        }
        if matches!(
            req.direction,
            amaretto_proto::client::HistoryDirection::Older
        ) {
            matching.reverse();
        }
        amaretto_proto::client::SessionHistoryRes {
            events: matching,
            has_more,
        }
    };
    enqueue(tx, Envelope::reply_ok(req_id, body_value(page)));
}

fn handle_attach(
    inner: &Inner,
    client_id: u64,
    tx: &ClientWriter,
    req_id: u64,
    sid: &str,
    body: &Value,
) {
    let req: SessionAttachReq = match serde_json::from_value(body.clone()) {
        Ok(req) => req,
        Err(err) => {
            enqueue(tx, bad_request(req_id, &format!("bad attach body: {err}")));
            return;
        }
    };
    let dropped = {
        let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
        let Some(index) = state.sessions.iter().position(|s| s.meta.id == sid) else {
            enqueue(tx, not_found(req_id, sid));
            return;
        };
        if state.sessions[index].meta.archived_at.is_some() {
            enqueue(
                tx,
                err_reply(req_id, ErrorCode::Busy, "session is archived"),
            );
            return;
        }
        // Register in the same lock acquisition that builds the
        // snapshot (and only after the archived refusal), so no
        // committed event can fall between them and a refused
        // attach never stays subscribed.
        if let Some(client) = state.clients.iter_mut().find(|c| c.id == client_id) {
            client.attached.insert(sid.to_owned());
        }
        let record = &mut state.sessions[index];
        let limit = usize::try_from(req.replay_limit.min(2000)).unwrap_or(2000);
        // The real daemon takes no from-seq on attach: replay
        // is the last `replay_limit` events, nothing narrower.
        // (An earlier fake honored a from_seq field the daemon
        // ignores, validating a reconnect the daemon never had.)
        let mut events: Vec<Event> = if limit == 0 {
            Vec::new()
        } else {
            let start = record.events.len().saturating_sub(limit);
            record.events[start..].to_vec()
        };
        let build = |events: &Vec<Event>| SessionAttachRes {
            session: record.meta.clone(),
            events: events.clone(),
            live: record.live.clone(),
            prompt: record.prompt.clone(),
            state: record.state,
            status: record.status.clone(),
            commands: record.commands.clone(),
        };
        // The real daemon cuts the attach reply at the same
        // byte budget, dropping the oldest replayed events and
        // saying so in a notice after the reply.
        let mut res = build(&events);
        let mut size = serde_json::to_string(&res).map_or(0, |text| text.len());
        let mut dropped: u64 = 0;
        while size > MAX_REPLY_BYTES && !events.is_empty() {
            let first_len = serde_json::to_string(&events[0]).map_or(0, |text| text.len()) + 1;
            events.remove(0);
            dropped += 1;
            size = size.saturating_sub(first_len);
        }
        if dropped > 0 {
            res = build(&events);
        }
        // Queued under the same lock too: a live frame goes out after the
        // reply exactly when the reply's live state does not hold it.
        enqueue(tx, Envelope::reply_ok(req_id, body_value(res)));
        dropped
    };
    if dropped > 0 {
        enqueue(
            tx,
            Envelope::notify(
                amaretto_proto::client::NOTICE,
                Some(sid.to_owned()),
                body_value(NoticeNotif {
                    level: NoticeLevel::Info,
                    text: format!(
                        "older history not shown ({dropped} events); full log is preserved"
                    ),
                }),
            ),
        );
    }
}

fn handle_input(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str, text: &str, steer: bool) {
    if text.trim().is_empty() {
        enqueue(tx, bad_request(req_id, "input text is empty"));
        return;
    }
    let (events, senders, running_turn) = {
        let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
        state.next_turn += 1;
        let turn_id = format!("t-{:016x}", state.next_turn);
        let Some(record) = find_session(&mut state, sid) else {
            enqueue(tx, not_found(req_id, sid));
            return;
        };
        let was_running = record.active_turn.is_some();
        if !steer {
            apply_pending_selections(record);
        }
        record.active_turn = Some(turn_id.clone());
        record.state.turn = TurnState::Running;

        let mut events = Vec::new();
        events.push(commit_event(
            record,
            amaretto_proto::events::USER_MESSAGE.to_owned(),
            body_value(UserMessagePayload {
                content: vec![IrBlock::Text {
                    text: text.to_owned(),
                }],
                steer,
                from_session: None,
                hop: None,
            }),
        ));
        events.push(commit_event(
            record,
            amaretto_proto::events::TURN_STARTED.to_owned(),
            body_value(TurnStartedPayload {
                turn_id: turn_id.clone(),
                trigger: "input".to_owned(),
                wait_id: None,
            }),
        ));
        for scripted in &inner.scenario.input_events {
            events.push(commit_event(
                record,
                scripted.kind.clone(),
                scripted.payload.clone(),
            ));
        }
        let silent = matches!(inner.scenario.input_reply, InputReply::Silent);
        if !silent {
            let reply_text = match &inner.scenario.input_reply {
                InputReply::Echo | InputReply::Silent => format!("echo: {text}"),
                InputReply::Fixed(fixed) => fixed.clone(),
            };
            events.push(commit_event(
                record,
                amaretto_proto::events::ASSISTANT_MESSAGE.to_owned(),
                body_value(AssistantMessagePayload {
                    provider: "fake".to_owned(),
                    model: "test-model".to_owned(),
                    message_id: None,
                    content: vec![IrBlock::Text { text: reply_text }],
                    stop_reason: "end_turn".to_owned(),
                    usage: Usage::default(),
                    interrupted: false,
                    usage_raw: None,
                    request_sha256: None,
                    tail_sha256: None,
                    request_blob: None,
                }),
            ));
            events.push(commit_event(
                record,
                amaretto_proto::events::TURN_ENDED.to_owned(),
                body_value(TurnEndedPayload {
                    turn_id: turn_id.clone(),
                    reason: "end_turn".to_owned(),
                    detail: None,
                    wait: None,
                }),
            ));
            record.active_turn = None;
            record.state.turn = TurnState::Idle;
        }
        let senders = senders_attached(&state, sid);
        (events, senders, was_running)
    };

    if steer {
        let delivered_as = if running_turn {
            SteerDeliveredAs::Steer
        } else {
            SteerDeliveredAs::Input
        };
        enqueue(
            tx,
            Envelope::reply_ok(req_id, body_value(SessionSteerRes { delivered_as })),
        );
    } else {
        enqueue(tx, Envelope::reply_ok(req_id, body_value(EmptyBody {})));
    }
    let running = SessionState {
        core: CorePresence::Ready,
        turn: TurnState::Running,
        compacting: false,
    };
    broadcast_to(&senders, &state_notif(sid, running));
    for event in &events {
        broadcast_to(&senders, &event_notif(sid, event));
    }
    if !matches!(inner.scenario.input_reply, InputReply::Silent) {
        let idle = SessionState {
            core: CorePresence::Ready,
            turn: TurnState::Idle,
            compacting: false,
        };
        broadcast_to(&senders, &state_notif(sid, idle));
    }
}

fn handle_command(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str, text: &str) {
    if !text.starts_with('/') {
        enqueue(tx, bad_request(req_id, "command must start with '/'"));
        return;
    }
    // The reply goes first, then (for /compact) the compaction
    // event lands, mirroring the input ordering contract above.
    let compaction = if text.trim() == "/compact" {
        let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
        let Some(record) = find_session(&mut state, sid) else {
            enqueue(tx, not_found(req_id, sid));
            return;
        };
        let event = commit_event(
            record,
            amaretto_proto::events::COMPACTION.to_owned(),
            body_value(CompactionPayload {
                v: Some(2),
                mode: Some("full".to_owned()),
                range: None,
                summary: "Fake compaction summary".to_owned(),
                cut_seq: None,
                focus: None,
                rehydration: Vec::new(),
                tokens_before_est: 0,
                tokens_after_est: None,
                provider: "fake".to_owned(),
                model: "test-model".to_owned(),
                usage: Usage::default(),
            }),
        );
        let senders = senders_attached(&state, sid);
        Some((event, senders))
    } else {
        let state = inner.state.lock().expect("fake daemon state lock poisoned");
        if !state.sessions.iter().any(|s| s.meta.id == sid) {
            enqueue(tx, not_found(req_id, sid));
            return;
        }
        None
    };
    enqueue(tx, Envelope::reply_ok(req_id, body_value(EmptyBody {})));
    if let Some((event, senders)) = compaction {
        broadcast_to(&senders, &event_notif(sid, &event));
    }
}

/// Whether a respond body is one the real daemon accepts
/// (DX-03): a listed choice with no text, or `__text` on a
/// question prompt that allows text, carrying 1..=8192 bytes.
/// `__answers` needs one entry per question of the prompt.
/// Any other reserved `__` id from a client is refused.
fn respond_choice_valid(prompt: &amaretto_proto::client::Prompt, req: &SessionRespondReq) -> bool {
    if req.choice == "__text" {
        return prompt.kind == amaretto_proto::client::PromptKind::Question
            && prompt.allow_text
            && req
                .text
                .as_ref()
                .is_some_and(|text| !text.is_empty() && text.len() <= 8_192);
    }
    if req.choice == "__answers" {
        return req.text.is_none()
            && !prompt.questions.is_empty()
            && prompt.questions.len() == req.answers.len()
            && prompt
                .questions
                .iter()
                .zip(&req.answers)
                .all(|(question, values)| {
                    (question.multiple || values.len() <= 1)
                        && values
                            .iter()
                            .all(|value| !value.is_empty() && value.len() <= 8_192)
                });
    }
    if req.choice.starts_with("__") {
        return false;
    }
    req.text.is_none()
        && prompt
            .choices
            .iter()
            .any(|candidate| candidate.id == req.choice)
}

fn handle_respond(
    inner: &Inner,
    tx: &ClientWriter,
    req_id: u64,
    sid: &str,
    req: &SessionRespondReq,
) {
    // Take-before-reply: the first valid response wins, exactly
    // like the real daemon's pending-prompt take.
    let outcome = {
        let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
        let Some(record) = find_session(&mut state, sid) else {
            enqueue(tx, not_found(req_id, sid));
            return;
        };
        match record.prompt.clone() {
            None => (false, None, None, Vec::new()),
            Some(prompt) if prompt.prompt_id != req.prompt_id => (false, None, None, Vec::new()),
            Some(prompt) if !respond_choice_valid(&prompt, req) => (false, None, None, Vec::new()),
            Some(prompt) => {
                let tool_call_id = prompt.tool_call_id.clone();
                record.prompt = None;
                record.state.turn = if record.active_turn.is_some() {
                    TurnState::Running
                } else {
                    TurnState::Idle
                };
                let event = commit_event(
                    record,
                    amaretto_proto::events::APPROVAL_RESOLVED.to_owned(),
                    body_value(ApprovalResolvedPayload {
                        prompt_id: req.prompt_id.clone(),
                        tool_call_id,
                        choice: req.choice.clone(),
                    }),
                );
                let state_value = record.state;
                let senders = senders_attached(&state, sid);
                (true, Some(event), Some(state_value), senders)
            }
        }
    };
    let (accepted, event, state_value, senders) = outcome;
    enqueue(
        tx,
        Envelope::reply_ok(req_id, body_value(SessionRespondRes { accepted })),
    );
    if accepted {
        if let Some(event) = &event {
            broadcast_to(&senders, &event_notif(sid, event));
        }
        broadcast_to(
            &senders,
            &Envelope::notify(
                amaretto_proto::client::PROMPT_RESOLVED,
                Some(sid.to_owned()),
                body_value(PromptResolvedNotif {
                    prompt_id: req.prompt_id.clone(),
                    choice: req.choice.clone(),
                }),
            ),
        );
        if let Some(state_value) = state_value {
            broadcast_to(&senders, &state_notif(sid, state_value));
        }
    }
}

fn handle_interrupt(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str) {
    let outcome = {
        let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
        let Some(record) = find_session(&mut state, sid) else {
            enqueue(tx, not_found(req_id, sid));
            return;
        };
        match record.active_turn.take() {
            None => (None, Vec::new()),
            Some(turn_id) => {
                record.state.turn = TurnState::Idle;
                // The interrupt unwinds the turn, prompt included:
                // the core resolves it cancelled on the way out.
                record.prompt = None;
                let event = commit_event(
                    record,
                    amaretto_proto::events::TURN_ENDED.to_owned(),
                    body_value(TurnEndedPayload {
                        turn_id,
                        reason: "interrupted".to_owned(),
                        detail: None,
                        wait: None,
                    }),
                );
                let senders = senders_attached(&state, sid);
                (Some(event), senders)
            }
        }
    };
    let (event, senders) = outcome;
    enqueue(tx, Envelope::reply_ok(req_id, body_value(EmptyBody {})));
    if let Some(event) = &event {
        broadcast_to(&senders, &event_notif(sid, event));
        let idle = SessionState {
            core: CorePresence::Ready,
            turn: TurnState::Idle,
            compacting: false,
        };
        broadcast_to(&senders, &state_notif(sid, idle));
    }
}

// -------------------------------------------------------------------
// ws-adapt-catalog section: scripted replies for the catalog
// surfaces (agents, MCP, goal, queue, file search, usage). The
// shapes mirror the real daemon's contract: session-scoped
// routing, bad_request for invalid mutations, unknown_type when
// a plugin is unmounted, and queue cancel as a no-op for an
// unknown id.

fn handle_agents_list(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str) {
    let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(record) = find_session(&mut state, sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    if record.session_agents_not_found {
        enqueue(tx, not_found(req_id, sid));
        return;
    }
    let mut agents = record.agents.clone();
    agents.sort_by(|a, b| a.name.cmp(&b.name));
    enqueue(
        tx,
        Envelope::reply_ok(req_id, body_value(SessionAgentsListRes { agents })),
    );
}

fn handle_agent_set(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str, name: &str) {
    let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(record) = find_session(&mut state, sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    if name.trim().is_empty() {
        enqueue(
            tx,
            bad_request(req_id, "agent name must be a non-empty string"),
        );
        return;
    }
    let Some(definition) = record.agents.iter().find(|agent| agent.name == name) else {
        enqueue(tx, bad_request(req_id, &format!("unknown agent {name:?}")));
        return;
    };
    if record.meta.kind == "main" && definition.kind != AgentKind::Primary {
        enqueue(
            tx,
            bad_request(
                req_id,
                &format!("agent {name:?} is subagent-only and cannot be the primary agent"),
            ),
        );
        return;
    }
    // A switch is recorded, never applied at once: the agent in effect
    // stays until the next user message (see apply_pending_selections).
    let active = record.meta.agent.clone();
    let reply = SessionAgentSetRes {
        agent: active.clone().unwrap_or_else(|| "build".to_owned()),
        moo: definition.mode.clone(),
        pending_agent: (active.as_deref() != Some(definition.name.as_str()))
            .then(|| definition.name.clone()),
    };
    record.pending_agent = reply.pending_agent.clone();
    enqueue(tx, Envelope::reply_ok(req_id, body_value(reply)));
}

fn handle_model_set(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str, model: &str) {
    let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(record) = find_session(&mut state, sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    if model.trim().is_empty() {
        enqueue(tx, bad_request(req_id, "model must not be empty"));
        return;
    }
    let active = record.meta.model.clone();
    let pending_model = (active != model).then(|| model.to_owned());
    record.pending_model = pending_model.clone();
    let reply = SessionModelSetRes {
        model: active,
        pending_model,
    };
    enqueue(tx, Envelope::reply_ok(req_id, body_value(reply)));
}

/// Applies the selections recorded by `session.agent.set` and
/// `session.model.set`. Only a user message starts them: a steer
/// joins the running turn and leaves them recorded.
fn apply_pending_selections(record: &mut SessionRecord) {
    if let Some(agent) = record.pending_agent.take() {
        record.meta.agent = Some(agent);
    }
    if let Some(model) = record.pending_model.take() {
        record.meta.model = model;
    }
}

/// Answers a directory-keyed catalog frame the way the real
/// daemon's session-less catalog core does: from the first
/// scripted session in the directory, if one is scripted. A
/// directory with no scripted session is `not_found`, the fake's
/// stand-in for a catalog core that cannot boot there.
fn handle_catalog(inner: &Inner, req_id: u64, frame_type: &str, body: &Value) -> Envelope {
    let req: CatalogDirectoryReq = match serde_json::from_value(body.clone()) {
        Ok(req) => req,
        Err(err) => return bad_request(req_id, &format!("bad catalog body: {err}")),
    };
    let state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(record) = state
        .sessions
        .iter()
        .find(|record| record.meta.cwd == req.directory)
    else {
        return err_reply(
            req_id,
            ErrorCode::NotFound,
            &format!("no catalog for directory {}", req.directory),
        );
    };
    let result = if frame_type == amaretto_proto::client::CATALOG_AGENTS_LIST {
        let mut agents = record.agents.clone();
        agents.sort_by(|a, b| a.name.cmp(&b.name));
        body_value(SessionAgentsListRes { agents })
    } else {
        let mut servers = record.mcp_servers.clone();
        servers.sort_by(|a, b| a.name.cmp(&b.name));
        body_value(SessionMcpListRes { servers })
    };
    Envelope::reply_ok(req_id, result)
}

fn handle_mcp_list(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str) {
    let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(record) = find_session(&mut state, sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    if record.session_mcp_not_found {
        enqueue(tx, not_found(req_id, sid));
        return;
    }
    if !record.mcp_mounted {
        enqueue(
            tx,
            err_reply(
                req_id,
                ErrorCode::UnknownType,
                "session.mcp.list is not available: the core MCP plugin is not mounted",
            ),
        );
        return;
    }
    let mut servers = record.mcp_servers.clone();
    servers.sort_by(|a, b| a.name.cmp(&b.name));
    enqueue(
        tx,
        Envelope::reply_ok(req_id, body_value(SessionMcpListRes { servers })),
    );
}

fn handle_goal(
    inner: &Inner,
    tx: &ClientWriter,
    req_id: u64,
    sid: &str,
    frame_type: &str,
    set_text: Option<String>,
) {
    let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(record) = find_session(&mut state, sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    if !record.goal_mounted {
        enqueue(
            tx,
            err_reply(
                req_id,
                ErrorCode::UnknownType,
                &format!("{frame_type} is not available: the core-goal plugin is not mounted"),
            ),
        );
        return;
    }
    let goal = &mut record.goal;
    match frame_type {
        amaretto_proto::client::SESSION_GOAL_SET => {
            let text = set_text.unwrap_or_default();
            if text.trim().is_empty() {
                enqueue(tx, bad_request(req_id, "goal text is empty"));
                return;
            }
            goal.text = Some(text);
            goal.state = ProtoGoalState::Active;
            goal.strikes = 0;
        }
        amaretto_proto::client::SESSION_GOAL_PAUSE => {
            if goal.state == ProtoGoalState::Active {
                goal.state = ProtoGoalState::Paused;
            }
        }
        amaretto_proto::client::SESSION_GOAL_RESUME => {
            if goal.state == ProtoGoalState::Paused {
                goal.state = ProtoGoalState::Active;
                goal.strikes = 0;
            }
        }
        amaretto_proto::client::SESSION_GOAL_CLEAR => {
            goal.text = None;
            goal.state = ProtoGoalState::None;
            goal.strikes = 0;
        }
        _ => {}
    }
    let snapshot = goal.clone();
    enqueue(tx, Envelope::reply_ok(req_id, body_value(snapshot)));
}

fn handle_queue_list(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str) {
    let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(record) = find_session(&mut state, sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    if record.queue_times_out {
        enqueue(
            tx,
            err_reply(
                req_id,
                ErrorCode::Timeout,
                "session.queue.list timed out waiting for the core",
            ),
        );
        return;
    }
    if record.queue_core_starting {
        enqueue(
            tx,
            err_reply(
                req_id,
                ErrorCode::CoreUnavailable,
                "core is starting; queue state is not known yet",
            ),
        );
        return;
    }
    enqueue(
        tx,
        Envelope::reply_ok(
            req_id,
            body_value(SessionQueueListRes {
                entries: record.queue.clone(),
            }),
        ),
    );
}

fn handle_queue_cancel(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str, id: &str) {
    let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(record) = find_session(&mut state, sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    if record.queue_times_out {
        enqueue(
            tx,
            err_reply(
                req_id,
                ErrorCode::Timeout,
                "session.queue.cancel timed out waiting for the core",
            ),
        );
        return;
    }
    if record.queue_core_starting {
        enqueue(
            tx,
            err_reply(
                req_id,
                ErrorCode::CoreUnavailable,
                "core is starting; queue state is not known yet",
            ),
        );
        return;
    }
    let before = record.queue.len();
    record.queue.retain(|entry| entry.id != id);
    let cancelled = record.queue.len() != before;
    enqueue(
        tx,
        Envelope::reply_ok(req_id, body_value(SessionQueueCancelRes { cancelled })),
    );
}

/// Moves one still-queued entry to the other queue, as the core does.
/// An unknown id, or one already in the requested queue, updates
/// nothing and answers `updated: false`.
fn handle_queue_update(
    inner: &Inner,
    tx: &ClientWriter,
    req_id: u64,
    sid: &str,
    id: &str,
    delivery: QueueDelivery,
) {
    let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(record) = find_session(&mut state, sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    if record.queue_times_out {
        enqueue(
            tx,
            err_reply(
                req_id,
                ErrorCode::Timeout,
                "session.queue.update timed out waiting for the core",
            ),
        );
        return;
    }
    if record.queue_core_starting {
        enqueue(
            tx,
            err_reply(
                req_id,
                ErrorCode::CoreUnavailable,
                "core is starting; queue state is not known yet",
            ),
        );
        return;
    }
    let target = match delivery {
        QueueDelivery::Steer => QueueKind::Steer,
        QueueDelivery::Queue => QueueKind::Deferred,
    };
    let mut updated = false;
    if let Some(entry) = record.queue.iter_mut().find(|entry| entry.id == id) {
        if entry.kind != target {
            entry.kind = target;
            updated = true;
        }
    }
    if updated {
        // Keep the core's order: steers first, then deferred, each
        // oldest first, with positions counted within each queue.
        record
            .queue
            .sort_by_key(|entry| entry.kind == QueueKind::Deferred);
        let mut next = [0_u64; 2];
        for entry in &mut record.queue {
            let slot = usize::from(entry.kind == QueueKind::Deferred);
            entry.position = next[slot];
            next[slot] += 1;
        }
    }
    enqueue(
        tx,
        Envelope::reply_ok(req_id, body_value(SessionQueueUpdateRes { updated })),
    );
}

/// Case-insensitive subsequence match, the real search's rule.
fn path_matches(path: &str, query: &str) -> bool {
    if query.is_empty() {
        return true;
    }
    let mut wanted = query.chars().flat_map(char::to_lowercase);
    let mut next = wanted.next();
    for ch in path.chars().flat_map(char::to_lowercase) {
        if next == Some(ch) {
            next = wanted.next();
            if next.is_none() {
                return true;
            }
        }
    }
    next.is_none()
}

fn handle_files_search(
    inner: &Inner,
    tx: &ClientWriter,
    req_id: u64,
    sid: &str,
    req: &SessionFilesSearchReq,
) {
    let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(record) = find_session(&mut state, sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    let query = req.query.trim();
    if query.chars().count() > 512 {
        enqueue(
            tx,
            bad_request(req_id, "session.files.search query is over 512 characters"),
        );
        return;
    }
    let limit = match req.limit {
        None | Some(0) => 50,
        Some(limit) => limit.min(200),
    };
    let mut paths: Vec<String> = record
        .files
        .iter()
        .filter(|path| path_matches(path, query))
        .cloned()
        .collect();
    let truncated = u64::try_from(paths.len()).unwrap_or(u64::MAX) > limit;
    paths.truncate(limit as usize);
    enqueue(
        tx,
        Envelope::reply_ok(
            req_id,
            body_value(SessionFilesSearchRes { paths, truncated }),
        ),
    );
}

fn handle_usage(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str) {
    let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(record) = find_session(&mut state, sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    enqueue(
        tx,
        Envelope::reply_ok(
            req_id,
            body_value(SessionUsageRes::from_status(record.status.as_ref())),
        ),
    );
}

// --- Operations section: scripted replies for diff, checkpoints,
// rewinding, jobs, shells and session editing. These mirror the
// real daemon's typed outcomes where tests can observe them
// (conflicts_no_fork, already_finished, already_detached, archived
// attach refusal); the snapshot/file machinery itself is inert.

fn busy_reply(id: u64, message: &str) -> Envelope {
    err_reply(id, ErrorCode::Busy, message)
}

fn handle_diff(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str, body: &Value) {
    let req: SessionDiffReq = match serde_json::from_value(body.clone()) {
        Ok(req) => req,
        Err(err) => {
            enqueue(
                tx,
                bad_request(req_id, &format!("bad session.diff body: {err}")),
            );
            return;
        }
    };
    if req.turn_id.is_some() && (req.from_seq.is_some() || req.to_seq.is_some()) {
        enqueue(
            tx,
            bad_request(
                req_id,
                "a turn and a seq range cannot both name the diff range",
            ),
        );
        return;
    }
    let state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(record) = state.sessions.iter().find(|s| s.meta.id == sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    match &record.diff {
        Some(diff) => {
            enqueue(tx, Envelope::reply_ok(req_id, body_value(diff.clone())));
        }
        None => {
            enqueue(
                tx,
                err_reply(
                    req_id,
                    ErrorCode::Unavailable,
                    "checkpoints are unavailable",
                ),
            );
        }
    }
}

fn handle_checkpoints_list(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str, body: &Value) {
    let req: SessionCheckpointsListReq = match serde_json::from_value(body.clone()) {
        Ok(req) => req,
        Err(err) => {
            enqueue(
                tx,
                bad_request(req_id, &format!("bad session.checkpoints.list body: {err}")),
            );
            return;
        }
    };
    let state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(record) = state.sessions.iter().find(|s| s.meta.id == sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    let limit = usize::try_from(req.limit.unwrap_or(50).min(500)).unwrap_or(50);
    let checkpoints: Vec<_> = record.checkpoints.iter().take(limit).cloned().collect();
    enqueue(
        tx,
        Envelope::reply_ok(
            req_id,
            body_value(SessionCheckpointsListRes { checkpoints }),
        ),
    );
}

fn handle_checkpoint_rewind(
    inner: &Inner,
    tx: &ClientWriter,
    req_id: u64,
    sid: &str,
    body: &Value,
) {
    let req: SessionCheckpointRewindReq = match serde_json::from_value(body.clone()) {
        Ok(req) => req,
        Err(err) => {
            enqueue(
                tx,
                bad_request(
                    req_id,
                    &format!("bad session.checkpoint.rewind body: {err}"),
                ),
            );
            return;
        }
    };
    let outcome = {
        let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
        let Some(src_index) = state.sessions.iter().position(|s| s.meta.id == sid) else {
            enqueue(tx, not_found(req_id, sid));
            return;
        };
        let src = &state.sessions[src_index];
        if src.state.turn != TurnState::Idle || src.active_turn.is_some() {
            enqueue(tx, busy_reply(req_id, "session has a running turn"));
            return;
        }
        let Some(checkpoint) = src
            .checkpoints
            .iter()
            .find(|c| c.checkpoint_id == req.checkpoint_id)
        else {
            enqueue(
                tx,
                err_reply(
                    req_id,
                    ErrorCode::NotFound,
                    &format!("checkpoint not found: {}", req.checkpoint_id),
                ),
            );
            return;
        };
        let boundaries: Vec<i64> = src
            .events
            .iter()
            .filter(|e| e.kind == amaretto_proto::events::TURN_ENDED)
            .map(|e| e.seq)
            .collect();
        let derived = match checkpoint.seq {
            Some(seq) => boundaries.iter().copied().rfind(|b| *b < seq).unwrap_or(0),
            None => boundaries.last().copied().unwrap_or(0),
        };
        let fork_seq = req.fork_seq.unwrap_or(derived);
        if req.fork_seq.is_some() && fork_seq != 0 && !boundaries.contains(&fork_seq) {
            enqueue(
                tx,
                bad_request(
                    req_id,
                    &format!("fork point must be a turn boundary (seq {fork_seq})"),
                ),
            );
            return;
        }
        let forked_conflicts = src.rewind_forked_conflicts.clone();
        if !req.force && !src.rewind_conflicts.is_empty() {
            SessionCheckpointRewindRes {
                operation: "conflicts_no_fork".to_owned(),
                source_sid: sid.to_owned(),
                new_sid: None,
                fork_seq,
                restored_checkpoint: req.checkpoint_id.clone(),
                restored: false,
                conflicts: src.rewind_conflicts.clone(),
                new_checkpoint: None,
            }
        } else {
            let (
                events,
                cwd,
                model,
                profile,
                state_of_src,
                status,
                commands,
                src_agents,
                src_mcp_servers,
                src_files,
            ) = {
                let src = &state.sessions[src_index];
                (
                    src.events
                        .iter()
                        .filter(|e| e.seq <= fork_seq)
                        .cloned()
                        .collect::<Vec<Event>>(),
                    src.meta.cwd.clone(),
                    src.meta.model.clone(),
                    src.meta.profile.clone(),
                    src.state,
                    src.status.clone(),
                    src.commands.clone(),
                    src.agents.clone(),
                    src.mcp_servers.clone(),
                    src.files.clone(),
                )
            };
            let mut meta = fresh_meta(&mut state, cwd, model, profile);
            meta.last_seq = fork_seq;
            meta.title = Some(format!("rewind of {sid}"));
            meta.forked_from = Some(ForkedFrom {
                sid: sid.to_owned(),
                seq: fork_seq,
            });
            let new_sid = meta.id.clone();
            // The source log gains a rewind event and is never
            // truncated, like the real daemon.
            let rewind_event = commit_event(
                &mut state.sessions[src_index],
                amaretto_proto::events::REWIND.to_owned(),
                serde_json::json!({
                    "checkpoint_id": req.checkpoint_id,
                    "new_sid": new_sid,
                    "fork_seq": fork_seq,
                }),
            );
            let senders = senders_attached(&state, sid);
            state.sessions.push(SessionRecord {
                meta: meta.clone(),
                events,
                live: LiveState::default(),
                prompt: None,
                state: state_of_src,
                status,
                commands,
                active_turn: None,
                agents: src_agents,
                pending_agent: None,
                pending_model: None,
                mcp_servers: src_mcp_servers,
                goal: SessionGoalRes {
                    text: None,
                    state: ProtoGoalState::None,
                    strikes: 0,
                    max_strikes: 3,
                },
                goal_mounted: true,
                mcp_mounted: true,
                queue: Vec::new(),
                queue_times_out: false,
                queue_core_starting: false,
                files: src_files,
                diff: None,
                checkpoints: Vec::new(),
                jobs: Vec::new(),
                job_outputs: std::collections::HashMap::new(),
                rewind_conflicts: Vec::new(),
                rewind_forked_conflicts: Vec::new(),
                session_agents_not_found: false,
                session_mcp_not_found: false,
                fork_attach_refused: false,
            });
            enqueue(
                tx,
                Envelope::reply_ok(
                    req_id,
                    body_value(SessionCheckpointRewindRes {
                        operation: "forked_new_session".to_owned(),
                        source_sid: sid.to_owned(),
                        new_sid: Some(new_sid.clone()),
                        fork_seq,
                        restored_checkpoint: req.checkpoint_id.clone(),
                        restored: true,
                        conflicts: forked_conflicts,
                        new_checkpoint: Some("cp-restored".to_owned()),
                    }),
                ),
            );
            broadcast_to(&senders, &event_notif(sid, &rewind_event));
            broadcast_to(
                &senders,
                &Envelope::notify(
                    amaretto_proto::client::SESSION_SWITCH,
                    Some(sid.to_owned()),
                    body_value(SessionSwitchFrame {
                        from_sid: sid.to_owned(),
                        to_sid: new_sid,
                        reason: "rewind".to_owned(),
                    }),
                ),
            );
            return;
        }
    };
    enqueue(tx, Envelope::reply_ok(req_id, body_value(outcome)));
}

fn handle_jobs_list(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str, body: &Value) {
    let req: SessionJobsListReq = match serde_json::from_value(body.clone()) {
        Ok(req) => req,
        Err(err) => {
            enqueue(
                tx,
                bad_request(req_id, &format!("bad session.jobs.list body: {err}")),
            );
            return;
        }
    };
    let state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(record) = state.sessions.iter().find(|s| s.meta.id == sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    let jobs = record
        .jobs
        .iter()
        .filter(|job| req.kind.is_none_or(|kind| job.kind == kind))
        .filter(|job| !req.running_only || job.state == JobState::Running)
        .cloned()
        .collect();
    enqueue(
        tx,
        Envelope::reply_ok(req_id, body_value(SessionJobsListRes { jobs })),
    );
}

fn finished_job(job: &mut JobInfo) {
    job.state = JobState::Finished;
    job.finished_at = Some(crate::scenario::FAKE_TS.to_owned());
    job.exit = Some(amaretto_proto::client::JobExit {
        exit_code: None,
        signal: None,
        timed_out: false,
        killed: true,
        dropped_bytes: 0,
        tail: String::new(),
    });
}

fn handle_jobs_output(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str, body: &Value) {
    // Mirror the real daemon: an omitted offset returns a bounded
    // tail (64 KiB default, 1 MiB cap); reads cap at 1 MiB.
    const READ_CAP: u64 = 1024 * 1024;
    const TAIL_DEFAULT: u64 = 64 * 1024;
    let req: SessionJobsOutputReq = match serde_json::from_value(body.clone()) {
        Ok(req) => req,
        Err(err) => {
            enqueue(
                tx,
                bad_request(req_id, &format!("bad session.jobs.output body: {err}")),
            );
            return;
        }
    };
    let state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(record) = state.sessions.iter().find(|s| s.meta.id == sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    let Some(job) = record.jobs.iter().find(|job| job.id == req.id) else {
        enqueue(
            tx,
            err_reply(
                req_id,
                ErrorCode::NotFound,
                &format!("job not found: {}", req.id),
            ),
        );
        return;
    };
    let all = record.job_outputs.get(&req.id).cloned().unwrap_or_default();
    let (requested_start, _tail_dropped) = match req.offset {
        Some(offset) => (usize::try_from(offset).unwrap_or(usize::MAX), 0_u64),
        None => {
            let tail = if req.tail_bytes == 0 {
                TAIL_DEFAULT
            } else {
                req.tail_bytes.min(READ_CAP)
            };
            let tail = usize::try_from(tail).unwrap_or(usize::MAX);
            let start = all.len().saturating_sub(tail);
            (start, start as u64)
        }
    };
    let start = requested_start.min(all.len());
    let limit = req.limit.unwrap_or(READ_CAP).min(READ_CAP);
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let end = start.saturating_add(limit).min(all.len());
    let dropped_before = match req.offset {
        Some(_) => 0,
        None => start as u64,
    };
    let mut start = start;
    while start < end && !all.is_char_boundary(start) {
        start += 1;
    }
    let mut end = end;
    while end > start && !all.is_char_boundary(end) {
        end -= 1;
    }
    enqueue(
        tx,
        Envelope::reply_ok(
            req_id,
            body_value(SessionJobsOutputRes {
                id: req.id.clone(),
                data: all[start..end].to_owned(),
                offset: start as u64,
                next_offset: end as u64,
                dropped_before,
                finished: job.state == JobState::Finished,
                exit: job.exit.clone(),
            }),
        ),
    );
}

fn handle_jobs_kill(
    inner: &Inner,
    tx: &ClientWriter,
    req_id: u64,
    sid: &str,
    body: &Value,
    shell: bool,
) {
    let req: SessionJobsKillReq = match serde_json::from_value(body.clone()) {
        Ok(req) => req,
        Err(err) => {
            enqueue(tx, bad_request(req_id, &format!("bad kill body: {err}")));
            return;
        }
    };
    let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(record) = find_session(&mut state, sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    let Some(job) = record.jobs.iter_mut().find(|job| job.id == req.id) else {
        enqueue(
            tx,
            err_reply(
                req_id,
                ErrorCode::NotFound,
                &format!("job not found: {}", req.id),
            ),
        );
        return;
    };
    let (killed, already_finished) = if job.state == JobState::Finished {
        (false, true)
    } else {
        finished_job(job);
        (true, false)
    };
    if shell {
        enqueue(
            tx,
            Envelope::reply_ok(
                req_id,
                body_value(SessionShellKillRes {
                    id: req.id,
                    killed,
                    already_finished,
                }),
            ),
        );
    } else {
        enqueue(
            tx,
            Envelope::reply_ok(
                req_id,
                body_value(SessionJobsKillRes {
                    id: req.id,
                    killed,
                    already_finished,
                }),
            ),
        );
    }
}

fn handle_jobs_detach(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str, body: &Value) {
    let req: SessionJobsDetachReq = match serde_json::from_value(body.clone()) {
        Ok(req) => req,
        Err(err) => {
            enqueue(
                tx,
                bad_request(req_id, &format!("bad session.jobs.detach body: {err}")),
            );
            return;
        }
    };
    let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(record) = find_session(&mut state, sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    let next_p = record
        .jobs
        .iter()
        .filter_map(|job| job.id.strip_prefix('p'))
        .filter_map(|rest| rest.parse::<u64>().ok())
        .max()
        .unwrap_or(0)
        + 1;
    let Some(job) = record.jobs.iter_mut().find(|job| job.id == req.id) else {
        enqueue(
            tx,
            err_reply(
                req_id,
                ErrorCode::NotFound,
                &format!("job not found: {}", req.id),
            ),
        );
        return;
    };
    if job.state == JobState::Finished {
        enqueue(tx, bad_request(req_id, "job already finished"));
        return;
    }
    if req.name.is_some() {
        job.name.clone_from(&req.name);
    }
    let already_detached = job.id.starts_with('p');
    if !already_detached {
        let old_id = job.id.clone();
        job.id = format!("p{next_p}");
        if let Some(output) = record.job_outputs.remove(&old_id) {
            record.job_outputs.insert(job.id.clone(), output);
        }
    }
    let reply_job = job.clone();
    enqueue(
        tx,
        Envelope::reply_ok(
            req_id,
            body_value(SessionJobsDetachRes {
                id: reply_job.id.clone(),
                job: reply_job,
                already_detached,
            }),
        ),
    );
}

fn handle_shell_run(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str, body: &Value) {
    let req: SessionShellRunReq = match serde_json::from_value(body.clone()) {
        Ok(req) => req,
        Err(err) => {
            enqueue(
                tx,
                bad_request(req_id, &format!("bad session.shell.run body: {err}")),
            );
            return;
        }
    };
    if req.command.trim().is_empty() {
        enqueue(tx, bad_request(req_id, "command is empty"));
        return;
    }
    let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(record) = find_session(&mut state, sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    let next = record
        .jobs
        .iter()
        .filter_map(|job| job.id.strip_prefix('p'))
        .filter_map(|rest| rest.parse::<u64>().ok())
        .max()
        .unwrap_or(0)
        + 1;
    let job = JobInfo {
        id: format!("p{next}"),
        kind: JobKind::Shell,
        state: JobState::Running,
        command: req.command.clone(),
        argv: Vec::new(),
        name: req.name.clone(),
        cwd: req.cwd.clone().unwrap_or_else(|| record.meta.cwd.clone()),
        pid: 4242,
        started_at: crate::scenario::FAKE_TS.to_owned(),
        finished_at: None,
        exit: None,
    };
    record.jobs.push(job.clone());
    record.job_outputs.entry(job.id.clone()).or_default();
    enqueue(
        tx,
        Envelope::reply_ok(req_id, body_value(SessionShellRunRes { job })),
    );
}

fn handle_rename(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str, body: &Value) {
    let req: SessionRenameReq = match serde_json::from_value(body.clone()) {
        Ok(req) => req,
        Err(err) => {
            enqueue(
                tx,
                bad_request(req_id, &format!("bad session.rename body: {err}")),
            );
            return;
        }
    };
    let title = req.title.trim();
    if title.is_empty() || title.chars().count() > 200 {
        enqueue(tx, bad_request(req_id, "title is empty or too long"));
        return;
    }
    let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(record) = find_session(&mut state, sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    record.meta.title = Some(title.to_owned());
    let session = record.meta.clone();
    enqueue(
        tx,
        Envelope::reply_ok(req_id, body_value(SessionRenameRes { session })),
    );
}

fn handle_archive(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str, archive: bool) {
    let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
    // Like the real daemon, archiving refuses while any client
    // is attached (unarchiving does not: an archived session
    // cannot have attachments by construction).
    let anyone_attached = state.clients.iter().any(|c| c.attached.contains(sid));
    let Some(record) = find_session(&mut state, sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    if record.state.turn != TurnState::Idle || record.active_turn.is_some() {
        enqueue(tx, busy_reply(req_id, "session has a running turn"));
        return;
    }
    if archive && anyone_attached {
        enqueue(tx, busy_reply(req_id, "session has attached clients"));
        return;
    }
    record.meta.archived_at = archive.then(|| crate::scenario::FAKE_TS.to_owned());
    let session = record.meta.clone();
    enqueue(
        tx,
        Envelope::reply_ok(
            req_id,
            if archive {
                body_value(SessionArchiveRes { session })
            } else {
                body_value(SessionUnarchiveRes { session })
            },
        ),
    );
}

fn handle_delete(inner: &Inner, tx: &ClientWriter, req_id: u64, sid: &str) {
    let mut state = inner.state.lock().expect("fake daemon state lock poisoned");
    let Some(index) = state.sessions.iter().position(|s| s.meta.id == sid) else {
        enqueue(tx, not_found(req_id, sid));
        return;
    };
    let record = &state.sessions[index];
    if record.state.turn != TurnState::Idle || record.active_turn.is_some() {
        enqueue(tx, busy_reply(req_id, "session has a running turn"));
        return;
    }
    // Like the real daemon, deleting refuses while any client
    // is attached, including the requester (detach first).
    if state.clients.iter().any(|c| c.attached.contains(sid)) {
        enqueue(tx, busy_reply(req_id, "session has attached clients"));
        return;
    }
    if state
        .sessions
        .iter()
        .any(|s| s.meta.parent_id.as_deref() == Some(sid))
    {
        enqueue(tx, bad_request(req_id, "session still has children"));
        return;
    }
    state.sessions.remove(index);
    for client in &mut state.clients {
        client.attached.remove(sid);
    }
    enqueue(
        tx,
        Envelope::reply_ok(
            req_id,
            body_value(SessionDeleteRes {
                sid: sid.to_owned(),
                deleted: true,
                warnings: Vec::new(),
            }),
        ),
    );
}

/// Builds the daemon's record for one scripted session.
fn session_record(session: &SessionScenario) -> SessionRecord {
    let mut events = session.events.clone();
    events.sort_by_key(|event| event.seq);
    let mut meta = session.meta.clone();
    let last_seq = events.last().map_or(meta.last_seq, |event| event.seq);
    meta.last_seq = meta.last_seq.max(last_seq);
    SessionRecord {
        meta,
        events,
        live: session.live.clone(),
        prompt: session.prompt.clone(),
        state: session.state,
        status: session.status.clone(),
        commands: session.commands.clone(),
        active_turn: session.active_turn.clone(),
        agents: session.agents.clone(),
        pending_agent: None,
        pending_model: None,
        mcp_servers: session.mcp_servers.clone(),
        goal: session.goal.clone(),
        goal_mounted: session.goal_mounted,
        mcp_mounted: session.mcp_mounted,
        queue: session.queue.clone(),
        queue_times_out: session.queue_times_out,
        queue_core_starting: session.queue_core_starting,
        files: session.files.clone(),
        diff: session.diff.clone(),
        checkpoints: session.checkpoints.clone(),
        jobs: session.jobs.clone(),
        job_outputs: session.job_outputs.clone(),
        rewind_conflicts: session.rewind_conflicts.clone(),
        rewind_forked_conflicts: session.rewind_forked_conflicts.clone(),
        session_agents_not_found: session.session_agents_not_found,
        session_mcp_not_found: session.session_mcp_not_found,
        fork_attach_refused: session.fork_attach_refused,
    }
}

#[cfg(test)]
mod tests {
    use super::enqueue;
    use super::push_received_frame;
    use super::MAX_RECEIVED_FRAMES;
    use amaretto_proto::codec::Envelope;

    #[tokio::test]
    async fn enqueue_preserves_order_across_a_blocked_writer() {
        const TOTAL: usize = 1_200;
        use super::ClientWriter;
        use super::WRITER_CAPACITY;
        use std::sync::Arc;
        use tokio::sync::Notify;
        let writer = ClientWriter::new();
        let (sink_tx, mut sink_rx) = tokio::sync::mpsc::unbounded_channel();
        let started = Arc::new(Notify::new());
        let gate = Arc::new(Notify::new());
        let slow = {
            let writer = writer.clone();
            let started = started.clone();
            let gate = gate.clone();
            tokio::spawn(async move {
                // Pop the first frame, signal, then block: the writer
                // is genuinely stuck while later frames enqueue.
                let first = writer.recv().await.expect("first frame");
                started.notify_one();
                gate.notified().await;
                // A closed sink only ends the drain early; nothing depends on this send.
                drop(sink_tx.send(first));
                while let Some(frame) = writer.recv().await {
                    if sink_tx.send(frame).is_err() {
                        break;
                    }
                }
            })
        };
        // Enqueue well past capacity while the writer is blocked.
        // The old spawn-on-overflow path sent each overflow frame from
        // its own task, so a later try_send could win a freed slot and
        // overtake earlier spawned frames; only a queue that fills
        // past capacity (1024 pending) while blocked exercises that.
        enqueue(
            &writer,
            Envelope::notify("probe", None, serde_json::json!({"n": 0})),
        );
        started.notified().await;
        for n in 1..TOTAL {
            enqueue(
                &writer,
                Envelope::notify("probe", None, serde_json::json!({"n": n})),
            );
        }
        gate.notify_one();
        // Kept frames: the in-flight frame 0 plus the first
        // WRITER_CAPACITY pending frames; everything past drops.
        let kept = 1 + WRITER_CAPACITY;
        let mut received: Vec<u64> = Vec::new();
        for _ in 0..kept {
            let delivered = tokio::time::timeout(std::time::Duration::from_secs(5), sink_rx.recv())
                .await
                .expect("frame delivered")
                .expect("channel open");
            received.push(
                delivered.body["n"]
                    .as_u64()
                    .expect("frame carries its sequence"),
            );
        }
        assert_eq!(received.len(), kept, "kept count past capacity");
        assert_eq!(
            received,
            (0..kept as u64).collect::<Vec<_>>(),
            "received order is enqueue order of kept frames"
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), sink_rx.recv())
                .await
                .is_err(),
            "no frames past the bound are delivered"
        );
        slow.abort();
    }

    #[test]
    fn the_received_log_is_bounded() {
        let mut log: Vec<Envelope> = Vec::new();
        for index in 0..(MAX_RECEIVED_FRAMES + 5) {
            push_received_frame(
                &mut log,
                Envelope::notify("probe", None, serde_json::json!({ "index": index })),
            );
        }
        assert_eq!(
            log.len(),
            MAX_RECEIVED_FRAMES,
            "the log never passes its bound"
        );
        let oldest = &log[0].body["index"];
        assert_eq!(
            oldest,
            &serde_json::json!(5),
            "the oldest frames were dropped"
        );
    }
}
