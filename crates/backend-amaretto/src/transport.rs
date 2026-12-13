//! The Unix-socket transport to one Amaretto daemon connection.
//!
//! One reader task decodes frames with the shared proto codec (which
//! enforces the 8 MiB frame cap), correlates replies by request id,
//! folds live frames and caches per-session snapshots, and broadcasts
//! every notification to event subscribers. One writer task serialises
//! request envelopes, so frames never interleave.
//!
//! Admission honesty lives here: a daemon error reply is an explicit
//! rejection and maps to a kind that does not claim admission is
//! unknown, while a lost connection or a timeout maps to a kind whose
//! admission_unknown is true. Callers must never turn the second shape
//! into a claim that the daemon refused the request.

use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use amaretto_proto::client::CommandInfo;
use amaretto_proto::client::CommandsNotif;
use amaretto_proto::client::EventNotif;
use amaretto_proto::client::LiveNotif;
use amaretto_proto::client::Prompt;
use amaretto_proto::client::PromptNotif;
use amaretto_proto::client::PromptResolvedNotif;
use amaretto_proto::client::SessionAttachRes;
use amaretto_proto::client::SessionMeta;
use amaretto_proto::client::SessionState;
use amaretto_proto::client::StateNotif;
use amaretto_proto::client::Status;
use amaretto_proto::client::StatusNotif;
use amaretto_proto::codec::Envelope;
use amaretto_proto::live::LiveState;
use harness_api::BackendError;
use harness_api::ErrorKind;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::net::UnixStream;
use tokio::sync::broadcast;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

/// How long one request may wait for the daemon's reply.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Broadcast depth for notifications. A subscriber that falls further
/// behind is told its stream lagged rather than silently losing frames.
const NOTIFICATION_CAPACITY: usize = 256;
/// Writer queue depth. Requests are small; a full queue means the
/// daemon stopped reading and the connection is effectively gone.
const WRITER_CAPACITY: usize = 64;
/// First request id this client allocates. Id 1 was the hello handshake.
const FIRST_REQUEST_ID: u64 = 2;

/// One notification frame as it arrived, before typed translation.
#[derive(Clone, Debug)]
pub(crate) struct RawNotif {
    /// Envelope frame type (`event`, `prompt`, and the rest).
    pub t: String,
    /// Envelope session id, when the daemon set one.
    pub sid: Option<String>,
    /// Envelope body object.
    pub body: Value,
}

/// What the transport last learned about one session.
#[derive(Clone, Debug, Default)]
pub(crate) struct SessionCache {
    /// Session metadata from list, create or attach replies.
    pub meta: Option<SessionMeta>,
    /// Folded live state. This is ephemeral by design, never history.
    pub live: LiveState,
    /// Pending daemon prompt, when one is known to be open.
    pub prompt: Option<Prompt>,
    /// Last reported core and turn state.
    pub state: Option<SessionState>,
    /// Last reported status.
    pub status: Option<Status>,
    /// Commands the core last pushed for this session.
    pub commands: Vec<CommandInfo>,
}

#[derive(Default)]
struct SharedState {
    sessions: HashMap<String, SessionCache>,
    last_commands: Option<Vec<CommandInfo>>,
}

/// A reply body, already translated for the harness contract.
type Reply = Result<Value, BackendError>;

/// Handle to the reader and writer tasks of one connection.
#[derive(Clone)]
pub(crate) struct Transport {
    writer: mpsc::Sender<Envelope>,
    pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Reply>>>>,
    next_id: Arc<AtomicU64>,
    notifications: broadcast::Sender<RawNotif>,
    shared: Arc<Mutex<SharedState>>,
    closed: Arc<AtomicBool>,
}

/// Bounds daemon-supplied text before it reaches an error message.
fn bounded(text: &str) -> String {
    let mut end = text.len().min(512);
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}

/// Translates one daemon error reply. Explicit codes map to kinds that
/// do not claim admission is unknown; everything else does.
fn daemon_error(code: &str, message: &str) -> BackendError {
    let text = bounded(message);
    match code {
        "bad_request" => BackendError::new(ErrorKind::InvalidRequest, text),
        "not_found" | "provider_not_found" => BackendError::new(ErrorKind::NotFound, text),
        "busy" => BackendError::new(ErrorKind::Busy, text),
        "conflict" | "outside_roots" => BackendError::new(ErrorKind::Conflict, text),
        "auth_missing" | "forbidden_header" | "forbidden_destination" => {
            BackendError::new(ErrorKind::Forbidden, text)
        }
        "timeout" => BackendError::new(ErrorKind::Timeout, text),
        "cancelled" => BackendError::new(ErrorKind::Cancelled, text),
        "too_large" => BackendError {
            kind: ErrorKind::Unknown,
            status: None,
            message: text,
            too_large: true,
        },
        "internal" | "core_unavailable" | "unavailable" | "http" | "io" => {
            BackendError::new(ErrorKind::ServerFailure, text)
        }
        "unknown_type" | "protocol_mismatch" | "is_directory" | "binary" => {
            BackendError::new(ErrorKind::Incompatible, text)
        }
        _ => BackendError::new(ErrorKind::Unknown, text),
    }
}

fn decode_reply(body: &Value) -> Reply {
    if body.get("ok").and_then(Value::as_bool) == Some(true) {
        return Ok(body.get("result").cloned().unwrap_or(Value::Null));
    }
    let code = body
        .pointer("/error/code")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let message = body
        .pointer("/error/message")
        .and_then(Value::as_str)
        .unwrap_or("amaretto refused the request");
    Err(daemon_error(code, message))
}

fn update_shared(shared: &Arc<Mutex<SharedState>>, frame: &Envelope) {
    let Ok(mut state) = shared.lock() else {
        return;
    };
    match frame.t.as_str() {
        amaretto_proto::client::EVENT => {
            if let (Some(sid), Ok(notif)) = (
                &frame.sid,
                serde_json::from_value::<EventNotif>(frame.body.clone()),
            ) {
                let cache = state.sessions.entry(sid.clone()).or_default();
                amaretto_proto::live::on_event(&mut cache.live, &notif.event);
            }
        }
        amaretto_proto::client::LIVE => {
            if let (Some(sid), Ok(notif)) = (
                &frame.sid,
                serde_json::from_value::<LiveNotif>(frame.body.clone()),
            ) {
                let cache = state.sessions.entry(sid.clone()).or_default();
                amaretto_proto::live::fold(&mut cache.live, &notif.live);
            }
        }
        amaretto_proto::client::PROMPT => {
            if let Ok(notif) = serde_json::from_value::<PromptNotif>(frame.body.clone()) {
                let key = frame
                    .sid
                    .clone()
                    .or_else(|| notif.sid.clone())
                    .or_else(|| notif.prompt.via_child.clone())
                    .unwrap_or_default();
                state.sessions.entry(key).or_default().prompt = Some(notif.prompt);
            }
        }
        amaretto_proto::client::PROMPT_RESOLVED => {
            if let Ok(notif) = serde_json::from_value::<PromptResolvedNotif>(frame.body.clone()) {
                for cache in state.sessions.values_mut() {
                    if cache
                        .prompt
                        .as_ref()
                        .is_some_and(|prompt| prompt.prompt_id == notif.prompt_id)
                    {
                        cache.prompt = None;
                    }
                }
            }
        }
        amaretto_proto::client::STATE => {
            if let (Some(sid), Ok(notif)) = (
                &frame.sid,
                serde_json::from_value::<StateNotif>(frame.body.clone()),
            ) {
                state.sessions.entry(sid.clone()).or_default().state = Some(notif.state);
            }
        }
        amaretto_proto::client::STATUS => {
            if let (Some(sid), Ok(notif)) = (
                &frame.sid,
                serde_json::from_value::<StatusNotif>(frame.body.clone()),
            ) {
                state.sessions.entry(sid.clone()).or_default().status = Some(notif.status);
            }
        }
        amaretto_proto::client::COMMANDS => {
            if let Ok(notif) = serde_json::from_value::<CommandsNotif>(frame.body.clone()) {
                state.last_commands = Some(notif.commands.clone());
                if let Some(sid) = &frame.sid {
                    state.sessions.entry(sid.clone()).or_default().commands = notif.commands;
                }
            }
        }
        _ => {}
    }
}

impl Transport {
    /// Splits the post-hello stream and spawns the reader and writer.
    pub(crate) fn spawn(stream: UnixStream) -> Self {
        let (read_half, mut write_half) = tokio::io::split(stream);
        let (writer_tx, mut writer_rx) = mpsc::channel::<Envelope>(WRITER_CAPACITY);
        let (notif_tx, _) = broadcast::channel::<RawNotif>(NOTIFICATION_CAPACITY);
        let pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Reply>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let shared = Arc::new(Mutex::new(SharedState::default()));
        let closed = Arc::new(AtomicBool::new(false));
        {
            let closed = Arc::clone(&closed);
            tokio::spawn(async move {
                while let Some(envelope) = writer_rx.recv().await {
                    if amaretto_proto::codec::write_frame(&mut write_half, &envelope)
                        .await
                        .is_err()
                    {
                        closed.store(true, Ordering::SeqCst);
                        break;
                    }
                }
            });
        }
        {
            let pending = Arc::clone(&pending);
            let shared = Arc::clone(&shared);
            let closed = Arc::clone(&closed);
            let notif_tx = notif_tx.clone();
            tokio::spawn(async move {
                let mut read_half = read_half;
                while let Ok(Some(frame)) = amaretto_proto::codec::read_frame(&mut read_half).await
                {
                    if frame.t == "reply" {
                        if let Some(id) = frame.id {
                            let waiter = pending.lock().ok().and_then(|mut map| map.remove(&id));
                            if let Some(waiter) = waiter {
                                let _ = waiter.send(decode_reply(&frame.body));
                            }
                        }
                        continue;
                    }
                    update_shared(&shared, &frame);
                    let _ = notif_tx.send(RawNotif {
                        t: frame.t.clone(),
                        sid: frame.sid.clone(),
                        body: frame.body.clone(),
                    });
                }
                closed.store(true, Ordering::SeqCst);
                if let Ok(mut map) = pending.lock() {
                    for (_, waiter) in map.drain() {
                        let _ = waiter.send(Err(BackendError::new(
                            ErrorKind::Transport,
                            "amaretto connection closed",
                        )));
                    }
                }
            });
        }
        Self {
            writer: writer_tx,
            pending,
            next_id: Arc::new(AtomicU64::new(FIRST_REQUEST_ID)),
            notifications: notif_tx,
            shared,
            closed,
        }
    }

    /// Whether the reader task has seen the connection end.
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// Subscribes to future notification frames.
    pub(crate) fn subscribe(&self) -> broadcast::Receiver<RawNotif> {
        self.notifications.subscribe()
    }

    /// Sends one request and awaits its correlated reply.
    ///
    /// The returned id belongs to this connection generation and is
    /// stable enough to name a locally invented inbox identity.
    pub(crate) async fn request_with_id(
        &self,
        t: &str,
        sid: Option<&str>,
        body: Value,
    ) -> Result<(u64, Value), BackendError> {
        if self.is_closed() {
            return Err(BackendError::new(
                ErrorKind::Transport,
                "amaretto connection is closed",
            ));
        }
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        {
            let mut pending = self.pending.lock().map_err(|_| {
                BackendError::new(ErrorKind::Transport, "amaretto transport lock poisoned")
            })?;
            pending.insert(id, tx);
        }
        let envelope = Envelope::request(t, id, sid.map(str::to_owned), body);
        if self.writer.send(envelope).await.is_err() {
            if let Ok(mut pending) = self.pending.lock() {
                pending.remove(&id);
            }
            return Err(BackendError::new(
                ErrorKind::Transport,
                "amaretto connection is closed",
            ));
        }
        match tokio::time::timeout(REQUEST_TIMEOUT, rx).await {
            Ok(Ok(reply)) => reply.map(|value| (id, value)),
            Ok(Err(_)) => Err(BackendError::new(
                ErrorKind::Transport,
                "amaretto connection is closed",
            )),
            Err(_) => {
                if let Ok(mut pending) = self.pending.lock() {
                    pending.remove(&id);
                }
                Err(BackendError::new(
                    ErrorKind::Timeout,
                    "amaretto did not reply within the request budget",
                ))
            }
        }
    }

    /// Sends one request and decodes its typed reply body.
    pub(crate) async fn request_typed<T>(
        &self,
        t: &str,
        sid: Option<&str>,
        body: Value,
    ) -> Result<T, BackendError>
    where
        T: DeserializeOwned,
    {
        let (_, value) = self.request_with_id(t, sid, body).await?;
        serde_json::from_value(value)
            .map_err(|error| BackendError::decode(format!("invalid {t} reply: {error}")))
    }

    /// Records an attach snapshot as the cache for its session.
    pub(crate) fn note_attach(&self, sid: &str, attach: &SessionAttachRes) {
        let Ok(mut state) = self.shared.lock() else {
            return;
        };
        state.last_commands = Some(attach.commands.clone());
        let cache = state.sessions.entry(sid.to_owned()).or_default();
        cache.meta = Some(attach.session.clone());
        cache.live = attach.live.clone();
        cache.prompt = attach.prompt.clone();
        cache.state = Some(attach.state);
        cache.status = attach.status.clone();
        cache.commands = attach.commands.clone();
    }

    /// The cached snapshot for one session, when any frame named it.
    pub(crate) fn session_cache(&self, sid: &str) -> Option<SessionCache> {
        let state = self.shared.lock().ok()?;
        state.sessions.get(sid).cloned()
    }

    /// The most recently pushed command list, when a frame carried one.
    pub(crate) fn last_commands(&self) -> Option<Vec<CommandInfo>> {
        let state = self.shared.lock().ok()?;
        state.last_commands.clone()
    }
}
