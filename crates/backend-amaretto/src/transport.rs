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
use std::collections::HashSet;
use std::collections::VecDeque;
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
use serde::Deserialize;
use serde_json::Value;
use tokio::net::UnixStream;
use tokio::sync::broadcast;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;

/// How long one request may wait for the daemon's reply.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// How long the reader may go without a complete frame before the
/// connection is treated as ended. No frame cadence is documented for
/// the daemon in this repository or the proto crate, so 90s is a
/// chosen bound: a silent-but-open socket expires into the existing
/// closed-transport reconnect path instead of blocking the reader
/// forever, while any frame at all resets the budget. Expiry is a
/// transport end, so pending waiters fail admission-unknown rather
/// than being told the daemon refused them.
const STREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(90);
/// Broadcast depth for notifications. A subscriber that falls further
/// behind is told its stream lagged rather than silently losing frames.
const NOTIFICATION_CAPACITY: usize = 256;
/// Writer queue depth. Requests are small; a full queue means the
/// daemon stopped reading and the connection is effectively gone.
const WRITER_CAPACITY: usize = 64;
/// First request id this client allocates. Id 1 was the hello handshake.
const FIRST_REQUEST_ID: u64 = 2;
/// Maximum sessions retained in the live cache. Older sessions are
/// evicted whole; their next attach rebuilds the snapshot.
const MAX_CACHED_SESSIONS: usize = 128;
/// Maximum streamed blocks retained per session. The proto fold
/// caps each block's text; this bounds the block count itself.
const MAX_LIVE_BLOCKS: usize = 64;
/// Maximum running-tool tails retained per session.
const MAX_LIVE_TOOLS: usize = 64;
/// Maximum activity line bytes retained per session.
const MAX_ACTIVITY_BYTES: usize = 4 * 1024;
/// Maximum unknown event kinds retained per session as diagnostics.
const MAX_UNKNOWN_EVENTS: usize = 32;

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

/// A staged rewind held in the shared session cache.
///
/// Amaretto's rewind is atomic (fork plus restore in one frame),
/// so the stage/commit split lives here until commit sends it.
/// The cache is inherited across reconnect generations of one
/// connection, so a stage survives a reconnect instead of dying
/// in adapter memory on the connection object.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct StagedRewind {
    /// Boundary message the reader picked.
    pub boundary: identity::MessageId,
    /// Checkpoint commit will send; empty for a conversation-only
    /// stage that resolved none.
    pub checkpoint_id: String,
    /// Turn-boundary seq a conversation-only commit forks at.
    pub fork_seq: i64,
    /// Whether commit restores files or only forks.
    pub files_mode: harness_api::RewindFiles,
}

/// Maximum pending prompts retained per session. A daemon holds
/// one prompt per running turn, but prompts from relayed children
/// can pile up while nobody answers; the bound keeps the map
/// finite and the newest are kept.
const MAX_PENDING_PROMPTS: usize = 16;

/// What the transport last learned about one session.
#[derive(Clone, Debug, Default)]
pub(crate) struct SessionCache {
    /// Session metadata from list, create or attach replies.
    pub meta: Option<SessionMeta>,
    /// Folded live state. This is ephemeral by design, never history.
    pub live: LiveState,
    /// Pending daemon prompts for this session, in arrival order.
    /// Keyed by ownership: a relayed child prompt lives under the
    /// child session that owns it, so two sessions never share a
    /// slot and answering one cannot clobber the other.
    pub prompts: Vec<Prompt>,
    /// Set once the cap has dropped a pending prompt from `prompts`.
    /// After that an id missing from the cache proves nothing: the
    /// daemon may still hold the dropped prompt open.
    pub prompts_evicted: bool,
    /// Staged rewind for this session, when one is staged.
    pub staged_rewind: Option<StagedRewind>,
    /// Last reported core and turn state.
    pub state: Option<SessionState>,
    /// Last reported status.
    pub status: Option<Status>,
    /// Commands the core last pushed for this session. `None`
    /// until a frame carried a list, so an empty catalog the
    /// daemon actually pushed stays distinguishable from never
    /// having been told.
    pub commands: Option<Vec<CommandInfo>>,
    /// Highest committed-event seq seen live or on attach.
    pub last_seq: Option<i64>,
    /// Set when an attach reply proved events were missed, until
    /// [`Transport::take_missed_events`] reports it.
    pub missed_events: bool,
    /// Unknown event kinds retained (bounded, arrival order) so a
    /// future daemon event survives as a diagnostic instead of
    /// silently vanishing.
    pub unknown_events: Vec<String>,
}

impl SessionCache {
    /// The pending prompt with this id, when open.
    pub(crate) fn prompt_by_id(&self, prompt_id: &str) -> Option<&Prompt> {
        self.prompts
            .iter()
            .find(|prompt| prompt.prompt_id == prompt_id)
    }

    /// Records a pending prompt, replacing any earlier frame for
    /// the same id and bounding the retained set to the newest.
    pub(crate) fn note_prompt(&mut self, prompt: Prompt) {
        if let Some(existing) = self
            .prompts
            .iter_mut()
            .find(|pending| pending.prompt_id == prompt.prompt_id)
        {
            *existing = prompt;
            return;
        }
        self.prompts.push(prompt);
        let excess = self.prompts.len().saturating_sub(MAX_PENDING_PROMPTS);
        if excess > 0 {
            self.prompts.drain(..excess);
            self.prompts_evicted = true;
        }
    }

    /// Replaces the retained prompt set with the one an attach
    /// snapshot carried. The snapshot is the daemon's whole
    /// pending set by construction, so the cache is complete
    /// again and any earlier eviction stops forcing attach
    /// round-trips on every lookup.
    pub(crate) fn replace_prompts(&mut self, prompt: Option<&Prompt>) {
        self.prompts.clear();
        if let Some(prompt) = prompt {
            self.prompts.push(prompt.clone());
        }
        self.prompts_evicted = false;
    }
}

#[derive(Default)]
pub(crate) struct SharedState {
    sessions: HashMap<String, SessionCache>,
    /// Session ids in first-seen order, for bounded eviction.
    order: VecDeque<String>,
    /// Why the reader stopped, when it stopped on a bad frame.
    terminal_error: Option<BackendError>,
    /// Highest committed seq seen per session, shared with the
    /// connector so it survives a reconnect that builds a fresh
    /// connection from the same connector.
    seen_seqs: Arc<Mutex<HashMap<String, i64>>>,
}

impl SharedState {
    pub(crate) fn with_seen(seen_seqs: Arc<Mutex<HashMap<String, i64>>>) -> Self {
        Self {
            seen_seqs,
            ..Self::default()
        }
    }

    fn cache_for(&mut self, sid: &str) -> &mut SessionCache {
        if !self.sessions.contains_key(sid) {
            self.order.push_back(sid.to_owned());
            while self.order.len() > MAX_CACHED_SESSIONS {
                match self.order.pop_front() {
                    Some(evicted) if evicted != sid => {
                        self.sessions.remove(&evicted);
                    }
                    Some(_) => {
                        self.order.push_front(sid.to_owned());
                        break;
                    }
                    None => break,
                }
            }
        }
        self.sessions.entry(sid.to_owned()).or_default()
    }
}

/// Bounds one folded live state in place: block and tool counts
/// keep the newest entries, and the activity line keeps its tail.
fn bound_live(live: &mut LiveState) {
    if live.blocks.len() > MAX_LIVE_BLOCKS {
        let excess = live.blocks.len() - MAX_LIVE_BLOCKS;
        live.blocks.drain(..excess);
    }
    if live.tools.len() > MAX_LIVE_TOOLS {
        let excess = live.tools.len() - MAX_LIVE_TOOLS;
        live.tools.drain(..excess);
    }
    if let Some(activity) = &live.activity {
        if activity.len() > MAX_ACTIVITY_BYTES {
            let mut start = activity.len() - MAX_ACTIVITY_BYTES;
            while start < activity.len() && !activity.is_char_boundary(start) {
                start += 1;
            }
            live.activity = Some(activity[start..].to_owned());
        }
    }
}

/// Whether an event kind this build knows. Anything else is kept
/// as a diagnostic; plugin-prefixed kinds are the extension point.
pub(crate) fn is_known_event_kind(kind: &str) -> bool {
    use amaretto_proto::events as e;
    if kind.starts_with(e::PLUGIN_KIND_PREFIX) {
        return true;
    }
    matches!(
        kind,
        e::USER_MESSAGE
            | e::TURN_STARTED
            | e::ASSISTANT_MESSAGE
            | e::TOOL_STARTED
            | e::APPROVAL_REQUESTED
            | e::APPROVAL_RESOLVED
            | e::TOOL_RESULT
            | e::TURN_ENDED
            | e::COMPACTION
            | e::COMPACTION_FAILED
            | e::CONFIG_CHANGED
            | e::NOTICE
            | e::TURN_NOTE
            | e::RESOURCE_STARTED
            | e::RESOURCE_ENDED
            | e::SKILL_INVOKED
            | e::MCP_SERVER_STATE
            | e::QUESTION_ASKED
            | e::QUESTION_ANSWERED
            | e::WAIT_RESOLVED
            | e::SCRIPT_CALL_STARTED
            | e::SCRIPT_CALL_RESULT
            | e::CHECKPOINT
            | e::UNDO
            | e::REWIND
            | e::PLAN_PROPOSED
            | e::PLAN_RESOLVED
            | e::SYS_CORE_STARTED
            | e::SYS_CORE_EXITED
            | e::SYS_FORKED
    )
}

fn note_unknown(cache: &mut SessionCache, kind: &str) {
    if !is_known_event_kind(kind) {
        cache.unknown_events.push(kind.to_owned());
        let excess = cache
            .unknown_events
            .len()
            .saturating_sub(MAX_UNKNOWN_EVENTS);
        if excess > 0 {
            cache.unknown_events.drain(..excess);
        }
    }
}

/// Translates a frame-level reader failure. An oversize frame is
/// the daemon too-large shape; malformed JSON is a decode
/// failure; a truncated or failed stream is transport loss. All
/// three are admission-unknown: none proves the daemon refused.
fn frame_failure(error: &amaretto_proto::codec::FrameError) -> BackendError {
    use amaretto_proto::codec::FrameError;
    match error {
        FrameError::Oversize(len) => BackendError {
            kind: ErrorKind::Unknown,
            status: None,
            message: format!("amaretto sent a {len}-byte frame over the size limit"),
            too_large: true,
            conflicts: Vec::new(),
        },
        FrameError::BadFrame(detail) => BackendError::decode(format!(
            "amaretto sent a malformed frame: {}",
            bounded(detail)
        )),
        FrameError::ZeroLength => BackendError::decode("amaretto sent a zero-length frame"),
        FrameError::Truncated | FrameError::Io(_) => {
            BackendError::new(ErrorKind::Transport, "amaretto connection closed mid-frame")
        }
    }
}

/// A reply body, already translated for the harness contract.
type Reply = Result<Value, BackendError>;

/// Frame type of the notification the reader makes from an attach reply. The
/// daemon never sends it. Its body is the reply's live state, and it takes the
/// reply's place among the live frames: every frame before it is part of the
/// state, and none after it is.
pub(crate) const ATTACH_LIVE: &str = "client.attach-live";

/// A request waiting for its reply.
#[derive(Debug)]
struct Waiter {
    reply: oneshot::Sender<Reply>,
    /// The session, when the request attaches to one.
    attach: Option<String>,
}

/// Live state from attaches that nobody was subscribed to hear about.
type EarlyAttaches = Arc<Mutex<HashMap<String, RawNotif>>>;

/// Handle to the reader and writer tasks of one connection.
#[derive(Clone)]
pub(crate) struct Transport {
    writer: mpsc::Sender<Envelope>,
    pending: Arc<Mutex<HashMap<u64, Waiter>>>,
    next_id: Arc<AtomicU64>,
    /// Shared with the reader and writer tasks so the sender is
    /// dropped when the connection ends. Dropping the last sender
    /// closes the broadcast channel, which wakes every event source
    /// waiting on it instead of leaving it blocked on a dead socket.
    notifications: Arc<Mutex<Option<broadcast::Sender<RawNotif>>>>,
    early_attaches: EarlyAttaches,
    shared: Arc<Mutex<SharedState>>,
    closed: Arc<AtomicBool>,
    shutdown: watch::Sender<bool>,
}

/// Closes the notification channel by dropping its only sender.
fn close_notifications(slot: &Arc<Mutex<Option<broadcast::Sender<RawNotif>>>>) {
    if let Ok(mut slot) = slot.lock() {
        slot.take();
    }
}

/// Sends one notification to every current subscriber. No subscribers
/// or an already closed channel is not an error here.
fn send_notification(
    slot: &Arc<Mutex<Option<broadcast::Sender<RawNotif>>>>,
    notification: RawNotif,
) {
    if let Ok(slot) = slot.lock() {
        if let Some(sender) = slot.as_ref() {
            drop(sender.send(notification));
        }
    }
}

/// Puts an attach reply's live state in line with the live frames, or keeps it
/// for the first subscriber when there is none yet.
///
/// Both locks are held across the send, as they are in
/// [`Transport::subscribe`], so a subscriber gets the state exactly once.
fn send_attach_live(
    slot: &Arc<Mutex<Option<broadcast::Sender<RawNotif>>>>,
    early: &EarlyAttaches,
    sid: &str,
    reply: &Value,
) {
    let Some(live) = reply.get("live") else {
        return;
    };
    let commands = reply
        .get("commands")
        .cloned()
        .unwrap_or_else(|| Value::Array(Vec::new()));
    let notification = RawNotif {
        t: ATTACH_LIVE.to_owned(),
        sid: Some(sid.to_owned()),
        body: serde_json::json!({ "live": live, "commands": commands }),
    };
    if let (Ok(slot), Ok(mut early)) = (slot.lock(), early.lock()) {
        let Some(sender) = slot.as_ref() else {
            return;
        };
        if let Err(broadcast::error::SendError(unheard)) = sender.send(notification) {
            early.insert(sid.to_owned(), unheard);
        }
    }
}

/// Records the highest committed seq seen for one session. `reset`
/// replaces the remembered value instead of taking the maximum, for
/// an attach that proved the log was replaced by a shorter one.
fn record_seen(seen_seqs: &Arc<Mutex<HashMap<String, i64>>>, sid: &str, seq: i64, reset: bool) {
    let Ok(mut seen) = seen_seqs.lock() else {
        return;
    };
    if reset {
        seen.insert(sid.to_owned(), seq);
    } else {
        seen.entry(sid.to_owned())
            .and_modify(|current| *current = (*current).max(seq))
            .or_insert(seq);
    }
}

/// Whether an attach reply leaves committed events after `previous`
/// unseen. A lower reported `last_seq` than the one already held is a
/// different log; a higher one needs the replayed range to start at
/// the next seq and reach the reported last seq.
fn attach_missed_events(previous: Option<i64>, attach: &SessionAttachRes) -> bool {
    let Some(previous) = previous else {
        return false;
    };
    let current = attach.session.last_seq;
    if current < previous {
        return true;
    }
    if current == previous {
        return false;
    }
    let Some(first) = attach.events.iter().map(|event| event.seq).min() else {
        return true;
    };
    let last = attach
        .events
        .iter()
        .map(|event| event.seq)
        .max()
        .unwrap_or(current);
    first > previous + 1 || last < current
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
        "bad_frame" => BackendError::decode(text),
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
            conflicts: Vec::new(),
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

/// The terminal error a locally shut down transport reports:
/// admission is unknown, exactly like a lost connection.
fn local_shutdown_error() -> BackendError {
    BackendError::new(
        ErrorKind::Transport,
        "amaretto transport was shut down locally",
    )
}

/// Resolves when the shutdown watch fires (or every sender is
/// gone, which ends this generation just the same).
async fn wait_shutdown(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    drop(rx.changed().await);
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

fn pending_poison() -> BackendError {
    BackendError::new(ErrorKind::Transport, "amaretto transport lock poisoned")
}

fn shared_poison() -> BackendError {
    BackendError::new(ErrorKind::Transport, "amaretto shared-state lock poisoned")
}

/// Locks the pending-waiter map. Poison is an error, never
/// recovered by reaching inside the mutex: the waiter whose
/// lock this is fails with that error, and the generation is
/// closed so every other waiter wakes through the shutdown
/// watch in request_with_timeout rather than through the
/// (untouchable) map.
fn lock_pending(
    pending: &Mutex<HashMap<u64, Waiter>>,
) -> Result<std::sync::MutexGuard<'_, HashMap<u64, Waiter>>, BackendError> {
    pending.lock().map_err(|_| pending_poison())
}

/// Records an attach reply as the cache for its session. The reader calls
/// this in arrival order: applied later, by the task that asked, the reply
/// would overwrite newer frames, such as a question asked just after it.
///
/// `first` marks the first attach of `sid` on this connection. Only that one
/// can reveal events missed while nothing was connected.
///
/// Returns false when the shared lock is poisoned, as [`update_shared`] does.
fn apply_attach(
    shared: &Arc<Mutex<SharedState>>,
    sid: &str,
    attach: SessionAttachRes,
    first: bool,
) -> bool {
    let Ok(mut state) = shared.lock() else {
        return false;
    };
    let seen_seqs = Arc::clone(&state.seen_seqs);
    let previous = if first {
        state
            .sessions
            .get(sid)
            .and_then(|cache| cache.last_seq)
            .or_else(|| {
                seen_seqs
                    .lock()
                    .ok()
                    .and_then(|seen| seen.get(sid).copied())
            })
    } else {
        None
    };
    let missed = attach_missed_events(previous, &attach);
    let current = attach.session.last_seq;
    let reset = previous.is_some_and(|seen| current < seen);
    let cache = state.cache_for(sid);
    cache.missed_events |= missed;
    let newest = attach
        .events
        .iter()
        .map(|event| event.seq)
        .fold(current, i64::max);
    let next_seq = if reset {
        current
    } else {
        cache.last_seq.map_or(newest, |seen| seen.max(newest))
    };
    cache.last_seq = Some(next_seq);
    record_seen(&seen_seqs, sid, next_seq, reset);
    for event in &attach.events {
        note_unknown(cache, &event.kind);
    }
    cache.replace_prompts(attach.prompt.as_ref());
    cache.meta = Some(attach.session);
    cache.live = attach.live;
    bound_live(&mut cache.live);
    cache.state = Some(attach.state);
    cache.status = attach.status;
    cache.commands = Some(attach.commands);
    true
}

fn update_shared(shared: &Arc<Mutex<SharedState>>, frame: &Envelope) -> bool {
    // False when the shared lock is poisoned: the caller (the
    // reader task) ends the generation with a terminal error
    // instead of folding into a cache a panic may have torn.
    let Ok(mut state) = shared.lock() else {
        return false;
    };
    match frame.t.as_str() {
        amaretto_proto::client::EVENT => {
            if let (Some(sid), Ok(notif)) = (
                &frame.sid,
                serde_json::from_value::<EventNotif>(frame.body.clone()),
            ) {
                let seen_seqs = Arc::clone(&state.seen_seqs);
                let cache = state.cache_for(sid);
                cache.last_seq = Some(
                    cache
                        .last_seq
                        .map_or(notif.event.seq, |seen| seen.max(notif.event.seq)),
                );
                if let Some(seq) = cache.last_seq {
                    record_seen(&seen_seqs, sid, seq, false);
                }
                note_unknown(cache, &notif.event.kind);
                amaretto_proto::live::on_event(&mut cache.live, &notif.event);
                bound_live(&mut cache.live);
            }
        }
        amaretto_proto::client::LIVE => {
            if let (Some(sid), Ok(notif)) = (
                &frame.sid,
                serde_json::from_value::<LiveNotif>(frame.body.clone()),
            ) {
                let cache = state.cache_for(sid);
                amaretto_proto::live::fold(&mut cache.live, &notif.live);
                bound_live(&mut cache.live);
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
                state.cache_for(&key).note_prompt(notif.prompt);
            }
        }
        amaretto_proto::client::PROMPT_RESOLVED => {
            if let Ok(notif) = serde_json::from_value::<PromptResolvedNotif>(frame.body.clone()) {
                // Prompt ids are only unique inside one session;
                // a resolution naming a session evicts there only.
                // A frame naming no session cannot say which cache
                // owns the prompt, so it keeps the wide eviction.
                match &frame.sid {
                    Some(sid) => {
                        if let Some(cache) = state.sessions.get_mut(sid) {
                            cache
                                .prompts
                                .retain(|prompt| prompt.prompt_id != notif.prompt_id);
                        }
                    }
                    None => {
                        for cache in state.sessions.values_mut() {
                            cache
                                .prompts
                                .retain(|prompt| prompt.prompt_id != notif.prompt_id);
                        }
                    }
                }
            }
        }
        amaretto_proto::client::STATE => {
            if let (Some(sid), Ok(notif)) = (
                &frame.sid,
                serde_json::from_value::<StateNotif>(frame.body.clone()),
            ) {
                state.cache_for(sid).state = Some(notif.state);
            }
        }
        amaretto_proto::client::STATUS => {
            if let (Some(sid), Ok(notif)) = (
                &frame.sid,
                serde_json::from_value::<StatusNotif>(frame.body.clone()),
            ) {
                state.cache_for(sid).status = Some(notif.status);
            }
        }
        amaretto_proto::client::COMMANDS => {
            // A sid-less COMMANDS frame is dropped entirely, and
            // that is the right call: the body carries no session
            // id, so the envelope sid is the only attribution, and
            // the daemon always stamps it. Guessing a session (or
            // applying the list everywhere) would put one session's
            // commands on another, which is exactly the stale
            // cross-session state the per-session cache exists to
            // prevent. Dropping loses only this update; the next
            // stamped frame or attach repopulates the session. The
            // prompt handling elsewhere in this function is
            // different because the prompt body itself carries
            // sid/via_child attribution, so its fallback is still
            // reading the payload rather than guessing a catalog
            // owner, and a dropped prompt would lose a required
            // answer instead of just a stale catalog.
            if let Ok(notif) = serde_json::from_value::<CommandsNotif>(frame.body.clone()) {
                if let Some(sid) = &frame.sid {
                    state.cache_for(sid).commands = Some(notif.commands);
                }
            }
        }
        _ => {}
    }
    true
}

impl Transport {
    /// Splits the post-hello stream and spawns the reader and writer.
    #[cfg(test)]
    pub(crate) fn spawn(stream: UnixStream) -> Self {
        Self::spawn_with_shared(stream, Arc::new(Mutex::new(SharedState::default())))
    }

    /// The cache shared across reconnect generations of one connection.
    pub(crate) fn shared_state(&self) -> Arc<Mutex<SharedState>> {
        Arc::clone(&self.shared)
    }

    /// Like spawn, but inherits a previous generation cache so a
    /// reconnect keeps seq memory and retained diagnostics.
    pub(crate) fn spawn_with_shared(stream: UnixStream, shared: Arc<Mutex<SharedState>>) -> Self {
        Self::spawn_with_idle_timeout(stream, shared, STREAM_IDLE_TIMEOUT)
    }

    /// Like [`Self::spawn_with_shared`], with an explicit bound on how
    /// long the reader waits for the next frame. Expiry ends the
    /// transport exactly like a closed stream: pending waiters fail
    /// admission-unknown and `is_closed` starts reporting true, so
    /// the reconnect path takes over.
    pub(crate) fn spawn_with_idle_timeout(
        stream: UnixStream,
        shared: Arc<Mutex<SharedState>>,
        idle_timeout: Duration,
    ) -> Self {
        let (read_half, mut write_half) = tokio::io::split(stream);
        let (writer_tx, mut writer_rx) = mpsc::channel::<Envelope>(WRITER_CAPACITY);
        let (notif_tx, _) = broadcast::channel::<RawNotif>(NOTIFICATION_CAPACITY);
        let notifications = Arc::new(Mutex::new(Some(notif_tx)));
        let early_attaches = EarlyAttaches::default();
        let pending: Arc<Mutex<HashMap<u64, Waiter>>> = Arc::new(Mutex::new(HashMap::new()));
        // A poisoned shared lock is never reached inside and
        // never panicked on (spawn runs inside the reconnect
        // caller): this generation is born closed below, so
        // its first request fails with the poison error and
        // the reconnect surfaces it instead of handing out a
        // transport over a torn cache.
        let shared_poisoned = match shared.lock() {
            Ok(mut state) => {
                state.terminal_error = None;
                false
            }
            Err(_) => true,
        };
        let closed = Arc::new(AtomicBool::new(false));
        let (shutdown_tx, _) = watch::channel(false);
        {
            let closed = Arc::clone(&closed);
            let notifications = Arc::clone(&notifications);
            let mut shutdown_rx = shutdown_tx.subscribe();
            tokio::spawn(async move {
                loop {
                    let envelope = tokio::select! {
                        biased;
                        _ = wait_shutdown(&mut shutdown_rx) => break,
                        next = writer_rx.recv() => match next {
                            Some(envelope) => envelope,
                            None => break,
                        },
                    };
                    // Race the write against shutdown: a daemon
                    // that stopped reading would otherwise wedge
                    // this task in write_all forever, past
                    // mark_closed, leaking the half-open socket.
                    let written = tokio::select! {
                        biased;
                        _ = wait_shutdown(&mut shutdown_rx) => break,
                        written = amaretto_proto::codec::write_frame(&mut write_half, &envelope) => written,
                    };
                    if written.is_err() {
                        closed.store(true, Ordering::SeqCst);
                        close_notifications(&notifications);
                        break;
                    }
                }
            });
        }
        {
            let pending = Arc::clone(&pending);
            let shared = Arc::clone(&shared);
            let closed = Arc::clone(&closed);
            let notifications = Arc::clone(&notifications);
            let early_attaches = Arc::clone(&early_attaches);
            let mut shutdown_rx = shutdown_tx.subscribe();
            let shutdown_tx = shutdown_tx.clone();
            tokio::spawn(async move {
                let mut read_half = read_half;
                let mut attached = HashSet::new();
                let terminal: BackendError = loop {
                    // A local shutdown wins over a frame that is
                    // still in flight: this generation is being
                    // replaced, and folding its late frames into
                    // the shared cache (or broadcasting them to
                    // its old subscribers) would corrupt the
                    // replacement generation that inherits both.
                    let read = tokio::select! {
                        biased;
                        _ = wait_shutdown(&mut shutdown_rx) => {
                            break local_shutdown_error();
                        }
                        read = tokio::time::timeout(
                            idle_timeout,
                            amaretto_proto::codec::read_frame(&mut read_half),
                        ) => read,
                    };
                    match read {
                        Err(_) => {
                            break BackendError::new(
                                ErrorKind::Transport,
                                "amaretto connection went silent; treating it as closed",
                            );
                        }
                        Ok(Ok(Some(frame))) => {
                            if *shutdown_rx.borrow() {
                                break local_shutdown_error();
                            }
                            if frame.t == "reply" {
                                if let Some(id) = frame.id {
                                    let waiter = match lock_pending(&pending) {
                                        Ok(mut map) => map.remove(&id),
                                        Err(error) => break error,
                                    };
                                    if let Some(waiter) = waiter {
                                        let reply = decode_reply(&frame.body);
                                        if let (Some(sid), Ok(body)) = (&waiter.attach, &reply) {
                                            // A reply that does not decode is
                                            // reported by the task that asked.
                                            if let Ok(attach) = SessionAttachRes::deserialize(body)
                                            {
                                                let first = attached.insert(sid.clone());
                                                if !apply_attach(&shared, sid, attach, first) {
                                                    break shared_poison();
                                                }
                                            }
                                            send_attach_live(
                                                &notifications,
                                                &early_attaches,
                                                sid,
                                                body,
                                            );
                                        }
                                        // The receiver may already be gone; a closed channel is not an error here.
                                        drop(waiter.reply.send(reply));
                                    }
                                }
                                continue;
                            }
                            if !update_shared(&shared, &frame) {
                                break BackendError::new(
                                    ErrorKind::Transport,
                                    "amaretto shared-state lock poisoned",
                                );
                            }
                            send_notification(
                                &notifications,
                                RawNotif {
                                    t: frame.t.clone(),
                                    sid: frame.sid.clone(),
                                    body: frame.body.clone(),
                                },
                            );
                        }
                        Ok(Ok(None)) => {
                            break BackendError::new(
                                ErrorKind::Transport,
                                "amaretto connection closed",
                            );
                        }
                        Ok(Err(error)) => break frame_failure(&error),
                    }
                };
                // Record the terminal error when the shared
                // lock allows it; on poison the record is
                // skipped (never reach inside) and
                // terminal_error() surfaces the poison error
                // itself. Closed is flagged before waking
                // anyone, and waiters are woken by draining
                // the pending map or, if that lock is poisoned
                // too, by the shutdown watch their request
                // future also selects on.
                if let Ok(mut state) = shared.lock() {
                    state.terminal_error = Some(terminal.clone());
                }
                closed.store(true, Ordering::SeqCst);
                close_notifications(&notifications);
                match lock_pending(&pending) {
                    Ok(mut map) => {
                        for (_, waiter) in map.drain() {
                            // The receiver may already be gone; a closed channel is not an error here.
                            drop(waiter.reply.send(Err(terminal.clone())));
                        }
                    }
                    Err(_) => {
                        // The receiver may already be gone; a closed channel is not an error here.
                        let _ = shutdown_tx.send(true);
                    }
                }
            });
        }
        let generation = Self {
            writer: writer_tx,
            pending,
            next_id: Arc::new(AtomicU64::new(FIRST_REQUEST_ID)),
            notifications,
            early_attaches,
            shared,
            closed,
            shutdown: shutdown_tx,
        };
        if shared_poisoned {
            generation.mark_closed();
        }
        generation
    }

    /// Whether the reader task has seen the connection end.
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// Shuts this generation down for real, so the next caller
    /// reconnects rather than reusing a transport that missed a
    /// re-attach. The reader and writer tasks are signalled to
    /// stop, pending waiters fail admission-unknown, and no
    /// frame this generation still receives can fold into the
    /// shared cache or reach its old subscribers: an orphaned
    /// reader from a refused re-attach must not outlive the
    /// generation that replaced it.
    pub(crate) fn mark_closed(&self) {
        self.closed.store(true, Ordering::SeqCst);
        // Closing the notification channel ends every event source
        // subscribed to this generation before the tasks wind down.
        close_notifications(&self.notifications);
        // The receiver may already be gone; a closed channel is not an error here.
        let _ = self.shutdown.send(true);
        // Waiters wake here by drain when the pending lock
        // allows it, and otherwise through the shutdown
        // watch sent above, which their request future also
        // selects on. A poisoned map is never reached inside
        // and never panicked on.
        if let Ok(mut pending) = lock_pending(&self.pending) {
            for (_, waiter) in pending.drain() {
                // The receiver may already be gone; a closed channel is not an error here.
                drop(waiter.reply.send(Err(local_shutdown_error())));
            }
        }
    }

    /// Why the reader stopped, when it stopped on a bad frame or EOF.
    pub(crate) fn terminal_error(&self) -> Option<BackendError> {
        // A poisoned shared lock surfaces as the poison error
        // itself, never as a healthy-looking None.
        match self.shared.lock() {
            Ok(state) => state.terminal_error.clone(),
            Err(_) => Some(shared_poison()),
        }
    }

    /// Subscribes to future notification frames, and returns the
    /// [`ATTACH_LIVE`] ones that came before anybody listened. A transport
    /// whose notification channel is already closed yields an immediately
    /// closed receiver, so the event source ends instead of hanging.
    pub(crate) fn subscribe(&self) -> (broadcast::Receiver<RawNotif>, Vec<RawNotif>) {
        if let (Ok(slot), Ok(mut early)) = (self.notifications.lock(), self.early_attaches.lock()) {
            if let Some(sender) = slot.as_ref() {
                let early = early.drain().map(|(_, live)| live).collect();
                return (sender.subscribe(), early);
            }
        }
        let (sender, receiver) = broadcast::channel(1);
        drop(sender);
        (receiver, Vec::new())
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
        self.request_with_timeout(t, sid, body, REQUEST_TIMEOUT)
            .await
    }

    /// Sends one request with an explicit reply budget. Settlement
    /// is first-wins: a reply that loses the race (timeout, lost
    /// ack, or a duplicate) can never settle the waiter twice, and
    /// a late or duplicate reply finds no waiter and is dropped.
    /// A timeout or a lost ack is admission-unknown, never a claim
    /// that the daemon refused the request.
    pub(crate) async fn request_with_timeout(
        &self,
        t: &str,
        sid: Option<&str>,
        body: Value,
        budget: Duration,
    ) -> Result<(u64, Value), BackendError> {
        // A caller cancelling this future (dropping it while the
        // writer queue is full) never runs the timeout/send-error
        // cleanup below, and no reply will ever arrive to remove
        // the waiter. The guard removes it on drop, including
        // cancellation of the outer future.
        struct PendingGuard {
            pending: Arc<Mutex<HashMap<u64, Waiter>>>,
            id: u64,
        }
        impl Drop for PendingGuard {
            fn drop(&mut self) {
                // Never panic in drop (it may run during
                // unwinding, where a panic aborts) and never
                // reach inside a poisoned map: if the lock is
                // poisoned the entry stays, unreachable, in a
                // generation that is being closed anyway; the
                // waiter this guard belonged to is the dropping
                // caller itself, so nobody is stranded by it.
                if let Ok(mut pending) = lock_pending(&self.pending) {
                    pending.remove(&self.id);
                }
            }
        }
        if self.is_closed() {
            return Err(self.terminal_error().unwrap_or_else(|| {
                BackendError::new(ErrorKind::Transport, "amaretto connection is closed")
            }));
        }
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        match lock_pending(&self.pending) {
            Ok(mut pending) => {
                let attach = (t == amaretto_proto::client::SESSION_ATTACH)
                    .then(|| sid.map(str::to_owned))
                    .flatten();
                pending.insert(id, Waiter { reply: tx, attach });
            }
            Err(error) => {
                self.mark_closed();
                return Err(error);
            }
        }
        let _guard = PendingGuard {
            pending: Arc::clone(&self.pending),
            id,
        };
        let envelope = Envelope::request(t, id, sid.map(str::to_owned), body);
        // The budget covers the writer send as well as the wait for
        // the reply: a saturated writer queue is the daemon not
        // reading, and the caller stops waiting on the same clock
        // either way.
        let send_and_wait = async {
            if self.writer.send(envelope).await.is_err() {
                if let Ok(mut pending) = lock_pending(&self.pending) {
                    pending.remove(&id);
                } else {
                    self.mark_closed();
                }
                return Err(BackendError::new(
                    ErrorKind::Transport,
                    "amaretto connection is closed",
                ));
            }
            // Also wake on the shutdown watch: when the
            // pending map cannot be drained (its lock is
            // poisoned), this select is how waiters still get
            // their terminal error instead of waiting out
            // their budget.
            let mut shutdown_rx = self.shutdown.subscribe();
            tokio::select! {
                biased;
                _ = wait_shutdown(&mut shutdown_rx) => {
                    Err(local_shutdown_error())
                }
                reply = rx => match reply {
                    Ok(reply) => reply.map(|value| (id, value)),
                    Err(_) => Err(BackendError::new(
                        ErrorKind::Transport,
                        "amaretto connection is closed",
                    )),
                },
            }
        };
        match tokio::time::timeout(budget, send_and_wait).await {
            Ok(result) => result,
            Err(_) => {
                if let Ok(mut pending) = lock_pending(&self.pending) {
                    pending.remove(&id);
                } else {
                    self.mark_closed();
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

    /// Whether an attach reply since the last call proved that events of
    /// `sid` were missed, which asks the runtime to re-read its history.
    pub(crate) fn take_missed_events(&self, sid: &str) -> Result<bool, BackendError> {
        let Ok(mut state) = self.shared.lock() else {
            self.mark_closed();
            return Err(shared_poison());
        };
        Ok(state
            .sessions
            .get_mut(sid)
            .is_some_and(|cache| std::mem::take(&mut cache.missed_events)))
    }

    /// The cached snapshot for one session, when any frame named it.
    pub(crate) fn session_cache(&self, sid: &str) -> Result<Option<SessionCache>, BackendError> {
        let Ok(state) = self.shared.lock() else {
            self.mark_closed();
            return Err(shared_poison());
        };
        Ok(state.sessions.get(sid).cloned())
    }

    /// Records the staged rewind of one session in the shared
    /// cache, which a reconnect generation inherits.
    pub(crate) fn set_staged_rewind(
        &self,
        sid: &str,
        staged: StagedRewind,
    ) -> Result<(), BackendError> {
        let Ok(mut state) = self.shared.lock() else {
            self.mark_closed();
            return Err(shared_poison());
        };
        state.cache_for(sid).staged_rewind = Some(staged);
        Ok(())
    }

    /// The staged rewind of one session, when one is staged.
    pub(crate) fn staged_rewind(&self, sid: &str) -> Result<Option<StagedRewind>, BackendError> {
        Ok(self
            .session_cache(sid)?
            .and_then(|cache| cache.staged_rewind))
    }

    /// Drops the staged rewind of one session, when one is staged.
    pub(crate) fn clear_staged_rewind(&self, sid: &str) -> Result<(), BackendError> {
        let Ok(mut state) = self.shared.lock() else {
            self.mark_closed();
            return Err(shared_poison());
        };
        if let Some(cache) = state.sessions.get_mut(sid) {
            cache.staged_rewind = None;
        }
        Ok(())
    }

    /// Highest committed seq seen for one session, when any frame named it.
    pub(crate) fn last_seen_seq(&self, sid: &str) -> Result<Option<i64>, BackendError> {
        Ok(self.session_cache(sid)?.and_then(|cache| cache.last_seq))
    }

    /// The first-seen cached session whose metadata names
    /// `directory` as its working directory, when one is cached.
    /// Location-keyed catalog reads (agents, MCP, file search)
    /// bridge through a session in that directory because the
    /// daemon answers those frames per session, never per
    /// directory.
    pub(crate) fn session_in_directory(
        &self,
        directory: &str,
    ) -> Result<Option<String>, BackendError> {
        let Ok(state) = self.shared.lock() else {
            self.mark_closed();
            return Err(shared_poison());
        };
        Ok(state
            .order
            .iter()
            .find(|sid| {
                state
                    .sessions
                    .get(sid.as_str())
                    .and_then(|cache| cache.meta.as_ref())
                    .is_some_and(|meta| meta.cwd == directory)
            })
            .cloned())
    }

    /// The command list pushed for one session, when a frame
    /// carried one for it. Directory-keyed reads bridge through
    /// a session in the directory, so they must not fall back to
    /// whichever session pushed last.
    pub(crate) fn commands_for_session(
        &self,
        sid: &str,
    ) -> Result<Option<Vec<CommandInfo>>, BackendError> {
        Ok(self.session_cache(sid)?.and_then(|cache| cache.commands))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use amaretto_proto::codec::FrameError;
    use amaretto_proto::errors::ALL_ERROR_CODES;
    use amaretto_proto::live::LiveBlock;
    use amaretto_proto::live::LiveTool;
    use serde_json::json;
    use tokio::io::AsyncWriteExt as _;

    fn expected_kind(code: &str) -> ErrorKind {
        match code {
            "bad_frame" => ErrorKind::Decode,
            "bad_request" => ErrorKind::InvalidRequest,
            "unknown_type" | "protocol_mismatch" | "is_directory" | "binary" => {
                ErrorKind::Incompatible
            }
            "not_found" | "provider_not_found" => ErrorKind::NotFound,
            "busy" => ErrorKind::Busy,
            "outside_roots" | "conflict" => ErrorKind::Conflict,
            "too_large" => ErrorKind::Unknown,
            "timeout" => ErrorKind::Timeout,
            "cancelled" => ErrorKind::Cancelled,
            "auth_missing" | "forbidden_header" | "forbidden_destination" => ErrorKind::Forbidden,
            "io" | "http" | "core_unavailable" | "unavailable" | "internal" => {
                ErrorKind::ServerFailure
            }
            _ => ErrorKind::Unknown,
        }
    }

    #[test]
    fn every_daemon_error_code_maps_to_a_kind() {
        for code in ALL_ERROR_CODES {
            let error = daemon_error(code.as_str(), "detail");
            assert_eq!(error.kind, expected_kind(code.as_str()), "{code}");
            assert_eq!(error.too_large, code.as_str() == "too_large", "{code}");
        }
        let unknown = daemon_error("some_future_code", "detail");
        assert_eq!(unknown.kind, ErrorKind::Unknown);
        assert!(unknown.kind.admission_unknown());
    }

    #[test]
    fn frame_failures_map_without_panicking() {
        let oversize = frame_failure(&FrameError::Oversize(9_000_000));
        assert!(oversize.too_large);
        assert_eq!(oversize.kind, ErrorKind::Unknown);
        let bad = frame_failure(&FrameError::BadFrame("not json".to_owned()));
        assert_eq!(bad.kind, ErrorKind::Decode);
        assert_eq!(
            frame_failure(&FrameError::ZeroLength).kind,
            ErrorKind::Decode
        );
        assert_eq!(
            frame_failure(&FrameError::Truncated).kind,
            ErrorKind::Transport
        );
    }

    #[test]
    fn live_cache_is_bounded_and_keeps_the_newest() {
        let mut state = SharedState::default();
        for index in 0..(MAX_CACHED_SESSIONS + 10) {
            state.cache_for(&format!("s-{index}"));
        }
        assert_eq!(state.sessions.len(), MAX_CACHED_SESSIONS);
        assert!(!state.sessions.contains_key("s-0"));
        assert!(state.sessions.contains_key("s-10"));
        let mut live = LiveState {
            activity: Some("x".repeat(MAX_ACTIVITY_BYTES * 2)),
            message_id: None,
            blocks: (0..100u32)
                .map(|block_index| LiveBlock {
                    block_index,
                    block_type: "text".to_owned(),
                    text: "t".to_owned(),
                    tool_name: None,
                    tool_call_id: None,
                })
                .collect(),
            tools: (0..100u32)
                .map(|index| LiveTool {
                    tool_call_id: format!("call-{index}"),
                    tail: "t".to_owned(),
                })
                .collect(),
            tasks: Vec::new(),
        };
        bound_live(&mut live);
        assert_eq!(live.blocks.len(), MAX_LIVE_BLOCKS);
        assert_eq!(live.blocks[0].block_index, 36);
        assert_eq!(live.tools.len(), MAX_LIVE_TOOLS);
        assert_eq!(live.tools[0].tool_call_id, "call-36");
        assert_eq!(live.tools[64 - 1].tool_call_id, "call-99");
        assert!(live.activity.expect("activity").len() <= MAX_ACTIVITY_BYTES);
    }

    #[test]
    fn stream_reset_replaces_folded_live_state() {
        let shared = Arc::new(Mutex::new(SharedState::default()));
        let live_frame = |live: amaretto_proto::live::LiveFrame| {
            Envelope::notify(
                amaretto_proto::client::LIVE,
                Some("s-1".to_owned()),
                serde_json::to_value(amaretto_proto::client::LiveNotif { live })
                    .expect("live notif serialises"),
            )
        };
        let delta = |text: &str| {
            live_frame(amaretto_proto::live::LiveFrame::StreamDelta {
                block_index: 0,
                block_type: "text".to_owned(),
                text: text.to_owned(),
                tool_name: None,
                tool_call_id: None,
            })
        };
        update_shared(&shared, &delta("attempt one"));
        {
            let state = shared.lock().expect("lock");
            let cache = state.sessions.get("s-1").expect("cache");
            assert_eq!(cache.live.blocks.len(), 1);
            assert_eq!(cache.live.blocks[0].text, "attempt one");
        }
        update_shared(
            &shared,
            &live_frame(amaretto_proto::live::LiveFrame::StreamReset),
        );
        update_shared(&shared, &delta("after reset"));
        let state = shared.lock().expect("lock");
        let cache = state.sessions.get("s-1").expect("cache");
        assert_eq!(
            cache.live.blocks.len(),
            1,
            "reset replaced the folded blocks, not appended to them: {:?}",
            cache.live.blocks
        );
        assert_eq!(cache.live.blocks[0].text, "after reset");
        assert!(
            !cache.live.blocks[0].text.contains("attempt one"),
            "pre-reset text must be gone: {:?}",
            cache.live.blocks[0].text
        );
    }

    #[test]
    fn unknown_events_are_retained_and_seq_is_tracked() {
        let shared = Arc::new(Mutex::new(SharedState::default()));
        let frame = Envelope::notify(
            amaretto_proto::client::EVENT,
            Some("s-1".to_owned()),
            serde_json::json!({"event": {"seq": 7, "ts": "2026-01-01T00:00:07.000Z", "kind": "future.thing", "payload": {}}}),
        );
        update_shared(&shared, &frame);
        let state = shared.lock().expect("lock");
        let cache = state.sessions.get("s-1").expect("cache");
        assert_eq!(cache.last_seq, Some(7));
        assert_eq!(cache.unknown_events, vec!["future.thing".to_owned()]);
    }

    #[test]
    fn prompt_eviction_marks_the_cache_incomplete() {
        use amaretto_proto::client::PromptKind;
        let prompt = |prompt_id: &str| Prompt {
            prompt_id: prompt_id.to_owned(),
            tool_call_id: "call".to_owned(),
            title: "Run?".to_owned(),
            detail: "ls".to_owned(),
            choices: Vec::new(),
            kind: PromptKind::Approval,
            allow_text: false,
            text_placeholder: None,
            timeout_s: None,
            via_child: None,
            questions: Vec::new(),
        };
        let mut cache = SessionCache::default();
        cache.note_prompt(prompt("p-first"));
        assert!(!cache.prompts_evicted, "a cache under the cap is complete");
        for n in 0..MAX_PENDING_PROMPTS {
            cache.note_prompt(prompt(&format!("p-{n}")));
        }
        assert_eq!(cache.prompts.len(), MAX_PENDING_PROMPTS);
        assert!(
            cache.prompt_by_id("p-first").is_none(),
            "the oldest is dropped"
        );
        assert!(
            cache.prompts_evicted,
            "a dropped prompt must leave the cache marked incomplete"
        );
    }

    #[test]
    fn an_attach_replacement_resets_prompts_evicted() {
        use amaretto_proto::client::PromptKind;
        let prompt = |prompt_id: &str| Prompt {
            prompt_id: prompt_id.to_owned(),
            tool_call_id: "call".to_owned(),
            title: "Run?".to_owned(),
            detail: "ls".to_owned(),
            choices: Vec::new(),
            kind: PromptKind::Approval,
            allow_text: false,
            text_placeholder: None,
            timeout_s: None,
            via_child: None,
            questions: Vec::new(),
        };
        let mut cache = SessionCache::default();
        for n in 0..=MAX_PENDING_PROMPTS {
            cache.note_prompt(prompt(&format!("p-{n}")));
        }
        assert!(cache.prompts_evicted, "over the cap evicts");
        cache.replace_prompts(Some(&prompt("p-current")));
        assert!(
            !cache.prompts_evicted,
            "an attach that fully replaces the set makes the cache complete again"
        );
        assert_eq!(cache.prompts.len(), 1);
        assert!(cache.prompt_by_id("p-current").is_some());
        cache.replace_prompts(None);
        assert!(
            !cache.prompts_evicted && cache.prompts.is_empty(),
            "an attach carrying no prompt is complete and empty"
        );
    }

    #[tokio::test]
    async fn mark_closed_stops_the_reader_instead_of_orphaning_it() {
        let (client_stream, mut server_stream) = UnixStream::pair().expect("pair");
        let transport = Transport::spawn(client_stream);
        let (mut notifications, _) = transport.subscribe();
        let server = tokio::spawn(async move {
            let _request = server_reads_one(&mut server_stream).await;
            tokio::time::sleep(Duration::from_millis(150)).await;
            // Late frame from the dying generation: a committed
            // event a replacement generation must never fold in.
            let frame = Envelope::notify(
                amaretto_proto::client::EVENT,
                Some("s-1".to_owned()),
                serde_json::json!({"event": {"seq": 42, "ts": "2026-01-01T00:00:42.000Z", "kind": "future.thing", "payload": {}}}),
            );
            // The peer may already have hung up; a failed write is not an error here.
            drop(amaretto_proto::codec::write_frame(&mut server_stream, &frame).await);
            tokio::time::sleep(Duration::from_secs(30)).await;
        });
        let in_flight = {
            let transport = transport.clone();
            tokio::spawn(async move {
                transport
                    .request_with_id("daemon.status", None, serde_json::json!({}))
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        transport.mark_closed();
        let error = tokio::time::timeout(Duration::from_secs(5), in_flight)
            .await
            .expect("shutdown settles the waiter instead of orphaning it")
            .expect("task joins")
            .expect_err("in-flight request fails on shutdown");
        assert_eq!(error.kind, ErrorKind::Transport);
        assert!(error.message.contains("shut down locally"), "{error:?}");
        // Give the late frame time to arrive (and be refused).
        tokio::time::sleep(Duration::from_millis(400)).await;
        let closed = tokio::time::timeout(Duration::from_millis(50), notifications.recv()).await;
        assert!(
            matches!(
                closed,
                Ok(Err(broadcast::error::RecvError::Closed))
            ),
            "no frame from the shut-down generation reaches old subscribers, and the channel closes: {closed:?}"
        );
        let cache = transport.session_cache("s-1").expect("shared lock");
        assert!(
            cache.is_none(),
            "the orphaned reader must not fold late frames into shared state: {cache:?}"
        );
        server.abort();
    }

    #[test]
    fn prompts_from_two_sessions_coexist_and_resolve_independently() {
        use amaretto_proto::client::PromptKind;
        use amaretto_proto::events::PromptChoice;
        let prompt = |prompt_id: &str, via_child: Option<&str>| Prompt {
            questions: Vec::new(),
            prompt_id: prompt_id.to_owned(),
            tool_call_id: "call".to_owned(),
            title: "Run?".to_owned(),
            detail: "ls".to_owned(),
            choices: vec![PromptChoice {
                id: "approve_once".to_owned(),
                key: "y".to_owned(),
                label: "Allow once".to_owned(),
            }],
            kind: PromptKind::Approval,
            allow_text: false,
            text_placeholder: None,
            timeout_s: None,
            via_child: via_child.map(str::to_owned),
        };
        let shared = Arc::new(Mutex::new(SharedState::default()));
        // Session A's own prompt, named on the envelope.
        update_shared(
            &shared,
            &Envelope::notify(
                amaretto_proto::client::PROMPT,
                Some("s-a".to_owned()),
                serde_json::json!({"prompt": prompt("p-a", None)}),
            ),
        );
        // A relayed child prompt: no envelope sid, the body names
        // the child as owner and the parent only as via_parent.
        update_shared(
            &shared,
            &Envelope::notify(
                amaretto_proto::client::PROMPT,
                None,
                serde_json::json!({
                    "prompt": prompt("p-child", Some("s-child")),
                    "sid": "s-child",
                    "via_parent": "s-parent",
                }),
            ),
        );
        // A second prompt for session A does not clobber its first.
        update_shared(
            &shared,
            &Envelope::notify(
                amaretto_proto::client::PROMPT,
                Some("s-a".to_owned()),
                serde_json::json!({"prompt": prompt("p-a2", None)}),
            ),
        );
        {
            let state = shared.lock().expect("lock");
            let a = state.sessions.get("s-a").expect("cache a");
            assert_eq!(
                a.prompts
                    .iter()
                    .map(|pending| pending.prompt_id.as_str())
                    .collect::<Vec<_>>(),
                ["p-a", "p-a2"]
            );
            assert!(a.prompt_by_id("p-a").is_some());
            let child = state.sessions.get("s-child").expect("cache child");
            assert_eq!(child.prompts.len(), 1);
            assert_eq!(child.prompts[0].prompt_id, "p-child");
            assert!(
                !state.sessions.contains_key("s-parent"),
                "the relay parent owns no prompt slot"
            );
        }
        // The same prompt id under session B: a resolution naming
        // session A must not evict B copy.
        update_shared(
            &shared,
            &Envelope::notify(
                amaretto_proto::client::PROMPT,
                Some("s-b".to_owned()),
                serde_json::json!({"prompt": prompt("p-a", None)}),
            ),
        );
        // Resolving one leaves the others pending.
        update_shared(
            &shared,
            &Envelope::notify(
                amaretto_proto::client::PROMPT_RESOLVED,
                Some("s-a".to_owned()),
                serde_json::json!({"prompt_id": "p-a", "choice": "approve_once"}),
            ),
        );
        let state = shared.lock().expect("lock");
        assert_eq!(
            state
                .sessions
                .get("s-a")
                .expect("cache a")
                .prompts
                .iter()
                .map(|pending| pending.prompt_id.as_str())
                .collect::<Vec<_>>(),
            ["p-a2"]
        );
        assert_eq!(
            state
                .sessions
                .get("s-child")
                .expect("cache child")
                .prompts
                .len(),
            1
        );
        assert_eq!(
            state
                .sessions
                .get("s-b")
                .expect("cache b")
                .prompts
                .iter()
                .map(|pending| pending.prompt_id.as_str())
                .collect::<Vec<_>>(),
            ["p-a"],
            "a resolution for s-a leaves the same id in s-b pending"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn request_budget_covers_a_blocked_writer_send() {
        // A writer queue filled with nobody draining it:
        // the send can never complete, so only a budget covering
        // the send returns at all.
        let (writer_tx, _writer_rx) = mpsc::channel::<Envelope>(1);
        writer_tx
            .try_send(Envelope::request(
                "daemon.status",
                999,
                None,
                serde_json::json!({}),
            ))
            .expect("fill the writer queue");
        let (notif_tx, _) = broadcast::channel::<RawNotif>(1);
        let transport = Transport {
            writer: writer_tx,
            pending: Arc::new(Mutex::new(HashMap::new())),
            next_id: Arc::new(AtomicU64::new(FIRST_REQUEST_ID)),
            notifications: Arc::new(Mutex::new(Some(notif_tx))),
            early_attaches: EarlyAttaches::default(),
            shared: Arc::new(Mutex::new(SharedState::default())),
            closed: Arc::new(AtomicBool::new(false)),
            shutdown: watch::channel(false).0,
        };
        let error = tokio::time::timeout(
            Duration::from_secs(2),
            transport.request_with_timeout(
                "daemon.status",
                None,
                serde_json::json!({}),
                Duration::from_millis(50),
            ),
        )
        .await
        .expect("the budget must cover the send wait")
        .expect_err("blocked send times out");
        assert_eq!(error.kind, ErrorKind::Timeout);
        assert!(error.kind.admission_unknown());
        assert!(
            transport.pending.lock().expect("lock").is_empty(),
            "the waiter is dropped on timeout"
        );
    }

    #[tokio::test]
    async fn cancelling_a_request_blocked_on_the_writer_drops_its_waiter() {
        // Same blocked-writer setup as the budget test, but the
        // caller cancels by dropping the future instead of
        // letting the budget expire: the pending waiter must
        // still be removed.
        let (writer_tx, _writer_rx) = mpsc::channel::<Envelope>(1);
        writer_tx
            .try_send(Envelope::request(
                "daemon.status",
                999,
                None,
                serde_json::json!({}),
            ))
            .expect("fill the writer queue");
        let (notif_tx, _) = broadcast::channel::<RawNotif>(1);
        let transport = Transport {
            writer: writer_tx,
            pending: Arc::new(Mutex::new(HashMap::new())),
            next_id: Arc::new(AtomicU64::new(FIRST_REQUEST_ID)),
            notifications: Arc::new(Mutex::new(Some(notif_tx))),
            early_attaches: EarlyAttaches::default(),
            shared: Arc::new(Mutex::new(SharedState::default())),
            closed: Arc::new(AtomicBool::new(false)),
            shutdown: watch::channel(false).0,
        };
        let transport = Arc::new(transport);
        let spawned = Arc::clone(&transport);
        let handle = tokio::spawn(async move {
            spawned
                .request_with_timeout(
                    "daemon.status",
                    None,
                    serde_json::json!({}),
                    Duration::from_secs(30),
                )
                .await
        });
        // Poll (bounded) until the spawned request registers
        // its waiter and parks on the full writer queue: a
        // fixed sleep races the spawn under load.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if transport.pending.lock().expect("lock").len() == 1 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "waiter was never registered within 2s"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        handle.abort();
        drop(handle.await);
        assert!(
            transport.pending.lock().expect("lock").is_empty(),
            "a cancelled request must not leak its pending waiter"
        );
    }

    async fn server_reads_one(stream: &mut UnixStream) -> Envelope {
        amaretto_proto::codec::read_frame(stream)
            .await
            .expect("server read")
            .expect("one frame")
    }

    #[tokio::test]
    async fn request_timeout_is_admission_unknown_and_late_reply_is_dropped() {
        let (client_stream, mut server_stream) = UnixStream::pair().expect("pair");
        let transport = Transport::spawn(client_stream);
        let server = tokio::spawn(async move {
            let request = server_reads_one(&mut server_stream).await;
            let id = request.id.expect("id");
            tokio::time::sleep(Duration::from_millis(150)).await;
            let late = Envelope::reply_ok(id, serde_json::json!({"late": true}));
            amaretto_proto::codec::write_frame(&mut server_stream, &late)
                .await
                .expect("late write");
            let second = server_reads_one(&mut server_stream).await;
            let id2 = second.id.expect("id2");
            let ok = Envelope::reply_ok(id2, serde_json::json!({"second": true}));
            amaretto_proto::codec::write_frame(&mut server_stream, &ok)
                .await
                .expect("ok write");
        });
        let error = transport
            .request_with_timeout(
                "daemon.status",
                None,
                serde_json::json!({}),
                Duration::from_millis(40),
            )
            .await
            .expect_err("timeout");
        assert_eq!(error.kind, ErrorKind::Timeout);
        assert!(error.kind.admission_unknown());
        tokio::time::sleep(Duration::from_millis(250)).await;
        let (_, value) = tokio::time::timeout(
            Duration::from_secs(5),
            transport.request_with_id("daemon.status", None, serde_json::json!({})),
        )
        .await
        .expect("second settles")
        .expect("second ok");
        assert_eq!(value["second"], serde_json::json!(true));
        server.await.expect("server task");
    }

    #[tokio::test]
    async fn lost_ack_is_admission_unknown_and_first_reply_wins() {
        let (client_stream, mut server_stream) = UnixStream::pair().expect("pair");
        let transport = Transport::spawn(client_stream);
        let server = tokio::spawn(async move {
            let request = server_reads_one(&mut server_stream).await;
            let id = request.id.expect("id");
            for value in ["one", "two"] {
                let reply = Envelope::reply_ok(id, serde_json::json!({"value": value}));
                amaretto_proto::codec::write_frame(&mut server_stream, &reply)
                    .await
                    .expect("write");
            }
            let second = server_reads_one(&mut server_stream).await;
            let id2 = second.id.expect("id2");
            drop(server_stream);
            let _ = id2;
        });
        let (_, value) = transport
            .request_with_id("daemon.status", None, serde_json::json!({}))
            .await
            .expect("first wins");
        assert_eq!(value["value"], serde_json::json!("one"));
        let error = transport
            .request_with_id("daemon.status", None, serde_json::json!({}))
            .await
            .expect_err("lost ack");
        assert!(error.kind.admission_unknown(), "{error:?}");
        server.await.expect("server task");
    }

    /// Frames that follow an attach reply are newer than it, however late
    /// the task that asked gets to read the reply.
    #[tokio::test]
    async fn frames_after_an_attach_reply_are_not_overwritten_by_it() {
        let (client_stream, mut daemon) = UnixStream::pair().expect("pair");
        let transport = Transport::spawn(client_stream);
        let reply = |turn: &str, last_seq: i64| {
            json!({
                "session": {
                    "id": "s-1", "cwd": "/srv", "title": null, "profile": "default",
                    "model": "local/m", "created_at": "2026-12-21T00:00:00Z", "updated_at": "2026-12-21T00:00:00Z", "last_seq": last_seq,
                },
                "events": [],
                "live": {},
                "prompt": null,
                "state": {"core": "ready", "turn": turn, "compacting": true},
            })
        };
        let ask = || {
            transport.request_typed::<SessionAttachRes>(
                amaretto_proto::client::SESSION_ATTACH,
                Some("s-1"),
                json!({}),
            )
        };
        let send = async {
            let request = server_reads_one(&mut daemon).await;
            let frames = [
                Envelope::reply_ok(request.id.expect("id"), reply("running", 7)),
                Envelope::notify(
                    amaretto_proto::client::PROMPT,
                    Some("s-1".to_owned()),
                    json!({"prompt": {
                        "prompt_id": "p-1", "tool_call_id": "c-1", "kind": "question", "title": "Which?",
                        "detail": "Which?", "choices": [],
                    }}),
                ),
                Envelope::notify(
                    amaretto_proto::client::STATE,
                    Some("s-1".to_owned()),
                    json!({"state": {"core": "ready", "turn": "idle", "compacting": false}}),
                ),
            ];
            for frame in &frames {
                amaretto_proto::codec::write_frame(&mut daemon, frame)
                    .await
                    .expect("write");
            }
        };
        let (attach, ()) = tokio::join!(ask(), send);
        assert_eq!(attach.expect("attach").session.last_seq, 7);
        let cache = loop {
            let cache = transport
                .session_cache("s-1")
                .expect("shared lock")
                .expect("cache");
            if cache.state.is_some_and(|state| !state.compacting) {
                break cache;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        assert!(cache.prompt_by_id("p-1").is_some());
        assert_eq!(cache.last_seq, Some(7));
        assert!(!transport.take_missed_events("s-1").expect("shared lock"));
    }

    /// The first attach of a connection shows what was missed while nothing
    /// was connected, and says so once.
    #[test]
    fn the_first_attach_reports_missed_events_once() {
        let shared = Arc::new(Mutex::new(SharedState::default()));
        let attach = |last_seq: i64| -> SessionAttachRes {
            serde_json::from_value(json!({
                "session": {
                    "id": "s-1", "cwd": "/srv", "title": null, "profile": "default",
                    "model": "local/m", "created_at": "2026-12-21T00:00:00Z", "updated_at": "2026-12-21T00:00:00Z", "last_seq": last_seq,
                },
                "events": [],
                "live": {},
                "state": {"core": "ready", "turn": "idle", "compacting": false},
            }))
            .expect("attach reply")
        };
        let missed = || {
            let mut state = shared.lock().expect("shared lock");
            std::mem::take(&mut state.cache_for("s-1").missed_events)
        };
        assert!(apply_attach(&shared, "s-1", attach(3), true));
        assert!(!missed(), "nothing was held before");
        assert!(apply_attach(&shared, "s-1", attach(5), true));
        // A second reply must not hide what the first one proved.
        assert!(apply_attach(&shared, "s-1", attach(5), false));
        assert!(missed());
        assert!(!missed());
    }

    #[tokio::test]
    async fn oversized_and_malformed_frames_become_errors_not_panics() {
        for mode in ["oversize", "malformed"] {
            let (client_stream, server_stream) = UnixStream::pair().expect("pair");
            let transport = Transport::spawn(client_stream);
            let server = tokio::spawn(async move {
                let mut held = server_stream;
                let _request = server_reads_one(&mut held).await;
                if mode == "oversize" {
                    let len = (amaretto_proto::codec::MAX_FRAME as u32) + 1;
                    held.write_all(&len.to_be_bytes()).await.expect("header");
                } else {
                    let payload = b"not json";
                    held.write_all(&(payload.len() as u32).to_be_bytes())
                        .await
                        .expect("header");
                    held.write_all(payload).await.expect("payload");
                }
                held.flush().await.expect("flush");
                tokio::time::sleep(Duration::from_millis(100)).await;
            });
            let error = transport
                .request_with_id("daemon.status", None, serde_json::json!({}))
                .await
                .expect_err("frame failure");
            if mode == "oversize" {
                assert!(error.too_large, "{error:?}");
                assert_eq!(error.kind, ErrorKind::Unknown);
            } else {
                assert_eq!(error.kind, ErrorKind::Decode, "{error:?}");
            }
            assert!(error.kind.admission_unknown());
            let again = transport
                .request_with_id("daemon.status", None, serde_json::json!({}))
                .await
                .expect_err("terminal");
            assert_eq!(again.kind, error.kind);
            server.await.expect("server task");
        }
    }

    #[tokio::test]
    async fn silent_daemon_times_out_the_reader_and_closes_the_transport() {
        let (client_stream, mut server_stream) = UnixStream::pair().expect("pair");
        let transport = Transport::spawn_with_idle_timeout(
            client_stream,
            Arc::new(Mutex::new(SharedState::default())),
            Duration::from_millis(100),
        );
        let server = tokio::spawn(async move {
            let _request = server_reads_one(&mut server_stream).await;
            // Never reply and never close: the wedged-but-open shape.
            tokio::time::sleep(Duration::from_secs(30)).await;
        });
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            transport.request_with_id("daemon.status", None, serde_json::json!({})),
        )
        .await
        .expect("idle expiry must fail the waiter, not hang it")
        .expect_err("silent daemon");
        assert_eq!(error.kind, ErrorKind::Transport);
        assert!(error.kind.admission_unknown(), "{error:?}");
        assert!(error.message.contains("went silent"), "{error:?}");
        assert!(transport.is_closed(), "expiry closes the transport");
        let terminal = transport.terminal_error().expect("terminal error kept");
        assert!(terminal.message.contains("went silent"), "{terminal:?}");
        server.abort();
    }

    #[tokio::test]
    async fn frames_within_the_idle_budget_keep_the_transport_open() {
        let (client_stream, mut server_stream) = UnixStream::pair().expect("pair");
        let transport = Transport::spawn_with_idle_timeout(
            client_stream,
            Arc::new(Mutex::new(SharedState::default())),
            Duration::from_millis(150),
        );
        let (mut notifications, _) = transport.subscribe();
        let server = tokio::spawn(async move {
            // Six frames at 40ms intervals: each resets the 150ms
            // budget, so the stream outlives it in total.
            for _ in 0..6 {
                let frame = Envelope::notify("state", None, serde_json::json!({ "beat": true }));
                amaretto_proto::codec::write_frame(&mut server_stream, &frame)
                    .await
                    .expect("heartbeat write");
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        });
        for _ in 0..6 {
            let received = tokio::time::timeout(Duration::from_secs(5), notifications.recv())
                .await
                .expect("a yielding daemon must not be cut off")
                .expect("notification");
            assert_eq!(received.t, "state");
        }
        assert!(!transport.is_closed(), "yielding stream stays open");
        server.await.expect("server task");
    }
}
