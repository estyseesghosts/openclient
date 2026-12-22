//! What one connection generation knows beyond a single request.
//!
//! Everything here dies with the connection, so a request from an earlier
//! process can never be answered on a later one.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::atomic::AtomicBool;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::OnceLock;

use harness_api::BackendError;
use harness_api::FormInfo;
use harness_api::ModelRef;
use harness_api::PermissionRequest;
use harness_api::ServerChange;
use harness_api::ServerEvent;
use harness_api::Usage;
use identity::ConnectionEpoch;
use identity::ServerId;
use serde_json::Value;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;

use crate::rpc::Rpc;
use crate::turn_diffs::TurnDiffs;
use crate::wire::Thread;
use crate::wire::ThreadStatus;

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

/// Events the supervisor has not yet taken.
const EVENT_QUEUE: usize = 1024;
/// Server requests that may wait for a person at once.
pub(crate) const MAX_OPEN_REQUESTS: usize = 64;

pub(crate) type EventResult = Result<ServerEvent, BackendError>;

/// What a held server request needs in order to be answered.
#[derive(Clone, Debug)]
pub(crate) enum Ask {
    /// A command or file change approval, with the word that rejects it.
    Approval(PermissionRequest, &'static str),
    /// A request for more permissions, with the profile it asked for.
    Grant(PermissionRequest, Value),
    /// Questions from the model.
    Questions(FormInfo),
    /// A form raised by a tool server.
    Elicitation(FormInfo),
}

#[derive(Debug)]
pub(crate) struct OpenRequest {
    /// The identifier exactly as received, string or number.
    pub rpc: Value,
    pub thread: String,
    pub ask: Ask,
    /// Reserves the only reply until the daemon resolves this request.
    pub resolution: Option<oneshot::Sender<()>>,
}

#[derive(Default)]
pub(crate) struct ThreadState {
    /// Resumed or started by this process, so it sends events here.
    pub loaded: bool,
    /// Codex does not say so when a single thread is read.
    pub archived: bool,
    /// The turn accepting steers and interrupts.
    pub active: Option<String>,
    /// Live execution state, including a busy thread without a known turn.
    pub status: Option<ThreadStatus>,
    /// Changes whenever a live notification can invalidate a resume read.
    pub execution_revision: u64,
    /// The newest turn `turn/started` named.
    pub started: Option<String>,
    /// The newest finished turn, so a late `turn/start` answer cannot revive
    /// it.
    pub finished: Option<String>,
    /// The model to use from the next turn.
    pub model: Option<ModelRef>,
    /// The effective permission policy, as a start or resume envelope
    /// reported it. None until one does; a part this build does not
    /// interpret stays Unknown.
    pub policy: Option<harness_api::PermissionPolicy>,
    pub usage: Option<Usage>,
    /// Created here and not yet listed by Codex, which lists a thread only
    /// after its first turn.
    pub provisional: Option<Thread>,
    /// Bounded per-turn file changes, for the session diff.
    pub diffs: TurnDiffs,
}

impl ThreadState {
    pub(crate) fn is_busy(&self) -> bool {
        self.active.is_some() || self.status == Some(ThreadStatus::Active)
    }

    /// An older resume read cannot overwrite a newer notification.
    pub(crate) fn reconcile_execution(
        &mut self,
        revision: u64,
        status: Option<ThreadStatus>,
        active: Option<String>,
    ) {
        if self.execution_revision != revision {
            return;
        }
        self.status = status;
        self.started.clone_from(&active);
        self.active = active;
    }
}

#[derive(Default)]
pub(crate) struct Inner {
    pub threads: HashMap<String, ThreadState>,
    /// Open server requests, keyed by the identity given to the supervisor.
    pub requests: HashMap<String, OpenRequest>,
    /// Paths of file changes in progress, for their approval prompts.
    pub changing: HashMap<(String, String, String), Vec<String>>,
    pub unknown_methods: HashSet<String>,
    /// Known methods whose payload did not decode, reported once each.
    pub malformed_methods: HashSet<String>,
    request_sequence: u64,
    events: Option<mpsc::Sender<EventResult>>,
    /// An event was dropped, so the supervisor must re-read.
    lost: bool,
}

pub(crate) struct Shared {
    pub server: ServerId,
    pub epoch: ConnectionEpoch,
    /// A `skills/changed` notification arrived, so the next listing must
    /// bypass Codex's own skills cache.
    pub skills_stale: AtomicBool,
    inner: Mutex<Inner>,
    /// Bumped whenever a turn starts or ends.
    pub turns: watch::Sender<u64>,
    pub rpc: OnceLock<Rpc>,
}

impl Shared {
    pub(crate) fn new(
        server: ServerId,
        epoch: ConnectionEpoch,
    ) -> (Self, mpsc::Receiver<EventResult>) {
        let (sender, receiver) = mpsc::channel(EVENT_QUEUE);
        let inner = Inner {
            events: Some(sender),
            ..Inner::default()
        };
        let shared = Self {
            server,
            epoch,
            skills_stale: AtomicBool::new(false),
            inner: Mutex::new(inner),
            turns: watch::Sender::new(0),
            rpc: OnceLock::new(),
        };
        (shared, receiver)
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, Inner> {
        // No code panics while holding this lock.
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl Inner {
    pub(crate) fn thread(&mut self, id: &str) -> &mut ThreadState {
        if !self.threads.contains_key(id) {
            self.threads.insert(id.to_owned(), ThreadState::default());
        }
        self.threads
            .get_mut(id)
            .unwrap_or_else(|| unreachable!("inserted above"))
    }

    /// A request identity no other connection generation uses.
    pub(crate) fn next_request_id(&mut self, epoch: ConnectionEpoch) -> String {
        self.request_sequence += 1;
        format!("codex-{}-{}", epoch.get(), self.request_sequence)
    }

    /// Never waits. A full queue drops the event and asks for a re-read once
    /// there is room, so the reader keeps draining the process.
    pub(crate) fn emit(&mut self, event: ServerEvent) {
        let Some(events) = &self.events else {
            return;
        };
        if self.lost {
            let reload = checked_server_event(None, ServerChange::Reload, None);
            if events.try_send(Ok(reload)).is_err() {
                return;
            }
            self.lost = false;
        }
        if events.try_send(Ok(event)).is_err() {
            self.lost = true;
        }
    }

    /// Reports why the connection ended and closes the event stream.
    pub(crate) fn close(&mut self, error: BackendError) {
        self.requests.clear();
        if let Some(events) = self.events.take() {
            // A full queue still ends: dropping the sender closes the stream.
            // Best-effort delivery; the receiver may be gone or the channel full.
            drop(events.try_send(Err(error)));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(change: ServerChange) -> ServerEvent {
        checked_server_event(None, change, None)
    }

    #[test]
    fn resume_reconciles_idle_active_and_busy_without_a_turn() {
        let mut state = ThreadState::default();
        state.reconcile_execution(0, Some(ThreadStatus::Active), None);
        assert!(state.is_busy());
        assert_eq!(state.active, None);
        state.reconcile_execution(0, Some(ThreadStatus::Active), Some("turn".into()));
        assert_eq!(state.active.as_deref(), Some("turn"));
        assert_eq!(state.started.as_deref(), Some("turn"));
        state.reconcile_execution(0, Some(ThreadStatus::Idle), None);
        assert!(!state.is_busy());
    }

    #[test]
    fn a_late_resume_result_cannot_replace_a_newer_live_turn() {
        let mut state = ThreadState {
            execution_revision: 1,
            status: Some(ThreadStatus::Active),
            active: Some("new".into()),
            ..ThreadState::default()
        };
        state.reconcile_execution(0, Some(ThreadStatus::Active), Some("old".into()));
        assert_eq!(state.active.as_deref(), Some("new"));
    }

    #[test]
    fn a_full_queue_drops_and_then_asks_for_a_re_read() {
        let (shared, mut events) = Shared::new(ServerId::new(), ConnectionEpoch::new(1));
        for _ in 0..EVENT_QUEUE + 5 {
            shared.lock().emit(event(ServerChange::Other));
        }
        while events.try_recv().is_ok() {}
        shared.lock().emit(event(ServerChange::SessionCreated));
        let next = events.try_recv().unwrap().unwrap();
        assert_eq!(next.change, ServerChange::Reload);
        let next = events.try_recv().unwrap().unwrap();
        assert_eq!(next.change, ServerChange::SessionCreated);
    }
}
