//! The client-owned queue across a reconnect and an idle-only turn end.

use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use harness_api::BackendError;
use harness_api::BackendInfo;
use harness_api::Connection;
use harness_api::Connector;
use harness_api::EventSource;
use harness_api::HistoryPage;
use harness_api::HistoryQuery;
use harness_api::HistoryRecord;
use harness_api::NewSession;
use harness_api::NextEvent;
use harness_api::Pending;
use harness_api::PromptDraft;
use harness_api::PromptPolicy;
use harness_api::ServerEvent;
use harness_api::SessionBackend;
use harness_api::SessionFilter;
use harness_api::SessionPage;
use harness_api::SessionRecord;
use identity::ConnectionEpoch;
use identity::MessageId;
use identity::MessageKey;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use runtime::ClientQueue;
use runtime::ConnectionSpec;
use runtime::ConnectionStatus;
use runtime::QueueRequest;
use runtime::QueuedState;
use runtime::ServerCommand;
use runtime::ServerHandle;
use runtime::ServerSnapshot;
use runtime::SupervisorConfig;
use storage_redb::StorageConfig;
use storage_redb::StorageWorker;
use tokio::sync::mpsc;

#[path = "support/temp_file.rs"]
mod temp_file;
#[path = "support/wait.rs"]
mod wait;

type Sent = Arc<Mutex<Vec<String>>>;
type Events = Arc<Mutex<Option<mpsc::UnboundedSender<ServerEvent>>>>;

#[derive(Clone, Debug)]
struct QueueFake {
    sent: Sent,
    events: Events,
}

impl Connector for QueueFake {
    fn connect(
        &self,
        _server: ServerId,
        _epoch: ConnectionEpoch,
    ) -> Result<Arc<dyn Connection>, BackendError> {
        let (sender, receiver) = mpsc::unbounded_channel();
        *self.events.lock().expect("events") = Some(sender);
        Ok(Arc::new(FakeConnection {
            sent: Arc::clone(&self.sent),
            events: Mutex::new(Some(receiver)),
        }))
    }
}

struct FakeConnection {
    sent: Sent,
    events: Mutex<Option<mpsc::UnboundedReceiver<ServerEvent>>>,
}

struct ChannelEvents(mpsc::UnboundedReceiver<ServerEvent>);

impl EventSource for ChannelEvents {
    fn next(&mut self) -> NextEvent<'_> {
        Box::pin(async move { self.0.recv().await.map(Ok) })
    }
}

fn ready<'a, T: Send + 'a>(value: Result<T, BackendError>) -> Pending<'a, T> {
    Box::pin(async move { value })
}

fn record() -> SessionRecord {
    SessionRecord {
        id: SessionId::try_new("ses_shared").expect("session id"),
        parent: None,
        project: identity::ProjectId::try_new("prj_shared").expect("project id"),
        agent: None,
        model: None,
        permission_policy: None,
        pending_agent: None,
        pending_model: None,
        cost: None,
        tokens: harness_api::Usage::default(),
        outcome: None,
        title: Some("queued".into()),
        directory: "/work".into(),
        revert: None,
        busy_ms: None,
        idle_ms: Some(1.0),
        updated_ms: 1.0,
        viewed: false,
        archived: false,
        status_detail: None,
    }
}

impl SessionBackend for FakeConnection {
    fn info(&self) -> Pending<'_, BackendInfo> {
        ready(Ok(BackendInfo {
            version: "fake-1".into(),
        }))
    }
    fn events(&self) -> Pending<'_, Box<dyn EventSource>> {
        let receiver = self
            .events
            .lock()
            .expect("events")
            .take()
            .expect("one event stream");
        ready(Ok(Box::new(ChannelEvents(receiver)) as Box<dyn EventSource>))
    }
    fn list_sessions<'a>(&'a self, filter: &'a SessionFilter) -> Pending<'a, SessionPage> {
        ready(Ok(SessionPage {
            sessions: if filter.parent.is_none() {
                vec![record()]
            } else {
                Vec::new()
            },
            next: None,
        }))
    }
    fn session<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, SessionRecord> {
        ready(Ok(record()))
    }
    fn create_session<'a>(&'a self, _new: &'a NewSession) -> Pending<'a, SessionRecord> {
        ready(Err(BackendError::unsupported("creating sessions")))
    }
    fn history<'a>(
        &'a self,
        _session: &'a SessionKey,
        _query: &'a HistoryQuery,
    ) -> Pending<'a, HistoryPage> {
        ready(Ok(HistoryPage {
            records: Vec::new(),
            next: None,
        }))
    }
    fn message<'a>(&'a self, _message: &'a MessageKey) -> Pending<'a, HistoryRecord> {
        ready(Err(BackendError::unsupported("reading one message")))
    }
    fn send_prompt<'a>(
        &'a self,
        target: &'a OperationTarget,
        draft: &'a PromptDraft,
    ) -> Pending<'a, harness_api::InboxUser> {
        self.sent.lock().expect("sent").push(draft.text.clone());
        ready(Ok(harness_api::InboxUser {
            id: MessageId::try_new("msg_fake").expect("message id"),
            session_id: target.session().session().clone(),
            time: harness_api::InboxTime { created: 2.0 },
            payload: harness_api::InboxUserPayload {
                text: draft.text.clone(),
                files: Vec::new(),
            },
            delivery: harness_api::Delivery::Queue,
        }))
    }
    fn interrupt<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, bool> {
        ready(Ok(false))
    }
}

impl Connection for FakeConnection {
    fn prompt_policy(&self) -> PromptPolicy {
        PromptPolicy::default()
    }
}

fn start(server: ServerId, database: &Path) -> (ServerHandle, StorageWorker, QueueFake) {
    let storage =
        StorageWorker::spawn(database, StorageConfig::default()).expect("the storage worker opens");
    let fake = QueueFake {
        sent: Sent::default(),
        events: Events::default(),
    };
    let handle = runtime::spawn(SupervisorConfig {
        server,
        connection: ConnectionSpec {
            connector: Arc::new(fake.clone()),
        },
        initial_session: None,
        storage: Some(storage.handle()),
        residency: Default::default(),
    });
    (handle, storage, fake)
}

async fn until(handle: &ServerHandle, done: impl Fn(&ServerSnapshot) -> bool) {
    let mut updates = handle.subscribe();
    wait::wait_watch(
        &mut updates,
        Duration::from_secs(10),
        |snapshot| done(snapshot),
        |snapshot| {
            format!(
                "no matching snapshot: status={:?} error={:?} active={:?} epoch={} queue={:?}",
                snapshot.status,
                snapshot.last_error,
                snapshot.active.as_ref().map(|active| &active.key),
                snapshot.epoch.get(),
                snapshot.queue.as_ref().map(|queue| &queue.record.entries),
            )
        },
    )
    .await;
}

async fn open(handle: &ServerHandle) -> OperationTarget {
    until(handle, |s| s.status == ConnectionStatus::Ready).await;
    let key = SessionKey::new(
        handle.server(),
        SessionId::try_new("ses_shared").expect("session id"),
    );
    handle
        .send(ServerCommand::OpenSession(key))
        .await
        .expect("the open-session command is accepted");
    until(handle, |s| {
        s.active
            .as_ref()
            .is_some_and(|active| active.key.session().as_str() == "ses_shared")
    })
    .await;
    handle
        .snapshot()
        .active
        .as_ref()
        .expect("an active target exists")
        .target
        .clone()
}

async fn queue(
    handle: &ServerHandle,
    target: &OperationTarget,
    request: QueueRequest,
) -> ClientQueue {
    handle
        .queue(target.clone(), request)
        .await
        .expect("the queue request is answered")
        .expect("the queue command succeeds")
}

fn prompt(text: &str) -> QueueRequest {
    QueueRequest::Enqueue(PromptDraft {
        text: text.into(),
        ..PromptDraft::default()
    })
}

fn delivered(snapshot: &ServerSnapshot) -> usize {
    snapshot.queue.as_ref().map_or(0, |queue| {
        queue
            .record
            .entries
            .iter()
            .filter(|entry| matches!(entry.state, QueuedState::Delivered(_)))
            .count()
    })
}

async fn sent(fake: &QueueFake) -> Vec<String> {
    fake.sent.lock().expect("sent").clone()
}

#[tokio::test]
async fn a_held_message_is_sent_exactly_once_after_a_reconnect() {
    let database = temp_file::TempFile::new(
        std::env::temp_dir().join(format!("sandcat-queue-reconnect-{}.redb", ServerId::new())),
    );
    let server = ServerId::new();
    let (handle, storage, fake) = start(server, database.path());
    let target = open(&handle).await;

    queue(&handle, &target, prompt("first")).await;
    until(&handle, |snapshot| delivered(snapshot) == 1).await;
    queue(&handle, &target, prompt("second")).await;
    assert_eq!(sent(&fake).await, vec!["first".to_owned()]);

    let epoch = handle.snapshot().epoch;
    handle
        .replace_connection(ConnectionSpec {
            connector: Arc::new(fake.clone()),
        })
        .await
        .expect("replace connection");
    until(&handle, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.epoch > epoch
    })
    .await;
    let target = handle
        .snapshot()
        .active
        .as_ref()
        .expect("active target survives")
        .target
        .clone();

    queue(&handle, &target, QueueRequest::Resume).await;
    until(&handle, |snapshot| delivered(snapshot) == 2).await;
    assert_eq!(
        sent(&fake).await,
        vec!["first".to_owned(), "second".to_owned()],
        "each queued message is sent once, in order, after the reconnect"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    storage.shutdown().await.expect("storage shutdown");
}

fn emit(fake: &QueueFake, change: harness_api::ServerChange) {
    let sender = fake
        .events
        .lock()
        .expect("events")
        .clone()
        .expect("an open event stream");
    sender
        .send(ServerEvent {
            created: None,
            change,
            content: None,
        })
        .expect("the event is queued");
}

async fn title_seen(handle: &ServerHandle, title: &str) {
    until(handle, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.title == title)
    })
    .await;
}

fn mark_seen(fake: &QueueFake, title: &str) {
    emit(
        fake,
        harness_api::ServerChange::SessionRenamed {
            session: SessionId::try_new("ses_shared").expect("session id"),
            title: title.into(),
        },
    );
}

#[tokio::test]
async fn a_mid_turn_idle_event_does_not_dispatch_a_held_queue() {
    let database = temp_file::TempFile::new(
        std::env::temp_dir().join(format!("sandcat-queue-idle-{}.redb", ServerId::new())),
    );
    let server = ServerId::new();
    let (handle, storage, fake) = start(server, database.path());
    let target = open(&handle).await;
    let session = SessionId::try_new("ses_shared").expect("session id");

    queue(&handle, &target, prompt("first")).await;
    until(&handle, |snapshot| delivered(snapshot) == 1).await;
    queue(&handle, &target, prompt("second")).await;
    assert_eq!(sent(&fake).await, vec!["first".to_owned()]);

    // Codex sends this during a running turn when the thread compacts.
    emit(
        &fake,
        harness_api::ServerChange::SessionIdle {
            session: session.clone(),
        },
    );
    mark_seen(&fake, "idle-seen");
    title_seen(&handle, "idle-seen").await;
    wait::wait_settled(&handle, Duration::from_secs(5)).await;
    assert_eq!(
        sent(&fake).await,
        vec!["first".to_owned()],
        "an idle event mid-turn must not release the hold"
    );
    assert_eq!(delivered(&handle.snapshot()), 1);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    storage.shutdown().await.expect("storage shutdown");
}

#[tokio::test]
async fn the_next_prompt_is_sent_once_when_the_terminal_execution_arrives() {
    let database = temp_file::TempFile::new(
        std::env::temp_dir().join(format!("sandcat-queue-turn-{}.redb", ServerId::new())),
    );
    let server = ServerId::new();
    let (handle, storage, fake) = start(server, database.path());
    let target = open(&handle).await;
    let session = SessionId::try_new("ses_shared").expect("session id");

    queue(&handle, &target, prompt("first")).await;
    until(&handle, |snapshot| delivered(snapshot) == 1).await;
    queue(&handle, &target, prompt("second")).await;
    queue(&handle, &target, prompt("third")).await;

    emit(
        &fake,
        harness_api::ServerChange::SessionIdle {
            session: session.clone(),
        },
    );
    mark_seen(&fake, "idle-seen");
    title_seen(&handle, "idle-seen").await;
    assert_eq!(sent(&fake).await, vec!["first".to_owned()]);

    emit(
        &fake,
        harness_api::ServerChange::SessionExecution {
            session: session.clone(),
            phase: harness_api::ExecutionPhase::Succeeded,
        },
    );
    until(&handle, |snapshot| delivered(snapshot) == 2).await;
    assert_eq!(
        sent(&fake).await,
        vec!["first".to_owned(), "second".to_owned()],
        "the next prompt is sent once when the terminal execution arrives"
    );

    // The trailing idle event Codex sends after execution must not release
    // the hold on the second turn either.
    emit(
        &fake,
        harness_api::ServerChange::SessionIdle {
            session: session.clone(),
        },
    );
    mark_seen(&fake, "trailing-idle-seen");
    title_seen(&handle, "trailing-idle-seen").await;
    wait::wait_settled(&handle, Duration::from_secs(5)).await;
    assert_eq!(
        sent(&fake).await,
        vec!["first".to_owned(), "second".to_owned()]
    );

    emit(
        &fake,
        harness_api::ServerChange::SessionExecution {
            session,
            phase: harness_api::ExecutionPhase::Succeeded,
        },
    );
    until(&handle, |snapshot| delivered(snapshot) == 3).await;
    assert_eq!(
        sent(&fake).await,
        vec!["first".to_owned(), "second".to_owned(), "third".to_owned()]
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    storage.shutdown().await.expect("storage shutdown");
}
