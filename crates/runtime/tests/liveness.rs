//! Runtime liveness and reconnect behaviour against a controllable fake adapter.
//!
//! A call that never answers must not freeze other sessions, a reconnect must
//! still settle its callers with a typed outcome, and shell polling and
//! per-location catalogs must recover after the connection is replaced.

use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use harness_api::AgentInfo;
use harness_api::BackendError;
use harness_api::BackendInfo;
use harness_api::CommandInfo;
use harness_api::Connection;
use harness_api::Connector;
use harness_api::ConversationEntry;
use harness_api::ConversationTime;
use harness_api::EntryContent;
use harness_api::ErrorKind;
use harness_api::EventSource;
use harness_api::Feature;
use harness_api::HistoryPage;
use harness_api::HistoryQuery;
use harness_api::HistoryRecord;
use harness_api::ItemId;
use harness_api::McpServerInfo;
use harness_api::ModelInfo;
use harness_api::NextEvent;
use harness_api::Pending;
use harness_api::PermissionPolicy;
use harness_api::PromptDraft;
use harness_api::PromptPolicy;
use harness_api::RevertState;
use harness_api::RewindBackend;
use harness_api::RewindOptions;
use harness_api::ServerChange;
use harness_api::ServerEvent;
use harness_api::SessionBackend;
use harness_api::SessionFilter;
use harness_api::SessionPage;
use harness_api::SessionRecord;
use harness_api::ShellOutput;
use harness_api::ShellStatus;
use harness_api::SkillSummary;
use identity::ConnectionEpoch;
use identity::MessageId;
use identity::OperationTarget;
use identity::ProjectId;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use runtime::ConnectionStatus;
use runtime::RevertAction;
use runtime::ServerCommand;
use runtime::ServerSnapshot;
use runtime::SupervisorConfig;
use tokio::sync::mpsc;
use tokio::sync::watch;

#[path = "support/wait.rs"]
mod wait;

fn key(server: ServerId, id: &str) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(id).expect("session id"))
}

fn session_id(id: &str) -> SessionId {
    SessionId::try_new(id).expect("session id")
}

#[derive(Debug, Default)]
struct TestShared {
    next_conn: AtomicUsize,
    hang_info: AtomicBool,
    hang_session: AtomicBool,
    hang_usage: AtomicBool,
    hang_shell_output: AtomicBool,
    commit_fails: AtomicBool,
    session_calls: AtomicUsize,
    usage_calls: AtomicUsize,
    shell_output_calls: Mutex<Vec<(usize, u64)>>,
    catalog_calls: Mutex<Vec<(usize, String, String)>>,
    events: Mutex<HashMap<usize, mpsc::UnboundedSender<Result<ServerEvent, BackendError>>>>,
    sessions: Vec<(String, String)>,
    shell_session: Option<String>,
    shell_text: Mutex<HashMap<usize, String>>,
}

impl TestShared {
    fn emit(&self, conn: usize, change: ServerChange) {
        let sender = self
            .events
            .lock()
            .expect("events")
            .get(&conn)
            .expect("connection has an event sender")
            .clone();
        drop(sender.send(Ok(ServerEvent {
            created: Some(1_000.0),
            change,
            content: None,
        })));
    }

    fn catalog_seen(&self, conn: usize, kind: &str, location: &str) -> bool {
        self.catalog_calls
            .lock()
            .expect("catalog calls")
            .iter()
            .any(|(id, call_kind, call_location)| {
                *id == conn && call_kind == kind && call_location == location
            })
    }

    fn catalog_count(&self, kind: &str, location: &str) -> usize {
        self.catalog_calls
            .lock()
            .expect("catalog calls")
            .iter()
            .filter(|(_, call_kind, call_location)| call_kind == kind && call_location == location)
            .count()
    }

    fn shell_calls(&self, conn: usize) -> usize {
        self.shell_output_calls
            .lock()
            .expect("shell calls")
            .iter()
            .filter(|(id, _)| *id == conn)
            .count()
    }
}

#[derive(Debug, Clone)]
struct TestConnector {
    shared: Arc<TestShared>,
}

impl Connector for TestConnector {
    fn connect(
        &self,
        _server: ServerId,
        _epoch: ConnectionEpoch,
    ) -> Result<Arc<dyn Connection>, BackendError> {
        let id = self.shared.next_conn.fetch_add(1, Ordering::SeqCst) + 1;
        let (sender, receiver) = mpsc::unbounded_channel();
        self.shared
            .events
            .lock()
            .expect("events")
            .insert(id, sender);
        Ok(Arc::new(TestConnection {
            shared: Arc::clone(&self.shared),
            id,
            events: Mutex::new(Some(receiver)),
        }))
    }
}

struct EventStream {
    receiver: mpsc::UnboundedReceiver<Result<ServerEvent, BackendError>>,
}

impl EventSource for EventStream {
    fn next(&mut self) -> NextEvent<'_> {
        Box::pin(async move { self.receiver.recv().await })
    }
}

struct TestConnection {
    shared: Arc<TestShared>,
    id: usize,
    events: Mutex<Option<mpsc::UnboundedReceiver<Result<ServerEvent, BackendError>>>>,
}

fn ready<'a, T: Send + 'a>(value: Result<T, BackendError>) -> Pending<'a, T> {
    Box::pin(async move { value })
}

fn record_with_revert(id: &str, location: &str, revert: Option<RevertState>) -> SessionRecord {
    SessionRecord {
        id: session_id(id),
        parent: None,
        project: ProjectId::try_new("prj_liveness").expect("project id"),
        agent: None,
        model: None,
        permission_policy: None,
        pending_agent: None,
        pending_model: None,
        cost: None,
        tokens: harness_api::Usage::default(),
        outcome: None,
        title: Some(id.to_owned()),
        directory: location.to_owned(),
        revert,
        busy_ms: None,
        idle_ms: Some(1.0),
        updated_ms: 1.0,
        viewed: false,
        archived: false,
        status_detail: None,
    }
}

impl TestConnection {
    fn staged_revert(&self, id: &str) -> Option<RevertState> {
        if id != "ses_a" || !self.shared.commit_fails.load(Ordering::SeqCst) {
            return None;
        }
        Some(RevertState {
            message_id: MessageId::try_new("msg_a").expect("message id"),
            snapshot: Some("cp".into()),
            files: Vec::new(),
            files_mode: harness_api::RewindFiles::Restore,
        })
    }

    fn shell_entry(&self, session: &SessionKey) -> Option<HistoryRecord> {
        let shell_session = self.shared.shell_session.as_deref()?;
        if shell_session != session.session().as_str() {
            return None;
        }
        let item = ItemId::try_new(session.clone(), None, "item_shell").expect("item id");
        let entry = ConversationEntry::new(
            item,
            None,
            ConversationTime {
                created: Some(1.0),
                ..ConversationTime::default()
            },
            EntryContent::Shell {
                id: "sh_1".into(),
                command: "tail -f log".into(),
                status: ShellStatus::Running,
                exit: None,
                output: None,
            },
        )
        .expect("shell entry");
        Some(HistoryRecord::Entry(Box::new(entry)))
    }
}

impl SessionBackend for TestConnection {
    fn info(&self) -> Pending<'_, BackendInfo> {
        if self.shared.hang_info.load(Ordering::SeqCst) {
            return Box::pin(std::future::pending());
        }
        ready(Ok(BackendInfo {
            version: "test-1".into(),
        }))
    }

    fn events(&self) -> Pending<'_, Box<dyn EventSource>> {
        let receiver = self
            .events
            .lock()
            .expect("events")
            .take()
            .expect("events opened once");
        ready(Ok(
            Box::new(EventStream { receiver }) as Box<dyn EventSource>
        ))
    }

    fn list_sessions<'a>(&'a self, filter: &'a SessionFilter) -> Pending<'a, SessionPage> {
        let sessions = if filter.parent.is_some() {
            Vec::new()
        } else {
            self.shared
                .sessions
                .iter()
                .map(|(id, location)| record_with_revert(id, location, self.staged_revert(id)))
                .collect()
        };
        ready(Ok(SessionPage {
            sessions,
            next: None,
        }))
    }

    fn running_sessions(&self) -> Pending<'_, Vec<SessionId>> {
        ready(Ok(Vec::new()))
    }

    fn session<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, SessionRecord> {
        self.shared.session_calls.fetch_add(1, Ordering::SeqCst);
        if self.shared.hang_session.load(Ordering::SeqCst) {
            return Box::pin(std::future::pending());
        }
        let location = self
            .shared
            .sessions
            .iter()
            .find(|(id, _)| id == session.session().as_str())
            .map_or("/work/a", |(_, location)| location.as_str());
        let id = session.session().as_str();
        ready(Ok(record_with_revert(id, location, self.staged_revert(id))))
    }

    fn create_session<'a>(
        &'a self,
        _new: &'a harness_api::NewSession,
    ) -> Pending<'a, SessionRecord> {
        ready(Err(BackendError::unsupported("creating sessions")))
    }

    fn history<'a>(
        &'a self,
        session: &'a SessionKey,
        _query: &'a HistoryQuery,
    ) -> Pending<'a, HistoryPage> {
        let records = self.shell_entry(session).into_iter().collect();
        ready(Ok(HistoryPage {
            records,
            next: None,
        }))
    }

    fn message<'a>(&'a self, _message: &'a identity::MessageKey) -> Pending<'a, HistoryRecord> {
        ready(Err(BackendError::unsupported("reading one message")))
    }

    fn send_prompt<'a>(
        &'a self,
        target: &'a OperationTarget,
        draft: &'a PromptDraft,
    ) -> Pending<'a, harness_api::InboxUser> {
        ready(Ok(harness_api::InboxUser {
            id: MessageId::try_new("msg_test").expect("message id"),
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

impl Connection for TestConnection {
    fn supports(&self, feature: Feature) -> bool {
        matches!(
            feature,
            Feature::Models
                | Feature::Agents
                | Feature::Commands
                | Feature::Mcp
                | Feature::Skills
                | Feature::Rewind
                | Feature::Shell
        )
    }

    fn prompt_policy(&self) -> PromptPolicy {
        PromptPolicy::default()
    }

    fn rewind(&self) -> &dyn RewindBackend {
        self
    }

    fn catalogs(&self) -> &dyn harness_api::CatalogBackend {
        self
    }

    fn jobs(&self) -> &dyn harness_api::JobBackend {
        self
    }

    fn inspection(&self) -> &dyn harness_api::InspectionBackend {
        self
    }
}

impl RewindBackend for TestConnection {
    fn stage<'a>(
        &'a self,
        _target: &'a OperationTarget,
        boundary: &'a MessageId,
    ) -> Pending<'a, RevertState> {
        ready(Ok(RevertState {
            message_id: boundary.clone(),
            snapshot: Some("cp".into()),
            files: Vec::new(),
            files_mode: harness_api::RewindFiles::Restore,
        }))
    }

    fn stage_with_options<'a>(
        &'a self,
        _target: &'a OperationTarget,
        boundary: &'a MessageId,
        options: RewindOptions,
    ) -> Pending<'a, RevertState> {
        ready(Ok(RevertState {
            message_id: boundary.clone(),
            snapshot: Some("cp".into()),
            files: Vec::new(),
            files_mode: options.files,
        }))
    }

    fn commit<'a>(&'a self, _target: &'a OperationTarget) -> Pending<'a, Option<SessionId>> {
        if self.shared.commit_fails.load(Ordering::SeqCst) {
            return ready(Err(BackendError::new(ErrorKind::Transport, "lost reply")));
        }
        ready(Ok(None))
    }

    fn commit_with_options<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _options: RewindOptions,
    ) -> Pending<'a, Option<SessionId>> {
        if self.shared.commit_fails.load(Ordering::SeqCst) {
            return ready(Err(BackendError::new(ErrorKind::Transport, "lost reply")));
        }
        ready(Ok(None))
    }

    fn clear<'a>(&'a self, _target: &'a OperationTarget) -> Pending<'a, ()> {
        ready(Ok(()))
    }
}

impl harness_api::CatalogBackend for TestConnection {
    fn models<'a>(&'a self, directory: &'a str) -> Pending<'a, Vec<ModelInfo>> {
        self.shared
            .catalog_calls
            .lock()
            .expect("catalog calls")
            .push((self.id, "models".into(), directory.to_owned()));
        ready(Ok(Vec::new()))
    }

    fn agents<'a>(&'a self, directory: &'a str) -> Pending<'a, Vec<AgentInfo>> {
        self.shared
            .catalog_calls
            .lock()
            .expect("catalog calls")
            .push((self.id, "agents".into(), directory.to_owned()));
        ready(Ok(Vec::new()))
    }

    fn commands<'a>(&'a self, directory: &'a str) -> Pending<'a, Vec<CommandInfo>> {
        self.shared
            .catalog_calls
            .lock()
            .expect("catalog calls")
            .push((self.id, "commands".into(), directory.to_owned()));
        ready(Ok(Vec::new()))
    }

    fn mcp_servers<'a>(&'a self, directory: &'a str) -> Pending<'a, Vec<McpServerInfo>> {
        self.shared
            .catalog_calls
            .lock()
            .expect("catalog calls")
            .push((self.id, "mcp".into(), directory.to_owned()));
        ready(Ok(Vec::new()))
    }

    fn skills<'a>(&'a self, directory: &'a str) -> Pending<'a, Vec<SkillSummary>> {
        self.shared
            .catalog_calls
            .lock()
            .expect("catalog calls")
            .push((self.id, "skills".into(), directory.to_owned()));
        ready(Ok(Vec::new()))
    }
}

impl harness_api::JobBackend for TestConnection {
    fn shell_output<'a>(
        &'a self,
        _session: &'a SessionKey,
        _directory: Option<&'a str>,
        _shell: &'a str,
        cursor: Option<u64>,
        _limit: Option<u64>,
    ) -> Pending<'a, ShellOutput> {
        self.shared
            .shell_output_calls
            .lock()
            .expect("shell calls")
            .push((self.id, cursor.unwrap_or(0)));
        if self.shared.hang_shell_output.load(Ordering::SeqCst) {
            return Box::pin(std::future::pending());
        }
        let text = self
            .shared
            .shell_text
            .lock()
            .expect("shell text")
            .get(&self.id)
            .cloned()
            .unwrap_or_default();
        let size = u64::try_from(text.len()).unwrap_or(u64::MAX);
        ready(Ok(ShellOutput {
            text,
            cursor: size,
            size,
            truncated: false,
        }))
    }
}

impl harness_api::InspectionBackend for TestConnection {
    fn usage_limits<'a>(
        &'a self,
        _directory: &'a str,
    ) -> Pending<'a, Option<harness_api::UsageReport>> {
        self.shared.usage_calls.fetch_add(1, Ordering::SeqCst);
        if self.shared.hang_usage.load(Ordering::SeqCst) {
            return Box::pin(std::future::pending());
        }
        ready(Ok(None))
    }

    fn permission_policy<'a>(&'a self, _directory: &'a str) -> Pending<'a, PermissionPolicy> {
        ready(Ok(PermissionPolicy::new(
            harness_api::ApprovalPolicy::OnRequest,
            harness_api::SandboxPolicy::WorkspaceWrite,
        )))
    }
}

fn config(shared: &Arc<TestShared>, server: ServerId, initial: &SessionKey) -> SupervisorConfig {
    SupervisorConfig {
        server,
        connection: runtime::ConnectionSpec {
            connector: Arc::new(TestConnector {
                shared: Arc::clone(shared),
            }),
        },
        initial_session: Some(initial.clone()),
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    }
}

async fn wait_ready(updates: &mut watch::Receiver<Arc<ServerSnapshot>>) {
    wait::wait_watch(
        updates,
        Duration::from_secs(10),
        |snapshot: &Arc<ServerSnapshot>| {
            snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
        },
        |snapshot| format!("never became ready: {:?}", snapshot.status),
    )
    .await;
}

#[tokio::test]
async fn a_hung_reread_does_not_freeze_other_sessions() {
    let shared = Arc::new(TestShared {
        hang_session: AtomicBool::new(true),
        commit_fails: AtomicBool::new(true),
        sessions: vec![
            ("ses_a".into(), "/work/a".into()),
            ("ses_b".into(), "/work/b".into()),
        ],
        ..TestShared::default()
    });
    let server = ServerId::new();
    let a = key(server, "ses_a");
    let b = key(server, "ses_b");
    let handle = runtime::spawn(config(&shared, server, &a));
    let mut updates = handle.subscribe();
    wait_ready(&mut updates).await;

    let target = handle.action_target(&a).expect("target for a");
    let boundary = MessageId::try_new("msg_a").expect("message id");
    let revert = tokio::spawn({
        let handle = handle.clone();
        async move {
            handle
                .revert(
                    target,
                    RevertAction::Commit {
                        boundary,
                        options: None,
                    },
                )
                .await
        }
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while shared.session_calls.load(Ordering::SeqCst) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the revert never reached its reconciliation read"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // The actor is now waiting on a server call that never answers. Another
    // session's event and a command must still be processed promptly.
    shared.emit(
        1,
        ServerChange::SessionStatus {
            session: session_id("ses_b"),
            status: harness_api::SessionStatus::Busy,
        },
    );
    let subscribed =
        tokio::time::timeout(Duration::from_secs(2), handle.subscribe_session(b.clone()))
            .await
            .expect("the actor must still answer a command while a reread hangs")
            .expect("subscribe result");
    drop(subscribed);
    wait::wait_watch(
        &mut updates,
        Duration::from_secs(2),
        |snapshot: &Arc<ServerSnapshot>| {
            snapshot
                .sessions
                .iter()
                .any(|summary| summary.key == b && summary.busy)
        },
        |_| "session b never received its event while a reread hung".to_owned(),
    )
    .await;

    revert.abort();
    handle.shutdown().await;
}

#[tokio::test]
async fn a_reconnect_does_not_freeze_the_actor() {
    let shared = Arc::new(TestShared {
        sessions: vec![
            ("ses_a".into(), "/work/a".into()),
            ("ses_b".into(), "/work/b".into()),
        ],
        ..TestShared::default()
    });
    let server = ServerId::new();
    let a = key(server, "ses_a");
    let b = key(server, "ses_b");
    let handle = runtime::spawn(config(&shared, server, &a));
    let mut updates = handle.subscribe();
    wait_ready(&mut updates).await;

    shared.hang_info.store(true, Ordering::SeqCst);
    handle
        .replace_connection(runtime::ConnectionSpec {
            connector: Arc::new(TestConnector {
                shared: Arc::clone(&shared),
            }),
        })
        .await
        .expect("replace connection accepted");
    wait::wait_watch(
        &mut updates,
        Duration::from_secs(2),
        |snapshot: &Arc<ServerSnapshot>| snapshot.status == ConnectionStatus::Connecting,
        |snapshot| format!("never reported connecting: {:?}", snapshot.status),
    )
    .await;

    let subscribed =
        tokio::time::timeout(Duration::from_secs(2), handle.subscribe_session(b.clone()))
            .await
            .expect("a command must still be answered while connecting hangs")
            .expect("subscribe result");
    drop(subscribed);

    handle.shutdown().await;
}

/// A command that needs the server waits for the attempt already running. It
/// must not be told that the server lacks a feature nobody has asked it about.
#[tokio::test]
async fn a_command_sent_while_connecting_waits_for_the_connection() {
    let shared = Arc::new(TestShared {
        hang_info: AtomicBool::new(true),
        sessions: vec![("ses_a".into(), "/work/a".into())],
        ..TestShared::default()
    });
    let server = ServerId::new();
    let a = key(server, "ses_a");
    let handle = runtime::spawn(config(&shared, server, &a));
    let mut asked = tokio::spawn({
        let handle = handle.clone();
        async move { handle.usage_limits("/work/a".into()).await }
    });
    let early = tokio::time::timeout(Duration::from_millis(100), &mut asked).await;
    assert!(early.is_err(), "answered before the server did: {early:?}");

    shared.hang_info.store(false, Ordering::SeqCst);
    handle
        .replace_connection(runtime::ConnectionSpec {
            connector: Arc::new(TestConnector {
                shared: Arc::clone(&shared),
            }),
        })
        .await
        .expect("a new connection is accepted during the first attempt");
    tokio::time::timeout(Duration::from_secs(5), asked)
        .await
        .expect("the command is answered once connected")
        .expect("task")
        .expect("the supervisor is running")
        .expect("the server answered the read");
    handle.shutdown().await;
}

#[tokio::test]
async fn a_reconnect_settles_a_cancelled_request_with_connection_changed() {
    let shared = Arc::new(TestShared {
        hang_usage: AtomicBool::new(true),
        sessions: vec![("ses_a".into(), "/work/a".into())],
        ..TestShared::default()
    });
    let server = ServerId::new();
    let a = key(server, "ses_a");
    let handle = runtime::spawn(config(&shared, server, &a));
    let mut updates = handle.subscribe();
    wait_ready(&mut updates).await;

    let pending = tokio::spawn({
        let handle = handle.clone();
        async move { handle.usage_limits("/work/a".into()).await }
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while shared.usage_calls.load(Ordering::SeqCst) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the usage read never reached the adapter"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    shared.hang_usage.store(false, Ordering::SeqCst);
    handle
        .replace_connection(runtime::ConnectionSpec {
            connector: Arc::new(TestConnector {
                shared: Arc::clone(&shared),
            }),
        })
        .await
        .expect("replace connection accepted");
    let outcome = tokio::time::timeout(Duration::from_secs(5), pending)
        .await
        .expect("the cancelled request must settle")
        .expect("task");
    let reason = outcome
        .expect("a cancelled read is a typed error, not SupervisorStopped")
        .expect_err("the read was cancelled");
    assert!(
        reason.contains("connection changed"),
        "unexpected cancellation reason: {reason}"
    );

    wait::wait_watch(
        &mut updates,
        Duration::from_secs(5),
        |snapshot: &Arc<ServerSnapshot>| snapshot.status == ConnectionStatus::Ready,
        |snapshot| format!("never reconnected: {:?}", snapshot.status),
    )
    .await;
    handle.shutdown().await;
}

#[tokio::test]
async fn shell_output_continues_after_replace_connection() {
    let shared = Arc::new(TestShared {
        hang_shell_output: AtomicBool::new(true),
        sessions: vec![("ses_a".into(), "/work/a".into())],
        shell_session: Some("ses_a".into()),
        ..TestShared::default()
    });
    shared
        .shell_text
        .lock()
        .expect("shell text")
        .insert(2, "after-reconnect\n".into());
    let server = ServerId::new();
    let a = key(server, "ses_a");
    let handle = runtime::spawn(config(&shared, server, &a));
    let mut updates = handle.subscribe();
    wait_ready(&mut updates).await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while shared.shell_calls(1) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the running shell was never polled on the first connection"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    shared.hang_shell_output.store(false, Ordering::SeqCst);
    handle
        .replace_connection(runtime::ConnectionSpec {
            connector: Arc::new(TestConnector {
                shared: Arc::clone(&shared),
            }),
        })
        .await
        .expect("replace connection accepted");
    wait::wait_watch(
        &mut updates,
        Duration::from_secs(5),
        |snapshot: &Arc<ServerSnapshot>| {
            snapshot
                .shell_outputs
                .iter()
                .any(|view| view.tail.contains("after-reconnect"))
        },
        |snapshot| {
            format!(
                "shell output never continued after replace: {:?}",
                snapshot.shell_outputs
            )
        },
    )
    .await;
    assert!(
        shared.shell_calls(2) > 0,
        "the replacement connection was never polled for the shell"
    );
    handle.shutdown().await;
}

#[tokio::test]
async fn catalogs_of_an_inactive_location_refresh_after_reconnect() {
    let shared = Arc::new(TestShared {
        sessions: vec![
            ("ses_a".into(), "/work/a".into()),
            ("ses_b".into(), "/work/b".into()),
        ],
        ..TestShared::default()
    });
    let server = ServerId::new();
    let a = key(server, "ses_a");
    let b = key(server, "ses_b");
    let handle = runtime::spawn(config(&shared, server, &a));
    let mut updates = handle.subscribe();
    wait_ready(&mut updates).await;

    // Cache the second location's catalogs, then return to the first.
    handle
        .send(ServerCommand::OpenSession(b.clone()))
        .await
        .expect("open b");
    wait::wait_watch(
        &mut updates,
        Duration::from_secs(5),
        |snapshot: &Arc<ServerSnapshot>| {
            snapshot
                .active
                .as_ref()
                .is_some_and(|active| active.key == b)
        },
        |_| "never opened session b".to_owned(),
    )
    .await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !shared.catalog_seen(1, "models", "/work/b") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "location b catalogs were never cached"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    handle
        .send(ServerCommand::OpenSession(a.clone()))
        .await
        .expect("open a");
    wait::wait_watch(
        &mut updates,
        Duration::from_secs(5),
        |snapshot: &Arc<ServerSnapshot>| {
            snapshot
                .active
                .as_ref()
                .is_some_and(|active| active.key == a)
        },
        |_| "never reopened session a".to_owned(),
    )
    .await;

    handle
        .replace_connection(runtime::ConnectionSpec {
            connector: Arc::new(TestConnector {
                shared: Arc::clone(&shared),
            }),
        })
        .await
        .expect("replace connection accepted");
    wait::wait_watch(
        &mut updates,
        Duration::from_secs(5),
        |snapshot: &Arc<ServerSnapshot>| snapshot.status == ConnectionStatus::Ready,
        |snapshot| format!("never reconnected: {:?}", snapshot.status),
    )
    .await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !shared.catalog_seen(2, "models", "/work/b") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the inactive location's catalog was not refreshed after reconnect"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // A Reload event refreshes every cached location too, not only the active one.
    let before = shared.catalog_count("models", "/work/b");
    shared.emit(2, ServerChange::Reload);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while shared.catalog_count("models", "/work/b") <= before {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the inactive location's catalog was not refreshed on Reload"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    handle.shutdown().await;
}
