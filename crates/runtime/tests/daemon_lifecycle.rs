//! Amaretto daemon lifecycle through the supervisor: a dead socket is
//! reported offline promptly, the supervisor reconnects on its own, and a
//! daemon that stays down does not spin the reconnect loop.

#![cfg(unix)]

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use amaretto_proto::events::NoticeLevel;
use backend_amaretto::AmarettoConnector;
use fake_amaretto::assistant_message_event;
use fake_amaretto::session_meta;
use fake_amaretto::turn_ended_event;
use fake_amaretto::turn_started_event;
use fake_amaretto::user_message_event;
use fake_amaretto::FakeDaemon;
use fake_amaretto::Scenario;
use fake_amaretto::SessionScenario;
use harness_api::BackendError;
use harness_api::Connection;
use harness_api::Connector;
use harness_api::PromptDraft;
use identity::ConnectionEpoch;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use runtime::ConnectionStatus;
use runtime::ServerCommand;
use runtime::ServerSnapshot;
use runtime::SupervisorConfig;
use tokio::sync::watch;

#[path = "support/wait.rs"]
mod wait;

const PARENT: &str = "ses_lifecycle";

fn key(server: ServerId) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(PARENT).expect("session id"))
}

fn config(
    connector: Arc<dyn Connector>,
    server: ServerId,
    session: SessionKey,
) -> SupervisorConfig {
    SupervisorConfig {
        server,
        connection: runtime::ConnectionSpec { connector },
        initial_session: Some(session),
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    }
}

async fn wait_snapshot(
    updates: &mut watch::Receiver<Arc<ServerSnapshot>>,
    ready: impl Fn(&ServerSnapshot) -> bool,
) -> Arc<ServerSnapshot> {
    wait::wait_watch(
        updates,
        Duration::from_secs(15),
        |value| ready(value),
        |snapshot| {
            format!(
                "timed out waiting for snapshot: status={:?} error={:?}",
                snapshot.status, snapshot.last_error
            )
        },
    )
    .await
}

#[derive(Debug)]
struct CountingConnector {
    inner: AmarettoConnector,
    attempts: Arc<AtomicU64>,
}

impl Connector for CountingConnector {
    fn connect(
        &self,
        server: ServerId,
        epoch: ConnectionEpoch,
    ) -> Result<Arc<dyn Connection>, BackendError> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        self.inner.connect(server, epoch)
    }
}

fn has_row(snapshot: &ServerSnapshot, body: &str) -> bool {
    snapshot
        .active
        .as_ref()
        .is_some_and(|active| active.items.iter().any(|item| item.body == body))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_daemon_socket_drop_goes_offline_within_two_seconds_and_reconnects() {
    let scenario = Scenario::default().with_session(
        SessionScenario::new(session_meta(PARENT))
            .event(user_message_event(1, "hello"))
            .event(assistant_message_event(2, "answer"))
            .event(turn_ended_event(3, "t-0", "end_turn")),
    );
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let server = ServerId::new();
    let session = key(server);
    let handle = runtime::spawn(config(
        Arc::new(AmarettoConnector::new(daemon.socket_path().to_path_buf())),
        server,
        session.clone(),
    ));
    let mut updates = handle.subscribe();
    wait_snapshot(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && has_row(snapshot, "answer")
    })
    .await;

    // No request is in flight when the daemon drops the socket.
    let dropped = tokio::time::Instant::now();
    daemon.drop_client_connections();
    wait::wait_watch(
        &mut updates,
        Duration::from_secs(2),
        |snapshot| snapshot.status == ConnectionStatus::Offline,
        |snapshot| {
            format!(
                "the dropped socket must go offline within 2 seconds: status={:?} error={:?}",
                snapshot.status, snapshot.last_error
            )
        },
    )
    .await;
    assert!(
        dropped.elapsed() < Duration::from_secs(2),
        "offline took {:?}",
        dropped.elapsed()
    );

    // The supervisor reconnects on its own and keeps the same session.
    wait_snapshot(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot
                .active
                .as_ref()
                .is_some_and(|active| active.key == session)
    })
    .await;

    // Committed events flow again on that session.
    let event = assistant_message_event(0, "after reconnect");
    daemon
        .append_event(PARENT, &event.kind, event.payload)
        .expect("append event");
    wait_snapshot(&mut updates, |snapshot| {
        has_row(snapshot, "after reconnect")
    })
    .await;

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn events_logged_while_disconnected_appear_exactly_once_after_reconnect() {
    let scenario = Scenario::default().with_session(
        SessionScenario::new(session_meta(PARENT))
            .event(user_message_event(1, "hello"))
            .event(assistant_message_event(2, "answer"))
            .event(turn_ended_event(3, "t-0", "end_turn")),
    );
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let server = ServerId::new();
    let session = key(server);
    let handle = runtime::spawn(config(
        Arc::new(AmarettoConnector::new(daemon.socket_path().to_path_buf())),
        server,
        session,
    ));
    let mut updates = handle.subscribe();
    wait_snapshot(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && has_row(snapshot, "answer")
    })
    .await;

    daemon.drop_client_connections();
    wait::wait_watch(
        &mut updates,
        Duration::from_secs(2),
        |snapshot| snapshot.status == ConnectionStatus::Offline,
        |snapshot| {
            format!(
                "expected offline within 2 seconds: status={:?} error={:?}",
                snapshot.status, snapshot.last_error
            )
        },
    )
    .await;
    let event = assistant_message_event(0, "while away");
    daemon
        .append_event(PARENT, &event.kind, event.payload)
        .expect("append event while disconnected");

    let snapshot = wait_snapshot(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && has_row(snapshot, "while away")
    })
    .await;
    let active = snapshot.active.as_ref().expect("active conversation");
    let away = active
        .items
        .iter()
        .filter(|item| item.body == "while away")
        .count();
    let answer = active
        .items
        .iter()
        .filter(|item| item.body == "answer")
        .count();
    assert_eq!(away, 1, "an event logged while away appears exactly once");
    assert_eq!(
        answer, 1,
        "prior history is not duplicated by the reconnect"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    daemon.shutdown().await;
}

const CORE_STARTING: &str = "core is starting; queue state is not known yet";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_stale_core_starting_error_clears_when_the_next_turn_starts() {
    let scenario = Scenario::default().with_session(
        SessionScenario::new(session_meta(PARENT))
            .with_core_starting()
            .event(user_message_event(1, "hello"))
            .event(assistant_message_event(2, "answer"))
            .event(turn_ended_event(3, "t-0", "end_turn")),
    );
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let server = ServerId::new();
    let session = key(server);
    let handle = runtime::spawn(config(
        Arc::new(AmarettoConnector::new(daemon.socket_path().to_path_buf())),
        server,
        session.clone(),
    ));
    let mut updates = handle.subscribe();
    wait_snapshot(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && has_row(snapshot, "answer")
    })
    .await;
    wait_snapshot(&mut updates, |snapshot| {
        snapshot.last_error.as_deref() == Some(CORE_STARTING)
    })
    .await;

    daemon.set_queue_core_starting(PARENT, false);
    let started = turn_started_event(0, "t-next");
    daemon
        .append_event(PARENT, &started.kind, started.payload)
        .expect("start next turn");
    wait_snapshot(&mut updates, |snapshot| snapshot.last_error.is_none()).await;

    let ended = turn_ended_event(0, "t-next", "end_turn");
    daemon
        .append_event(PARENT, &ended.kind, ended.payload)
        .expect("end next turn");
    wait_snapshot(&mut updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.key == session && !summary.busy)
    })
    .await;
    assert!(
        updates.borrow().last_error.is_none(),
        "the stale error must stay cleared after the turn finishes: {:?}",
        updates.borrow().last_error
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_successful_inbox_read_clears_the_core_starting_error() {
    let scenario = Scenario::default().with_session(
        SessionScenario::new(session_meta(PARENT))
            .with_core_starting()
            .event(user_message_event(1, "hello")),
    );
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let server = ServerId::new();
    let session = key(server);
    let handle = runtime::spawn(config(
        Arc::new(AmarettoConnector::new(daemon.socket_path().to_path_buf())),
        server,
        session,
    ));
    let mut updates = handle.subscribe();
    wait_snapshot(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && has_row(snapshot, "hello")
    })
    .await;
    wait_snapshot(&mut updates, |snapshot| {
        snapshot.last_error.as_deref() == Some(CORE_STARTING)
    })
    .await;

    daemon.set_queue_core_starting(PARENT, false);
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh requested");
    wait_snapshot(&mut updates, |snapshot| snapshot.last_error.is_none()).await;

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_error_that_still_applies_is_not_cleared_by_a_turn_start() {
    let scenario = Scenario::default().with_session(
        SessionScenario::new(session_meta(PARENT))
            .event(user_message_event(1, "hello"))
            .event(assistant_message_event(2, "answer"))
            .event(turn_ended_event(3, "t-0", "end_turn")),
    );
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let server = ServerId::new();
    let session = key(server);
    let handle = runtime::spawn(config(
        Arc::new(AmarettoConnector::new(daemon.socket_path().to_path_buf())),
        server,
        session.clone(),
    ));
    let mut updates = handle.subscribe();
    wait_snapshot(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && has_row(snapshot, "answer")
    })
    .await;
    daemon.broadcast_notice(PARENT, NoticeLevel::Error, "core exited");
    wait_snapshot(&mut updates, |snapshot| {
        snapshot.last_error.as_deref() == Some("core exited")
    })
    .await;

    let started = turn_started_event(0, "t-next");
    daemon
        .append_event(PARENT, &started.kind, started.payload)
        .expect("start next turn");
    wait_snapshot(&mut updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.key == session && summary.busy)
    })
    .await;
    assert_eq!(
        updates.borrow().last_error.as_deref(),
        Some("core exited"),
        "an error that still applies must stay"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_prompt_sent_while_the_daemon_is_down_is_refused_and_never_sent_twice() {
    let scenario = Scenario::default().with_session(
        SessionScenario::new(session_meta(PARENT))
            .event(user_message_event(1, "hello"))
            .event(assistant_message_event(2, "answer"))
            .event(turn_ended_event(3, "t-0", "end_turn")),
    );
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let socket = daemon.socket_path().to_path_buf();
    let server = ServerId::new();
    let session = key(server);
    let handle = runtime::spawn(config(
        Arc::new(AmarettoConnector::new(socket.clone())),
        server,
        session.clone(),
    ));
    let mut updates = handle.subscribe();
    wait_snapshot(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && has_row(snapshot, "answer")
    })
    .await;
    let target = handle.action_target(&session).expect("captured target");

    daemon.shutdown().await;
    wait::wait_watch(
        &mut updates,
        Duration::from_secs(2),
        |snapshot| snapshot.status == ConnectionStatus::Offline,
        |snapshot| {
            format!(
                "expected offline within 2 seconds: status={:?} error={:?}",
                snapshot.status, snapshot.last_error
            )
        },
    )
    .await;
    let outcome = handle
        .submit_prompt(
            target,
            PromptDraft {
                text: "sent while down".into(),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("prompt command");
    assert!(
        !outcome.is_accepted(),
        "a prompt sent while down must not be reported admitted: {outcome:?}"
    );
    assert!(
        matches!(
            outcome,
            runtime::SubmissionOutcome::NotAdmitted { .. }
                | runtime::SubmissionOutcome::Unknown { .. }
        ),
        "a prompt sent while down must be reported failed or unknown: {outcome:?}"
    );

    let replacement = FakeDaemon::bind(
        socket,
        Scenario::default().with_session(SessionScenario::new(session_meta(PARENT))),
    )
    .await
    .expect("bind replacement daemon");
    wait_snapshot(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    assert!(
        replacement
            .received_of_type(amaretto_proto::client::SESSION_INPUT)
            .is_empty(),
        "a prompt refused while down must never be sent after reconnect"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    replacement.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_prompt_sent_as_the_socket_dies_is_reported_and_never_resent() {
    let scenario = Scenario::default().with_session(
        SessionScenario::new(session_meta(PARENT))
            .event(user_message_event(1, "hello"))
            .event(assistant_message_event(2, "answer"))
            .event(turn_ended_event(3, "t-0", "end_turn")),
    );
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let socket = daemon.socket_path().to_path_buf();
    let server = ServerId::new();
    let session = key(server);
    let handle = runtime::spawn(config(
        Arc::new(AmarettoConnector::new(socket.clone())),
        server,
        session.clone(),
    ));
    let mut updates = handle.subscribe();
    wait_snapshot(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && has_row(snapshot, "answer")
    })
    .await;
    let target = handle.action_target(&session).expect("captured target");

    daemon.shutdown().await;
    let outcome = handle
        .submit_prompt(
            target,
            PromptDraft {
                text: "sent as the socket died".into(),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("prompt command");
    assert!(
        matches!(
            outcome,
            runtime::SubmissionOutcome::NotAdmitted { .. }
                | runtime::SubmissionOutcome::Unknown { .. }
        ),
        "a prompt racing the daemon death must be reported, never silently lost: {outcome:?}"
    );

    let replacement = FakeDaemon::bind(
        socket,
        Scenario::default().with_session(SessionScenario::new(session_meta(PARENT))),
    )
    .await
    .expect("bind replacement daemon");
    wait_snapshot(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    assert!(
        replacement
            .received_of_type(amaretto_proto::client::SESSION_INPUT)
            .is_empty(),
        "the unacknowledged prompt must not be sent a second time after reconnect"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    replacement.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_daemon_that_stays_down_does_not_cause_a_tight_reconnect_loop() {
    let scenario = Scenario::default().with_session(SessionScenario::new(session_meta(PARENT)));
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let attempts = Arc::new(AtomicU64::new(0));
    let connector = Arc::new(CountingConnector {
        inner: AmarettoConnector::new(daemon.socket_path().to_path_buf()),
        attempts: Arc::clone(&attempts),
    });
    let server = ServerId::new();
    let session = key(server);
    let handle = runtime::spawn(config(connector, server, session));
    let mut updates = handle.subscribe();
    wait_snapshot(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    assert_eq!(attempts.load(Ordering::SeqCst), 1, "one initial dial");

    daemon.shutdown().await;
    wait::wait_watch(
        &mut updates,
        Duration::from_secs(2),
        |snapshot| snapshot.status == ConnectionStatus::Offline,
        |snapshot| {
            format!(
                "a stopped daemon must go offline within 2 seconds: status={:?} error={:?}",
                snapshot.status, snapshot.last_error
            )
        },
    )
    .await;

    let baseline = attempts.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(2)).await;
    let retries = attempts.load(Ordering::SeqCst) - baseline;
    assert!(
        retries >= 1,
        "a daemon that stays down must still be retried"
    );
    assert!(
        retries <= 3,
        "a daemon that stays down must back off, got {retries} dials in 2 seconds"
    );
    assert_eq!(
        updates.borrow().status,
        ConnectionStatus::Offline,
        "status stays offline while the daemon is down"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
}
