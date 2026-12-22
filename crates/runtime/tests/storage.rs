use std::time::Duration;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use identity::ServerId;
use identity::SessionKey;
use runtime::ConnectionStatus;
use runtime::ServerCommand;
use runtime::SupervisorConfig;
use storage_redb::StorageConfig;
use storage_redb::StorageWorker;
use storage_redb::Store;
use tokio::sync::watch;
use transport::ClientLimits;
use transport::Credential;
use transport::SecretString;
use transport::ServerEndpoint;
use transport::TransportSecurity;

const PASSWORD: &str = "runtime-storage-password";

#[path = "support/temp_file.rs"]
mod temp_file;
#[path = "support/wait.rs"]
mod wait;

fn fake_config() -> FakeConfig {
    let session = serde_json::json!({
        "id": "ses_shared",
        "projectID": "prj_shared",
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "cost": 0.0,
        "tokens": {
            "input": 0, "output": 0, "reasoning": 0,
            "cache": {"read": 0, "write": 0}
        },
        "time": {"created": 1.0, "updated": 2.0},
        "title": "Shared session",
        "location": {"directory": "/srv/repo"},
        "outcome": "succeeded"
    });
    let messages = [
        serde_json::json!({
            "id": "msg_user",
            "type": "user",
            "time": {"created": 1.0},
            "text": "hello"
        }),
        serde_json::json!({
            "id": "msg_assistant",
            "type": "assistant",
            "time": {"created": 2.0},
            "agent": "build",
            "model": {"id": "model", "providerID": "provider"},
            "content": [{"type": "text", "text": "answer"}]
        }),
    ];
    let mut messages_by_session = std::collections::HashMap::new();
    messages_by_session.insert("ses_shared".to_string(), messages.to_vec());
    FakeConfig {
        password: Some(PASSWORD.into()),
        sessions: vec![session],
        messages: messages_by_session,
        ..FakeConfig::default()
    }
}

fn session_json(id: &str, title: &str) -> serde_json::Value {
    serde_json::json!({
        "id": id,
        "projectID": "prj_shared",
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "cost": 0.0,
        "tokens": {
            "input": 0, "output": 0, "reasoning": 0,
            "cache": {"read": 0, "write": 0}
        },
        "time": {"created": 1.0, "updated": 2.0},
        "title": title,
        "location": {"directory": "/srv/repo"},
        "outcome": "succeeded"
    })
}

fn two_session_config() -> FakeConfig {
    FakeConfig {
        password: Some(PASSWORD.into()),
        sessions: vec![
            session_json("ses_shared", "Shared session"),
            session_json("ses_second", "Second session"),
        ],
        ..FakeConfig::default()
    }
}

async fn wait_for(
    receiver: &mut watch::Receiver<std::sync::Arc<runtime::ServerSnapshot>>,
    predicate: impl Fn(&runtime::ServerSnapshot) -> bool,
) -> std::sync::Arc<runtime::ServerSnapshot> {
    wait::wait_watch(
        receiver,
        Duration::from_secs(5),
        |value| predicate(value),
        |snapshot| {
            format!(
                "timed out waiting for snapshot: status={:?} error={:?}",
                snapshot.status, snapshot.last_error
            )
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_supervisor_persists_sessions_and_loaded_messages() {
    let server = FakeServer::start(fake_config()).await.expect("fake server");
    let path = temp_file::TempFile::new(
        std::env::temp_dir().join(format!("sandcat-runtime-storage-{}.redb", ServerId::new())),
    );
    let worker = StorageWorker::spawn(&path, StorageConfig::default()).expect("storage worker");
    let server_id = ServerId::new();
    let session = SessionKey::new(
        server_id,
        identity::SessionId::try_new("ses_shared").expect("session id"),
    );
    let config = SupervisorConfig {
        server: server_id,
        connection: runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                ServerEndpoint::parse(&server.base_url(), TransportSecurity::AllowPlaintext)
                    .expect("endpoint"),
                Some(Credential::Basic {
                    username: "opencode".into(),
                    password: SecretString::new(PASSWORD),
                }),
                ClientLimits::default(),
            ),
        },
        initial_session: Some(session.clone()),
        storage: Some(worker.handle()),
        residency: runtime::ResidencyBudget::default(),
    };

    let handle = runtime::spawn(config);
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot
                .active
                .as_ref()
                .is_some_and(|active| active.items.len() >= 2)
    })
    .await;
    assert_eq!(snapshot.server, server_id);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown should send");
    let stopped = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Stopped
    })
    .await;
    assert_eq!(stopped.status, ConnectionStatus::Stopped);

    worker.shutdown().await.expect("storage should flush");

    let store = Store::open(&path).expect("database should reopen");
    let stored_session = store
        .session(server_id, session.session())
        .expect("session should read")
        .expect("session should be cached");
    assert_eq!(stored_session.project_id, "prj_shared");
    assert_eq!(stored_session.title, "Shared session");
    let messages = store
        .messages(server_id, session.session())
        .expect("messages should scan");
    assert_eq!(messages.len(), 2);
    assert!(messages
        .iter()
        .any(|record| record.message_id == "msg_user"));
    assert!(messages
        .iter()
        .any(|record| record.message_id == "msg_assistant"));
    assert!(store.cache_bytes().expect("bytes") > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_store_does_not_set_last_error_and_sessions_are_saved_later() {
    let server = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let path = temp_file::TempFile::new(
        std::env::temp_dir().join(format!("sandcat-runtime-storage-{}.redb", ServerId::new())),
    );
    let slow = StorageConfig {
        queue_capacity: 1,
        flush_interval: Duration::from_secs(3600),
        cache_budget_interval: Duration::from_secs(3600),
        ..StorageConfig::default()
    };
    let worker = StorageWorker::spawn(&path, slow).expect("storage worker");
    let storage = worker.handle();
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let resume = std::sync::Arc::new(tokio::sync::Notify::new());
    storage
        .pause_processing_for_test(entered_tx, resume.clone())
        .await
        .expect("pause command should be accepted");
    tokio::time::timeout(Duration::from_secs(2), entered_rx)
        .await
        .expect("worker should enter the pause")
        .expect("pause signal");

    let server_id = ServerId::new();
    let config = SupervisorConfig {
        server: server_id,
        connection: runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                ServerEndpoint::parse(&server.base_url(), TransportSecurity::AllowPlaintext)
                    .expect("endpoint"),
                Some(Credential::Basic {
                    username: "opencode".into(),
                    password: SecretString::new(PASSWORD),
                }),
                ClientLimits::default(),
            ),
        },
        initial_session: None,
        storage: Some(storage.clone()),
        residency: runtime::ResidencyBudget::default(),
    };
    let handle = runtime::spawn(config);
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 2
    })
    .await;
    assert_eq!(
        snapshot.last_error, None,
        "a full storage queue is backpressure, not a connection error"
    );

    resume.notify_one();
    storage.flush().await.expect("flush after resume");

    // The first change after the backlog offers the whole session list again.
    server
        .state()
        .emit(serde_json::json!({
            "id": "evt_rename_1",
            "created": 4_000_000_000_000.0,
            "type": "session.renamed",
            "data": {"sessionID": "ses_shared", "title": "Renamed once"}
        }))
        .await
        .expect("emit first rename");
    wait_for(&mut updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.title == "Renamed once")
    })
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    server
        .state()
        .emit(serde_json::json!({
            "id": "evt_rename_2",
            "created": 4_000_000_000_000.0,
            "type": "session.renamed",
            "data": {"sessionID": "ses_shared", "title": "Renamed after backlog"}
        }))
        .await
        .expect("emit second rename");
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.title == "Renamed after backlog")
    })
    .await;
    assert_eq!(snapshot.last_error, None);
    storage.flush().await.expect("flush after retry");

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown should send");
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Stopped
    })
    .await;
    worker.shutdown().await.expect("storage should flush");

    let store = Store::open(&path).expect("database should reopen");
    let shared = identity::SessionId::try_new("ses_shared").expect("session id");
    let stored = store
        .session(server_id, &shared)
        .expect("session should read")
        .expect("renamed session should be saved");
    assert_eq!(stored.title, "Renamed after backlog");
    let second = identity::SessionId::try_new("ses_second").expect("session id");
    assert!(
        store
            .session(server_id, &second)
            .expect("session should read")
            .is_some(),
        "the session dropped during the backlog is saved with the next change"
    );
}
