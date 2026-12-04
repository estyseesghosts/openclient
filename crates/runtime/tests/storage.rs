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

async fn wait_for(
    receiver: &mut watch::Receiver<std::sync::Arc<runtime::ServerSnapshot>>,
    predicate: impl Fn(&runtime::ServerSnapshot) -> bool,
) -> std::sync::Arc<runtime::ServerSnapshot> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        {
            let snapshot = receiver.borrow_and_update().clone();
            if predicate(&snapshot) {
                return snapshot;
            }
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!remaining.is_zero(), "timed out waiting for snapshot");
        tokio::time::timeout(remaining, receiver.changed())
            .await
            .expect("snapshot change should arrive")
            .expect("supervisor should stay alive");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_supervisor_persists_sessions_and_loaded_messages() {
    let server = FakeServer::start(fake_config()).await.expect("fake server");
    let path =
        std::env::temp_dir().join(format!("sandcat-runtime-storage-{}.redb", ServerId::new()));
    let worker = StorageWorker::spawn(&path, StorageConfig::default()).expect("storage worker");
    let server_id = ServerId::new();
    let session = SessionKey::new(
        server_id,
        identity::SessionId::try_new("ses_shared").unwrap(),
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

    let _ = std::fs::remove_file(&path);
}
