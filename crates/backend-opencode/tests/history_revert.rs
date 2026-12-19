//! Conversation revert and staged file rewind stay separate on OpenCode.

use std::sync::Arc;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use harness_api::Connection;
use harness_api::Feature;
use harness_api::RewindFiles;
use harness_api::RewindOptions;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::MessageId;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use serde_json::json;
use transport::ClientLimits;
use transport::ServerEndpoint;
use transport::TransportSecurity;

const EPOCH: u64 = 1;
const SESSION: &str = "ses_revert";

async fn connection() -> (FakeServer, Arc<dyn Connection>, OperationTarget) {
    let config = FakeConfig {
        sessions: vec![json!({
            "id": SESSION,
            "projectID": "prj_shared",
            "agent": "build",
            "model": {"id": "model", "providerID": "provider"},
            "cost": 0.0,
            "tokens": {
                "input": 0, "output": 0, "reasoning": 0,
                "cache": {"read": 0, "write": 0}
            },
            "time": {"created": 1.0, "updated": 2.0},
            "title": "Revert",
            "location": {"directory": "/srv/repo"},
            "outcome": "succeeded"
        })],
        ..FakeConfig::default()
    };
    let server = FakeServer::start(config).await.expect("fake server");
    let endpoint = ServerEndpoint::parse(&server.base_url(), TransportSecurity::AllowPlaintext)
        .expect("plain test endpoint");
    let connector =
        backend_opencode::OpenCodeConnector::shared(endpoint, None, ClientLimits::default());
    let server_id = ServerId::new();
    let connection = connector
        .connect(server_id, ConnectionEpoch::new(EPOCH))
        .expect("connection");
    let key = SessionKey::new(server_id, SessionId::try_new(SESSION).expect("session id"));
    let target = OperationTarget::new(key, BindingRevision::new(1), ConnectionEpoch::new(EPOCH));
    (server, connection, target)
}

#[tokio::test]
async fn conversation_revert_stages_without_files_then_commits() {
    let (server, connection, target) = connection().await;
    assert!(connection.supports(Feature::HistoryRevert));
    assert!(connection.supports(Feature::Rewind));
    let boundary = MessageId::try_new("msg_1").expect("message id");

    connection
        .management()
        .revert_history(&target, &boundary)
        .await
        .expect("conversation revert");

    let shared = server.state();
    let state = shared.lock().await;
    assert_eq!(state.config.revert_steps, ["stage", "commit"]);
    assert_eq!(
        state.config.revert_files,
        [Some(false), None],
        "a conversation revert never restores files"
    );
    drop(state);
    server.shutdown();
}

#[tokio::test]
async fn staged_file_rewind_is_a_separate_explicit_path() {
    let (server, connection, target) = connection().await;
    let boundary = MessageId::try_new("msg_1").expect("message id");

    let staged = connection
        .rewind()
        .stage(&target, &boundary)
        .await
        .expect("file stage");
    assert_eq!(staged.files_mode, RewindFiles::Restore);
    connection
        .rewind()
        .clear(&target)
        .await
        .expect("explicit clear");
    let conversation = connection
        .rewind()
        .stage_with_options(&target, &boundary, RewindOptions::conversation_only())
        .await
        .expect("conversation stage");
    assert_eq!(conversation.files_mode, RewindFiles::ConversationOnly);
    connection.rewind().commit(&target).await.expect("commit");

    let shared = server.state();
    let state = shared.lock().await;
    assert_eq!(
        state.config.revert_steps,
        ["stage", "clear", "stage", "commit"],
        "a stage is always followed by an explicit clear or commit"
    );
    assert_eq!(
        state.config.revert_files,
        [Some(true), None, Some(false), None]
    );
    drop(state);
    server.shutdown();
}
