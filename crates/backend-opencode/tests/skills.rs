//! The skill catalog reaches the neutral contract from a fake server.

use std::sync::Arc;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use harness_api::CatalogBackend;
use harness_api::ErrorKind;
use harness_api::Feature;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use serde_json::json;
use transport::ClientLimits;
use transport::ServerEndpoint;
use transport::TransportSecurity;

async fn connection() -> (FakeServer, Arc<dyn harness_api::Connection>) {
    let server = FakeServer::start(FakeConfig::default())
        .await
        .expect("fake server");
    let endpoint = ServerEndpoint::parse(&server.base_url(), TransportSecurity::AllowPlaintext)
        .expect("plain test endpoint");
    let connector =
        backend_opencode::OpenCodeConnector::shared(endpoint, None, ClientLimits::default());
    let connection = connector
        .connect(ServerId::new(), ConnectionEpoch::new(1))
        .expect("connection");
    (server, connection)
}

#[tokio::test]
async fn listed_skills_reach_the_neutral_contract_without_a_body() {
    let (server, connection) = connection().await;
    assert!(connection.supports(Feature::Skills));
    assert!(connection.supports(Feature::SkillFiles));
    assert!(connection.supports(Feature::SkillActivation));

    let skills = connection
        .catalogs()
        .skills("/work")
        .await
        .expect("skill catalog");
    assert_eq!(skills.len(), 1);
    assert_eq!(skills[0].id, "sk_1");
    assert_eq!(skills[0].name, "review");
    assert_eq!(
        skills[0].description, None,
        "a missing description is unknown, not an empty string"
    );
    assert!(!skills[0].autoinvoke);

    let rendered = serde_json::to_string(&skills).expect("encode");
    assert!(!rendered.contains("SKILL.md"), "a skill path was retained");
    assert!(!rendered.contains("content"), "a skill body was retained");

    server.shutdown();
}

#[tokio::test]
async fn a_skill_file_reaches_the_neutral_contract_as_bytes() {
    let (server, connection) = connection().await;

    let file = connection
        .catalogs()
        .skill_file("/work", "sk_1", "SKILL.md", 4096)
        .await
        .expect("skill file");
    assert_eq!(
        file.bytes, b"# Review\n\nRead the diff before approving.\n",
        "the server's bytes must survive unchanged"
    );
    assert_eq!(
        file.content_type.as_deref(),
        Some("application/octet-stream")
    );

    let shared = server.state();
    let state = shared.lock().await;
    assert_eq!(
        state.skill_file_reads,
        [("/work".to_owned(), "sk_1".to_owned(), "SKILL.md".to_owned())]
    );

    server.shutdown();
}

#[tokio::test]
async fn an_unknown_skill_file_is_a_not_found_error() {
    let (server, connection) = connection().await;

    let error = connection
        .catalogs()
        .skill_file("/work", "sk_1", "missing.md", 4096)
        .await
        .expect_err("no such file");
    assert_eq!(error.kind, ErrorKind::NotFound, "{error}");

    server.shutdown();
}

#[tokio::test]
async fn activating_a_skill_reaches_the_session() {
    let config = FakeConfig {
        sessions: vec![json!({
            "id": "ses_skill",
            "projectID": "prj_shared",
            "agent": "build",
            "model": {"id": "model", "providerID": "provider"},
            "cost": 0.0,
            "tokens": {
                "input": 0, "output": 0, "reasoning": 0,
                "cache": {"read": 0, "write": 0}
            },
            "time": {"created": 1.0, "updated": 2.0},
            "title": "Skill",
            "location": {"directory": "/work"},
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
        .connect(server_id, ConnectionEpoch::new(1))
        .expect("connection");
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_skill").expect("session id"),
    );
    let target = OperationTarget::new(key, BindingRevision::new(1), ConnectionEpoch::new(1));

    connection
        .management()
        .activate_skill(&target, "sk_1", Some(true))
        .await
        .expect("activation");
    connection
        .management()
        .activate_skill(&target, "sk_1", None)
        .await
        .expect("activation with the server default");

    let shared = server.state();
    let state = shared.lock().await;
    assert_eq!(state.skill_activations.len(), 2);
    assert_eq!(state.skill_activations[0].0, "ses_skill");
    assert_eq!(
        state.skill_activations[0].1,
        json!({"id": "sk_1", "resume": true})
    );
    assert_eq!(
        state.skill_activations[1].1,
        json!({"id": "sk_1"}),
        "an absent resume must stay absent, not become false"
    );

    server.shutdown();
}

#[tokio::test]
async fn no_skill_catalog_is_the_unsupported_sentinel() {
    let unsupported = harness_api::Unsupported;
    let error = unsupported
        .skills("/work")
        .await
        .expect_err("no skill catalog");
    assert_eq!(error.kind, ErrorKind::Incompatible);
    assert!(error.message.contains("skills"), "{error}");
}
