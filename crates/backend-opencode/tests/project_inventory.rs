//! Project inventory reaches the neutral contract from a fake server.

use std::sync::Arc;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use harness_api::ErrorKind;
use harness_api::Feature;
use harness_api::InspectionBackend;
use identity::ConnectionEpoch;
use identity::ServerId;
use serde_json::json;
use transport::ClientLimits;
use transport::ServerEndpoint;
use transport::TransportSecurity;

async fn connection(config: FakeConfig) -> (FakeServer, Arc<dyn harness_api::Connection>) {
    let server = FakeServer::start(config).await.expect("fake server");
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
async fn listed_projects_keep_server_identity_and_unknown_fields() {
    let config = FakeConfig {
        projects: vec![
            json!({
                "id": "prj_a", "canonical": "C:/Work/a", "name": "Alpha",
                "time": {"created": 10, "updated": 20, "active": 30},
                "futureField": {"nested": true}
            }),
            json!({
                "id": "prj_b", "canonical": "/srv/b",
                "time": {"created": 1, "updated": 2, "active": 3}
            }),
        ],
        ..FakeConfig::default()
    };
    let (server, connection) = connection(config).await;
    assert!(connection.supports(Feature::Projects));

    let projects = connection
        .inspection()
        .projects()
        .await
        .expect("project inventory");
    assert_eq!(projects.len(), 2);
    assert_eq!(projects[0].id.as_str(), "prj_a");
    assert_eq!(projects[0].canonical, "C:/Work/a");
    assert_eq!(projects[0].name.as_deref(), Some("Alpha"));
    assert_eq!(projects[0].time.created_ms, 10);
    assert_eq!(projects[0].time.updated_ms, 20);
    assert_eq!(projects[0].time.active_ms, 30);
    assert_eq!(
        projects[0].extra["futureField"],
        json!({"nested": true}),
        "an unknown project field survives the adapter mapping"
    );
    assert_eq!(projects[1].id.as_str(), "prj_b");
    assert_eq!(projects[1].name, None, "an absent name is not an empty one");

    server.shutdown();
}

#[tokio::test]
async fn an_empty_project_list_is_not_the_unsupported_sentinel() {
    // Sessions exist, but the server reports no projects: the answer must
    // stay empty instead of grouping the sessions into an invented project.
    let config = FakeConfig {
        projects: Vec::new(),
        sessions: vec![json!({
            "id": "ses_1",
            "projectID": "prj_inferred",
            "model": {"id": "model", "providerID": "provider"},
            "cost": 0.0,
            "tokens": {
                "input": 0, "output": 0, "reasoning": 0,
                "cache": {"read": 0, "write": 0}
            },
            "time": {"created": 1.0, "updated": 2.0},
            "title": "Only a session",
            "location": {"directory": "/srv/repo"},
            "outcome": "succeeded"
        })],
        ..FakeConfig::default()
    };
    let (server, connection) = connection(config).await;

    let empty = connection
        .inspection()
        .projects()
        .await
        .expect("an empty inventory is a real answer");
    assert!(empty.is_empty());

    let unsupported = harness_api::Unsupported;
    let error = unsupported
        .projects()
        .await
        .expect_err("no project inventory");
    assert_eq!(error.kind, ErrorKind::Incompatible);
    assert!(error.message.contains("projects"), "{error}");

    server.shutdown();
}
