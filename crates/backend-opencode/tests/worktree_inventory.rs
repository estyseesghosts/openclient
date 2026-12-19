//! Worktree inventory reaches the neutral contract from a fake server.

use std::collections::HashMap;
use std::sync::Arc;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use harness_api::ErrorKind;
use harness_api::Feature;
use harness_api::InspectionBackend;
use identity::ConnectionEpoch;
use identity::ProjectId;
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
async fn listed_worktrees_keep_directory_strategy_and_unknown_fields() {
    let config = FakeConfig {
        worktrees: HashMap::from([(
            "prj_shared".to_owned(),
            vec![json!({
                "directory": "D:/Work/repo-feature",
                "strategy": "clone",
                "futureWorktreeField": {"kept": true}
            })],
        )]),
        ..FakeConfig::default()
    };
    let (server, connection) = connection(config).await;
    assert!(connection.supports(Feature::Worktrees));

    let project = ProjectId::try_new("prj_shared").expect("project id");
    let worktrees = connection
        .inspection()
        .worktrees(&project)
        .await
        .expect("worktree inventory");
    assert_eq!(worktrees.len(), 1);
    assert_eq!(worktrees[0].directory, "D:/Work/repo-feature");
    assert_eq!(worktrees[0].strategy.as_deref(), Some("clone"));
    assert_eq!(
        worktrees[0].extra["futureWorktreeField"],
        json!({"kept": true}),
        "an unknown worktree field survives the adapter mapping"
    );

    server.shutdown();
}

#[tokio::test]
async fn an_empty_worktree_list_is_not_the_unsupported_sentinel() {
    let (server, connection) = connection(FakeConfig::default()).await;

    let project = ProjectId::try_new("prj_other").expect("project id");
    let empty = connection
        .inspection()
        .worktrees(&project)
        .await
        .expect("an empty inventory is a real answer");
    assert!(empty.is_empty());

    let unsupported = harness_api::Unsupported;
    let error = unsupported
        .worktrees(&project)
        .await
        .expect_err("no worktree inventory");
    assert_eq!(error.kind, ErrorKind::Incompatible);
    assert!(error.message.contains("worktrees"), "{error}");

    server.shutdown();
}
