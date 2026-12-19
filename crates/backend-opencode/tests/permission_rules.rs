//! Saved permission rules reach the neutral contract from a fake server.

use std::sync::Arc;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use harness_api::ErrorKind;
use harness_api::Feature;
use harness_api::InspectionBackend;
use harness_api::PermissionEffect;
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

fn saved(id: &str, action: &str, resource: &str) -> serde_json::Value {
    json!({
        "id": id,
        "projectID": "prj_shared",
        "action": action,
        "resource": resource,
        "time": {"created": 1.0, "updated": 2.0}
    })
}

#[tokio::test]
async fn saved_rules_reach_the_neutral_ruleset_in_order() {
    let config = FakeConfig {
        saved_permissions: vec![
            saved("psv_1", "bash", "git status"),
            saved("psv_2", "edit", "src/main.rs"),
        ],
        ..FakeConfig::default()
    };
    let (server, connection) = connection(config).await;

    let rules = connection
        .inspection()
        .permission_rules("/work")
        .await
        .expect("saved rules");
    assert_eq!(rules.len(), 2);
    assert_eq!(rules.rules()[0].action, "bash");
    assert_eq!(rules.rules()[0].resource, "git status");
    assert_eq!(
        rules.rules()[0].effect,
        PermissionEffect::Unspecified,
        "the pinned saved-rule payload carries no effect"
    );
    assert_ne!(rules.rules()[0].effect, PermissionEffect::Allow);
    assert_eq!(rules.rules()[1].action, "edit");

    server.shutdown();
}

#[tokio::test]
async fn an_empty_saved_list_is_not_the_unsupported_sentinel() {
    let (server, connection) = connection(FakeConfig::default()).await;

    let empty = connection
        .inspection()
        .permission_rules("/work")
        .await
        .expect("an empty saved list is a real answer");
    assert!(empty.is_empty());

    let unsupported = harness_api::Unsupported;
    let error = unsupported
        .permission_rules("/work")
        .await
        .expect_err("no saved-rule read");
    assert_eq!(error.kind, ErrorKind::Incompatible);
    assert!(error.message.contains("permission rules"), "{error}");

    server.shutdown();
}

#[tokio::test]
async fn opencode_advertises_saved_rule_reads() {
    let (server, connection) = connection(FakeConfig::default()).await;

    assert!(connection.supports(Feature::PermissionRules));
    assert!(
        connection.supports_coherence_violations().is_empty(),
        "{:?}",
        connection.supports_coherence_violations()
    );
    assert!(!connection.supports(Feature::PermissionPolicy));

    server.shutdown();
}
