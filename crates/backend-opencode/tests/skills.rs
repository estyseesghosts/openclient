//! The skill catalog reaches the neutral contract from a fake server.

use std::sync::Arc;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use harness_api::CatalogBackend;
use harness_api::ErrorKind;
use harness_api::Feature;
use identity::ConnectionEpoch;
use identity::ServerId;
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
async fn no_skill_catalog_is_the_unsupported_sentinel() {
    let unsupported = harness_api::Unsupported;
    let error = unsupported
        .skills("/work")
        .await
        .expect_err("no skill catalog");
    assert_eq!(error.kind, ErrorKind::Incompatible);
    assert!(error.message.contains("skills"), "{error}");
}
