//! MCP server status and resource inventory against the fake Codex child.

use std::path::PathBuf;
use std::sync::Arc;

use backend_codex::CodexConnector;
use backend_codex::CodexSettings;
use harness_api::Connection;
use harness_api::Connector;
use harness_api::ErrorKind;
use harness_api::Feature;
use harness_api::McpStatus;
use identity::ConnectionEpoch;
use identity::ServerId;

fn connect(environment: &[(&str, &str)]) -> Arc<dyn Connection> {
    let mut settings = CodexSettings::new(PathBuf::from(env!("CARGO_BIN_EXE_fake-codex")));
    settings.environment = environment
        .iter()
        .map(|(key, value)| (key.into(), value.into()))
        .collect();
    CodexConnector(settings)
        .connect(ServerId::new(), ConnectionEpoch::new(1))
        .expect("the fake codex connection is accepted")
}

#[tokio::test]
async fn a_populated_status_list_maps_servers_and_resources() {
    let connection = connect(&[]);
    connection.info().await.expect("info");
    assert!(connection.supports(Feature::Mcp));
    assert!(connection.supports(Feature::McpResources));

    let servers = connection
        .catalogs()
        .mcp_servers("/work")
        .await
        .expect("the status list reads");
    assert_eq!(servers.len(), 2);
    assert_eq!(servers[0].name, "files");
    assert_eq!(servers[0].status, McpStatus::Connected);
    assert_eq!(servers[0].title.as_deref(), Some("Files"));
    assert_eq!(servers[0].integration_id.as_deref(), Some("plugin-files"));
    assert_eq!(servers[1].name, "github");
    assert!(matches!(servers[1].status, McpStatus::NeedsAuth { .. }));

    let catalog = connection
        .catalogs()
        .mcp_resources("/work")
        .await
        .expect("the resources read");
    assert_eq!(catalog.resources.len(), 1);
    assert_eq!(catalog.resources[0].server, "files");
    assert_eq!(catalog.resources[0].uri, "file:///readme");
    assert_eq!(catalog.templates.len(), 1);
    assert_eq!(catalog.templates[0].uri_template, "file:///{id}");
}

#[tokio::test]
async fn an_empty_status_list_is_a_supported_empty_catalog() {
    let connection = connect(&[("FAKE_CODEX_MCP_EMPTY", "1")]);
    connection.info().await.expect("info");
    assert!(connection
        .catalogs()
        .mcp_servers("/work")
        .await
        .expect("the status list reads")
        .is_empty());
    assert!(connection
        .catalogs()
        .mcp_resources("/work")
        .await
        .expect("the resources read")
        .is_empty());
}

#[tokio::test]
async fn a_failed_server_keeps_its_reported_failure_text() {
    let connection = connect(&[("FAKE_CODEX_MCP_FAILED", "1")]);
    connection.info().await.expect("info");
    let servers = connection
        .catalogs()
        .mcp_servers("/work")
        .await
        .expect("the status list reads");
    let [server] = servers.as_slice() else {
        panic!("expected one server")
    };
    assert_eq!(
        server.status,
        McpStatus::Failed {
            error: "the server crashed on startup".to_owned()
        }
    );
}

#[tokio::test]
async fn pages_aggregate_instead_of_stopping_at_the_first() {
    let connection = connect(&[("FAKE_CODEX_MCP_PAGED", "1")]);
    connection.info().await.expect("info");
    let servers = connection
        .catalogs()
        .mcp_servers("/work")
        .await
        .expect("the status list reads");
    let names: Vec<&str> = servers.iter().map(|server| server.name.as_str()).collect();
    assert_eq!(names, ["first", "second"]);
}

#[tokio::test]
async fn a_profile_without_the_method_refuses_instead_of_listing_empty() {
    let connection = connect(&[("FAKE_CODEX_VERSION", "0.173.0")]);
    connection.info().await.expect("info");
    assert!(!connection.supports(Feature::Mcp));
    assert!(!connection.supports(Feature::McpResources));
    for result in [
        connection.catalogs().mcp_servers("/work").await.map(|_| ()),
        connection
            .catalogs()
            .mcp_resources("/work")
            .await
            .map(|_| ()),
    ] {
        let error = result.expect_err("a profile without the method refuses");
        assert_eq!(error.kind, ErrorKind::Incompatible);
        assert!(
            error.message.contains("does not support"),
            "{}",
            error.message
        );
    }
}
