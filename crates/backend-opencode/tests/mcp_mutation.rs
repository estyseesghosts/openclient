//! MCP server mutation reaches the pinned routes through the neutral contract.

use std::collections::BTreeMap;
use std::sync::Arc;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use harness_api::CatalogBackend;
use harness_api::ErrorKind;
use harness_api::Feature;
use harness_api::McpAuth;
use harness_api::McpLocalTransport;
use harness_api::McpRemoteTransport;
use harness_api::McpServerConfig;
use harness_api::McpTransport;
use identity::ConnectionEpoch;
use identity::ServerId;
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

fn local(name: &str) -> McpServerConfig {
    McpServerConfig {
        name: name.to_owned(),
        disabled: false,
        transport: McpTransport::Local(McpLocalTransport {
            command: vec!["node".into(), "server.js".into()],
            cwd: Some("/srv/mcp".into()),
            environment: BTreeMap::from([("TOKEN".into(), "placeholder".into())]),
        }),
    }
}

fn oauth_remote(name: &str) -> McpServerConfig {
    McpServerConfig {
        name: name.to_owned(),
        disabled: false,
        transport: McpTransport::Remote(McpRemoteTransport {
            url: "https://mcp.example.test".into(),
            headers: BTreeMap::new(),
            auth: McpAuth::Required,
        }),
    }
}

#[tokio::test]
async fn adding_and_removing_a_server_reaches_the_runtime_set() {
    let (server, connection) = connection().await;
    assert!(connection.supports(Feature::McpMutation));

    connection
        .catalogs()
        .add_mcp_server("/work", &local("files"))
        .await
        .expect("add server");

    let state = server.state();
    {
        let locked = state.lock().await;
        assert_eq!(locked.mcp_add_requests.len(), 1);
        let (directory, name, sent) = &locked.mcp_add_requests[0];
        assert_eq!(directory, "/work");
        assert_eq!(name, "files");
        assert_eq!(sent["type"], json!("local"));
        assert_eq!(sent["command"], json!(["node", "server.js"]));
        assert_eq!(sent["cwd"], json!("/srv/mcp"));
        assert_eq!(sent["environment"]["TOKEN"], json!("placeholder"));
        assert_eq!(
            locked.config.mcp_servers[0]["name"],
            json!("files"),
            "the fake runtime set holds the added server"
        );
    }

    connection
        .catalogs()
        .remove_mcp_server("/work", "files")
        .await
        .expect("remove server");
    let locked = state.lock().await;
    assert_eq!(
        locked.mcp_remove_requests,
        vec![("/work".to_owned(), "files".to_owned())]
    );
    assert!(
        locked.config.mcp_servers.is_empty(),
        "the removed server left the runtime set"
    );
    drop(locked);

    server.shutdown();
}

#[tokio::test]
async fn a_remote_server_that_requires_oauth_is_refused_before_any_request() {
    let (server, connection) = connection().await;

    let error = connection
        .catalogs()
        .add_mcp_server("/work", &oauth_remote("private"))
        .await
        .expect_err("OAuth mutation is refused");
    assert_eq!(error.kind, ErrorKind::InvalidRequest);
    assert!(error.message.contains("OAuth"), "{error}");
    assert!(error.message.contains("private"), "{error}");

    let state = server.state();
    let locked = state.lock().await;
    assert!(
        locked.mcp_add_requests.is_empty(),
        "a refused configuration must not reach the server"
    );
    drop(locked);
    server.shutdown();
}

#[tokio::test]
async fn a_missing_server_is_not_found_while_an_absent_capability_is_unsupported() {
    let (server, connection) = connection().await;

    let error = connection
        .catalogs()
        .remove_mcp_server("/work", "never-added")
        .await
        .expect_err("unknown server");
    assert_eq!(
        error.kind,
        ErrorKind::NotFound,
        "the route exists and names a missing server: {error}"
    );

    let unsupported = harness_api::Unsupported;
    let error = unsupported
        .add_mcp_server("/work", &local("files"))
        .await
        .expect_err("no MCP mutation");
    assert_eq!(error.kind, ErrorKind::Incompatible);
    assert!(error.message.contains("MCP server mutation"), "{error}");

    server.shutdown();
}
