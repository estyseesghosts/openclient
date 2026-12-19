//! MCP server changes and skill reads reach the backend through the supervisor.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use harness_api::McpAuth;
use harness_api::McpLocalTransport;
use harness_api::McpRemoteTransport;
use harness_api::McpServerConfig;
use harness_api::McpTransport;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use runtime::CommandOutcome;
use runtime::ConnectionStatus;
use runtime::ServerSnapshot;
use runtime::SupervisorConfig;
use serde_json::json;
use tokio::sync::watch;
use transport::ClientLimits;
use transport::ServerEndpoint;
use transport::TransportSecurity;

#[path = "support/wait.rs"]
mod wait;

const LOCATION: &str = "/work";

fn key(server: ServerId, id: &str) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(id).expect("session id"))
}

fn session(id: &str, location: &str) -> serde_json::Value {
    json!({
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
        "title": "Shared",
        "location": {"directory": location},
        "outcome": "succeeded"
    })
}

fn config_for(sessions: Vec<serde_json::Value>) -> FakeConfig {
    let mut messages = HashMap::new();
    for item in &sessions {
        let id = item["id"].as_str().expect("session id").to_owned();
        messages.insert(id, Vec::new());
    }
    FakeConfig {
        sessions,
        messages,
        models: vec![json!({
            "id": "model",
            "modelID": "model",
            "providerID": "provider",
            "name": "Model",
            "type": "chat",
            "enabled": true
        })],
        agents: vec![json!({
            "id": "build",
            "name": "Build",
            "mode": "primary",
            "hidden": false,
            "request": {"settings": {}},
            "permissions": []
        })],
        ..FakeConfig::default()
    }
}

fn config(server: &FakeServer, id: ServerId, initial: &SessionKey) -> SupervisorConfig {
    SupervisorConfig {
        server: id,
        connection: runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                ServerEndpoint::parse(&server.base_url(), TransportSecurity::AllowPlaintext)
                    .expect("test endpoint"),
                None,
                ClientLimits::default(),
            ),
        },
        initial_session: Some(initial.clone()),
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    }
}

async fn wait_for(
    receiver: &mut watch::Receiver<Arc<ServerSnapshot>>,
    predicate: impl Fn(&ServerSnapshot) -> bool,
) -> Arc<ServerSnapshot> {
    wait::wait_watch(
        receiver,
        Duration::from_secs(10),
        |value| predicate(value),
        |snapshot| {
            format!(
                "timed out waiting for a snapshot: status={:?} error={:?}",
                snapshot.status, snapshot.last_error
            )
        },
    )
    .await
}

async fn ready() -> (FakeServer, ServerId, SessionKey, runtime::ServerHandle) {
    let fake = FakeServer::start(config_for(vec![session("ses_a", LOCATION)]))
        .await
        .expect("fake");
    let server = ServerId::new();
    let active = key(server, "ses_a");
    let handle = runtime::spawn(config(&fake, server, &active));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    (fake, server, active, handle)
}

fn local(name: &str) -> McpServerConfig {
    McpServerConfig {
        name: name.to_owned(),
        disabled: false,
        transport: McpTransport::Local(McpLocalTransport {
            command: vec!["node".into(), "server.js".into()],
            cwd: None,
            environment: Default::default(),
        }),
    }
}

#[tokio::test]
async fn mcp_servers_can_be_added_connected_disconnected_and_removed() {
    let (fake, _server, _active, handle) = ready().await;

    assert_eq!(
        handle
            .add_mcp_server(LOCATION.to_owned(), local("files"))
            .await
            .expect("add command"),
        CommandOutcome::Succeeded
    );
    assert_eq!(
        handle
            .connect_mcp_server(LOCATION.to_owned(), "files".to_owned())
            .await
            .expect("connect command"),
        CommandOutcome::Succeeded
    );
    assert_eq!(
        handle
            .disconnect_mcp_server(LOCATION.to_owned(), "files".to_owned())
            .await
            .expect("disconnect command"),
        CommandOutcome::Succeeded
    );
    assert_eq!(
        handle
            .remove_mcp_server(LOCATION.to_owned(), "files".to_owned())
            .await
            .expect("remove command"),
        CommandOutcome::Succeeded
    );

    let state = fake.state();
    let locked = state.lock().await;
    assert_eq!(
        locked.mcp_add_requests.len(),
        1,
        "one add reached the server"
    );
    assert_eq!(
        locked.mcp_connect_requests,
        vec![(LOCATION.to_owned(), "files".to_owned())]
    );
    assert_eq!(
        locked.mcp_disconnect_requests,
        vec![(LOCATION.to_owned(), "files".to_owned())]
    );
    assert_eq!(
        locked.mcp_remove_requests,
        vec![(LOCATION.to_owned(), "files".to_owned())]
    );
    drop(locked);
    fake.shutdown();
}

#[tokio::test]
async fn an_oauth_server_is_refused_before_any_request() {
    let (fake, _server, _active, handle) = ready().await;

    let oauth = McpServerConfig {
        name: "private".into(),
        disabled: false,
        transport: McpTransport::Remote(McpRemoteTransport {
            url: "https://mcp.example.test".into(),
            headers: Default::default(),
            auth: McpAuth::Required,
        }),
    };
    let outcome = handle
        .add_mcp_server(LOCATION.to_owned(), oauth)
        .await
        .expect("add command");
    let CommandOutcome::NotAdmitted { reason } = outcome else {
        panic!("an OAuth server must be refused, got {outcome:?}");
    };
    assert!(reason.contains("OAuth"), "{reason}");
    assert!(
        fake.state().lock().await.mcp_add_requests.is_empty(),
        "nothing may reach the server for an OAuth server"
    );
    fake.shutdown();
}

#[tokio::test]
async fn mcp_resources_keep_resources_and_templates_apart() {
    let (fake, _server, _active, handle) = ready().await;

    let catalog = handle
        .mcp_resources(LOCATION.to_owned())
        .await
        .expect("resource command")
        .expect("resource catalog");
    assert_eq!(catalog.resources.len(), 1);
    assert_eq!(catalog.resources[0].uri, "file:///r");
    assert_eq!(catalog.templates.len(), 1);
    assert!(
        catalog
            .resources
            .iter()
            .all(|resource| resource.uri != "file:///{id}"),
        "a URI template is not an addressable resource"
    );
    fake.shutdown();
}

#[tokio::test]
async fn skill_files_and_activation_reach_the_server() {
    let (fake, _server, active, handle) = ready().await;
    let snapshot = handle.snapshot();
    let summary = snapshot
        .sessions
        .iter()
        .find(|summary| summary.key == active)
        .expect("active summary");
    let target = OperationTarget::new(active.clone(), summary.binding, snapshot.epoch);

    let file = handle
        .skill_file(
            LOCATION.to_owned(),
            "sk_1".to_owned(),
            "SKILL.md".to_owned(),
            4096,
        )
        .await
        .expect("skill file command")
        .expect("skill file");
    assert_eq!(file.bytes, b"# Review\n\nRead the diff before approving.\n");

    assert_eq!(
        handle
            .activate_skill(target, "sk_1".to_owned(), Some(false))
            .await
            .expect("activation command"),
        CommandOutcome::Succeeded
    );

    let state = fake.state();
    let locked = state.lock().await;
    assert_eq!(
        locked.skill_file_reads,
        vec![(
            LOCATION.to_owned(),
            "sk_1".to_owned(),
            "SKILL.md".to_owned()
        )]
    );
    assert_eq!(locked.skill_activations.len(), 1);
    assert_eq!(locked.skill_activations[0].0, "ses_a");
    assert_eq!(
        locked.skill_activations[0].1["resume"],
        json!(false),
        "an explicit resume choice must reach the server"
    );
    drop(locked);
    fake.shutdown();
}
