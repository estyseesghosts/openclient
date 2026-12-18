//! A verified subagent answers its request while the parent stays displayed.

use std::collections::HashMap;
use std::time::Duration;

use client_core::ActionBlocked;
use client_core::ClientCoordinator;
use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use harness_api::PermissionReply;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use runtime::ConnectionStatus;
use runtime::ServerCommand;
use runtime::ServerSnapshot;
use runtime::SupervisorConfig;
use serde_json::json;
use serde_json::Value;
use transport::ClientLimits;

fn key(server: ServerId, id: &str) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(id).expect("session id"))
}

fn session(id: &str, parent: Option<&str>) -> Value {
    let mut value = json!({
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
        "title": id,
        "location": {"directory": "/srv/repo"},
        "outcome": "succeeded"
    });
    if let Some(parent) = parent {
        value["parentID"] = json!(parent);
    }
    value
}

fn permission(id: &str, session: &str) -> Value {
    json!({
        "id": id,
        "sessionID": session,
        "action": "bash",
        "resources": ["/srv/repo"],
        "metadata": null
    })
}

/// The catalog lists the displayed parent, a grandchild whose intermediate
/// parent is missing from the list, and an orphan whose parent no longer
/// exists. Both requests are `Unknown` to the catalog-only predicate.
fn fake_config() -> FakeConfig {
    let sessions = vec![
        session("ses_parent", None),
        session("ses_child", Some("ses_mid")),
        session("ses_orphan", Some("ses_gone")),
    ];
    let mut messages = HashMap::new();
    let mut permissions = HashMap::new();
    for item in &sessions {
        messages.insert(item["id"].as_str().expect("id").to_owned(), Vec::new());
    }
    permissions.insert(
        "ses_child".to_owned(),
        vec![permission("per_child", "ses_child")],
    );
    permissions.insert(
        "ses_orphan".to_owned(),
        vec![permission("per_orphan", "ses_orphan")],
    );
    FakeConfig {
        sessions,
        messages,
        permissions,
        unlisted_sessions: vec![session("ses_mid", Some("ses_parent"))],
        ..FakeConfig::default()
    }
}

async fn wait_for(
    updates: &mut tokio::sync::watch::Receiver<std::sync::Arc<ServerSnapshot>>,
    predicate: impl Fn(&ServerSnapshot) -> bool,
) -> std::sync::Arc<ServerSnapshot> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let snapshot = updates.borrow_and_update().clone();
            if predicate(&snapshot) {
                return snapshot;
            }
            updates.changed().await.expect("supervisor running");
        }
    })
    .await
    .expect("snapshot arrives")
}

#[tokio::test]
async fn a_verified_grandchild_answers_while_the_parent_stays_displayed() {
    let fake = FakeServer::start(fake_config()).await.expect("fake");
    let server = ServerId::new();
    let parent = key(server, "ses_parent");
    let endpoint = transport::ServerEndpoint::parse(
        &fake.base_url(),
        transport::TransportSecurity::AllowPlaintext,
    )
    .expect("endpoint");
    let handle = runtime::spawn(SupervisorConfig {
        server,
        connection: runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                endpoint,
                None,
                ClientLimits::default(),
            ),
        },
        initial_session: Some(parent.clone()),
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    });
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 3
    })
    .await;
    // Reading each child's view also reads its pending requests.
    let _child = handle
        .subscribe_session(key(server, "ses_child"))
        .await
        .expect("child");
    let _orphan = handle
        .subscribe_session(key(server, "ses_orphan"))
        .await
        .expect("orphan");
    let snapshot = wait_for(&mut updates, |snapshot| snapshot.permissions.len() == 2).await;
    let find = |id: &str| {
        snapshot
            .permissions
            .iter()
            .find(|view| view.request.id.as_str() == id)
            .cloned()
            .expect("permission published")
    };
    let (child_request, orphan_request) = (find("per_child"), find("per_orphan"));

    let mut client = ClientCoordinator::<String>::new();
    client.attach(handle.clone());
    for request in [&child_request, &orphan_request] {
        let blocked = client
            .prepare_permission_reply(&parent, request, PermissionReply::Once)
            .err();
        assert!(
            matches!(blocked, Some(ActionBlocked::AncestryUnverified { .. })),
            "an unknown child never answers by fallthrough: {blocked:?}"
        );
    }

    let child_key = child_request.target.session().clone();
    let check = client
        .verify_request_ancestry(&parent, &child_key)
        .expect("attached")
        .await;
    assert_eq!(
        *check.verdict(),
        runtime::ancestry::AncestryVerdict::Verified { depth: 2 }
    );
    client.record_ancestry(&check);
    let orphan_key = orphan_request.target.session().clone();
    let check = client
        .verify_request_ancestry(&parent, &orphan_key)
        .expect("attached")
        .await;
    assert!(!check.verdict().is_owned(), "{check:?}");
    client.record_ancestry(&check);
    assert!(matches!(
        client.prepare_permission_reply(&parent, &orphan_request, PermissionReply::Once),
        Err(ActionBlocked::AncestryUnverified { .. })
    ));

    let prepared = client
        .prepare_permission_reply(&parent, &child_request, PermissionReply::Once)
        .expect("verified child may answer");
    // The reply is checked through the fake server state below.
    drop(prepared.dispatch().await);
    let replies = fake.state().lock().await.permission_replies.clone();
    assert_eq!(
        replies
            .iter()
            .map(|(id, _)| id.as_str())
            .collect::<Vec<_>>(),
        vec!["per_child"]
    );
    assert_eq!(
        handle.snapshot().active.as_ref().map(|view| &view.key),
        Some(&parent),
        "the parent stays displayed"
    );
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}
