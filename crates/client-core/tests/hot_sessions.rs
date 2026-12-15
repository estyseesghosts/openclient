//! Hot-session retention and subagent prewarming against the fake server.

use std::collections::HashMap;
use std::time::Duration;

use client_core::HotSessions;
use client_core::SessionView;
use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use runtime::ConnectionStatus;
use runtime::ServerCommand;
use runtime::ServerHandle;
use runtime::SupervisorConfig;
use serde_json::json;
use serde_json::Value;
use transport::ClientLimits;
use transport::Credential;
use transport::SecretString;
use transport::ServerEndpoint;
use transport::TransportSecurity;

const PASSWORD: &str = "hot-password";

fn key(server: ServerId, id: &str) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(id).expect("session id"))
}

fn session(id: &str, parent: Option<&str>, updated: f64) -> Value {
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
        "time": {"created": 1.0, "updated": updated},
        "title": id,
        "location": {"directory": "/srv/repo"},
        "outcome": "succeeded"
    });
    if let Some(parent) = parent {
        value["parentID"] = json!(parent);
    }
    value
}

fn fake_config() -> FakeConfig {
    let sessions = vec![
        session("ses_parent", None, 5.0),
        session("ses_other", None, 4.0),
        session("ses_third", None, 3.0),
        session("ses_child_a", Some("ses_parent"), 2.0),
        session("ses_child_b", Some("ses_parent"), 1.0),
    ];
    let mut messages = HashMap::new();
    for item in &sessions {
        let id = item["id"].as_str().expect("id").to_owned();
        messages.insert(
            id.clone(),
            vec![json!({
                "id": format!("msg_{id}"),
                "type": "assistant",
                "time": {"created": 1.0},
                "agent": "build",
                "model": {"id": "model", "providerID": "provider"},
                "content": [{"type": "text", "text": format!("{id} answer")}]
            })],
        );
    }
    FakeConfig {
        password: Some(PASSWORD.into()),
        sessions,
        messages,
        ..FakeConfig::default()
    }
}

async fn ready(fake: &FakeServer, server: ServerId) -> ServerHandle {
    let endpoint = ServerEndpoint::parse(&fake.base_url(), TransportSecurity::AllowPlaintext)
        .expect("endpoint");
    let handle = runtime::spawn(SupervisorConfig {
        server,
        connection: runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                endpoint,
                Some(Credential::Basic {
                    username: "opencode".into(),
                    password: SecretString::new(PASSWORD),
                }),
                ClientLimits::default(),
            ),
        },
        initial_session: None,
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    });
    let mut updates = handle.subscribe();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            {
                let snapshot = updates.borrow_and_update();
                if snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() >= 3 {
                    return;
                }
            }
            updates.changed().await.expect("supervisor running");
        }
    })
    .await
    .expect("ready");
    handle
}

async fn loaded(view: &mut SessionView) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !view.borrow_and_update().history_loaded {
            view.changed().await.expect("subscription open");
        }
    })
    .await
    .expect("history loads");
}

async fn reads(fake: &FakeServer, id: &str) -> usize {
    fake.state()
        .lock()
        .await
        .message_reads
        .iter()
        .filter(|read| read.as_str() == id)
        .count()
}

#[tokio::test]
async fn prewarmed_children_are_instant_and_never_evict_visited_sessions() {
    let fake = FakeServer::start(fake_config()).await.expect("fake");
    let server = ServerId::new();
    let handle = ready(&fake, server).await;
    let mut hot = HotSessions::new(handle.clone(), 3);
    let parent = key(server, "ses_parent");
    let other = key(server, "ses_other");

    hot.open(&other).await.expect("other");
    let mut parent_view = hot.open(&parent).await.expect("parent");
    loaded(&mut parent_view).await;

    let report = hot.prewarm_children(&parent).await.expect("prewarm");
    assert_eq!(report.warmed.len(), 1, "{report:?}");
    assert_eq!(
        report.skipped.len(),
        1,
        "the capacity is shared, not exceeded"
    );
    assert!(report.refused.is_empty());
    assert!(hot.contains(&parent) && hot.contains(&other));

    let child = report.warmed[0].clone();
    let mut warmed = hot.view(&child).expect("held");
    loaded(&mut warmed).await;
    let before = reads(&fake, child.session().as_str()).await;

    // Switching into the child is a lookup of the view already held.
    let mut switched = hot.open(&child).await.expect("switch");
    assert!(switched.borrow_and_update().history_loaded);
    assert_eq!(reads(&fake, child.session().as_str()).await, before);
    assert_eq!(hot.sessions().next(), Some(&child));

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn the_least_recently_used_session_is_released_first() {
    let fake = FakeServer::start(fake_config()).await.expect("fake");
    let server = ServerId::new();
    let handle = ready(&fake, server).await;
    let mut hot = HotSessions::new(handle.clone(), 2);
    let (a, b, c) = (
        key(server, "ses_parent"),
        key(server, "ses_other"),
        key(server, "ses_third"),
    );

    hot.open(&a).await.expect("a");
    hot.open(&b).await.expect("b");
    hot.open(&a).await.expect("a again");
    hot.open(&c).await.expect("c");
    assert_eq!(hot.sessions().cloned().collect::<Vec<_>>(), vec![c, a]);
    assert!(!hot.contains(&b), "b was least recently used");

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn zero_capacity_is_rejected_instead_of_opening_an_unheld_view() {
    let fake = FakeServer::start(fake_config()).await.expect("fake");
    let server = ServerId::new();
    let handle = ready(&fake, server).await;

    let rejected = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _hot = HotSessions::new(handle.clone(), 0);
    }));
    assert!(
        rejected.is_err(),
        "capacity zero must be rejected, not silently accepted"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}
