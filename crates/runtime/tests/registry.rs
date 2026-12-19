//! Multi-server registry tests against independent fake servers.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use identity::ConnectionEpoch;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use runtime::ConnectionStatus;
use runtime::RegistryError;
use runtime::ServerCommand;
use runtime::ServerRegistry;
use runtime::ServerSnapshot;
use storage_redb::StorageConfig;
use tokio::sync::broadcast;
use transport::ClientLimits;
use transport::Credential;
use transport::SecretString;
use transport::ServerEndpoint;
use transport::TransportSecurity;

const PASSWORD: &str = "registry-password";

#[path = "support/temp_file.rs"]
mod temp_file;
#[path = "support/wait.rs"]
mod wait;

fn temp_database() -> temp_file::TempFile {
    temp_file::TempFile::new(
        std::env::temp_dir().join(format!("sandcat-registry-{}.redb", ServerId::new())),
    )
}

/// Every fake server deliberately exposes the same upstream session id.
async fn fake_server(title: &str) -> FakeServer {
    let session = serde_json::json!({
        "id": "ses_shared",
        "projectID": "prj_shared",
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "cost": 0.0,
        "tokens": {
            "input": 0, "output": 0, "reasoning": 0,
            "cache": {"read": 0, "write": 0}
        },
        "time": {"created": 1.0, "updated": 2.0},
        "title": title,
        "location": {"directory": "/srv/repo"},
        "outcome": "succeeded"
    });
    let mut messages = HashMap::new();
    messages.insert(
        "ses_shared".to_string(),
        vec![serde_json::json!({
            "id": "msg_assistant",
            "type": "assistant",
            "time": {"created": 2.0},
            "agent": "build",
            "model": {"id": "model", "providerID": "provider"},
            "content": [{"type": "text", "text": title}]
        })],
    );
    FakeServer::start(FakeConfig {
        password: Some(PASSWORD.into()),
        sessions: vec![session],
        messages,
        ..FakeConfig::default()
    })
    .await
    .expect("fake server")
}

fn config(server: &FakeServer, server_id: ServerId) -> runtime::SupervisorConfig {
    let endpoint = ServerEndpoint::parse(&server.base_url(), TransportSecurity::AllowPlaintext)
        .expect("test endpoint");
    runtime::SupervisorConfig {
        server: server_id,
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
        initial_session: Some(SessionKey::new(
            server_id,
            SessionId::try_new("ses_shared").expect("session id"),
        )),
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    }
}

async fn wait_for(
    updates: &mut broadcast::Receiver<Arc<ServerSnapshot>>,
    predicate: impl FnMut(&ServerSnapshot) -> bool,
) -> Arc<ServerSnapshot> {
    wait::wait_broadcast(updates, Duration::from_secs(10), predicate).await
}

/// Collects the first Ready snapshot for every requested server in one pass.
///
/// Waiting for servers one after another would discard an earlier server's
/// snapshot while looking for a later one; all three are live at once.
async fn collect_ready(
    updates: &mut broadcast::Receiver<Arc<ServerSnapshot>>,
    ids: &[ServerId],
) -> Vec<Arc<ServerSnapshot>> {
    let mut ready: HashMap<ServerId, Arc<ServerSnapshot>> = HashMap::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while ready.len() < ids.len() {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out waiting for Ready snapshots"
        );
        match tokio::time::timeout(remaining, updates.recv()).await {
            Ok(Ok(snapshot)) => {
                if ids.contains(&snapshot.server)
                    && snapshot.status == ConnectionStatus::Ready
                    && snapshot.active.is_some()
                {
                    ready.entry(snapshot.server).or_insert(snapshot);
                }
            }
            Ok(Err(broadcast::error::RecvError::Lagged(_))) => {}
            Ok(Err(broadcast::error::RecvError::Closed)) => panic!("registry updates closed"),
            Err(_) => panic!("timed out waiting for Ready snapshots"),
        }
    }
    ids.iter()
        .map(|id| {
            ready
                .remove(id)
                .expect("every requested server became ready")
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_servers_stream_independently_with_duplicate_session_ids() {
    let path = temp_database();
    let first = fake_server("first").await;
    let second = fake_server("second").await;
    let third = fake_server("third").await;
    let ids = [ServerId::new(), ServerId::new(), ServerId::new()];
    let mut registry = ServerRegistry::new(
        &path,
        StorageConfig::default(),
        tokio::runtime::Handle::current(),
    )
    .expect("registry");
    let mut updates = registry.subscribe();

    for (fake, id) in [(&first, ids[0]), (&second, ids[1]), (&third, ids[2])] {
        assert_eq!(registry.register(config(fake, id)).expect("register"), id);
    }
    assert_eq!(registry.servers().count(), 3);

    let ready = collect_ready(&mut updates, &ids).await;

    // Duplicate upstream ids remain distinct because the targets carry the
    // locally generated server identity.
    let targets: Vec<OperationTarget> = ready
        .iter()
        .map(|snapshot| {
            snapshot
                .active
                .as_ref()
                .expect("active conversation")
                .target
                .clone()
        })
        .collect();
    assert_eq!(targets.len(), 3);
    for (index, target) in targets.iter().enumerate() {
        assert_eq!(target.session().server(), ids[index]);
        assert_eq!(target.session().session().as_str(), "ses_shared");
    }
    assert_ne!(targets[0], targets[1]);
    assert_ne!(targets[1], targets[2]);

    // One registry can expose every server's latest snapshot without a
    // "selected" connection; presentation selection lives in client-core.
    assert_eq!(registry.snapshots().count(), 3);
    for id in ids {
        assert!(registry.snapshot(id).is_some());
    }

    // A consumer that never called `observe` still reads each supervisor's
    // latest snapshot. The value is at least as new as the broadcast sample.
    let newest = registry.snapshot(ids[0]).expect("first snapshot");
    assert!(
        newest.publication_revision >= ready[0].publication_revision,
        "the registry reads the supervisor's own watch channel"
    );
    assert_eq!(newest.status, ConnectionStatus::Ready);
    assert!(newest.active.is_some());

    // A same-server command carrying a different session target is refused.
    let other_session = OperationTarget::new(
        SessionKey::new(ids[0], SessionId::try_new("ses_other").expect("session id")),
        targets[0].expected_binding(),
        targets[0].expected_connection(),
    );
    let error = registry
        .send(
            &targets[0],
            ServerCommand::Interrupt {
                target: other_session,
            },
        )
        .await
        .expect_err("same server, different session");
    assert!(matches!(error, RegistryError::SessionMismatch { .. }));

    // A cross-server target/command pair is a typed routing failure.
    let error = registry
        .send(
            &targets[0],
            ServerCommand::OpenSession(targets[1].session().clone()),
        )
        .await
        .expect_err("mixed servers");
    assert!(matches!(
        error,
        RegistryError::TargetMismatch { target, command }
            if target == ids[0] && command == ids[1]
    ));

    registry.shutdown().await.expect("shutdown registry");
    first.shutdown();
    second.shutdown();
    third.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_server_stopping_leaves_the_others_ready() {
    let path = temp_database();
    let first = fake_server("first").await;
    let second = fake_server("second").await;
    let ids = [ServerId::new(), ServerId::new()];
    let mut registry = ServerRegistry::new(
        &path,
        StorageConfig::default(),
        tokio::runtime::Handle::current(),
    )
    .expect("registry");
    let mut updates = registry.subscribe();
    for (fake, id) in [(&first, ids[0]), (&second, ids[1])] {
        registry.register(config(fake, id)).expect("register");
    }

    let ready = collect_ready(&mut updates, &ids).await;
    let mut targets = Vec::new();
    for snapshot in ready {
        targets.push(
            snapshot
                .active
                .as_ref()
                .expect("active conversation")
                .target
                .clone(),
        );
    }

    registry
        .send(&targets[0], ServerCommand::Shutdown)
        .await
        .expect("stop the first server");
    wait_for(&mut updates, |snapshot| {
        snapshot.server == ids[0] && snapshot.status == ConnectionStatus::Stopped
    })
    .await;

    // The second server never left Ready and its snapshot is untouched.
    let second_snapshot = registry.snapshot(ids[1]).expect("second snapshot");
    assert_eq!(second_snapshot.status, ConnectionStatus::Ready);
    assert!(second_snapshot.active.is_some());

    registry.shutdown().await.expect("shutdown registry");
    first.shutdown();
    second.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commands_for_an_older_connection_are_refused() {
    let path = temp_database();
    let fake = fake_server("only").await;
    let id = ServerId::new();
    let mut registry = ServerRegistry::new(
        &path,
        StorageConfig::default(),
        tokio::runtime::Handle::current(),
    )
    .expect("registry");
    let mut updates = registry.subscribe();
    registry.register(config(&fake, id)).expect("register");
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.server == id
            && snapshot.status == ConnectionStatus::Ready
            && snapshot.active.is_some()
    })
    .await;
    let active = snapshot.active.as_ref().expect("active conversation");
    let stale = OperationTarget::new(
        active.target.session().clone(),
        active.target.expected_binding(),
        ConnectionEpoch::new(active.target.expected_connection().get() + 1),
    );

    let error = registry
        .send(&stale, ServerCommand::refresh())
        .await
        .expect_err("stale connection");
    assert!(matches!(error, RegistryError::StaleTarget { .. }));

    // The same connection and session, but a binding from before a move.
    let stale_binding = OperationTarget::new(
        active.target.session().clone(),
        identity::BindingRevision::new(active.target.expected_binding().get().wrapping_add(1)),
        active.target.expected_connection(),
    );
    let error = registry
        .send(&stale_binding, ServerCommand::refresh())
        .await
        .expect_err("stale binding");
    assert!(matches!(error, RegistryError::StaleBinding { .. }));

    // A server identity that was never registered has no snapshot.
    let unknown = ServerId::new();
    assert!(registry.snapshot(unknown).is_none());

    registry.shutdown().await.expect("shutdown registry");
    fake.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lagged_broadcast_subscriber_recovers_the_latest_snapshot() {
    let path = temp_database();
    let fake = fake_server("lagged").await;
    let id = ServerId::new();
    let mut registry = ServerRegistry::new(
        &path,
        StorageConfig::default(),
        tokio::runtime::Handle::current(),
    )
    .expect("registry");
    let mut updates = registry.subscribe();
    registry.register(config(&fake, id)).expect("register");
    wait_for(&mut updates, |snapshot| {
        snapshot.server == id
            && snapshot.status == ConnectionStatus::Ready
            && snapshot.active.is_some()
    })
    .await;

    // Alternate the visible status far more often than the broadcast buffer
    // can retain, emitting until the receiver's buffer is demonstrably
    // full. No pacing sleeps: each emit is checked against the observed
    // buffer length, so scheduling cannot starve the fill.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut index = 0u32;
    while updates.len() < 256 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the broadcast buffer never filled after {index} emits"
        );
        let status = if index.is_multiple_of(2) {
            "busy"
        } else {
            "idle"
        };
        fake.state()
            .emit(serde_json::json!({
                "id": format!("evt_lag_{index}"),
                "created": 10.0 + f64::from(index),
                "type": "session.status",
                "data": {
                    "sessionID": "ses_shared",
                    "status": {"type": status}
                }
            }))
            .await
            .expect("emit status");
        index += 1;
    }
    // A full buffer has overwritten nothing yet: keep emitting well past
    // capacity so the unread receiver demonstrably lags, then one final
    // event (opposite parity to its predecessor, so the watch value
    // always changes) that the settled check below keys on.
    for _ in 0..300 {
        let status = if index.is_multiple_of(2) {
            "busy"
        } else {
            "idle"
        };
        fake.state()
            .emit(serde_json::json!({
                "id": format!("evt_lag_{index}"),
                "created": 10.0 + f64::from(index),
                "type": "session.status",
                "data": {
                    "sessionID": "ses_shared",
                    "status": {"type": status}
                }
            }))
            .await
            .expect("emit status past capacity");
        index += 1;
    }
    let final_busy = index.is_multiple_of(2);
    fake.state()
        .emit(serde_json::json!({
            "id": "evt_lag_final",
            "created": 10.0 + f64::from(index),
            "type": "session.status",
            "data": {
                "sessionID": "ses_shared",
                "status": {"type": if final_busy { "busy" } else { "idle" }}
            }
        }))
        .await
        .expect("emit final status");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let ready = registry.snapshot(id).expect("registered snapshot");
        let settled = ready.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_shared"
                && summary.activity
                    == if final_busy {
                        runtime::SessionActivity::Busy
                    } else {
                        runtime::SessionActivity::Idle
                    }
        });
        if settled {
            assert!(ready.publication_revision > 0);
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the latest snapshot never reflected the final event"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // `registry.snapshot` reads the supervisor watch directly, so the
    // settled check above can pass before the forwarder has forwarded
    // the final values. Keep driving forwards past capacity (refilling
    // the observed buffer between attempts) until the lag is actually
    // delivered to this receiver, instead of assuming one batch did it.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut lagged = false;
    while !lagged {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the receiver never lagged after {index} emits"
        );
        for _ in 0..20 {
            let status = if index.is_multiple_of(2) {
                "busy"
            } else {
                "idle"
            };
            fake.state()
                .emit(serde_json::json!({
                    "id": format!("evt_lag_{index}"),
                    "created": 10.0 + f64::from(index),
                    "type": "session.status",
                    "data": {
                        "sessionID": "ses_shared",
                        "status": {"type": status}
                    }
                }))
                .await
                .expect("emit status past capacity");
            index += 1;
        }
        while updates.len() < 256 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the broadcast buffer never refilled after {index} emits"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        match tokio::time::timeout(Duration::from_secs(1), updates.recv()).await {
            Ok(Err(broadcast::error::RecvError::Lagged(_))) => lagged = true,
            Ok(Ok(_)) => {}
            Ok(Err(broadcast::error::RecvError::Closed)) => panic!("registry updates closed"),
            Err(_) => {}
        }
    }
    assert!(lagged, "the test must actually outrun the broadcast buffer");
    assert_eq!(
        registry.snapshot(id).expect("latest").status,
        ConnectionStatus::Ready
    );

    registry.shutdown().await.expect("shutdown registry");
    fake.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_finishes_while_a_request_is_held_in_flight() {
    let path = temp_database();
    let fake = fake_server("shutdown").await;
    let id = ServerId::new();
    let mut registry = ServerRegistry::new(
        &path,
        StorageConfig::default(),
        tokio::runtime::Handle::current(),
    )
    .expect("registry");
    let mut updates = registry.subscribe();
    registry.register(config(&fake, id)).expect("register");
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.server == id
            && snapshot.status == ConnectionStatus::Ready
            && snapshot.active.is_some()
    })
    .await;
    let target = snapshot
        .active
        .as_ref()
        .expect("active conversation")
        .target
        .clone();

    let gate = fake_opencode::server::MessageGate::default();
    fake.state().lock().await.config.sessions_gate = Some(gate.clone());
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    registry
        .send(&target, ServerCommand::refresh())
        .await
        .expect("refresh");
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("the list request reached its gate");

    tokio::time::timeout(Duration::from_secs(5), registry.shutdown())
        .await
        .expect("registry shutdown must not wait for replaceable work")
        .expect("shutdown registry");
    fake.shutdown();
}
