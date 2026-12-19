//! Catalog and session-creation lifecycle tests against the fake server.
//!
//! These cover the two failure classes from the fourth-pass plan: a result that
//! belongs to a replaced connection must not mutate the replacement, and a
//! session-list response must not roll back newer per-field SSE observations.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use fake_opencode::server::FakeConfig;
use fake_opencode::server::MessageGate;
use fake_opencode::FakeServer;
use identity::LocationKey;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use runtime::ConnectionStatus;
use runtime::CreateSessionOutcome;
use runtime::ServerCommand;
use runtime::ServerSnapshot;
use runtime::SessionMutationOutcome;
use runtime::SupervisorConfig;
use serde_json::json;
use serde_json::Value;
use storage_redb::StorageConfig;
use storage_redb::StorageWorker;
use storage_redb::Store;
use tokio::sync::watch;
use transport::ClientLimits;
use transport::Credential;
use transport::SecretString;
use transport::ServerEndpoint;
use transport::TransportSecurity;

const PASSWORD: &str = "catalog-password";

#[path = "support/temp_file.rs"]
mod temp_file;
#[path = "support/wait.rs"]
mod wait;

fn key(server: ServerId, id: &str) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(id).expect("session id"))
}

fn session(id: &str, project: &str, location: &str, title: &str) -> Value {
    json!({
        "id": id,
        "projectID": project,
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "cost": 0.0,
        "tokens": {
            "input": 0, "output": 0, "reasoning": 0,
            "cache": {"read": 0, "write": 0}
        },
        "time": {"created": 1.0, "updated": 2.0},
        "title": title,
        "location": {"directory": location},
        "outcome": "succeeded"
    })
}

fn config_for(sessions: Vec<Value>, title: &str) -> FakeConfig {
    let mut messages = HashMap::new();
    for item in &sessions {
        let id = item["id"].as_str().expect("session id").to_owned();
        messages.insert(
            id,
            vec![json!({
                "id": format!("msg_{title}"),
                "type": "assistant",
                "time": {"created": 2.0},
                "agent": "build",
                "model": {"id": "model", "providerID": "provider"},
                "content": [{"type": "text", "text": format!("{title} answer")}]
            })],
        );
    }
    FakeConfig {
        password: Some(PASSWORD.into()),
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
    config_with_storage(server, id, initial, None)
}

fn config_with_storage(
    server: &FakeServer,
    id: ServerId,
    initial: &SessionKey,
    storage: Option<storage_redb::StorageHandle>,
) -> SupervisorConfig {
    SupervisorConfig {
        server: id,
        connection: runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                ServerEndpoint::parse(&server.base_url(), TransportSecurity::AllowPlaintext)
                    .expect("test endpoint"),
                Some(Credential::Basic {
                    username: "opencode".into(),
                    password: SecretString::new(PASSWORD),
                }),
                ClientLimits::default(),
            ),
        },
        initial_session: Some(initial.clone()),
        storage,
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

async fn emit(fake: &FakeServer, id: &str, kind: &str, data: Value) {
    fake.state()
        .emit(json!({
            "id": id,
            "created": 4_000_000_000_000.0,
            "type": kind,
            "data": data
        }))
        .await
        .expect("emit event");
}

/// Emits a-toggling activity sentinel and waits until it is visible.
///
/// Used after a stale completion: the actor received that completion
/// (see `wait::wait_retired`) and is therefore inside its dispatch, so
/// this sentinel, queued behind it, can only publish once the dispatch
/// has finished. Callers pick a session and value the sentinel actually
/// changes, so the wait cannot pass on the pre-sentinel snapshot.
async fn sentinel_activity(
    fake: &FakeServer,
    updates: &mut watch::Receiver<Arc<ServerSnapshot>>,
    event_id: &str,
    session: &str,
    busy: bool,
) {
    emit(
        fake,
        event_id,
        "session.status",
        json!({"sessionID": session, "status": {"type": if busy { "busy" } else { "idle" }}}),
    )
    .await;
    let expected = if busy {
        runtime::SessionActivity::Busy
    } else {
        runtime::SessionActivity::Idle
    };
    wait_for(updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == session && summary.activity == expected
        })
    })
    .await;
}

async fn hold_list(fake: &FakeServer) -> MessageGate {
    let gate = MessageGate::default();
    fake.state().lock().await.config.sessions_gate = Some(gate.clone());
    gate
}

fn created_key(outcome: CreateSessionOutcome) -> SessionKey {
    match outcome {
        CreateSessionOutcome::Created { session } => session,
        other => panic!("expected creation, got {other:?}"),
    }
}

#[tokio::test]
async fn a_creation_acknowledged_after_reconnect_does_not_mutate_the_replacement() {
    let first = FakeServer::start(config_for(
        vec![session("ses_shared", "prj_old", "/srv/old", "old")],
        "old",
    ))
    .await
    .expect("first fake");
    let server = ServerId::new();
    let active = key(server, "ses_shared");
    let handle = runtime::spawn(config(&first, server, &active));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    let gate = MessageGate::default();
    first.state().lock().await.config.create_session_gate = Some(gate.clone());
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let create = tokio::spawn({
        let handle = handle.clone();
        async move {
            handle
                .create_session(
                    LocationKey::try_new("/srv/created").expect("location"),
                    None,
                    Some("late".into()),
                )
                .await
                .expect("create command")
        }
    });
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("creation reached the server");

    let replacement = FakeServer::start(config_for(
        vec![session("ses_shared", "prj_new", "/srv/new", "new")],
        "new",
    ))
    .await
    .expect("replacement fake");
    handle
        .replace_connection(runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                ServerEndpoint::parse(&replacement.base_url(), TransportSecurity::AllowPlaintext)
                    .expect("endpoint"),
                Some(Credential::Basic {
                    username: "opencode".into(),
                    password: SecretString::new(PASSWORD),
                }),
                transport::ClientLimits::default(),
            ),
        })
        .await
        .expect("replace connection");
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot
                .sessions
                .iter()
                .any(|summary| summary.title == "new")
    })
    .await;

    let retired_before = handle.request_stats().retired;
    gate.release.add_permits(1);
    let late = created_key(create.await.expect("create task"));
    assert_eq!(late.session().as_str(), "ses_created_2");

    wait::wait_retired(&handle, retired_before, Duration::from_secs(10)).await;
    sentinel_activity(
        &replacement,
        &mut updates,
        "evt_sentinel_create",
        "ses_shared",
        true,
    )
    .await;
    let snapshot = handle.snapshot();
    assert!(
        !snapshot
            .sessions
            .iter()
            .any(|summary| summary.key.session().as_str() == "ses_created_2"),
        "a stale success must not insert into the replacement catalog"
    );
    assert_eq!(snapshot.sessions[0].title, "new");

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    first.shutdown();
    replacement.shutdown();
}

/// A stale success must leave no trace in durable state either: the next
/// launch reads the replacement catalog, not the abandoned creation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stale_creation_is_not_persisted_into_the_replacement_catalog() {
    let path = temp_file::TempFile::new(
        std::env::temp_dir().join(format!("sandcat-catalog-stale-{}.redb", ServerId::new())),
    );
    let worker = StorageWorker::spawn(&path, StorageConfig::default()).expect("storage worker");
    let first = FakeServer::start(config_for(
        vec![session("ses_shared", "prj_old", "/srv/old", "old")],
        "old",
    ))
    .await
    .expect("first fake");
    let server = ServerId::new();
    let active = key(server, "ses_shared");
    let handle = runtime::spawn(config_with_storage(
        &first,
        server,
        &active,
        Some(worker.handle()),
    ));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    let gate = MessageGate::default();
    first.state().lock().await.config.create_session_gate = Some(gate.clone());
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let create = tokio::spawn({
        let handle = handle.clone();
        async move {
            handle
                .create_session(
                    LocationKey::try_new("/srv/created").expect("location"),
                    None,
                    Some("late".into()),
                )
                .await
                .expect("create command")
        }
    });
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("creation reached the server");

    let replacement = FakeServer::start(config_for(
        vec![session("ses_shared", "prj_new", "/srv/new", "new")],
        "new",
    ))
    .await
    .expect("replacement fake");
    handle
        .replace_connection(runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                ServerEndpoint::parse(&replacement.base_url(), TransportSecurity::AllowPlaintext)
                    .expect("endpoint"),
                Some(Credential::Basic {
                    username: "opencode".into(),
                    password: SecretString::new(PASSWORD),
                }),
                transport::ClientLimits::default(),
            ),
        })
        .await
        .expect("replace connection");
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot
                .sessions
                .iter()
                .any(|summary| summary.title == "new")
    })
    .await;

    gate.release.add_permits(1);
    let late = created_key(create.await.expect("create task"));
    assert_eq!(late.session().as_str(), "ses_created_2");

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Stopped
    })
    .await;
    worker.shutdown().await.expect("storage should flush");

    let store = Store::open(&path).expect("database should reopen");
    assert!(
        store
            .session(server, late.session())
            .expect("session lookup")
            .is_none(),
        "the abandoned creation must not reach durable storage"
    );
    let shared = store
        .session(server, active.session())
        .expect("session lookup")
        .expect("the replacement session is cached");
    assert_eq!(shared.title, "new");
    assert_eq!(shared.project_id, "prj_new");

    first.shutdown();
    replacement.shutdown();
}

#[tokio::test]
async fn a_lost_creation_acknowledgement_is_unknown_and_reconciles_the_catalog() {
    let mut settings = config_for(
        vec![session("ses_shared", "prj_shared", "/srv/repo", "shared")],
        "shared",
    );
    settings.drop_create_response = true;
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let handle = runtime::spawn(config(&fake, server, &key(server, "ses_shared")));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    let outcome = handle
        .create_session(
            LocationKey::try_new("/srv/created").expect("location"),
            None,
            Some("lost".into()),
        )
        .await
        .expect("create command");
    assert!(
        matches!(outcome, CreateSessionOutcome::Unknown { .. }),
        "a dropped response after commit must be unknown: {outcome:?}"
    );
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.key.session().as_str() == "ses_created_2")
    })
    .await;
    assert_eq!(snapshot.sessions.len(), 2);
    assert!(
        snapshot
            .last_error
            .as_deref()
            .is_some_and(|error| error.contains("unknown")),
        "the reconciliation reason stays visible: {:?}",
        snapshot.last_error
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn an_unknown_creation_does_not_block_other_commands_while_reconciling() {
    let mut settings = config_for(
        vec![session("ses_shared", "prj_shared", "/srv/repo", "shared")],
        "shared",
    );
    settings.drop_create_response = true;
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let handle = runtime::spawn(config(&fake, server, &key(server, "ses_shared")));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    let gate = hold_list(&fake).await;
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh command");
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("refresh reached the gate");

    let first = handle
        .create_session(
            LocationKey::try_new("/srv/first").expect("location"),
            None,
            Some("first".into()),
        )
        .await
        .expect("first create");
    assert!(matches!(first, CreateSessionOutcome::Unknown { .. }));
    fake.state().lock().await.config.drop_create_response = false;
    let second = handle
        .create_session(
            LocationKey::try_new("/srv/second").expect("location"),
            None,
            Some("second".into()),
        )
        .await
        .expect("second create");
    assert!(matches!(second, CreateSessionOutcome::Created { .. }));

    gate.release.add_permits(1);
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.sessions.len() == 3
            && snapshot.sessions.iter().all(|summary| {
                !summary.key.session().as_str().starts_with("ses_created")
                    || snapshot
                        .sessions
                        .iter()
                        .filter(|other| {
                            other.key.session().as_str() == summary.key.session().as_str()
                        })
                        .count()
                        == 1
            })
    })
    .await;
    assert_eq!(snapshot.sessions.len(), 3);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn creation_completes_while_an_interrupt_is_pending() {
    let fake = FakeServer::start(config_for(
        vec![session("ses_shared", "prj_shared", "/srv/repo", "shared")],
        "shared",
    ))
    .await
    .expect("fake server");
    let server = ServerId::new();
    let handle = runtime::spawn(config(&fake, server, &key(server, "ses_shared")));
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let target: OperationTarget = snapshot
        .active
        .as_ref()
        .expect("active conversation")
        .target
        .clone();

    let gate = MessageGate::default();
    fake.state().lock().await.config.interrupt_gate = Some(gate.clone());
    fake.state().lock().await.running = true;
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    handle
        .send(ServerCommand::Interrupt { target })
        .await
        .expect("interrupt command");
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("interrupt reached the gate");

    let outcome = tokio::time::timeout(
        Duration::from_secs(2),
        handle.create_session(
            LocationKey::try_new("/srv/created").expect("location"),
            None,
            Some("while interrupt".into()),
        ),
    )
    .await
    .expect("creation must not wait for the interrupt")
    .expect("create command");
    assert!(matches!(outcome, CreateSessionOutcome::Created { .. }));

    gate.release.add_permits(1);
    wait_for(&mut updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.key.session().as_str() == "ses_created_2")
    })
    .await;

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn simultaneous_creations_on_two_servers_keep_their_own_catalog() {
    let first = FakeServer::start(config_for(
        vec![session("ses_shared", "prj_shared", "/srv/repo", "first")],
        "first",
    ))
    .await
    .expect("first fake");
    let second = FakeServer::start(config_for(
        vec![session("ses_shared", "prj_shared", "/srv/repo", "second")],
        "second",
    ))
    .await
    .expect("second fake");
    let first_id = ServerId::new();
    let second_id = ServerId::new();
    let first_handle = runtime::spawn(config(&first, first_id, &key(first_id, "ses_shared")));
    let second_handle = runtime::spawn(config(&second, second_id, &key(second_id, "ses_shared")));
    let mut first_updates = first_handle.subscribe();
    let mut second_updates = second_handle.subscribe();
    wait_for(&mut first_updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
    })
    .await;
    wait_for(&mut second_updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
    })
    .await;

    let (first_result, second_result) = tokio::join!(
        first_handle.create_session(
            LocationKey::try_new("/srv/first").expect("location"),
            None,
            Some("first".into())
        ),
        second_handle.create_session(
            LocationKey::try_new("/srv/second").expect("location"),
            None,
            Some("second".into())
        )
    );
    let first_key = created_key(first_result.expect("first command"));
    let second_key = created_key(second_result.expect("second command"));
    assert_eq!(first_key.session().as_str(), second_key.session().as_str());
    assert_eq!(first_key.server(), first_id);
    assert_eq!(second_key.server(), second_id);

    let first_snapshot = wait_for(&mut first_updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.key == first_key)
    })
    .await;
    let second_snapshot = wait_for(&mut second_updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.key == second_key)
    })
    .await;
    assert!(first_snapshot
        .sessions
        .iter()
        .all(|summary| summary.key.server() == first_id));
    assert!(second_snapshot
        .sessions
        .iter()
        .all(|summary| summary.key.server() == second_id));

    first_handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown first");
    second_handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown second");
    first.shutdown();
    second.shutdown();
}

#[tokio::test]
async fn a_move_during_a_list_response_survives_the_older_catalog() {
    let fake = FakeServer::start(config_for(
        vec![session("ses_shared", "prj_shared", "/srv/repo", "shared")],
        "shared",
    ))
    .await
    .expect("fake server");
    let server = ServerId::new();
    let handle = runtime::spawn(config(&fake, server, &key(server, "ses_shared")));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    let gate = hold_list(&fake).await;
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh command");
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("refresh reached the gate");

    emit(
        &fake,
        "evt_move",
        "session.moved",
        json!({
            "sessionID": "ses_shared",
            "projectID": "prj_moved",
            "location": {"directory": "/srv/moved"}
        }),
    )
    .await;
    wait_for(&mut updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.location == "/srv/moved")
    })
    .await;

    // The server's next list also reports the move; the in-flight response is
    // the older one that must not win.
    fake.state().lock().await.config.sessions[0]["projectID"] = json!("prj_moved");
    fake.state().lock().await.config.sessions[0]["location"] = json!({"directory": "/srv/moved"});
    let retired_before = handle.request_stats().retired;
    gate.release.add_permits(1);
    // Nothing inside the supervisor publishes for a correctly discarded
    // response, so the retirement counter is the observable that the
    // actor received the stale completion. Retirement precedes dispatch,
    // so each site pairs it with a sentinel (or, for the delete test, a
    // following refresh) that the actor can only process after that
    // dispatch finishes; only then do the assertions below test the
    // stale-apply contract instead of the receipt.
    wait::wait_retired(&handle, retired_before, Duration::from_secs(10)).await;
    sentinel_activity(&fake, &mut updates, "evt_sentinel_move", "ses_shared", true).await;
    let snapshot = handle.snapshot();
    let shared = snapshot
        .sessions
        .iter()
        .find(|summary| summary.key.session().as_str() == "ses_shared")
        .expect("session remains listed");
    assert_eq!(shared.location, "/srv/moved");
    assert_eq!(shared.project_id.as_str(), "prj_moved");

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_delete_during_a_list_response_is_not_resurrected() {
    let fake = FakeServer::start(config_for(
        vec![session("ses_shared", "prj_shared", "/srv/repo", "shared")],
        "shared",
    ))
    .await
    .expect("fake server");
    let server = ServerId::new();
    let handle = runtime::spawn(config(&fake, server, &key(server, "ses_shared")));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    let gate = hold_list(&fake).await;
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh command");
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("refresh reached the gate");

    emit(
        &fake,
        "evt_delete",
        "session.deleted",
        json!({"sessionID": "ses_shared"}),
    )
    .await;
    wait_for(&mut updates, |snapshot| snapshot.sessions.is_empty()).await;
    fake.state().lock().await.config.sessions.clear();
    let retired_before = handle.request_stats().retired;
    gate.release.add_permits(1);
    // Nothing inside the supervisor publishes for a correctly discarded
    // response, so the retirement counter is the observable that the
    // actor received the stale completion. Retirement precedes dispatch,
    // so each site pairs it with a sentinel (or, for the delete test, a
    // following refresh) that the actor can only process after that
    // dispatch finishes; only then do the assertions below test the
    // stale-apply contract instead of the receipt.
    wait::wait_retired(&handle, retired_before, Duration::from_secs(10)).await;
    // Following-refresh acknowledgement: the actor enters the refresh
    // completion's retirement only after finishing the stale dispatch,
    // and the fake saw the refresh list request in between.
    let lists_before = fake.state().lock().await.session_list_reads;
    let retired_through_stale = handle.request_stats().retired;
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh command");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while fake.state().lock().await.session_list_reads <= lists_before {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the following refresh never reached the fake"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    wait::wait_retired(&handle, retired_through_stale, Duration::from_secs(10)).await;
    assert!(
        handle.snapshot().sessions.is_empty(),
        "an earlier list response must not recreate a deleted session"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn an_archive_during_a_list_response_is_not_undone() {
    let fake = FakeServer::start(config_for(
        vec![session("ses_shared", "prj_shared", "/srv/repo", "shared")],
        "shared",
    ))
    .await
    .expect("fake server");
    let server = ServerId::new();
    let handle = runtime::spawn(config(&fake, server, &key(server, "ses_shared")));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    let gate = hold_list(&fake).await;
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh command");
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("refresh reached the gate");

    emit(
        &fake,
        "evt_archive",
        "session.archived",
        json!({"sessionID": "ses_shared"}),
    )
    .await;
    wait_for(&mut updates, |snapshot| snapshot.sessions[0].archived).await;

    // The response was captured before the archive; it still says unarchived.
    let retired_before = handle.request_stats().retired;
    gate.release.add_permits(1);
    // Nothing inside the supervisor publishes for a correctly discarded
    // response, so the retirement counter is the observable that the
    // actor received the stale completion. Retirement precedes dispatch,
    // so each site pairs it with a sentinel (or, for the delete test, a
    // following refresh) that the actor can only process after that
    // dispatch finishes; only then do the assertions below test the
    // stale-apply contract instead of the receipt.
    wait::wait_retired(&handle, retired_before, Duration::from_secs(10)).await;
    sentinel_activity(
        &fake,
        &mut updates,
        "evt_sentinel_archive",
        "ses_shared",
        true,
    )
    .await;
    assert!(
        handle.snapshot().sessions[0].archived,
        "an earlier list response must not unarchive a session"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_rename_during_a_list_response_keeps_the_new_title() {
    let fake = FakeServer::start(config_for(
        vec![session(
            "ses_shared",
            "prj_shared",
            "/srv/repo",
            "old title",
        )],
        "shared",
    ))
    .await
    .expect("fake server");
    let server = ServerId::new();
    let handle = runtime::spawn(config(&fake, server, &key(server, "ses_shared")));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    let gate = hold_list(&fake).await;
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh command");
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("refresh reached the gate");

    emit(
        &fake,
        "evt_rename",
        "session.renamed",
        json!({"sessionID": "ses_shared", "title": "new title"}),
    )
    .await;
    wait_for(&mut updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.title == "new title")
    })
    .await;
    fake.state().lock().await.config.sessions[0]["title"] = json!("new title");
    let retired_before = handle.request_stats().retired;
    gate.release.add_permits(1);
    // Nothing inside the supervisor publishes for a correctly discarded
    // response, so the retirement counter is the observable that the
    // actor received the stale completion. Retirement precedes dispatch,
    // so each site pairs it with a sentinel (or, for the delete test, a
    // following refresh) that the actor can only process after that
    // dispatch finishes; only then do the assertions below test the
    // stale-apply contract instead of the receipt.
    wait::wait_retired(&handle, retired_before, Duration::from_secs(10)).await;
    sentinel_activity(
        &fake,
        &mut updates,
        "evt_sentinel_rename",
        "ses_shared",
        true,
    )
    .await;
    assert_eq!(handle.snapshot().sessions[0].title, "new title");

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_repeated_equal_status_still_marks_the_session_fresh() {
    let fake = FakeServer::start(config_for(
        vec![
            session("ses_a", "prj_shared", "/srv/repo", "a"),
            session("ses_b", "prj_shared", "/srv/repo", "b"),
        ],
        "shared",
    ))
    .await
    .expect("fake server");
    let server = ServerId::new();
    let handle = runtime::spawn(config(&fake, server, &key(server, "ses_a")));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    emit(
        &fake,
        "evt_busy_a",
        "session.status",
        json!({"sessionID": "ses_a", "status": {"type": "busy"}}),
    )
    .await;
    wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_a"
                && summary.activity == runtime::SessionActivity::Busy
        })
    })
    .await;

    let gate = hold_list(&fake).await;
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh command");
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("refresh reached the gate");

    // The duplicate carries the same visible value. It must still advance the
    // observation so this older list cannot roll it back.
    emit(
        &fake,
        "evt_busy_a_again",
        "session.status",
        json!({"sessionID": "ses_a", "status": {"type": "busy"}}),
    )
    .await;
    // B changes, which publishes a snapshot and proves A's duplicate has been
    // handled by the serialized actor before the list is released.
    emit(
        &fake,
        "evt_busy_b",
        "session.status",
        json!({"sessionID": "ses_b", "status": {"type": "busy"}}),
    )
    .await;
    wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_b"
                && summary.activity == runtime::SessionActivity::Busy
        })
    })
    .await;

    let retired_before = handle.request_stats().retired;
    gate.release.add_permits(1);
    // Nothing inside the supervisor publishes for a correctly discarded
    // response, so the retirement counter is the observable that the
    // actor received the stale completion. Retirement precedes dispatch,
    // so each site pairs it with a sentinel (or, for the delete test, a
    // following refresh) that the actor can only process after that
    // dispatch finishes; only then do the assertions below test the
    // stale-apply contract instead of the receipt.
    wait::wait_retired(&handle, retired_before, Duration::from_secs(10)).await;
    sentinel_activity(&fake, &mut updates, "evt_sentinel_busy_a", "ses_b", false).await;
    let snapshot = handle.snapshot();
    let a = snapshot
        .sessions
        .iter()
        .find(|summary| summary.key.session().as_str() == "ses_a")
        .expect("a remains listed");
    assert_eq!(a.activity, runtime::SessionActivity::Busy);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn an_activity_change_during_a_list_response_wins() {
    let fake = FakeServer::start(config_for(
        vec![
            session("ses_a", "prj_shared", "/srv/repo", "a"),
            session("ses_b", "prj_shared", "/srv/repo", "b"),
        ],
        "shared",
    ))
    .await
    .expect("fake server");
    let server = ServerId::new();
    let handle = runtime::spawn(config(&fake, server, &key(server, "ses_a")));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    emit(
        &fake,
        "evt_busy_a",
        "session.status",
        json!({"sessionID": "ses_a", "status": {"type": "busy"}}),
    )
    .await;
    wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_a"
                && summary.activity == runtime::SessionActivity::Busy
        })
    })
    .await;

    let gate = hold_list(&fake).await;
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh command");
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("refresh reached the gate");

    emit(
        &fake,
        "evt_idle_a",
        "session.status",
        json!({"sessionID": "ses_a", "status": {"type": "idle"}}),
    )
    .await;
    emit(
        &fake,
        "evt_busy_b",
        "session.status",
        json!({"sessionID": "ses_b", "status": {"type": "busy"}}),
    )
    .await;
    wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_a"
                && summary.activity == runtime::SessionActivity::Idle
        })
    })
    .await;
    // B must be observed busy before the post-release sentinel toggles
    // it idle; otherwise the sentinel predicate (B idle) is already
    // satisfied by the initial snapshot and proves nothing.
    wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_b"
                && summary.activity == runtime::SessionActivity::Busy
        })
    })
    .await;

    let retired_before = handle.request_stats().retired;
    gate.release.add_permits(1);
    // Nothing inside the supervisor publishes for a correctly discarded
    // response, so the retirement counter is the observable that the
    // actor received the stale completion. Retirement precedes dispatch,
    // so each site pairs it with a sentinel (or, for the delete test, a
    // following refresh) that the actor can only process after that
    // dispatch finishes; only then do the assertions below test the
    // stale-apply contract instead of the receipt.
    wait::wait_retired(&handle, retired_before, Duration::from_secs(10)).await;
    sentinel_activity(&fake, &mut updates, "evt_sentinel_idle_a", "ses_b", false).await;
    let snapshot = handle.snapshot();
    let a = snapshot
        .sessions
        .iter()
        .find(|summary| summary.key.session().as_str() == "ses_a")
        .expect("a remains listed");
    assert_eq!(a.activity, runtime::SessionActivity::Idle);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_list_response_from_a_replaced_connection_is_discarded() {
    let first = FakeServer::start(config_for(
        vec![session("ses_shared", "prj_old", "/srv/old", "old")],
        "old",
    ))
    .await
    .expect("first fake");
    let server = ServerId::new();
    let handle = runtime::spawn(config(&first, server, &key(server, "ses_shared")));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    let gate = hold_list(&first).await;
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh command");
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("refresh reached the gate");

    let replacement = FakeServer::start(config_for(
        vec![session("ses_shared", "prj_new", "/srv/new", "new")],
        "new",
    ))
    .await
    .expect("replacement fake");
    handle
        .replace_connection(runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                ServerEndpoint::parse(&replacement.base_url(), TransportSecurity::AllowPlaintext)
                    .expect("endpoint"),
                Some(Credential::Basic {
                    username: "opencode".into(),
                    password: SecretString::new(PASSWORD),
                }),
                transport::ClientLimits::default(),
            ),
        })
        .await
        .expect("replace connection");
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot
                .sessions
                .iter()
                .any(|summary| summary.title == "new")
    })
    .await;

    let retired_before = handle.request_stats().retired;
    gate.release.add_permits(1);
    // Nothing inside the supervisor publishes for a correctly discarded
    // response, so the retirement counter is the observable that the
    // actor received the stale completion. Retirement precedes dispatch,
    // so each site pairs it with a sentinel (or, for the delete test, a
    // following refresh) that the actor can only process after that
    // dispatch finishes; only then do the assertions below test the
    // stale-apply contract instead of the receipt.
    wait::wait_retired(&handle, retired_before, Duration::from_secs(10)).await;
    sentinel_activity(
        &replacement,
        &mut updates,
        "evt_sentinel_replaced",
        "ses_shared",
        true,
    )
    .await;
    let snapshot = handle.snapshot();
    assert_eq!(snapshot.sessions[0].title, "new");
    assert_eq!(snapshot.sessions[0].location, "/srv/new");

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    first.shutdown();
    replacement.shutdown();
}

#[tokio::test]
async fn a_move_does_not_disturb_a_running_sibling_session() {
    let fake = FakeServer::start(config_for(
        vec![
            session("ses_a", "prj_shared", "/srv/repo", "a"),
            session("ses_b", "prj_shared", "/srv/repo", "b"),
        ],
        "shared",
    ))
    .await
    .expect("fake server");
    let server = ServerId::new();
    let handle = runtime::spawn(config(&fake, server, &key(server, "ses_a")));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    let gate = hold_list(&fake).await;
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh command");
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("refresh reached the gate");

    emit(
        &fake,
        "evt_move_a",
        "session.moved",
        json!({
            "sessionID": "ses_a",
            "projectID": "prj_moved",
            "location": {"directory": "/srv/moved"}
        }),
    )
    .await;
    emit(
        &fake,
        "evt_busy_b",
        "session.status",
        json!({"sessionID": "ses_b", "status": {"type": "busy"}}),
    )
    .await;
    wait_for(&mut updates, |snapshot| {
        let moved = snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_a" && summary.location == "/srv/moved"
        });
        let running = snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_b"
                && summary.activity == runtime::SessionActivity::Busy
        });
        moved && running
    })
    .await;

    let retired_before = handle.request_stats().retired;
    gate.release.add_permits(1);
    // Nothing inside the supervisor publishes for a correctly discarded
    // response, so the retirement counter is the observable that the
    // actor received the stale completion. Retirement precedes dispatch,
    // so each site pairs it with a sentinel (or, for the delete test, a
    // following refresh) that the actor can only process after that
    // dispatch finishes; only then do the assertions below test the
    // stale-apply contract instead of the receipt.
    wait::wait_retired(&handle, retired_before, Duration::from_secs(10)).await;
    sentinel_activity(
        &fake,
        &mut updates,
        "evt_sentinel_move_sibling",
        "ses_a",
        true,
    )
    .await;
    let snapshot = handle.snapshot();
    let a = snapshot
        .sessions
        .iter()
        .find(|summary| summary.key.session().as_str() == "ses_a")
        .expect("a remains listed");
    let b = snapshot
        .sessions
        .iter()
        .find(|summary| summary.key.session().as_str() == "ses_b")
        .expect("b remains listed");
    assert_eq!(a.location, "/srv/moved");
    assert_eq!(b.activity, runtime::SessionActivity::Busy);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

/// A mutation acknowledged by a replaced connection is unknown, not applied:
/// the replacement catalog keeps its own title.
#[tokio::test]
async fn a_rename_acknowledged_after_reconnect_does_not_mutate_the_replacement() {
    let first = FakeServer::start(config_for(
        vec![session("ses_shared", "prj_old", "/srv/old", "old")],
        "old",
    ))
    .await
    .expect("first fake");
    let server = ServerId::new();
    let handle = runtime::spawn(config(&first, server, &key(server, "ses_shared")));
    let mut updates = handle.subscribe();
    let ready = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let target = ready
        .active
        .as_ref()
        .expect("active conversation")
        .target
        .clone();

    let gate = MessageGate::default();
    first.state().lock().await.config.update_session_gate = Some(gate.clone());
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let rename = tokio::spawn({
        let handle = handle.clone();
        async move {
            handle
                .rename_session(target, "renamed on the old server".into())
                .await
                .expect("rename command")
        }
    });
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("rename reached the server");

    let replacement = FakeServer::start(config_for(
        vec![session("ses_shared", "prj_new", "/srv/new", "replacement")],
        "replacement",
    ))
    .await
    .expect("replacement fake");
    handle
        .replace_connection(runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                ServerEndpoint::parse(&replacement.base_url(), TransportSecurity::AllowPlaintext)
                    .expect("endpoint"),
                Some(Credential::Basic {
                    username: "opencode".into(),
                    password: SecretString::new(PASSWORD),
                }),
                transport::ClientLimits::default(),
            ),
        })
        .await
        .expect("replace connection");
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot
                .sessions
                .iter()
                .any(|summary| summary.title == "replacement")
    })
    .await;

    gate.release.add_permits(1);
    let outcome = rename.await.expect("rename task");
    assert!(
        matches!(outcome, SessionMutationOutcome::Succeeded),
        "a proved mutation from a replaced connection reports success without mutating the replacement: {outcome:?}"
    );
    let snapshot = handle.snapshot();
    assert_eq!(snapshot.sessions[0].title, "replacement");
    assert_eq!(snapshot.sessions[0].location, "/srv/new");

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    first.shutdown();
    replacement.shutdown();
}

fn model_json(id: &str, variants: &[&str]) -> Value {
    json!({
        "id": id,
        "modelID": id,
        "providerID": "provider",
        "name": id,
        "type": "chat",
        "enabled": true,
        "variants": variants.iter().map(|variant| json!({"id": variant})).collect::<Vec<_>>()
    })
}

fn model_ref(id: &str, variant: Option<&str>) -> harness_api::ModelRef {
    harness_api::ModelRef {
        id: id.into(),
        provider_id: "provider".into(),
        variant: variant.map(Into::into),
    }
}

/// A in `/srv/a` and B in `/srv/b` on one server, each with its own models.
fn two_project_config() -> FakeConfig {
    let mut settings = config_for(
        vec![
            session("ses_a", "prj_a", "/srv/a", "A"),
            session("ses_b", "prj_b", "/srv/b", "B"),
        ],
        "projects",
    );
    settings
        .location_models
        .insert("/srv/a".into(), vec![model_json("alpha", &["fast"])]);
    settings
        .location_models
        .insert("/srv/b".into(), vec![model_json("beta", &[])]);
    settings
}

fn models_of(
    snapshot: &ServerSnapshot,
    key: &SessionKey,
) -> Option<runtime::CatalogView<harness_api::ModelInfo>> {
    snapshot
        .catalog_for(key)
        .map(|catalog| catalog.models.clone())
}

fn skills_of(
    snapshot: &ServerSnapshot,
    key: &SessionKey,
) -> Option<runtime::CatalogView<harness_api::SkillSummary>> {
    snapshot
        .catalog_for(key)
        .map(|catalog| catalog.skills.clone())
}

fn skill_json(name: &str) -> Value {
    json!({
        "id": name,
        "name": name,
        "path": format!("/fake/{name}/SKILL.md"),
        "content": ""
    })
}

#[tokio::test]
async fn sessions_in_two_projects_choose_models_from_their_own_location() {
    let fake = FakeServer::start(two_project_config()).await.expect("fake");
    let server = ServerId::new();
    let (a, b) = (key(server, "ses_a"), key(server, "ses_b"));
    let handle = runtime::spawn(config(&fake, server, &a));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        models_of(snapshot, &a).is_some_and(|models| models.loaded().is_some())
    })
    .await;

    // B's catalog has not been read: a switch is refused, never checked
    // against A's list, and the read is started.
    let b_target = handle.action_target(&b).expect("B target");
    let refused = handle
        .switch_model(b_target.clone(), model_ref("alpha", None))
        .await
        .expect("reply");
    assert!(refused.is_err(), "{refused:?}");
    let snapshot = wait_for(&mut updates, |snapshot| {
        models_of(snapshot, &b).is_some_and(|models| models.loaded().is_some())
    })
    .await;
    let b_models = models_of(&snapshot, &b).expect("B catalog");
    assert_eq!(
        b_models
            .items
            .iter()
            .map(|model| model.model_id())
            .collect::<Vec<_>>(),
        vec!["beta"]
    );
    assert_eq!(
        snapshot
            .models
            .iter()
            .map(|model| model.model_id())
            .collect::<Vec<_>>(),
        vec!["alpha"],
        "the displayed compatibility catalog stays A's"
    );

    let b_target = handle.action_target(&b).expect("B target");
    assert_eq!(
        handle
            .switch_model(b_target.clone(), model_ref("beta", None))
            .await
            .expect("reply"),
        Ok(())
    );
    assert!(
        handle
            .switch_model(b_target, model_ref("alpha", Some("fast")))
            .await
            .expect("reply")
            .is_err(),
        "A's model is not offered in B's project"
    );
    let a_target = handle.action_target(&a).expect("A target");
    assert!(
        handle
            .switch_model(a_target.clone(), model_ref("alpha", Some("slow")))
            .await
            .expect("reply")
            .is_err(),
        "a variant the model does not offer is refused"
    );
    assert_eq!(
        handle
            .switch_model(a_target, model_ref("alpha", Some("fast")))
            .await
            .expect("reply"),
        Ok(())
    );
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_delayed_location_catalog_lands_only_on_its_own_location() {
    let mut settings = two_project_config();
    let gate = MessageGate::default();
    settings
        .location_model_gates
        .insert("/srv/b".into(), gate.clone());
    let fake = FakeServer::start(settings).await.expect("fake");
    let server = ServerId::new();
    let (a, b) = (key(server, "ses_a"), key(server, "ses_b"));
    let handle = runtime::spawn(config(&fake, server, &a));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        models_of(snapshot, &a).is_some_and(|models| models.loaded().is_some())
    })
    .await;

    handle
        .load_catalogs(LocationKey::try_new("/srv/b".to_owned()).expect("location"))
        .await
        .expect("load");
    let loading = wait_for(&mut updates, |snapshot| {
        models_of(snapshot, &b)
            .is_some_and(|models| models.status == runtime::CatalogStatus::Loading)
    })
    .await;
    assert!(
        models_of(&loading, &b).is_some_and(|models| models.items.is_empty()),
        "a loading catalog is never shown as an authoritative empty list"
    );
    assert!(models_of(&loading, &a).is_some_and(|models| models.loaded().is_some()));

    gate.release.add_permits(1);
    let loaded = wait_for(&mut updates, |snapshot| {
        models_of(snapshot, &b).is_some_and(|models| models.loaded().is_some())
    })
    .await;
    let ids = |key: &SessionKey| {
        models_of(&loaded, key)
            .expect("catalog")
            .items
            .iter()
            .map(|model| model.model_id().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(&b), vec!["beta".to_owned()]);
    assert_eq!(
        ids(&a),
        vec!["alpha".to_owned()],
        "A's catalog is untouched"
    );
    assert_eq!(
        loaded
            .models
            .iter()
            .map(|model| model.model_id())
            .collect::<Vec<_>>(),
        vec!["alpha"]
    );
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_catalog_event_refreshes_the_loaded_catalog_and_coalesces() {
    let fake = FakeServer::start(two_project_config()).await.expect("fake");
    let server = ServerId::new();
    let a = key(server, "ses_a");
    let handle = runtime::spawn(config(&fake, server, &a));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        models_of(snapshot, &a).is_some_and(|models| models.loaded().is_some())
    })
    .await;

    // Hold the next model-list read so a second change can arrive mid-read.
    let gate = MessageGate::default();
    fake.state()
        .lock()
        .await
        .config
        .location_model_gates
        .insert("/srv/a".into(), gate.clone());
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();

    fake.state()
        .lock()
        .await
        .config
        .location_models
        .insert("/srv/a".into(), vec![model_json("beta", &[])]);
    emit(&fake, "evt_model_1", "model.updated", json!({})).await;
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("the refresh read reached the server");

    // A second change while the first read is in flight coalesces into one
    // follow-up read instead of a concurrent duplicate.
    fake.state()
        .lock()
        .await
        .config
        .location_models
        .insert("/srv/a".into(), vec![model_json("gamma", &[])]);
    emit(&fake, "evt_model_2", "model.updated", json!({})).await;

    gate.release.add_permits(2);
    let snapshot = wait_for(&mut updates, |snapshot| {
        models_of(snapshot, &a).is_some_and(|models| {
            models.loaded().is_some()
                && models.items.iter().any(|model| model.model_id() == "gamma")
        })
    })
    .await;
    let ids: Vec<_> = models_of(&snapshot, &a)
        .expect("catalog")
        .items
        .iter()
        .map(|model| model.model_id().to_owned())
        .collect();
    assert_eq!(ids, vec!["gamma".to_owned()]);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_skill_updated_event_refreshes_once_and_a_duplicate_does_not_corrupt() {
    let fake = FakeServer::start(two_project_config()).await.expect("fake");
    let server = ServerId::new();
    let a = key(server, "ses_a");
    let handle = runtime::spawn(config(&fake, server, &a));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        skills_of(snapshot, &a).is_some_and(|skills| skills.loaded().is_some())
    })
    .await;

    // Hold the next skill-list read so a second change can arrive mid-read.
    let gate = MessageGate::default();
    fake.state().lock().await.config.skill_list_gate = Some(gate.clone());
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();

    fake.state().lock().await.config.skills = vec![skill_json("beta")];
    emit(&fake, "evt_skill_1", "skill.updated", json!({})).await;
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("the refresh read reached the server");

    // A duplicate change while the first read is in flight coalesces into
    // one follow-up read instead of a concurrent duplicate.
    fake.state().lock().await.config.skills = vec![skill_json("gamma")];
    emit(&fake, "evt_skill_2", "skill.updated", json!({})).await;

    gate.release.add_permits(2);
    let snapshot = wait_for(&mut updates, |snapshot| {
        skills_of(snapshot, &a).is_some_and(|skills| {
            skills.loaded().is_some() && skills.items.iter().any(|skill| skill.name == "gamma")
        })
    })
    .await;
    let ids: Vec<_> = skills_of(&snapshot, &a)
        .expect("catalog")
        .items
        .iter()
        .map(|skill| skill.id.clone())
        .collect();
    assert_eq!(
        ids,
        vec!["gamma".to_owned()],
        "the superseded beta read must not survive beside the newer catalog"
    );
    assert_eq!(
        fake.state().lock().await.skill_list_reads,
        3,
        "one initial read, the in-flight read, and exactly one coalesced follow-up"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn identical_locations_on_two_servers_keep_separate_catalogs() {
    let first = FakeServer::start(two_project_config()).await.expect("fake");
    let mut other = two_project_config();
    other
        .location_models
        .insert("/srv/a".into(), vec![model_json("gamma", &[])]);
    let second = FakeServer::start(other).await.expect("fake");
    let (one, two) = (ServerId::new(), ServerId::new());
    let first_handle = runtime::spawn(config(&first, one, &key(one, "ses_a")));
    let second_handle = runtime::spawn(config(&second, two, &key(two, "ses_a")));
    let mut first_updates = first_handle.subscribe();
    let mut second_updates = second_handle.subscribe();
    let loaded = |server: ServerId| {
        move |snapshot: &ServerSnapshot| {
            models_of(snapshot, &key(server, "ses_a"))
                .is_some_and(|models| models.loaded().is_some())
        }
    };
    let first_snapshot = wait_for(&mut first_updates, loaded(one)).await;
    let second_snapshot = wait_for(&mut second_updates, loaded(two)).await;
    let ids = |snapshot: &ServerSnapshot, server: ServerId| {
        models_of(snapshot, &key(server, "ses_a"))
            .expect("catalog")
            .items
            .iter()
            .map(|model| model.model_id().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(&first_snapshot, one), vec!["alpha".to_owned()]);
    assert_eq!(ids(&second_snapshot, two), vec!["gamma".to_owned()]);
    assert!(
        first_snapshot.catalog_for(&key(two, "ses_a")).is_none(),
        "a session key from another server never resolves here"
    );
    for handle in [first_handle, second_handle] {
        handle
            .send(ServerCommand::Shutdown)
            .await
            .expect("shutdown");
    }
    first.shutdown();
    second.shutdown();
}

#[tokio::test]
async fn a_new_session_model_must_be_offered_by_its_own_location() {
    let fake = FakeServer::start(two_project_config()).await.expect("fake");
    let server = ServerId::new();
    let a = key(server, "ses_a");
    let handle = runtime::spawn(config(&fake, server, &a));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        models_of(snapshot, &a).is_some_and(|models| models.loaded().is_some())
    })
    .await;
    let location = |path: &str| LocationKey::try_new(path).expect("location");
    let loaded = |snapshot: &ServerSnapshot, path: &str| {
        snapshot
            .catalog_for_location(&location(path))
            .is_some_and(|catalog| catalog.models.loaded().is_some())
    };

    // B's list has not loaded: nothing is created, and the read starts.
    let unconfirmed = handle
        .create_session(location("/srv/b"), Some(model_ref("beta", None)), None)
        .await
        .expect("reply");
    assert!(
        matches!(&unconfirmed, CreateSessionOutcome::Rejected { reason } if reason.contains("not loaded")),
        "{unconfirmed:?}"
    );
    wait_for(&mut updates, |snapshot| loaded(snapshot, "/srv/b")).await;

    for (path, model, why) in [
        ("/srv/b", model_ref("alpha", None), "does not offer"),
        (
            "/srv/a",
            model_ref("alpha", Some("slow")),
            "no variant slow",
        ),
        ("/srv/b", model_ref("beta", Some("fast")), "no variant fast"),
    ] {
        let refused = handle
            .create_session(location(path), Some(model), None)
            .await
            .expect("reply");
        assert!(
            matches!(&refused, CreateSessionOutcome::Rejected { reason } if reason.contains(why)),
            "{path}: {refused:?}"
        );
    }
    assert_eq!(
        handle.snapshot().sessions.len(),
        2,
        "no refusal created one"
    );

    for (path, model) in [
        ("/srv/b", model_ref("beta", None)),
        ("/srv/a", model_ref("alpha", Some("fast"))),
    ] {
        let created = handle
            .create_session(location(path), Some(model), None)
            .await
            .expect("reply");
        assert!(
            matches!(created, CreateSessionOutcome::Created { .. }),
            "{path}: {created:?}"
        );
    }
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}
