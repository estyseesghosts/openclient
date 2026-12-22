//! Supervisor integration tests against the deterministic fake server.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use harness_api::PromptDraft;
use identity::ConnectionEpoch;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use runtime::ConnectionStatus;
use runtime::ServerCommand;
use runtime::ServerSnapshot;
use runtime::SupervisorConfig;
use serde_json::json;
use storage_redb::StorageConfig;
use storage_redb::StorageWorker;
use storage_redb::Store;
use tokio::sync::watch;
use transport::ClientLimits;
use transport::Credential;
use transport::SecretString;
use transport::ServerEndpoint;
use transport::TransportSecurity;

const PASSWORD: &str = "runtime-password";

#[path = "support/temp_file.rs"]
mod temp_file;
#[path = "support/wait.rs"]
mod wait;

fn temp_database() -> temp_file::TempFile {
    temp_file::TempFile::new(std::env::temp_dir().join(format!(
        "sandcat-runtime-{}.redb",
        identity::ServerId::new()
    )))
}

fn fake_config() -> FakeConfig {
    let session = json!({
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
        "title": "Shared session",
        "location": {"directory": "/srv/repo"},
        "outcome": "succeeded"
    });
    let mut messages = HashMap::new();
    messages.insert(
        "ses_shared".to_string(),
        vec![
            json!({
                "id": "msg_user",
                "type": "user",
                "time": {"created": 1.0},
                "text": "hello"
            }),
            json!({
                "id": "msg_assistant",
                "type": "assistant",
                "time": {"created": 2.0},
                "agent": "build",
                "model": {"id": "model", "providerID": "provider"},
                "content": [{"type": "text", "text": "answer"}]
            }),
        ],
    );
    FakeConfig {
        password: Some(PASSWORD.into()),
        sessions: vec![session],
        messages,
        models: vec![
            json!({
                "id": "model",
                "modelID": "model",
                "providerID": "provider",
                "name": "Model",
                "type": "chat",
                "enabled": true,
                "variants": [{"id": "fast"}, {"id": "deep"}],
                "limit": {"context": 100000, "output": 8192}
            }),
            json!({
                "id": "other",
                "modelID": "other",
                "providerID": "provider",
                "name": "Other Model",
                "type": "chat",
                "enabled": true
            }),
        ],
        agents: vec![
            json!({
                "id": "build",
                "name": "Build",
                "mode": "primary",
                "hidden": false,
                "request": {"settings": {}},
                "permissions": []
            }),
            json!({
                "id": "plan",
                "name": "Plan",
                "mode": "primary",
                "hidden": false,
                "request": {"settings": {}},
                "permissions": []
            }),
            json!({
                "id": "explore",
                "name": "Explore",
                "mode": "subagent",
                "hidden": false,
                "request": {"settings": {}},
                "permissions": []
            }),
        ],
        commands: vec![
            json!({"name": "init"}),
            json!({"name": "review", "description": "Review changes"}),
        ],
        ..FakeConfig::default()
    }
}

fn config(
    server: &FakeServer,
    server_id: ServerId,
    session: Option<SessionKey>,
) -> SupervisorConfig {
    let endpoint = ServerEndpoint::parse(&server.base_url(), TransportSecurity::AllowPlaintext)
        .expect("test endpoint");
    SupervisorConfig {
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
        initial_session: session,
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    }
}

async fn wait_for(
    receiver: &mut watch::Receiver<Arc<ServerSnapshot>>,
    predicate: impl Fn(&ServerSnapshot) -> bool,
) -> Arc<ServerSnapshot> {
    wait::wait_watch(receiver, Duration::from_secs(5), |value| predicate(value), |snapshot| {
        format!(
            "timed out waiting for supervisor snapshot: status={:?} sessions={} active={} agents={} models={} error={:?}",
            snapshot.status,
            snapshot.sessions.len(),
            snapshot.active.is_some(),
            snapshot.agents.len(),
            snapshot.models.len(),
            snapshot.last_error
        )
    })
    .await
}

#[tokio::test]
async fn supervisor_connects_loads_and_streams_into_a_snapshot() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    assert_eq!(snapshot.sessions.len(), 1);
    let active = snapshot.active.clone().expect("active conversation");
    assert!(
        active.items.iter().any(|item| item.body == "hello"),
        "error: {:?}",
        snapshot.last_error
    );
    assert!(
        active.items.iter().any(|item| item.body == "answer"),
        "error: {:?}",
        snapshot.last_error
    );
    assert_eq!(active.target.session(), &key);

    fake.state()
        .emit(json!({
            "id": "evt_delta",
            "created": 3.0,
            "type": "session.text.delta",
            "data": {
                "sessionID": "ses_shared",
                "assistantMessageID": "msg_assistant",
                "ordinal": 0,
                "delta": " streamed"
            }
        }))
        .await
        .expect("emit delta");

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|active| {
            active
                .items
                .iter()
                .any(|item| item.body == "answer streamed")
        })
    })
    .await;
    assert!(snapshot.last_error.is_none());

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn an_oversized_tail_page_narrows_until_the_session_opens() {
    let mut settings = fake_config();
    settings.messages_oversize_at_limit = Some(200);
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let mut bootstrap = config(&fake, server, Some(key.clone()));
    bootstrap.connection.connector = backend_opencode::OpenCodeConnector::shared(
        ServerEndpoint::parse(&fake.base_url(), TransportSecurity::AllowPlaintext)
            .expect("test endpoint"),
        Some(Credential::Basic {
            username: "opencode".into(),
            password: SecretString::new(PASSWORD),
        }),
        ClientLimits {
            max_json_bytes: 16 * 1024,
            ..ClientLimits::default()
        },
    );
    let handle = runtime::spawn(bootstrap);
    let mut updates = handle.subscribe();

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let active = snapshot.active.clone().expect("active conversation");
    assert_eq!(active.key, key);
    assert!(
        active.items.iter().any(|item| item.body == "hello"),
        "the narrowed page must still carry the transcript: {:?}",
        snapshot.last_error
    );
    assert!(
        snapshot.last_error.is_none(),
        "a successful narrowed read must not leave an error: {:?}",
        snapshot.last_error
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_delivered_prompt_appears_before_the_turn_ends() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key)));
    let mut updates = handle.subscribe();

    let before = wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.items.iter().any(|item| item.body == "answer"))
    })
    .await;

    // The server commits the visible user message at delivery. Nothing else
    // announces it, so the runtime must fetch it by inbox identity.
    fake.state()
        .lock()
        .await
        .config
        .messages
        .entry("ses_shared".into())
        .or_default()
        .push(json!({
            "id": "msg_inbox_1",
            "type": "user",
            "time": {"created": 3.0},
            "text": "delivered prompt"
        }));
    fake.state()
        .emit(json!({
            "id": "evt_delivered",
            "created": 3.0,
            "type": "session.inbox.delivered",
            "data": {"sessionID": "ses_shared", "inboxID": "msg_inbox_1"}
        }))
        .await
        .expect("emit delivery");

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|active| {
            active
                .items
                .iter()
                .any(|item| item.body == "delivered prompt")
        })
    })
    .await;
    let active = snapshot.active.as_ref().expect("active conversation");
    assert!(
        active.items.iter().any(|item| item.body == "answer"),
        "the delivery must not replace the loaded transcript"
    );
    let bodies: Vec<&str> = active.items.iter().map(|item| item.body.as_str()).collect();
    assert_eq!(
        bodies,
        ["hello", "answer", "delivered prompt"],
        "delivered user content keeps its canonical position"
    );
    assert!(
        snapshot.transcript_revision > before.transcript_revision,
        "a delivered message must advance the transcript revision"
    );
    assert!(
        snapshot.last_error.is_none(),
        "a delivered message must not leave an error: {:?}",
        snapshot.last_error
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn prompt_target_is_revalidated_before_dispatch() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let active = snapshot.active.clone().expect("active conversation");
    let stale = OperationTarget::new(
        key,
        active.target.expected_binding(),
        ConnectionEpoch::new(active.target.expected_connection().get() + 1),
    );

    let outcome = handle
        .submit_prompt(
            stale,
            PromptDraft {
                text: "must not send".into(),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("command");
    assert!(
        matches!(outcome, runtime::SubmissionOutcome::NotAdmitted { .. }),
        "stale target must be a definite non-admission: {outcome:?}"
    );
    assert!(
        format!("{outcome:?}").contains("stale"),
        "outcome should explain staleness: {outcome:?}"
    );

    let snapshot = wait_for(&mut updates, |snapshot| snapshot.last_error.is_some()).await;
    assert!(
        snapshot
            .last_error
            .as_deref()
            .is_some_and(|error| error.contains("stale")),
        "last error: {:?}",
        snapshot.last_error
    );
    let state = fake.state();
    let locked = state.lock().await;
    assert!(locked.admitted_prompts.is_empty());
    drop(locked);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_valid_prompt_is_admitted_once() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let target = snapshot
        .active
        .as_ref()
        .map(|active| active.target.clone())
        .expect("active conversation");

    let outcome = handle
        .submit_prompt(
            target,
            PromptDraft {
                text: "do the thing".into(),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("command");
    assert!(
        outcome.is_accepted(),
        "the fake server accepted the prompt: {outcome:?}"
    );

    let state = fake.state();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        {
            let locked = state.lock().await;
            if locked.admitted_prompts.len() == 1 {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "prompt not admitted"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_prompt_committed_before_connection_loss_is_reported_as_unknown() {
    let mut settings = fake_config();
    // The fake records the prompt and then drops the response body.
    settings.drop_prompt_response = true;
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let target = snapshot
        .active
        .as_ref()
        .map(|active| active.target.clone())
        .expect("active conversation");

    let outcome = handle
        .submit_prompt(
            target,
            PromptDraft {
                text: "maybe admitted".into(),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("command");
    assert!(
        matches!(outcome, runtime::SubmissionOutcome::Unknown { .. }),
        "a dropped response after admission must be unknown, not rejected: {outcome:?}"
    );

    let state = fake.state();
    let locked = state.lock().await;
    assert_eq!(
        locked.admitted_prompts.len(),
        1,
        "the prompt really was admitted"
    );
    assert!(
        locked.dropped_prompt_response,
        "the fake must have attempted a real connection drop"
    );
    drop(locked);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn foreign_session_commands_do_not_relabel_the_active_conversation() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    assert_eq!(
        snapshot.active.as_ref().map(|active| active.key.clone()),
        Some(key.clone())
    );

    let foreign = SessionKey::new(
        ServerId::new(),
        SessionId::try_new("ses_shared").expect("same upstream id"),
    );
    handle
        .send(ServerCommand::OpenSession(foreign.clone()))
        .await
        .expect("command");

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .last_error
            .as_deref()
            .is_some_and(|error| error.contains("another server"))
    })
    .await;
    assert_eq!(
        snapshot.active.as_ref().map(|active| active.key.clone()),
        Some(key),
        "a foreign key must not replace the open conversation"
    );
    assert_ne!(
        snapshot.active.as_ref().map(|active| active.key.clone()),
        Some(foreign)
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_foreign_initial_session_is_not_opened() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let foreign = SessionKey::new(
        ServerId::new(),
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(foreign)));
    let mut updates = handle.subscribe();

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
    })
    .await;
    assert!(
        snapshot.active.is_none(),
        "a supervisor must never open another server's session"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

fn two_session_config() -> FakeConfig {
    let mut settings = fake_config();
    settings.sessions.push(json!({
        "id": "ses_second",
        "projectID": "prj_shared",
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "cost": 0.0,
        "tokens": {
            "input": 0, "output": 0, "reasoning": 0,
            "cache": {"read": 0, "write": 0}
        },
        "time": {"created": 3.0, "updated": 4.0},
        "title": "Second session",
        "location": {"directory": "/srv/repo"},
        "outcome": "succeeded"
    }));
    settings.messages.insert(
        "ses_second".to_string(),
        vec![json!({
            "id": "msg_second",
            "type": "assistant",
            "time": {"created": 4.0},
            "agent": "build",
            "model": {"id": "model", "providerID": "provider"},
            "content": [{"type": "text", "text": "second answer"}]
        })],
    );
    settings
}

#[tokio::test]
async fn session_detail_subscribers_receive_independent_rows_without_selecting() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut overview = handle.subscribe();
    wait_for(&mut overview, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| view.key == a)
    })
    .await;
    let mut a_view = handle
        .subscribe_session(a.clone())
        .await
        .expect("subscribe A");
    let mut b_view = handle
        .subscribe_session(b.clone())
        .await
        .expect("subscribe B");
    let b_second = handle
        .subscribe_session(b.clone())
        .await
        .expect("second B reader");
    drop(b_second);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if b_view
                .borrow_and_update()
                .items
                .iter()
                .any(|item| item.body == "second answer")
            {
                break;
            }
            b_view.changed().await.expect("B subscription remains open");
        }
    })
    .await
    .expect("B history arrives");
    assert!(b_view.borrow().history_loaded);
    assert_eq!(
        handle.snapshot().active.as_ref().map(|view| &view.key),
        Some(&a)
    );
    let before_a = a_view.borrow_and_update().clone();
    let before_b = b_view.borrow_and_update().clone();
    fake.state().emit(json!({
        "id": "evt_detail_b", "created": 10.0, "type": "session.text.delta",
        "data": {"sessionID": "ses_second", "assistantMessageID": "msg_second", "ordinal": 0, "delta": " streamed"}
    })).await.expect("B delta");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if b_view
                .borrow_and_update()
                .items
                .iter()
                .any(|item| item.body == "second answer streamed")
            {
                break;
            }
            b_view.changed().await.expect("B subscription remains open");
        }
    })
    .await
    .expect("B delta arrives");
    let after_b = b_view.borrow().clone();
    let after_a = a_view.borrow().clone();
    assert!(after_b.transcript_revision > before_b.transcript_revision);
    assert_eq!(after_a.transcript_revision, before_a.transcript_revision);
    assert!(after_a.items.same(&before_a.items));
    assert_eq!(
        handle.snapshot().active.as_ref().map(|view| &view.key),
        Some(&a)
    );

    let foreign = SessionKey::new(ServerId::new(), a.session().clone());
    assert!(matches!(
        handle.subscribe_session(foreign).await,
        Err(runtime::SessionViewError::ForeignServer)
    ));
    let unknown = SessionKey::new(
        server,
        SessionId::try_new("ses_unknown").expect("session id"),
    );
    assert!(matches!(
        handle.subscribe_session(unknown).await,
        Err(runtime::SessionViewError::UnknownSession)
    ));
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_keyed_refresh_reloads_only_its_resident_session() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut overview = handle.subscribe();
    let ready = wait_for(&mut overview, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| view.key == a)
            && snapshot.resources.iter().any(|resource| resource.key == b)
    })
    .await;
    let b_resource = resource(&ready, &b);
    let b_target = OperationTarget::new(b.clone(), b_resource.binding, ready.epoch);

    // B is known but nobody holds it, so there is nothing to refresh.
    assert_eq!(
        handle
            .refresh_session(b_target.clone())
            .await
            .expect("refresh reply"),
        runtime::HistoryRefreshOutcome::NotResident
    );

    let mut a_view = handle
        .subscribe_session(a.clone())
        .await
        .expect("subscribe A");
    let mut b_view = handle
        .subscribe_session(b.clone())
        .await
        .expect("subscribe B");
    let loaded = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let snapshot = b_view.borrow_and_update().clone();
            if snapshot.history_loaded {
                return snapshot;
            }
            b_view.changed().await.expect("B subscription remains open");
        }
    })
    .await
    .expect("B history arrives");
    let target = loaded.target.clone().expect("B has an action target");
    let before_a = a_view.borrow_and_update().clone();

    let foreign = OperationTarget::new(
        SessionKey::new(ServerId::new(), b.session().clone()),
        target.expected_binding(),
        target.expected_connection(),
    );
    assert_eq!(
        handle
            .refresh_session(foreign)
            .await
            .expect("refresh reply"),
        runtime::HistoryRefreshOutcome::ForeignServer
    );
    let stale = OperationTarget::new(
        b.clone(),
        target
            .expected_binding()
            .checked_next()
            .expect("binding revision"),
        target.expected_connection(),
    );
    assert_eq!(
        handle.refresh_session(stale).await.expect("refresh reply"),
        runtime::HistoryRefreshOutcome::StaleTarget
    );

    // The server's copy of B changes without an event; only an
    // authoritative read can reveal it.
    fake.state().lock().await.config.messages.insert(
        "ses_second".to_string(),
        vec![json!({
            "id": "msg_second",
            "type": "assistant",
            "time": {"created": 4.0},
            "agent": "build",
            "model": {"id": "model", "providerID": "provider"},
            "content": [{"type": "text", "text": "second answer revised"}]
        })],
    );
    assert_eq!(
        handle
            .refresh_session(target.clone())
            .await
            .expect("refresh reply"),
        runtime::HistoryRefreshOutcome::Scheduled
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if b_view
                .borrow_and_update()
                .items
                .iter()
                .any(|item| item.body == "second answer revised")
            {
                break;
            }
            b_view.changed().await.expect("B subscription remains open");
        }
    })
    .await
    .expect("refreshed B history arrives");
    let after_a = a_view.borrow().clone();
    assert_eq!(
        after_a.transcript_revision, before_a.transcript_revision,
        "refreshing B must not republish A's rows"
    );
    assert!(after_a.items.same(&before_a.items));
    assert_eq!(
        handle.snapshot().active.as_ref().map(|view| &view.key),
        Some(&a),
        "a keyed refresh never changes the compatibility selection"
    );
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn detail_receiver_clones_hold_the_lease_until_the_last_is_dropped() {
    let mut settings = fake_config();
    for index in 0..20 {
        let id = format!("ses_lease_{index}");
        let mut session = settings.sessions[0].clone();
        session["id"] = json!(id);
        settings.sessions.push(session);
        settings.messages.insert(
            id,
            vec![json!({
                "id": "msg_lease", "type": "assistant", "time": {"created": 2.0},
                "agent": "build", "model": {"id": "model", "providerID": "provider"},
                "content": [{"type": "text", "text": "lease fixture"}]
            })],
        );
    }
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, None));
    let mut overview = handle.subscribe();
    wait_for(&mut overview, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 21
    })
    .await;
    let mut first = handle
        .subscribe_session(a.clone())
        .await
        .expect("first reader");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if first
                .borrow_and_update()
                .items
                .iter()
                .any(|item| item.body == "answer")
            {
                break;
            }
            first.changed().await.expect("first reader remains open");
        }
    })
    .await
    .expect("A history loads");
    let second = first.clone();
    drop(first);

    for index in 0..10 {
        let key = SessionKey::new(
            server,
            SessionId::try_new(format!("ses_lease_{index}")).expect("session id"),
        );
        handle
            .send(ServerCommand::OpenSession(key.clone()))
            .await
            .expect("open session");
        wait_for(&mut overview, |snapshot| {
            snapshot.active.as_ref().is_some_and(|view| view.key == key)
        })
        .await;
    }
    let oldest = SessionKey::new(
        server,
        SessionId::try_new("ses_lease_0").expect("session id"),
    );
    let next_oldest = SessionKey::new(
        server,
        SessionId::try_new("ses_lease_1").expect("session id"),
    );
    let snapshot = wait_for(&mut overview, |snapshot| {
        resource(snapshot, &oldest).transcript == runtime::TranscriptState::Released
    })
    .await;
    assert_eq!(
        resource(&snapshot, &a).transcript,
        runtime::TranscriptState::Resident
    );
    assert!(second
        .borrow()
        .items
        .iter()
        .any(|item| item.body == "answer"));

    drop(second);
    // Closing the final receiver is reaped on the actor tick. Its release
    // exceeds the budget and evicts the oldest unleased view, giving an
    // observable barrier before creating more pressure.
    wait_for(&mut overview, |snapshot| {
        resource(snapshot, &next_oldest).transcript == runtime::TranscriptState::Released
    })
    .await;
    for index in 10..20 {
        let key = SessionKey::new(
            server,
            SessionId::try_new(format!("ses_lease_{index}")).expect("session id"),
        );
        handle
            .send(ServerCommand::OpenSession(key.clone()))
            .await
            .expect("open session");
        wait_for(&mut overview, |snapshot| {
            snapshot.active.as_ref().is_some_and(|view| view.key == key)
        })
        .await;
    }
    wait_for(&mut overview, |snapshot| {
        resource(snapshot, &a).transcript == runtime::TranscriptState::Released
    })
    .await;
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn deleting_and_recreating_a_session_closes_its_old_detail_stream() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, None));
    let mut overview = handle.subscribe();
    wait_for(&mut overview, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 1
    })
    .await;
    let mut old = handle
        .subscribe_session(key.clone())
        .await
        .expect("old stream");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if old
                .borrow_and_update()
                .items
                .iter()
                .any(|item| item.body == "answer")
            {
                break;
            }
            old.changed().await.expect("old stream remains open");
        }
    })
    .await
    .expect("original history loads");
    let original = {
        let state = fake.state();
        let mut state = state.lock().await;
        let session = state.config.sessions.remove(0);
        state.config.messages.remove("ses_shared");
        session
    };
    emit_event(
        &fake,
        "evt_detail_deleted",
        "session.deleted",
        json!({"sessionID": "ses_shared"}),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if old.borrow_and_update().resource.is_none() {
                break;
            }
            old.changed()
                .await
                .expect("terminal deletion snapshot arrives");
        }
    })
    .await
    .expect("deletion is published");
    {
        let terminal = old.borrow();
        assert!(terminal.target.is_none());
        assert!(!terminal.history_loaded);
        assert!(terminal.items.is_empty());
    }
    assert!(tokio::time::timeout(Duration::from_secs(5), old.changed())
        .await
        .expect("deleted session closes its old stream")
        .is_err());

    {
        let state = fake.state();
        let mut state = state.lock().await;
        state.config.sessions.push(original);
        state.config.messages.insert(
            "ses_shared".into(),
            vec![json!({
                "id": "msg_assistant", "type": "assistant", "time": {"created": 8.0},
                "agent": "build", "model": {"id": "model", "providerID": "provider"},
                "content": [{"type": "text", "text": "new lifetime"}]
            })],
        );
    }
    emit_event(&fake, "evt_detail_created", "session.created", json!({
        "sessionID": "ses_shared", "projectID": "prj_shared", "location": {"directory": "/srv/repo"}
    })).await;
    wait_for(&mut overview, |snapshot| {
        snapshot.sessions.iter().any(|session| session.key == key)
    })
    .await;
    let mut fresh = handle
        .subscribe_session(key.clone())
        .await
        .expect("new stream");
    assert!(fresh
        .borrow()
        .items
        .iter()
        .all(|item| item.body != "answer"));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if fresh
                .borrow_and_update()
                .items
                .iter()
                .any(|item| item.body == "new lifetime")
            {
                break;
            }
            fresh.changed().await.expect("new stream remains open");
        }
    })
    .await
    .expect("new lifetime history loads");
    assert!(fresh
        .borrow()
        .items
        .iter()
        .all(|item| item.body != "answer"));
    assert!(old.borrow().resource.is_none());
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn interleaved_events_update_their_resident_session_without_changing_focus() {
    use fake_opencode::server::MessageGate;

    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == a && view.items.iter().any(|item| item.body == "answer")
        })
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(b.clone()))
        .await
        .expect("open B");
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == b && view.items.iter().any(|item| item.body == "second answer")
        })
    })
    .await;

    let delta_a = json!({
        "id": "evt_resident_a", "created": 5.0, "type": "session.text.delta",
        "data": {"sessionID": "ses_shared", "assistantMessageID": "msg_assistant", "ordinal": 0, "delta": " A"}
    });
    fake.state().emit(delta_a.clone()).await.expect("A delta");
    fake.state().emit(delta_a).await.expect("duplicate A delta");
    fake.state().emit(json!({
        "id": "evt_resident_b", "created": 6.0, "type": "session.text.delta",
        "data": {"sessionID": "ses_second", "assistantMessageID": "msg_second", "ordinal": 0, "delta": " B"}
    })).await.expect("B delta");
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == b && view.items.iter().any(|item| item.body == "second answer B")
        })
    })
    .await;

    // Hold A's next server read so the result can only come from the resident
    // view, and not from an authoritative response after changing routes.
    let gate = MessageGate::default();
    fake.state().lock().await.config.messages_gate = Some(gate.clone());
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    handle
        .send(ServerCommand::OpenSession(a.clone()))
        .await
        .expect("open A");
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("A read reaches gate");
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == a && view.items.iter().any(|item| item.body == "answer A")
        })
    })
    .await;
    assert!(snapshot
        .active
        .as_ref()
        .expect("A view")
        .items
        .iter()
        .all(|item| item.body != "answer A A"));
    gate.release.add_permits(1);
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn an_unresident_session_reconciles_from_the_server_when_opened() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == a && view.items.iter().any(|item| item.body == "answer")
        })
    })
    .await;
    {
        let state = fake.state();
        let mut state = state.lock().await;
        state
            .config
            .messages
            .get_mut("ses_second")
            .expect("B history")[0]["content"][0]["text"] = json!("authoritative B");
    }
    fake.state().emit(json!({
        "id": "evt_detached_b", "created": 5.0, "type": "session.text.delta",
        "data": {"sessionID": "ses_second", "assistantMessageID": "msg_second", "ordinal": 0, "delta": " detached"}
    })).await.expect("detached B delta");
    fake.state().emit(json!({
        "id": "evt_barrier_a", "created": 6.0, "type": "session.text.delta",
        "data": {"sessionID": "ses_shared", "assistantMessageID": "msg_assistant", "ordinal": 0, "delta": " barrier"}
    })).await.expect("A barrier");
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == a && view.items.iter().any(|item| item.body == "answer barrier")
        })
    })
    .await;
    assert_eq!(
        resource(&snapshot, &b).transcript,
        runtime::TranscriptState::Summarized
    );
    handle
        .send(ServerCommand::OpenSession(b.clone()))
        .await
        .expect("open B");
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == b && view.items.iter().any(|item| item.body == "authoritative B")
        })
    })
    .await;
    assert!(snapshot
        .active
        .as_ref()
        .expect("B view")
        .items
        .iter()
        .all(|item| !item.body.contains("detached")));
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn stream_gap_keeps_all_resident_histories_stale_until_their_reads_finish() {
    use fake_opencode::server::MessageGate;

    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == a && view.items.iter().any(|item| item.body == "answer")
        })
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(b.clone()))
        .await
        .expect("open B");
    let before = wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == b && view.items.iter().any(|item| item.body == "second answer")
        })
    })
    .await;
    let gate = MessageGate::default();
    {
        let state = fake.state();
        let mut state = state.lock().await;
        // These authoritative changes are deliberately not broadcast: the
        // disconnected stream missed them completely.
        state
            .config
            .messages
            .get_mut("ses_shared")
            .expect("A history")[1]["content"][0]["text"] = json!("answer after gap");
        state
            .config
            .messages
            .get_mut("ses_second")
            .expect("B history")[0]["content"][0]["text"] = json!("second after gap");
        state.config.messages_gate = Some(gate.clone());
    }
    fake.state().disconnect_event_streams().await;
    let offline = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Offline
    })
    .await;
    assert_eq!(
        resource(&offline, &a).transcript,
        runtime::TranscriptState::Stale
    );
    assert_eq!(
        resource(&offline, &b).transcript,
        runtime::TranscriptState::Stale
    );
    let reconnecting = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.epoch != before.epoch
    })
    .await;
    assert_eq!(reconnecting.active.as_ref().map(|view| &view.key), Some(&b));
    assert_eq!(
        resource(&reconnecting, &a).transcript,
        runtime::TranscriptState::Stale
    );
    assert_eq!(
        resource(&reconnecting, &b).transcript,
        runtime::TranscriptState::Stale
    );
    assert!(reconnecting
        .active
        .as_ref()
        .expect("B view")
        .items
        .iter()
        .all(|item| item.body != "second after gap"));
    gate.release.add_permits(2);
    let caught_up = wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == b
                && view
                    .items
                    .iter()
                    .any(|item| item.body == "second after gap")
        }) && resource(snapshot, &a).transcript == runtime::TranscriptState::Resident
            && resource(snapshot, &b).transcript == runtime::TranscriptState::Materialized
    })
    .await;
    assert_eq!(caught_up.active.as_ref().map(|view| &view.key), Some(&b));
    fake.state().lock().await.config.messages_gate = None;
    handle
        .send(ServerCommand::OpenSession(a.clone()))
        .await
        .expect("open A");
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == a
                && view
                    .items
                    .iter()
                    .any(|item| item.body == "answer after gap")
        })
    })
    .await;
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn identical_session_and_message_ids_on_two_servers_route_separately() {
    let first = FakeServer::start(fake_config())
        .await
        .expect("first server");
    let second = FakeServer::start(fake_config())
        .await
        .expect("second server");
    let a = SessionKey::new(
        ServerId::new(),
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        ServerId::new(),
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let first_handle = runtime::spawn(config(&first, a.server(), Some(a.clone())));
    let second_handle = runtime::spawn(config(&second, b.server(), Some(b.clone())));
    let mut first_updates = first_handle.subscribe();
    let mut second_updates = second_handle.subscribe();
    wait_for(&mut first_updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|view| view.items.iter().any(|item| item.body == "answer"))
    })
    .await;
    wait_for(&mut second_updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|view| view.items.iter().any(|item| item.body == "answer"))
    })
    .await;
    first.state().emit(json!({
        "id": "evt_same", "created": 5.0, "type": "session.text.delta",
        "data": {"sessionID": "ses_shared", "assistantMessageID": "msg_assistant", "ordinal": 0, "delta": " first"}
    })).await.expect("first delta");
    let first_snapshot = wait_for(&mut first_updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|view| view.items.iter().any(|item| item.body == "answer first"))
    })
    .await;
    assert_eq!(
        first_snapshot.active.as_ref().map(|view| &view.key),
        Some(&a)
    );
    assert!(second_handle
        .snapshot()
        .active
        .as_ref()
        .expect("second view")
        .items
        .iter()
        .any(|item| item.body == "answer"));
    second.state().emit(json!({
        "id": "evt_same", "created": 5.0, "type": "session.text.delta",
        "data": {"sessionID": "ses_shared", "assistantMessageID": "msg_assistant", "ordinal": 0, "delta": " second"}
    })).await.expect("second delta");
    let second_snapshot = wait_for(&mut second_updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|view| view.items.iter().any(|item| item.body == "answer second"))
    })
    .await;
    assert_eq!(
        second_snapshot.active.as_ref().map(|view| &view.key),
        Some(&b)
    );
    assert!(first_handle
        .snapshot()
        .active
        .as_ref()
        .expect("first view")
        .items
        .iter()
        .any(|item| item.body == "answer first"));
    first_handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("first shutdown");
    second_handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("second shutdown");
    first.shutdown();
    second.shutdown();
}

#[tokio::test]
async fn three_resident_sessions_route_reasoning_tools_text_and_shell_hints() {
    use fake_opencode::server::MessageGate;

    let fake = FakeServer::start(three_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let c = SessionKey::new(server, SessionId::try_new("ses_third").expect("session id"));
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == a && view.items.iter().any(|item| item.body == "answer")
        })
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(b.clone()))
        .await
        .expect("open B");
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == b && view.items.iter().any(|item| item.body == "second answer")
        })
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(c.clone()))
        .await
        .expect("open C");
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == c && view.items.iter().any(|item| item.body == "third answer")
        })
    })
    .await;

    fake.state().emit(json!({"id":"evt_a_reason", "created":7.0, "type":"session.reasoning.delta", "data":{"sessionID":"ses_shared", "assistantMessageID":"msg_assistant", "ordinal":1, "delta":"A reasoning"}})).await.expect("A reasoning");
    fake.state().emit(json!({"id":"evt_b_tool", "created":8.0, "type":"session.tool.input.started", "data":{"sessionID":"ses_second", "assistantMessageID":"msg_second", "id":"call_b", "name":"read"}})).await.expect("B tool");
    fake.state().emit(json!({"id":"evt_c_text", "created":9.0, "type":"session.text.delta", "data":{"sessionID":"ses_third", "assistantMessageID":"msg_third", "ordinal":0, "delta":" C"}})).await.expect("C text");
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == c && view.items.iter().any(|item| item.body == "third answer C")
        })
    })
    .await;

    let gate = MessageGate::default();
    fake.state().lock().await.config.messages_gate = Some(gate.clone());
    handle
        .send(ServerCommand::OpenSession(a.clone()))
        .await
        .expect("open A");
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == a && view.items.iter().any(|item| item.body == "A reasoning")
        })
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(b.clone()))
        .await
        .expect("open B");
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == b
                && view
                    .items
                    .iter()
                    .any(|item| item.children.iter().any(|child| child.name == "read"))
        })
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(c.clone()))
        .await
        .expect("open C");
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| view.key == c)
    })
    .await;
    {
        let state = fake.state();
        let mut state = state.lock().await;
        state
            .config
            .messages
            .get_mut("ses_third")
            .expect("C history")
            .push(json!({
                "id":"msg_shell_c", "type":"shell", "time":{"created":10.0},
                "shellID":"sh_c", "command":"echo c", "status":"exited", "exit":0,
                "output":{"output":"c output", "cursor":8, "size":8, "truncated":false}
            }));
    }
    fake.state().emit(json!({"id":"evt_c_shell", "created":10.0, "type":"session.shell.ended", "data":{"sessionID":"ses_third", "shell":{"id":"sh_c", "status":"exited", "command":"echo c", "exit":0}, "output":{"output":"c output", "cursor":8, "size":8, "truncated":false}}})).await.expect("C shell");
    let stale = wait_for(&mut updates, |snapshot| {
        resource(snapshot, &c).transcript == runtime::TranscriptState::Stale
    })
    .await;
    assert_eq!(stale.active.as_ref().map(|view| &view.key), Some(&c));
    assert!(stale
        .active
        .as_ref()
        .expect("C view")
        .items
        .iter()
        .all(|item| item.shell_id.as_deref() != Some("sh_c")));
    fake.state().lock().await.config.messages_gate = None;
    gate.release.add_permits(8);
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == c
                && view
                    .items
                    .iter()
                    .any(|item| item.shell_id.as_deref() == Some("sh_c"))
        }) && resource(snapshot, &c).transcript == runtime::TranscriptState::Materialized
    })
    .await;
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn an_evicted_history_is_stale_after_a_gap_until_it_is_acquired_and_read() {
    use fake_opencode::server::MessageGate;

    let mut settings = fake_config();
    for index in 0..9 {
        let id = format!("ses_eviction_{index}");
        let mut session = settings.sessions[0].clone();
        session["id"] = json!(id);
        settings.sessions.push(session);
        settings.messages.insert(
            id,
            vec![json!({
                "id":"msg_eviction", "type":"assistant", "time":{"created":2.0},
                "agent":"build", "model":{"id":"model", "providerID":"provider"},
                "content":[{"type":"text", "text":"eviction fixture"}]
            })],
        );
    }
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == a && view.items.iter().any(|item| item.body == "answer")
        })
    })
    .await;
    for index in 0..9 {
        let key = SessionKey::new(
            server,
            SessionId::try_new(format!("ses_eviction_{index}")).expect("session id"),
        );
        handle
            .send(ServerCommand::OpenSession(key.clone()))
            .await
            .expect("open session");
        wait_for(&mut updates, |snapshot| {
            snapshot.active.as_ref().is_some_and(|view| {
                view.key == key
                    && view
                        .items
                        .iter()
                        .any(|item| item.body == "eviction fixture")
            })
        })
        .await;
    }
    assert_eq!(
        resource(&handle.snapshot(), &a).transcript,
        runtime::TranscriptState::Released
    );
    let gate = MessageGate::default();
    {
        let state = fake.state();
        let mut state = state.lock().await;
        state
            .config
            .messages
            .get_mut("ses_shared")
            .expect("A history")[1]["content"][0]["text"] = json!("A after gap");
        state.config.messages_gate = Some(gate.clone());
    }
    fake.state().disconnect_event_streams().await;
    let offline = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Offline
    })
    .await;
    assert_eq!(
        resource(&offline, &a).transcript,
        runtime::TranscriptState::Stale
    );
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && resource(snapshot, &a).transcript == runtime::TranscriptState::Stale
    })
    .await;
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    handle
        .send(ServerCommand::OpenSession(a.clone()))
        .await
        .expect("acquire A");
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("acquired A starts its authoritative history read");
    let acquired = handle.snapshot();
    assert_eq!(
        resource(&acquired, &a).transcript,
        runtime::TranscriptState::Stale
    );
    assert_ne!(
        resource(&acquired, &a).transcript,
        runtime::TranscriptState::Materialized
    );
    fake.state().lock().await.config.messages_gate = None;
    gate.release.add_permits(16);
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| {
            view.key == a && view.items.iter().any(|item| item.body == "A after gap")
        }) && resource(snapshot, &a).transcript == runtime::TranscriptState::Materialized
    })
    .await;
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_prompt_reaches_b_while_a_remains_selected() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    let b_target = handle.action_target(&b).expect("B is in the catalog");
    let outcome = handle
        .submit_prompt(
            b_target,
            PromptDraft {
                text: "prompt for B".into(),
                delivery: Some(harness_api::Delivery::Queue),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("prompt command");
    assert!(outcome.is_accepted(), "{outcome:?}");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let admitted = fake.state().lock().await.admitted_prompts.clone();
        if admitted.iter().any(|prompt| {
            prompt.get("sessionID").and_then(serde_json::Value::as_str) == Some("ses_second")
        }) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "B's prompt never reached the server"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let snapshot = handle.snapshot();
    assert_eq!(
        snapshot
            .active
            .as_ref()
            .map(|active| active.key.session().as_str()),
        Some("ses_shared"),
        "the displayed conversation stays A"
    );
    assert!(
        snapshot.inbox.is_empty(),
        "B's queued prompt does not appear in A's inbox"
    );
    assert!(
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.items.iter().all(|item| item.body != "prompt for B")),
        "B's prompt creates no pending row in A"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn navigating_a_to_b_to_a_does_not_stale_b_operation_target() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    let b_target = handle.action_target(&b).expect("B is in the catalog");
    handle
        .send(runtime::ServerCommand::OpenSession(b.clone()))
        .await
        .expect("open B");
    wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.key == b)
    })
    .await;
    handle
        .send(runtime::ServerCommand::OpenSession(a.clone()))
        .await
        .expect("return to A");
    wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.key == a)
    })
    .await;

    let outcome = handle
        .submit_prompt(
            b_target,
            PromptDraft {
                text: "captured for B before navigation".into(),
                delivery: Some(harness_api::Delivery::Queue),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("submit to B");
    assert!(outcome.is_accepted(), "{outcome:?}");
    assert_eq!(
        handle.snapshot().active.as_ref().map(|active| &active.key),
        Some(&a),
        "B's target remains valid while A stays selected"
    );
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn an_interrupt_reaches_b_without_disturbing_a() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    fake.state().lock().await.running = true;
    let b_target = handle.action_target(&b).expect("B is in the catalog");
    handle
        .send(ServerCommand::Interrupt { target: b_target })
        .await
        .expect("interrupt command");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while fake.state().lock().await.running {
        assert!(
            tokio::time::Instant::now() < deadline,
            "B's interrupt never reached the server"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let snapshot = handle.snapshot();
    assert_eq!(
        snapshot
            .active
            .as_ref()
            .map(|active| active.key.session().as_str()),
        Some("ses_shared")
    );
    assert!(
        snapshot.last_error.is_none(),
        "B's interrupt must not be reported as a stale A target: {:?}",
        snapshot.last_error
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_model_switch_for_b_updates_only_b() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    let b_target = handle.action_target(&b).expect("B is in the catalog");
    let outcome = handle
        .switch_model(
            b_target,
            harness_api::ModelRef {
                id: "other".into(),
                provider_id: "provider".into(),
                variant: None,
            },
        )
        .await
        .expect("model command");
    outcome.expect("model switch accepted");

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key == b && summary.model.as_ref().is_some_and(|m| m.id == "other")
        })
    })
    .await;
    let a_summary = snapshot
        .sessions
        .iter()
        .find(|summary| summary.key == a)
        .expect("A remains listed");
    assert_ne!(
        a_summary.model.as_ref().map(|model| model.id.as_str()),
        Some("other"),
        "A's model selection is untouched"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_moved_or_deleted_b_refuses_the_captured_action_target() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(a)));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let captured = handle.action_target(&b).expect("B is in the catalog");

    fake.state()
        .emit(json!({
            "id": "evt_move_b",
            "created": 5.0,
            "type": "session.moved",
            "data": {
                "sessionID": "ses_second",
                "projectID": "prj_moved",
                "location": {"directory": "/srv/moved"}
            }
        }))
        .await
        .expect("emit move");
    wait_for(&mut updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.key == b && summary.location == "/srv/moved")
    })
    .await;

    let outcome = handle
        .submit_prompt(
            captured.clone(),
            PromptDraft {
                text: "must not send".into(),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("prompt command");
    assert!(
        matches!(outcome, runtime::SubmissionOutcome::NotAdmitted { .. }),
        "a moved binding refuses the captured target: {outcome:?}"
    );
    assert!(
        fake.state().lock().await.admitted_prompts.is_empty(),
        "the refused prompt never reached the server"
    );

    fake.state()
        .emit(json!({
            "id": "evt_delete_b",
            "created": 6.0,
            "type": "session.deleted",
            "data": {"sessionID": "ses_second"}
        }))
        .await
        .expect("emit delete");
    wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().all(|summary| summary.key != b)
    })
    .await;
    assert!(
        handle.action_target(&b).is_none(),
        "a deleted session has no authoritative target"
    );
    let outcome = handle
        .submit_prompt(
            captured,
            PromptDraft {
                text: "must still not send".into(),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("prompt command");
    assert!(matches!(
        outcome,
        runtime::SubmissionOutcome::NotAdmitted { .. }
    ));
    assert!(fake.state().lock().await.admitted_prompts.is_empty());

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn failed_history_refresh_keeps_the_last_successful_conversation() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();

    let before = wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.items.iter().any(|item| item.body == "answer"))
    })
    .await;

    {
        let state = fake.state();
        let mut locked = state.lock().await;
        locked.config.messages_failure = Some(500);
    }

    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh command");

    let after = wait_for(&mut updates, |snapshot| snapshot.last_error.is_some()).await;
    let active = after.active.as_ref().expect("conversation must remain");
    assert_eq!(active.key, key);
    assert_eq!(
        active.items.len(),
        before
            .active
            .as_ref()
            .map(|active| active.items.len())
            .unwrap_or(0),
        "a failed request must not replace the transcript"
    );
    assert!(
        active.items.iter().any(|item| item.body == "answer"),
        "the last successful text must survive a failed refresh"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn transient_initial_history_failure_retries_and_recovers() {
    use fake_opencode::server::MessageGate;

    let gate = MessageGate::default();
    let fake = FakeServer::start(FakeConfig {
        messages_failure: Some(503),
        messages_failure_gate: Some(gate.clone()),
        ..fake_config()
    })
    .await
    .expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();

    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("initial history request reaches the failure gate");

    {
        let state = fake.state();
        let mut locked = state.lock().await;
        locked.config.messages_failure = None;
    }
    gate.release.add_permits(1);

    let _snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.items.iter().any(|item| item.body == "answer"))
            && snapshot
                .resources
                .iter()
                .find(|resource| resource.key == key)
                .is_some_and(|resource| resource.history_error.is_none())
    })
    .await;

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn event_during_failed_history_read_is_reconciled_after_failure() {
    use fake_opencode::server::MessageGate;

    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.items.iter().any(|item| item.body == "answer"))
    })
    .await;

    let gate = MessageGate::default();
    {
        let state = fake.state();
        let mut locked = state.lock().await;
        locked.config.messages_failure = Some(500);
        locked.config.messages_failure_gate = Some(gate.clone());
    }
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh");
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("failed history request reaches its gate");

    fake.state()
        .emit(json!({
            "id": "evt_history_failure_delta",
            "created": 3.0,
            "type": "session.text.delta",
            "data": {
                "sessionID": "ses_shared",
                "assistantMessageID": "msg_assistant",
                "ordinal": 0,
                "delta": " reconciled"
            }
        }))
        .await
        .expect("emit transcript event during failed read");
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|active| {
            active
                .items
                .iter()
                .any(|item| item.body == "answer reconciled")
        })
    })
    .await;
    {
        let state = fake.state();
        let mut locked = state.lock().await;
        locked.config.messages_failure = None;
    }
    gate.release.add_permits(1);

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|active| {
            active.key == key
                && active
                    .items
                    .iter()
                    .any(|item| item.body == "answer reconciled")
        }) && snapshot
            .resources
            .iter()
            .find(|resource| resource.key == key)
            .is_some_and(|resource| resource.history_error.is_none())
    })
    .await;
    assert!(snapshot.active.is_some());

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn switching_sessions_binds_the_transcript_to_the_new_key() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let first = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let second = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(first)));
    let mut updates = handle.subscribe();

    wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.items.iter().any(|item| item.body == "answer"))
    })
    .await;

    handle
        .send(ServerCommand::OpenSession(second.clone()))
        .await
        .expect("open second");

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|active| {
            active.key == second && active.items.iter().any(|item| item.body == "second answer")
        })
    })
    .await;
    let active = snapshot.active.as_ref().expect("second conversation");
    assert!(
        !active.items.iter().any(|item| item.body == "answer"),
        "the first session's transcript must not leak into the second"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn switching_offline_with_a_failed_fetch_does_not_relabel_the_old_transcript() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let first = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let second = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(first)));
    let mut updates = handle.subscribe();

    wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.items.iter().any(|item| item.body == "answer"))
    })
    .await;

    // The switch cannot be validated because history cannot be read.
    {
        let state = fake.state();
        let mut locked = state.lock().await;
        locked.config.messages_failure = Some(503);
    }
    handle
        .send(ServerCommand::OpenSession(second.clone()))
        .await
        .expect("open second");

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.last_error.is_some()
            && snapshot
                .active
                .as_ref()
                .is_none_or(|active| active.key == second)
    })
    .await;
    assert!(
        snapshot.active.is_none(),
        "an unloaded session must publish no conversation, not the old one"
    );
    if let Some(active) = &snapshot.active {
        assert_eq!(active.key, second);
        assert!(
            !active.items.iter().any(|item| item.body == "answer"),
            "old session content must never appear under the new key"
        );
    }

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_stale_pending_list_cannot_remove_a_newer_permission_event() {
    let gate = fake_opencode::server::MessageGate::default();
    let mut settings = fake_config();
    settings.permissions_gate = Some(gate.clone());
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();

    // The first list has taken its empty snapshot and is now held.
    gate.entered.notified().await;
    let request = json!({
        "id": "per_late",
        "sessionID": "ses_shared",
        "action": "bash",
        "resources": ["echo hi"],
        "message": "May I run this?"
    });
    {
        let state = fake.state();
        let mut locked = state.lock().await;
        locked
            .config
            .permissions
            .insert("ses_shared".into(), vec![request.clone()]);
    }
    fake.state()
        .emit(json!({
            "id": "evt_late",
            "created": 10.0,
            "type": "permission.asked",
            "data": request
        }))
        .await
        .expect("emit permission");
    wait_for(&mut updates, |snapshot| snapshot.permissions.len() == 1).await;

    // Releasing the stale empty list must trigger a re-read, never a removal.
    gate.release.add_permits(64);
    let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
    while tokio::time::timeout_at(deadline, updates.changed())
        .await
        .is_ok_and(|changed| changed.is_ok())
    {
        assert_eq!(
            updates.borrow_and_update().permissions.len(),
            1,
            "an older list removed a newer request"
        );
    }
    assert_eq!(handle.snapshot().permissions.len(), 1);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn an_external_form_reply_retires_only_the_answered_form() {
    let mut settings = fake_config();
    let form = |id| {
        json!({
            "id": id,
            "sessionID": "ses_shared",
            "title": "Choose a scope",
            "fields": [{"key": "scope", "type": "string", "title": "Scope", "required": true}]
        })
    };
    settings.forms.insert(
        "ses_shared".into(),
        vec![form("form_first"), form("form_second")],
    );
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key)));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| snapshot.forms.len() == 2).await;

    {
        let state = fake.state();
        state
            .lock()
            .await
            .config
            .forms
            .insert("ses_shared".into(), vec![form("form_first")]);
    }
    emit_event(
        &fake,
        "evt_reply_second",
        "form.replied",
        json!({
            "sessionID": "ses_shared",
            "id": "form_second",
            "answer": {"scope": "turn"}
        }),
    )
    .await;
    let snapshot = wait_for(&mut updates, |snapshot| snapshot.forms.len() == 1).await;
    assert_eq!(snapshot.forms[0].form.id.as_str(), "form_first");
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn settled_pending_input_disappears_after_authoritative_refresh() {
    let mut settings = fake_config();
    let mut permissions = HashMap::new();
    permissions.insert(
        "ses_shared".to_string(),
        vec![json!({
            "id": "per_shared",
            "sessionID": "ses_shared",
            "action": "bash",
            "resources": ["echo hi"],
            "message": "May I run this?"
        })],
    );
    settings.permissions = permissions;
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();

    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.permissions.len() == 1
    })
    .await;

    // Another client answered it; the refresh is the only evidence we get.
    {
        let state = fake.state();
        let mut locked = state.lock().await;
        locked.config.permissions.clear();
    }
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh");

    let snapshot = wait_for(&mut updates, |snapshot| snapshot.permissions.is_empty()).await;
    assert!(
        snapshot.permissions.is_empty(),
        "a settled request must not stay pending forever"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_streamed_delta_during_history_loading_is_merged_not_duplicated() {
    use fake_opencode::server::MessageGate;

    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();

    wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.items.iter().any(|item| item.body == "answer"))
    })
    .await;

    // The page the server will return already contains the delta we are about
    // to stream. Applying the delta before merging the page is the difference
    // between "answer more" and "answer more more".
    let gate = MessageGate::default();
    {
        let state = fake.state();
        let mut locked = state.lock().await;
        let messages = locked
            .config
            .messages
            .get_mut("ses_shared")
            .expect("messages");
        for message in messages {
            if message["type"] == "assistant" {
                message["content"] = json!([{"type": "text", "text": "answer more"}]);
            }
        }
        locked.config.messages_gate = Some(gate.clone());
    }

    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();

    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh command");
    entered.await;

    fake.state()
        .emit(json!({
            "id": "evt_gate_delta",
            "type": "session.text.delta",
            "data": {
                "sessionID": "ses_shared",
                "assistantMessageID": "msg_assistant",
                "ordinal": 0,
                "delta": " more"
            }
        }))
        .await
        .expect("emit delta while history is held");
    gate.release.add_permits(1);

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.items.iter().any(|item| item.body == "answer more"))
    })
    .await;
    let active = snapshot.active.as_ref().expect("conversation");
    assert!(
        !active
            .items
            .iter()
            .any(|item| item.body.contains("answer more more")),
        "the delta was appended twice"
    );
    assert!(
        !active.requires_reconciliation,
        "a page whose row already matches the streamed text is not stale local state"
    );

    // A later authoritative read must not duplicate the text either.
    {
        let state = fake.state();
        let mut locked = state.lock().await;
        locked.config.messages_gate = None;
    }
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh command");

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|active| {
            !active.requires_reconciliation
                && active.items.iter().any(|item| item.body == "answer more")
        })
    })
    .await;
    let active = snapshot.active.as_ref().expect("conversation");
    assert!(
        !active
            .items
            .iter()
            .any(|item| item.body.contains("answer more more")),
        "reconciliation must not duplicate text either"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn long_sessions_load_the_tail_then_older_pages_without_duplicates() {
    let fake = FakeServer::start(FakeConfig::long(251))
        .await
        .expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(server, SessionId::try_new("ses_long").expect("session id"));
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let active = snapshot.active.as_ref().expect("conversation");
    assert_eq!(
        active.items.len(),
        200,
        "the first page is the newest 200 messages"
    );
    assert!(
        active
            .items
            .iter()
            .any(|item| item.body.contains("Answer 250")),
        "the newest message must be present"
    );
    assert!(
        !active
            .items
            .iter()
            .any(|item| item.body.contains("Answer 0:")),
        "the oldest message must not be in the tail page"
    );
    assert!(
        active.older_available,
        "a truncated first page must advertise older history"
    );
    let target = active.target.clone();

    let first = handle.load_older(target.clone()).await.expect("first page");
    assert_eq!(
        first,
        runtime::HistoryOutcome::Loaded {
            added: 200,
            more: true
        }
    );
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.items.len() == 400)
    })
    .await;
    assert!(
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.older_available),
        "the first page still leaves older history"
    );

    let second = handle
        .load_older(target.clone())
        .await
        .expect("second page");
    assert_eq!(
        second,
        runtime::HistoryOutcome::Loaded {
            added: 102,
            more: false
        }
    );

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.items.len() == 502)
    })
    .await;
    let active = snapshot.active.as_ref().expect("conversation");
    assert!(
        !active.older_available,
        "an exhausted cursor must stop advertising older history"
    );
    let first = active.items.first().map(|item| item.body.as_str());
    assert!(
        first.is_some_and(|body| body.contains("Question 0")),
        "loading older pages must prepend the beginning of the session"
    );
    let unique: std::collections::HashSet<_> =
        active.items.iter().map(|item| item.id.clone()).collect();
    assert_eq!(
        unique.len(),
        active.items.len(),
        "page boundaries must not duplicate transcript rows"
    );

    assert_eq!(
        handle.load_older(target).await.expect("exhausted"),
        runtime::HistoryOutcome::Exhausted
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn concurrent_same_cursor_history_requests_share_one_fetch_and_result() {
    use fake_opencode::server::MessageGate;
    use std::future::Future;

    let mut settings = FakeConfig::long(251);
    settings.sessions.push(json!({
        "id": "ses_barrier",
        "projectID": "prj_long",
        "agent": "build",
        "model": {"id": "claude-sonnet", "providerID": "anthropic"},
        "cost": 0.0,
        "tokens": {"input": 0, "output": 0, "reasoning": 0,
                    "cache": {"read": 0, "write": 0}},
        "time": {"created": 1.0, "updated": 2.0},
        "title": "Barrier session",
        "location": {"directory": "/srv/long"},
        "outcome": "succeeded"
    }));
    settings.messages.insert(
        "ses_barrier".into(),
        vec![json!({
            "id": "msg_barrier",
            "type": "assistant",
            "time": {"created": 2.0},
            "agent": "build",
            "model": {"id": "claude-sonnet", "providerID": "anthropic"},
            "content": [{"type": "text", "text": "barrier"}]
        })],
    );
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(server, SessionId::try_new("ses_long").expect("session id"));
    let barrier_key = SessionKey::new(
        server,
        SessionId::try_new("ses_barrier").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.key == key && active.items.len() == 200)
    })
    .await;
    let target = snapshot
        .active
        .as_ref()
        .expect("active transcript")
        .target
        .clone();
    let barrier_target = handle
        .action_target(&barrier_key)
        .expect("barrier session target");

    let gate = MessageGate::default();
    fake.state().lock().await.config.messages_gate = Some(gate.clone());
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let first = tokio::spawn({
        let handle = handle.clone();
        let target = target.clone();
        async move { handle.load_older(target).await.expect("first older page") }
    });
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("first page reaches response gate");

    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let second = tokio::spawn({
        let handle = handle.clone();
        let target = target.clone();
        async move {
            let mut read = Box::pin(handle.load_older(target));
            let mut started = Some(started_tx);
            std::future::poll_fn(|context| {
                let result = read.as_mut().poll(context);
                if result.is_pending() {
                    if let Some(started) = started.take() {
                        // The requester may have stopped waiting; a lost reply is not an error.
                        // The requester may have stopped waiting; a lost reply is not an error.
                        let _ = started.send(());
                    }
                }
                result
            })
            .await
            .expect("coalesced older page")
        }
    });
    started_rx.await.expect("second request enqueued");
    assert!(matches!(
        handle
            .load_older(barrier_target)
            .await
            .expect("actor barrier"),
        runtime::HistoryOutcome::Unavailable { .. }
    ));
    gate.release.add_permits(1);

    let expected = runtime::HistoryOutcome::Loaded {
        added: 200,
        more: true,
    };
    assert_eq!(first.await.expect("first request"), expected);
    assert_eq!(second.await.expect("second request"), expected);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn deleting_a_session_cancels_its_in_flight_history_refresh() {
    use fake_opencode::server::MessageGate;

    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|active| {
            active.key == key && active.items.iter().any(|item| item.body == "answer")
        })
    })
    .await;

    let gate = MessageGate::default();
    fake.state().lock().await.config.messages_gate = Some(gate.clone());
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh");
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("history refresh reaches the gate");

    fake.state()
        .emit(json!({
            "id": "evt_delete_during_history",
            "created": 3.0,
            "type": "session.deleted",
            "data": {"sessionID": "ses_shared"}
        }))
        .await
        .expect("delete session while history is held");
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().all(|summary| summary.key != key)
            && snapshot
                .active
                .as_ref()
                .is_none_or(|active| active.key != key)
    })
    .await;
    assert!(snapshot
        .resources
        .iter()
        .all(|resource| resource.key != key));
    gate.release.add_permits(1);
    tokio::task::yield_now().await;
    assert!(handle
        .snapshot()
        .sessions
        .iter()
        .all(|summary| summary.key != key));

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_page_that_reached_the_session_start_does_not_offer_more_history() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key)));
    let mut updates = handle.subscribe();

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let active = snapshot.active.as_ref().expect("active conversation");
    assert_eq!(active.items.len(), 2);
    assert!(
        !active.older_available,
        "a two-row session reached its start on the first page, even though the server still returned a cursor"
    );

    assert_eq!(
        handle
            .load_older(active.target.clone())
            .await
            .expect("complete"),
        runtime::HistoryOutcome::Exhausted
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn malformed_tail_cursor_is_visible_and_never_offers_older_history() {
    let fake = FakeServer::start(FakeConfig {
        messages_next_cursor_override: Some("\u{1}".into()),
        ..fake_config()
    })
    .await
    .expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.resources.iter().any(|resource| {
            resource.key == key
                && resource.transcript == runtime::TranscriptState::Stale
                && resource.history_error.is_some()
        })
    })
    .await;
    let active = snapshot.active.as_ref().expect("retained transcript");
    assert_eq!(active.items.len(), 2, "valid messages remain visible");
    assert!(!active.older_available, "malformed cursor is not reusable");

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn an_older_page_repeating_its_cursor_is_not_appended() {
    let fake = FakeServer::start(FakeConfig {
        messages_next_cursor_override: Some("repeat-me".into()),
        ..FakeConfig::long(251)
    })
    .await
    .expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(server, SessionId::try_new("ses_long").expect("session id"));
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.key == key && active.items.len() == 200)
    })
    .await;
    let target = snapshot
        .active
        .as_ref()
        .expect("active transcript")
        .target
        .clone();

    assert!(matches!(
        handle.load_older(target).await.expect("older history"),
        runtime::HistoryOutcome::Unavailable { ref reason }
            if reason == "server repeated the history cursor"
    ));
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.resources.iter().any(|resource| {
            resource.key == key
                && resource.transcript == runtime::TranscriptState::Stale
                && resource.history_error.as_deref() == Some("server repeated the history cursor")
        })
    })
    .await;
    assert_eq!(
        snapshot.active.as_ref().map(|active| active.items.len()),
        Some(200),
        "a cursor loop must not prepend the repeated page"
    );
    assert!(!snapshot.active.as_ref().expect("active").older_available);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn transient_older_history_failure_retries_the_same_cursor() {
    use fake_opencode::server::MessageGate;

    let fake = FakeServer::start(FakeConfig::long(251))
        .await
        .expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(server, SessionId::try_new("ses_long").expect("session id"));
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.key == key && active.items.len() == 200)
    })
    .await;
    let target = snapshot
        .active
        .as_ref()
        .expect("active transcript")
        .target
        .clone();
    let gate = MessageGate::default();
    {
        let state = fake.state();
        let mut locked = state.lock().await;
        locked.config.messages_failure = Some(503);
        locked.config.messages_failure_gate = Some(gate.clone());
    }
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let read = tokio::spawn({
        let handle = handle.clone();
        async move { handle.load_older(target).await.expect("older page") }
    });
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("older history read reaches the failure gate");
    {
        let state = fake.state();
        let mut locked = state.lock().await;
        locked.config.messages_failure = None;
    }
    gate.release.add_permits(1);

    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), read)
            .await
            .expect("bounded retry completes")
            .expect("history task"),
        runtime::HistoryOutcome::Loaded {
            added: 200,
            more: true
        }
    );
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.key == key && active.items.len() == 400)
    })
    .await;
    assert!(snapshot.resources.iter().any(|resource| {
        resource.key == key
            && resource.transcript == runtime::TranscriptState::Materialized
            && resource.history_error.is_none()
    }));

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn session_discovery_follows_cursors_past_the_first_page() {
    let sessions: Vec<_> = (0..250)
        .map(|index| {
            json!({
                "id": format!("ses_{index:03}"),
                "projectID": "prj_many",
                "agent": "build",
                "model": {"id": "model", "providerID": "provider"},
                "cost": 0.0,
                "tokens": {
                    "input": 0, "output": 0, "reasoning": 0,
                    "cache": {"read": 0, "write": 0}
                },
                "time": {"created": index as f64, "updated": index as f64},
                "title": format!("Session {index}"),
                "location": {"directory": "/srv/many"},
                "outcome": "succeeded"
            })
        })
        .collect();
    let fake = FakeServer::start(FakeConfig {
        sessions,
        ..FakeConfig::default()
    })
    .await
    .expect("fake server");
    let server = ServerId::new();
    let handle = runtime::spawn(config(&fake, server, None));
    let mut updates = handle.subscribe();

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && !snapshot.sessions.is_empty()
    })
    .await;
    assert_eq!(
        snapshot.sessions.len(),
        250,
        "a second page beyond the 200-item boundary must be discovered"
    );
    let unique: std::collections::HashSet<_> = snapshot
        .sessions
        .iter()
        .map(|session| session.key.session().as_str().to_owned())
        .collect();
    assert_eq!(unique.len(), 250, "session pages must not duplicate rows");

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn an_archived_session_reaches_the_snapshot() {
    let sessions = vec![json!({
        "id": "ses_archived",
        "projectID": "prj_one",
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "cost": 0.0,
        "tokens": {
            "input": 0, "output": 0, "reasoning": 0,
            "cache": {"read": 0, "write": 0}
        },
        "time": {"created": 0.0, "updated": 1.0, "archived": 2.0},
        "title": "Archived session",
        "location": {"directory": "/srv/work"},
        "outcome": "succeeded"
    })];
    let fake = FakeServer::start(FakeConfig {
        sessions,
        ..FakeConfig::default()
    })
    .await
    .expect("fake server");
    let server = ServerId::new();
    let handle = runtime::spawn(config(&fake, server, None));
    let mut updates = handle.subscribe();

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && !snapshot.sessions.is_empty()
    })
    .await;
    assert!(
        snapshot
            .sessions
            .iter()
            .any(|session| session.key.session().as_str() == "ses_archived" && session.archived),
        "an archived row is listed, not hidden"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn an_interrupt_is_served_while_a_history_request_is_pending() {
    use fake_opencode::server::MessageGate;

    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let target = snapshot
        .active
        .as_ref()
        .map(|active| active.target.clone())
        .expect("target");
    {
        let state = fake.state();
        let mut locked = state.lock().await;
        locked.running = true;
        locked.config.messages_gate = Some(MessageGate::default());
    }
    let gate = {
        let state = fake.state();
        let locked = state.lock().await;
        locked.config.messages_gate.clone().expect("gate")
    };
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();

    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh starts a held history request");
    entered.await;

    // The GET is held at the gate. If the actor awaited it inline, this
    // interrupt could not reach the fake server.
    handle
        .send(ServerCommand::Interrupt {
            target: target.clone(),
        })
        .await
        .expect("interrupt");

    let state = fake.state();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        {
            let locked = state.lock().await;
            if !locked.running {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "interrupt never reached the server while history was pending"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    gate.release.add_permits(1);
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn inspector_reads_unbounded_tool_content_for_the_selected_row() {
    use projection::ItemKind;
    use runtime::InspectionOutcome;

    let long = "z".repeat(10_000);
    let session = json!({
        "id": "ses_tool",
        "projectID": "prj_tool",
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "cost": 0.0,
        "tokens": {"input": 0, "output": 0, "reasoning": 0, "cache": {"read": 0, "write": 0}},
        "time": {"created": 1.0, "updated": 2.0},
        "title": "Tool session",
        "location": {"directory": "/srv/tool"},
        "outcome": "succeeded"
    });
    let assistant = json!({
        "id": "msg_tool",
        "type": "assistant",
        "time": {"created": 1.0},
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "content": [{
            "type": "tool",
            "id": "call_big",
            "name": "bash",
            "executed": true,
            "time": {"created": 1.0, "completed": 2.0},
            "state": {
                "status": "completed",
                "input": {"command": "cat big"},
                "content": [{"type": "text", "text": long}]
            }
        }]
    });
    let mut messages = HashMap::new();
    messages.insert("ses_tool".to_string(), vec![assistant]);
    let fake = FakeServer::start(FakeConfig {
        password: Some(PASSWORD.into()),
        sessions: vec![session],
        messages,
        ..FakeConfig::default()
    })
    .await
    .expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(server, SessionId::try_new("ses_tool").expect("session id"));
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|active| {
            active
                .items
                .iter()
                .any(|item| item.kind == ItemKind::ToolGroup && !item.children.is_empty())
        })
    })
    .await;
    let active = snapshot.active.as_ref().expect("conversation");
    let item = active
        .items
        .iter()
        .find(|item| item.kind == ItemKind::ToolGroup)
        .expect("tool row");
    let child = item.children.first().expect("tool child");
    assert!(child.has_full_content);
    assert!(child.truncated);
    assert_eq!(child.body.chars().count(), 2_400);

    let outcome = handle
        .inspect_item(active.target.clone(), child.id.clone())
        .await
        .expect("inspect");
    let InspectionOutcome::Content {
        item: loaded, text, ..
    } = outcome
    else {
        panic!("expected full content, got {outcome:?}");
    };
    assert_eq!(loaded, child.id);
    assert_eq!(text.chars().count(), 10_000);

    // A foreign target cannot read the same row.
    let foreign = OperationTarget::new(
        SessionKey::new(ServerId::new(), key.session().clone()),
        active.target.expected_binding(),
        active.target.expected_connection(),
    );
    assert!(matches!(
        handle.inspect_item(foreign, child.id.clone()).await,
        Ok(InspectionOutcome::Unavailable { .. })
    ));

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_running_shell_polls_a_bounded_tail_by_qualified_id() {
    let session = json!({
        "id": "ses_shell",
        "projectID": "prj_shell",
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "cost": 0.0,
        "tokens": {"input": 0, "output": 0, "reasoning": 0, "cache": {"read": 0, "write": 0}},
        "time": {"created": 1.0, "updated": 2.0},
        "title": "Shell session",
        "location": {"directory": "/srv/shell"},
        "outcome": "succeeded"
    });
    let shell = json!({
        "id": "msg_shell",
        "type": "shell",
        "time": {"created": 1.0},
        "shellID": "sh_watch",
        "command": "cargo watch -x test",
        "status": "running",
        "output": {"output": "one\n", "cursor": 4, "size": 4, "truncated": false}
    });
    let mut messages = HashMap::new();
    messages.insert("ses_shell".to_string(), vec![shell]);
    let mut shell_outputs = HashMap::new();
    shell_outputs.insert(
        "sh_watch".to_string(),
        "one\ntwo\nthree\nfour\nfive\n".to_string(),
    );
    let fake = FakeServer::start(FakeConfig {
        password: Some(PASSWORD.into()),
        sessions: vec![session],
        messages,
        shell_outputs,
        ..FakeConfig::default()
    })
    .await
    .expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(server, SessionId::try_new("ses_shell").expect("session id"));
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .shell_outputs
            .iter()
            .any(|view| view.shell_id == "sh_watch" && view.tail.contains("five"))
    })
    .await;
    let view = snapshot
        .shell_outputs
        .iter()
        .find(|view| view.shell_id == "sh_watch")
        .expect("live shell view");
    assert_eq!(view.session, key, "the shell cache is qualified by session");
    assert!(view.cursor <= view.size);
    assert!(snapshot.shell_output_revision > 0);

    let target = snapshot
        .active
        .as_ref()
        .map(|active| active.target.clone())
        .expect("target");
    let page = handle
        .read_shell_output(target, "sh_watch".into(), Some(0), Some(8))
        .await
        .expect("shell page");
    let runtime::ShellOutputOutcome::Loaded { output } = page else {
        panic!("expected a shell page");
    };
    assert_eq!(output.cursor, 8);
    assert_eq!(output.text, "one\ntwo\n");

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_text_delta_only_advances_the_transcript_revision() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key)));
    let mut updates = handle.subscribe();

    let before = wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.items.iter().any(|item| item.body == "answer"))
    })
    .await;

    fake.state()
        .emit(json!({
            "id": "evt_revision_delta",
            "type": "session.text.delta",
            "data": {
                "sessionID": "ses_shared",
                "assistantMessageID": "msg_assistant",
                "ordinal": 0,
                "delta": " streamed"
            }
        }))
        .await
        .expect("emit delta");

    let after = wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|active| {
            active
                .items
                .iter()
                .any(|item| item.body == "answer streamed")
        })
    })
    .await;

    assert!(
        after.transcript_revision > before.transcript_revision,
        "the transcript revision must advance"
    );
    assert_eq!(
        after.sessions_revision, before.sessions_revision,
        "a delta must not republish the session list"
    );
    assert_eq!(
        after.interactions_revision, before.interactions_revision,
        "a delta must not rebuild pending input"
    );
    assert_eq!(
        after.connection_revision, before.connection_revision,
        "a delta must not republish connection state"
    );

    // A refresh with an unchanged session list keeps that revision stable.
    let sessions_before = after.sessions_revision;
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh");
    let after_refresh = wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|active| {
            active
                .items
                .iter()
                .any(|item| item.body == "answer streamed")
        })
    })
    .await;
    assert_eq!(after_refresh.sessions_revision, sessions_before);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_reordered_authoritative_page_advances_the_published_transcript() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();

    let before = wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.items.len() == 2)
    })
    .await;
    let bodies = |snapshot: &ServerSnapshot| -> Vec<String> {
        snapshot
            .active
            .as_ref()
            .map(|active| active.items.iter().map(|item| item.body.clone()).collect())
            .unwrap_or_default()
    };
    assert_eq!(bodies(&before), ["hello", "answer"]);

    // The same two messages come back in the opposite order. Their identities
    // and content revisions are unchanged; only the canonical sequence moved.
    fake.state()
        .lock()
        .await
        .config
        .messages
        .get_mut("ses_shared")
        .expect("messages")
        .reverse();
    handle
        .send(ServerCommand::OpenSession(key))
        .await
        .expect("reload the session");

    let after = wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|active| {
            active
                .items
                .first()
                .is_some_and(|item| item.body == "answer")
        })
    })
    .await;

    assert_eq!(bodies(&after), ["answer", "hello"]);
    assert!(
        after.transcript_revision > before.transcript_revision,
        "a reorder must advance the published transcript revision"
    );
    assert_eq!(
        after.sessions.len(),
        before.sessions.len(),
        "a transcript reorder must not drop or duplicate sessions"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streamed_messages_are_cached_and_match_the_authoritative_transcript() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let path = temp_database();
    let worker = StorageWorker::spawn(&path, StorageConfig::default()).expect("worker");
    let storage = worker.handle();
    let mut settings = config(&fake, server, Some(key.clone()));
    settings.storage = Some(storage.clone());
    let handle = runtime::spawn(settings);
    let mut updates = handle.subscribe();

    wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.items.iter().any(|item| item.body == "answer"))
    })
    .await;

    fake.state()
        .emit(json!({
            "id": "evt_persist_delta",
            "type": "session.text.delta",
            "data": {
                "sessionID": "ses_shared",
                "assistantMessageID": "msg_assistant",
                "ordinal": 0,
                "delta": " streamed"
            }
        }))
        .await
        .expect("emit delta");
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|active| {
            active
                .items
                .iter()
                .any(|item| item.body == "answer streamed")
        })
    })
    .await;

    // A reconnect-style authoritative reload must not lose the streamed text.
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh");
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|active| {
            active
                .items
                .iter()
                .any(|item| item.body == "answer streamed")
        })
    })
    .await;

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown supervisor");
    worker.shutdown().await.expect("shutdown worker");
    let store = Store::open(&path).expect("reopen database");
    let record = store
        .message(server, &key.session().clone(), "msg_assistant")
        .expect("cache read")
        .expect("cached assistant");
    assert_eq!(
        record.payload["entry"]["content"]["Assistant"]["parts"][0]["Text"].as_str(),
        Some("answer streamed"),
        "cached payload must match the last authoritative text"
    );
    drop(store);
    fake.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_cache_commit_keeps_streamed_messages_for_recovery() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let path = temp_database();
    let worker = StorageWorker::spawn(&path, StorageConfig::default()).expect("worker");
    let storage = worker.handle();
    storage
        .inject_commit_failures(u32::MAX)
        .await
        .expect("inject failures");
    let mut settings = config(&fake, server, Some(key.clone()));
    settings.storage = Some(storage.clone());
    let handle = runtime::spawn(settings);
    let mut updates = handle.subscribe();

    wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.items.iter().any(|item| item.body == "answer"))
    })
    .await;
    fake.state()
        .emit(json!({
            "id": "evt_persist_fail",
            "type": "session.text.delta",
            "data": {
                "sessionID": "ses_shared",
                "assistantMessageID": "msg_assistant",
                "ordinal": 0,
                "delta": " streamed"
            }
        }))
        .await
        .expect("emit delta");
    wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|active| {
            active
                .items
                .iter()
                .any(|item| item.body == "answer streamed")
        })
    })
    .await;

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown supervisor");
    storage.flush().await.expect_err("commit must fail");
    let health = storage.health().await.expect("health");
    assert!(!health.healthy);
    assert!(health.pending_records >= 1, "streamed message was retained");

    storage
        .inject_commit_failures(0)
        .await
        .expect("clear injection");
    storage.flush().await.expect("recovered flush");
    let health = storage.health().await.expect("health");
    assert!(health.healthy);
    worker.shutdown().await.expect("shutdown worker");

    let store = Store::open(&path).expect("reopen database");
    let record = store
        .message(server, &key.session().clone(), "msg_assistant")
        .expect("cache read")
        .expect("cached assistant");
    assert_eq!(
        record.payload["entry"]["content"]["Assistant"]["parts"][0]["Text"].as_str(),
        Some("answer streamed")
    );
    drop(store);
    fake.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streamed_updates_use_a_monotonic_durable_sequence() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let path = temp_database();
    let worker = StorageWorker::spawn(&path, StorageConfig::default()).expect("worker");
    let storage = worker.handle();
    let mut settings = config(&fake, server, Some(key.clone()));
    settings.storage = Some(storage.clone());
    let handle = runtime::spawn(settings);
    let mut updates = handle.subscribe();

    wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.items.iter().any(|item| item.body == "answer"))
    })
    .await;
    storage.flush().await.expect("initial flush");
    let before = storage
        .latest_message_revision(server, key.session().clone())
        .await
        .expect("latest");

    for (index, (delta, expected)) in [(" one", "answer one"), (" two", "answer one two")]
        .into_iter()
        .enumerate()
    {
        fake.state()
            .emit(json!({
                "id": format!("evt_sequence_{index}"),
                "type": "session.text.delta",
                "data": {
                    "sessionID": "ses_shared",
                    "assistantMessageID": "msg_assistant",
                    "ordinal": 0,
                    "delta": delta
                }
            }))
            .await
            .expect("emit delta");
        wait_for(&mut updates, |snapshot| {
            snapshot
                .active
                .as_ref()
                .is_some_and(|active| active.items.iter().any(|item| item.body == expected))
        })
        .await;
        storage.flush().await.expect("flush");
        let revision = storage
            .latest_message_revision(server, key.session().clone())
            .await
            .expect("latest");
        assert!(
            revision > before,
            "each streamed update must advance the durable sequence"
        );
    }

    let latest = storage
        .latest_message_revision(server, key.session().clone())
        .await
        .expect("latest");
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown supervisor");
    worker.shutdown().await.expect("shutdown worker");
    let store = Store::open(&path).expect("reopen");
    assert_eq!(
        store
            .latest_message_revision(server, &key.session().clone())
            .expect("latest after reopen"),
        latest,
        "the sequence persists across restart"
    );
    drop(store);
    fake.shutdown();
}

#[tokio::test]
async fn queued_prompts_follow_the_server_inbox_and_can_be_steered_or_cancelled() {
    use harness_api::Delivery;

    let server = FakeServer::start(fake_config()).await.expect("fake server");
    let server_id = ServerId::new();
    let handle = runtime::spawn(config(&server, server_id, None));
    let mut updates = handle.subscribe();
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );

    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 1
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(key.clone()))
        .await
        .expect("open session");
    let loaded = wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| !active.items.is_empty())
    })
    .await;
    let target = loaded
        .active
        .as_ref()
        .expect("active conversation")
        .target
        .clone();
    assert!(loaded.inbox.is_empty());

    let outcome = handle
        .submit_prompt(
            target,
            PromptDraft {
                text: "queued follow-up".into(),
                delivery: Some(Delivery::Queue),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("submit prompt");
    assert!(outcome.is_accepted());

    let queued = wait_for(&mut updates, |snapshot| !snapshot.inbox.is_empty()).await;
    assert_eq!(queued.inbox[0].payload.text, "queued follow-up");
    assert_eq!(queued.inbox[0].delivery, Delivery::Queue);
    let target = queued
        .active
        .as_ref()
        .expect("active conversation")
        .target
        .clone();

    let outcome = handle
        .update_inbox_delivery(target.clone(), queued.inbox[0].id.clone(), Delivery::Steer)
        .await
        .expect("steer queued prompt");
    assert_eq!(outcome, runtime::InboxMutationOutcome::Succeeded);
    let steered = wait_for(&mut updates, |snapshot| {
        snapshot
            .inbox
            .first()
            .is_some_and(|item| item.delivery == Delivery::Steer)
    })
    .await;

    let outcome = handle
        .cancel_inbox(target, steered.inbox[0].id.clone())
        .await
        .expect("cancel queued prompt");
    assert_eq!(outcome, runtime::InboxMutationOutcome::Succeeded);
    wait_for(&mut updates, |snapshot| snapshot.inbox.is_empty()).await;

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown supervisor");
    server.shutdown();
}

#[tokio::test]
async fn agent_and_model_switches_use_the_catalog_and_update_the_summary() {
    use harness_api::ModelRef;
    use identity::BindingRevision;

    let server = FakeServer::start(fake_config()).await.expect("fake server");
    let server_id = ServerId::new();
    let handle = runtime::spawn(config(&server, server_id, None));
    let mut updates = handle.subscribe();
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );

    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 1
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(key.clone()))
        .await
        .expect("open session");
    let loaded = wait_for(&mut updates, |snapshot| snapshot.active.is_some()).await;
    let catalogs = wait_for(&mut updates, |snapshot| {
        !snapshot.agents.is_empty() && !snapshot.models.is_empty()
    })
    .await;
    assert_eq!(catalogs.agents.len(), 3, "agent catalog");
    assert_eq!(catalogs.models.len(), 2, "model catalog");
    let target = loaded
        .active
        .as_ref()
        .expect("active conversation")
        .target
        .clone();
    assert!(loaded.agents.iter().any(|agent| agent.id == "plan"));

    let foreign_model = ModelRef {
        id: "model".into(),
        provider_id: "other-provider".into(),
        variant: None,
    };
    let outcome = handle
        .switch_model(target.clone(), foreign_model)
        .await
        .expect("switch request");
    assert!(
        outcome.is_err(),
        "a model from another provider's catalog must be refused"
    );
    let outcome = handle
        .switch_agent(target.clone(), "explore".into())
        .await
        .expect("switch request");
    assert!(
        outcome.is_err(),
        "a subagent-only entry is not a session agent"
    );

    let stale = OperationTarget::new(
        key.clone(),
        BindingRevision::INITIAL,
        ConnectionEpoch::new(99),
    );
    let rejected = handle
        .switch_agent(stale, "plan".into())
        .await
        .expect("switch request");
    assert!(rejected.is_err(), "a stale target must not switch agents");

    let switched = handle
        .switch_agent(target.clone(), "plan".into())
        .await
        .expect("switch agent");
    assert_eq!(switched, Ok(()));
    wait_for(&mut updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.key == key && summary.agent.as_deref() == Some("plan"))
    })
    .await;

    let model = ModelRef {
        id: "model".into(),
        provider_id: "provider".into(),
        variant: Some("deep".into()),
    };
    let switched = handle
        .switch_model(target, model.clone())
        .await
        .expect("switch model");
    assert_eq!(switched, Ok(()));
    wait_for(&mut updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.key == key && summary.model.as_ref() == Some(&model))
    })
    .await;

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown supervisor");
    server.shutdown();
}

#[tokio::test]
async fn transcript_export_is_complete_and_never_replaces_a_file_on_failure() {
    use runtime::ExportFormat;
    use runtime::ExportOutcome;

    let server = FakeServer::start(fake_config()).await.expect("fake server");
    let server_id = ServerId::new();
    let handle = runtime::spawn(config(&server, server_id, None));
    let mut updates = handle.subscribe();
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 1
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(key.clone()))
        .await
        .expect("open session");
    let loaded = wait_for(&mut updates, |snapshot| snapshot.active.is_some()).await;
    let target = loaded
        .active
        .as_ref()
        .expect("active conversation")
        .target
        .clone();

    let directory = std::env::temp_dir().join(format!("sandcat-export-{}", ServerId::new()));
    std::fs::create_dir_all(&directory).expect("export directory");
    let markdown_path = directory.join("transcript.md");
    let outcome = handle
        .export_session(
            target.clone(),
            markdown_path.clone(),
            ExportFormat::Markdown,
            runtime::export::ReasoningInclusion::Omit,
        )
        .await
        .expect("export");
    assert_eq!(
        outcome,
        ExportOutcome::Exported {
            path: markdown_path.clone(),
            messages: 2
        }
    );
    let markdown = std::fs::read_to_string(&markdown_path).expect("markdown");
    assert!(markdown.contains("hello"));
    assert!(markdown.contains("answer"));
    assert!(markdown.contains("Shared session"));

    let json_path = directory.join("transcript.json");
    let outcome = handle
        .export_session(
            target.clone(),
            json_path.clone(),
            ExportFormat::CanonicalJson,
            runtime::export::ReasoningInclusion::Omit,
        )
        .await
        .expect("export json");
    assert!(matches!(
        outcome,
        ExportOutcome::Exported { messages: 2, .. }
    ));
    let value: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&json_path).expect("json")).expect("parse");
    assert_eq!(value["schema"], "sandcat.transcript.v2");
    let read = runtime::read_transcript(
        &std::fs::read_to_string(&json_path).expect("json"),
        backend_opencode::decode_legacy_row,
    )
    .expect("readable export");
    assert_eq!(read.records.len(), 2);
    assert_eq!(value["messages"].as_array().expect("messages").len(), 2);

    let preserved = directory.join("preserved.md");
    std::fs::write(&preserved, "old content").expect("old file");
    // The session is already open; make the next history page fail. The export
    // must leave the existing destination untouched and remove its temp file.
    server.state().lock().await.config.messages_failure = Some(500);
    let outcome = handle
        .export_session(
            target,
            preserved.clone(),
            ExportFormat::Markdown,
            runtime::export::ReasoningInclusion::Omit,
        )
        .await
        .expect("export request");
    assert!(matches!(outcome, ExportOutcome::Failed { .. }));
    assert_eq!(
        std::fs::read_to_string(&preserved).expect("preserved"),
        "old content"
    );
    let partials: Vec<_> = std::fs::read_dir(&directory)
        .expect("directory")
        .filter_map(Result::ok)
        .filter(|entry| entry.file_name().to_string_lossy().contains("partial"))
        .collect();
    assert!(
        partials.is_empty(),
        "a failed export leaves no partial file"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    server.shutdown();
    drop(std::fs::remove_dir_all(&directory));
}

#[tokio::test]
async fn child_sessions_are_lazy_loaded_by_parent_filter() {
    let child = json!({
        "id": "ses_child",
        "parentID": "ses_shared",
        "projectID": "prj_shared",
        "agent": "explore",
        "model": {"id": "model", "providerID": "provider"},
        "cost": 0.0,
        "tokens": {"input": 0, "output": 0, "reasoning": 0,
                   "cache": {"read": 0, "write": 0}},
        "time": {"created": 3.0, "updated": 4.0},
        "title": "Child agent",
        "location": {"directory": "/srv/repo"},
        "outcome": "succeeded"
    });
    let server = FakeServer::start(fake_config()).await.expect("fake server");
    let server_id = ServerId::new();
    let handle = runtime::spawn(config(&server, server_id, None));
    let mut updates = handle.subscribe();
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 1
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(key.clone()))
        .await
        .expect("open parent");
    wait_for(&mut updates, |snapshot| snapshot.active.is_some()).await;
    let state = server.state();
    state.lock().await.config.sessions.push(child);

    let target = handle.action_target(&key).expect("known parent");
    let stale = identity::OperationTarget::new(
        key.clone(),
        target.expected_binding(),
        identity::ConnectionEpoch::new(target.expected_connection().get().wrapping_add(1)),
    );
    assert!(matches!(
        handle
            .list_children_at(stale, harness_api::SessionFilter::default())
            .await
            .expect("stale request"),
        runtime::ChildrenOutcome::Unavailable { .. }
    ));
    let outcome = handle
        .list_children_at(target, harness_api::SessionFilter::default())
        .await
        .expect("list children");
    match outcome {
        runtime::ChildrenOutcome::Loaded { children } => {
            assert_eq!(children.len(), 1);
            assert_eq!(children[0].title, "Child agent");
            assert_eq!(
                children[0].parent.as_ref().map(identity::SessionId::as_str),
                Some("ses_shared")
            );
            assert_eq!(children[0].agent.as_deref(), Some("explore"));
            assert!(
                handle.action_target(&children[0].key).is_some(),
                "a discovered child must be selectable and addressable"
            );
        }
        runtime::ChildrenOutcome::Unavailable { reason } => {
            panic!("children unavailable: {reason}")
        }
    }

    let wrong_server = SessionKey::new(
        ServerId::new(),
        SessionId::try_new("ses_shared").expect("session id"),
    );
    assert!(matches!(
        handle
            .list_children(wrong_server, harness_api::SessionFilter::default())
            .await
            .expect("list children"),
        runtime::ChildrenOutcome::Unavailable { .. }
    ));

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    server.shutdown();
}

#[tokio::test]
async fn session_lifecycle_mutations_reconcile_against_the_server() {
    let server = FakeServer::start(fake_config()).await.expect("fake server");
    let server_id = ServerId::new();
    let handle = runtime::spawn(config(&server, server_id, None));
    let mut updates = handle.subscribe();
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 1
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(key.clone()))
        .await
        .expect("open");
    let loaded = wait_for(&mut updates, |snapshot| snapshot.active.is_some()).await;
    let target = loaded.active.as_ref().expect("active").target.clone();

    let outcome = handle
        .rename_session(target.clone(), "Renamed".into())
        .await
        .expect("rename");
    assert_eq!(outcome, runtime::SessionMutationOutcome::Succeeded);
    wait_for(&mut updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.key == key && summary.title == "Renamed")
    })
    .await;

    let outcome = handle
        .fork_session(target.clone(), None)
        .await
        .expect("fork");
    let forked = match outcome {
        runtime::SessionMutationOutcome::Forked { session } => session,
        other => panic!("unexpected fork outcome: {other:?}"),
    };
    assert_eq!(forked.session().as_str(), "ses_fork_2");
    wait_for(&mut updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.key == forked)
    })
    .await;

    let outcome = handle
        .archive_session(target.clone(), runtime::supervisor::ArchiveChange::Archive)
        .await
        .expect("archive");
    assert_eq!(outcome, runtime::SessionMutationOutcome::Succeeded);
    wait_for(&mut updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.key == key && summary.archived)
    })
    .await;

    let fork_target = OperationTarget::new(
        forked.clone(),
        handle
            .snapshot()
            .sessions
            .iter()
            .find(|summary| summary.key == forked)
            .expect("forked summary")
            .binding,
        target.expected_connection(),
    );
    let outcome = handle.delete_session(fork_target).await.expect("delete");
    assert_eq!(outcome, runtime::SessionMutationOutcome::Succeeded);
    wait_for(&mut updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .all(|summary| summary.key != forked)
    })
    .await;

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    server.shutdown();
}

#[tokio::test]
async fn a_move_from_an_idle_session_is_sent_immediately() {
    let mut fake = fake_config();
    fake.sessions[0]["time"] = json!({"created": 1.0, "updated": 2.0, "idle": 6.0});
    fake.running_sessions = Some(Vec::new());
    let server = FakeServer::start(fake).await.expect("fake server");
    let server_id = ServerId::new();
    let handle = runtime::spawn(config(&server, server_id, None));
    let mut updates = handle.subscribe();
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 1
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(key))
        .await
        .expect("open");
    let loaded = wait_for(&mut updates, |snapshot| snapshot.active.is_some()).await;
    let target = loaded.active.as_ref().expect("active").target.clone();
    let activity = loaded
        .sessions
        .iter()
        .find(|summary| summary.key == target.session().clone())
        .map(|summary| summary.activity.clone());
    assert_eq!(
        activity,
        Some(runtime::SessionActivity::Idle),
        "idle fixture"
    );

    let destination = identity::LocationKey::try_new("/srv/moved").expect("location");
    let outcome = handle
        .move_session(target, destination)
        .await
        .expect("move");
    assert_eq!(outcome, runtime::SessionMutationOutcome::Succeeded);
    let state = server.state();
    let state = state.lock().await;
    assert_eq!(state.session_moves, 1);
    assert_eq!(
        state.session_move_requests,
        vec![("/srv/moved".to_owned(), None)],
        "an idle session must move now, not queue at a boundary"
    );
    drop(state);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    server.shutdown();
}

#[tokio::test]
async fn a_move_from_a_working_session_is_queued_for_a_step_boundary() {
    let mut fake = fake_config();
    fake.sessions[0]["time"] = json!({"created": 1.0, "updated": 2.0, "busy": 6.0});
    let server = FakeServer::start(fake).await.expect("fake server");
    let server_id = ServerId::new();
    let handle = runtime::spawn(config(&server, server_id, None));
    let mut updates = handle.subscribe();
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot.sessions.iter().any(|summary| summary.busy)
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(key))
        .await
        .expect("open");
    let loaded = wait_for(&mut updates, |snapshot| snapshot.active.is_some()).await;
    let target = loaded.active.as_ref().expect("active").target.clone();

    let destination = identity::LocationKey::try_new("/srv/moved").expect("location");
    let outcome = handle
        .move_session(target, destination)
        .await
        .expect("move");
    assert_eq!(outcome, runtime::SessionMutationOutcome::Succeeded);
    let state = server.state();
    let state = state.lock().await;
    assert_eq!(
        state.session_move_requests,
        vec![("/srv/moved".to_owned(), Some("queue".to_owned()))],
        "a working session must get the move as a queued inbox item"
    );
    drop(state);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    server.shutdown();
}

#[tokio::test]
async fn a_move_from_a_stale_binding_is_refused_without_dispatch() {
    let server = FakeServer::start(fake_config()).await.expect("fake server");
    let server_id = ServerId::new();
    let handle = runtime::spawn(config(&server, server_id, None));
    let mut updates = handle.subscribe();
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 1
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(key))
        .await
        .expect("open");
    let loaded = wait_for(&mut updates, |snapshot| snapshot.active.is_some()).await;
    let active = loaded.active.as_ref().expect("active");
    let stale = OperationTarget::new(
        active.key.clone(),
        active
            .target
            .expected_binding()
            .checked_next()
            .expect("binding"),
        active.target.expected_connection(),
    );

    let destination = identity::LocationKey::try_new("/srv/moved").expect("location");
    let outcome = handle.move_session(stale, destination).await.expect("move");
    assert!(
        matches!(outcome, runtime::SessionMutationOutcome::Failed { .. }),
        "an old binding must fail closed: {outcome:?}"
    );
    assert_eq!(
        server.state().lock().await.session_moves,
        0,
        "a stale move target must not reach the wire"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    server.shutdown();
}

#[tokio::test]
async fn an_uncertain_move_is_reported_unknown_and_never_retried() {
    let mut fake = fake_config();
    fake.move_failure = Some(500);
    let server = FakeServer::start(fake).await.expect("fake server");
    let server_id = ServerId::new();
    let handle = runtime::spawn(config(&server, server_id, None));
    let mut updates = handle.subscribe();
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 1
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(key))
        .await
        .expect("open");
    let loaded = wait_for(&mut updates, |snapshot| snapshot.active.is_some()).await;
    let target = loaded.active.as_ref().expect("active").target.clone();

    let destination = identity::LocationKey::try_new("/srv/moved").expect("location");
    let outcome = handle
        .move_session(target, destination)
        .await
        .expect("move");
    assert!(
        matches!(outcome, runtime::SessionMutationOutcome::Unknown { .. }),
        "a server failure may have applied the move: {outcome:?}"
    );
    assert_eq!(
        server.state().lock().await.session_moves,
        1,
        "an uncertain move must be sent once, never retried"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    server.shutdown();
}

#[tokio::test]
async fn named_commands_and_background_tools_are_explicit_actions() {
    let server = FakeServer::start(fake_config()).await.expect("fake server");
    let server_id = ServerId::new();
    let handle = runtime::spawn(config(&server, server_id, None));
    let mut updates = handle.subscribe();
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 1
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(key))
        .await
        .expect("open");
    let loaded = wait_for(&mut updates, |snapshot| {
        snapshot.active.is_some() && !snapshot.commands.is_empty()
    })
    .await;
    assert_eq!(loaded.commands[0].name, "init");
    assert_eq!(
        loaded.commands[1].description.as_deref(),
        Some("Review changes")
    );
    let target = loaded.active.as_ref().expect("active").target.clone();

    let outcome = handle
        .background_tools(target.clone())
        .await
        .expect("background request");
    assert_eq!(outcome, Ok(()));

    let outcome = handle
        .run_command(
            target,
            "review".into(),
            "review the diff".into(),
            Vec::new(),
            Vec::new(),
            None,
        )
        .await
        .expect("run command");
    assert_eq!(outcome, runtime::CommandOutcome::Succeeded);
    let state = server.state();
    let locked = state.lock().await;
    assert_eq!(locked.command_runs.len(), 1);
    assert_eq!(locked.command_runs[0]["name"], "review");
    assert_eq!(locked.command_runs[0]["text"], "review the diff");
    drop(locked);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    server.shutdown();
}

#[tokio::test]
async fn replace_connection_advances_epoch_and_keeps_the_active_session() {
    let first = FakeServer::start(fake_config())
        .await
        .expect("first server");
    let mut second_settings = fake_config();
    second_settings.sessions[0]["title"] = json!("Shared session (generation B)");
    let second = FakeServer::start(second_settings)
        .await
        .expect("second server");
    let server_id = ServerId::new();
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&first, server_id, Some(key.clone())));
    let mut updates = handle.subscribe();
    let before = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot
                .active
                .as_ref()
                .is_some_and(|active| active.key == key)
    })
    .await;
    let before_epoch = before.epoch;
    let stale_target = before
        .active
        .as_ref()
        .expect("active session")
        .target
        .clone();

    let endpoint = ServerEndpoint::parse(&second.base_url(), TransportSecurity::AllowPlaintext)
        .expect("second endpoint");
    handle
        .replace_connection(runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                endpoint,
                Some(Credential::Basic {
                    username: "opencode".into(),
                    password: SecretString::new(PASSWORD),
                }),
                transport::ClientLimits::default(),
            ),
        })
        .await
        .expect("replace connection");

    let after = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot.epoch > before_epoch
            && snapshot
                .active
                .as_ref()
                .is_some_and(|active| active.key == key)
    })
    .await;
    assert_eq!(handle.server(), server_id, "stable server identity");
    assert_ne!(after.epoch, before_epoch, "epoch must advance");
    assert_eq!(
        after
            .active
            .as_ref()
            .expect("active session")
            .target
            .expected_connection(),
        after.epoch,
        "the reconciled target belongs to the new connection"
    );
    assert_ne!(
        stale_target.expected_connection(),
        after.epoch,
        "the pre-replacement target is stale"
    );
    assert!(
        after.sessions.iter().any(|session| session.key == key),
        "sessions are reconciled under the same server namespace"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    first.shutdown();
    second.shutdown();
}

#[tokio::test]
async fn an_admitted_steer_backgrounds_blocking_foreground_work_only_after_admission() {
    use harness_api::Delivery;

    let mut fake = fake_config();
    // The session is executing, and its transcript already contains a running
    // shell. A steer must move that work to the background after admission.
    fake.sessions[0]["time"] = json!({
        "created": 1.0,
        "updated": 2.0,
        "busy": 2.0
    });
    fake.messages
        .get_mut("ses_shared")
        .expect("seed messages")
        .push(json!({
            "id": "msg_shell_running",
            "type": "shell",
            "time": {"created": 3.0},
            "shellID": "sh_steer",
            "command": "cargo test",
            "status": "running",
            "output": {"output": "", "cursor": 0, "size": 0, "truncated": false}
        }));

    let server = FakeServer::start(fake).await.expect("fake server");
    let state = server.state();
    let server_id = ServerId::new();
    let handle = runtime::spawn(config(&server, server_id, None));
    let mut updates = handle.subscribe();
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );

    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 1
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(key))
        .await
        .expect("open session");
    let loaded = wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|active| {
            active.items.iter().any(|item| {
                item.kind == projection::ItemKind::Shell
                    && item.status == projection::ItemStatus::Running
            })
        })
    })
    .await;
    let target = loaded.active.as_ref().expect("active").target.clone();
    assert_eq!(state.lock().await.background_calls, 0);

    let outcome = handle
        .submit_prompt(
            target,
            PromptDraft {
                text: "steer now".into(),
                delivery: Some(Delivery::Steer),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("steer");
    assert!(outcome.is_accepted(), "{outcome:?}");
    assert_eq!(
        outcome
            .accepted_inbox()
            .map(|inbox| inbox.payload.text.as_str()),
        Some("steer now"),
        "the accepted outcome carries the server inbox record"
    );

    for _ in 0..50 {
        if state.lock().await.background_calls > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let state = state.lock().await;
    assert_eq!(state.background_calls, 1, "exactly one background call");
    assert!(
        !state.admitted_prompts.is_empty(),
        "background is called only after the steer was admitted"
    );
    drop(state);
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    server.shutdown();
}

#[tokio::test]
async fn an_unchanged_authoritative_refresh_does_not_wake_subscribers() {
    // An internal helper calling publish() must not allocate a snapshot or wake
    // the renderer when nothing externally visible changed.
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key)));
    let mut updates = handle.subscribe();

    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot.active.is_some()
            && !snapshot.sessions.is_empty()
            && !snapshot.models.is_empty()
            && !snapshot.agents.is_empty()
            && summary_reads(snapshot, "ses_shared")
                .is_some_and(|reads| reads.permissions != runtime::PendingReadStatus::Unread)
    })
    .await;
    // Consume any coalesced updates from the initial load.
    drop(updates.borrow_and_update());

    let lists_before = fake.state().lock().await.session_list_reads;
    for _ in 0..3 {
        handle
            .send(ServerCommand::refresh())
            .await
            .expect("refresh enqueued");
    }
    // Absence is only meaningful once the refreshes are known applied:
    // the fake saw a list request and the supervisor settled. The short
    // drain below then proves no publish followed that settled work.
    wait_for_fake(&fake, "refresh list read reached the fake", |state| {
        state.session_list_reads > lists_before
    })
    .await;
    wait::wait_settled(&handle, Duration::from_secs(10)).await;
    drop(updates.borrow_and_update());

    let changed = tokio::time::timeout(Duration::from_millis(400), updates.changed()).await;
    assert!(
        changed.is_err(),
        "an unchanged authoritative refresh must not publish a new snapshot"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn settled_requests_are_retired_in_one_connection_generation() {
    // Several distinct request kinds, all settling through their own oneshot.
    // Before centralized retirement, only history and delivered-message
    // completions removed their handle, so this count grew with every request.
    const ROUNDS: usize = 250;
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key)));
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let target = snapshot
        .active
        .as_ref()
        .expect("active conversation")
        .target
        .clone();

    for round in 0..ROUNDS {
        match round % 5 {
            0 => {
                let outcome = handle
                    .submit_prompt(
                        target.clone(),
                        PromptDraft {
                            text: format!("prompt {round}"),
                            ..PromptDraft::default()
                        },
                    )
                    .await
                    .expect("prompt command");
                assert!(
                    matches!(outcome, runtime::SubmissionOutcome::Accepted { .. }),
                    "round {round}: {outcome:?}"
                );
            }
            1 => {
                handle.load_inbox(target.clone()).await.expect("inbox read");
            }
            2 => {
                let outcome = handle
                    .switch_agent(target.clone(), "plan".into())
                    .await
                    .expect("switch command");
                assert!(outcome.is_ok(), "round {round}: {outcome:?}");
            }
            3 => {
                let outcome = handle
                    .run_command(
                        target.clone(),
                        "init".into(),
                        String::new(),
                        Vec::new(),
                        Vec::new(),
                        None,
                    )
                    .await
                    .expect("command run");
                assert!(outcome.is_succeeded(), "round {round}: {outcome:?}");
            }
            _ => {
                handle
                    .session_diff(target.clone(), None, None, None)
                    .await
                    .expect("diff read");
            }
        }
    }

    // A prompt's admission can trigger an authoritative inbox re-read, so
    // waiting for the counter to drain also covers follow-up work.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let stats = loop {
        let stats = handle.request_stats();
        if stats.in_flight == 0 {
            break stats;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "requests never settled: {stats:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    };

    assert_eq!(stats.in_flight, 0, "settled handles must be retired");
    assert!(
        stats.issued >= ROUNDS as u64,
        "every issued request must be counted: {stats:?}"
    );
    assert_eq!(
        stats.issued, stats.retired,
        "issued and retired must balance once settled: {stats:?}"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn shutdown_retires_in_flight_requests() {
    use fake_opencode::server::MessageGate;

    let mut settings = fake_config();
    settings.prompt_gate = Some(MessageGate::default());
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key)));
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let target = snapshot
        .active
        .as_ref()
        .expect("active conversation")
        .target
        .clone();

    let prompt = tokio::spawn({
        let handle = handle.clone();
        async move {
            handle
                .submit_prompt(
                    target,
                    PromptDraft {
                        text: "still in flight".into(),
                        ..PromptDraft::default()
                    },
                )
                .await
        }
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while fake.state().lock().await.admitted_prompts.is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the prompt never reached the server"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown enqueued");
    // The request was dispatched but its result was lost. The caller receives
    // an explicit unknown, never a fabricated rejection.
    let outcome = prompt.await.expect("prompt task");
    assert!(
        matches!(outcome, Ok(runtime::SubmissionOutcome::Unknown { .. })),
        "a stopped supervisor must classify dispatched work as unknown: {outcome:?}"
    );

    let stats = handle.request_stats();
    assert_eq!(stats.in_flight, 0, "shutdown must drain tracked requests");
    assert_eq!(
        stats.issued, stats.retired,
        "every issued task is accounted for"
    );
    fake.shutdown();
}

#[tokio::test]
async fn a_stale_named_command_is_refused_without_dispatch() {
    let server = FakeServer::start(fake_config()).await.expect("fake server");
    let server_id = ServerId::new();
    let handle = runtime::spawn(config(&server, server_id, None));
    let mut updates = handle.subscribe();
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 1
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(key))
        .await
        .expect("open");
    let loaded = wait_for(&mut updates, |snapshot| snapshot.active.is_some()).await;
    let active = loaded.active.as_ref().expect("active");
    let stale = OperationTarget::new(
        active.target.session().clone(),
        active.target.expected_binding(),
        ConnectionEpoch::new(active.target.expected_connection().get() + 1),
    );

    let outcome = handle
        .run_command(
            stale,
            "review".into(),
            "must not send".into(),
            Vec::new(),
            Vec::new(),
            None,
        )
        .await
        .expect("command");

    assert!(
        matches!(outcome, runtime::CommandOutcome::Stale { .. }),
        "a stale target is a local refusal, not a server rejection: {outcome:?}"
    );
    let state = server.state();
    let locked = state.lock().await;
    assert!(
        locked.command_runs.is_empty(),
        "a stale command must never reach the wire"
    );
    drop(locked);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    server.shutdown();
}

#[tokio::test]
async fn session_creation_does_not_select_the_new_session() {
    let server = FakeServer::start(fake_config()).await.expect("fake server");
    let server_id = ServerId::new();
    let handle = runtime::spawn(config(&server, server_id, None));
    let mut updates = handle.subscribe();
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 1
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(key.clone()))
        .await
        .expect("open");
    wait_for(&mut updates, |snapshot| snapshot.active.is_some()).await;

    let outcome = handle
        .create_session(
            identity::LocationKey::try_new("/srv/second-project").expect("location"),
            None,
            Some("Second".into()),
        )
        .await
        .expect("create");
    let created = match outcome {
        runtime::CreateSessionOutcome::Created { session } => session,
        other => panic!("unexpected creation outcome: {other:?}"),
    };

    let snapshot = handle.snapshot();
    assert_eq!(
        snapshot.active.as_ref().map(|active| active.key.clone()),
        Some(key),
        "creation must not change the visible conversation"
    );
    assert!(
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.key == created),
        "the new session must still join the catalog"
    );
    assert!(
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.key == created && summary.location == "/srv/second-project"),
        "the created summary keeps its own location"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    server.shutdown();
}

#[tokio::test]
async fn a_fork_from_a_stale_binding_is_refused_without_dispatch() {
    let server = FakeServer::start(fake_config()).await.expect("fake server");
    let server_id = ServerId::new();
    let handle = runtime::spawn(config(&server, server_id, None));
    let mut updates = handle.subscribe();
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 1
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(key))
        .await
        .expect("open");
    let loaded = wait_for(&mut updates, |snapshot| snapshot.active.is_some()).await;
    let active = loaded.active.as_ref().expect("active");
    let stale = OperationTarget::new(
        active.key.clone(),
        active
            .target
            .expected_binding()
            .checked_next()
            .expect("binding"),
        active.target.expected_connection(),
    );

    let outcome = handle.fork_session(stale, None).await.expect("fork");
    assert!(
        matches!(outcome, runtime::SessionMutationOutcome::Failed { .. }),
        "an old binding must fail closed: {outcome:?}"
    );
    assert_eq!(
        server.state().lock().await.config.sessions.len(),
        1,
        "a stale fork target must not reach the wire"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    server.shutdown();
}

async fn emit_event(fake: &FakeServer, id: &str, kind: &str, data: serde_json::Value) {
    fake.state()
        .emit(json!({
            "id": id,
            // Later than any connection event so ordering assertions compare
            // the emitted status with the list response, not the handshake.
            "created": 4_000_000_000_000.0,
            "type": kind,
            "data": data
        }))
        .await
        .expect("emit event");
}

#[tokio::test]
async fn unknown_event_burst_reports_once_and_keeps_processing_known_events() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let active = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(active)));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot.active.is_some()
            && summary_reads(snapshot, "ses_shared")
                .is_some_and(|reads| reads.permissions != runtime::PendingReadStatus::Unread)
    })
    .await;

    emit_event(
        &fake,
        "unknown_first",
        "future.event",
        json!({"secret": "private"}),
    )
    .await;
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.text.contains("future.event"))
    })
    .await;
    assert!(
        snapshot.last_error.is_none(),
        "a benign unknown event must not set last_error: {:?}",
        snapshot.last_error
    );
    assert!(!format!("{snapshot:?}").contains("private"));

    tokio::time::timeout(Duration::from_secs(10), async {
        while handle.request_stats().in_flight != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("first reconciliation settles");
    let first_reads = fake.state().lock().await.message_reads.len();

    for index in 0..20 {
        emit_event(
            &fake,
            &format!("unknown_{index}"),
            "future.event",
            json!({}),
        )
        .await;
    }
    emit_event(
        &fake,
        "after_unknown",
        "session.status",
        json!({"sessionID": "ses_second", "status": {"type": "busy"}}),
    )
    .await;
    wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_second"
                && summary.activity == runtime::SessionActivity::Busy
        })
    })
    .await;
    assert_eq!(
        fake.state().lock().await.message_reads.len(),
        first_reads,
        "subsequent unknown events must not schedule another history refresh"
    );
    let snapshot = handle.snapshot();
    assert_eq!(
        snapshot
            .diagnostics
            .iter()
            .filter(|diagnostic| diagnostic.text.contains("future.event"))
            .count(),
        1,
        "a second unknown event in the same epoch adds no duplicate diagnostic"
    );
    assert_eq!(
        snapshot.diagnostics[0].kind,
        runtime::DiagnosticKind::UnknownEvent
    );
    assert!(snapshot.last_error.is_none());

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn background_session_status_tracks_busy_retry_completion_and_idle() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let active = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(active)));
    let mut updates = handle.subscribe();
    // The active session's first pending read publishes its read status; let
    // it land so the idempotence check below sees only the duplicate event.
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot.active.is_some()
            && summary_reads(snapshot, "ses_shared")
                .is_some_and(|reads| reads.permissions != runtime::PendingReadStatus::Unread)
    })
    .await;

    emit_event(
        &fake,
        "evt_status_busy",
        "session.status",
        json!({
            "sessionID": "ses_second",
            "status": {"type": "busy"}
        }),
    )
    .await;
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_second"
                && summary.activity == runtime::SessionActivity::Busy
        })
    })
    .await;
    let second = snapshot
        .sessions
        .iter()
        .find(|summary| summary.key.session().as_str() == "ses_second")
        .expect("second summary");
    assert!(second.busy, "the compatibility projection follows activity");
    assert!(
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| { active.key.session().as_str() == "ses_shared" }),
        "the background session was never opened"
    );
    let busy_revision = snapshot.sessions_revision;

    // A duplicate event is idempotent: it must not wake subscribers again.
    emit_event(
        &fake,
        "evt_status_busy_duplicate",
        "session.status",
        json!({
            "sessionID": "ses_second",
            "status": {"type": "busy"}
        }),
    )
    .await;
    assert!(
        tokio::time::timeout(Duration::from_millis(300), updates.changed())
            .await
            .is_err(),
        "an identical duplicate status must not publish"
    );
    assert_eq!(handle.snapshot().sessions_revision, busy_revision);

    emit_event(
        &fake,
        "evt_status_retry",
        "session.status",
        json!({
            "sessionID": "ses_second",
            "status": {
                "type": "retry",
                "attempt": 2,
                "message": "provider overloaded",
                "next": 500
            }
        }),
    )
    .await;
    wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_second"
                && matches!(
                    summary.activity,
                    runtime::SessionActivity::Retry { attempt: 2, .. }
                )
        })
    })
    .await;

    emit_event(
        &fake,
        "evt_execution_failed",
        "session.execution.failed",
        json!({"sessionID": "ses_second"}),
    )
    .await;
    wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_second"
                && summary.activity == runtime::SessionActivity::Idle
                && summary.last_execution == Some(runtime::ExecutionResult::Failed)
        })
    })
    .await;

    emit_event(
        &fake,
        "evt_status_idle",
        "session.idle",
        json!({"sessionID": "ses_second"}),
    )
    .await;
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_second"
                && summary.activity == runtime::SessionActivity::Idle
        })
    })
    .await;
    let second = snapshot
        .sessions
        .iter()
        .find(|summary| summary.key.session().as_str() == "ses_second")
        .expect("second summary");
    assert_eq!(
        second.last_execution,
        Some(runtime::ExecutionResult::Failed)
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_late_session_list_cannot_roll_back_a_newer_status_event() {
    let mut settings = two_session_config();
    settings.request_delay = Some(Duration::from_millis(250));
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let active = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(active)));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    // Let the opening reads (history, catalogs, pending interactions) settle so
    // the next issued request belongs to the refresh.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while handle.request_stats().in_flight > 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "opening reads never settled"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let issued_before = handle.request_stats().issued;

    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh enqueued");
    // The list request is provably in flight before the status event is
    // produced, so the response is the older observation.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while handle.request_stats().issued == issued_before {
        assert!(
            tokio::time::Instant::now() < deadline,
            "refresh never started"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    emit_event(
        &fake,
        "evt_status_during_list",
        "session.status",
        json!({
            "sessionID": "ses_second",
            "status": {"type": "busy"}
        }),
    )
    .await;
    wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_second"
                && summary.activity == runtime::SessionActivity::Busy
        })
    })
    .await;

    // Wait for the delayed list response to settle, then confirm the newer
    // event survived it. The refreshed summaries carry no busy/idle timestamp,
    // so rolling back would produce `Unknown`.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while handle.request_stats().in_flight > 0 {
        assert!(tokio::time::Instant::now() < deadline, "list never settled");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    let snapshot = handle.snapshot();
    let second = snapshot
        .sessions
        .iter()
        .find(|summary| summary.key.session().as_str() == "ses_second")
        .expect("second summary");
    assert_eq!(
        second.activity,
        runtime::SessionActivity::Busy,
        "an older list response must not overwrite a newer status event"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn reconnect_replaces_cached_busy_with_authoritative_activity() {
    let first = FakeServer::start(fake_config())
        .await
        .expect("first server");
    let second = FakeServer::start(fake_config())
        .await
        .expect("second server");
    let server = ServerId::new();
    let active = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&first, server, Some(active)));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    emit_event(
        &first,
        "evt_status_busy",
        "session.status",
        json!({
            "sessionID": "ses_shared",
            "status": {"type": "busy"}
        }),
    )
    .await;
    wait_for(&mut updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.activity == runtime::SessionActivity::Busy)
    })
    .await;
    let before_epoch = handle.snapshot().epoch;

    handle
        .replace_connection(runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                ServerEndpoint::parse(&second.base_url(), TransportSecurity::AllowPlaintext)
                    .expect("second endpoint"),
                Some(Credential::Basic {
                    username: "opencode".into(),
                    password: SecretString::new(PASSWORD),
                }),
                transport::ClientLimits::default(),
            ),
        })
        .await
        .expect("replace connection");
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.epoch != before_epoch
            && snapshot.status == ConnectionStatus::Ready
            && snapshot.active.is_some()
    })
    .await;
    let summary = snapshot
        .sessions
        .iter()
        .find(|summary| summary.key == active_session_key(&snapshot))
        .or_else(|| snapshot.sessions.first())
        .expect("reconciled session");
    assert_eq!(
        summary.activity,
        runtime::SessionActivity::Unknown,
        "a cached busy observation is not proof after reconnect"
    );
    assert!(!summary.busy);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    first.shutdown();
    second.shutdown();
}

fn active_session_key(snapshot: &ServerSnapshot) -> SessionKey {
    snapshot
        .active
        .as_ref()
        .expect("active conversation")
        .key
        .clone()
}

#[tokio::test]
async fn simultaneous_statuses_on_two_servers_never_cross_contaminate() {
    let first = FakeServer::start(fake_config())
        .await
        .expect("first server");
    let second = FakeServer::start(fake_config())
        .await
        .expect("second server");
    let first_id = ServerId::new();
    let second_id = ServerId::new();
    let first_key = SessionKey::new(
        first_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let second_key = SessionKey::new(
        second_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let first_handle = runtime::spawn(config(&first, first_id, Some(first_key)));
    let second_handle = runtime::spawn(config(&second, second_id, Some(second_key)));
    let mut first_updates = first_handle.subscribe();
    let mut second_updates = second_handle.subscribe();
    wait_for(&mut first_updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    wait_for(&mut second_updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    emit_event(
        &first,
        "evt_first_busy",
        "session.status",
        json!({
            "sessionID": "ses_shared",
            "status": {"type": "busy"}
        }),
    )
    .await;
    emit_event(
        &second,
        "evt_second_retry",
        "session.status",
        json!({
            "sessionID": "ses_shared",
            "status": {
                "type": "retry",
                "attempt": 1,
                "message": "waiting",
                "next": 1000
            }
        }),
    )
    .await;

    wait_for(&mut first_updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.activity == runtime::SessionActivity::Busy)
    })
    .await;
    wait_for(&mut second_updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            matches!(
                summary.activity,
                runtime::SessionActivity::Retry { attempt: 1, .. }
            )
        })
    })
    .await;

    let first_snapshot = first_handle.snapshot();
    let second_snapshot = second_handle.snapshot();
    assert!(first_snapshot.sessions.iter().all(|summary| {
        summary.key.server() == first_id && summary.activity == runtime::SessionActivity::Busy
    }));
    assert!(second_snapshot.sessions.iter().all(|summary| {
        summary.key.server() == second_id
            && matches!(
                summary.activity,
                runtime::SessionActivity::Retry { attempt: 1, .. }
            )
    }));

    first_handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("first shutdown");
    second_handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("second shutdown");
    first.shutdown();
    second.shutdown();
}

#[tokio::test]
async fn moving_a_background_session_keeps_sibling_actions_valid() {
    let mut settings = two_session_config();
    settings.permissions.insert(
        "ses_shared".into(),
        vec![json!({
            "id": "per_shared",
            "sessionID": "ses_shared",
            "action": "bash",
            "resources": ["/srv/repo"],
            "metadata": null
        })],
    );
    settings.permissions.insert(
        "ses_second".into(),
        vec![json!({
            "id": "per_second",
            "sessionID": "ses_second",
            "action": "bash",
            "resources": ["/srv/repo"],
            "metadata": null
        })],
    );
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let active = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(active)));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    for (session, id) in [("ses_shared", "per_shared"), ("ses_second", "per_second")] {
        emit_event(
            &fake,
            &format!("evt_{id}"),
            "permission.asked",
            json!({
                "id": id,
                "sessionID": session,
                "action": "bash",
                "resources": ["/srv/repo"],
                "metadata": null
            }),
        )
        .await;
    }
    // The active session's authoritative pending list also carries
    // `per_shared`, so the move-triggered reload cannot hide it.
    let snapshot = wait_for(&mut updates, |snapshot| snapshot.permissions.len() == 2).await;
    let binding_before = snapshot
        .active
        .as_ref()
        .expect("active")
        .target
        .expected_binding();

    emit_event(
        &fake,
        "evt_move_second",
        "session.moved",
        json!({
            "sessionID": "ses_second",
            "projectID": "prj_moved",
            "location": {"directory": "/srv/moved"}
        }),
    )
    .await;
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_second" && summary.location == "/srv/moved"
        })
    })
    .await;

    assert_eq!(
        snapshot
            .active
            .as_ref()
            .expect("active")
            .target
            .expected_binding(),
        binding_before,
        "an unrelated move must not stale the active conversation"
    );
    let stale = |id: &str| {
        snapshot
            .permissions
            .iter()
            .find(|view| view.request.id.as_str() == id)
            .map(|view| view.stale)
            .expect("pending permission")
    };
    assert!(!stale("per_shared"), "the active session keeps valid input");
    assert!(stale("per_second"), "the moved session's action is stale");

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn moving_the_active_session_rebinds_it_before_another_mutation() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let active = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(active)));
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let old_target = snapshot.active.as_ref().expect("active").target.clone();

    emit_event(
        &fake,
        "evt_move_active",
        "session.moved",
        json!({
            "sessionID": "ses_shared",
            "projectID": "prj_moved",
            "location": {"directory": "/srv/moved"}
        }),
    )
    .await;
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_shared" && summary.location == "/srv/moved"
        }) && snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.target.expected_binding() != old_target.expected_binding())
    })
    .await;
    assert_eq!(
        snapshot.active.as_ref().expect("active").key,
        old_target.session().clone(),
        "a move preserves session identity"
    );

    let outcome = handle
        .submit_prompt(
            old_target,
            PromptDraft {
                text: "must be stale".into(),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("prompt command");
    assert!(
        matches!(outcome, runtime::SubmissionOutcome::NotAdmitted { .. }),
        "a target captured before the move must be refused: {outcome:?}"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bulk_reads_are_bounded_and_control_replies_do_not_wait_for_them() {
    use harness_api::PermissionReply;
    use interactions::PermissionKey;
    use runtime::InteractionReplyOutcome;

    // Many running shells plus a delayed server make the bulk pool the only
    // thing standing between the reply and its acknowledgement.
    let mut fake_config = FakeConfig::demo();
    fake_config.request_delay = Some(Duration::from_millis(40));
    let mut shells = Vec::new();
    for index in 0..24 {
        let shell_id = format!("sh_parallel_{index}");
        fake_config
            .shell_outputs
            .insert(shell_id.clone(), format!("line {index}\n"));
        shells.push(json!({
            "id": format!("msg_shell_{index}"),
            "type": "shell",
            "time": {"created": 10.0 + index as f64},
            "shellID": shell_id,
            "command": "cargo test",
            "status": "running",
            "output": {"output": format!("line {index}\n"), "cursor": 8, "size": 8, "truncated": false}
        }));
    }
    fake_config.messages.insert("ses_demo".into(), shells);
    fake_config.permissions.insert(
        "ses_demo".into(),
        vec![json!({
            "id": "perm_parallel", "sessionID": "ses_demo",
            "action": "shell", "resources": ["target/"],
            "save": ["once", "always"],
            "message": "Run the tests?"
        })],
    );

    let fake = FakeServer::start(fake_config).await.expect("fake server");
    let server_id = ServerId::new();
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_demo").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server_id, Some(key)));
    let mut updates = handle.subscribe();

    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot
                .active
                .as_ref()
                .is_some_and(|active| active.items.len() >= 24)
            && !snapshot.permissions.is_empty()
    })
    .await;

    // Shell polling is due immediately; the actor keeps issuing polls until the
    // budget is full, so at least one bulk request must be waiting.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let bounded = loop {
        let stats = handle.request_stats();
        if stats.waiting > 0 {
            break stats;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the bulk pool never saturated: {stats:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert!(
        bounded.active <= 8,
        "the bulk pool admitted more than its budget: {bounded:?}"
    );

    let view = updates
        .borrow()
        .permissions
        .first()
        .cloned()
        .expect("permission fixture");
    let permission = PermissionKey::new(view.target.session().clone(), view.request.id.clone());
    // The 3 s timeout is the responsiveness bound: a reply queued
    // behind the saturated bulk pool would trip it. No wall-clock
    // elapsed assert on top, which load alone could fail spuriously.
    let outcome = tokio::time::timeout(
        Duration::from_secs(3),
        handle.reply_permission(permission, view.target, PermissionReply::Once),
    )
    .await
    .expect("a control reply must not wait for the bulk queue")
    .expect("reply");
    assert_eq!(outcome, InteractionReplyOutcome::Settled);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delayed_reads_and_event_bursts_keep_two_servers_live_until_shutdown() {
    let mut first_config = FakeConfig::demo();
    first_config.request_delay = Some(Duration::from_millis(10));
    let mut second_config = FakeConfig::demo();
    second_config.request_delay = Some(Duration::from_millis(10));
    let first = FakeServer::start(first_config).await.expect("first server");
    let second = FakeServer::start(second_config)
        .await
        .expect("second server");
    let first_id = ServerId::new();
    let second_id = ServerId::new();
    let first_key = SessionKey::new(
        first_id,
        SessionId::try_new("ses_demo").expect("first session"),
    );
    let second_key = SessionKey::new(
        second_id,
        SessionId::try_new("ses_demo").expect("second session"),
    );
    let first_handle = runtime::spawn(config(&first, first_id, Some(first_key.clone())));
    let second_handle = runtime::spawn(config(&second, second_id, Some(second_key.clone())));
    let mut first_updates = first_handle.subscribe();
    let mut second_updates = second_handle.subscribe();

    wait_for(&mut first_updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    wait_for(&mut second_updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    // Interleave rapid events across both servers while their reads are
    // delayed, so neither actor can rely on idle time to catch up.
    for index in 0..200 {
        first
            .state()
            .emit(json!({
                "id": format!("evt_first_{index}"),
                "type": "session.text.delta",
                "data": {
                    "sessionID": "ses_demo",
                    "assistantMessageID": "msg_assistant_1",
                    "ordinal": 0,
                    "delta": "a"
                }
            }))
            .await
            .expect("first event");
        second
            .state()
            .emit(json!({
                "id": format!("evt_second_{index}"),
                "type": "session.text.delta",
                "data": {
                    "sessionID": "ses_demo",
                    "assistantMessageID": "msg_assistant_1",
                    "ordinal": 0,
                    "delta": "b"
                }
            }))
            .await
            .expect("second event");
    }

    // Both servers remain able to answer an ordinary operation.
    let first_target = first_updates
        .borrow()
        .active
        .as_ref()
        .expect("first active")
        .target
        .clone();
    let second_target = second_updates
        .borrow()
        .active
        .as_ref()
        .expect("second active")
        .target
        .clone();
    tokio::time::timeout(
        Duration::from_secs(5),
        first_handle.load_inbox(first_target),
    )
    .await
    .expect("first server stayed responsive")
    .expect("first inbox");
    tokio::time::timeout(
        Duration::from_secs(5),
        second_handle.load_inbox(second_target),
    )
    .await
    .expect("second server stayed responsive")
    .expect("second inbox");

    first_handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("first shutdown");
    second_handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("second shutdown");
    // Sending a shutdown only queues it. Wait for the supervisors to finish,
    // then check that they left nothing behind. An aborted request gives its
    // permit back when its task is dropped, a moment after it is retired.
    for handle in [&first_handle, &second_handle] {
        let retired = tokio::time::timeout(Duration::from_secs(5), async {
            let busy = |stats: runtime::RequestStats| {
                stats.in_flight != 0 || stats.active != 0 || stats.waiting != 0
            };
            while busy(handle.request_stats()) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        drop(retired.await);
        let stats = handle.request_stats();
        assert_eq!(stats.in_flight, 0, "shutdown retires every task: {stats:?}");
        assert_eq!(stats.active, 0, "no permit survives shutdown");
        assert_eq!(stats.waiting, 0, "no waiter survives shutdown");
    }
    first.shutdown();
    second.shutdown();
}

fn three_session_config() -> FakeConfig {
    let mut settings = two_session_config();
    settings.sessions.push(json!({
        "id": "ses_third",
        "projectID": "prj_shared",
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "cost": 0.0,
        "tokens": {
            "input": 0, "output": 0, "reasoning": 0,
            "cache": {"read": 0, "write": 0}
        },
        "time": {"created": 5.0, "updated": 6.0},
        "title": "Third session",
        "location": {"directory": "/srv/repo"},
        "outcome": "succeeded"
    }));
    settings.messages.insert(
        "ses_third".to_string(),
        vec![json!({
            "id": "msg_third",
            "type": "assistant",
            "time": {"created": 6.0},
            "agent": "build",
            "model": {"id": "model", "providerID": "provider"},
            "content": [{"type": "text", "text": "third answer"}]
        })],
    );
    settings
}

fn three_session_long_config() -> FakeConfig {
    let mut settings = three_session_config();
    let mut messages = Vec::with_capacity(502);
    for index in 0..251 {
        let created = (index * 2 + 3) as f64;
        messages.push(json!({
            "id": format!("msg_b_user_{index}"),
            "type": "user",
            "time": {"created": created},
            "text": format!("Question {index}: keep the second session long.")
        }));
        messages.push(json!({
            "id": format!("msg_b_assistant_{index}"),
            "type": "assistant",
            "time": {"created": created + 1.0},
            "agent": "build",
            "model": {"id": "model", "providerID": "provider"},
            "content": [{"type": "text", "text": format!("Answer {index}: second session row.")}]
        }));
    }
    settings.messages.insert("ses_second".to_string(), messages);
    settings
}

fn resource(snapshot: &runtime::ServerSnapshot, key: &SessionKey) -> runtime::SessionResource {
    snapshot
        .resources
        .iter()
        .find(|resource| &resource.key == key)
        .cloned()
        .expect("session resource")
}

#[tokio::test]
async fn per_session_ownership_survives_switching_and_reports_resident_state() {
    let mut fixture = three_session_long_config();
    fixture.running_sessions = Some(vec!["ses_second".into()]);
    let fake = FakeServer::start(fixture).await.expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let c = SessionKey::new(server, SessionId::try_new("ses_third").expect("session id"));
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut updates = handle.subscribe();

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot.active.is_some()
            && snapshot
                .resources
                .iter()
                .any(|resource| resource.key == a && resource.inbox == runtime::InboxState::Loaded)
    })
    .await;
    let first = resource(&snapshot, &a);
    assert_eq!(first.transcript, runtime::TranscriptState::Materialized);
    assert_eq!(first.readiness, runtime::SessionReadiness::Ready);
    let second = resource(&snapshot, &b);
    assert_eq!(second.transcript, runtime::TranscriptState::Summarized);
    assert_eq!(second.inbox, runtime::InboxState::NotLoaded);
    assert_eq!(second.queued, None);
    let third = resource(&snapshot, &c);
    assert_eq!(third.transcript, runtime::TranscriptState::Summarized);
    assert_eq!(third.inbox, runtime::InboxState::NotLoaded);
    assert_eq!(snapshot.resources.len(), 3);

    handle
        .send(ServerCommand::OpenSession(b.clone()))
        .await
        .expect("open second");
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.key == b)
            && snapshot.resources.iter().any(|resource| {
                resource.key == b
                    && resource.transcript == runtime::TranscriptState::Materialized
                    && resource.inbox == runtime::InboxState::Loaded
            })
    })
    .await;
    assert_eq!(
        resource(&snapshot, &a).transcript,
        runtime::TranscriptState::Resident,
        "the unselected transcript remains addressable by session key"
    );
    assert_eq!(
        resource(&snapshot, &b).transcript,
        runtime::TranscriptState::Materialized
    );
    let active = snapshot.active.as_ref().expect("B is displayed");
    assert_eq!(active.items.len(), 200, "B's tail page is bounded");
    assert!(active.older_available, "B can page older history");

    let image = handle
        .load_older(active.target.clone())
        .await
        .expect("B older page");
    assert_eq!(
        image,
        runtime::HistoryOutcome::Loaded {
            added: 200,
            more: true
        }
    );

    // A continues to report activity even though B is displayed.
    emit_event(
        &fake,
        "evt_a_busy_while_b",
        "session.status",
        json!({"sessionID": "ses_shared", "status": {"type": "busy"}}),
    )
    .await;
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.key == b)
            && snapshot.resources.iter().any(|resource| {
                resource.key == a
                    && resource.activity == runtime::SessionActivity::Busy
                    && resource.transcript == runtime::TranscriptState::Resident
            })
    })
    .await;
    assert_eq!(
        snapshot.active.as_ref().map(|active| &active.key),
        Some(&b),
        "A's status never changes the displayed conversation"
    );

    handle
        .send(ServerCommand::OpenSession(a.clone()))
        .await
        .expect("return to A");
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.key == a)
            && snapshot.resources.iter().any(|resource| {
                resource.key == a && resource.transcript == runtime::TranscriptState::Materialized
            })
    })
    .await;
    assert_eq!(
        resource(&snapshot, &b).transcript,
        runtime::TranscriptState::Resident
    );

    let previous_epoch = snapshot.epoch;
    handle
        .replace_connection(runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                ServerEndpoint::parse(&fake.base_url(), TransportSecurity::AllowPlaintext)
                    .expect("test endpoint"),
                Some(Credential::Basic {
                    username: "opencode".into(),
                    password: SecretString::new(PASSWORD),
                }),
                transport::ClientLimits::default(),
            ),
        })
        .await
        .expect("replace connection");
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot.epoch != previous_epoch
            && snapshot.active.is_some()
            && snapshot.resources.iter().any(|resource| {
                resource.key == a
                    && resource.inbox == runtime::InboxState::Loaded
                    && resource.transcript == runtime::TranscriptState::Materialized
            })
    })
    .await;
    assert_eq!(
        resource(&snapshot, &a).transcript,
        runtime::TranscriptState::Materialized
    );
    assert_eq!(
        resource(&snapshot, &b).transcript,
        runtime::TranscriptState::Resident,
        "B is fresh only after its own reconnect history read has completed"
    );
    assert!(resource(&snapshot, &b).history_error.is_none());

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn inbox_state_is_reused_deduplicated_and_invalidated_by_move_and_delete() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot.active.is_some()
            && snapshot
                .resources
                .iter()
                .any(|resource| resource.key == a && resource.inbox == runtime::InboxState::Loaded)
    })
    .await;
    let reads_before = fake
        .state()
        .lock()
        .await
        .inbox_reads
        .iter()
        .filter(|session| *session == "ses_shared")
        .count();
    let target = handle.action_target(&a).expect("A target");
    let first = handle.load_inbox(target.clone()).await.expect("inbox");
    assert!(matches!(first, runtime::InboxOutcome::Loaded { .. }));
    let second = handle.load_inbox(target).await.expect("inbox again");
    assert!(matches!(second, runtime::InboxOutcome::Loaded { .. }));
    let reads_after = fake
        .state()
        .lock()
        .await
        .inbox_reads
        .iter()
        .filter(|session| *session == "ses_shared")
        .count();
    assert_eq!(
        reads_after, reads_before,
        "an authoritative queue for the same generation is reused"
    );

    handle
        .send(ServerCommand::OpenSession(b.clone()))
        .await
        .expect("open B");
    wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.key == b)
            && snapshot
                .resources
                .iter()
                .any(|resource| resource.key == b && resource.inbox == runtime::InboxState::Loaded)
    })
    .await;

    // Moving an inactive session invalidates its retained queue without
    // reading it again.
    emit_event(
        &fake,
        "evt_move_a_inactive",
        "session.moved",
        json!({
            "sessionID": "ses_shared",
            "projectID": "prj_moved",
            "location": {"directory": "/srv/moved"}
        }),
    )
    .await;
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .resources
            .iter()
            .any(|resource| resource.key == a && resource.inbox == runtime::InboxState::Stale)
    })
    .await;
    assert_eq!(
        resource(&snapshot, &a).transcript,
        runtime::TranscriptState::Stale
    );

    let moved_target = handle.action_target(&a).expect("moved A target");
    let loaded = handle.load_inbox(moved_target).await.expect("moved inbox");
    assert!(matches!(loaded, runtime::InboxOutcome::Loaded { .. }));
    wait_for(&mut updates, |snapshot| {
        snapshot
            .resources
            .iter()
            .any(|resource| resource.key == a && resource.inbox == runtime::InboxState::Loaded)
    })
    .await;

    emit_event(
        &fake,
        "evt_delete_a_inactive",
        "session.deleted",
        json!({"sessionID": "ses_shared"}),
    )
    .await;
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.resources.iter().all(|resource| resource.key != a)
    })
    .await;
    assert!(
        snapshot.resources.iter().any(|resource| resource.key == b),
        "deleting A leaves B's record intact"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn history_page_in_flight_during_a_switch_updates_its_own_resident_session() {
    use fake_opencode::server::MessageGate;

    let fake = FakeServer::start(three_session_long_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let c = SessionKey::new(server, SessionId::try_new("ses_third").expect("session id"));
    let handle = runtime::spawn(config(&fake, server, Some(a)));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| snapshot.active.is_some()).await;
    handle
        .send(ServerCommand::OpenSession(b.clone()))
        .await
        .expect("open B");
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|active| {
            active.key == b && active.items.len() == 200 && active.older_available
        })
    })
    .await;
    let target = snapshot
        .active
        .as_ref()
        .expect("B conversation")
        .target
        .clone();

    let gate = {
        let state = fake.state();
        let mut locked = state.lock().await;
        let gate = MessageGate::default();
        locked.config.messages_gate = Some(gate.clone());
        gate
    };
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();

    let page = tokio::spawn({
        let handle = handle.clone();
        async move { handle.load_older(target).await }
    });
    entered.await;

    handle
        .send(ServerCommand::OpenSession(c.clone()))
        .await
        .expect("switch to C while B's page is in flight");
    gate.release.add_permits(2);
    drop(page.await);

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|active| {
            active.key == c
                && active
                    .items
                    .iter()
                    .any(|item| item.body.contains("third answer"))
        })
    })
    .await;
    let active = snapshot.active.as_ref().expect("C conversation");
    assert!(
        active
            .items
            .iter()
            .all(|item| !item.body.contains("second session row")),
        "B's in-flight older page must never attach to C"
    );
    assert_eq!(
        resource(&snapshot, &b).transcript,
        runtime::TranscriptState::Resident,
        "B's page arrival updates its keyed resident view without changing C"
    );
    handle
        .send(ServerCommand::OpenSession(b.clone()))
        .await
        .expect("return to B");
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|active| {
            active.key == b
                && active
                    .items
                    .iter()
                    .any(|item| item.body.contains("second session row"))
        })
    })
    .await;
    let active = snapshot.active.as_ref().expect("B conversation");
    assert_eq!(
        active.items.len(),
        400,
        "B's fetched older page is retained"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn urgent_control_settles_while_scenario_work_is_saturated() {
    use fake_opencode::server::MessageGate;
    use harness_api::FormAnswer;
    use harness_api::PermissionReply;
    use interactions::FormKey;
    use interactions::PermissionKey;
    use runtime::InteractionReplyOutcome;

    let mut settings = fake_config();
    settings.permissions.insert(
        "ses_shared".into(),
        vec![json!({
            "id": "perm_urgent",
            "sessionID": "ses_shared",
            "action": "shell",
            "resources": ["target/"],
            "save": ["once", "always"],
            "message": "Run the tests?"
        })],
    );
    settings.forms.insert(
        "ses_shared".into(),
        vec![json!({
            "id": "form_urgent",
            "sessionID": "ses_shared",
            "title": "Which scope?",
            "fields": [
                {"key": "note", "type": "string", "title": "Note", "required": true}
            ]
        })],
    );
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key)));
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot.active.is_some()
            && !snapshot.permissions.is_empty()
            && !snapshot.forms.is_empty()
    })
    .await;
    let target = snapshot
        .active
        .as_ref()
        .expect("active conversation")
        .target
        .clone();
    let permission = snapshot.permissions[0].clone();
    let form = snapshot.forms[0].clone();

    let gate = {
        let state = fake.state();
        let mut locked = state.lock().await;
        let gate = MessageGate::default();
        locked.config.prompt_gate = Some(gate.clone());
        gate
    };
    let mut prompts = Vec::new();
    for index in 0..runtime::SCENARIO_CONCURRENCY {
        let (completion, outcome) = tokio::sync::oneshot::channel();
        handle
            .send(ServerCommand::SendPrompt {
                target: target.clone(),
                draft: PromptDraft {
                    text: format!("held scenario {index}"),
                    ..PromptDraft::default()
                },
                completion,
            })
            .await
            .expect("scenario prompt command");
        prompts.push(outcome);
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let admitted = fake.state().lock().await.admitted_prompts.len();
        if admitted >= runtime::SCENARIO_CONCURRENCY {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "scenario prompts never filled the pool"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(
        handle.request_stats().scenario_active,
        runtime::SCENARIO_CONCURRENCY,
        "the scenario pool is saturated"
    );

    fake.state().lock().await.running = true;
    handle
        .send(ServerCommand::Interrupt {
            target: target.clone(),
        })
        .await
        .expect("interrupt command");
    // The deadline-bounded poll for the running flag clearing is the
    // responsiveness proof; a separate elapsed assert adds only a
    // load-sensitive clock check on top of it.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    while fake.state().lock().await.running {
        assert!(
            tokio::time::Instant::now() < deadline,
            "an interrupt waited behind held scenario work"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let reply = handle
        .reply_permission(
            PermissionKey::new(
                permission.target.session().clone(),
                permission.request.id.clone(),
            ),
            permission.target.clone(),
            PermissionReply::Once,
        )
        .await
        .expect("permission command");
    assert_eq!(
        reply,
        InteractionReplyOutcome::Settled,
        "a permission reply must not wait for scenario permits"
    );

    let mut answer = FormAnswer::new();
    answer.insert(
        "note".into(),
        harness_api::AnswerValue::Text("approved".into()),
    );
    let form_reply = handle
        .reply_form(
            FormKey::new(form.target.session().clone(), form.form.id.clone()),
            form.target.clone(),
            answer,
        )
        .await
        .expect("form command");
    assert_eq!(
        form_reply,
        InteractionReplyOutcome::Settled,
        "a form reply must not wait for scenario permits"
    );

    gate.release.add_permits(runtime::SCENARIO_CONCURRENCY);
    for outcome in prompts {
        let outcome = outcome.await.expect("held prompt settled");
        assert!(outcome.is_accepted(), "{outcome:?}");
    }

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_full_scenario_queue_refuses_locally_before_dispatch() {
    use fake_opencode::server::MessageGate;

    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key)));
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let target = snapshot
        .active
        .as_ref()
        .expect("active conversation")
        .target
        .clone();
    let gate = {
        let state = fake.state();
        let mut locked = state.lock().await;
        let gate = MessageGate::default();
        locked.config.prompt_gate = Some(gate.clone());
        gate
    };

    let accepted_slots = runtime::SCENARIO_CONCURRENCY + runtime::SCENARIO_PENDING_LIMIT;
    let mut outcomes = Vec::new();
    for index in 0..accepted_slots {
        let (completion, outcome) = tokio::sync::oneshot::channel();
        handle
            .send(ServerCommand::SendPrompt {
                target: target.clone(),
                draft: PromptDraft {
                    text: format!("queued scenario {index}"),
                    ..PromptDraft::default()
                },
                completion,
            })
            .await
            .expect("scenario prompt command");
        outcomes.push(outcome);
    }
    let (completion, overloaded) = tokio::sync::oneshot::channel();
    handle
        .send(ServerCommand::SendPrompt {
            target: target.clone(),
            draft: PromptDraft {
                text: "must not dispatch".into(),
                ..PromptDraft::default()
            },
            completion,
        })
        .await
        .expect("overload prompt command");
    let outcome = overloaded.await.expect("local overload settles");
    match &outcome {
        runtime::SubmissionOutcome::NotAdmitted { reason, .. } => {
            assert!(
                reason.contains("local control queue is full"),
                "local overload is explicit: {reason}"
            );
        }
        other => panic!("expected a local overload, got {other:?}"),
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while fake.state().lock().await.admitted_prompts.len() < runtime::SCENARIO_CONCURRENCY {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the permitted requests never reached the server"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(
        fake.state().lock().await.admitted_prompts.len(),
        runtime::SCENARIO_CONCURRENCY,
        "only the permitted requests reached the server"
    );
    assert_eq!(handle.request_stats().local_overloads, 1);

    gate.release.add_permits(accepted_slots);
    for outcome in outcomes {
        let outcome = outcome.await.expect("queued prompt settles after release");
        assert!(outcome.is_accepted(), "{outcome:?}");
    }

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn cancellation_before_dispatch_is_not_admission_and_after_dispatch_is_unknown() {
    use fake_opencode::server::MessageGate;

    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key)));
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let target = snapshot
        .active
        .as_ref()
        .expect("active conversation")
        .target
        .clone();
    let gate = {
        let state = fake.state();
        let mut locked = state.lock().await;
        let gate = MessageGate::default();
        locked.config.prompt_gate = Some(gate.clone());
        gate
    };

    let mut outcomes = Vec::new();
    for index in 0..runtime::SCENARIO_CONCURRENCY + 2 {
        let (completion, outcome) = tokio::sync::oneshot::channel();
        handle
            .send(ServerCommand::SendPrompt {
                target: target.clone(),
                draft: PromptDraft {
                    text: format!("cancel scenario {index}"),
                    ..PromptDraft::default()
                },
                completion,
            })
            .await
            .expect("prompt command");
        outcomes.push(outcome);
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let admitted = fake.state().lock().await.admitted_prompts.len();
        let waiting = handle.request_stats().scenario_waiting;
        if admitted == runtime::SCENARIO_CONCURRENCY && waiting >= 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "prompts never split into dispatched and queued"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    handle
        .replace_connection(runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                ServerEndpoint::parse(&fake.base_url(), TransportSecurity::AllowPlaintext)
                    .expect("test endpoint"),
                Some(Credential::Basic {
                    username: "opencode".into(),
                    password: SecretString::new(PASSWORD),
                }),
                transport::ClientLimits::default(),
            ),
        })
        .await
        .expect("replace connection");
    gate.release.add_permits(runtime::SCENARIO_CONCURRENCY + 2);

    let mut unknown = 0;
    let mut not_admitted = 0;
    for outcome in outcomes {
        match outcome.await.expect("cancelled prompt settles") {
            runtime::SubmissionOutcome::Unknown { .. } => unknown += 1,
            runtime::SubmissionOutcome::NotAdmitted { .. } => not_admitted += 1,
            other => panic!("unexpected cancelled outcome: {other:?}"),
        }
    }
    assert_eq!(
        unknown,
        runtime::SCENARIO_CONCURRENCY,
        "a dispatched request is indeterminate, never a false rejection"
    );
    assert_eq!(
        not_admitted, 2,
        "a locally queued request is provably not admitted"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn scenario_capacity_is_independent_per_server() {
    use fake_opencode::server::MessageGate;

    let first = FakeServer::start(fake_config())
        .await
        .expect("first server");
    let second = FakeServer::start(fake_config())
        .await
        .expect("second server");
    let first_id = ServerId::new();
    let second_id = ServerId::new();
    let first_key = SessionKey::new(
        first_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let second_key = SessionKey::new(
        second_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let first_handle = runtime::spawn(config(&first, first_id, Some(first_key)));
    let second_handle = runtime::spawn(config(&second, second_id, Some(second_key)));
    let mut first_updates = first_handle.subscribe();
    let mut second_updates = second_handle.subscribe();
    let first_snapshot = wait_for(&mut first_updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let second_snapshot = wait_for(&mut second_updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let first_target = first_snapshot
        .active
        .as_ref()
        .expect("first active")
        .target
        .clone();
    let second_target = second_snapshot
        .active
        .as_ref()
        .expect("second active")
        .target
        .clone();
    let gate = {
        let state = first.state();
        let mut locked = state.lock().await;
        let gate = MessageGate::default();
        locked.config.prompt_gate = Some(gate.clone());
        gate
    };
    let mut held = Vec::new();
    for index in 0..runtime::SCENARIO_CONCURRENCY {
        let (completion, outcome) = tokio::sync::oneshot::channel();
        first_handle
            .send(ServerCommand::SendPrompt {
                target: first_target.clone(),
                draft: PromptDraft {
                    text: format!("first held {index}"),
                    ..PromptDraft::default()
                },
                completion,
            })
            .await
            .expect("first prompt command");
        held.push(outcome);
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while first.state().lock().await.admitted_prompts.len() < runtime::SCENARIO_CONCURRENCY {
        assert!(
            tokio::time::Instant::now() < deadline,
            "first server never saturated"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let outcome = second_handle
        .submit_prompt(
            second_target,
            PromptDraft {
                text: "second server stays usable".into(),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("second prompt");
    assert!(
        outcome.is_accepted(),
        "another server's budget is independent: {outcome:?}"
    );

    gate.release.add_permits(runtime::SCENARIO_CONCURRENCY);
    for outcome in held {
        drop(outcome.await);
    }
    first_handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("first shutdown");
    second_handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("second shutdown");
    first.shutdown();
    second.shutdown();
}

/// Polls fake-server state until `predicate` holds. The fake records requests
/// as they arrive; there is no event to await, so this bounds the wait rather
/// than sleeping for an assumed duration.
async fn wait_for_fake(
    fake: &FakeServer,
    what: &str,
    predicate: impl Fn(&fake_opencode::server::StateData) -> bool,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if predicate(&*fake.state().lock().await) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for the fake server: {what}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn read_count(reads: &[String], session: &str) -> usize {
    reads.iter().filter(|read| read.as_str() == session).count()
}

async fn wait_for_history(
    view: &mut watch::Receiver<Arc<runtime::SessionViewSnapshot>>,
) -> Arc<runtime::SessionViewSnapshot> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let snapshot = view.borrow_and_update().clone();
            if snapshot.history_loaded {
                return snapshot;
            }
            view.changed()
                .await
                .expect("session subscription remains open");
        }
    })
    .await
    .expect("session history arrives")
}

#[tokio::test]
async fn an_unknown_admission_for_b_reconciles_only_b_while_a_is_displayed() {
    let mut settings = two_session_config();
    settings.drop_prompt_response = true;
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot.active.as_ref().is_some_and(|view| view.key == a)
    })
    .await;
    let mut b_view = handle
        .subscribe_session(b.clone())
        .await
        .expect("subscribe B");
    let b_target = wait_for_history(&mut b_view)
        .await
        .target
        .clone()
        .expect("B target");

    let (a_messages, a_inbox, b_messages, b_inbox) = {
        let state = fake.state();
        let state = state.lock().await;
        (
            read_count(&state.message_reads, "ses_shared"),
            read_count(&state.inbox_reads, "ses_shared"),
            read_count(&state.message_reads, "ses_second"),
            read_count(&state.inbox_reads, "ses_second"),
        )
    };
    let outcome = handle
        .submit_prompt(
            b_target.clone(),
            PromptDraft {
                text: "maybe admitted to B".into(),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("prompt command");
    assert!(
        matches!(outcome, runtime::SubmissionOutcome::Unknown { .. }),
        "a lost acknowledgement is unknown, not rejected: {outcome:?}"
    );
    wait_for_fake(&fake, "B's inbox and history are re-read", |state| {
        read_count(&state.inbox_reads, "ses_second") > b_inbox
            && read_count(&state.message_reads, "ses_second") > b_messages
    })
    .await;
    // A barrier: requests the completion spawned were issued before this
    // refresh, so once its read lands any stray read of A would have too.
    let barrier = read_count(&fake.state().lock().await.message_reads, "ses_second");
    let current = handle.action_target(&b).expect("B target");
    assert_eq!(
        handle
            .refresh_session(current)
            .await
            .expect("refresh reply"),
        runtime::HistoryRefreshOutcome::Scheduled
    );
    wait_for_fake(&fake, "barrier read of B", |state| {
        read_count(&state.message_reads, "ses_second") > barrier
    })
    .await;

    let state = fake.state();
    let state = state.lock().await;
    assert_eq!(state.admitted_prompts.len(), 1, "nothing was resent");
    assert_eq!(
        read_count(&state.message_reads, "ses_shared"),
        a_messages,
        "B's unknown admission must not reload the displayed A"
    );
    assert_eq!(
        read_count(&state.inbox_reads, "ses_shared"),
        a_inbox,
        "B's unknown admission must not re-list A's inbox"
    );
    drop(state);
    assert_eq!(
        handle.snapshot().active.as_ref().map(|view| &view.key),
        Some(&a)
    );
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn parallel_b_and_c_admissions_settle_to_their_own_sessions_in_reverse_order() {
    let mut settings = three_session_config();
    let b_gate = fake_opencode::server::MessageGate::default();
    let c_gate = fake_opencode::server::MessageGate::default();
    settings
        .session_prompt_gates
        .insert("ses_second".into(), b_gate.clone());
    settings
        .session_prompt_gates
        .insert("ses_third".into(), c_gate.clone());
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let c = SessionKey::new(server, SessionId::try_new("ses_third").expect("session id"));
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot.active.as_ref().is_some_and(|view| view.key == a)
            && snapshot.sessions.len() == 3
    })
    .await;
    let submit = |key: &SessionKey, text: &str| {
        let handle = handle.clone();
        let target = handle.action_target(key).expect("target");
        let draft = PromptDraft {
            text: text.into(),
            delivery: Some(harness_api::Delivery::Queue),
            ..PromptDraft::default()
        };
        tokio::spawn(async move { handle.submit_prompt(target, draft).await })
    };
    let b_submission = submit(&b, "for B");
    let c_submission = submit(&c, "for C");
    wait_for_fake(&fake, "both prompts are admitted and held", |state| {
        state.admitted_prompts.len() == 2
    })
    .await;

    c_gate.release.add_permits(1);
    let c_outcome = c_submission.await.expect("C task").expect("C command");
    assert!(
        !b_submission.is_finished(),
        "B is still held while C settles"
    );
    b_gate.release.add_permits(1);
    let b_outcome = b_submission.await.expect("B task").expect("B command");

    let c_inbox = c_outcome.accepted_inbox().expect("C accepted");
    let b_inbox = b_outcome.accepted_inbox().expect("B accepted");
    assert_eq!(c_inbox.session_id.as_str(), "ses_third");
    assert_eq!(c_inbox.payload.text, "for C");
    assert_eq!(b_inbox.session_id.as_str(), "ses_second");
    assert_eq!(b_inbox.payload.text, "for B");
    assert_eq!(fake.state().lock().await.admitted_prompts.len(), 2);
    assert_eq!(
        handle.snapshot().active.as_ref().map(|view| &view.key),
        Some(&a)
    );
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_steer_to_b_backgrounds_b_work_while_a_is_displayed() {
    use harness_api::Delivery;

    let mut settings = two_session_config();
    // B is busy with its shell: the server's running list must say so, since
    // an authoritative list that omits it would correctly mark it idle.
    settings.running_sessions = Some(vec!["ses_second".into()]);
    // B is executing a foreground shell; A is displayed and idle.
    settings.sessions[1]["time"] = json!({"created": 3.0, "updated": 4.0, "busy": 4.0});
    settings
        .messages
        .get_mut("ses_second")
        .expect("B messages")
        .push(json!({
            "id": "msg_b_shell",
            "type": "shell",
            "time": {"created": 5.0},
            "shellID": "sh_b",
            "command": "cargo test",
            "status": "running",
            "output": {"output": "", "cursor": 0, "size": 0, "truncated": false}
        }));
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot.active.as_ref().is_some_and(|view| view.key == a)
    })
    .await;
    let mut b_view = handle
        .subscribe_session(b.clone())
        .await
        .expect("subscribe B");
    let loaded = wait_for_history(&mut b_view).await;
    assert!(loaded.items.iter().any(|item| {
        item.kind == projection::ItemKind::Shell && item.status == projection::ItemStatus::Running
    }));
    let outcome = handle
        .submit_prompt(
            loaded.target.clone().expect("B target"),
            PromptDraft {
                text: "steer B".into(),
                delivery: Some(Delivery::Steer),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("steer");
    assert!(outcome.is_accepted(), "{outcome:?}");
    wait_for_fake(&fake, "B's work is backgrounded", |state| {
        !state.background_sessions.is_empty()
    })
    .await;
    assert_eq!(
        fake.state().lock().await.background_sessions,
        vec!["ses_second".to_string()],
        "exactly one background call, addressed to B"
    );
    assert_eq!(
        handle.snapshot().active.as_ref().map(|view| &view.key),
        Some(&a)
    );
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

fn summary_reads(snapshot: &ServerSnapshot, session: &str) -> Option<runtime::PendingReads> {
    snapshot
        .resources
        .iter()
        .find(|summary| summary.key.session().as_str() == session)
        .map(|summary| summary.pending_reads.clone())
}

fn pending_input_config() -> FakeConfig {
    let mut settings = three_session_config();
    settings.permissions.insert(
        "ses_second".into(),
        vec![json!({
            "id": "per_b",
            "sessionID": "ses_second",
            "action": "bash",
            "resources": ["/srv/repo"],
            "metadata": null
        })],
    );
    settings.forms.insert(
        "ses_third".into(),
        vec![json!({
            "id": "form_c",
            "sessionID": "ses_third",
            "title": "Which scope?",
            "fields": [
                {"key": "note", "type": "string", "title": "Note", "required": true}
            ]
        })],
    );
    // C's permission endpoint fails; its form endpoint still answers.
    settings
        .permissions_failures
        .insert("ses_third".into(), 500);
    settings
}

#[tokio::test]
async fn background_sessions_publish_their_own_pending_input_and_read_status() {
    use runtime::PendingReadStatus;

    let fake = FakeServer::start(pending_input_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let key = |id: &str| SessionKey::new(server, SessionId::try_new(id).expect("session id"));
    let (a, b, c) = (key("ses_shared"), key("ses_second"), key("ses_third"));
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot.active.as_ref().is_some_and(|view| view.key == a)
            && snapshot.sessions.len() == 3
    })
    .await;
    assert_eq!(
        summary_reads(&handle.snapshot(), "ses_second"),
        Some(runtime::PendingReads::default()),
        "a session never read is unread, not confirmed empty"
    );
    let _b_view = handle.subscribe_session(b.clone()).await.expect("B");
    let _c_view = handle.subscribe_session(c.clone()).await.expect("C");

    let snapshot = wait_for(&mut updates, |snapshot| {
        let settled = |id| {
            summary_reads(snapshot, id).is_some_and(|reads| {
                reads.permissions != PendingReadStatus::Unread
                    && reads.forms != PendingReadStatus::Unread
            })
        };
        settled("ses_second") && settled("ses_third")
    })
    .await;
    let b_summary = snapshot
        .resources
        .iter()
        .find(|summary| summary.key == b)
        .expect("B summary");
    assert_eq!(b_summary.pending_permissions, 1);
    assert_eq!(
        b_summary.pending_reads.permissions,
        PendingReadStatus::Confirmed
    );
    assert_eq!(b_summary.pending_reads.forms, PendingReadStatus::Confirmed);
    let c_summary = snapshot
        .resources
        .iter()
        .find(|summary| summary.key == c)
        .expect("C summary");
    assert_eq!(
        c_summary.pending_forms, 1,
        "C's forms survive its permission failure"
    );
    assert_eq!(c_summary.pending_reads.forms, PendingReadStatus::Confirmed);
    assert!(matches!(
        c_summary.pending_reads.permissions,
        PendingReadStatus::Failed {
            status: Some(500),
            ..
        }
    ));
    assert!(snapshot
        .permissions
        .iter()
        .any(|view| view.request.id.as_str() == "per_b" && view.target.session() == &b));
    assert!(snapshot
        .forms
        .iter()
        .any(|view| view.target.session() == &c));
    assert_eq!(
        handle.snapshot().active.as_ref().map(|view| &view.key),
        Some(&a)
    );
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_failed_permission_read_keeps_confirmed_requests_and_forms() {
    use runtime::PendingReadStatus;

    let mut settings = pending_input_config();
    settings.forms.insert(
        "ses_second".into(),
        vec![json!({
            "id": "form_b",
            "sessionID": "ses_second",
            "title": "B form",
            "fields": [
                {"key": "note", "type": "string", "title": "Note", "required": true}
            ]
        })],
    );
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let _b_view = handle.subscribe_session(b.clone()).await.expect("B");
    wait_for(&mut updates, |snapshot| {
        summary_reads(snapshot, "ses_second")
            .is_some_and(|reads| reads.permissions == PendingReadStatus::Confirmed)
    })
    .await;

    fake.state()
        .lock()
        .await
        .config
        .permissions_failures
        .insert("ses_second".into(), 503);
    let target = handle.action_target(&b).expect("B target");
    assert_eq!(
        handle.refresh_session(target).await.expect("refresh"),
        runtime::HistoryRefreshOutcome::Scheduled
    );
    let snapshot = wait_for(&mut updates, |snapshot| {
        summary_reads(snapshot, "ses_second")
            .is_some_and(|reads| matches!(reads.permissions, PendingReadStatus::Failed { .. }))
    })
    .await;
    let summary = snapshot
        .resources
        .iter()
        .find(|summary| summary.key == b)
        .expect("B summary");
    assert_eq!(
        summary.pending_permissions, 1,
        "a failed read is not authoritative empty"
    );
    assert_eq!(summary.pending_forms, 1, "forms are unaffected");
    assert_eq!(summary.pending_reads.forms, PendingReadStatus::Confirmed);
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

fn transcript_of(snapshot: &ServerSnapshot, session: &str) -> Option<runtime::TranscriptState> {
    snapshot
        .resources
        .iter()
        .find(|resource| resource.key.session().as_str() == session)
        .map(|resource| resource.transcript)
}

/// Subscribes to B, waits for its history, releases the reader and waits for
/// the supervisor to retire the lease. Returns the fake's B read count then.
async fn load_and_release_b(
    fake: &FakeServer,
    handle: &runtime::ServerHandle,
    updates: &mut watch::Receiver<Arc<ServerSnapshot>>,
    b: &SessionKey,
) -> usize {
    let mut view = handle.subscribe_session(b.clone()).await.expect("B");
    wait_for_history(&mut view).await;
    let reads = read_count(&fake.state().lock().await.message_reads, "ses_second");
    drop(view);
    wait_for(updates, |snapshot| {
        !matches!(
            transcript_of(snapshot, "ses_second"),
            Some(runtime::TranscriptState::Loading)
        ) && snapshot
            .resources
            .iter()
            .find(|resource| resource.key == *b)
            .is_some_and(|resource| resource.transcript != runtime::TranscriptState::Summarized)
    })
    .await;
    reads
}

#[tokio::test]
async fn a_configured_residency_budget_keeps_released_sessions_hot() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let reads = load_and_release_b(&fake, &handle, &mut updates, &b).await;
    // The release is applied and settled; a reap pass runs on the
    // actor's 250 ms tick and exposes no counter, so the proof shape
    // is settled work plus a short drain for one tick to fire. A reap
    // that wrongly evicted within budget would publish Released here.
    wait::wait_settled(&handle, Duration::from_secs(10)).await;
    drop(tokio::time::timeout(Duration::from_millis(600), updates.changed()).await);
    assert_eq!(
        transcript_of(&handle.snapshot(), "ses_second"),
        Some(runtime::TranscriptState::Resident),
        "within budget, a released view stays resident"
    );

    let view = handle.subscribe_session(b.clone()).await.expect("B again");
    let first = view.borrow().clone();
    assert!(
        first.history_loaded,
        "reacquiring a hot session serves its transcript in the first snapshot"
    );
    assert_eq!(
        read_count(&fake.state().lock().await.message_reads, "ses_second"),
        reads,
        "a hot reacquire does not re-read the first page"
    );
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_zero_residency_budget_evicts_released_sessions() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let mut settings = config(&fake, server, Some(a.clone()));
    settings.residency = runtime::ResidencyBudget {
        max_unleased_views: 0,
        max_unleased_bytes: 0,
    };
    let handle = runtime::spawn(settings);
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    load_and_release_b(&fake, &handle, &mut updates, &b).await;
    wait_for(&mut updates, |snapshot| {
        transcript_of(snapshot, "ses_second") == Some(runtime::TranscriptState::Released)
    })
    .await;
    let view = handle.subscribe_session(b.clone()).await.expect("B again");
    assert!(
        !view.borrow().history_loaded,
        "an evicted session is read again on reacquire"
    );
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_side_answer_does_not_admit_a_turn() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let target = snapshot
        .active
        .as_ref()
        .map(|active| active.target.clone())
        .expect("active conversation");

    let (sender, receiver) = tokio::sync::oneshot::channel();
    handle
        .send(ServerCommand::SideQuestion {
            target,
            question: "What is two plus two?".into(),
            completion: sender,
        })
        .await
        .expect("side question command");
    let outcome = receiver.await.expect("side question outcome");
    match outcome {
        runtime::SideQuestionOutcome::Answered { text, tokens, cost } => {
            assert_eq!(text, "side answer to What is two plus two?");
            assert_eq!(tokens.output, 5.0);
            assert_eq!(cost, Some(0.00125));
        }
        other => panic!("unexpected side question outcome: {other:?}"),
    }

    let state = fake.state();
    let locked = state.lock().await;
    assert_eq!(locked.generate_requests, 1);
    assert!(
        locked.admitted_prompts.is_empty(),
        "a side question must never admit a prompt"
    );
    drop(locked);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_job_cancel_settles_only_its_own_acknowledgement() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let target = snapshot
        .active
        .as_ref()
        .map(|active| active.target.clone())
        .expect("active conversation");

    let (sender, receiver) = tokio::sync::oneshot::channel();
    handle
        .send(ServerCommand::CancelJob {
            target,
            job_id: "job_1".into(),
            completion: sender,
        })
        .await
        .expect("cancel command");
    assert_eq!(
        receiver.await.expect("cancel outcome"),
        runtime::JobCancelOutcome::Accepted
    );
    assert_eq!(fake.state().lock().await.job_cancels, 1);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn job_cancel_for_a_captured_session_survives_navigation() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let b = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(a.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    let target = handle.action_target(&b).expect("B is in the catalog");
    handle
        .send(ServerCommand::OpenSession(b))
        .await
        .expect("open B");
    wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.key != a)
    })
    .await;
    handle
        .send(ServerCommand::OpenSession(a.clone()))
        .await
        .expect("return to A");
    wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.key == a)
    })
    .await;

    let (sender, receiver) = tokio::sync::oneshot::channel();
    handle
        .send(ServerCommand::CancelJob {
            target,
            job_id: "job_1".into(),
            completion: sender,
        })
        .await
        .expect("cancel command");
    assert_eq!(
        receiver.await.expect("cancel outcome"),
        runtime::JobCancelOutcome::Accepted
    );
    assert_eq!(fake.state().lock().await.job_cancels, 1);
    assert_eq!(
        handle.snapshot().active.as_ref().map(|active| &active.key),
        Some(&a)
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_job_cancel_in_flight_across_a_reconnect_is_unknown_and_not_resent() {
    let gate = fake_opencode::server::MessageGate::default();
    let mut settings = fake_config();
    settings.job_cancel_gate = Some(gate.clone());
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    let (sender, receiver) = tokio::sync::oneshot::channel();
    handle
        .send(ServerCommand::CancelJob {
            target: handle.action_target(&key).expect("target"),
            job_id: "job_1".into(),
            completion: sender,
        })
        .await
        .expect("cancel command");
    gate.entered.notified().await;
    handle
        .replace_connection(runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                ServerEndpoint::parse(&fake.base_url(), TransportSecurity::AllowPlaintext)
                    .expect("test endpoint"),
                Some(Credential::Basic {
                    username: "opencode".into(),
                    password: SecretString::new(PASSWORD),
                }),
                transport::ClientLimits::default(),
            ),
        })
        .await
        .expect("replace connection");

    let outcome = tokio::time::timeout(Duration::from_secs(10), receiver)
        .await
        .expect("the caller is settled without the server answering")
        .expect("settled once");
    assert!(
        matches!(
            outcome,
            runtime::JobCancelOutcome::Unknown { .. } | runtime::JobCancelOutcome::Stale { .. }
        ),
        "{outcome:?}"
    );
    gate.release.add_permits(1);
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
    })
    .await;
    assert_eq!(fake.state().lock().await.job_cancels, 1);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_view_receipt_names_one_idle_transition() {
    let mut settings = fake_config();
    settings.sessions[0]["time"]["idle"] = serde_json::json!(2500.0);
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(key.clone())));
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let summary = snapshot
        .sessions
        .iter()
        .find(|session| session.key == key)
        .expect("catalog summary");
    assert_eq!(summary.idle_ms, Some(2500.0));
    assert!(!summary.viewed);

    let target = snapshot
        .active
        .as_ref()
        .map(|active| active.target.clone())
        .expect("active conversation");
    let (sender, receiver) = tokio::sync::oneshot::channel();
    handle
        .send(ServerCommand::MarkViewed {
            target,
            idle: summary.idle_ms.expect("idle transition"),
            completion: sender,
        })
        .await
        .expect("view command");
    assert_eq!(
        receiver.await.expect("view outcome"),
        runtime::MarkViewedOutcome::Recorded
    );
    assert_eq!(fake.state().lock().await.last_view_idle, Some(2500.0));

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn undecodable_known_event_still_sets_last_error() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let active = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(active)));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    // A known kind with a payload that does not match the pinned schema is
    // a real failure, unlike an unknown kind: it stays on `last_error`.
    emit_event(
        &fake,
        "bad_delta",
        "session.text.delta",
        json!({"sessionID": "ses_shared", "assistantMessageID": "msg_assistant", "ordinal": 0}),
    )
    .await;
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .last_error
            .as_deref()
            .is_some_and(|error| error.starts_with("event decode failure"))
    })
    .await;
    assert!(snapshot.diagnostics.is_empty());

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn busy_event_publishes_busy_ms_and_idle_leaves_it() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let active = SessionKey::new(
        server,
        SessionId::try_new("ses_second").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(active.clone())));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot
                .sessions
                .iter()
                .any(|summary| summary.key == active)
    })
    .await;

    // A busy status event stamps the server-reported start.
    emit_event(
        &fake,
        "busy_start",
        "session.status",
        json!({"sessionID": "ses_second", "status": {"type": "busy"}}),
    )
    .await;
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.key == active && summary.busy_ms.is_some())
    })
    .await;
    let busy_ms = snapshot
        .sessions
        .iter()
        .find(|summary| summary.key == active)
        .expect("summary")
        .busy_ms
        .expect("busy_ms set");
    assert!(busy_ms <= snapshot.server_now_ms as f64);

    // An idle transition leaves the last reported busy instant in place.
    emit_event(
        &fake,
        "idle_end",
        "session.status",
        json!({"sessionID": "ses_second", "status": {"type": "idle"}}),
    )
    .await;
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.key == active && !summary.busy)
    })
    .await;
    assert_eq!(
        snapshot
            .sessions
            .iter()
            .find(|summary| summary.key == active)
            .expect("summary")
            .busy_ms,
        Some(busy_ms)
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn runtime_publishes_current_turn_usage() {
    let fake = FakeServer::start(two_session_config())
        .await
        .expect("fake server");
    let server = ServerId::new();
    let active = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, Some(active.clone())));
    let mut updates = handle.subscribe();
    let loaded = wait_for(&mut updates, |snapshot| snapshot.active.is_some()).await;
    assert!(
        loaded
            .active
            .as_ref()
            .expect("active")
            .usage
            .current_turn
            .is_none(),
        "no reported step usage in the loaded history"
    );

    // The server's next history tail reports the step's tokens; the idle
    // hint reconciles it and the usage revision republishes the turn.
    {
        let state = fake.state();
        let mut state = state.lock().await;
        let messages = state
            .config
            .messages
            .get_mut("ses_shared")
            .expect("history");
        messages[1]["tokens"] = json!({
            "input": 10, "output": 42, "reasoning": 3,
            "cache": {"read": 0, "write": 0}
        });
    }
    emit_event(
        &fake,
        "usage_idle",
        "session.idle",
        json!({"sessionID": "ses_shared"}),
    )
    .await;
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.usage.current_turn.is_some())
    })
    .await;
    let turn = snapshot
        .active
        .as_ref()
        .expect("active")
        .usage
        .current_turn
        .expect("turn");
    assert_eq!(turn.output_tokens, 42.0);
    assert_eq!(turn.reasoning_tokens, 3.0);
    assert_eq!(turn.steps, 1);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

/// A connector that always refuses to build a client, counting dials.
#[derive(Debug)]
struct FailingConnector {
    error: harness_api::BackendError,
    attempts: Arc<std::sync::atomic::AtomicUsize>,
}

impl harness_api::Connector for FailingConnector {
    fn connect(
        &self,
        _server: ServerId,
        _epoch: ConnectionEpoch,
    ) -> Result<Arc<dyn harness_api::Connection>, harness_api::BackendError> {
        self.attempts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(self.error.clone())
    }
}

fn failing_config(
    server: ServerId,
    error: harness_api::BackendError,
    attempts: Arc<std::sync::atomic::AtomicUsize>,
) -> SupervisorConfig {
    SupervisorConfig {
        server,
        connection: runtime::ConnectionSpec {
            connector: Arc::new(FailingConnector { error, attempts }),
        },
        initial_session: None,
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    }
}

#[tokio::test]
async fn a_refused_dial_names_the_socket_and_retries_with_backoff() {
    let socket = format!("/tmp/openclient-refused-{}.sock", identity::ServerId::new());
    let message =
        format!("could not dial amaretto socket {socket}: Connection refused (os error 111)");
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let handle = runtime::spawn(failing_config(
        ServerId::new(),
        harness_api::BackendError::new(harness_api::ErrorKind::Transport, message),
        Arc::clone(&attempts),
    ));
    let mut updates = handle.subscribe();

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Offline
            && snapshot
                .last_error
                .as_deref()
                .is_some_and(|error| error.contains(socket.as_str()))
    })
    .await;
    assert!(
        snapshot
            .last_error
            .as_deref()
            .is_some_and(|error| error.contains("Connection refused")),
        "the real dial error must reach the snapshot: {:?}",
        snapshot.last_error
    );

    // A refused dial is transient-shaped: reconnect-with-backoff
    // must dial again instead of parking forever.
    for _ in 0..100 {
        if attempts.load(std::sync::atomic::Ordering::SeqCst) >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        attempts.load(std::sync::atomic::Ordering::SeqCst) >= 2,
        "a refused dial must be retried"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn a_protocol_mismatch_is_terminal_and_never_redials() {
    let socket = format!(
        "/tmp/openclient-mismatch-{}.sock",
        identity::ServerId::new()
    );
    // Amaretto reclassifies a hello/protocol mismatch to
    // Incompatible before the supervisor ever sees it: redialling
    // the same handshake cannot change that answer, so it is the
    // one terminal connect failure.
    let message = format!("amaretto protocol 999 is not supported (socket: {socket})");
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let handle = runtime::spawn(failing_config(
        ServerId::new(),
        harness_api::BackendError::new(harness_api::ErrorKind::Incompatible, message),
        Arc::clone(&attempts),
    ));
    let mut updates = handle.subscribe();

    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Incompatible
    })
    .await;
    assert!(
        snapshot
            .last_error
            .as_deref()
            .is_some_and(|error| error.contains("999") && error.contains(socket.as_str())),
        "the daemon message and socket must reach the snapshot: {:?}",
        snapshot.last_error
    );

    // Incompatible is terminal by construction: the connect-failure
    // handler schedules a reconnect only for Offline, never for
    // Incompatible. Belt and braces: after the settled wait, drain for
    // a full reconnect backoff window (first retry would land 1-1.5 s
    // out: 500 ms base doubled once, plus up to 500 ms jitter), so even
    // a regression that scheduled a redial for Incompatible would dial
    // again inside the window and trip the attempts assert below.
    wait::wait_settled(&handle, Duration::from_secs(10)).await;
    drop(tokio::time::timeout(Duration::from_secs(2), updates.changed()).await);
    assert_eq!(
        attempts.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "a protocol mismatch must never be redialled"
    );
    assert_eq!(handle.snapshot().status, ConnectionStatus::Incompatible);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn a_decode_failure_redials_instead_of_parking() {
    // A server still booting can answer with a page this build
    // cannot decode (an HTML error page, for instance). That
    // answer changes once the server is up, so decode must stay
    // on the reconnect path, never park as terminal Incompatible.
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let handle = runtime::spawn(failing_config(
        ServerId::new(),
        harness_api::BackendError::decode("server answered outside the contract"),
        Arc::clone(&attempts),
    ));
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Offline
    })
    .await;
    assert_eq!(snapshot.status, ConnectionStatus::Offline);
    for _ in 0..100 {
        if attempts.load(std::sync::atomic::Ordering::SeqCst) >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        attempts.load(std::sync::atomic::Ordering::SeqCst) >= 2,
        "a decode failure must be retried"
    );
    // The redial may still be running, so let it settle. A supervisor parked
    // as Incompatible would never report Offline again.
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Offline
    })
    .await;
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
}

/// Opening a session reads its first history page once and applies it. The
/// detail subscription that precedes the selection must not be discarded by
/// the selection, and the open must not repeat the job list it already asked for.
#[tokio::test]
async fn opening_a_thread_reads_its_first_page_and_job_list_once() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let key = SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let handle = runtime::spawn(config(&fake, server, None));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 1
    })
    .await;

    let _view = handle
        .subscribe_session(key.clone())
        .await
        .expect("subscribe to the session");
    handle
        .send(ServerCommand::OpenSession(key.clone()))
        .await
        .expect("open the session");
    wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.key == key && !active.items.is_empty())
    })
    .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while handle.request_stats().in_flight != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("open settles");

    let state = fake.state();
    let state = state.lock().await;
    assert_eq!(
        read_count(&state.message_reads, "ses_shared"),
        1,
        "opening a thread must read its first page exactly once"
    );
    assert_eq!(
        read_count(&state.job_reads, "ses_shared"),
        1,
        "opening a thread must read its job list exactly once"
    );
}

/// A location the server answers 404 is queried once per connection, however
/// many session-list refreshes run. Re-asking it on every refresh made each
/// refresh pay the slow miss again.
#[tokio::test]
async fn a_dead_location_is_queried_once_per_connection() {
    let mut config_fake = fake_config();
    let mut dead = config_fake.sessions[0].clone();
    dead["id"] = json!("ses_dead");
    dead["location"] = json!({"directory": "/srv/gone"});
    config_fake.sessions.push(dead);
    config_fake.dead_locations.push("/srv/gone".into());
    let fake = FakeServer::start(config_fake).await.expect("fake server");
    let server = ServerId::new();
    let handle = runtime::spawn(config(&fake, server, None));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 2
    })
    .await;

    for _ in 0..3 {
        handle
            .send(ServerCommand::refresh())
            .await
            .expect("refresh the catalog");
        tokio::time::timeout(Duration::from_secs(10), async {
            while handle.request_stats().in_flight != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("refresh settles");
    }

    let state = fake.state();
    let state = state.lock().await;
    assert_eq!(
        read_count(&state.location_form_reads, "/srv/gone"),
        1,
        "a 404 location must not be re-queried on every refresh"
    );
    assert!(
        read_count(&state.location_form_reads, "/srv/repo") >= 1,
        "live locations are still swept"
    );
}
