//! Creation ownership, catalog freshness, transcript reorders and navigation.

use std::time::Duration;

use fake_opencode::server::MessageGate;
use fake_opencode::FakeServer;
use identity::LocationKey;
use runtime::CreateSessionOutcome;
use runtime::ServerCommand;
use serde_json::json;

use crate::fixtures::pair;
use crate::fixtures::single;
use crate::fixtures::SECOND;
use crate::fixtures::SHARED;
use crate::harness::connection_spec;
use crate::harness::wait_no_subscribers;
use crate::harness::Harness;
use crate::harness::ServerConfig;
use crate::harness::WAIT;

/// A creation acknowledged after the connection was replaced is reported to its
/// caller but never mutates the replacement catalog.
pub(crate) async fn reconnect_during_creation() {
    let mut harness = Harness::start(vec![ServerConfig::new(single(), SHARED)]).await;
    let server = harness.id(0);
    let selected = harness.key(0, SHARED);
    let captured_session = harness
        .client
        .capture_session_action(&selected)
        .expect("capture the original session");
    let stale_create = harness
        .client
        .prepare_create_session(
            server,
            LocationKey::try_new("/srv/stale").expect("location"),
            None,
            Some("prepared before replacement".into()),
        )
        .expect("prepare creation on the original connection");
    let gate = MessageGate::default();
    harness.state(0).lock().await.config.create_session_gate = Some(gate.clone());
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let in_flight = harness
        .client
        .prepare_create_session(
            server,
            LocationKey::try_new("/srv/created").expect("location"),
            None,
            Some("late".into()),
        )
        .expect("prepare original creation");
    let create = tokio::spawn(in_flight.dispatch());
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("creation reached the server");

    let mut replacement_config = pair("replacement");
    replacement_config.sessions.truncate(1);
    replacement_config.sessions[0]["location"] = json!({"directory": "/srv/new"});
    let replacement = FakeServer::start(replacement_config)
        .await
        .expect("replacement fake server");
    harness
        .handle(0)
        .replace_connection(connection_spec(&replacement))
        .await
        .expect("replace connection");
    harness
        .wait(0, |snapshot| {
            snapshot.status == runtime::ConnectionStatus::Ready
                && snapshot
                    .sessions
                    .iter()
                    .any(|summary| summary.title == "replacement shared")
        })
        .await;

    gate.release.add_permits(1);
    let late = match create
        .await
        .expect("create task")
        .result
        .expect("create command")
    {
        CreateSessionOutcome::Created { session } => session,
        other => panic!("the original caller must receive the historical result: {other:?}"),
    };
    assert_eq!(late.session().as_str(), "ses_created_2");

    let snapshot = harness.snapshot(0);
    assert!(
        !snapshot
            .sessions
            .iter()
            .any(|summary| summary.key.session().as_str() == "ses_created_2"),
        "a stale success must not insert into the replacement catalog"
    );
    assert_eq!(snapshot.sessions[0].title, "replacement shared");
    assert_eq!(snapshot.sessions[0].location, "/srv/new");
    assert_eq!(snapshot.sessions[0].key.server(), server);
    assert!(
        harness
            .client
            .prepare_captured_session_mutation(
                captured_session,
                client_core::SessionMutation::Delete,
            )
            .is_err(),
        "an old confirmation cannot authorize a replacement session"
    );
    let stale_result = stale_create
        .dispatch()
        .await
        .result
        .expect("dispatch result");
    assert!(
        matches!(stale_result, CreateSessionOutcome::Rejected { .. }),
        "a prepared action from the old connection must be rejected: {stale_result:?}"
    );
    assert_eq!(
        replacement.state().lock().await.config.sessions.len(),
        1,
        "a stale creation must not mutate the replacement server"
    );

    let _handles = harness.shutdown_registry().await;
    harness.shutdown_fakes().await;
    wait_no_subscribers(&replacement.state()).await;
    replacement.shutdown();
    assert!(
        harness.remove_database().await,
        "storage file was not released"
    );
}

/// A session move observed while an older list response is in flight survives
/// that response.
pub(crate) async fn session_move_during_list_refresh() {
    let mut harness = Harness::start(vec![ServerConfig::new(single(), SHARED)]).await;
    let key = harness.key(0, SHARED);
    let gate = MessageGate::default();
    harness.state(0).lock().await.config.sessions_gate = Some(gate.clone());
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let retired = harness.handle(0).request_stats().retired;
    harness
        .handle(0)
        .send(ServerCommand::refresh())
        .await
        .expect("refresh command");
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("refresh reached the list gate");

    harness
        .emit(
            0,
            "session.moved",
            json!({
                "sessionID": SHARED,
                "projectID": "prj_moved",
                "location": {"directory": "/srv/moved"}
            }),
        )
        .await;
    harness
        .wait(0, |snapshot| {
            snapshot
                .sessions
                .iter()
                .any(|summary| summary.key == key && summary.location == "/srv/moved")
        })
        .await;

    // The in-flight response still names the old location. Releasing it must not
    // roll the per-session binding back.
    gate.release.add_permits(1);
    wait_for_retired(&harness, retired + 1).await;
    let snapshot = harness.snapshot(0);
    let shared = snapshot
        .sessions
        .iter()
        .find(|summary| summary.key == key)
        .expect("the moved session remains listed");
    assert_eq!(shared.location, "/srv/moved");
    assert_eq!(shared.project_id.as_str(), "prj_moved");
    assert_eq!(
        harness
            .client
            .action_target(&key)
            .expect("moved target")
            .session(),
        &key,
        "the moved session still resolves an action target"
    );

    assert!(harness.shutdown().await, "storage file was not released");
}

/// A canonical reorder republishes the immutable item slice and advances the
/// transcript revision, even though identities and content are unchanged.
pub(crate) async fn transcript_reorder() {
    let mut harness = Harness::start(vec![ServerConfig::new(single(), SHARED)]).await;
    let key = harness.key(0, SHARED);
    let before = harness
        .wait(0, |snapshot| {
            snapshot
                .active
                .as_ref()
                .is_some_and(|active| active.items.len() == 2)
        })
        .await;
    let bodies = |snapshot: &runtime::ServerSnapshot| -> Vec<String> {
        snapshot
            .active
            .as_ref()
            .map(|active| active.items.iter().map(|item| item.body.clone()).collect())
            .unwrap_or_default()
    };
    assert_eq!(bodies(&before), ["hello", "single transcript answer"]);
    let mut transcript = presentation::TranscriptState::new();
    assert_ne!(
        transcript.apply(
            before.active.as_deref(),
            presentation::CallDetail::Grouped,
            &before.shell_outputs
        ),
        presentation::ListPlan::None
    );

    harness
        .state(0)
        .lock()
        .await
        .config
        .messages
        .get_mut(SHARED)
        .expect("messages")
        .reverse();
    harness
        .handle(0)
        .send(ServerCommand::OpenSession(key.clone()))
        .await
        .expect("reload the session");

    let after = harness
        .wait(0, |snapshot| {
            snapshot.active.as_ref().is_some_and(|active| {
                active
                    .items
                    .first()
                    .is_some_and(|item| item.body == "single transcript answer")
            })
        })
        .await;
    assert_eq!(bodies(&after), ["single transcript answer", "hello"]);
    assert!(
        after.transcript_revision > before.transcript_revision,
        "a reorder must advance the published transcript revision"
    );
    assert_ne!(
        transcript.apply(
            after.active.as_deref(),
            presentation::CallDetail::Grouped,
            &after.shell_outputs
        ),
        presentation::ListPlan::None,
        "the presentation sees the structural change"
    );
    assert!(transcript.rows_rebuilt_last() > 0);
    assert!(
        transcript.rows_rebuilt_last() >= 2,
        "both reordered rows are presented"
    );

    assert!(harness.shutdown().await, "storage file was not released");
}

/// A → B → A during creation leaves the original navigation intent invalid even
/// though the visible key looks unchanged. The creation itself still succeeds.
pub(crate) async fn navigation_intent_requires_the_same_route_generation() {
    let mut harness = Harness::start(vec![ServerConfig::new(pair("navigation"), SHARED)]).await;
    let server = harness.id(0);
    let first = harness.key(0, SHARED);
    let second = harness.key(0, SECOND);
    harness.select_key(&first);
    let prepared = harness
        .client
        .prepare_create_session(
            server,
            LocationKey::try_new("/srv/created").expect("location"),
            None,
            Some("during navigation".into()),
        )
        .expect("prepare create command");
    let intent = prepared.navigation_intent().clone();
    assert!(
        harness.client.navigation_eligible(&intent, server),
        "the untouched route still permits navigation"
    );

    let gate = MessageGate::default();
    harness.state(0).lock().await.config.create_session_gate = Some(gate.clone());
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let create =
        tokio::spawn(async move { prepared.dispatch().await.result.expect("create command") });
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("creation reached the server");

    harness.select_key(&second);
    harness.select_key(&first);
    gate.release.add_permits(1);
    let created = match create.await.expect("create task") {
        CreateSessionOutcome::Created { session } => session,
        other => panic!("creation must still succeed: {other:?}"),
    };
    assert!(
        !harness.client.navigation_eligible(&intent, server),
        "A -> B -> A must keep the old intent invalid"
    );
    harness
        .wait(0, |snapshot| {
            snapshot
                .sessions
                .iter()
                .any(|summary| summary.key == created)
        })
        .await;
    assert_eq!(
        harness.client.navigation().session(),
        Some(&first),
        "the old completion did not navigate away"
    );

    assert!(harness.shutdown().await, "storage file was not released");
}

async fn wait_for_retired(harness: &Harness, target: u64) {
    let deadline = tokio::time::Instant::now() + WAIT;
    while harness.handle(0).request_stats().retired < target {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the held list request was never retired"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}
