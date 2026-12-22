//! Integration tests for the shared client coordinator.
//!
//! These use the deterministic fake server and the real runtime supervisor:
//! `client-core` must resolve targets from the runtime's published catalog, not
//! from a test-local copy.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use client_core::ActionBlocked;
use client_core::ClientCoordinator;
use client_core::ComposerAction;
use client_core::ComposerContent;
use client_core::SessionSelection;
use fake_opencode::server::FakeConfig;
use fake_opencode::server::MessageGate;
use fake_opencode::FakeServer;
use harness_api::PromptDraft;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use runtime::ConnectionStatus;
use runtime::ServerCommand;
use runtime::ServerSnapshot;
use runtime::SupervisorConfig;
use serde_json::json;
use tokio::sync::watch;
use transport::ClientLimits;

fn session_json(name: &str, title: &str) -> serde_json::Value {
    json!({
        "id": name,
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
    })
}

fn fake_config() -> FakeConfig {
    let mut messages = HashMap::new();
    messages.insert(
        "ses_a".to_string(),
        vec![json!({
            "id": "msg_a",
            "type": "user",
            "time": {"created": 1.0},
            "text": "hello"
        })],
    );
    FakeConfig {
        sessions: vec![session_json("ses_a", "A"), session_json("ses_b", "B")],
        messages,
        ..FakeConfig::default()
    }
}

fn config(fake: &FakeServer, server: ServerId, initial: SessionKey) -> SupervisorConfig {
    SupervisorConfig {
        server,
        connection: runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                transport::ServerEndpoint::parse(
                    &fake.base_url(),
                    transport::TransportSecurity::AllowPlaintext,
                )
                .expect("endpoint"),
                None,
                ClientLimits::default(),
            ),
        },
        initial_session: Some(initial),
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    }
}

async fn wait_for(
    updates: &mut watch::Receiver<Arc<ServerSnapshot>>,
    predicate: impl Fn(&ServerSnapshot) -> bool,
) -> Arc<ServerSnapshot> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let snapshot = updates.borrow_and_update().clone();
        if predicate(&snapshot) {
            return snapshot;
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!remaining.is_zero(), "timed out waiting for a snapshot");
        tokio::time::timeout(remaining, updates.changed())
            .await
            .expect("snapshot arrived before the deadline")
            .expect("supervisor still running");
    }
}

fn prompt(text: &str) -> PromptDraft {
    PromptDraft {
        text: text.to_owned(),
        ..PromptDraft::default()
    }
}

#[tokio::test]
async fn actions_use_the_intended_session_and_settle_by_operation_identity() {
    let mut settings = fake_config();
    let gate = MessageGate::default();
    settings.prompt_gate = Some(gate.clone());
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(server, SessionId::try_new("ses_a").expect("session id"));
    let b = SessionKey::new(server, SessionId::try_new("ses_b").expect("session id"));
    let handle = runtime::spawn(config(&fake, server, a.clone()));
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready
            && snapshot.sessions.len() == 2
            && snapshot
                .active
                .as_ref()
                .is_some_and(|active| active.key == a)
    })
    .await;
    assert_eq!(snapshot.active.as_ref().expect("active").key, a);

    let mut client: ClientCoordinator<String> = ClientCoordinator::new();
    client.attach(handle.clone());
    client.select_server(server).expect("select server");
    client
        .select(SessionSelection::new(server, a.clone()).expect("selection"))
        .expect("select known session");

    // B is not the displayed conversation. The prepared target must still be B.
    let first = client
        .prepare_prompt(
            &b,
            ComposerAction::Send,
            "first".to_owned(),
            prompt("first"),
        )
        .expect("prepare first");
    assert_eq!(first.session(), &b);
    let first = first.dispatch();
    let second = client
        .prepare_prompt(
            &b,
            ComposerAction::Send,
            "second".to_owned(),
            prompt("second"),
        )
        .expect("prepare second");
    assert_eq!(second.target().session(), &b);
    let second = second.dispatch();
    assert_eq!(client.navigation().session(), Some(&a));

    let first_task = tokio::spawn(first);
    let second_task = tokio::spawn(second);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while fake.state().lock().await.admitted_prompts.len() < 2 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "both prompts never reached the fake server"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    gate.release.add_permits(2);
    let first_outcome = first_task.await.expect("first dispatch task");
    let second_outcome = second_task.await.expect("second dispatch task");

    // Settle the second completion first. It must not consume the first draft.
    let finished = match client.settle_prompt(second_outcome, Some(&a), ComposerContent::Empty) {
        client_core::PromptSettlement::Finished(finished) => finished,
        other => panic!("expected the second prompt to settle, got {other:?}"),
    };
    assert_eq!(finished.pending.session, b);
    assert_eq!(finished.pending.draft, "second");
    let finished = match client.settle_prompt(first_outcome, Some(&a), ComposerContent::Empty) {
        client_core::PromptSettlement::Finished(finished) => finished,
        other => panic!("expected the first prompt to settle, got {other:?}"),
    };
    assert_eq!(finished.pending.draft, "first");
    assert_eq!(client.drafts().pending_len(), 0);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

/// A history read that overlaps streamed text leaves the transcript marked for
/// another read. The turn is still running, so the user must be able to stop
/// it, add to it and change its settings; only a rewind names a place in the
/// transcript and waits.
#[tokio::test]
async fn a_transcript_read_overlapping_a_stream_blocks_only_transcript_actions() {
    let mut settings = fake_config();
    settings.messages.insert(
        "ses_a".to_string(),
        vec![json!({
            "id": "msg_a",
            "type": "assistant",
            "agent": "build",
            "model": {"id": "model", "providerID": "provider"},
            "time": {"created": 1.0},
            "content": [{"type": "text", "text": "answer"}]
        })],
    );
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(server, SessionId::try_new("ses_a").expect("session id"));
    let handle = runtime::spawn(config(&fake, server, a.clone()));
    let mut updates = handle.subscribe();
    let body = |snapshot: &ServerSnapshot, text: &str| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.items.iter().any(|item| item.body == text))
    };
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && body(snapshot, "answer")
    })
    .await;
    let target = snapshot.active.as_ref().expect("active").target.clone();
    let mut client: ClientCoordinator<String> = ClientCoordinator::new();
    client.attach(handle.clone());
    client.select_server(server).expect("select server");

    // The first read is held until newer text has streamed. The read that
    // follows it stays held, so the overlap lasts for the whole check.
    let gate = MessageGate::default();
    fake.state().lock().await.config.messages_gate = Some(gate.clone());
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    handle.refresh_session(target).await.expect("refresh");
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("the read reaches the gate");
    fake.state()
        .emit(json!({
            "id": "evt_delta", "created": 3.0, "type": "session.text.delta",
            "data": {
                "sessionID": "ses_a", "assistantMessageID": "msg_a",
                "ordinal": 0, "delta": " streamed"
            }
        }))
        .await
        .expect("emit delta");
    wait_for(&mut updates, |snapshot| body(snapshot, "answer streamed")).await;
    // A released gate stays open, so the follow-up read gets a gate of its own.
    let follow_up = MessageGate::default();
    fake.state().lock().await.config.messages_gate = Some(follow_up.clone());
    gate.release.add_permits(1);
    let overlapped = wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.requires_reconciliation)
    })
    .await;
    assert!(body(&overlapped, "answer streamed"), "newer text is kept");
    assert_eq!(
        overlapped.last_error, None,
        "an overlap is not a connection problem"
    );

    let prompt = client
        .prepare_prompt(&a, ComposerAction::Send, "more".to_owned(), prompt("more"))
        .expect("a prompt does not wait for the transcript");
    let outcome = prompt.dispatch().await;
    assert!(
        matches!(
            client.settle_prompt(outcome, Some(&a), ComposerContent::Empty),
            client_core::PromptSettlement::Finished(_)
        ),
        "the runtime admits the prompt"
    );
    assert_eq!(fake.state().lock().await.admitted_prompts.len(), 1);
    let interrupt = client
        .prepare_interrupt(&a)
        .expect("a running turn can always be stopped");
    interrupt.dispatch().await.result.expect("send interrupt");
    // Dispatch only hands the interrupt to the supervisor; wait for its arrival.
    tokio::time::timeout(Duration::from_secs(5), async {
        while fake.state().lock().await.interrupted_sessions != ["ses_a"] {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the interrupt reaches the server");
    client
        .capture_session_action(&a)
        .expect("settings and commands do not wait for the transcript");
    assert_eq!(
        client
            .prepare_history_revert(
                &a,
                identity::MessageId::try_new("msg_a").expect("message id")
            )
            .err(),
        Some(ActionBlocked::NeedsReconciliation(a.clone())),
        "a rewind waits for a complete transcript"
    );

    follow_up.release.add_permits(1);
    wait_for(&mut updates, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| !active.requires_reconciliation)
    })
    .await;

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn removing_a_server_refuses_actions_without_dispatching() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(server, SessionId::try_new("ses_a").expect("session id"));
    let handle = runtime::spawn(config(&fake, server, a.clone()));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    let mut client: ClientCoordinator<String> = ClientCoordinator::new();
    client.attach(handle.clone());
    client.select_server(server).expect("select server");
    client.detach(server);
    let Err(error) =
        client.prepare_prompt(&a, ComposerAction::Send, "lost".to_owned(), prompt("lost"))
    else {
        panic!("a detached server cannot prepare an action");
    };
    assert_eq!(error, ActionBlocked::ServerNotAttached(server));

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn replacing_a_supervisor_invalidates_the_selected_route_and_confirmation() {
    let previous = FakeServer::start(fake_config())
        .await
        .expect("old fake server");
    let replacement = FakeServer::start(fake_config())
        .await
        .expect("replacement fake server");
    let server = ServerId::new();
    let session = SessionKey::new(server, SessionId::try_new("ses_a").expect("session id"));
    let old_handle = runtime::spawn(config(&previous, server, session.clone()));
    let new_handle = runtime::spawn(config(&replacement, server, session.clone()));
    for handle in [&old_handle, &new_handle] {
        wait_for(&mut handle.subscribe(), |snapshot| {
            snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 2
        })
        .await;
    }
    assert_eq!(old_handle.snapshot().epoch, new_handle.snapshot().epoch);
    let mut client = ClientCoordinator::<String>::new();
    client.attach(old_handle.clone());
    client
        .select(SessionSelection::new(server, session.clone()).expect("route"))
        .expect("select old session");
    let revision = client.overview().revision();
    let capture = client
        .capture_session_action(&session)
        .expect("capture old session");

    client.attach(new_handle.clone());

    assert_eq!(client.navigation().server(), Some(server));
    assert!(client.navigation().session().is_none());
    assert!(client.overview().revision() > revision);
    assert!(matches!(
        client.prepare_captured_session_mutation(capture, client_core::SessionMutation::Delete,),
        Err(ActionBlocked::StaleRequest { .. })
    ));
    assert!(replacement.state().lock().await.config.sessions.len() == 2);

    for handle in [&old_handle, &new_handle] {
        handle
            .send(ServerCommand::Shutdown)
            .await
            .expect("shutdown");
    }
    previous.shutdown();
    replacement.shutdown();
}

#[tokio::test]
async fn identical_upstream_ids_on_two_servers_resolve_to_their_own_targets() {
    let first = FakeServer::start(fake_config())
        .await
        .expect("first server");
    let second = FakeServer::start(fake_config())
        .await
        .expect("second server");
    let first_id = ServerId::new();
    let second_id = ServerId::new();
    let first_key = SessionKey::new(first_id, SessionId::try_new("ses_a").expect("session id"));
    let second_key = SessionKey::new(second_id, SessionId::try_new("ses_a").expect("session id"));
    let first_handle = runtime::spawn(config(&first, first_id, first_key.clone()));
    let second_handle = runtime::spawn(config(&second, second_id, second_key.clone()));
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

    let mut client: ClientCoordinator<String> = ClientCoordinator::new();
    client.attach(first_handle.clone());
    client.attach(second_handle.clone());
    client.select_server(first_id).expect("select first");
    client
        .select(SessionSelection::new(first_id, first_key.clone()).expect("selection"))
        .expect("select known session");

    let prepared = client
        .prepare_prompt(
            &second_key,
            ComposerAction::Send,
            "second".to_owned(),
            prompt("second"),
        )
        .expect("prepare second");
    assert_eq!(prepared.target().session().server(), second_id);
    assert_eq!(prepared.target().session(), &second_key);
    assert_ne!(prepared.target().session(), &first_key);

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
async fn a_job_cancel_keeps_the_owning_session_and_classifies_its_ack() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(server, SessionId::try_new("ses_a").expect("session id"));
    let b = SessionKey::new(server, SessionId::try_new("ses_b").expect("session id"));
    let handle = runtime::spawn(config(&fake, server, a.clone()));
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    assert_eq!(snapshot.active.as_ref().expect("active").key, a);

    let mut client: ClientCoordinator<String> = ClientCoordinator::new();
    client.attach(handle.clone());
    client.select_server(server).expect("select server");
    client
        .select(SessionSelection::new(server, a.clone()).expect("selection"))
        .expect("select known session");

    // B is not displayed; the cancel must still be scoped to B.
    let cancel = client
        .prepare_job_cancel(&b, "job_1".into())
        .expect("prepare cancel for the non-displayed session");
    let outcome = cancel.dispatch().await;
    assert_eq!(outcome.kind, client_core::OperationKind::JobCancel);
    assert_eq!(outcome.session.as_ref(), Some(&b));
    assert_eq!(
        outcome.result.expect("cancel outcome"),
        runtime::JobCancelOutcome::Accepted
    );
    assert_eq!(client.navigation().session(), Some(&a));
    assert_eq!(fake.state().lock().await.job_cancels, 1);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn queue_and_revert_prepare_against_a_harness_that_offers_them() {
    // The fake OpenCode server is served by the real OpenCode backend,
    // which reports both the durable inbox and staged rewind; the
    // preparations must therefore succeed (the refused side, for a
    // harness reporting neither, is pinned by the unit gates on
    // `OperationKind::supported_by` and `LocalCommand::is_visible`,
    // and by the `"inbox_supported"` gate in `PreparedQueueMutation::new_gated`).
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(server, SessionId::try_new("ses_a").expect("session id"));
    let handle = runtime::spawn(config(&fake, server, a.clone()));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    let mut client: ClientCoordinator<String> = ClientCoordinator::new();
    client.attach(handle.clone());
    client.select_server(server).expect("select server");

    let queue = client
        .prepare_queue_mutation(
            &a,
            client_core::QueueMutation::Cancel {
                inbox_id: identity::MessageId::try_new("msg_a").expect("message id"),
            },
        )
        .expect("inbox harness prepares a queue mutation");
    assert_eq!(
        queue.dispatch().await.kind,
        client_core::OperationKind::QueueMutation
    );

    let boundary = identity::MessageId::try_new("msg_a").expect("message id");
    let model = backend_opencode::open_code_prompt_policy().rewind_model;
    let mut review = client_core::RewindReview::new(
        a.clone(),
        vec![client_core::Boundary {
            session: a.clone(),
            message: boundary.clone(),
            text: "first".into(),
            created_ms: 0,
        }],
    )
    .expect("boundary");
    let ticket = review.begin_preview().expect("ticket");
    review.finish_preview(&ticket, Ok(Vec::new()));
    // Both backend-staged models prepare through the same stage/commit
    // mechanism; they differ only in what commit does on the harness.
    // (Prepared here, not dispatched: the dispatch below exercises the
    // staged-files model this fake actually reports.)
    assert!(
        client
            .prepare_revert_stage(
                &review,
                boundary.clone(),
                harness_api::RewindModel::ForkCheckpoint
            )
            .is_some(),
        "a fork-checkpoint model must prepare its backend stage"
    );
    // A history-revert model has no backend stage to prepare.
    assert!(
        client
            .prepare_revert_stage(
                &review,
                boundary.clone(),
                harness_api::RewindModel::HistoryRevert
            )
            .is_none(),
        "a history-revert model staged a revert"
    );
    let stage = client
        .prepare_revert_stage(&review, boundary.clone(), model)
        .expect("still holds")
        .expect("staged-rewind harness prepares a stage");
    assert_eq!(
        stage.dispatch().await.kind,
        client_core::OperationKind::Revert
    );
    let clear = client
        .prepare_revert_clear(&a, model)
        .expect("staged-rewind harness prepares a clear");
    assert_eq!(
        clear.dispatch().await.kind,
        client_core::OperationKind::Revert
    );

    // The same preparations derived from the reported policy: the
    // snapshot carries OpenCode's values, so no caller-supplied model
    // is needed and nothing assumes them.
    assert_eq!(
        client.prompt_policy(&a),
        Some(backend_opencode::open_code_prompt_policy())
    );
    assert_eq!(
        client.rewind_model(&a),
        Some(harness_api::RewindModel::StagedFiles)
    );
    let derived = client
        .prepare_rewind(&review, boundary.clone())
        .expect("boundary still selected")
        .expect("reported staged model prepares a stage");
    assert!(
        matches!(derived, client_core::PreparedRewind::Staged(_)),
        "a staged-files harness must stage, not fork"
    );
    assert!(matches!(
        derived.dispatch().await,
        client_core::PreparedRewindOutcome::Staged(outcome)
            if outcome.kind == client_core::OperationKind::Revert
    ));
    let derived_clear = client
        .prepare_revert_clear_reported(&a)
        .expect("reported staged model prepares a clear");
    assert_eq!(
        derived_clear.dispatch().await.kind,
        client_core::OperationKind::Revert
    );
    // Mentions derive the OpenCode URI dialect from the same snapshot.
    let references = client
        .draft_references(
            &a,
            "read @src/a.rs#1-2 please",
            "/srv/repo",
            &std::collections::HashSet::new(),
        )
        .expect("opencode dialect builds references");
    assert_eq!(references.files.len(), 1);
    assert!(
        references.files[0].uri.contains("src/a.rs"),
        "unexpected uri: {}",
        references.files[0].uri
    );
    assert!(references.files[0].mention.is_some());

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_view_receipt_is_prepared_only_for_an_unseen_idle_transition() {
    let mut settings = fake_config();
    settings.sessions[0]["time"]["idle"] = json!(2500.0);
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let a = SessionKey::new(server, SessionId::try_new("ses_a").expect("session id"));
    let handle = runtime::spawn(config(&fake, server, a.clone()));
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let summary = snapshot
        .sessions
        .iter()
        .find(|session| session.key == a)
        .expect("catalog summary");
    assert_eq!(summary.idle_ms, Some(2500.0));

    let mut client: ClientCoordinator<String> = ClientCoordinator::new();
    client.attach(handle.clone());
    client.select_server(server).expect("select server");
    let candidate = client_core::ViewCandidate {
        session: a.clone(),
        idle_ms: summary.idle_ms,
        viewed: summary.viewed,
    };
    let view = client
        .prepare_mark_view(candidate.clone())
        .expect("prepare view");
    let outcome = view.dispatch().await;
    assert_eq!(outcome.kind, client_core::OperationKind::MarkViewed);
    assert_eq!(outcome.session.as_ref(), Some(&a));
    assert_eq!(
        outcome.result.expect("view outcome"),
        runtime::MarkViewedOutcome::Recorded
    );
    assert_eq!(fake.state().lock().await.last_view_idle, Some(2500.0));

    // The same transition can no longer be recorded after it was presented.
    let seen = client_core::ViewCandidate {
        viewed: true,
        ..candidate.clone()
    };
    match client.prepare_mark_view(seen) {
        Err(client_core::ViewBlocked::AlreadyViewed(session)) => assert_eq!(session, a),
        Err(other) => panic!("expected an already-viewed refusal, got {other:?}"),
        Ok(_) => panic!("a viewed transition was prepared again"),
    }
    let never_idle = client_core::ViewCandidate {
        idle_ms: None,
        ..candidate
    };
    match client.prepare_mark_view(never_idle) {
        Err(client_core::ViewBlocked::NoIdleTransition(session)) => assert_eq!(session, a),
        Err(other) => panic!("expected a missing-idle refusal, got {other:?}"),
        Ok(_) => panic!("a receipt without an idle transition was prepared"),
    }

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

/// A harness reporting the non-OpenCode values: plain-text mentions and
/// a fork-checkpoint rewind. Sessions, a plain fork (which a rewind
/// must never use), the backend rewind stage/commit and a conversation
/// revert are offered, and every call is recorded.
mod plain_fork {
    use harness_api::BackendInfo;
    use harness_api::Connection;
    use harness_api::Connector;
    use harness_api::EventSource;
    use harness_api::HistoryPage;
    use harness_api::HistoryQuery;
    use harness_api::HistoryRecord;
    use harness_api::ManagementBackend;
    use harness_api::NewSession;
    use harness_api::NextEvent;
    use harness_api::Pending;
    use harness_api::PromptDraft;
    use harness_api::PromptPolicy;
    use harness_api::RevertState;
    use harness_api::RewindBackend;
    use harness_api::SessionBackend;
    use harness_api::SessionFilter;
    use harness_api::SessionPage;
    use harness_api::SessionRecord;
    use identity::ConnectionEpoch;
    use identity::MessageId;
    use identity::MessageKey;
    use identity::OperationTarget;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;
    use std::sync::Arc;
    use std::sync::Mutex;

    pub(crate) type Forks = Arc<Mutex<Vec<Option<MessageId>>>>;
    /// Backend rewind calls, in order: `stage:<message>`, `commit`, `clear`.
    pub(crate) type Rewinds = Arc<Mutex<Vec<String>>>;
    /// Conversation reverts, in order: `history:<message>`.
    pub(crate) type Histories = Arc<Mutex<Vec<String>>>;

    #[derive(Debug)]
    pub(crate) struct PlainFork {
        pub forks: Forks,
        pub rewinds: Rewinds,
        pub histories: Histories,
    }

    struct ConnectionImpl {
        forks: Forks,
        rewinds: Rewinds,
        histories: Histories,
    }

    struct Silent;

    impl EventSource for Silent {
        fn next(&mut self) -> NextEvent<'_> {
            Box::pin(std::future::pending())
        }
    }

    fn ready<'a, T: Send + 'a>(value: Result<T, harness_api::BackendError>) -> Pending<'a, T> {
        Box::pin(async move { value })
    }

    fn record(id: &str) -> SessionRecord {
        SessionRecord {
            id: SessionId::try_new(id).expect("session id"),
            parent: None,
            project: identity::ProjectId::try_new("prj_plain").expect("project id"),
            agent: None,
            model: None,
            permission_policy: None,
            pending_agent: None,
            pending_model: None,
            cost: None,
            tokens: harness_api::Usage::default(),
            outcome: None,
            title: Some("plain".into()),
            directory: "/srv/repo".into(),
            revert: None,
            busy_ms: None,
            idle_ms: Some(1.0),
            updated_ms: 1.0,
            viewed: false,
            archived: false,
            status_detail: None,
        }
    }

    impl Connector for PlainFork {
        fn connect(
            &self,
            _server: ServerId,
            _epoch: ConnectionEpoch,
        ) -> Result<Arc<dyn Connection>, harness_api::BackendError> {
            Ok(Arc::new(ConnectionImpl {
                forks: Arc::clone(&self.forks),
                rewinds: Arc::clone(&self.rewinds),
                histories: Arc::clone(&self.histories),
            }))
        }
    }

    impl SessionBackend for ConnectionImpl {
        fn info(&self) -> Pending<'_, BackendInfo> {
            ready(Ok(BackendInfo {
                version: "plain-1".into(),
            }))
        }
        fn events(&self) -> Pending<'_, Box<dyn EventSource>> {
            ready(Ok(Box::new(Silent) as Box<dyn EventSource>))
        }
        fn list_sessions<'a>(&'a self, filter: &'a SessionFilter) -> Pending<'a, SessionPage> {
            ready(Ok(SessionPage {
                sessions: if filter.parent.is_none() {
                    vec![record("ses_plain")]
                } else {
                    Vec::new()
                },
                next: None,
            }))
        }
        fn session<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, SessionRecord> {
            ready(Ok(record("ses_plain")))
        }
        fn create_session<'a>(&'a self, _new: &'a NewSession) -> Pending<'a, SessionRecord> {
            ready(Err(harness_api::BackendError::unsupported(
                "creating sessions",
            )))
        }
        fn history<'a>(
            &'a self,
            _session: &'a SessionKey,
            _query: &'a HistoryQuery,
        ) -> Pending<'a, HistoryPage> {
            ready(Ok(HistoryPage {
                records: Vec::new(),
                next: None,
            }))
        }
        fn message<'a>(&'a self, _message: &'a MessageKey) -> Pending<'a, HistoryRecord> {
            ready(Err(harness_api::BackendError::unsupported(
                "reading one message",
            )))
        }
        fn send_prompt<'a>(
            &'a self,
            _target: &'a OperationTarget,
            _draft: &'a PromptDraft,
        ) -> Pending<'a, harness_api::InboxUser> {
            ready(Err(harness_api::BackendError::unsupported("prompts")))
        }
        fn interrupt<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, bool> {
            ready(Ok(false))
        }
    }

    impl Connection for ConnectionImpl {
        fn supports(&self, feature: harness_api::Feature) -> bool {
            matches!(
                feature,
                harness_api::Feature::Fork
                    | harness_api::Feature::Rewind
                    | harness_api::Feature::HistoryRevert
            )
        }

        fn prompt_policy(&self) -> PromptPolicy {
            PromptPolicy::default().with_rewind_model(harness_api::RewindModel::ForkCheckpoint)
        }

        fn management(&self) -> &dyn ManagementBackend {
            self
        }

        fn rewind(&self) -> &dyn RewindBackend {
            self
        }
    }

    /// The backend stage/commit split a fork-checkpoint harness drives
    /// its real rewind through: stage resolves and remembers the
    /// boundary (here, a checkpoint id), commit is where the fork and
    /// restore happen on the harness.
    impl RewindBackend for ConnectionImpl {
        fn stage<'a>(
            &'a self,
            _target: &'a OperationTarget,
            boundary: &'a MessageId,
        ) -> Pending<'a, RevertState> {
            self.rewinds
                .lock()
                .expect("rewinds")
                .push(format!("stage:{boundary}"));
            ready(Ok(RevertState {
                message_id: boundary.clone(),
                snapshot: Some("cp-1".into()),
                files: Vec::new(),
                files_mode: harness_api::RewindFiles::Restore,
            }))
        }

        fn commit<'a>(&'a self, _target: &'a OperationTarget) -> Pending<'a, Option<SessionId>> {
            self.rewinds.lock().expect("rewinds").push("commit".into());
            ready(Ok(None))
        }

        fn clear<'a>(&'a self, _target: &'a OperationTarget) -> Pending<'a, ()> {
            self.rewinds.lock().expect("rewinds").push("clear".into());
            ready(Ok(()))
        }
    }

    impl ManagementBackend for ConnectionImpl {
        fn fork_session<'a>(
            &'a self,
            _session: &'a SessionKey,
            before: Option<&'a MessageId>,
        ) -> Pending<'a, SessionRecord> {
            self.forks.lock().expect("forks").push(before.cloned());
            ready(Ok(record("ses_forked")))
        }

        fn revert_history<'a>(
            &'a self,
            _target: &'a OperationTarget,
            before: &'a MessageId,
        ) -> Pending<'a, ()> {
            self.histories
                .lock()
                .expect("histories")
                .push(format!("history:{before}"));
            ready(Ok(()))
        }
    }
}

#[tokio::test]
async fn a_plain_text_fork_checkpoint_harness_derives_its_own_dialects() {
    let forks = plain_fork::Forks::default();
    let rewinds = plain_fork::Rewinds::default();
    let server = ServerId::new();
    let a = SessionKey::new(server, SessionId::try_new("ses_plain").expect("session id"));
    let handle = runtime::spawn(SupervisorConfig {
        server,
        connection: runtime::ConnectionSpec {
            connector: Arc::new(plain_fork::PlainFork {
                forks: Arc::clone(&forks),
                rewinds: Arc::clone(&rewinds),
                histories: plain_fork::Histories::default(),
            }),
        },
        initial_session: Some(a.clone()),
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    });
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    assert_eq!(
        snapshot.mention_dialect(),
        harness_api::MentionDialect::PlainText
    );
    assert_eq!(
        snapshot.rewind_model(),
        harness_api::RewindModel::ForkCheckpoint
    );

    let mut client: ClientCoordinator<String> = ClientCoordinator::new();
    client.attach(handle.clone());
    client.select_server(server).expect("select server");

    // Mentions: the reported plain-text dialect builds no URI and no
    // span; the typed text is what the caller sends, unchanged.
    let policy = client.prompt_policy(&a).expect("reported policy");
    assert_eq!(
        policy.mention_dialect,
        harness_api::MentionDialect::PlainText
    );
    assert_eq!(policy.max_attachment_bytes, 0);
    let text = "ask @reviewer to read @src/a.rs#1-2";
    let references = client
        .draft_references(
            &a,
            text,
            "/srv/repo",
            &std::collections::HashSet::from(["reviewer".to_owned()]),
        )
        .expect("plain text extracts nothing");
    assert_eq!(
        references,
        client_core::file_reference::DraftReferences::default()
    );

    // Rewind: derived preparation stages through the backend mechanism
    // the fork-checkpoint harness actually implements, and only the
    // commit (where that harness forks and restores) rewrites anything.
    // A plain session fork is available on this harness and must not be
    // used: it would copy the conversation and restore no files.
    let boundary = identity::MessageId::try_new("msg_1").expect("message id");
    let mut review = client_core::RewindReview::new(
        a.clone(),
        vec![client_core::Boundary {
            session: a.clone(),
            message: boundary.clone(),
            text: "first".into(),
            created_ms: 0,
        }],
    )
    .expect("boundary");
    let ticket = review.begin_preview().expect("ticket");
    review.finish_preview(&ticket, Ok(Vec::new()));
    let prepared = client
        .prepare_rewind(&review, boundary.clone())
        .expect("boundary still selected")
        .expect("reported fork-checkpoint model prepares a rewind");
    assert!(
        matches!(prepared, client_core::PreparedRewind::Staged(_)),
        "a fork-checkpoint harness must stage through its backend, not plain-fork"
    );
    match prepared.dispatch().await {
        client_core::PreparedRewindOutcome::Staged(outcome) => {
            assert_eq!(outcome.kind, client_core::OperationKind::Revert);
            assert_eq!(outcome.session.as_ref(), Some(&a));
            assert_eq!(
                outcome.result.expect("stage outcome").command,
                runtime::CommandOutcome::Succeeded
            );
        }
        _ => panic!("expected the backend stage outcome, got a different path"),
    }
    assert_eq!(
        *rewinds.lock().expect("rewinds"),
        vec!["stage:msg_1".to_owned()],
        "staging resolved the boundary through the backend"
    );
    assert!(
        forks.lock().expect("forks").is_empty(),
        "staging must not plain-fork the session"
    );
    // Explicit options ride the preparation: a forced retry and a
    // conversation-only commit are carried, not rebuilt at dispatch.
    let forced = client
        .prepare_revert_commit_reported_with_options(
            &a,
            boundary.clone(),
            harness_api::RewindOptions::restoring(true),
        )
        .expect("reported fork-checkpoint model prepares a forced commit");
    assert_eq!(
        forced.options(),
        Some(harness_api::RewindOptions::restoring(true))
    );
    let conversation_only = client
        .prepare_revert_commit_reported_with_options(
            &a,
            boundary.clone(),
            harness_api::RewindOptions::conversation_only(),
        )
        .expect("reported fork-checkpoint model prepares a conversation-only commit");
    assert_eq!(
        conversation_only.options(),
        Some(harness_api::RewindOptions::conversation_only())
    );
    let commit = client
        .prepare_revert_commit_reported(&a, boundary.clone())
        .expect("reported fork-checkpoint model prepares its commit");
    assert_eq!(
        commit.options(),
        None,
        "a plain commit carries no override: the staged mode applies"
    );
    assert_eq!(
        commit
            .dispatch()
            .await
            .result
            .expect("commit outcome")
            .command,
        runtime::CommandOutcome::Succeeded
    );
    assert_eq!(
        *rewinds.lock().expect("rewinds"),
        vec!["stage:msg_1".to_owned(), "commit".to_owned()],
        "the commit is where this harness forks and restores"
    );
    assert!(
        forks.lock().expect("forks").is_empty(),
        "the rewind never used a plain session fork"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn a_confirmed_history_revert_never_runs_a_file_step() {
    let forks = plain_fork::Forks::default();
    let rewinds = plain_fork::Rewinds::default();
    let histories = plain_fork::Histories::default();
    let server = ServerId::new();
    let a = SessionKey::new(server, SessionId::try_new("ses_plain").expect("session id"));
    let handle = runtime::spawn(SupervisorConfig {
        server,
        connection: runtime::ConnectionSpec {
            connector: Arc::new(plain_fork::PlainFork {
                forks: Arc::clone(&forks),
                rewinds: Arc::clone(&rewinds),
                histories: Arc::clone(&histories),
            }),
        },
        initial_session: Some(a.clone()),
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    });
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let target = snapshot.active.as_ref().expect("active").target.clone();

    let mut client: ClientCoordinator<String> = ClientCoordinator::new();
    client.attach(handle.clone());
    client.select_server(server).expect("select server");

    // The pending revert holds the exact target it was asked on: an
    // unchanged target confirms, a replaced connection does not.
    let boundary = identity::MessageId::try_new("msg_1").expect("message id");
    let pending = client_core::PendingHistoryRevert::new(target.clone(), boundary.clone());
    let reconnected = identity::OperationTarget::new(
        target.session().clone(),
        target.expected_binding(),
        identity::ConnectionEpoch::new(target.expected_connection().get() + 1),
    );
    assert!(
        pending.clone().confirm(&reconnected).is_none(),
        "a reconnect voids the confirmation"
    );
    let (confirmed, before) = pending.confirm(&target).expect("unchanged target confirms");
    assert_eq!(confirmed, target);
    assert_eq!(before, boundary);

    // The confirmed conversation revert rides the dedicated operation,
    // not the staged file path.
    let prepared = client
        .prepare_history_revert(&a, before)
        .expect("history revert prepares");
    assert!(matches!(
        prepared,
        client_core::PreparedRewind::HistoryRevert(_)
    ));
    match prepared.dispatch().await {
        client_core::PreparedRewindOutcome::HistoryRevert(outcome) => {
            assert_eq!(outcome.kind, client_core::OperationKind::HistoryRevert);
            assert_eq!(outcome.session.as_ref(), Some(&a));
            assert_eq!(
                outcome.result,
                Ok(runtime::SessionMutationOutcome::Succeeded)
            );
        }
        _ => panic!("a history revert dispatched as a staged file rewind"),
    }
    assert_eq!(
        *histories.lock().expect("histories"),
        vec!["history:msg_1".to_owned()]
    );
    assert!(
        rewinds.lock().expect("rewinds").is_empty(),
        "a conversation revert ran a file step"
    );

    // The same harness still drives the staged file path explicitly:
    // stage, clear, stage, commit. None of it becomes a history revert.
    let mut review = client_core::RewindReview::new(
        a.clone(),
        vec![client_core::Boundary {
            session: a.clone(),
            message: boundary.clone(),
            text: "first".into(),
            created_ms: 0,
        }],
    )
    .expect("boundary");
    let ticket = review.begin_preview().expect("ticket");
    review.finish_preview(&ticket, Ok(Vec::new()));
    client
        .prepare_rewind(&review, boundary.clone())
        .expect("boundary still selected")
        .expect("reported model prepares a stage")
        .dispatch()
        .await;
    client
        .prepare_revert_clear_reported(&a)
        .expect("clear prepares")
        .dispatch()
        .await;
    client
        .prepare_rewind(&review, boundary.clone())
        .expect("boundary still selected")
        .expect("reported model prepares a stage")
        .dispatch()
        .await;
    client
        .prepare_revert_commit_reported(&a, boundary)
        .expect("commit prepares")
        .dispatch()
        .await;
    assert_eq!(
        *rewinds.lock().expect("rewinds"),
        vec![
            "stage:msg_1".to_owned(),
            "clear".to_owned(),
            "stage:msg_1".to_owned(),
            "commit".to_owned(),
        ],
        "every stage was explicitly cleared or committed"
    );
    assert_eq!(
        *histories.lock().expect("histories"),
        vec!["history:msg_1".to_owned()],
        "the file path never became a history revert"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
}
