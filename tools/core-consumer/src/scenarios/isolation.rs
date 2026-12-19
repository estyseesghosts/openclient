//! Cross-server identity, non-displayed session control and request ownership.

use std::sync::Arc;

use client_core::ClientCoordinator;
use client_core::OverviewFilter;
use client_core::OverviewFreshness;
use client_core::ServerLocality;
use client_core::SessionSelection;
use harness_api::Delivery;
use harness_api::FormAnswer;
use harness_api::ModelRef;
use harness_api::PermissionReply;
use serde_json::json;

use crate::fixtures::pair;
use crate::fixtures::three_sessions;
use crate::fixtures::SECOND;
use crate::fixtures::SHARED;
use crate::fixtures::THIRD;
use crate::harness::draft;
use crate::harness::is_busy;
use crate::harness::selection;
use crate::harness::wait_for_form;
use crate::harness::wait_for_inbox;
use crate::harness::wait_for_permission;
use crate::harness::Harness;
use crate::harness::ServerConfig;
use crate::harness::WAIT;

/// Two servers publish the same upstream session, project, model and permission
/// identifiers. Deltas, status and catalog changes never cross the boundary.
pub(crate) async fn pair_identity_and_event_isolation() {
    let mut harness = Harness::start(vec![
        ServerConfig::new(pair("first"), SHARED),
        ServerConfig::new(pair("second"), SHARED),
    ])
    .await;
    let first_id = harness.id(0);
    let second_id = harness.id(1);
    let first_key = harness.key(0, SHARED);
    let second_key = harness.key(1, SHARED);
    let first_second = harness.key(0, SECOND);

    let first_target = harness
        .snapshot(0)
        .active
        .as_ref()
        .expect("first active")
        .target
        .clone();
    let second_target = harness
        .snapshot(1)
        .active
        .as_ref()
        .expect("second active")
        .target
        .clone();
    assert_eq!(first_target.session().session().as_str(), SHARED);
    assert_eq!(second_target.session().session().as_str(), SHARED);
    assert_ne!(
        first_target, second_target,
        "identical upstream ids must still be qualified by server"
    );
    assert_ne!(
        harness.snapshot(0).sessions[0].title,
        harness.snapshot(1).sessions[0].title
    );
    assert!(SessionSelection::new(first_id, second_key.clone()).is_none());

    let first_revision = harness.snapshot(0).transcript_revision;
    let second_revision = harness.snapshot(1).transcript_revision;
    harness
        .emit(
            0,
            "session.text.delta",
            json!({
                "sessionID": SHARED,
                "assistantMessageID": "msg_assistant",
                "ordinal": 0,
                "delta": " streamed by first"
            }),
        )
        .await;
    // A late catalog publication also advances the transcript revision, so
    // wait for the delta itself rather than for any newer revision.
    let first_after_delta = harness
        .wait(0, |snapshot| {
            snapshot.active.as_ref().is_some_and(|active| {
                active
                    .items
                    .iter()
                    .any(|item| item.body.contains("streamed by first"))
            })
        })
        .await;
    assert!(first_after_delta.transcript_revision > first_revision);
    assert_eq!(
        harness.snapshot(1).transcript_revision,
        second_revision,
        "the first server's delta republished the second server"
    );

    harness
        .emit(
            0,
            "session.status",
            json!({"sessionID": SECOND, "status": {"type": "busy"}}),
        )
        .await;
    harness
        .wait(0, |snapshot| is_busy(snapshot, &first_second))
        .await;
    assert!(
        !is_busy(&harness.snapshot(1), &harness.key(1, SECOND)),
        "a status event leaked to the other server"
    );

    harness
        .client
        .set_server_locality(first_id, ServerLocality::Local)
        .expect("classify the first attached server");
    harness
        .client
        .set_server_locality(second_id, ServerLocality::Local)
        .expect("classify the second attached server");
    assert_eq!(
        harness.client.overview().projects().count(),
        2,
        "qualification keeps equal upstream project ids separate"
    );
    assert_eq!(
        harness
            .client
            .overview()
            .filtered(OverviewFilter::All)
            .count(),
        4
    );
    assert!(harness.client.overview().session(&first_key).is_some());
    assert!(harness.client.overview().session(&second_key).is_some());

    let snapshot = harness.snapshot(0);
    let mut transcript = presentation::TranscriptState::new();
    let plan = transcript.apply(
        snapshot.active.as_deref(),
        presentation::CallDetail::Grouped,
        &snapshot.shell_outputs,
    );
    assert_ne!(plan, presentation::ListPlan::None);
    assert!(transcript.rows_rebuilt_last() > 0);
    assert!(transcript.row(0).is_some());

    let other = ModelRef {
        id: "other".into(),
        provider_id: "provider".into(),
        variant: None,
    };
    let prepared = harness
        .client
        .prepare_switch_model(&first_key, other.clone())
        .expect("prepare model switch");
    assert_eq!(
        prepared.dispatch().await.result.expect("model command"),
        Ok(())
    );
    harness
        .wait(0, |snapshot| {
            snapshot
                .sessions
                .iter()
                .any(|summary| summary.key == first_key && summary.model.as_ref() == Some(&other))
        })
        .await;
    assert_eq!(
        harness
            .snapshot(1)
            .sessions
            .iter()
            .find(|summary| summary.key == second_key)
            .expect("second session")
            .model,
        Some(ModelRef {
            id: "model".into(),
            provider_id: "provider".into(),
            variant: None,
        }),
        "the model switch leaked to the other server"
    );

    let prepared = harness
        .client
        .prepare_switch_agent(&first_key, "plan".into())
        .expect("prepare agent switch");
    assert_eq!(
        prepared.dispatch().await.result.expect("agent command"),
        Ok(())
    );
    harness
        .wait(0, |snapshot| {
            snapshot
                .sessions
                .iter()
                .any(|summary| summary.key == first_key && summary.agent.as_deref() == Some("plan"))
        })
        .await;

    assert!(harness.shutdown().await, "storage file was not released");
}

/// A rejected credential keeps the cached rows visible but marks them stale,
/// and cached activity never counts as currently working.
pub(crate) async fn overview_freshness_marks_cached_hosts_stale() {
    let mut harness = Harness::start(vec![
        ServerConfig::new(pair("first"), SHARED),
        ServerConfig::new(pair("second"), SHARED),
    ])
    .await;
    let first_id = harness.id(0);
    let second_id = harness.id(1);
    harness
        .client
        .set_server_locality(first_id, ServerLocality::Local)
        .expect("classify the first server");
    harness
        .client
        .set_server_locality(second_id, ServerLocality::Remote)
        .expect("classify the second server");
    let overview = harness.client.overview();
    assert_eq!(overview.projects().count(), 2);
    assert!(overview
        .projects()
        .all(|project| project.freshness == OverviewFreshness::Live));
    assert!(overview
        .sessions()
        .all(|session| session.freshness == OverviewFreshness::Live));

    harness.revoke_auth(1).await;
    harness
        .wait(1, |snapshot| {
            snapshot.status == runtime::ConnectionStatus::Unauthorized
        })
        .await;
    harness.client.refresh_overview();

    let overview = harness.client.overview();
    let first = overview
        .projects()
        .find(|project| project.server == first_id)
        .expect("first project");
    let second = overview
        .projects()
        .find(|project| project.server == second_id)
        .expect("second project");
    assert_eq!(first.freshness, OverviewFreshness::Live);
    assert_eq!(second.freshness, OverviewFreshness::Unauthorized);
    assert_eq!(second.locality, ServerLocality::Remote);
    assert!(
        !second.sessions.is_empty(),
        "cached rows stay visible on an unauthorized host"
    );
    assert!(
        second.sessions.iter().all(|session| !session.is_working()),
        "cached activity on a rejected host is not current"
    );
    assert_eq!(
        overview.filtered(OverviewFilter::Remote).count(),
        second.sessions.len(),
        "remote rows remain visible but fresh-only filters exclude them"
    );
    assert!(
        overview
            .filtered(OverviewFilter::Active)
            .all(|row| !second.sessions.iter().any(|cached| cached.key == row.key)),
        "no cached row of the rejected host is listed as working now"
    );

    assert!(harness.shutdown().await, "storage file was not released");
}

/// Two independent readers observe their own session without changing the
/// compatibility selection or replacing the other reader's transcript rows.
pub(crate) async fn independent_session_readers() {
    let mut harness = Harness::start(vec![ServerConfig::new(three_sessions(), SHARED)]).await;
    let a = harness.key(0, SHARED);
    let b = harness.key(0, SECOND);
    let handle = harness.handle(0);

    let mut second_client = ClientCoordinator::<String>::new();
    second_client.attach(handle.clone());
    second_client
        .select(selection(&b))
        .expect("select B for second reader");

    let mut a_reader = harness
        .client
        .servers()
        .handle(a.server())
        .expect("first reader's attached server")
        .subscribe_session(a.clone())
        .await
        .expect("subscribe A");
    let mut b_reader = second_client
        .servers()
        .handle(b.server())
        .expect("second reader's attached server")
        .subscribe_session(b.clone())
        .await
        .expect("subscribe B");
    let a_before = wait_for_detail(&mut a_reader, "first answer").await;
    let b_before = wait_for_detail(&mut b_reader, "second answer").await;
    let mut slow_b_reader = b_reader.clone();
    drop(slow_b_reader.borrow_and_update());

    for delta in [" streamed", " twice"] {
        harness
            .emit(
                0,
                "session.text.delta",
                json!({
                    "sessionID": SECOND,
                    "assistantMessageID": format!("msg_{SECOND}"),
                    "ordinal": 0,
                    "delta": delta
                }),
            )
            .await;
    }
    let b_after = wait_for_detail(&mut b_reader, "second answer streamed twice").await;
    assert!(b_after.transcript_revision > b_before.transcript_revision);
    assert!(b_after.history_loaded);
    let overview = harness.snapshot(0);
    assert!(client_core::usage_snapshot(&overview, &b_after).is_some());
    tokio::time::timeout(WAIT, slow_b_reader.changed())
        .await
        .expect("slow reader is notified")
        .expect("B subscription stays open");
    assert!(slow_b_reader
        .borrow_and_update()
        .items
        .iter()
        .any(|item| item.body == "second answer streamed twice"));

    let a_after = a_reader.borrow().clone();
    assert_eq!(a_after.transcript_revision, a_before.transcript_revision);
    assert!(a_after.items.same(&a_before.items));
    assert_eq!(harness.client.navigation().session(), Some(&a));
    assert_eq!(second_client.navigation().session(), Some(&b));
    assert_eq!(
        harness.snapshot(0).active.as_ref().map(|view| &view.key),
        Some(&a)
    );

    drop(a_reader);
    drop(b_reader);
    drop(slow_b_reader);
    assert!(second_client.shutdown().is_empty());
    assert!(harness.shutdown().await, "storage file was not released");
}

async fn wait_for_detail(
    reader: &mut tokio::sync::watch::Receiver<Arc<runtime::SessionViewSnapshot>>,
    expected: &str,
) -> Arc<runtime::SessionViewSnapshot> {
    tokio::time::timeout(WAIT, async {
        loop {
            let snapshot = reader.borrow_and_update().clone();
            if snapshot.items.iter().any(|item| item.body == expected) {
                return snapshot;
            }
            reader.changed().await.expect("detail stream stays open");
        }
    })
    .await
    .expect("expected session detail arrives")
}

/// A prompt, a queued prompt and an interrupt on three sessions that are not
/// displayed. The selected conversation never becomes an authorization boundary.
pub(crate) async fn concurrent_sessions_on_one_server() {
    let mut harness = Harness::start(vec![ServerConfig::new(three_sessions(), SHARED)]).await;
    let first_key = harness.key(0, SHARED);
    let second_key = harness.key(0, SECOND);
    let third_key = harness.key(0, THIRD);
    assert_eq!(harness.snapshot(0).sessions.len(), 3);
    harness.select(0, SHARED);

    harness
        .emit(
            0,
            "session.status",
            json!({"sessionID": SECOND, "status": {"type": "busy"}}),
        )
        .await;
    harness
        .emit(
            0,
            "session.status",
            json!({"sessionID": THIRD, "status": {"type": "busy"}}),
        )
        .await;
    harness
        .wait(0, |snapshot| {
            is_busy(snapshot, &second_key) && is_busy(snapshot, &third_key)
        })
        .await;

    let prepared = harness
        .client
        .prepare_prompt(
            &second_key,
            client_core::ComposerAction::Send,
            "second draft".to_owned(),
            draft("prompt to second"),
        )
        .expect("B has an authoritative target while A is displayed");
    let outcome = prepared.dispatch().await;
    assert!(
        matches!(
            outcome.result,
            Ok(runtime::SubmissionOutcome::Accepted { .. })
        ),
        "B's prompt must be admitted without changing the display: {outcome:?}"
    );

    let prepared = harness
        .client
        .prepare_prompt(
            &third_key,
            client_core::ComposerAction::Send,
            "third draft".to_owned(),
            harness_api::PromptDraft {
                text: "queued prompt to third".into(),
                delivery: Some(Delivery::Queue),
                ..harness_api::PromptDraft::default()
            },
        )
        .expect("C has an authoritative target");
    let outcome = prepared.dispatch().await;
    assert!(
        matches!(
            outcome.result,
            Ok(runtime::SubmissionOutcome::Accepted { .. })
        ),
        "C's queued prompt must be admitted: {outcome:?}"
    );

    let admitted = harness.state(0).lock().await.admitted_prompts.clone();
    assert_eq!(admitted.len(), 2);
    assert_eq!(admitted[0]["sessionID"], json!(SECOND));
    assert_eq!(admitted[1]["sessionID"], json!(THIRD));
    let after_prompts = harness.snapshot(0);
    assert_eq!(
        after_prompts
            .active
            .as_ref()
            .map(|active| active.key.clone()),
        Some(first_key.clone()),
        "A stays selected"
    );
    assert!(
        after_prompts.inbox.is_empty(),
        "other sessions' queued prompts do not leak into A's inbox"
    );

    // The fake server tracks running work per session: B and C were both
    // admitted, so an interrupt for B must clear only B and leave C running.
    let prepared = harness
        .client
        .prepare_interrupt(&second_key)
        .expect("prepare B interrupt");
    let interrupt = prepared.dispatch().await;
    interrupt.result.expect("interrupt command");
    let fake = harness.state(0);
    let deadline = tokio::time::Instant::now() + crate::harness::WAIT;
    loop {
        let state = fake.lock().await;
        if !state
            .running_sessions
            .iter()
            .any(|session| session.as_str() == SECOND)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the interrupt never reached the server"
        );
        drop(state);
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    {
        let state = fake.lock().await;
        assert_eq!(
            state.interrupted_sessions,
            vec![SECOND.to_owned()],
            "the interrupt addressed B, not the displayed A"
        );
        assert!(
            state
                .running_sessions
                .iter()
                .any(|session| session == THIRD),
            "interrupting B left C's running turn alone"
        );
    }

    harness.select_key(&second_key);
    harness.open(0, &second_key).await;
    let b_item = wait_for_inbox(&mut harness, 0, "prompt to second").await;
    let b_snapshot = harness.snapshot(0);
    assert_eq!(
        b_snapshot.active.as_ref().map(|active| active.key.clone()),
        Some(second_key.clone())
    );
    assert!(
        b_snapshot.inbox.iter().any(|item| item.id == b_item.id),
        "B's queue is loaded when B is displayed"
    );
    assert!(
        !b_snapshot
            .inbox
            .iter()
            .any(|item| item.payload.text == "queued prompt to third"),
        "C's queue did not leak into B"
    );

    harness.select_key(&third_key);
    harness.open(0, &third_key).await;
    let c_item = wait_for_inbox(&mut harness, 0, "queued prompt to third").await;
    let c_snapshot = harness.snapshot(0);
    assert!(
        c_snapshot.inbox.iter().any(|item| item.id == c_item.id),
        "C's own queue is loaded when C is displayed"
    );
    assert_eq!(c_item.delivery, Delivery::Queue);

    harness.select_key(&first_key);
    harness.open(0, &first_key).await;
    let a_snapshot = harness.snapshot(0);
    assert_eq!(
        a_snapshot.active.as_ref().map(|active| active.key.clone()),
        Some(first_key.clone())
    );
    assert!(a_snapshot.inbox.is_empty(), "A's queue stayed empty");
    assert!(
        is_busy(&a_snapshot, &second_key) && is_busy(&a_snapshot, &third_key),
        "switching the displayed conversation did not disturb either sibling"
    );

    assert!(harness.shutdown().await, "storage file was not released");
}

/// Permission and form replies are addressed by the request's owning target.
/// Identical request ids on two servers cannot answer the wrong one, and a
/// request for a non-displayed session stays attached to that session.
pub(crate) async fn interaction_ownership() {
    let mut harness = Harness::start(vec![
        ServerConfig::new(pair("first"), SHARED),
        ServerConfig::new(pair("second"), SHARED),
    ])
    .await;
    let first_key = harness.key(0, SHARED);
    let second_key = harness.key(1, SHARED);
    let first_second = harness.key(0, SECOND);

    for index in 0..2 {
        harness
            .ask_permission(
                index,
                json!({
                    "id": "per_shared",
                    "sessionID": SHARED,
                    "action": "bash",
                    "resources": ["cargo test"],
                    "save": ["once", "always"],
                    "message": "Run the tests?"
                }),
            )
            .await;
    }
    let first_permission = wait_for_permission(&mut harness, 0, "per_shared").await;
    let second_permission = wait_for_permission(&mut harness, 1, "per_shared").await;
    assert_eq!(first_permission.target.session(), &first_key);
    assert_eq!(second_permission.target.session(), &second_key);
    assert_ne!(
        first_permission.target, second_permission.target,
        "the same request id belongs to two different targets"
    );

    assert!(harness.client.refresh_overview());
    assert_eq!(
        harness
            .client
            .overview()
            .session(&first_key)
            .expect("first row")
            .pending_input
            .permissions,
        1
    );
    assert_eq!(
        harness
            .client
            .overview()
            .session(&second_key)
            .expect("second row")
            .pending_input
            .permissions,
        1
    );

    let prepared = harness
        .client
        .prepare_permission_reply(&first_key, &first_permission, PermissionReply::Once)
        .expect("prepare first permission reply");
    assert_eq!(
        prepared
            .dispatch()
            .await
            .result
            .expect("permission command"),
        runtime::InteractionReplyOutcome::Settled
    );
    assert_eq!(
        harness.state(0).lock().await.permission_replies,
        vec![("per_shared".to_owned(), "once".to_owned())]
    );
    assert!(
        harness.state(1).lock().await.permission_replies.is_empty(),
        "the second server received a reply for a request it still owns"
    );

    let form = wait_for_form(&mut harness, 0, "form_shared").await;
    let mut answer = FormAnswer::new();
    answer.insert(
        "note".into(),
        harness_api::AnswerValue::Text("approved".into()),
    );
    let prepared = harness
        .client
        .prepare_form_reply(&first_key, &form, answer)
        .expect("prepare form reply");
    assert_eq!(
        prepared.dispatch().await.result.expect("form command"),
        runtime::InteractionReplyOutcome::Settled
    );
    assert_eq!(
        harness.state(0).lock().await.form_replies,
        vec![("form_shared".to_owned(), json!({"note": "approved"}))]
    );
    assert!(harness.state(1).lock().await.form_replies.is_empty());

    harness
        .ask_permission(
            0,
            json!({
                "id": "per_second_view",
                "sessionID": SECOND,
                "action": "edit",
                "resources": ["/srv/first/b.rs"],
                "save": [],
                "metadata": {}
            }),
        )
        .await;
    let second_view = wait_for_permission(&mut harness, 0, "per_second_view").await;
    assert_eq!(
        second_view.target.session(),
        &first_second,
        "the request belongs to the session that produced it"
    );
    harness
        .wait(0, |snapshot| {
            snapshot
                .permissions
                .iter()
                .all(|permission| permission.request.id.as_str() != "per_shared")
        })
        .await;
    assert!(harness.client.refresh_overview());
    assert_eq!(
        harness
            .client
            .overview()
            .session(&first_second)
            .expect("second conversation row")
            .pending_input
            .permissions,
        1
    );
    assert_eq!(
        harness
            .client
            .overview()
            .session(&first_key)
            .expect("displayed session row")
            .pending_input
            .permissions,
        0,
        "the request is not attached to the displayed conversation"
    );
    assert_eq!(
        harness
            .client
            .overview()
            .session(&first_second)
            .expect("second conversation row")
            .pending_input
            .total(),
        1
    );
    assert!(harness
        .client
        .overview()
        .filtered(OverviewFilter::NeedsInput)
        .any(|row| row.key == first_second));

    harness.select_key(&first_second);
    let prepared = harness
        .client
        .prepare_permission_reply(&first_second, &second_view, PermissionReply::Once)
        .expect("prepare reply for the request's own session");
    assert_eq!(
        prepared
            .dispatch()
            .await
            .result
            .expect("permission command"),
        runtime::InteractionReplyOutcome::Settled
    );
    assert!(harness
        .state(0)
        .lock()
        .await
        .permission_replies
        .iter()
        .any(|(id, reply)| id == "per_second_view" && reply == "once"));
    assert!(harness.state(1).lock().await.permission_replies.is_empty());

    assert!(harness.shutdown().await, "storage file was not released");
}
