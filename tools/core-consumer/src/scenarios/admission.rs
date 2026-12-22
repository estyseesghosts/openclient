//! Prompt admission, lost acknowledgements and session-qualified drafts.

use std::future::Future;
use std::pin::Pin;
use std::task::Poll;

use client_core::usage_snapshot;
use client_core::Admission;
use client_core::Boundary;
use client_core::ClientCoordinator;
use client_core::CommandError;
use client_core::ComposerAction;
use client_core::ComposerAttachments;
use client_core::ComposerContent;
use client_core::ComposerIntent;
use client_core::ContextReading;
use client_core::DraftDisposition;
use client_core::DraftTransfer;
use client_core::LocalInvocation;
use client_core::PromptSettlement;
use client_core::QueueMutation;
use client_core::RevertPhase;
use client_core::RewindReview;
use fake_opencode::server::MessageGate;
use harness_api::PromptFileAttachment;
use runtime::CommandOutcome;
use runtime::CompactionPhase;
use runtime::InboxMutationOutcome;
use runtime::InteractionReplyOutcome;
use runtime::NativeGoalState;
use runtime::ServerCommand;
use runtime::SessionActivity;
use runtime::SubmissionId;
use runtime::SubmissionOutcome;
use serde_json::json;

use crate::fixtures::pair;
use crate::fixtures::single;
use crate::fixtures::SECOND;
use crate::fixtures::SHARED;
use crate::harness::draft;
use crate::harness::selection;
use crate::harness::wait_for_inbox;
use crate::harness::wait_handle_closed;
use crate::harness::Harness;
use crate::harness::ServerConfig;

fn accepted(outcome: &Result<SubmissionOutcome, runtime::RuntimeError>) -> bool {
    matches!(outcome, Ok(SubmissionOutcome::Accepted { .. }))
}

fn unknown(outcome: &Result<SubmissionOutcome, runtime::RuntimeError>) -> bool {
    matches!(outcome, Ok(SubmissionOutcome::Unknown { .. }))
}

/// Losing one supervisor settles only that operation and leaves the other
/// server's submission and overview available.
pub(crate) async fn stopped_supervisor_preserves_other_submissions() {
    let mut harness = Harness::start(vec![
        ServerConfig::new(pair("stopped"), SHARED),
        ServerConfig::new(pair("running"), SHARED),
    ])
    .await;
    let stopped = harness.key(0, SHARED);
    let running = harness.key(1, SHARED);
    let mut client = ClientCoordinator::<harness_api::PromptDraft>::new();
    client.attach(harness.handle(0));
    client.attach(harness.handle(1));
    client.select(selection(&stopped)).expect("select first");
    client.refresh_overview();
    assert!(client.overview().session(&stopped).is_some());
    assert!(client.overview().session(&running).is_some());

    let complete_draft = harness_api::PromptDraft {
        files: vec![PromptFileAttachment {
            uri: "file:///srv/repo/recover.md".into(),
            name: Some("recover.md".into()),
            ..PromptFileAttachment::default()
        }],
        ..draft("recover this draft")
    };
    let first = client
        .prepare_prompt(
            &stopped,
            ComposerAction::Send,
            complete_draft.clone(),
            complete_draft,
        )
        .expect("prepare on the first server")
        .dispatch();
    let second = client
        .prepare_prompt(
            &running,
            ComposerAction::Send,
            draft("independent draft"),
            draft("independent prompt"),
        )
        .expect("prepare on the second server")
        .dispatch();

    let detached = client.detach(stopped.server()).expect("detach first");
    assert!(client.navigation().server().is_none());
    assert!(client.overview().session(&stopped).is_none());
    assert!(client.overview().session(&running).is_some());
    assert_eq!(client.drafts().pending_len(), 2);
    detached
        .send(ServerCommand::Shutdown)
        .await
        .expect("stop first");
    wait_handle_closed(&detached).await;

    client.select(selection(&running)).expect("select second");
    let outcome = first.await;
    assert!(
        outcome.result.is_err(),
        "first supervisor must have stopped"
    );
    let PromptSettlement::Finished(finished) =
        client.settle_prompt(outcome, Some(&running), ComposerContent::Empty)
    else {
        panic!("stopped operation must return its draft");
    };
    assert_eq!(finished.disposition, DraftDisposition::Keep);
    assert_eq!(finished.pending.session, stopped);
    assert_eq!(finished.pending.draft.text, "recover this draft");
    assert_eq!(
        finished.pending.draft.files[0].name.as_deref(),
        Some("recover.md")
    );
    assert_eq!(client.drafts().pending_len(), 1);

    let outcome = second.await;
    assert!(accepted(&outcome.result));
    let PromptSettlement::Finished(finished) =
        client.settle_prompt(outcome, Some(&running), ComposerContent::Empty)
    else {
        panic!("second operation must settle independently");
    };
    assert_eq!(finished.pending.draft.text, "independent draft");
    wait_for_inbox(&mut harness, 1, "independent prompt").await;

    assert!(client.shutdown().is_empty(), "both operations were settled");
    assert!(client.navigation().server().is_none());
    assert!(client.overview().sessions().next().is_none());
    assert_eq!(client.drafts().pending_len(), 0);
    assert!(harness.shutdown().await, "storage file was not released");
}

/// A dispatch dropped at any point is retired exactly once: unsent when it was
/// never polled, otherwise unknown. Shutdown classifies what is left on every
/// server.
pub(crate) async fn dropped_dispatches_are_retired() {
    let mut harness = Harness::start(vec![
        ServerConfig::new(single(), SHARED),
        ServerConfig::new(single(), SHARED),
    ])
    .await;
    let first = harness.key(0, SHARED);
    let second = harness.key(1, SHARED);
    // The server never answers a prompt here. Otherwise a thread that is
    // paused inside the single poll below could come back to a real answer.
    harness.state(0).lock().await.config.prompt_gate = Some(MessageGate::default());
    let mut send = |key: &identity::SessionKey, text: &str| {
        Box::pin(
            harness
                .client
                .prepare_prompt(key, ComposerAction::Send, text.to_owned(), draft(text))
                .expect("prepare")
                .dispatch(),
        )
    };
    let unpolled = send(&first, "never polled");
    let mut polled = send(&first, "polled once");
    let held = send(&first, "held first");
    let other = send(&second, "held second");

    drop(unpolled);
    // One poll: the request is on its way but has not answered.
    std::future::poll_fn(|context| {
        drop(Pin::new(&mut polled).poll(context));
        Poll::Ready(())
    })
    .await;
    drop(polled);

    let retired = harness.client.retire_dropped();
    let summary: Vec<_> = retired
        .iter()
        .map(|item| (item.pending.draft.as_str(), item.admission))
        .collect();
    assert_eq!(
        summary,
        vec![
            ("never polled", Admission::NotSent),
            ("polled once", Admission::Unknown),
        ]
    );
    assert!(harness.client.retire_dropped().is_empty());

    let outstanding = harness.client.shutdown();
    let summary: Vec<_> = outstanding
        .iter()
        .map(|item| (item.pending.session.clone(), item.admission))
        .collect();
    assert_eq!(
        summary,
        vec![(first, Admission::Unknown), (second, Admission::Unknown)]
    );
    assert_eq!(harness.client.drafts().pending_len(), 0);
    drop((held, other));
    assert!(harness.client.retire_dropped().is_empty());

    assert!(harness.shutdown().await, "storage file was not released");
}

/// A proved admission removes exactly its draft; a lost acknowledgement keeps
/// it; two prompts settling in reverse order still settle their own draft.
pub(crate) async fn prompt_admission_and_out_of_order_settlement() {
    let mut harness = Harness::start(vec![ServerConfig::new(single(), SHARED)]).await;
    let key = harness.key(0, SHARED);

    let abandoned = harness
        .client
        .prepare_prompt(
            &key,
            ComposerAction::Send,
            "unsent draft".to_owned(),
            draft("never dispatch this prompt"),
        )
        .expect("prepare a prompt without dispatching it");
    drop(abandoned);
    assert_eq!(harness.client.drafts().pending_len(), 0);
    assert!(harness.state(0).lock().await.admitted_prompts.is_empty());

    let accepted_text = "scripted accepted prompt";
    let prompt = harness_api::PromptDraft {
        text: accepted_text.to_owned(),
        files: vec![PromptFileAttachment {
            uri: "file:///srv/repo/spec.md".into(),
            name: Some("spec.md".into()),
            ..PromptFileAttachment::default()
        }],
        ..harness_api::PromptDraft::default()
    };
    let prepared = harness
        .client
        .prepare_prompt(&key, ComposerAction::Send, accepted_text.to_owned(), prompt)
        .expect("prepare accepted prompt");
    let outcome = prepared.dispatch().await;
    assert!(accepted(&outcome.result), "expected admission: {outcome:?}");
    let finished = match harness
        .client
        .settle_prompt(outcome, Some(&key), ComposerContent::Empty)
    {
        PromptSettlement::Finished(finished) => finished,
        other => panic!("expected a settled prompt, got {other:?}"),
    };
    assert_eq!(finished.disposition, DraftDisposition::Remove);
    assert_eq!(harness.client.drafts().pending_len(), 0);

    let item = wait_for_inbox(&mut harness, 0, accepted_text).await;
    assert_eq!(item.payload.files.len(), 1);
    assert_eq!(item.payload.files[0].name.as_deref(), Some("spec.md"));
    let cancelled_id = item.id.clone();
    let cancelled = harness
        .client
        .prepare_queue_mutation(
            &key,
            QueueMutation::Cancel {
                inbox_id: cancelled_id.clone(),
            },
        )
        .expect("prepare inbox cancellation")
        .dispatch()
        .await
        .result
        .expect("cancel inbox");
    assert_eq!(cancelled, InboxMutationOutcome::Succeeded);
    harness
        .wait(0, |snapshot| {
            !snapshot.inbox.iter().any(|item| item.id == cancelled_id)
        })
        .await;

    harness.state(0).lock().await.config.drop_prompt_response = true;
    let unknown_text = "scripted lost acknowledgement";
    let prepared = harness
        .client
        .prepare_prompt(
            &key,
            ComposerAction::Send,
            unknown_text.to_owned(),
            draft(unknown_text),
        )
        .expect("prepare unknown prompt");
    let outcome = prepared.dispatch().await;
    assert!(
        unknown(&outcome.result),
        "a dropped response must be unknown, got {outcome:?}"
    );
    let finished = match harness
        .client
        .settle_prompt(outcome, Some(&key), ComposerContent::Empty)
    {
        PromptSettlement::Finished(finished) => finished,
        other => panic!("expected a settled prompt, got {other:?}"),
    };
    assert_eq!(finished.disposition, DraftDisposition::Keep);
    assert_eq!(finished.pending.draft, unknown_text);
    assert!(harness.client.drafts().notice().is_some());
    harness.state(0).lock().await.config.drop_prompt_response = false;

    let admitted_before = harness.state(0).lock().await.admitted_prompts.len();
    let first = harness
        .client
        .prepare_prompt(
            &key,
            ComposerAction::Send,
            "first draft".to_owned(),
            draft("first prompt"),
        )
        .expect("prepare first prompt")
        .dispatch();
    let second = harness
        .client
        .prepare_prompt(
            &key,
            ComposerAction::Send,
            "second draft".to_owned(),
            draft("second prompt"),
        )
        .expect("prepare second prompt")
        .dispatch();
    let second_outcome = second.await;
    let first_outcome = first.await;
    assert!(accepted(&second_outcome.result));
    assert!(accepted(&first_outcome.result));
    assert_eq!(
        harness.state(0).lock().await.admitted_prompts.len(),
        admitted_before + 2,
        "both prompts reached the server exactly once"
    );

    // The second request finishes first. It must settle the second draft, not
    // consume the first queued entry.
    let finished =
        match harness
            .client
            .settle_prompt(second_outcome, Some(&key), ComposerContent::Empty)
        {
            PromptSettlement::Finished(finished) => finished,
            other => panic!("expected the second submission, got {other:?}"),
        };
    assert_eq!(finished.pending.draft, "second draft");
    assert_eq!(finished.disposition, DraftDisposition::Remove);
    assert_eq!(harness.client.drafts().pending_len(), 1);

    let finished =
        match harness
            .client
            .settle_prompt(first_outcome, Some(&key), ComposerContent::Empty)
        {
            PromptSettlement::Finished(finished) => finished,
            other => panic!("expected the first submission, got {other:?}"),
        };
    assert_eq!(finished.pending.draft, "first draft");
    assert_eq!(harness.client.drafts().pending_len(), 0);
    let admitted = harness.state(0).lock().await.admitted_prompts.clone();
    assert_eq!(
        admitted
            .iter()
            .filter(|prompt| prompt["payload"]["text"] == json!("first prompt"))
            .count(),
        1,
        "the first prompt reached the server exactly once"
    );
    assert_eq!(
        admitted
            .iter()
            .filter(|prompt| prompt["payload"]["text"] == json!("second prompt"))
            .count(),
        1,
        "the second prompt reached the server exactly once"
    );

    assert!(harness.shutdown().await, "storage file was not released");
}

/// The same typed intent is obtainable with no renderer, against the live
/// location catalog of the attached server.
pub(crate) async fn composer_commands_classify() {
    let mut fake = single();
    fake.commands = vec![json!({"name": "review"})];
    let mut harness = Harness::start(vec![ServerConfig::new(fake, SHARED)]).await;
    let key = harness.key(0, SHARED);
    harness
        .wait(0, |snapshot| !snapshot.commands.is_empty())
        .await;
    let intent = |text: &str| {
        harness
            .client
            .composer_intent(Some(&key), text, ComposerAttachments::Absent)
    };
    assert_eq!(
        intent("/compact"),
        ComposerIntent::LocalCommand(LocalInvocation::Compact)
    );
    assert_eq!(
        intent("/review the diff"),
        ComposerIntent::ServerCommand {
            name: "review".into(),
            arguments: "the diff".into(),
        }
    );
    assert_eq!(
        intent("/nonsense"),
        ComposerIntent::Invalid(CommandError::Unknown("nonsense".into()))
    );
    assert_eq!(
        harness
            .client
            .composer_intent(None, "/usage", ComposerAttachments::Absent),
        ComposerIntent::Invalid(CommandError::NeedsSession("/usage".into()))
    );
    assert!(harness.shutdown().await, "storage file was not released");
}

/// Compaction acceptance is not completion: the phase follows server events,
/// a duplicate is refused from the inbox, and a lost reply is never resent.
pub(crate) async fn compaction_follows_the_server() {
    let mut harness = Harness::start(vec![
        ServerConfig::new(single(), SHARED),
        ServerConfig::new(single(), SHARED),
    ])
    .await;
    let key = harness.key(0, SHARED);
    // Compaction is queued through the server inbox, so it is allowed while a
    // turn is running; the operation is not a second prompt.
    harness
        .emit(
            0,
            "session.status",
            json!({"sessionID": SHARED, "status": {"type": "busy"}}),
        )
        .await;
    harness
        .wait(0, |snapshot| {
            snapshot.sessions.iter().any(|session| {
                session.key.session().as_str() == SHARED
                    && session.activity == SessionActivity::Busy
            })
        })
        .await;
    let first = harness
        .client
        .prepare_compaction(&key)
        .expect("prepare compaction")
        .dispatch()
        .await
        .result
        .expect("dispatch");
    assert_eq!(first, CommandOutcome::Succeeded);
    harness
        .wait(0, |snapshot| {
            snapshot.compaction == Some(CompactionPhase::Requested)
        })
        .await;
    let duplicate = harness
        .client
        .prepare_compaction(&key)
        .expect("prepare duplicate")
        .dispatch()
        .await
        .result
        .expect("dispatch");
    assert!(matches!(duplicate, CommandOutcome::NotAdmitted { .. }));
    assert_eq!(harness.state(0).lock().await.compact_requests, 1);

    let state = harness.state(0);
    let event = |kind: &str, data: serde_json::Value| json!({"id": format!("evt_{kind}"), "type": format!("session.compaction.{kind}"), "data": data});
    state
        .emit(event(
            "started",
            json!({"sessionID": SHARED, "reason": "manual", "inputID": "msg_compaction_1"}),
        ))
        .await
        .expect("started");
    harness
        .wait(0, |snapshot| {
            snapshot.compaction == Some(CompactionPhase::Running)
        })
        .await;
    state
        .emit(event(
            "failed",
            json!({"sessionID": SHARED, "reason": "manual", "inputID": "msg_compaction_1",
                "error": {"type": "provider", "message": "model refused"}, "cost": 0,
                "tokens": {"input": 0, "output": 0, "reasoning": 0, "cache": {"read": 0, "write": 0}}}),
        ))
        .await
        .expect("failed");
    harness
        .wait(0, |snapshot| {
            snapshot.compaction
                == Some(CompactionPhase::Failed {
                    reason: "model refused".into(),
                })
        })
        .await;
    assert_eq!(harness.snapshot(1).compaction, None);

    let other = harness.key(1, SHARED);
    harness.state(1).lock().await.config.drop_compact_response = true;
    let lost = harness
        .client
        .prepare_compaction(&other)
        .expect("prepare on the other server")
        .dispatch()
        .await
        .result
        .expect("dispatch");
    assert!(matches!(lost, CommandOutcome::Unknown { .. }), "{lost:?}");
    // The inbox proves the request arrived, without sending it again. The
    // current snapshot is polled because an earlier, pre-reply `Requested`
    // publication is still queued for this consumer.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while harness.snapshot(1).compaction != Some(CompactionPhase::Requested) {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the inbox re-read restores the request");
    assert_eq!(harness.state(1).lock().await.compact_requests, 1);

    // It ran while the client was not looking: the re-read message decides.
    {
        let state = harness.state(1);
        let mut state = state.lock().await;
        state.config.inbox.clear();
        state
            .config
            .messages
            .entry(SHARED.into())
            .or_default()
            .push(
                json!({"id": "msg_compaction_1", "type": "compaction", "status": "completed",
                "reason": "manual", "summary": "so far", "time": {"created": 9.0}}),
            );
    }
    harness
        .handle(1)
        .send(ServerCommand::refresh())
        .await
        .expect("refresh");
    harness
        .wait(1, |snapshot| {
            snapshot.compaction == Some(CompactionPhase::Completed)
        })
        .await;

    assert!(harness.shutdown().await, "storage file was not released");
}

/// A location-owned form is not a session, can be answered and cancelled
/// through the coordinator, and a failure never invents a fake session.
pub(crate) async fn location_forms_follow_their_directory() {
    let mut fake = single();
    fake.location_forms.insert(
        "/srv/repo".into(),
        vec![serde_json::json!({
            "id": "form_global",
            "sessionID": "global",
            "title": "Allow the GitHub integration?",
            "fields": [{"key": "note", "type": "string", "title": "Note", "required": true}]
        })],
    );
    fake.mcp_servers = vec![serde_json::json!({
        "name": "github",
        "status": {"status": "connected"},
        "title": "GitHub"
    })];
    let mut harness = Harness::start(vec![ServerConfig::new(fake, SHARED)]).await;

    let snapshot = harness
        .wait(0, |snapshot| {
            snapshot.location_forms.len() == 1 && snapshot.mcp_servers.len() == 1
        })
        .await;
    assert!(
        snapshot
            .forms
            .iter()
            .all(|form| form.form.id.as_str() != "form_global"
                && form.form.session_id.as_str() != "global"),
        "a global form must never be stored as a session form"
    );
    let form = snapshot.location_forms[0].clone();
    assert_eq!(form.directory.as_str(), "/srv/repo");
    assert_eq!(form.target.server(), harness.id(0));
    assert_eq!(snapshot.mcp_servers[0].name, "github");

    let mut answer = harness_api::FormAnswer::new();
    answer.insert(
        "note".into(),
        harness_api::AnswerValue::Text("allow".into()),
    );
    let outcome = harness
        .client
        .prepare_location_form_reply(&form, answer)
        .expect("prepare location reply")
        .dispatch()
        .await
        .result
        .expect("dispatch");
    assert_eq!(outcome, InteractionReplyOutcome::Settled);
    harness
        .wait(0, |snapshot| snapshot.location_forms.is_empty())
        .await;
    {
        let shared = harness.state(0);
        let state = shared.lock().await;
        assert_eq!(state.location_form_replies.len(), 1);
        assert_eq!(state.location_form_replies[0].0, "/srv/repo");
        assert_eq!(state.location_form_replies[0].1, "form_global");
        assert_eq!(state.location_form_replies[0].2["note"], "allow");
    }

    // A second elicitation arrives for the same location; cancellation is a
    // distinct typed operation, not a local sheet dismissal.
    harness.state(0).lock().await.config.location_forms.insert(
        "/srv/repo".into(),
        vec![serde_json::json!({
            "id": "form_second",
            "sessionID": "global",
            "title": "Continue with the integration?",
            "fields": []
        })],
    );
    harness
        .handle(0)
        .send(ServerCommand::refresh())
        .await
        .expect("refresh");
    let snapshot = harness
        .wait(0, |snapshot| {
            snapshot
                .location_forms
                .iter()
                .any(|form| form.form.id.as_str() == "form_second")
        })
        .await;
    let form = snapshot
        .location_forms
        .iter()
        .find(|form| form.form.id.as_str() == "form_second")
        .cloned()
        .expect("second form");
    let outcome = harness
        .client
        .prepare_location_form_cancel(&form)
        .expect("prepare cancel")
        .dispatch()
        .await
        .result
        .expect("dispatch");
    assert_eq!(outcome, InteractionReplyOutcome::Settled);
    let shared = harness.state(0);
    let state = shared.lock().await;
    assert_eq!(
        state.location_form_cancels,
        vec![("/srv/repo".to_owned(), "form_second".to_owned())]
    );
    drop(state);

    assert!(harness.shutdown().await, "storage file was not released");
}

/// Usage is one figure per open session, available with no renderer.
pub(crate) async fn usage_reads_the_open_session() {
    let mut fake = single();
    fake.messages.entry(SHARED.into()).or_default().push(json!({
        "type": "assistant", "id": "msg_usage", "time": {"created": 9e12, "completed": 9e12},
        "agent": "build", "model": {"id": "model", "providerID": "provider"},
        "content": [],
        "tokens": {"input": 40.0, "output": 2.0, "reasoning": 0.0, "cache": {"read": 0.0, "write": 0.0}}
    }));
    let mut harness = Harness::start(vec![
        ServerConfig::new(fake, SHARED),
        ServerConfig::new(single(), SHARED),
    ])
    .await;
    let key = harness.key(0, SHARED);
    let detail = harness
        .handle(0)
        .subscribe_session(key.clone())
        .await
        .expect("subscribe to the first server's session");
    let snapshot = harness
        .wait(0, |snapshot| {
            usage_snapshot(snapshot, &detail.borrow())
                .is_some_and(|usage| usage.context != ContextReading::Unknown)
        })
        .await;
    let usage = usage_snapshot(&snapshot, &detail.borrow()).expect("usage");
    assert!(matches!(
        usage.context,
        // The pinned-required model on the message is in the fake
        // catalog, whose context limit is 100000.
        ContextReading::Measured { tokens, limit: Some(100_000), .. } if tokens == 42.0
    ));
    let other_key = harness.key(1, SHARED);
    let other_detail = harness
        .handle(1)
        .subscribe_session(other_key)
        .await
        .expect("subscribe to the second server's same-named session");
    assert_eq!(usage_snapshot(&snapshot, &other_detail.borrow()), None);
    assert!(harness.shutdown().await, "storage file was not released");
}

/// The goal is the server's: it is read and followed, never written here, and
/// a failed read keeps the last confirmed value rather than reporting none.
pub(crate) async fn native_goal_is_only_read() {
    let goal = |objective: &str, status: &str| {
        json!({"id": "goal_1", "objective": objective, "status": status,
            "rounds": 1, "maxRounds": 50, "boot": "b", "updatedAt": 1})
    };
    let mut fake = single();
    fake.commands = vec![json!({"name": "goal"})];
    fake.goals.insert(SHARED.into(), goal("ship it", "active"));
    let mut harness = Harness::start(vec![
        ServerConfig::new(fake, SHARED),
        ServerConfig::new(single(), SHARED),
    ])
    .await;
    let objective = |snapshot: &runtime::ServerSnapshot| match &snapshot.goal {
        NativeGoalState::Verified(goal) => Some(goal.objective.clone()),
        _ => None,
    };
    harness
        .wait(0, |snapshot| {
            objective(snapshot).as_deref() == Some("ship it")
        })
        .await;
    // The same upstream session id on another server has its own answer.
    harness
        .wait(1, |snapshot| snapshot.goal == NativeGoalState::None)
        .await;

    harness
        .state(0)
        .emit(
            json!({"id": "evt_goal", "type": "rpc.opencode.goal.changed",
            "data": {"sessionID": SHARED, "goal": goal("ship it twice", "paused")}}),
        )
        .await
        .expect("goal event");
    harness
        .wait(0, |snapshot| {
            objective(snapshot).as_deref() == Some("ship it twice")
        })
        .await;
    assert_eq!(harness.snapshot(1).goal, NativeGoalState::None);

    harness.state(0).lock().await.config.goal_failure = true;
    harness
        .handle(0)
        .send(ServerCommand::refresh())
        .await
        .expect("refresh");
    harness
        .wait(0, |snapshot| {
            matches!(&snapshot.goal, NativeGoalState::Unavailable { last_verified: Some(goal), .. }
                if goal.objective == "ship it twice")
        })
        .await;
    assert!(harness.shutdown().await, "storage file was not released");
}

/// A stage whose reply is lost has still happened: it is read back, shown as
/// unconfirmed, and never sent a second time.
pub(crate) async fn an_unconfirmed_stage_is_never_resent() {
    let mut fake = single();
    fake.fail_revert_reply = true;
    // Only a session the server reports idle may be staged.
    fake.sessions[0]["time"]["idle"] = json!(1_000);
    // The server's running list agrees: nothing is running.
    fake.running_sessions = Some(Vec::new());
    let mut harness = Harness::start(vec![ServerConfig::new(fake, SHARED)]).await;
    let key = harness.key(0, SHARED);
    harness
        .wait(0, |snapshot| {
            snapshot
                .sessions
                .iter()
                .any(|summary| summary.key == key && summary.activity == SessionActivity::Idle)
        })
        .await;
    let boundary = identity::MessageId::try_new("msg_boundary").expect("id");
    let mut review = RewindReview::new(
        key.clone(),
        vec![Boundary {
            session: key.clone(),
            message: boundary.clone(),
            text: "first".into(),
            created_ms: 0,
        }],
    )
    .expect("boundary");
    let ticket = review.begin_preview().expect("ticket");
    review.finish_preview(&ticket, Ok(Vec::new()));
    let confirmation = backend_opencode::StagedConfirmation::capture(
        key.clone(),
        boundary.clone(),
        review.revision(),
        if review.preview_shown() {
            backend_opencode::FilePreview::Shown
        } else {
            backend_opencode::FilePreview::NotShown
        },
        backend_opencode::open_code_prompt_policy().rewind_model,
    )
    .expect("previewed");
    // Previewing changed nothing.
    assert!(harness.state(0).lock().await.config.revert_steps.is_empty());

    assert!(confirmation.still_holds(
        &key,
        review.revision(),
        &review.selected().expect("boundary").message
    ));
    let stage = |harness: &mut Harness| {
        harness
            .client
            .prepare_revert_stage(
                &review,
                confirmation.boundary().clone(),
                backend_opencode::open_code_prompt_policy().rewind_model,
            )
            .expect("still holds")
            .expect("prepare")
    };
    let outcome = stage(&mut harness)
        .dispatch()
        .await
        .result
        .expect("dispatch")
        .command;
    assert!(
        matches!(outcome, CommandOutcome::Unknown { .. }),
        "{outcome:?}"
    );
    harness
        .wait(0, |snapshot| {
            matches!(snapshot.revert_phase, Some(RevertPhase::Unknown { .. }))
                && snapshot.sessions.iter().any(|summary| {
                    summary
                        .revert
                        .as_ref()
                        .is_some_and(|staged| staged.message_id == boundary)
                })
        })
        .await;
    let again = stage(&mut harness)
        .dispatch()
        .await
        .result
        .expect("dispatch")
        .command;
    assert!(
        matches!(again, CommandOutcome::NotAdmitted { .. }),
        "{again:?}"
    );
    assert_eq!(harness.state(0).lock().await.config.revert_steps, ["stage"]);

    // After a refresh the server's state is known, and clearing is allowed.
    harness.state(0).lock().await.config.fail_revert_reply = false;
    harness
        .handle(0)
        .send(ServerCommand::refresh())
        .await
        .expect("refresh");
    harness
        .wait(0, |snapshot| snapshot.revert_phase.is_none())
        .await;
    let cleared = harness
        .client
        .prepare_revert_clear(
            &key,
            backend_opencode::open_code_prompt_policy().rewind_model,
        )
        .expect("prepare clear")
        .dispatch()
        .await
        .result
        .expect("dispatch")
        .command;
    assert_eq!(cleared, CommandOutcome::Succeeded);
    harness
        .wait(0, |snapshot| {
            snapshot
                .sessions
                .iter()
                .all(|summary| summary.revert.is_none())
        })
        .await;
    assert!(harness.shutdown().await, "storage file was not released");
}

/// `@` search asks the server, for its own location.
pub(crate) async fn file_search_asks_the_server() {
    let mut harness = Harness::start(vec![ServerConfig::new(single(), SHARED)]).await;
    let found = harness
        .handle(0)
        .find_files("C:\\remote".into(), "main".into())
        .await
        .expect("dispatch")
        .expect("found");
    assert_eq!(found[0].path, "src/main.rs");
    let default = harness
        .handle(0)
        .default_model("C:\remote".into())
        .await
        .expect("dispatch")
        .expect("default model read");
    assert!(default.is_some());
    assert!(harness.shutdown().await, "storage file was not released");
}

/// A shell command is sent exactly once; only the job list says it runs.
pub(crate) async fn a_shell_command_is_sent_once() {
    let mut fake = single();
    fake.drop_shell_reply = true;
    let mut harness = Harness::start(vec![ServerConfig::new(fake, SHARED)]).await;
    let key = harness.key(0, SHARED);
    let outcome = harness
        .client
        .prepare_shell(&key, "cargo watch".into())
        .expect("prepare")
        .dispatch()
        .await
        .result
        .expect("dispatch");
    assert!(
        matches!(outcome, CommandOutcome::Unknown { .. }),
        "{outcome:?}"
    );
    harness
        .wait(0, |snapshot| {
            matches!(&snapshot.jobs, client_core::JobsState::Confirmed(jobs)
                if jobs.iter().any(|job| job.status == "running"))
        })
        .await;
    assert_eq!(
        harness.state(0).lock().await.config.shell_commands,
        ["cargo watch"]
    );
    assert!(harness.shutdown().await, "storage file was not released");
}

/// A named command whose acknowledgement is lost is unknown, never a false
/// rejection, and the client does not blindly resend it.
pub(crate) async fn lost_command_acknowledgement() {
    let mut harness = Harness::start(vec![
        ServerConfig::new(single(), SHARED),
        ServerConfig::new(single(), SHARED),
    ])
    .await;
    let displayed = harness.key(0, SHARED);
    let key = harness.key(1, SHARED);
    harness.state(1).lock().await.config.drop_command_response = true;
    let outcome = harness
        .client
        .prepare_named_command(&key, "review".into(), draft("review the diff"))
        .expect("prepare command on the other server")
        .dispatch()
        .await
        .result
        .expect("command dispatch");
    assert!(
        matches!(outcome, CommandOutcome::Unknown { .. }),
        "a lost command acknowledgement must be unknown: {outcome:?}"
    );
    let state_handle = harness.state(1);
    let state = state_handle.lock().await;
    assert!(state.dropped_command_response);
    assert_eq!(
        state.command_runs.len(),
        1,
        "the unknown command must not be resent automatically"
    );
    assert_eq!(state.command_runs[0]["name"], json!("review"));
    drop(state);
    assert!(harness.state(0).lock().await.command_runs.is_empty());

    harness
        .wait(1, |snapshot| {
            snapshot
                .last_error
                .as_deref()
                .is_some_and(|error| error.contains("unknown"))
        })
        .await;
    assert_eq!(
        harness
            .snapshot(0)
            .active
            .as_ref()
            .map(|active| &active.key),
        Some(&displayed),
        "an unknown command leaves the displayed conversation in place"
    );

    assert!(harness.shutdown().await, "storage file was not released");
}

/// Drafts belong to exact qualified sessions. Navigating away and back restores
/// the outgoing text; an in-flight unknown admission stays with its own session.
pub(crate) async fn drafts_follow_sessions() {
    let mut harness = Harness::start(vec![ServerConfig::new(pair("draft"), SHARED)]).await;
    let first = harness.key(0, SHARED);
    let second = harness.key(0, SECOND);
    let text = "unfinished first draft";
    harness.select_key(&first);

    let transfer =
        client_core::DraftCoordinator::<String>::transfer(Some(&first), Some(&second), text);
    let DraftTransfer::Save {
        session,
        text: saved,
    } = transfer
    else {
        panic!("a non-empty draft must be saved under the outgoing session: {transfer:?}");
    };
    assert_eq!(session, first);
    harness.client.drafts_mut().remember(session, saved);
    harness.select_key(&second);
    assert_eq!(
        harness.client.drafts_mut().take_or_default(&second),
        String::new(),
        "the incoming session never receives the outgoing text"
    );

    let in_flight = harness.client.drafts_mut().edited(&first);
    let operation = client_core::OperationId::new(in_flight);
    harness
        .client
        .drafts_mut()
        .begin_submission(operation, first.clone(), text.to_owned());
    let finished = match harness.client.settle_prompt(
        client_core::OperationOutcome::new(
            operation,
            client_core::OperationKind::Prompt,
            Some(first.clone()),
            Ok(SubmissionOutcome::Unknown {
                submission: SubmissionId::new(7),
                reason: "switched conversation during flight".into(),
            }),
        ),
        Some(&second),
        ComposerContent::Empty,
    ) {
        PromptSettlement::Finished(finished) => finished,
        other => panic!("expected a settled prompt, got {other:?}"),
    };
    assert_eq!(finished.disposition, DraftDisposition::Keep);
    assert_eq!(finished.pending.draft, text);

    harness.select_key(&first);
    assert_eq!(
        harness.client.drafts_mut().take(&first).as_deref(),
        Some(text),
        "returning to the session restores its own draft"
    );
    assert!(
        !harness.client.drafts().contains(&second),
        "the other session is still empty"
    );

    // Deletion discards the draft for that exact session and never transfers it.
    harness
        .client
        .drafts_mut()
        .remember(first.clone(), text.to_owned());
    harness.client.drafts_mut().forget(&first);
    assert!(!harness.client.drafts().contains(&first));
    assert!(!harness.client.drafts().contains(&second));

    assert!(harness.shutdown().await, "storage file was not released");
}
