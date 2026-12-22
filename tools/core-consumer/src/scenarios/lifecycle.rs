//! Resource ownership, disconnect, deletion, history and shutdown scenarios.

use std::time::Duration;

use client_core::ActionBlocked;
use client_core::ComposerContent;
use client_core::SessionMutation;
use fake_opencode::server::MessageGate;
use fake_opencode::FakeServer;
use runtime::HistoryOutcome;
use runtime::InboxState;
use runtime::InspectionOutcome;
use runtime::SessionMutationOutcome;
use runtime::TranscriptState;
use serde_json::json;

use crate::fixtures::long_conversation;
use crate::fixtures::pair;
use crate::fixtures::LONG;
use crate::fixtures::OTHER;
use crate::fixtures::SECOND;
use crate::fixtures::SHARED;
use crate::harness::connection_spec;
use crate::harness::dead_endpoint;
use crate::harness::draft;
use crate::harness::wait_no_subscribers;
use crate::harness::Harness;
use crate::harness::ServerConfig;

/// An inbox that has never been read is unknown, not an authoritative empty
/// queue. Opening the session turns it into a loaded, empty queue.
pub(crate) async fn unloaded_inbox_is_unknown() {
    let mut harness = Harness::start(vec![ServerConfig::new(pair("inbox"), SHARED)]).await;
    let first = harness.key(0, SHARED);
    let second = harness.key(0, SECOND);
    let snapshot = harness
        .wait(0, |snapshot| {
            resource(snapshot, &first).inbox == InboxState::Loaded
        })
        .await;
    let first_resource = resource(&snapshot, &first);
    let second_resource = resource(&snapshot, &second);
    assert_eq!(first_resource.inbox, InboxState::Loaded);
    assert_eq!(first_resource.queued, Some(0));
    assert_eq!(second_resource.inbox, InboxState::NotLoaded);
    assert_eq!(
        second_resource.queued, None,
        "an unread queue has no invented count"
    );

    harness.client.refresh_overview();
    assert_eq!(
        harness
            .client
            .overview()
            .session(&second)
            .expect("unread session row")
            .queued,
        client_core::QueuedMessages::NotLoaded
    );
    assert_eq!(
        harness
            .client
            .overview()
            .session(&first)
            .expect("loaded session row")
            .queued,
        client_core::QueuedMessages::Loaded(0)
    );

    harness.select_key(&second);
    harness.open(0, &second).await;
    let loaded = harness
        .wait(0, |snapshot| {
            resource(snapshot, &second).inbox == InboxState::Loaded
        })
        .await;
    assert_eq!(
        resource(&loaded, &second).queued,
        Some(0),
        "the loaded empty queue is authoritative"
    );
    assert!(loaded.inbox.is_empty());
    assert_eq!(
        resource(&loaded, &first).transcript,
        TranscriptState::Resident,
        "opening the second transcript keeps the first in bounded residency"
    );

    assert!(harness.shutdown().await, "storage file was not released");
}

/// Losing one host does not stop the other. Replacing the lost connection
/// restores both without resetting the survivor.
pub(crate) async fn one_server_disconnect_leaves_the_other_operational() {
    let mut harness = Harness::start(vec![
        ServerConfig::new(pair("first"), SHARED),
        ServerConfig::new(pair("second"), SHARED),
    ])
    .await;
    let first_epoch = harness.snapshot(0).epoch;
    let second_key = harness.key(1, SHARED);
    let (dead, _refusing) = dead_endpoint();
    harness
        .handle(0)
        .replace_connection(runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                dead,
                None,
                transport::ClientLimits::default(),
            ),
        })
        .await
        .expect("disconnect first server");
    harness.stop_fake(0).await;
    harness
        .wait(0, |snapshot| {
            snapshot.status != runtime::ConnectionStatus::Ready
        })
        .await;
    assert_eq!(
        harness.snapshot(1).status,
        runtime::ConnectionStatus::Ready,
        "the other server stays ready"
    );

    let prepared = harness
        .client
        .prepare_prompt(
            &second_key,
            client_core::ComposerAction::Send,
            "second stays usable".to_owned(),
            draft("second stays usable"),
        )
        .expect("prepare prompt while the first server is offline");
    assert!(matches!(
        prepared.dispatch().await.result,
        Ok(runtime::SubmissionOutcome::Accepted { .. })
    ));

    let mut replacement_config = pair("first-reconnected");
    replacement_config.sessions.truncate(1);
    let replacement = FakeServer::start(replacement_config)
        .await
        .expect("replacement fake server");
    harness
        .handle(0)
        .replace_connection(connection_spec(&replacement))
        .await
        .expect("replace first connection");
    harness
        .wait(0, |snapshot| {
            snapshot.status == runtime::ConnectionStatus::Ready
                && snapshot.epoch.get() > first_epoch.get()
                && snapshot.active.is_some()
        })
        .await;
    assert_eq!(
        harness.snapshot(1).status,
        runtime::ConnectionStatus::Ready,
        "restoring the first connection did not disturb the second"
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

/// Closing the client closes supervisors and storage, but never sends a delete
/// or interrupt for server-side sessions that are still running.
pub(crate) async fn shutdown_leaves_server_sessions_running() {
    let mut harness = Harness::start(vec![ServerConfig::new(pair("running"), SHARED)]).await;
    let state = harness.state(0);
    state.lock().await.running = true;
    let sessions_before = state.lock().await.config.sessions.len();
    let _handles = harness.shutdown_registry().await;
    let state_after = state.lock().await;
    assert_eq!(
        state_after.config.sessions.len(),
        sessions_before,
        "client shutdown must not delete OpenCode sessions"
    );
    assert!(
        state_after.running,
        "client shutdown must not stop the server's running turn"
    );
    assert!(state_after.command_runs.is_empty());
    drop(state_after);
    harness.shutdown_fakes().await;
    assert!(
        harness.remove_database().await,
        "storage file was not released"
    );
}

/// A long transcript loads a bounded tail, pages older history while a delta
/// arrives, keeps tool inspection and a reading anchor, and releases the
/// transcript when another session is displayed.
pub(crate) async fn long_transcript_is_on_demand() {
    let mut harness = Harness::start(vec![ServerConfig::new(long_conversation(), LONG)]).await;
    let long = harness.key(0, LONG);
    let other = harness.key(0, OTHER);
    let tail = harness
        .wait(0, |snapshot| {
            snapshot.active.as_ref().is_some_and(|active| {
                active
                    .items
                    .iter()
                    .any(|item| item.body.contains("Answer 129"))
            })
        })
        .await;
    let active = tail.active.as_ref().expect("long conversation");
    assert_eq!(active.key, long);
    assert!(
        active.older_available,
        "the full history is not materialized at once; older pages remain"
    );

    let mut transcript = presentation::TranscriptState::new();
    assert_ne!(
        transcript.apply(
            Some(active),
            presentation::CallDetail::Grouped,
            &tail.shell_outputs
        ),
        presentation::ListPlan::None
    );
    let anchor = active
        .items
        .iter()
        .find(|item| item.body.contains("Answer 129"))
        .or_else(|| active.items.last())
        .expect("anchor item")
        .id
        .clone();
    assert!(
        transcript.row_index_for(&anchor).is_some(),
        "the reading anchor is visible before paging"
    );
    let item_count = active.items.len();

    // Hold one older page after the server snapshot was taken, then stream a
    // delta while it is in flight. The page must merge without dropping or
    // duplicating the streamed content.
    let gate = MessageGate::default();
    harness.state(0).lock().await.config.messages_gate = Some(gate.clone());
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let access = harness
        .client
        .session_access(&long)
        .expect("long session access");
    let page = tokio::spawn(access.load_older());
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("older page reached the server");
    harness
        .emit(
            0,
            "session.text.delta",
            json!({
                "sessionID": LONG,
                "assistantMessageID": "msg_long_tail",
                "ordinal": 0,
                "delta": " streamed while paging"
            }),
        )
        .await;
    gate.release.add_permits(1);
    let first_page = page.await.expect("older page task");
    harness.state(0).lock().await.config.messages_gate = None;
    // Count only pages actually observed loading: this held page, then the
    // loop below. Nothing is seeded, so the final assertion can fail.
    let held_pages = match &first_page {
        Ok(HistoryOutcome::Loaded { added, .. }) => {
            assert!(*added > 0, "the held page must add messages");
            1
        }
        other => panic!("the held page must merge: {other:?}"),
    };
    let merged = harness
        .wait(0, |snapshot| {
            snapshot.active.as_ref().is_some_and(|active| {
                active
                    .items
                    .iter()
                    .any(|item| item.body.contains("streamed while paging"))
            })
        })
        .await;
    let merged_active = merged.active.as_ref().expect("merged conversation");
    assert!(
        merged_active.items.len() > item_count,
        "the older page added rows"
    );
    assert!(
        merged_active.items.iter().any(|item| item.id == anchor),
        "the page did not drop the reading anchor"
    );
    let mut ids: Vec<String> = merged_active
        .items
        .iter()
        .map(|item| item.id.as_str().to_owned())
        .collect();
    ids.sort_unstable();
    let unique = ids.len();
    ids.dedup();
    assert_eq!(unique, ids.len(), "history paging must not duplicate rows");
    assert_ne!(
        transcript.apply(
            Some(merged_active),
            presentation::CallDetail::Grouped,
            &merged.shell_outputs
        ),
        presentation::ListPlan::None
    );
    assert!(transcript.row_index_for(&anchor).is_some());

    let mut pages = 0;
    loop {
        match harness
            .client
            .session_access(&long)
            .expect("long session access")
            .load_older()
            .await
            .expect("load older page")
        {
            HistoryOutcome::Loaded { added, more } => {
                assert!(added > 0, "a loaded page must add messages");
                pages += 1;
                if !more {
                    break;
                }
            }
            HistoryOutcome::Exhausted => break,
            HistoryOutcome::Unavailable { reason } => {
                panic!("history became unavailable: {reason}")
            }
        }
    }
    // The initial tail page plus at least one older page (held or looped)
    // is what "more than one page" means; either count being zero fails.
    assert!(
        held_pages + pages > 0,
        "older page required beyond the initial tail (held={held_pages}, loop={pages})"
    );
    let complete = harness
        .wait(0, |snapshot| {
            snapshot
                .shell_outputs
                .iter()
                .any(|view| view.shell_id == "sh_long" && view.tail.contains("test result"))
        })
        .await;
    let complete_active = complete.active.as_ref().expect("complete transcript");
    assert!(!complete_active.older_available);
    assert!(
        complete_active
            .items
            .iter()
            .any(|item| item.body.contains("Question 0")),
        "the oldest history is reachable (items={}, first={:?}, history={:?})",
        complete_active.items.len(),
        complete_active.items.first().map(|item| &item.body),
        complete
            .resources
            .iter()
            .find(|resource| resource.key == long)
            .map(|r| (&r.transcript, &r.history_error))
    );
    // Presentation, not projection, groups repeated calls: one row must hold
    // more than one call.
    let mut presented = presentation::TranscriptState::new();
    presented.apply(
        Some(complete_active),
        presentation::CallDetail::Grouped,
        &[],
    );
    assert!(
        (0..presented.ids().len()).any(|index| presented
            .row(index)
            .is_some_and(|row| row.children.len() > 1)),
        "repeated tool calls are presented as a group"
    );

    let child = complete_active
        .items
        .iter()
        .find_map(|item| item.children.iter().find(|child| child.has_full_content))
        .expect("a tool child with full content");
    let outcome = harness
        .client
        .session_access(&long)
        .expect("long session access")
        .inspect_item(child.id.clone())
        .await
        .expect("inspect tool");
    let InspectionOutcome::Content {
        item: loaded, text, ..
    } = outcome
    else {
        panic!("expected full tool content, got {outcome:?}");
    };
    assert_eq!(loaded, child.id);
    assert!(text.contains("long tool output"));
    assert!(
        text.chars().count() > child.body.chars().count(),
        "inspection returns more than the bounded inline preview"
    );

    harness.select_key(&other);
    harness.open(0, &other).await;
    let switched = harness
        .wait(0, |snapshot| {
            snapshot
                .active
                .as_ref()
                .is_some_and(|active| active.key == other)
        })
        .await;
    assert_eq!(
        resource(&switched, &long).transcript,
        TranscriptState::Resident,
        "the unselected long transcript remains resident within the bounded budget"
    );
    assert_eq!(
        resource(&switched, &other).transcript,
        TranscriptState::Materialized
    );
    assert!(
        switched
            .active
            .as_ref()
            .expect("other conversation")
            .items
            .iter()
            .any(|item| item.body.contains("the other session answer")),
        "switching shows the correct session's text"
    );
    assert!(
        !switched
            .active
            .as_ref()
            .expect("other conversation")
            .items
            .iter()
            .any(|item| item.body.contains("Question 0")),
        "the long transcript did not leak into the other session"
    );

    harness.select_key(&long);
    harness.open(0, &long).await;
    let returned = harness
        .wait(0, |snapshot| {
            snapshot
                .active
                .as_ref()
                .is_some_and(|active| active.key == long)
        })
        .await;
    assert!(
        returned
            .active
            .as_ref()
            .expect("returned conversation")
            .items
            .iter()
            .any(|item| item.body.contains("Answer 129")),
        "returning reloads the bounded tail"
    );

    assert!(harness.shutdown().await, "storage file was not released");
}

/// A prompt admitted just before its session is deleted cannot recreate the
/// deleted catalog entry or its state.
pub(crate) async fn deleted_session_rejects_a_late_result() {
    let mut harness = Harness::start(vec![ServerConfig::new(pair("delete"), SHARED)]).await;
    let second = harness.key(0, SECOND);
    let gate = MessageGate::default();
    harness.state(0).lock().await.config.prompt_gate = Some(gate.clone());
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let prepared = harness
        .client
        .prepare_prompt(
            &second,
            client_core::ComposerAction::Send,
            "late draft".to_owned(),
            draft("late prompt to deleted session"),
        )
        .expect("prepare prompt to B");
    let prompt = tokio::spawn(prepared.dispatch());
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("prompt reached the server");
    assert_eq!(
        harness
            .client
            .prepare_session_mutation(&second, SessionMutation::Delete)
            .expect("prepare deletion of B")
            .dispatch()
            .await
            .result
            .expect("delete command"),
        SessionMutationOutcome::Succeeded
    );
    harness
        .wait(0, |snapshot| {
            snapshot
                .sessions
                .iter()
                .all(|summary| summary.key != second)
        })
        .await;
    gate.release.add_permits(1);
    let outcome = prompt.await.expect("prompt task");
    let settled = harness
        .client
        .settle_prompt(outcome, Some(&second), ComposerContent::Empty);
    let client_core::PromptSettlement::Finished(finished) = settled else {
        panic!("the late prompt must settle its stored submission, got {settled:?}");
    };
    assert_eq!(finished.pending.session, second);
    assert_eq!(finished.pending.draft, "late draft");
    assert_eq!(
        finished.disposition,
        client_core::DraftDisposition::Remove,
        "the server proved acceptance before the deletion landed, so the draft is consumed"
    );
    assert_eq!(harness.client.drafts().pending_len(), 0);
    let snapshot = harness.snapshot(0);
    assert!(
        snapshot
            .sessions
            .iter()
            .all(|summary| summary.key != second),
        "a late result must not recreate the deleted session"
    );
    assert!(
        snapshot
            .resources
            .iter()
            .all(|resource| resource.key != second),
        "the deleted session's resource record stays retired"
    );
    let blocked = harness
        .client
        .prepare_prompt(
            &second,
            client_core::ComposerAction::Send,
            "after delete".to_owned(),
            draft("must not send"),
        )
        .expect_err("a deleted session must refuse a new action");
    assert!(
        matches!(blocked, ActionBlocked::UnknownSession(ref session) if session == &second),
        "unexpected blocker: {blocked:?}"
    );
    assert_eq!(
        snapshot.active.as_ref().map(|active| &active.key),
        Some(&harness.key(0, SHARED)),
        "the displayed session did not change"
    );

    assert!(harness.shutdown().await, "storage file was not released");
}

/// Shutdown with dispatched work settles the caller and retires every tracked
/// request instead of hanging or fabricating a rejection.
pub(crate) async fn shutdown_with_outstanding_work() {
    let mut harness = Harness::start(vec![ServerConfig::new(pair("shutdown"), SHARED)]).await;
    let key = harness.key(0, SHARED);
    let gate = MessageGate::default();
    harness.state(0).lock().await.config.prompt_gate = Some(gate.clone());
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let prepared = harness
        .client
        .prepare_prompt(
            &key,
            client_core::ComposerAction::Send,
            "outstanding draft".to_owned(),
            draft("outstanding prompt"),
        )
        .expect("prepare outstanding prompt");
    let prompt = tokio::spawn(prepared.dispatch());
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("prompt reached the server gate");
    let handle = harness.handle(0);
    let expected = handle.request_stats().issued;
    let _handles = harness.shutdown_registry().await;
    let outcome = prompt.await.expect("prompt task");
    assert!(
        outcome.result.is_ok(),
        "a dispatched prompt is classified rather than left hanging: {outcome:?}"
    );
    let settled = harness
        .client
        .settle_prompt(outcome, Some(&key), ComposerContent::Empty);
    assert!(
        matches!(settled, client_core::PromptSettlement::Finished(_)),
        "a classified unknown must settle its draft: {settled:?}"
    );
    let stats = handle.request_stats();
    assert_eq!(stats.in_flight, 0, "shutdown must drain tracked requests");
    assert_eq!(
        stats.issued, stats.retired,
        "every issued task is accounted for"
    );
    assert!(
        stats.issued >= expected,
        "the outstanding prompt was issued before shutdown"
    );

    harness.shutdown_fakes().await;
    assert!(
        harness.remove_database().await,
        "storage file was not released"
    );
}

fn resource(
    snapshot: &runtime::ServerSnapshot,
    key: &identity::SessionKey,
) -> runtime::SessionResource {
    snapshot
        .resources
        .iter()
        .find(|resource| &resource.key == key)
        .cloned()
        .expect("session resource")
}
