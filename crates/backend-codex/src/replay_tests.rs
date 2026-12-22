//! Recorded 0.168.0 exchanges replayed through the live path. What it shows
//! must equal what the same completed items give as stored history.

use std::sync::Arc;

use harness_api::ConversationChange;
use harness_api::ConversationEntry;
use harness_api::DataValue;
use harness_api::HistoryRecord;
use harness_api::TextKind;
use identity::ConnectionEpoch;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use serde_json::json;
use serde_json::Value;

use crate::incoming::Incoming;
use crate::items;
use crate::replies::decision;
use crate::rpc::Handler;
use crate::state::Shared;
use crate::wire::Turn;

const TRACES: [(&str, &str); 4] = [
    (
        "conversation",
        include_str!("../../../fixtures/codex/traces/conversation.jsonl"),
    ),
    (
        "reasoning",
        include_str!("../../../fixtures/codex/traces/reasoning.jsonl"),
    ),
    (
        "approval-command",
        include_str!("../../../fixtures/codex/traces/approval-command.jsonl"),
    ),
    (
        "approval-file-change",
        include_str!("../../../fixtures/codex/traces/approval-file-change.jsonl"),
    ),
];

fn upsert(entries: &mut Vec<ConversationEntry>, entry: ConversationEntry) {
    match entries.iter_mut().find(|old| old.item() == entry.item()) {
        Some(old) => *old = entry,
        None => entries.push(entry),
    }
}

fn keep(entries: &mut Vec<ConversationEntry>, record: Option<HistoryRecord>) {
    if let Some(HistoryRecord::Entry(entry)) = record {
        upsert(entries, *entry);
    }
}

#[test]
fn mcp_progress_qualifies_reused_items_by_turn() {
    let (shared, mut events) = Shared::new(ServerId::new(), ConnectionEpoch::new(1));
    let incoming = Incoming(Arc::new(shared));
    for turn in ["first-turn", "second-turn"] {
        incoming.notification(
            "item/mcpToolCall/progress",
            json!({
                "threadId": "thread",
                "turnId": turn,
                "itemId": "same-item",
                "message": "Reading records",
            }),
        );
        let event = events
            .try_recv()
            .expect("progress notification")
            .expect("valid event");
        let content = event.content.expect("transcript update");
        assert_eq!(content.message.as_str(), format!("{turn}:same-item"));
        let change = content.event.expect("valid update").expect("typed update");
        let ConversationChange::ToolProgress {
            target, metadata, ..
        } = change.change()
        else {
            panic!("expected tool progress");
        };
        assert_eq!(target.native(), "same-item");
        assert_eq!(
            metadata,
            &DataValue::Object(
                [("progress".into(), DataValue::Text("Reading records".into()))].into(),
            ),
        );
    }
}

#[test]
fn a_broken_item_completed_leaves_one_diagnostic_and_asks_for_a_refresh() {
    let (shared, mut events) = Shared::new(ServerId::new(), ConnectionEpoch::new(1));
    let incoming = Incoming(Arc::new(shared));
    let session = SessionId::try_new("thread").expect("session id");

    // No turnId or item: a known notification whose payload does not decode.
    incoming.notification("item/completed", json!({ "threadId": "thread" }));
    let diagnostic = events
        .try_recv()
        .expect("one diagnostic")
        .expect("valid event");
    assert!(
        matches!(
            &diagnostic.change,
            harness_api::ServerChange::SessionDiagnostic {
                session: named,
                diagnostic,
            } if named == &session && diagnostic.excerpt().contains("item/completed")
        ),
        "got {:?}",
        diagnostic.change
    );
    let refresh = events
        .try_recv()
        .expect("one refresh request")
        .expect("valid event");
    assert_eq!(refresh.change, harness_api::ServerChange::Reload);

    // The same broken method again is bounded to the one report.
    incoming.notification("item/completed", json!({ "threadId": "thread" }));
    assert!(events.try_recv().is_err());
}

#[test]
fn a_well_formed_delta_refused_by_identity_validation_leaves_no_diagnostic() {
    let (shared, mut events) = Shared::new(ServerId::new(), ConnectionEpoch::new(1));
    let incoming = Incoming(Arc::new(shared));
    // Every required field is present with the right type; the empty item id
    // is refused by identity validation, not a malformed payload.
    incoming.notification(
        "item/agentMessage/delta",
        json!({ "threadId": "thread", "turnId": "turn", "itemId": "", "delta": "x" }),
    );
    assert!(
        events.try_recv().is_err(),
        "a well-formed notification refused later stays silent"
    );
}

#[test]
fn a_delta_missing_a_required_field_leaves_a_diagnostic_and_refresh() {
    let (shared, mut events) = Shared::new(ServerId::new(), ConnectionEpoch::new(1));
    let incoming = Incoming(Arc::new(shared));
    incoming.notification(
        "item/agentMessage/delta",
        json!({ "threadId": "thread", "turnId": "turn", "itemId": "item" }),
    );
    let diagnostic = events
        .try_recv()
        .expect("one diagnostic")
        .expect("valid event");
    assert!(
        matches!(
            &diagnostic.change,
            harness_api::ServerChange::SessionDiagnostic { diagnostic, .. }
                if diagnostic.excerpt().contains("item/agentMessage/delta")
        ),
        "got {:?}",
        diagnostic.change
    );
    let refresh = events
        .try_recv()
        .expect("one refresh request")
        .expect("valid event");
    assert_eq!(refresh.change, harness_api::ServerChange::Reload);
}

#[test]
fn command_output_deltas_reach_the_tool_as_tool_output() {
    let (shared, mut events) = Shared::new(ServerId::new(), ConnectionEpoch::new(1));
    let incoming = Incoming(Arc::new(shared));
    incoming.notification(
        "item/commandExecution/outputDelta",
        json!({
            "threadId": "thread",
            "turnId": "turn",
            "itemId": "command",
            "delta": "building crate\n",
        }),
    );
    let event = events
        .try_recv()
        .expect("output delta notification")
        .expect("valid event");
    let content = event.content.expect("transcript update");
    let change = content.event.expect("valid update").expect("typed update");
    let ConversationChange::ToolOutputDelta { target, delta } = change.change() else {
        panic!("expected tool output delta");
    };
    assert_eq!(target.native(), "command");
    assert_eq!(delta, "building crate\n");
}

#[test]
fn a_patch_update_after_item_completion_cannot_replace_the_final_entry() {
    let (shared, mut events) = Shared::new(ServerId::new(), ConnectionEpoch::new(1));
    let incoming = Incoming(Arc::new(shared));
    let initial = json!({
        "threadId": "thread",
        "turnId": "turn",
        "item": { "type": "fileChange", "id": "edit", "status": "inProgress", "changes": [] }
    });
    let update = json!({
        "threadId": "thread",
        "turnId": "turn",
        "itemId": "edit",
        "changes": [{ "path": "example.txt", "kind": { "type": "add" }, "diff": "contents" }]
    });
    incoming.notification("item/started", initial.clone());
    incoming.notification("item/fileChange/patchUpdated", update.clone());
    let mut final_item = initial;
    final_item["item"]["status"] = json!("completed");
    final_item["item"]["changes"] = update["changes"].clone();
    incoming.notification("item/completed", final_item);
    incoming.notification("item/fileChange/patchUpdated", update);

    let mut content = Vec::new();
    while let Ok(event) = events.try_recv() {
        if let Some(update) = event.expect("valid event").content {
            content.push(
                update
                    .event
                    .expect("decodable update")
                    .expect("typed event"),
            );
        }
    }
    let [_, live, final_event] = content.as_slice() else {
        panic!("expected start, live patch, and completion");
    };
    assert!(matches!(
        live.change(),
        ConversationChange::EntryReplaced(_)
    ));
    assert!(matches!(
        final_event.change(),
        ConversationChange::EntryReplaced(_)
    ));
    assert_ne!(live, final_event);
}

#[test]
fn recorded_traces_stream_to_their_history() {
    for (name, trace) in TRACES {
        let (shared, mut events) = Shared::new(ServerId::new(), ConnectionEpoch::new(1));
        let shared = Arc::new(shared);
        let incoming = Incoming(Arc::clone(&shared));
        let mut live = Vec::new();
        let mut stored = Vec::new();
        let mut answers = String::new();
        // The decision the recorded client actually sent, per request id,
        // so replies::decision is checked against the trace itself.
        // (Answering end-to-end needs a live Rpc; decision() is the pure
        // mapping replies sends through it.)
        let mut client_decisions: std::collections::HashMap<String, String> =
            std::collections::HashMap::new();
        for raw in trace.lines() {
            let raw: Value = serde_json::from_str(raw).unwrap();
            if raw["from"] == "client" {
                if let Some(word) = raw["message"]["result"]["decision"].as_str() {
                    client_decisions.insert(raw["message"]["id"].to_string(), word.to_owned());
                }
            }
        }
        for line in trace.lines() {
            let line: Value = serde_json::from_str(line).unwrap();
            let message = &line["message"];
            let Some(method) = message["method"].as_str() else {
                continue;
            };
            if line["from"] != "server" {
                continue;
            }
            if message.get("id").is_some() {
                // A server request: hold it open as the live path does,
                // and check the decisions it was narrowed to.
                if message["method"].as_str() == Some("item/commandExecution/requestApproval") {
                    let held = incoming.request(
                        message["id"].clone(),
                        "item/commandExecution/requestApproval",
                        message["params"].clone(),
                    );
                    assert!(held.is_none(), "{name}: approval must be held open");
                    let inner = shared.lock();
                    assert_eq!(inner.requests.len(), 1, "{name}");
                    let open = inner.requests.values().next().expect("open request");
                    let crate::state::Ask::Approval(request, reject) = &open.ask else {
                        panic!("{name}: expected an approval ask");
                    };
                    assert_eq!(
                        *reject, "cancel",
                        "{name}: cancel is the only reject offered"
                    );
                    assert!(
                        !request
                            .decisions
                            .contains(&harness_api::PermissionReply::Always),
                        "{name}: acceptForSession was not offered as Always"
                    );
                    assert!(
                        request
                            .decisions
                            .contains(&harness_api::PermissionReply::Once),
                        "{name}"
                    );
                    let offered: Vec<&str> = message["params"]["availableDecisions"]
                        .as_array()
                        .expect("availableDecisions")
                        .iter()
                        .filter_map(Value::as_str)
                        .collect();
                    assert!(offered.contains(&"accept"), "{name}: {offered:?}");
                    assert!(!offered.contains(&"acceptForSession"), "{name}");
                    let recorded = client_decisions
                        .get(&message["id"].to_string())
                        .expect("recorded client decision");
                    // The recorded client sent "decline" although Codex offered
                    // only "cancel" as a string decision; the adapter must
                    // never send an unoffered word, so Reject maps to cancel.
                    assert!(!offered.contains(&"decline"), "{name}");
                    assert_eq!(recorded, "decline", "{name}: recorded mock reply");
                    assert_eq!(
                        decision(harness_api::PermissionReply::Reject, &open.ask),
                        Some(json!({"decision": "cancel"})),
                        "{name}: reject maps to the offered reject word"
                    );
                    assert_eq!(
                        decision(harness_api::PermissionReply::Once, &open.ask),
                        Some(json!({"decision": "accept"})),
                        "{name}"
                    );
                    assert_eq!(
                        decision(harness_api::PermissionReply::Always, &open.ask),
                        None,
                        "{name}: acceptForSession never offered"
                    );
                    drop(inner);
                } else if message["method"].as_str() == Some("item/fileChange/requestApproval") {
                    let held = incoming.request(
                        message["id"].clone(),
                        "item/fileChange/requestApproval",
                        message["params"].clone(),
                    );
                    assert!(held.is_none(), "{name}: approval must be held open");
                    let inner = shared.lock();
                    let open = inner.requests.values().next().expect("open request");
                    let crate::state::Ask::Approval(request, reject) = &open.ask else {
                        panic!("{name}: expected an approval ask");
                    };
                    // No availableDecisions in the trace: the default decline applies.
                    assert_eq!(*reject, "decline", "{name}");
                    assert!(
                        request
                            .decisions
                            .contains(&harness_api::PermissionReply::Always),
                        "{name}"
                    );
                    assert!(
                        message["params"].get("availableDecisions").is_none(),
                        "{name}"
                    );
                    let recorded = client_decisions
                        .get(&message["id"].to_string())
                        .expect("recorded client decision");
                    assert_eq!(
                        decision(harness_api::PermissionReply::Reject, &open.ask),
                        Some(json!({"decision": recorded})),
                        "{name}: default reject maps to recorded word"
                    );
                    assert_eq!(
                        decision(harness_api::PermissionReply::Always, &open.ask),
                        Some(json!({"decision": "acceptForSession"})),
                        "{name}"
                    );
                }
                continue;
            }
            let params = message["params"].clone();
            incoming.notification(method, params.clone());
            if let Some(thread) = params["threadId"].as_str() {
                let id = SessionId::try_new(thread).unwrap();
                let key = SessionKey::new(shared.server, id);
                if method == "item/completed" {
                    let turn = params["turnId"].as_str().unwrap();
                    let item = params["item"].clone();
                    keep(&mut stored, items::item_record(&key, turn, item));
                }
                if method == "turn/completed" {
                    let turn: Turn = serde_json::from_value(params["turn"].clone()).unwrap();
                    let end = items::turn_end(&key, &turn);
                    keep(
                        &mut stored,
                        end.map(|end| HistoryRecord::Entry(Box::new(end))),
                    );
                }
            }
            while let Ok(event) = events.try_recv() {
                let Some(update) = event.unwrap().content else {
                    continue;
                };
                match update.event.unwrap().unwrap().change() {
                    ConversationChange::EntryStarted(entry)
                    | ConversationChange::EntryReplaced(entry) => {
                        upsert(&mut live, entry.clone());
                    }
                    ConversationChange::TextDelta {
                        kind: TextKind::Answer,
                        delta,
                        ..
                    } => answers.push_str(delta),
                    _ => {}
                }
            }
        }
        assert!(!stored.is_empty(), "{name}");
        assert_eq!(live, stored, "{name}");
        // Every streamed fragment ends up in the stored text.
        let text = format!(
            "{:?}",
            stored.iter().map(|e| &e.content).collect::<Vec<_>>()
        );
        if !answers.is_empty() {
            let quoted = format!("{answers:?}");
            assert!(text.contains(quoted.trim_matches('"')), "{name}: {quoted}");
        }
    }
}

#[test]
fn the_recorded_0179_handshake_decodes_with_the_committed_wire_types() {
    let trace = include_str!("../../../fixtures/codex/traces/handshake-0.179.0.jsonl");
    let (mut initialized, mut account, mut listed) = (false, false, false);
    for line in trace.lines() {
        let line: Value = serde_json::from_str(line).unwrap();
        if line["from"] != "server" {
            continue;
        }
        let message = &line["message"];
        // The unprompted remote-control notification has no id and is skipped.
        match message["id"].as_u64() {
            Some(1) => {
                let version = crate::process::handshake_version(message["result"].clone())
                    .expect("the recorded initialize decodes");
                assert_eq!(version, "0.179.0");
                initialized = true;
            }
            Some(2) => {
                let read: crate::wire::Account =
                    serde_json::from_value(message["result"].clone()).expect("account");
                assert!(!read.requires_openai_auth);
                assert!(read.account.is_none());
                account = true;
            }
            Some(3) => {
                let page: crate::wire::Page<crate::wire::Thread> =
                    serde_json::from_value(message["result"].clone()).expect("thread list");
                assert!(!page.data.is_empty());
                assert!(page.data.iter().all(|thread| !thread.cwd.is_empty()));
                listed = true;
            }
            _ => {}
        }
    }
    assert_eq!((initialized, account, listed), (true, true, true));
}

/// `cargo test -p backend-codex --release -- --ignored --nocapture`
#[test]
#[ignore = "a measurement, not a check"]
fn measure_100_text_deltas() {
    let (shared, mut events) = Shared::new(ServerId::new(), ConnectionEpoch::new(1));
    let incoming = Incoming(Arc::new(shared));
    let params = serde_json::json!({
        "threadId": "thread", "turnId": "turn", "itemId": "msg", "delta": " token",
    });
    let mut samples: Vec<_> = (0..200)
        .map(|_| {
            let batch = vec![params.clone(); 100];
            let started = std::time::Instant::now();
            for params in batch {
                incoming.notification("item/agentMessage/delta", params);
                events.try_recv().unwrap().unwrap();
            }
            started.elapsed()
        })
        .collect();
    samples.sort();
    println!("p50 {:?}, p95 {:?}", samples[100], samples[190]);
}

#[test]
#[ignore = "a measurement, not a check"]
fn measure_10k_item_history() {
    let id = SessionId::try_new("thread").unwrap();
    let key = SessionKey::new(ServerId::new(), id);
    let turns: Vec<Turn> = (0..1_000)
        .map(|turn| {
            let items: Vec<Value> = (0..10)
                .map(|item| {
                    serde_json::json!({"type": "agentMessage", "id": format!("m{item}"),
                        "text": "A line of an answer long enough to wrap once."})
                })
                .collect();
            let raw = serde_json::json!({"id": format!("t{turn}"),
                "status": "completed", "items": items});
            serde_json::from_value(raw).unwrap()
        })
        .collect();
    let started = std::time::Instant::now();
    let records: usize = turns
        .into_iter()
        .map(|turn| items::turn_records(&key, turn).len())
        .sum();
    println!("{records} records in {:?}", started.elapsed());
}
