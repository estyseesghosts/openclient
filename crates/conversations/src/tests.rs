use super::*;
use harness_api::{
    AssistantContent, ContentPart, ConversationChange, ConversationEntry, ConversationEvent,
    ConversationTime, DataValue, EntryContent, ItemId, MessageId, NativeEventId, PartId,
    PartTarget, TextKind, ToolContent, ToolState, ToolTarget,
};
use identity::{ServerId, SessionId, SessionKey};

fn session() -> SessionKey {
    SessionKey::new(ServerId::new(), SessionId::try_new("ses_1").unwrap())
}
fn item(session: &SessionKey, id: &str) -> ItemId {
    ItemId::try_new(session.clone(), None, id).unwrap()
}
fn message(session: &SessionKey, id: &str) -> MessageId {
    MessageId::try_new(session.clone(), id).unwrap()
}
fn entry(session: &SessionKey, id: &str, content: EntryContent) -> ConversationEntry {
    ConversationEntry::new(
        item(session, id),
        Some(message(session, id)),
        ConversationTime {
            created: Some(1.0),
            ..ConversationTime::default()
        },
        content,
    )
    .unwrap()
}
fn user(session: &SessionKey, id: &str, text: &str) -> ConversationEntry {
    entry(
        session,
        id,
        EntryContent::User {
            text: text.into(),
            attachments: Vec::new(),
        },
    )
}
fn assistant(session: &SessionKey, id: &str, text: &str) -> ConversationEntry {
    entry(
        session,
        id,
        EntryContent::Assistant(Box::new(AssistantContent {
            part_ids: Vec::new(),
            agent: None,
            model: None,
            parts: vec![ContentPart::Text(text.into())],
            finish: None,
            raw_finish: None,
            error: None,
            cost: None,
            usage: None,
        })),
    )
}
fn part_id(native: &str) -> PartId {
    PartId::try_new(native).expect("valid test part id")
}

fn target(session: &SessionKey, kind: &str, ordinal: u64) -> PartTarget {
    PartTarget::new(
        item(session, "msg_1"),
        Some(message(session, "msg_1")),
        part_id(&format!("msg_1/{kind}/{ordinal}")),
        ordinal,
    )
    .unwrap()
}
fn event(session: &SessionKey, id: &str, change: ConversationChange) -> ConversationEvent {
    ConversationEvent::new(
        Some(NativeEventId::try_new(session.clone(), id).unwrap()),
        change,
    )
    .unwrap()
}
fn delta(session: &SessionKey, id: &str, ordinal: u64, value: &str) -> ConversationEvent {
    event(
        session,
        id,
        ConversationChange::TextDelta {
            target: target(session, "text", ordinal),
            kind: TextKind::Answer,
            delta: value.into(),
        },
    )
}
fn streamed_text(session: &SessionKey, evt: &str, part: &str, value: &str) -> ConversationEvent {
    event(
        session,
        evt,
        ConversationChange::TextDelta {
            target: PartTarget::new(
                item(session, "msg_1"),
                Some(message(session, "msg_1")),
                part_id(part),
                0,
            )
            .unwrap(),
            kind: TextKind::Answer,
            delta: value.into(),
        },
    )
}

fn committed_text(session: &SessionKey, text: &str, part_ids: &[&str]) -> ConversationEntry {
    entry(
        session,
        "msg_1",
        EntryContent::Assistant(Box::new(AssistantContent {
            part_ids: part_ids.iter().map(|id| part_id(id)).collect(),
            agent: None,
            model: None,
            parts: vec![ContentPart::Text(text.into())],
            finish: None,
            raw_finish: None,
            error: None,
            cost: None,
            usage: None,
        })),
    )
}

#[test]
fn a_streamed_part_keeps_its_item_and_identity_when_its_message_commits() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    store
        .apply_event(&streamed_text(&s, "evt_1", "msg_1/block/0", "Hel"))
        .unwrap();
    store
        .apply_event(&event(
            &s,
            "evt_2",
            ConversationChange::EntryReplaced(committed_text(&s, "Hello", &["msg_1/block/0"])),
        ))
        .unwrap();
    let item = item(&s, "msg_1");
    let EntryContent::Assistant(content) = &store.message(&item).unwrap().content else {
        panic!("expected assistant content")
    };
    assert_eq!(
        content.parts.len(),
        1,
        "the commit replaces the streamed part in place"
    );
    assert_eq!(
        store.part_slots[&item][&part_id("msg_1/block/0")],
        0,
        "the committed part keeps the streamed identity"
    );
    store
        .apply_event(&streamed_text(&s, "evt_3", "msg_1/block/0", "!"))
        .unwrap();
    let EntryContent::Assistant(content) = &store.message(&item).unwrap().content else {
        panic!("expected assistant content")
    };
    assert_eq!(
        content.parts.len(),
        1,
        "a late fragment extends the same part"
    );
}

#[test]
fn committed_content_without_part_ids_still_resolves_streamed_fragments() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    store
        .apply_event(&event(
            &s,
            "evt_1",
            ConversationChange::EntryReplaced(committed_text(&s, "Hello", &[])),
        ))
        .unwrap();
    store
        .apply_event(&streamed_text(&s, "evt_2", "msg_1/text/0", " there"))
        .unwrap();
    let item = item(&s, "msg_1");
    let EntryContent::Assistant(content) = &store.message(&item).unwrap().content else {
        panic!("expected assistant content")
    };
    assert_eq!(
        content.parts.len(),
        1,
        "old data derives msg_1/text/0 for its first text part"
    );
    assert!(matches!(&content.parts[0], ContentPart::Text(text) if text == "Hello there"));
}

fn assistant_text(store: &ConversationStore) -> Option<&str> {
    let EntryContent::Assistant(assistant) =
        &store.message(&item(store.session(), "msg_1"))?.content
    else {
        return None;
    };
    let ContentPart::Text(text) = assistant.parts.first()? else {
        return None;
    };
    Some(text)
}

#[test]
fn duplicate_event_ids_are_idempotent() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let e = delta(&s, "evt_a", 0, "hello");
    assert!(matches!(
        store.apply_event(&e),
        Ok(EventOutcome::Changed { .. })
    ));
    assert_eq!(
        store.apply_event(&e),
        Ok(EventOutcome::Ignored(IgnoreReason::Duplicate))
    );
    assert_eq!(assistant_text(&store), Some("hello"));
}
#[test]
fn equal_snapshot_does_not_duplicate_or_replace_rows() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let page = vec![user(&s, "msg_0", "hello"), assistant(&s, "msg_1", "answer")];
    assert_eq!(
        store
            .apply_snapshot(store.snapshot_ticket(), page.clone())
            .unwrap(),
        SnapshotOutcome::Applied
    );
    let revision = store.revision();
    assert_eq!(
        store.apply_snapshot(store.snapshot_ticket(), page).unwrap(),
        SnapshotOutcome::Applied
    );
    assert_eq!(store.messages().count(), 2);
    assert_eq!(store.revision(), revision);
}
#[test]
fn tail_reconciliation_keeps_previously_loaded_older_pages() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let tail = assistant(&s, "msg_tail", "tail");
    store
        .apply_snapshot(store.snapshot_ticket(), vec![tail.clone()])
        .unwrap();
    assert_eq!(
        store
            .prepend_history(
                store.snapshot_ticket(),
                vec![assistant(&s, "msg_older", "older")]
            )
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .apply_snapshot(store.snapshot_ticket(), vec![tail])
            .unwrap(),
        SnapshotOutcome::Applied
    );
    assert_eq!(
        store
            .messages()
            .map(|e| e.item().native())
            .collect::<Vec<_>>(),
        ["msg_older", "msg_tail"]
    );
}
#[test]
fn retained_byte_estimate_updates_when_a_streamed_message_changes() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    store
        .apply_snapshot(
            store.snapshot_ticket(),
            vec![assistant(&s, "msg_1", "first")],
        )
        .unwrap();
    let before = store.estimated_retained_bytes();
    store.apply_event(&delta(&s, "evt", 0, " longer")).unwrap();
    let after = store.estimated_retained_bytes();
    assert!(after > before);
    assert_eq!(store.estimated_retained_bytes(), after);
}
#[test]
fn prepending_older_history_skips_boundary_duplicates() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    store
        .apply_snapshot(
            store.snapshot_ticket(),
            vec![user(&s, "current", "q"), assistant(&s, "answer", "a")],
        )
        .unwrap();
    let older = vec![user(&s, "old_q", "q"), assistant(&s, "old_a", "a")];
    assert_eq!(
        store
            .prepend_history(store.snapshot_ticket(), older.clone())
            .unwrap(),
        2
    );
    assert_eq!(
        store
            .prepend_history(store.snapshot_ticket(), older)
            .unwrap(),
        0
    );
    assert_eq!(store.messages().count(), 4);
}
#[test]
fn a_delivered_message_lands_ahead_of_rows_that_streamed_meanwhile() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    store
        .apply_snapshot(store.snapshot_ticket(), vec![user(&s, "first", "first")])
        .unwrap();
    let anchor = store.last_message_id();
    store
        .apply_event(&delta(&s, "delta", 0, "streaming"))
        .unwrap();
    let delivered = user(&s, "delivered", "delivered");
    assert!(store
        .insert_authoritative(store.snapshot_ticket(), delivered.clone(), anchor.as_ref())
        .unwrap());
    assert!(!store
        .insert_authoritative(store.snapshot_ticket(), delivered, anchor.as_ref())
        .unwrap());
    assert_eq!(
        store
            .messages()
            .map(|e| e.item().native())
            .collect::<Vec<_>>(),
        ["first", "delivered", "msg_1"]
    );
}
#[test]
fn a_delivered_message_appends_when_its_anchor_is_gone() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    store
        .apply_snapshot(store.snapshot_ticket(), vec![user(&s, "first", "first")])
        .unwrap();
    assert!(store
        .insert_authoritative(
            store.snapshot_ticket(),
            user(&s, "delivered", "delivered"),
            None
        )
        .unwrap());
    assert_eq!(store.last_message_id().unwrap().native(), "delivered");
}
#[test]
fn an_identical_newer_local_row_does_not_require_reconciliation() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let first = user(&s, "first", "first");
    store
        .apply_snapshot(store.snapshot_ticket(), vec![first.clone()])
        .unwrap();
    let ticket = store.snapshot_ticket();
    let delivered = user(&s, "delivered", "mine");
    let anchor = store.last_message_id();
    store
        .insert_authoritative(store.snapshot_ticket(), delivered.clone(), anchor.as_ref())
        .unwrap();
    assert_eq!(
        store
            .apply_snapshot(ticket, vec![first, delivered])
            .unwrap(),
        SnapshotOutcome::Applied
    );
    assert!(!store.requires_reconciliation());
}
#[test]
fn a_delta_to_an_existing_row_is_newer_than_a_stale_page() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let page = vec![user(&s, "q", "q"), assistant(&s, "msg_1", "answer")];
    store
        .apply_snapshot(store.snapshot_ticket(), page.clone())
        .unwrap();
    let ticket = store.snapshot_ticket();
    store.apply_event(&delta(&s, "delta", 0, " more")).unwrap();
    assert_eq!(
        store.apply_snapshot(ticket, page).unwrap(),
        SnapshotOutcome::MergedWithNewerLocalState
    );
    assert_eq!(assistant_text(&store), Some("answer more"));
    assert!(store.requires_reconciliation());
}
fn live_delta(session: &SessionKey, value: &str) -> ConversationEvent {
    ConversationEvent::new(
        None,
        ConversationChange::TextDelta {
            target: target(session, "text", 0),
            kind: TextKind::Answer,
            delta: value.into(),
        },
    )
    .unwrap()
}
/// A server that records only finished messages answers a read made during a
/// turn without the message being written. The text on screen must stay.
#[test]
fn a_page_without_the_message_being_streamed_keeps_it() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let question = user(&s, "q", "q");
    store.apply_event(&live_delta(&s, "hel")).unwrap();
    // The read starts after the text arrived, so the ticket is newer than it.
    assert_eq!(
        store
            .apply_snapshot(store.snapshot_ticket(), vec![question.clone()])
            .unwrap(),
        SnapshotOutcome::Applied
    );
    assert!(!store.requires_reconciliation());
    store.apply_event(&live_delta(&s, "lo")).unwrap();
    assert_eq!(assistant_text(&store), Some("hello"));

    // Once a page has carried the finished message, pages decide again.
    let finished = assistant(&s, "msg_1", "hello there");
    store
        .apply_snapshot(store.snapshot_ticket(), vec![question.clone(), finished])
        .unwrap();
    assert_eq!(assistant_text(&store), Some("hello there"));
    store
        .apply_snapshot(store.snapshot_ticket(), vec![question])
        .unwrap();
    assert_eq!(assistant_text(&store), None);
}
/// A stream names its parts itself. Merging a page must not rename them, or
/// the next fragment starts a second copy of the text.
#[test]
fn merging_a_page_keeps_the_parts_of_a_message_still_streaming() {
    let s = session();
    let fragment = |value: &str| {
        ConversationEvent::new(
            None,
            ConversationChange::TextDelta {
                target: PartTarget::new(
                    item(&s, "msg_1"),
                    Some(message(&s, "msg_1")),
                    part_id("msg_1/block/0"),
                    0,
                )
                .unwrap(),
                kind: TextKind::Answer,
                delta: value.into(),
            },
        )
        .unwrap()
    };
    let mut store = ConversationStore::new(s.clone());
    store.apply_event(&fragment("a")).unwrap();
    store
        .apply_snapshot(store.snapshot_ticket(), vec![user(&s, "q", "q")])
        .unwrap();
    store.apply_event(&fragment("b")).unwrap();
    store
        .prepend_history(store.snapshot_ticket(), vec![user(&s, "older", "older")])
        .unwrap();
    store.apply_event(&fragment("c")).unwrap();
    let entry = store.message(&item(&s, "msg_1")).unwrap();
    let EntryContent::Assistant(assistant) = &entry.content else {
        panic!("expected an assistant entry");
    };
    assert_eq!(assistant.parts, vec![ContentPart::Text("abc".into())]);
}
#[test]
fn a_stream_that_can_no_longer_finish_yields_to_the_next_page() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    store.apply_event(&live_delta(&s, "half")).unwrap();
    store.end_live_streams();
    store
        .apply_snapshot(store.snapshot_ticket(), vec![user(&s, "q", "q")])
        .unwrap();
    assert_eq!(assistant_text(&store), None);
}
#[test]
fn delayed_snapshot_cannot_overwrite_newer_streamed_text() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let ticket = store.snapshot_ticket();
    store.apply_event(&delta(&s, "delta", 0, "newer")).unwrap();
    assert_eq!(
        store
            .apply_snapshot(
                ticket,
                vec![user(&s, "q", "hello"), assistant(&s, "msg_1", "older")]
            )
            .unwrap(),
        SnapshotOutcome::MergedWithNewerLocalState
    );
    assert_eq!(assistant_text(&store), Some("newer"));
}
#[test]
fn events_from_another_session_are_rejected() {
    let s = session();
    let other = session();
    let mut store = ConversationStore::new(s);
    assert!(matches!(
        store.apply_event(&delta(&other, "wrong", 0, "wrong")),
        Err(ConversationError::WrongSession { .. })
    ));
    assert_eq!(store.messages().count(), 0);
}
#[test]
fn authoritative_end_replaces_partial_text() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    store
        .apply_event(&delta(&s, "start", 0, "partial"))
        .unwrap();
    let end = event(
        &s,
        "end",
        ConversationChange::TextFinalized {
            target: target(&s, "text", 0),
            kind: TextKind::Answer,
            text: "authoritative".into(),
        },
    );
    store.apply_event(&end).unwrap();
    assert_eq!(assistant_text(&store), Some("authoritative"));
}
#[test]
fn usage_revision_tracks_reported_tokens_but_skips_text_deltas() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let before = store.usage_revision();
    store
        .apply_event(&delta(&s, "text", 0, "answer"))
        .expect("text delta applies");
    assert_eq!(store.usage_revision(), before);
    assert!(store.revision() > before);

    let mut changed = store
        .message(&item(&s, "msg_1"))
        .expect("streamed entry")
        .clone();
    let EntryContent::Assistant(content) = &mut changed.content else {
        panic!("expected an assistant entry");
    };
    content.usage = Some(harness_api::Usage {
        input: 23.0,
        ..harness_api::Usage::default()
    });
    store
        .apply_event(&event(
            &s,
            "tokens",
            ConversationChange::EntryReplaced(changed),
        ))
        .expect("usage-only replacement applies");
    assert!(store.usage_revision() > before);
    assert_eq!(assistant_text(&store), Some("answer"));
}

#[test]
fn tool_lifecycle_is_applied_in_order() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let target = ToolTarget::new(item(&s, "msg_1"), message(&s, "msg_1"), "call_1".into()).unwrap();
    for (id, change) in [
        (
            "start",
            ConversationChange::ToolInputStarted {
                target: target.clone(),
                name: "bash".into(),
                kind: harness_api::ToolKind::Shell,
            },
        ),
        (
            "input",
            ConversationChange::ToolInputDelta {
                target: target.clone(),
                delta: "args".into(),
            },
        ),
        (
            "running",
            ConversationChange::ToolCalled {
                target: target.clone(),
                input: DataValue::Text("args".into()),
                executed: true,
            },
        ),
        (
            "output",
            ConversationChange::ToolOutputDelta {
                target: target.clone(),
                delta: "running preview".into(),
            },
        ),
        (
            "done",
            ConversationChange::ToolSucceeded {
                target: target.clone(),
                content: vec![ToolContent::Text("file".into())],
                executed: true,
                summary: None,
            },
        ),
        (
            "late-output",
            ConversationChange::ToolOutputDelta {
                target,
                delta: "late output".into(),
            },
        ),
    ] {
        store.apply_event(&event(&s, id, change)).unwrap();
    }
    let EntryContent::Assistant(assistant) = &store.message(&item(&s, "msg_1")).unwrap().content
    else {
        panic!("assistant")
    };
    let ContentPart::Tool(tool) = &assistant.parts[0] else {
        panic!("tool")
    };
    assert!(tool.executed);
    assert!(matches!(
        &tool.state,
        ToolState::Completed { content, .. } if content == &[ToolContent::Text("file".into())]
    ));
    // The settle keeps what streamed while running and stops streaming; the
    // late delta after the settle is ignored.
    let ToolState::Completed { output, .. } = &tool.state else {
        panic!("completed")
    };
    assert_eq!(
        output.as_ref(),
        Some(&harness_api::ToolOutput {
            text: "running preview".into(),
            truncated: false,
            streaming: false,
        })
    );
}
#[test]
fn tool_children_replace_the_parent_and_stale_targets_error() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let target = ToolTarget::new(item(&s, "msg_1"), message(&s, "msg_1"), "call_1".into()).unwrap();
    store
        .apply_event(&event(
            &s,
            "start",
            ConversationChange::ToolInputStarted {
                target: target.clone(),
                name: "execute".into(),
                kind: harness_api::ToolKind::Code,
            },
        ))
        .unwrap();
    let child = harness_api::ToolCall {
        delegate: None,
        input_target: Default::default(),
        title: None,
        summary: None,
        kind: harness_api::ToolKind::Read,
        id: "child_1".into(),
        name: "read".into(),
        executed: true,
        state: ToolState::Running {
            output: None,
            input: DataValue::Null,
            metadata: DataValue::Null,
        },
        time: ConversationTime::default(),
        children: Vec::new(),
        changes: Vec::new(),
    };
    store
        .apply_event(&event(
            &s,
            "children",
            ConversationChange::ToolChildrenReplaced {
                target: target.clone(),
                children: vec![child.clone()],
            },
        ))
        .unwrap();
    let children_of = |store: &ConversationStore| {
        let EntryContent::Assistant(assistant) =
            &store.message(&item(&s, "msg_1")).unwrap().content
        else {
            panic!("assistant")
        };
        let ContentPart::Tool(tool) = &assistant.parts[0] else {
            panic!("tool")
        };
        tool.children.clone()
    };
    assert_eq!(children_of(&store), vec![child.clone()]);
    // Replacing with the same children changes nothing.
    assert!(matches!(
        store.apply_event(&event(
            &s,
            "children-again",
            ConversationChange::ToolChildrenReplaced {
                target: target.clone(),
                children: vec![child.clone()],
            },
        )),
        Ok(EventOutcome::Ignored(IgnoreReason::Inconsistent))
    ));
    // Replacement is wholesale: an empty list clears the previous children.
    store
        .apply_event(&event(
            &s,
            "children-clear",
            ConversationChange::ToolChildrenReplaced {
                target,
                children: Vec::new(),
            },
        ))
        .unwrap();
    assert!(children_of(&store).is_empty());
    // A stale tool target behaves like the other stale tool changes.
    let stale_tool =
        ToolTarget::new(item(&s, "msg_1"), message(&s, "msg_1"), "missing".into()).unwrap();
    assert!(matches!(
        store.apply_event(&event(
            &s,
            "stale-tool",
            ConversationChange::ToolChildrenReplaced {
                target: stale_tool,
                children: vec![child.clone()],
            },
        )),
        Err(ConversationError::UnknownToolCall(_))
    ));
    let stale_item = ToolTarget::new(
        item(&s, "msg_unknown"),
        message(&s, "msg_unknown"),
        "call_1".into(),
    )
    .unwrap();
    assert!(matches!(
        store.apply_event(&event(
            &s,
            "stale-item",
            ConversationChange::ToolChildrenReplaced {
                target: stale_item,
                children: vec![child],
            },
        )),
        Err(ConversationError::UnknownMessage(_))
    ));
}
#[test]
fn huge_ordinals_are_rejected_without_filling_content() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    store.apply_event(&delta(&s, "seed", 0, "hi")).unwrap();
    assert!(matches!(
        store.apply_event(&delta(&s, "huge", u64::MAX, "x")),
        Err(ConversationError::OrdinalTooLarge)
    ));
    assert!(matches!(
        store.apply_event(&delta(&s, "limit", MAX_PARTS_PER_MESSAGE as u64, "x")),
        Err(ConversationError::OrdinalTooLarge)
    ));
}
#[test]
fn a_bounded_sparse_gap_is_tolerated_but_a_large_one_is_not() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    store.apply_event(&delta(&s, "seed", 0, "hi")).unwrap();
    store
        .apply_event(&delta(&s, "ok", (1 + MAX_PART_GAP) as u64, "late"))
        .unwrap();
    assert!(matches!(
        store.apply_event(&delta(
            &s,
            "bad",
            (1 + MAX_PARTS_PER_MESSAGE / 2) as u64,
            "bad"
        )),
        Err(ConversationError::SparsePartGap { .. })
    ));
}
#[test]
fn the_change_log_reports_each_mutation_once() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let e = delta(&s, "log", 0, "hello");
    store.apply_event(&e).unwrap();
    let changes = store.drain_changes();
    assert_eq!(changes.updated, vec![item(&s, "msg_1")]);
    assert!(changes.moved.is_empty());
    assert!(!changes.full_rebuild);
    store.apply_event(&e).unwrap();
    assert!(store.drain_changes().is_empty());
}
#[test]
fn a_snapshot_requests_a_full_rebuild_only_when_it_changes_the_store() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let page = vec![assistant(&s, "msg_1", "hello")];
    store
        .apply_snapshot(store.snapshot_ticket(), page.clone())
        .unwrap();
    assert!(store.drain_changes().full_rebuild);
    store.apply_snapshot(store.snapshot_ticket(), page).unwrap();
    assert!(store.drain_changes().is_empty());
}
#[test]
fn prepending_history_marks_new_messages_and_moves_existing_ones() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    store
        .apply_snapshot(
            store.snapshot_ticket(),
            vec![assistant(&s, "msg_1", "tail")],
        )
        .unwrap();
    store.drain_changes();
    assert_eq!(
        store
            .prepend_history(store.snapshot_ticket(), vec![user(&s, "older", "older")])
            .unwrap(),
        1
    );
    let changes = store.drain_changes();
    assert_eq!(changes.updated, vec![item(&s, "older")]);
    assert_eq!(changes.moved, vec![item(&s, "msg_1")]);
}
#[test]
fn foreign_snapshot_is_rejected_before_mutation() {
    let s = session();
    let other = session();
    let mut store = ConversationStore::new(s.clone());
    let page = vec![user(&s, "one", "one"), user(&other, "two", "two")];
    assert!(matches!(
        store.apply_snapshot(store.snapshot_ticket(), page),
        Err(ConversationError::WrongSession { .. })
    ));
    assert_eq!(store.messages().count(), 0);
    assert_eq!(store.revision(), ConversationRevision::INITIAL);
}

#[test]
fn removal_invalidates_indexes_and_marks_projection_rebuild() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    store
        .apply_snapshot(
            store.snapshot_ticket(),
            vec![assistant(&s, "msg_1", "answer")],
        )
        .unwrap();
    store.drain_changes();
    let remove = event(
        &s,
        "remove",
        ConversationChange::EntryRemoved(item(&s, "msg_1")),
    );
    store.apply_event(&remove).unwrap();
    assert!(store.message(&item(&s, "msg_1")).is_none());
    assert!(store.drain_changes().full_rebuild);
}

#[test]
fn tool_completion_before_input_finalization_does_not_lose_output() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let target = ToolTarget::new(item(&s, "msg_1"), message(&s, "msg_1"), "call".into()).unwrap();
    store
        .apply_event(&event(
            &s,
            "start",
            ConversationChange::ToolInputStarted {
                target: target.clone(),
                name: "tool".into(),
                kind: harness_api::ToolKind::Other,
            },
        ))
        .unwrap();
    store
        .apply_event(&event(
            &s,
            "done",
            ConversationChange::ToolSucceeded {
                target: target.clone(),
                content: vec![ToolContent::Text("done".into())],
                executed: true,
                summary: None,
            },
        ))
        .unwrap();
    let before = store.diagnostics().count();
    store
        .apply_event(&event(
            &s,
            "late",
            ConversationChange::ToolInputFinalized {
                target,
                text: "late".into(),
            },
        ))
        .expect("a late input finalization is dropped, not an error");
    assert_eq!(store.diagnostics().count(), before + 1);
    assert_eq!(
        store
            .diagnostics()
            .last()
            .map(|diagnostic| diagnostic.kind()),
        Some("tool-transition-dropped")
    );
    let EntryContent::Assistant(assistant) = &store.message(&item(&s, "msg_1")).unwrap().content
    else {
        panic!("assistant")
    };
    assert!(
        matches!(&assistant.parts[0],ContentPart::Tool(tool) if matches!(&tool.state,ToolState::Completed { content, .. } if content == &vec![ToolContent::Text("done".into())]))
    );
}

#[test]
fn streamed_tool_settled_without_input_stores_absent_input() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let target = ToolTarget::new(item(&s, "msg_1"), message(&s, "msg_1"), "call".into()).unwrap();
    store
        .apply_event(&event(
            &s,
            "start",
            ConversationChange::ToolInputStarted {
                target: target.clone(),
                name: "tool".into(),
                kind: harness_api::ToolKind::Other,
            },
        ))
        .unwrap();
    store
        .apply_event(&event(
            &s,
            "done",
            ConversationChange::ToolSucceeded {
                target,
                content: vec![ToolContent::Text("done".into())],
                executed: true,
                summary: None,
            },
        ))
        .unwrap();
    let EntryContent::Assistant(assistant) = &store.message(&item(&s, "msg_1")).unwrap().content
    else {
        panic!("assistant")
    };
    let ContentPart::Tool(tool) = &assistant.parts[0] else {
        panic!("tool part")
    };
    assert!(
        matches!(&tool.state, ToolState::Completed { input, .. } if *input == DataValue::Null),
        "a settle with no streamed input stores absent input, got {:?}",
        tool.state
    );
}

#[test]
fn independently_identified_items_in_one_turn_do_not_collide() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let turn = harness_api::TurnId::try_new(s.clone(), "turn").unwrap();
    let first = ItemId::try_new(s.clone(), Some(turn.clone()), "a").unwrap();
    let second = ItemId::try_new(s.clone(), Some(turn), "b").unwrap();
    let first_target = PartTarget::new(first.clone(), None, part_id("first/text/0"), 0).unwrap();
    let second_target = PartTarget::new(second.clone(), None, part_id("second/text/0"), 0).unwrap();
    store
        .apply_event(&event(
            &s,
            "a",
            ConversationChange::TextDelta {
                target: first_target,
                kind: TextKind::Answer,
                delta: "one".into(),
            },
        ))
        .unwrap();
    store
        .apply_event(&event(
            &s,
            "b",
            ConversationChange::TextDelta {
                target: second_target,
                kind: TextKind::Answer,
                delta: "two".into(),
            },
        ))
        .unwrap();
    assert_ne!(store.message(&first), store.message(&second));
    assert_eq!(store.messages().count(), 2);
}

#[test]
fn a_stale_snapshot_cannot_resurrect_a_removed_item() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let row = assistant(&s, "msg_1", "answer");
    store
        .apply_snapshot(store.snapshot_ticket(), vec![row.clone()])
        .unwrap();
    let stale = store.snapshot_ticket();
    store
        .apply_event(&event(
            &s,
            "remove",
            ConversationChange::EntryRemoved(item(&s, "msg_1")),
        ))
        .unwrap();
    assert_eq!(
        store.apply_snapshot(stale, vec![row]).unwrap(),
        SnapshotOutcome::MergedWithNewerLocalState
    );
    assert!(store.message(&item(&s, "msg_1")).is_none());
    assert!(store.requires_reconciliation());
}

#[test]
fn expired_removal_history_rejects_old_tickets() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let stale = store.snapshot_ticket();
    for index in 0..4097 {
        let id = item(&s, &format!("item_{index}"));
        let remove = event(
            &s,
            &format!("event_{index}"),
            ConversationChange::EntryRemoved(id),
        );
        store.apply_event(&remove).unwrap();
    }
    assert_eq!(
        store.apply_snapshot(stale, Vec::new()),
        Err(ConversationError::StaleSnapshot)
    );
    assert!(store.requires_reconciliation());
}

#[test]
fn delayed_older_page_and_single_fetch_cannot_restore_removed_item() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let row = assistant(&s, "msg_1", "answer");
    store
        .apply_snapshot(store.snapshot_ticket(), vec![row.clone()])
        .unwrap();
    let old_page = store.snapshot_ticket();
    let old_fetch = store.snapshot_ticket();
    store
        .apply_event(&event(
            &s,
            "remove",
            ConversationChange::EntryRemoved(item(&s, "msg_1")),
        ))
        .unwrap();
    assert_eq!(
        store.prepend_history(old_page, vec![row.clone()]).unwrap(),
        0
    );
    assert!(!store.insert_authoritative(old_fetch, row, None).unwrap());
    assert!(store.message(&item(&s, "msg_1")).is_none());
    assert!(store.requires_reconciliation());
}

#[test]
fn delayed_single_fetch_does_not_overwrite_newer_streamed_content() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let old = assistant(&s, "msg_1", "old");
    store
        .apply_snapshot(store.snapshot_ticket(), vec![old.clone()])
        .unwrap();
    let fetch = store.snapshot_ticket();
    store.apply_event(&delta(&s, "delta", 0, " new")).unwrap();
    assert!(!store.insert_authoritative(fetch, old, None).unwrap());
    assert_eq!(assistant_text(&store), Some("old new"));
    assert!(store.requires_reconciliation());
}

#[test]
fn diagnostics_and_deduplication_histories_are_bounded_and_accounted() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let initial_bytes = store.estimated_retained_bytes();
    for index in 0..256 {
        let diagnostic =
            harness_api::Diagnostic::new("future".into(), format!("payload-{index:04}"), false)
                .unwrap();
        let unknown =
            ConversationEvent::new(None, ConversationChange::Diagnostic(diagnostic)).unwrap();
        store.apply_event(&unknown).unwrap();
    }
    assert_eq!(store.diagnostics().count(), 128);
    assert!(store.estimated_retained_bytes() > initial_bytes);
    for index in 0..5000 {
        let id = item(&s, &format!("item_{index:04}"));
        let remove = event(
            &s,
            &format!("event_{index:04}"),
            ConversationChange::EntryRemoved(id),
        );
        store.apply_event(&remove).unwrap();
        store.drain_changes();
    }
    assert_eq!(store.seen_events.len(), 4096);
    assert_eq!(store.seen_set.len(), 4096);
    assert_eq!(store.removal_order.len(), 4096);
    assert_eq!(store.removed.len(), 4096);
    assert_ne!(store.estimated_retained_bytes(), usize::MAX);
}

fn reasoning_delta(session: &SessionKey, id: &str, ordinal: u64, value: &str) -> ConversationEvent {
    event(
        session,
        id,
        ConversationChange::TextDelta {
            target: target(session, "reasoning", ordinal),
            kind: TextKind::Reasoning,
            delta: value.into(),
        },
    )
}

fn reasoning_final(session: &SessionKey, id: &str, ordinal: u64, value: &str) -> ConversationEvent {
    event(
        session,
        id,
        ConversationChange::TextFinalized {
            target: target(session, "reasoning", ordinal),
            kind: TextKind::Reasoning,
            text: value.into(),
        },
    )
}

/// Synthetic replay of the live OpenCode 2.4.3 sequence behind the
/// "content ordinal 0 has an inconsistent part kind" rejection
/// (Margarita `docs/live-evidence/2026-12-04-m4-attempts.txt`). The server's
/// stream publisher numbers text and reasoning fragments with independent
/// counters, so both legitimately start at ordinal 0; interleaved deltas for
/// the two kinds must both land, in arrival order.
#[test]
fn per_kind_ordinals_interleave_without_rejection() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let sequence = [
        event(
            &s,
            "r-start",
            ConversationChange::TextStarted {
                target: target(&s, "reasoning", 0),
                kind: TextKind::Reasoning,
            },
        ),
        reasoning_delta(&s, "r-d1", 0, "thinking "),
        event(
            &s,
            "t-start",
            ConversationChange::TextStarted {
                target: target(&s, "text", 0),
                kind: TextKind::Answer,
            },
        ),
        delta(&s, "t-d1", 0, "answer "),
        reasoning_delta(&s, "r-d2", 0, "more"),
        delta(&s, "t-d2", 0, "text"),
        reasoning_final(&s, "r-end", 0, "thinking more"),
        event(
            &s,
            "t-end",
            ConversationChange::TextFinalized {
                target: target(&s, "text", 0),
                kind: TextKind::Answer,
                text: "answer text".into(),
            },
        ),
    ];
    for step in &sequence {
        store.apply_event(step).expect("replay applies");
    }
    let EntryContent::Assistant(assistant) = &store
        .message(&item(&s, "msg_1"))
        .expect("assistant")
        .content
    else {
        panic!("expected assistant entry");
    };
    assert_eq!(assistant.parts.len(), 2);
    assert!(
        matches!(&assistant.parts[0], ContentPart::Reasoning { text, .. } if text == "thinking more")
    );
    assert!(matches!(&assistant.parts[1], ContentPart::Text(text) if text == "answer text"));
    assert_eq!(store.usage_revision(), ConversationRevision::INITIAL);
}

/// A second text fragment at the next per-kind ordinal after reasoning has
/// also started keeps both parts, in arrival order.
#[test]
fn second_text_fragment_appends_after_reasoning() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    store
        .apply_event(&reasoning_delta(&s, "r1", 0, "plan"))
        .expect("reasoning applies");
    store
        .apply_event(&delta(&s, "t1", 0, "one"))
        .expect("text applies");
    store
        .apply_event(&event(
            &s,
            "t2",
            ConversationChange::TextDelta {
                target: target(&s, "text", 1),
                kind: TextKind::Answer,
                delta: "two".into(),
            },
        ))
        .expect("second text applies");
    let EntryContent::Assistant(assistant) = &store
        .message(&item(&s, "msg_1"))
        .expect("assistant")
        .content
    else {
        panic!("expected assistant entry");
    };
    assert_eq!(assistant.parts.len(), 3);
}

/// Interleaving kinds at the same ordinal never overwrites visible text: a
/// delta for one kind must not append into the other kind's part.
#[test]
fn interleaved_kinds_do_not_cross_append() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    store
        .apply_event(&reasoning_delta(&s, "r1", 0, "R"))
        .expect("reasoning applies");
    store
        .apply_event(&delta(&s, "t1", 0, "A"))
        .expect("text applies");
    let EntryContent::Assistant(assistant) = &store
        .message(&item(&s, "msg_1"))
        .expect("assistant")
        .content
    else {
        panic!("expected assistant entry");
    };
    assert!(matches!(&assistant.parts[0], ContentPart::Reasoning { text, .. } if text == "R"));
    assert!(matches!(&assistant.parts[1], ContentPart::Text(text) if text == "A"));
}

#[test]
fn snapshot_merge_keeps_newer_local_entries_at_their_original_neighbors() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let b = user(&s, "b", "b");
    let c = user(&s, "c", "c");
    store
        .apply_snapshot(store.snapshot_ticket(), vec![b.clone(), c.clone()])
        .unwrap();
    let ticket = store.snapshot_ticket();
    let anchor = item(&s, "b");
    store
        .insert_authoritative(store.snapshot_ticket(), user(&s, "y", "y"), Some(&anchor))
        .unwrap();
    assert_eq!(
        store.apply_snapshot(ticket, vec![b, c]).unwrap(),
        SnapshotOutcome::MergedWithNewerLocalState
    );
    assert_eq!(
        store
            .messages()
            .map(|e| e.item().native())
            .collect::<Vec<_>>(),
        ["b", "y", "c"]
    );
}

#[test]
fn a_failed_event_is_not_marked_seen_and_redelivery_applies() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let target = ToolTarget::new(item(&s, "msg_1"), message(&s, "msg_1"), "call_1".into()).unwrap();
    let succeeded = event(
        &s,
        "done",
        ConversationChange::ToolSucceeded {
            target: target.clone(),
            content: vec![ToolContent::Text("file".into())],
            executed: true,
            summary: None,
        },
    );
    assert!(matches!(
        store.apply_event(&succeeded),
        Err(ConversationError::UnknownMessage(_))
    ));
    assert_eq!(store.messages().count(), 0, "no phantom entry may survive");
    store
        .apply_event(&event(
            &s,
            "start",
            ConversationChange::ToolInputStarted {
                target: target.clone(),
                name: "bash".into(),
                kind: harness_api::ToolKind::Shell,
            },
        ))
        .unwrap();
    assert!(matches!(
        store.apply_event(&succeeded),
        Ok(EventOutcome::Changed { .. })
    ));
    let EntryContent::Assistant(assistant) = &store.message(&item(&s, "msg_1")).unwrap().content
    else {
        panic!("assistant");
    };
    let ContentPart::Tool(tool) = &assistant.parts[0] else {
        panic!("tool");
    };
    assert!(matches!(tool.state, ToolState::Completed { .. }));
}

#[test]
fn removing_an_unknown_entry_tombstones_it_against_stale_snapshots() {
    // A removal may arrive before the page carrying the item. Tombstoning it
    // is what stops that later stale page from resurrecting the row, so an
    // absent item is not treated as "nothing happened".
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let ticket = store.snapshot_ticket();
    store
        .apply_event(&event(
            &s,
            "remove-ghost",
            ConversationChange::EntryRemoved(item(&s, "ghost")),
        ))
        .unwrap();
    store
        .apply_snapshot(ticket, vec![user(&s, "ghost", "stale")])
        .unwrap();
    assert_eq!(store.messages().count(), 0);
    // A fresh snapshot taken after the removal may carry it again.
    store
        .apply_snapshot(store.snapshot_ticket(), vec![user(&s, "ghost", "back")])
        .unwrap();
    assert_eq!(store.messages().count(), 1);
}

#[test]
fn evicting_seen_event_history_marks_reconciliation() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let total = crate::types::SEEN_EVENT_HISTORY + 1;
    for index in 0..total {
        let id = NativeEventId::try_new(s.clone(), format!("evt_{index}")).unwrap();
        assert!(store.remember_event(&id));
    }
    assert!(store.requires_reconciliation());
}

#[test]
fn part_ordinals_do_not_leak_for_removed_or_replaced_items() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    store.apply_event(&delta(&s, "evt", 0, "hi")).unwrap();
    assert!(!store.part_ordinals.is_empty());
    store
        .apply_event(&event(
            &s,
            "remove",
            ConversationChange::EntryRemoved(item(&s, "msg_1")),
        ))
        .unwrap();
    assert!(store.part_ordinals.is_empty(), "removal must drop ordinals");

    store.apply_event(&delta(&s, "evt2", 0, "hi")).unwrap();
    assert!(!store.part_ordinals.is_empty());
    store
        .apply_snapshot(store.snapshot_ticket(), Vec::new())
        .unwrap();
    assert_eq!(store.messages().count(), 0);
    assert!(
        store.part_ordinals.is_empty(),
        "snapshot replacement must drop ordinals of gone items"
    );
}

#[test]
fn authoritative_insert_indexes_parts_so_a_delta_extends_the_same_part() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    store
        .insert_authoritative(
            store.snapshot_ticket(),
            assistant(&s, "msg_1", "answer"),
            None,
        )
        .unwrap();
    store
        .apply_event(&delta(&s, "evt_delta", 0, " continued"))
        .unwrap();
    assert_eq!(assistant_text(&store), Some("answer continued"));
    let EntryContent::Assistant(assistant) = &store.message(&item(&s, "msg_1")).unwrap().content
    else {
        panic!("assistant");
    };
    assert_eq!(
        assistant.parts.len(),
        1,
        "delta must extend the indexed part"
    );
}

#[test]
fn replaced_and_started_new_entries_index_their_parts() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    store
        .apply_event(&event(
            &s,
            "replace-new",
            ConversationChange::EntryReplaced(assistant(&s, "msg_1", "answer")),
        ))
        .unwrap();
    store
        .apply_event(&delta(&s, "evt_delta", 0, " continued"))
        .unwrap();
    assert_eq!(assistant_text(&store), Some("answer continued"));

    let mut store = ConversationStore::new(s.clone());
    store
        .apply_event(&event(
            &s,
            "start-new",
            ConversationChange::EntryStarted(assistant(&s, "msg_1", "answer")),
        ))
        .unwrap();
    store
        .apply_event(&delta(&s, "evt_delta", 0, " continued"))
        .unwrap();
    assert_eq!(assistant_text(&store), Some("answer continued"));
}

#[test]
fn failed_gap_delta_rolls_back_pads_on_a_preexisting_entry() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let mut parts = vec![ContentPart::Text("hi".into())];
    parts.resize(1020, ContentPart::Unknown(None));
    assert_eq!(parts.len(), 1020);
    let row = entry(
        &s,
        "msg_1",
        EntryContent::Assistant(Box::new(AssistantContent {
            part_ids: Vec::new(),
            agent: None,
            model: None,
            parts,
            finish: None,
            raw_finish: None,
            error: None,
            cost: None,
            usage: None,
        })),
    );
    store
        .apply_snapshot(store.snapshot_ticket(), vec![row])
        .unwrap();
    // Ordinal 5 is a within-bound gap: append_part pads unknown slots and
    // records their ordinals before failing at the parts cap. The pads
    // must not survive the error on a pre-existing entry.
    let gapped = delta(&s, "evt_gap", 5, "x");
    assert_eq!(
        store.apply_event(&gapped),
        Err(ConversationError::OrdinalTooLarge)
    );
    let EntryContent::Assistant(assistant) = &store.message(&item(&s, "msg_1")).unwrap().content
    else {
        panic!("assistant");
    };
    assert_eq!(assistant.parts.len(), 1020, "gap pads must be rolled back");
    assert_eq!(assistant_text(&store), Some("hi"));
    // The event stays unseen, so a redelivery is retried rather than
    // reported as a duplicate.
    assert_eq!(
        store.apply_event(&gapped),
        Err(ConversationError::OrdinalTooLarge)
    );
}

#[test]
fn removing_an_unknown_entry_tombstones_without_an_update_record() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let ticket = store.snapshot_ticket();
    let outcome = store
        .apply_event(&event(
            &s,
            "remove-ghost",
            ConversationChange::EntryRemoved(item(&s, "ghost")),
        ))
        .unwrap();
    assert!(matches!(outcome, EventOutcome::Changed { .. }));
    assert!(
        store.drain_changes().is_empty(),
        "a tombstone for an absent item is not an entry update"
    );
    // The tombstone still blocks the stale page that carried the item.
    store
        .apply_snapshot(ticket, vec![user(&s, "ghost", "stale")])
        .unwrap();
    assert_eq!(store.messages().count(), 0);
}

#[test]
fn seen_history_overflow_blocks_appends_until_reconciliation() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    for index in 0..=crate::types::SEEN_EVENT_HISTORY {
        let id = NativeEventId::try_new(s.clone(), format!("evt_{index}")).unwrap();
        store.remember_event(&id);
    }
    assert!(store.requires_reconciliation());
    // A replayed append can no longer be recognized, so it must fail
    // closed rather than apply twice.
    assert_eq!(
        store.apply_event(&delta(&s, "evt_overflow", 0, "hello")),
        Err(ConversationError::SeenHistoryOverflow)
    );
    assert!(store.message(&item(&s, "msg_1")).is_none());
    // Reconciliation lands an authoritative page; appends flow again and
    // extend the snapshotted part.
    store
        .apply_snapshot(
            store.snapshot_ticket(),
            vec![assistant(&s, "msg_1", "answer")],
        )
        .unwrap();
    store
        .apply_event(&delta(&s, "evt_overflow", 0, " continued"))
        .unwrap();
    assert_eq!(assistant_text(&store), Some("answer continued"));
}

#[test]
fn streamed_text_beyond_the_part_cap_is_rejected_and_stays_unseen() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let big = "x".repeat(crate::MAX_STREAMED_PART_BYTES + 1);
    let event = delta(&s, "evt_big", 0, &big);
    assert_eq!(
        store.apply_event(&event),
        Err(ConversationError::ContentTooLarge {
            limit: crate::MAX_STREAMED_PART_BYTES,
        })
    );
    assert_eq!(
        store.apply_event(&event),
        Err(ConversationError::ContentTooLarge {
            limit: crate::MAX_STREAMED_PART_BYTES,
        }),
        "redelivery must retry, not report a duplicate"
    );
    assert!(store.message(&item(&s, "msg_1")).is_none());
    store.apply_event(&delta(&s, "evt_small", 0, "hi")).unwrap();
    assert_eq!(assistant_text(&store), Some("hi"));
}

#[test]
fn streamed_tool_input_beyond_the_part_cap_is_rejected_and_stays_unseen() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let target = ToolTarget::new(item(&s, "msg_1"), message(&s, "msg_1"), "call_1".into()).unwrap();
    store
        .apply_event(&event(
            &s,
            "evt_start",
            ConversationChange::ToolInputStarted {
                target: target.clone(),
                name: "bash".into(),
                kind: harness_api::ToolKind::Shell,
            },
        ))
        .unwrap();
    let big = "x".repeat(crate::MAX_STREAMED_PART_BYTES + 1);
    let event = event(
        &s,
        "evt_input_big",
        ConversationChange::ToolInputDelta {
            target: target.clone(),
            delta: big,
        },
    );
    assert!(matches!(
        store.apply_event(&event),
        Err(ConversationError::ContentTooLarge {
            limit: crate::MAX_STREAMED_PART_BYTES,
        })
    ));
    assert!(matches!(
        store.apply_event(&event),
        Err(ConversationError::ContentTooLarge { .. }),
    ));
}

#[test]
fn snapshot_reconciles_only_entries_it_carried_after_seen_overflow() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    store
        .apply_snapshot(
            store.snapshot_ticket(),
            vec![assistant(&s, "msg_1", "one"), assistant(&s, "msg_2", "two")],
        )
        .unwrap();
    for index in 0..=crate::types::SEEN_EVENT_HISTORY {
        let id = NativeEventId::try_new(s.clone(), format!("evt_{index}")).unwrap();
        store.remember_event(&id);
    }
    assert_eq!(
        store.apply_event(&delta(&s, "evt_a", 0, "hello")),
        Err(ConversationError::SeenHistoryOverflow)
    );
    store
        .apply_snapshot(store.snapshot_ticket(), vec![assistant(&s, "msg_2", "two")])
        .unwrap();
    assert_eq!(
        store.apply_event(&delta(&s, "evt_a", 0, "hello")),
        Err(ConversationError::SeenHistoryOverflow),
        "msg_1 was not carried by the page and stays blocked"
    );
    let target2 = PartTarget::new(
        item(&s, "msg_2"),
        Some(message(&s, "msg_2")),
        part_id("msg_2/text/0"),
        0,
    )
    .unwrap();
    store
        .apply_event(&event(
            &s,
            "evt_b",
            ConversationChange::TextDelta {
                target: target2,
                kind: TextKind::Answer,
                delta: " continued".into(),
            },
        ))
        .unwrap();
    let EntryContent::Assistant(second) = &store.message(&item(&s, "msg_2")).unwrap().content
    else {
        panic!("assistant");
    };
    assert_eq!(second.parts[0], ContentPart::Text("two continued".into()));
}

#[test]
fn tool_output_delta_before_its_tool_stays_unseen_for_redelivery() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let target = ToolTarget::new(item(&s, "msg_1"), message(&s, "msg_1"), "call_1".into()).unwrap();
    let output = event(
        &s,
        "evt_output",
        ConversationChange::ToolOutputDelta {
            target: target.clone(),
            delta: "preview".into(),
        },
    );
    assert!(matches!(
        store.apply_event(&output),
        Err(ConversationError::UnknownMessage(_))
    ));
    store
        .apply_event(&event(
            &s,
            "evt_start",
            ConversationChange::ToolInputStarted {
                target: target.clone(),
                name: "bash".into(),
                kind: harness_api::ToolKind::Shell,
            },
        ))
        .unwrap();
    store
        .apply_event(&event(
            &s,
            "evt_called",
            ConversationChange::ToolCalled {
                target: target.clone(),
                input: DataValue::Text("args".into()),
                executed: true,
            },
        ))
        .unwrap();
    assert!(matches!(
        store.apply_event(&output),
        Ok(EventOutcome::Changed { .. })
    ));
}

fn tool_target(session: &SessionKey, native: &str) -> ToolTarget {
    ToolTarget::new(
        item(session, "msg_1"),
        message(session, "msg_1"),
        native.into(),
    )
    .unwrap()
}
fn tool_call<'a>(store: &'a ConversationStore, target: &ToolTarget) -> &'a harness_api::ToolCall {
    let EntryContent::Assistant(assistant) = &store.message(target.item()).unwrap().content else {
        panic!("assistant")
    };
    assistant
        .parts
        .iter()
        .find_map(|part| match part {
            ContentPart::Tool(tool) if tool.id == target.native() => Some(tool.as_ref()),
            _ => None,
        })
        .expect("tool part")
}
fn settle_streamed_input(
    store: &mut ConversationStore,
    s: &SessionKey,
    target: &ToolTarget,
    text: &str,
) {
    store
        .apply_event(&event(
            s,
            "start",
            ConversationChange::ToolInputStarted {
                target: target.clone(),
                name: "edit".into(),
                kind: harness_api::ToolKind::Edit,
            },
        ))
        .unwrap();
    store
        .apply_event(&event(
            s,
            "input",
            ConversationChange::ToolInputDelta {
                target: target.clone(),
                delta: text.into(),
            },
        ))
        .unwrap();
}

#[test]
fn settle_after_streaming_keeps_parsed_input() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let target = tool_target(&s, "call_1");
    settle_streamed_input(&mut store, &s, &target, r#"{"path":"src/lib.rs"}"#);
    store
        .apply_event(&event(
            &s,
            "done",
            ConversationChange::ToolSucceeded {
                target: target.clone(),
                content: vec![ToolContent::Text("ok".into())],
                executed: true,
                summary: None,
            },
        ))
        .unwrap();
    let ToolState::Completed { input, .. } = &tool_call(&store, &target).state else {
        panic!("completed")
    };
    assert_eq!(
        input,
        &DataValue::Object(std::collections::BTreeMap::from([(
            "path".to_owned(),
            DataValue::Text("src/lib.rs".into()),
        )]))
    );
}

#[test]
fn settle_after_streaming_keeps_unparseable_input_as_text() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let target = tool_target(&s, "call_1");
    settle_streamed_input(&mut store, &s, &target, "not json {");
    store
        .apply_event(&event(
            &s,
            "done",
            ConversationChange::ToolSucceeded {
                target: target.clone(),
                content: Vec::new(),
                executed: true,
                summary: None,
            },
        ))
        .unwrap();
    let ToolState::Completed { input, .. } = &tool_call(&store, &target).state else {
        panic!("completed")
    };
    assert_eq!(input, &DataValue::Text("not json {".into()));
}

#[test]
fn completed_to_running_is_dropped_with_a_diagnostic() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let target = tool_target(&s, "call_1");
    settle_streamed_input(&mut store, &s, &target, "{}");
    store
        .apply_event(&event(
            &s,
            "done",
            ConversationChange::ToolSucceeded {
                target: target.clone(),
                content: Vec::new(),
                executed: true,
                summary: None,
            },
        ))
        .unwrap();
    let before = store.diagnostics().count();
    let outcome = store.apply_event(&event(
        &s,
        "late-call",
        ConversationChange::ToolCalled {
            target: target.clone(),
            input: DataValue::Text("late".into()),
            executed: true,
        },
    ));
    assert!(matches!(outcome, Ok(EventOutcome::Ignored(_))));
    assert!(matches!(
        tool_call(&store, &target).state,
        ToolState::Completed { .. }
    ));
    assert_eq!(store.diagnostics().count(), before + 1);
}

#[test]
fn input_delta_after_completed_is_dropped_with_a_diagnostic() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let target = tool_target(&s, "call_1");
    settle_streamed_input(&mut store, &s, &target, "{}");
    store
        .apply_event(&event(
            &s,
            "done",
            ConversationChange::ToolSucceeded {
                target: target.clone(),
                content: Vec::new(),
                executed: true,
                summary: None,
            },
        ))
        .unwrap();
    let before = store.diagnostics().count();
    let outcome = store.apply_event(&event(
        &s,
        "late-input",
        ConversationChange::ToolInputDelta {
            target: target.clone(),
            delta: "late".into(),
        },
    ));
    assert!(matches!(outcome, Ok(EventOutcome::Ignored(_))));
    let ToolState::Completed { input, .. } = &tool_call(&store, &target).state else {
        panic!("completed")
    };
    assert_eq!(input, &DataValue::Object(Default::default()));
    assert_eq!(store.diagnostics().count(), before + 1);
}

#[test]
fn output_delta_after_error_is_dropped_with_a_diagnostic() {
    let s = session();
    let mut store = ConversationStore::new(s.clone());
    let target = tool_target(&s, "call_1");
    settle_streamed_input(&mut store, &s, &target, "{}");
    store
        .apply_event(&event(
            &s,
            "failed",
            ConversationChange::ToolFailed {
                target: target.clone(),
                error: harness_api::ContentError {
                    kind: "tool".into(),
                    message: "boom".into(),
                    status: None,
                    response_body: None,
                    retry_after_ms: None,
                },
                content: Vec::new(),
                executed: true,
                summary: None,
            },
        ))
        .unwrap();
    let before = store.diagnostics().count();
    let outcome = store.apply_event(&event(
        &s,
        "late-output",
        ConversationChange::ToolOutputDelta {
            target: target.clone(),
            delta: "late".into(),
        },
    ));
    assert!(matches!(outcome, Ok(EventOutcome::Ignored(_))));
    let ToolState::Error { output, .. } = &tool_call(&store, &target).state else {
        panic!("error")
    };
    assert_eq!(output, &None);
    assert_eq!(store.diagnostics().count(), before + 1);
}
