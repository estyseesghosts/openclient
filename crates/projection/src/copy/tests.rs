use backend_opencode::decode_history_entry;
use backend_opencode::HistoryEntry;
use harness_api::ItemId;
use harness_api::MessageId;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use serde_json::json;

use super::copy_candidates;
use super::resolve_candidate;
use super::CopyKind;
use super::SourceCompleteness;
use crate::responses::HistoryWindow;
use crate::responses::ResponseIndex;
use crate::ItemKind;
use crate::ItemStatus;
use crate::ToolChild;
use crate::TranscriptItem;
use crate::TranscriptItemId;

fn server() -> ServerId {
    static SERVER: std::sync::OnceLock<ServerId> = std::sync::OnceLock::new();
    *SERVER.get_or_init(ServerId::new)
}

fn session(name: &str) -> SessionKey {
    SessionKey::new(server(), SessionId::try_new(name).expect("session id"))
}

fn row(
    session: &SessionKey,
    id: &str,
    message: &str,
    kind: ItemKind,
    body: &str,
) -> TranscriptItem {
    TranscriptItem {
        level: None,
        background: None,
        id: TranscriptItemId::from_encoded(id),
        session: session.clone(),
        item: ItemId::try_new(session.clone(), None, message).expect("item"),
        message: Some(MessageId::try_new(session.clone(), message).expect("message id")),
        kind,
        content_rev: 0,
        heading: String::new(),
        body: body.to_owned(),
        status: ItemStatus::None,
        has_full_content: false,
        truncated: false,
        shell_id: None,
        model: None,
        children: Vec::new(),
        diffs: Vec::new(),
        created_ms: None,
        duration_ms: None,
        exit_code: None,
        shell_end: None,
        marker: None,
    }
}

fn index(values: Vec<serde_json::Value>, incomplete: bool) -> ResponseIndex {
    let messages: Vec<_> = values
        .into_iter()
        .map(
            |value| match decode_history_entry(&session("ses_a"), &value).expect("message") {
                HistoryEntry::Entry(entry) => *entry,
                HistoryEntry::Diagnostic(_) => panic!("expected known message"),
            },
        )
        .collect();
    let window = if incomplete {
        HistoryWindow::Partial
    } else {
        HistoryWindow::Complete
    };
    ResponseIndex::build(&messages, window)
}

fn settled() -> ResponseIndex {
    index(
        vec![
            json!({"id": "msg_u", "type": "user", "time": {"created": 1.0}, "text": "q"}),
            json!({"id": "msg_a", "type": "assistant", "time": {"created": 2.0},
                "content": [{"type": "text", "text": "Here:\n```rust\nfn main() {}\n```"}]}),
            json!({"id": "msg_i", "type": "idle", "time": {"created": 3.0}, "outcome": "succeeded"}),
        ],
        false,
    )
}

#[test]
fn an_answer_offers_its_response_message_and_fences_byte_for_byte() {
    let a = session("ses_a");
    let items = vec![row(
        &a,
        "r1",
        "msg_a",
        ItemKind::AssistantText,
        "Here:\n```rust\nfn main() {}\n```",
    )];
    let candidates = copy_candidates(&items, &settled(), &items[0].id);
    let kinds: Vec<_> = candidates.iter().map(|c| c.kind.clone()).collect();
    assert_eq!(
        kinds,
        vec![
            CopyKind::WholeResponse,
            CopyKind::CodeFence {
                language: Some("rust".into())
            },
            CopyKind::Message,
        ]
    );
    assert_eq!(candidates[1].text, "fn main() {}");
    assert!(candidates
        .iter()
        .all(|c| c.source == SourceCompleteness::Complete));
}

#[test]
fn an_unproven_or_open_response_is_never_labelled_complete() {
    let a = session("ses_a");
    let items = vec![row(&a, "r1", "msg_a", ItemKind::AssistantText, "Part")];
    // The opening prompt is in unloaded history.
    let ungrounded = index(
        vec![
            json!({"id": "msg_a", "type": "assistant", "time": {"created": 2.0},
                "content": [{"type": "text", "text": "Part"}]}),
            json!({"id": "msg_i", "type": "idle", "time": {"created": 3.0}, "outcome": "succeeded"}),
        ],
        true,
    );
    let response = copy_candidates(&items, &ungrounded, &items[0].id)
        .into_iter()
        .find(|c| c.kind == CopyKind::WholeResponse)
        .expect("an ungrounded response is still offered");
    assert_eq!(response.source, SourceCompleteness::NotLoaded);
    // A failed execution offers no whole response at all.
    let failed = index(
        vec![
            json!({"id": "msg_u", "type": "user", "time": {"created": 1.0}, "text": "q"}),
            json!({"id": "msg_a", "type": "assistant", "time": {"created": 2.0},
                "content": [{"type": "text", "text": "Part"}]}),
            json!({"id": "msg_i", "type": "idle", "time": {"created": 3.0}, "outcome": "failed"}),
        ],
        false,
    );
    assert!(copy_candidates(&items, &failed, &items[0].id)
        .iter()
        .all(|c| c.kind != CopyKind::WholeResponse));
}

#[test]
fn bounded_tool_output_is_labelled_by_who_truncated_it() {
    let a = session("ses_a");
    let mut group = row(&a, "g1", "msg_a", ItemKind::ToolGroup, "");
    let child = |id: &str, recoverable: bool, status: ItemStatus| ToolChild {
        description: None,
        command: None,
        delegate: None,
        mcp_server: None,
        id: TranscriptItemId::from_encoded(id),
        name: "bash".into(),
        kind: harness_api::ToolKind::Shell,
        label: id.into(),
        status,
        body: "preview".into(),
        diffs: Vec::new(),
        todos: None,
        has_full_content: recoverable,
        truncated: true,
    };
    group.children = vec![
        child("c_preview", true, ItemStatus::Completed),
        child("c_server", false, ItemStatus::Completed),
        child("c_error", true, ItemStatus::Failed),
    ];
    let items = vec![group];
    let candidates = copy_candidates(&items, &settled(), &items[0].id);
    let summary: Vec<_> = candidates
        .iter()
        .map(|c| (c.id.item.as_str().to_owned(), c.kind.clone(), c.source))
        .collect();
    assert_eq!(
        summary,
        vec![
            (
                "c_preview".into(),
                CopyKind::ToolOutput,
                SourceCompleteness::ClientPreview
            ),
            (
                "c_server".into(),
                CopyKind::ToolOutput,
                SourceCompleteness::ServerTruncated
            ),
            (
                "c_error".into(),
                CopyKind::Error,
                SourceCompleteness::ClientPreview
            ),
        ]
    );
}

#[test]
fn a_selection_from_another_session_never_resolves_here() {
    let a = session("ses_a");
    let b = session("ses_b");
    // The same row and tool identity exists in both sessions.
    let in_a = vec![row(&a, "call_1", "msg_a", ItemKind::Tool, "secret A")];
    let in_b = vec![row(&b, "call_1", "msg_a", ItemKind::Tool, "output B")];
    let selected = copy_candidates(&in_a, &settled(), &in_a[0].id).remove(0).id;
    assert!(resolve_candidate(&in_b, &settled(), &b, &selected).is_none());
    assert_eq!(
        resolve_candidate(&in_a, &settled(), &a, &selected)
            .expect("same session")
            .text,
        "secret A"
    );
    // A row that disappears during reprojection resolves to nothing.
    assert!(resolve_candidate(&[] as &[TranscriptItem], &settled(), &a, &selected).is_none());
}

#[test]
fn a_running_shell_is_not_claimed_complete() {
    let a = session("ses_a");
    let mut shell = row(&a, "s1", "msg_a", ItemKind::Shell, "partial\n");
    shell.status = ItemStatus::Running;
    let items = vec![shell];
    let candidates = copy_candidates(&items, &settled(), &items[0].id);
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].kind, CopyKind::Shell);
    assert_eq!(candidates[0].source, SourceCompleteness::NotLoaded);
}

#[test]
fn fences_close_only_on_a_matching_run_and_unclosed_ones_run_to_the_end() {
    let text = "````md\n```inner```\n```\nstill inside\n````\n~~~\nopen";
    let fences = super::code_fences(text);
    assert_eq!(
        fences,
        vec![
            (Some("md".into()), "```inner```\n```\nstill inside".into()),
            (None, "open".into()),
        ]
    );
}

#[test]
fn huge_tool_output_yields_a_bounded_labelled_preview() {
    let a = session("ses_huge");
    let huge = "x".repeat(8 * 1024 * 1024);
    let raw = json!({
        "id": "msg_tool", "type": "assistant", "time": {"created": 1.0},
        "content": [{
            "type": "tool", "id": "call_huge", "name": "bash", "executed": true,
            "time": {"created": 1.0, "completed": 2.0},
            "state": {"status": "completed", "input": {"command": "cat big"},
                      "content": [{"type": "text", "text": huge}]}
        }]
    });
    let HistoryEntry::Entry(message) = decode_history_entry(&a, &raw).expect("message") else {
        panic!("known message")
    };
    let mut store = conversations::ConversationStore::new(a.clone());
    let ticket = store.snapshot_ticket();
    store
        .apply_snapshot(ticket, vec![*message])
        .expect("snapshot");
    let mut projection = crate::Projection::new(a);
    projection.refresh(&store);
    let items = projection.items();
    let row = items
        .iter()
        .find(|item| item.kind == ItemKind::ToolGroup || item.kind == ItemKind::Tool)
        .expect("tool row");
    let candidates = copy_candidates(
        items,
        &ResponseIndex::build(&[], HistoryWindow::Complete),
        &row.id,
    );
    let output = candidates
        .iter()
        .find(|c| c.kind == CopyKind::ToolOutput)
        .expect("tool output candidate");
    assert!(
        output.text.len() < 64 * 1024,
        "a copy candidate must not hold the whole payload: {} bytes",
        output.text.len()
    );
    assert_eq!(output.source, SourceCompleteness::ClientPreview);
}
