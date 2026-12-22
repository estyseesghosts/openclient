//! Message-level navigation and clipboard semantics.
//!
//! These operations work on canonical projection rows, never on rendered
//! strings or pixel offsets. Both renderers therefore share one meaning for
//! "previous prompt", "copy message" and "copy last complete response".
//!
//! A prompt or answer is identified by its qualified item, not by list
//! position: a streamed delta, a history prepend or a recycled renderer row can
//! change positions without changing which message the reader asked to copy.

use std::borrow::Borrow;

use crate::ItemKind;
use crate::TranscriptItem;
use crate::TranscriptItemId;

/// Finds the previous user prompt relative to `current`.
///
/// `None` means "not anchored": the caller gets the last prompt, which is what
/// pressing Previous Prompt at the tail should do. A missing anchor also falls
/// back to the last prompt rather than guessing from a row index.
#[must_use]
pub fn previous_user_prompt<'a, T: Borrow<TranscriptItem>>(
    items: &'a [T],
    current: Option<&TranscriptItemId>,
) -> Option<&'a TranscriptItemId> {
    let last = items
        .iter()
        .rposition(|item| as_item(item).kind == ItemKind::UserText)?;
    let Some(current) = current else {
        return Some(&as_item(&items[last]).id);
    };
    let Some(index) = items.iter().position(|item| &as_item(item).id == current) else {
        return Some(&as_item(&items[last]).id);
    };
    items[..index]
        .iter()
        .rposition(|item| as_item(item).kind == ItemKind::UserText)
        .map(|earlier| &as_item(&items[earlier]).id)
}

/// Finds the next user prompt strictly after `current`.
///
/// Returns `None` at the last prompt or when the anchor is missing.
#[must_use]
pub fn next_user_prompt<'a, T: Borrow<TranscriptItem>>(
    items: &'a [T],
    current: Option<&TranscriptItemId>,
) -> Option<&'a TranscriptItemId> {
    let current = current?;
    let index = items.iter().position(|item| &as_item(item).id == current)?;
    items[index + 1..]
        .iter()
        .find(|item| as_item(*item).kind == ItemKind::UserText)
        .map(|item| &as_item(item).id)
}

/// Copies the canonical text of one message or activity row.
///
/// For user and assistant prose, all rows belonging to the same canonical
/// message are joined in part order. That preserves prose that sits on both
/// sides of a tool call. Code fences are copied from the canonical body, never
/// from syntax-highlight output.
#[must_use]
pub fn copy_message<T: Borrow<TranscriptItem>>(
    items: &[T],
    id: &TranscriptItemId,
) -> Option<String> {
    let item = as_item(items.iter().find(|item| &as_item(*item).id == id)?);
    let prose_kind = match item.kind {
        ItemKind::UserText => ItemKind::UserText,
        ItemKind::AssistantText => ItemKind::AssistantText,
        _ => return Some(copy_row_summary(item)),
    };
    let text = message_prose(items, item, prose_kind);
    (!text.is_empty()).then_some(text)
}

/// A one-line or short block summary for an activity row.
#[must_use]
pub fn copy_row_summary(item: &TranscriptItem) -> String {
    if item.kind == ItemKind::ToolGroup {
        let mut text = item.heading.clone();
        for child in &item.children {
            text.push('\n');
            text.push_str("- ");
            text.push_str(&child.label);
        }
        return text;
    }
    match item.kind {
        ItemKind::Tool | ItemKind::Shell | ItemKind::Skill => {
            if item.body.is_empty() {
                item.heading.clone()
            } else {
                format!("{}\n{}", item.heading, item.body)
            }
        }
        _ => item.body.clone(),
    }
}

fn as_item<T: Borrow<TranscriptItem>>(item: &T) -> &TranscriptItem {
    item.borrow()
}

pub(crate) fn message_prose<T: Borrow<TranscriptItem>>(
    items: &[T],
    target: &TranscriptItem,
    kind: ItemKind,
) -> String {
    let mut parts: Vec<&str> = Vec::new();
    for item in items {
        let item = as_item(item);
        let same_source = match &target.message {
            Some(message) => item.message.as_ref() == Some(message),
            None => item.item == target.item,
        };
        if item.kind == kind && same_source && !item.body.is_empty() {
            parts.push(&item.body);
        }
    }
    parts.join("\n\n")
}

#[cfg(test)]
mod tests {
    use harness_api::ItemId;
    use harness_api::MessageId;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::copy_message;
    use super::copy_row_summary;
    use super::next_user_prompt;
    use super::previous_user_prompt;
    use crate::ItemKind;
    use crate::ItemStatus;
    use crate::ToolChild;
    use crate::TranscriptItem;
    use crate::TranscriptItemId;

    fn server() -> ServerId {
        static SERVER: std::sync::OnceLock<ServerId> = std::sync::OnceLock::new();
        *SERVER.get_or_init(ServerId::new)
    }

    fn session() -> SessionKey {
        SessionKey::new(server(), SessionId::try_new("ses_nav").expect("session id"))
    }

    fn message(name: &str) -> MessageId {
        MessageId::try_new(session(), name).expect("message id")
    }

    fn row(id: &str, message: MessageId, kind: ItemKind, body: &str) -> TranscriptItem {
        TranscriptItem {
            level: None,
            background: None,
            id: TranscriptItemId::from_encoded(id),
            session: session(),
            item: ItemId::try_new(session(), None, message.native()).expect("item"),
            message: Some(message),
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

    #[test]
    fn message_less_items_copy_by_item_identity() {
        let mut first = row("a", message("m1"), ItemKind::AssistantText, "first");
        first.message = None;
        let mut second = first.clone();
        second.id = TranscriptItemId::from_encoded("b");
        second.body = "second".into();
        let mut other = second.clone();
        other.item = ItemId::try_new(session(), None, "different").expect("item");
        other.body = "unrelated".into();
        assert_eq!(
            copy_message(
                &[first, second, other],
                &TranscriptItemId::from_encoded("a")
            ),
            Some("first\n\nsecond".into())
        );
    }

    fn transcript() -> Vec<TranscriptItem> {
        vec![
            row("u1", message("m1"), ItemKind::UserText, "first prompt"),
            row("a1", message("m2"), ItemKind::AssistantText, "first answer"),
            row("t1", message("m2"), ItemKind::Tool, "Read src/lib.rs"),
            row("a2", message("m2"), ItemKind::AssistantText, "second part"),
            row("u2", message("m3"), ItemKind::UserText, "second prompt"),
            row(
                "a3",
                message("m4"),
                ItemKind::AssistantText,
                "```rust\nfn main() {}\n```",
            ),
        ]
    }

    #[test]
    fn previous_prompt_from_the_tail_returns_the_last_prompt() {
        let items = transcript();
        let id = previous_user_prompt(&items, None).expect("a prompt should exist");
        assert_eq!(id.as_str(), "u2");
    }

    #[test]
    fn previous_and_next_prompt_walk_in_transcript_order() {
        let items = transcript();
        let second = TranscriptItemId::from_encoded("u2");
        let first = previous_user_prompt(&items, Some(&second)).expect("first prompt");
        assert_eq!(first.as_str(), "u1");
        assert!(previous_user_prompt(&items, Some(first)).is_none());

        let next = next_user_prompt(&items, Some(first)).expect("second prompt");
        assert_eq!(next.as_str(), "u2");
        assert!(next_user_prompt(&items, Some(next)).is_none());
    }

    #[test]
    fn a_missing_anchor_falls_back_to_the_last_prompt() {
        let items = transcript();
        let missing = TranscriptItemId::from_encoded("not-loaded");
        let id = previous_user_prompt(&items, Some(&missing)).expect("prompt");
        assert_eq!(id.as_str(), "u2");
        assert!(next_user_prompt(&items, Some(&missing)).is_none());
    }

    #[test]
    fn copy_message_joins_prose_across_a_tool_row() {
        let items = transcript();
        let id = TranscriptItemId::from_encoded("a1");
        let text = copy_message(&items, &id).expect("assistant prose");
        assert_eq!(text, "first answer\n\nsecond part");
    }

    #[test]
    fn copy_message_preserves_code_fences_verbatim() {
        let items = transcript();
        let id = TranscriptItemId::from_encoded("a3");
        let text = copy_message(&items, &id).expect("assistant prose");
        assert_eq!(text, "```rust\nfn main() {}\n```");
    }

    #[test]
    fn copy_message_for_a_tool_row_returns_a_summary() {
        let items = transcript();
        let id = TranscriptItemId::from_encoded("t1");
        let text = copy_message(&items, &id).expect("summary");
        assert!(text.contains("Read src/lib.rs"));
    }

    #[test]
    fn a_tool_group_summary_lists_its_children() {
        let child = |name: &str| ToolChild {
            description: None,
            command: None,
            delegate: None,
            mcp_server: None,
            id: TranscriptItemId::from_encoded(name),
            name: "read".into(),
            kind: harness_api::ToolKind::Read,
            label: format!("Read {name}"),
            status: ItemStatus::Completed,
            body: String::new(),
            diffs: Vec::new(),
            todos: None,
            has_full_content: true,
            truncated: false,
        };
        let group = TranscriptItem {
            level: None,
            background: None,
            id: TranscriptItemId::from_encoded("g1"),
            session: session(),
            item: ItemId::try_new(session(), None, "m2").expect("item"),
            message: Some(message("m2")),
            kind: ItemKind::ToolGroup,
            content_rev: 0,
            heading: "Read 2 files".into(),
            body: String::new(),
            status: ItemStatus::Completed,
            has_full_content: false,
            truncated: false,
            shell_id: None,
            model: None,
            children: vec![child("a.rs"), child("b.rs")],
            diffs: Vec::new(),
            created_ms: None,
            duration_ms: None,
            exit_code: None,
            shell_end: None,
            marker: None,
        };
        let summary = copy_row_summary(&group);
        assert_eq!(summary, "Read 2 files\n- Read a.rs\n- Read b.rs");
    }
}
