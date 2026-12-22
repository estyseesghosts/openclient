//! Canonical transcript search.
//!
//! Search runs over projection rows, never over rendered or syntax-highlighted
//! strings. A hit is therefore stable while rows stream and never depends on
//! which widgets happen to be mounted. Headings, canonical bodies and folded
//! child labels are searched; a hit inside a child label navigates to the
//! group row that owns it.

use std::borrow::Borrow;
use std::sync::Arc;

use harness_api::MessageId;

use crate::ItemKind;
use crate::TranscriptItem;
use crate::TranscriptItemId;
use crate::TranscriptRows;

/// Where a search hit was found.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SearchField {
    /// A row heading such as a tool group summary.
    Heading,
    /// Canonical message or tool body text.
    Body,
    /// A label inside a folded tool run.
    Child,
}

/// One matching row, in transcript order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SearchHit {
    /// Row to reveal.
    pub item: TranscriptItemId,
    /// Canonical message the row belongs to, when it has one.
    pub message: Option<MessageId>,
    /// Row family, for presentation.
    pub kind: ItemKind,
    /// Field that produced the match.
    pub field: SearchField,
}

/// Finds rows whose canonical text contains `query`, case-insensitively.
///
/// Each row appears at most once even when several of its fields match, so
/// repeated Next/Previous cannot jump to the same row twice. An empty or
/// whitespace-only query finds nothing.
#[must_use]
pub fn search_transcript<T: Borrow<TranscriptItem>>(items: &[T], query: &str) -> Vec<SearchHit> {
    search_rows(items.iter().map(Borrow::borrow), query)
}

/// Finds matching rows in a published [`TranscriptRows`] revision.
///
/// This is the allocating-free form for clients whose transcript is chunked:
/// it walks the row sequence directly instead of materializing a flat slice.
#[must_use]
pub fn search_transcript_rows(rows: &TranscriptRows, query: &str) -> Vec<SearchHit> {
    search_rows(rows.iter().map(Arc::as_ref), query)
}

fn search_rows<'a>(items: impl Iterator<Item = &'a TranscriptItem>, query: &str) -> Vec<SearchHit> {
    let needle = query.trim().to_lowercase();
    if needle.is_empty() {
        return Vec::new();
    }
    let mut hits = Vec::new();
    for item in items {
        let field = if contains(&item.heading, &needle) {
            Some(SearchField::Heading)
        } else if contains(&item.body, &needle) {
            Some(SearchField::Body)
        } else if item
            .children
            .iter()
            .any(|child| contains(&child.label, &needle))
        {
            Some(SearchField::Child)
        } else {
            None
        };
        if let Some(field) = field {
            hits.push(SearchHit {
                item: item.id.clone(),
                message: item.message.clone(),
                kind: item.kind,
                field,
            });
        }
    }
    hits
}

fn contains(haystack: &str, lowercase_needle: &str) -> bool {
    haystack.to_lowercase().contains(lowercase_needle)
}

#[cfg(test)]
mod tests {
    use harness_api::ItemId;
    use harness_api::MessageId;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::search_transcript;
    use super::search_transcript_rows;
    use super::SearchField;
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
        SessionKey::new(
            server(),
            SessionId::try_new("ses_search").expect("session id"),
        )
    }

    fn row(id: &str, kind: ItemKind, heading: &str, body: &str) -> TranscriptItem {
        TranscriptItem {
            level: None,
            background: None,
            id: TranscriptItemId::from_encoded(id),
            session: session(),
            item: ItemId::try_new(session(), None, "msg_1").expect("item"),
            message: Some(MessageId::try_new(session(), "msg_1").expect("message id")),
            kind,
            content_rev: 0,
            heading: heading.into(),
            body: body.into(),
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

    fn transcript() -> Vec<TranscriptItem> {
        vec![
            row("u1", ItemKind::UserText, "", "Fix the transcript search"),
            row("a1", ItemKind::AssistantText, "", "I will inspect app.rs"),
            row("g1", ItemKind::ToolGroup, "Read 2 files", ""),
        ]
    }

    #[test]
    fn search_is_case_insensitive_and_in_transcript_order() {
        let hits = search_transcript(&transcript(), "TRANSCRIPT");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].item.as_str(), "u1");
        assert_eq!(hits[0].field, SearchField::Body);
    }

    #[test]
    fn several_rows_match_in_order() {
        let hits = search_transcript(&transcript(), "app");
        let ids: Vec<&str> = hits.iter().map(|hit| hit.item.as_str()).collect();
        assert_eq!(ids, ["a1"]);
    }

    #[test]
    fn a_child_label_navigates_to_its_group_row() {
        let mut items = transcript();
        items[2].children.push(ToolChild {
            description: None,
            command: None,
            delegate: None,
            mcp_server: None,
            id: TranscriptItemId::from_encoded("child-1"),
            name: "read".into(),
            kind: harness_api::ToolKind::Read,
            label: "Read src/lib.rs".into(),
            status: ItemStatus::Completed,
            body: String::new(),
            diffs: Vec::new(),
            todos: None,
            has_full_content: true,
            truncated: false,
        });
        let hits = search_transcript(&items, "lib.rs");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].item.as_str(), "g1");
        assert_eq!(hits[0].field, SearchField::Child);
    }

    #[test]
    fn a_row_appears_once_even_when_heading_and_body_both_match() {
        let items = vec![row(
            "g1",
            ItemKind::ToolGroup,
            "Read build.rs",
            "Read build.rs again",
        )];
        let hits = search_transcript(&items, "build.rs");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].field, SearchField::Heading);
    }

    #[test]
    fn an_empty_query_finds_nothing() {
        assert!(search_transcript(&transcript(), "").is_empty());
        assert!(search_transcript(&transcript(), "   ").is_empty());
    }

    #[test]
    fn missing_text_finds_nothing() {
        assert!(search_transcript(&transcript(), "not-present").is_empty());
    }

    #[test]
    fn chunked_rows_match_the_slice_form() {
        let items: Vec<std::sync::Arc<TranscriptItem>> =
            transcript().into_iter().map(std::sync::Arc::new).collect();
        let rows = crate::TranscriptRows::from_items(&items);
        let from_slice = search_transcript(&items, "app");
        let from_rows = search_transcript_rows(&rows, "app");
        assert_eq!(from_rows, from_slice);
        assert!(search_transcript_rows(&rows, "   ").is_empty());
    }
}
