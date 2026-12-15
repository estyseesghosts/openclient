//! Unbounded inspection content for tool and shell rows.
//!
//! Projection keeps every row bounded for painting. When the reader asks to
//! inspect one row, this module reconstructs the same qualified identity and
//! returns the server's unbounded content instead of a display preview.

use conversations::ConversationStore;
use harness_api::ContentPart;
use harness_api::ConversationEntry;
use harness_api::EntryContent;
use harness_api::ToolCall;
use harness_api::ToolContent;
use harness_api::ToolState;
use identity::SessionKey;

use crate::projector::tool_child_segment;
use crate::projector::tool_native_segment;
use crate::tools::build_child;
use crate::TranscriptItemId;

/// Returns the unbounded text for one tool or shell row.
///
/// The identity is matched by reconstructing the same qualified ids the
/// projection uses, never by parsing the encoded string. The store must own the
/// requested session. Only tool and shell rows have a full-content contract;
/// other kinds return `None`.
pub fn inspect_item(
    store: &ConversationStore,
    session: &SessionKey,
    id: &TranscriptItemId,
) -> Option<String> {
    if store.session() != session {
        return None;
    }
    for entry in store.messages() {
        match &entry.content {
            EntryContent::Assistant(assistant) => {
                for (ordinal, part) in assistant.parts.iter().enumerate() {
                    let ContentPart::Tool(tool) = part else {
                        continue;
                    };
                    let segment = tool_native_segment(entry, &tool.id, ordinal);
                    if let Some(text) = inspect_expanded(entry, tool, &segment, 0, id) {
                        return Some(text);
                    }
                }
            }
            EntryContent::Shell { output, .. }
                if &TranscriptItemId::entry(entry.item(), entry.message(), "shell") == id =>
            {
                return output.as_ref().map(|output| output.text.clone());
            }
            _ => {}
        }
    }
    None
}

/// The full text for the expanded row with this identity, if the call
/// contributes one: itself when childless or at the depth cap, itself after
/// its children when it failed, else the matching descendant.
fn inspect_expanded(
    entry: &ConversationEntry,
    tool: &ToolCall,
    segment: &str,
    depth: usize,
    id: &TranscriptItemId,
) -> Option<String> {
    let row_id = TranscriptItemId::entry_tool(entry.item(), entry.message(), segment);
    if tool.children.is_empty() || depth >= crate::projector::MAX_TOOL_CHILD_DEPTH {
        return (&row_id == id).then(|| full_tool_text(tool));
    }
    for (index, child) in tool.children.iter().enumerate() {
        let child_segment = tool_child_segment(segment, index, &child.id);
        if let Some(text) = inspect_expanded(entry, child, &child_segment, depth + 1, id) {
            return Some(text);
        }
    }
    (&row_id == id && build_child(tool, row_id).failed()).then(|| full_tool_text(tool))
}

fn full_tool_text(tool: &ToolCall) -> String {
    match &tool.state {
        ToolState::Streaming { input } => input.clone(),
        ToolState::Running { input, .. } => crate::preview::data_preview(input, usize::MAX).0,
        ToolState::Completed { content, .. } => render_tool_content_full(content),
        ToolState::Error { error, content, .. } => {
            format!("{}\n{}", error.message, render_tool_content_full(content))
        }
        ToolState::Unknown(_) => String::new(),
    }
}

/// Concatenates tool content without the inline display bound.
fn render_tool_content_full(content: &[ToolContent]) -> String {
    let mut rendered = String::new();
    for part in content {
        match part {
            ToolContent::Text(text) => {
                if !rendered.is_empty() {
                    rendered.push('\n');
                }
                rendered.push_str(text);
            }
            ToolContent::File { name, mime, .. } => {
                if !rendered.is_empty() {
                    rendered.push('\n');
                }
                rendered.push_str(&format!(
                    "file: {} ({mime})",
                    name.as_deref().unwrap_or("unnamed")
                ));
            }
            ToolContent::Unknown(_) => {
                rendered.push_str("[unsupported tool content]");
            }
        }
    }
    rendered
}
