//! Unbounded inspection content for tool and shell rows.
//!
//! Projection keeps every row bounded for painting. When the reader asks to
//! inspect one row, this module reconstructs the same qualified identity and
//! returns the server's unbounded content instead of a display preview.

use conversations::ConversationStore;
use harness_api::ContentPart;
use harness_api::EntryContent;
use harness_api::ToolCall;
use harness_api::ToolContent;
use harness_api::ToolState;
use identity::SessionKey;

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
                    if &crate::projector::tool_row_id(entry, &tool.id, ordinal) == id {
                        return Some(full_tool_text(tool));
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
