//! Portable copy candidates for one transcript row.
//!
//! Every client offers the same choices from canonical content, never from
//! styled or wrapped rows. Each candidate states how complete its source is,
//! so a bounded preview is never presented as the whole payload. The OS
//! clipboard, terminal OSC 52 and any picker view stay in the renderer.

use std::borrow::Borrow;

use identity::SessionKey;

use crate::navigation::message_prose;
use crate::responses::ExecutionEnd;
use crate::responses::ResponseIndex;
use crate::ItemKind;
use crate::ItemStatus;
use crate::TranscriptItem;
use crate::TranscriptItemId;

/// How much of the source a candidate's text holds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SourceCompleteness {
    /// The text is the whole canonical source.
    Complete,
    /// The text is this client's bounded preview; the full source can be read
    /// on demand.
    ClientPreview,
    /// The server itself kept only part of the source.
    ServerTruncated,
    /// Part of the source lies in history that is not loaded, or has not
    /// arrived yet.
    NotLoaded,
}

/// What a candidate copies.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CopyKind {
    /// The whole response of the execution the row belongs to.
    WholeResponse,
    /// The row's whole message, in part order.
    Message,
    /// One fenced code block, without its fence lines.
    CodeFence {
        /// The info string's first word, when present.
        language: Option<String>,
    },
    /// A tool call's output.
    ToolOutput,
    /// An edit's patch.
    Diff,
    /// A failed call's error text.
    Error,
    /// A shell command's output.
    Shell,
}

/// Identifies one candidate across reprojection.
///
/// It names its session, so a selection kept from another session can never
/// resolve against this one, even when tool call identifiers repeat.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct CopyCandidateId {
    /// The session the row belongs to.
    pub session: SessionKey,
    /// The row, or tool child, the text was read from.
    pub item: TranscriptItemId,
    /// Position among the row's candidates of the same kind.
    pub ordinal: usize,
    /// The kind's stable name.
    pub kind: &'static str,
}

/// One thing the user may copy.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CopyCandidate {
    /// Stable identity.
    pub id: CopyCandidateId,
    /// What is copied.
    pub kind: CopyKind,
    /// Canonical text, byte for byte.
    pub text: String,
    /// How complete `text` is.
    pub source: SourceCompleteness,
}

impl CopyKind {
    const fn name(&self) -> &'static str {
        match self {
            Self::WholeResponse => "response",
            Self::Message => "message",
            Self::CodeFence { .. } => "fence",
            Self::ToolOutput => "tool",
            Self::Diff => "diff",
            Self::Error => "error",
            Self::Shell => "shell",
        }
    }
}

/// Lists the copy candidates for one row, in a stable order.
///
/// Returns nothing when the row is not in `items`.
#[must_use]
pub fn copy_candidates<T: Borrow<TranscriptItem>>(
    items: &[T],
    responses: &ResponseIndex,
    row: &TranscriptItemId,
) -> Vec<CopyCandidate> {
    let Some(item) = items
        .iter()
        .map(Borrow::borrow)
        .find(|item| &item.id == row)
    else {
        return Vec::new();
    };
    let mut out = Candidates {
        session: &item.session,
        list: Vec::new(),
    };
    match item.kind {
        ItemKind::UserText | ItemKind::AssistantText => {
            let text = message_prose(items, item, item.kind);
            let source = if item.status == ItemStatus::Running {
                SourceCompleteness::NotLoaded
            } else {
                SourceCompleteness::Complete
            };
            if item.kind == ItemKind::AssistantText {
                whole_response(&mut out, item, responses);
            }
            for (language, fence) in code_fences(&text) {
                out.push(&item.id, CopyKind::CodeFence { language }, fence, source);
            }
            out.push(&item.id, CopyKind::Message, text, source);
        }
        ItemKind::Tool | ItemKind::Skill => tool_like(&mut out, &item.id, &item_parts(item)),
        ItemKind::ToolGroup => {
            for child in &item.children {
                tool_like(
                    &mut out,
                    &child.id,
                    &Parts {
                        body: &child.body,
                        failed: child.failed(),
                        truncated: child.truncated,
                        recoverable: child.has_full_content,
                        diffs: &child.diffs,
                    },
                );
            }
        }
        ItemKind::Shell => {
            let source = if item.status == ItemStatus::Running {
                SourceCompleteness::NotLoaded
            } else {
                preview_source(item.truncated, item.has_full_content)
            };
            out.push(&item.id, CopyKind::Shell, item.body.clone(), source);
        }
        ItemKind::Reasoning | ItemKind::System | ItemKind::Compaction | ItemKind::Marker => {
            if !item.body.is_empty() {
                out.push(
                    &item.id,
                    CopyKind::Message,
                    item.body.clone(),
                    preview_source(item.truncated, item.has_full_content),
                );
            }
        }
    }
    out.list
}

/// Finds a candidate again after reprojection.
///
/// Refuses a candidate from another session, and one whose row is gone.
#[must_use]
pub fn resolve_candidate<T: Borrow<TranscriptItem>>(
    items: &[T],
    responses: &ResponseIndex,
    session: &SessionKey,
    id: &CopyCandidateId,
) -> Option<CopyCandidate> {
    if &id.session != session {
        return None;
    }
    let row = items
        .iter()
        .map(Borrow::borrow)
        .find(|item| item.id == id.item || item.children.iter().any(|child| child.id == id.item))?;
    copy_candidates(items, responses, &row.id)
        .into_iter()
        .find(|candidate| &candidate.id == id)
}

struct Candidates<'a> {
    session: &'a SessionKey,
    list: Vec<CopyCandidate>,
}

impl Candidates<'_> {
    fn push(
        &mut self,
        item: &TranscriptItemId,
        kind: CopyKind,
        text: String,
        source: SourceCompleteness,
    ) {
        if text.is_empty() {
            return;
        }
        let name = kind.name();
        let ordinal = self
            .list
            .iter()
            .filter(|candidate| &candidate.id.item == item && candidate.id.kind == name)
            .count();
        self.list.push(CopyCandidate {
            id: CopyCandidateId {
                session: self.session.clone(),
                item: item.clone(),
                ordinal,
                kind: name,
            },
            kind,
            text,
            source,
        });
    }
}

struct Parts<'a> {
    body: &'a str,
    failed: bool,
    truncated: bool,
    recoverable: bool,
    diffs: &'a [crate::DiffPreview],
}

fn item_parts(item: &TranscriptItem) -> Parts<'_> {
    Parts {
        body: &item.body,
        failed: item.status == ItemStatus::Failed,
        truncated: item.truncated,
        recoverable: item.has_full_content,
        diffs: &item.diffs,
    }
}

fn tool_like(out: &mut Candidates<'_>, id: &TranscriptItemId, parts: &Parts<'_>) {
    let source = preview_source(parts.truncated, parts.recoverable);
    let kind = if parts.failed {
        CopyKind::Error
    } else {
        CopyKind::ToolOutput
    };
    out.push(id, kind, parts.body.to_owned(), source);
    if !parts.diffs.is_empty() {
        // One copy candidate per row: every file's lines in report order.
        let text = parts
            .diffs
            .iter()
            .flat_map(|diff| diff.lines.iter().map(|line| line.text.as_str()))
            .collect::<Vec<_>>()
            .join("\n");
        let source = if parts.diffs.iter().any(|diff| diff.hidden > 0) {
            SourceCompleteness::ClientPreview
        } else {
            SourceCompleteness::Complete
        };
        out.push(id, CopyKind::Diff, text, source);
    }
}

/// A bounded body with a full-content contract is a client preview; one
/// without such a contract cannot be recovered from this client.
const fn preview_source(truncated: bool, recoverable: bool) -> SourceCompleteness {
    match (truncated, recoverable) {
        (false, _) => SourceCompleteness::Complete,
        (true, true) => SourceCompleteness::ClientPreview,
        (true, false) => SourceCompleteness::ServerTruncated,
    }
}

fn whole_response(out: &mut Candidates<'_>, item: &TranscriptItem, responses: &ResponseIndex) {
    let Some(execution) = responses
        .executions()
        .iter()
        .find(|execution| execution.assistant_messages.contains(&item.item))
    else {
        return;
    };
    let source = match execution.end {
        Some(ExecutionEnd::Succeeded) if execution.grounded => SourceCompleteness::Complete,
        // The opening prompt is in unloaded history, or the execution has
        // not ended: more of this response may exist.
        Some(ExecutionEnd::Succeeded) | None => SourceCompleteness::NotLoaded,
        // A failed or interrupted execution is not a whole response.
        Some(_) => return,
    };
    out.push(
        &item.id,
        CopyKind::WholeResponse,
        execution.text.clone(),
        source,
    );
}

/// Fenced code blocks, in order: (language, body without fence lines).
///
/// A fence closes on a line of the same character at least as long as its
/// opener. An unclosed fence runs to the end, as CommonMark renders it.
fn code_fences(text: &str) -> Vec<(Option<String>, String)> {
    let mut fences = Vec::new();
    let mut open: Option<(char, usize, Option<String>, Vec<&str>)> = None;
    for line in text.lines() {
        let trimmed = line.trim_start();
        let marker = trimmed.chars().next().filter(|c| *c == '`' || *c == '~');
        let run = marker.map_or(0, |c| trimmed.chars().take_while(|x| *x == c).count());
        let closes = open.as_ref().is_some_and(|(c, length, _, _)| {
            marker == Some(*c) && run >= *length && trimmed[run..].trim().is_empty()
        });
        if closes {
            if let Some((_, _, language, body)) = open.take() {
                fences.push((
                    language,
                    body.join(
                        "
",
                    ),
                ));
            }
        } else if let Some((_, _, _, body)) = open.as_mut() {
            body.push(line);
        } else if let Some(m) = marker.filter(|_| run >= 3) {
            let info = trimmed[run..].trim();
            let language = info
                .split_whitespace()
                .next()
                .map(str::to_owned)
                .filter(|_| !(m == '`' && info.contains('`')));
            open = Some((m, run, language, Vec::new()));
        }
    }
    if let Some((_, _, language, body)) = open {
        fences.push((language, body.join("\n")));
    }
    fences
}

#[cfg(test)]
mod tests;
