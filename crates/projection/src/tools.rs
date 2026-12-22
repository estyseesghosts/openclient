//! Tool classification, compact labels and edit diffs.
//!
//! The transcript keeps one row per consecutive tool activity, so this module
//! decides what is safe to fold, what the folded row says, and which bounded
//! evidence a child row may show. It is deliberately renderer-free: the UI
//! formats the returned strings and diff lines.

use harness_api::DataValue;
use harness_api::ToolCall;
use harness_api::ToolContent;
use harness_api::ToolKind;
use harness_api::ToolOutput;
use harness_api::ToolState;

use crate::ItemStatus;
use crate::TodoItem;
use crate::TranscriptItemId;

/// Longest argument summary shown on one child row.
const SUBJECT_CHARS: usize = 72;
/// Characters of a shell command kept for the live transcript entry.
const COMMAND_CHARS: usize = 1_000;
/// Longest bounded body retained for a child.
const BODY_CHARS: usize = 2_400;
/// Diff lines retained for inline display.
const DIFF_LINES: usize = 400;

/// Display category of a tool call.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ToolCategory {
    /// Reading a file or listing a directory.
    Read,
    /// Pattern or content search.
    Search,
    /// Mutating the worktree.
    Edit,
    /// Server-owned shell command.
    Shell,
    /// Code Mode script host.
    Code,
    /// Network fetch or search.
    Web,
    /// Child agent or task delegation.
    Delegate,
    /// MCP or unknown tool.
    Other,
}

/// One line of a bounded edit diff.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DiffLine {
    /// Semantic role, used for colour and indentation.
    pub kind: DiffLineKind,
    /// Complete line, including its diff prefix.
    pub text: String,
    /// Line number in the old file, when the patch came from the server
    /// with hunk headers. `None` for headers, additions, and every line
    /// of a synthesised diff: unknown is never shown as a guessed number.
    pub old_line: Option<u32>,
    /// Line number in the new file, under the same rules as `old_line`.
    pub new_line: Option<u32>,
}

/// Semantic role of a diff line.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DiffLineKind {
    /// File header or hunk boundary.
    Header,
    /// Unchanged context.
    Context,
    /// Added line.
    Add,
    /// Removed line.
    Remove,
}

/// A bounded edit patch with enough structure to render without reparsing.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DiffPreview {
    /// File path claimed by the call, when known.
    pub path: Option<String>,
    /// Retained lines, already bounded.
    pub lines: Vec<DiffLine>,
    /// Number of added lines in the complete patch.
    pub additions: usize,
    /// Number of removed lines in the complete patch.
    pub deletions: usize,
    /// Lines omitted from `lines`.
    pub hidden: usize,
    /// Whether the patch came from a server change report with real hunk
    /// headers. `false` when no hunk header is present, so the file position
    /// is unknown; only `true` previews carry line numbers.
    pub numbered: bool,
}

impl DiffPreview {
    /// `+N −M` summary used in compact rows.
    #[must_use]
    pub fn counts(&self) -> String {
        format!("+{} −{}", self.additions, self.deletions)
    }

    /// Source language inferred from the path, for a small highlighter.
    #[must_use]
    pub fn language(&self) -> Option<&'static str> {
        self.path.as_deref().and_then(language_for)
    }
}

/// One tool call inside a folded activity row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ToolChild {
    /// Qualified item identity, also used by the inspector.
    pub id: TranscriptItemId,
    /// Upstream tool name (for example `read` or `lotus.step_frame`).
    pub name: String,
    /// Typed kind copied from the call; display code reads this, not `name`.
    pub kind: ToolKind,
    /// Short human label, for example `Read src/lib.rs`.
    pub label: String,
    /// What the call is for, in the agent's own words, when it said.
    pub description: Option<String>,
    /// The command a shell call runs, bounded but with its line breaks.
    pub command: Option<String>,
    /// Lifecycle state.
    pub status: ItemStatus,
    /// Bounded result preview.
    pub body: String,
    /// Parsed edit patches, one per changed file in report order.
    pub diffs: Vec<DiffPreview>,
    /// Todo list the call's input carried, when it is a todo call. `None` is
    /// a missing list; `Some` with an empty vector is an empty list.
    pub todos: Option<Vec<TodoItem>>,
    /// Whether the inspector can retrieve more for this call.
    pub has_full_content: bool,
    /// Whether `body` is a truncation.
    pub truncated: bool,
    /// The MCP server named by this call's prefix, set only when the
    /// location's catalog reported that server.
    pub mcp_server: Option<String>,
    /// How a delegate launch ran, copied from the call. `None` for any
    /// other call.
    pub delegate: Option<harness_api::DelegateLaunch>,
}

/// The row status a background agent's reported outcome reads as. A cancelled
/// child has no status of its own in this client, so it reads as unknown
/// rather than as a failure it did not report.
#[must_use]
pub fn background_status(outcome: &harness_api::BackgroundOutcome) -> ItemStatus {
    match outcome {
        harness_api::BackgroundOutcome::Succeeded => ItemStatus::Completed,
        harness_api::BackgroundOutcome::Failed => ItemStatus::Failed,
        harness_api::BackgroundOutcome::Running => ItemStatus::Running,
        harness_api::BackgroundOutcome::Cancelled | harness_api::BackgroundOutcome::Unknown(_) => {
            ItemStatus::Unknown
        }
    }
}

/// Records the MCP server a call's prefix names, but only when the
/// location's catalog reported that server. An unknown prefix stays
/// unattributed.
pub(crate) fn attribute_mcp_server(
    child: &mut ToolChild,
    known_servers: &std::collections::BTreeSet<String>,
) {
    child.mcp_server = match ToolCategory::from(child.kind) {
        ToolCategory::Other => child
            .name
            .split_once('.')
            .map(|(server, _)| server)
            .filter(|server| known_servers.contains(*server))
            .map(str::to_owned),
        _ => None,
    };
}

impl ToolChild {
    /// Whether a failure is visible without expanding the group.
    #[must_use]
    pub fn failed(&self) -> bool {
        self.status == ItemStatus::Failed
    }
}

impl From<ToolKind> for ToolCategory {
    /// Maps a typed tool kind to its display category. `Write` renders as an
    /// edit, and `Todo` keeps the `Other` rendering that unnamed tools had.
    fn from(kind: ToolKind) -> Self {
        match kind {
            ToolKind::Read => Self::Read,
            ToolKind::Search => Self::Search,
            ToolKind::Edit | ToolKind::Write => Self::Edit,
            ToolKind::Shell => Self::Shell,
            ToolKind::Code => Self::Code,
            ToolKind::Web => Self::Web,
            ToolKind::Delegate => Self::Delegate,
            ToolKind::Todo | ToolKind::Other => Self::Other,
        }
    }
}

/// Builds one child row from a tool part.
#[must_use]
pub(crate) fn build_child(tool: &ToolCall, id: TranscriptItemId) -> ToolChild {
    let (status, mut body, has_full_content, mut truncated) = presentation(tool);
    let diffs = edit_diffs(tool);
    let todos = todo_list(tool);
    let path = tool_path(tool);
    let totals = (!diffs.is_empty()).then(|| {
        diffs.iter().fold((0, 0), |(added, removed), diff| {
            (added + diff.additions, removed + diff.deletions)
        })
    });
    let label = sanitize_terminal_text(&label(tool, path.as_deref(), totals));
    if !diffs.is_empty() && status != ItemStatus::Failed {
        // The patch is the useful evidence, not the raw input JSON. One line
        // per file keeps every changed path visible. A failed edit keeps its
        // error text so the failure is never hidden.
        body = diffs
            .iter()
            .map(|diff| {
                format!(
                    "{}{}",
                    diff.path.as_deref().unwrap_or("file"),
                    if diff.additions + diff.deletions == 0 {
                        String::new()
                    } else {
                        format!("  {}", diff.counts())
                    }
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        truncated = diffs.iter().any(|diff| diff.hidden > 0);
    }
    let target = &tool.input_target;
    let spoken = |text: Option<&str>, limit: usize| {
        text.map(str::trim)
            .filter(|text| !text.is_empty())
            .map(|text| sanitize_terminal_text(&clip(text, limit).0))
    };
    let description = spoken(target.description.as_deref().map(first_line), SUBJECT_CHARS);
    let command = (ToolCategory::from(tool.kind) == ToolCategory::Shell)
        .then(|| spoken(target.command.as_deref(), COMMAND_CHARS))
        .flatten();
    ToolChild {
        description,
        command,
        mcp_server: None,
        delegate: tool.delegate.clone(),
        kind: tool.kind,
        id,
        name: tool.name.clone(),
        label,
        status,
        body: sanitize_terminal_text(&body),
        diffs,
        todos,
        has_full_content,
        truncated,
    }
}

/// Todo list a call's settled input carries. Only a typed todo call has one,
/// and a streaming or unknown call has nothing settled to read.
fn todo_list(tool: &ToolCall) -> Option<Vec<TodoItem>> {
    if tool.kind != ToolKind::Todo {
        return None;
    }
    match &tool.state {
        ToolState::Running { input, .. }
        | ToolState::Completed { input, .. }
        | ToolState::Error { input, .. } => crate::todo::from_input(input),
        ToolState::Streaming { .. } | ToolState::Unknown(_) => None,
    }
}

/// Summary for a folded row, in first-appearance order.
///
/// The wording follows Margarita: `Read 3 files, ran 2 shell commands,
/// edited 1 file`. A known MCP namespace is counted by server name; an
/// unknown tool is never attributed to a server that did not claim it.
#[must_use]
pub fn summarize(children: &[ToolChild]) -> String {
    struct Bucket {
        key: String,
        phrase: String,
        count: usize,
    }

    let mut buckets: Vec<Bucket> = Vec::new();
    for child in children {
        let category = ToolCategory::from(child.kind);
        let (key, phrase) = match category {
            ToolCategory::Read => ("read".to_owned(), "Read".to_owned()),
            ToolCategory::Search => ("search".to_owned(), "Searched for".to_owned()),
            ToolCategory::Edit => ("edit".to_owned(), "Edited".to_owned()),
            ToolCategory::Shell => ("shell".to_owned(), "Ran".to_owned()),
            ToolCategory::Code => ("code".to_owned(), "Ran".to_owned()),
            ToolCategory::Web => ("web".to_owned(), "Fetched".to_owned()),
            ToolCategory::Delegate => ("delegate".to_owned(), "Delegated".to_owned()),
            ToolCategory::Other => match child.mcp_server.as_deref() {
                Some(server) => (format!("server:{server}"), format!("Called {server}")),
                None => ("other".to_owned(), "Ran".to_owned()),
            },
        };
        if let Some(bucket) = buckets.iter_mut().find(|bucket| bucket.key == key) {
            bucket.count += 1;
        } else {
            buckets.push(Bucket {
                key,
                phrase,
                count: 1,
            });
        }
    }

    buckets
        .iter()
        .enumerate()
        .map(|(index, bucket)| {
            let text = match bucket.key.as_str() {
                "read" => format!("Read {} {}", bucket.count, word(bucket.count, "file")),
                "search" => format!(
                    "Searched for {} {}",
                    bucket.count,
                    word(bucket.count, "pattern")
                ),
                "edit" => format!("Edited {} {}", bucket.count, word(bucket.count, "file")),
                "shell" => format!(
                    "Ran {} {}",
                    bucket.count,
                    word(bucket.count, "shell command")
                ),
                "code" => format!("Ran {} {}", bucket.count, word(bucket.count, "code script")),
                "web" => format!("Fetched {} {}", bucket.count, word(bucket.count, "page")),
                "delegate" => format!("Delegated {} {}", bucket.count, word(bucket.count, "task")),
                "other" => format!("Ran {} {}", bucket.count, word(bucket.count, "other tool")),
                key if key.starts_with("server:") => format!(
                    "{} {} {}",
                    bucket.phrase,
                    bucket.count,
                    word(bucket.count, "time")
                ),
                _ => format!("Ran {} {}", bucket.count, word(bucket.count, "tool")),
            };
            if index == 0 {
                text
            } else {
                let mut chars = text.chars();
                match chars.next() {
                    Some(first) => first.to_lowercase().collect::<String>() + chars.as_str(),
                    None => text,
                }
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn word(count: usize, singular: &'static str) -> &'static str {
    if count == 1 {
        singular
    } else {
        match singular {
            "file" => "files",
            "pattern" => "patterns",
            "shell command" => "shell commands",
            "code script" => "code scripts",
            "page" => "pages",
            "task" => "tasks",
            "other tool" => "other tools",
            "time" => "times",
            _ => "tools",
        }
    }
}

/// Best single-line label for a tool call.
#[must_use]
/// `totals` is the summed `(additions, deletions)` over every file the call
/// changed, so a multi-file label reports the whole call.
pub(crate) fn label(tool: &ToolCall, path: Option<&str>, totals: Option<(usize, usize)>) -> String {
    let category = ToolCategory::from(tool.kind);
    let target = &tool.input_target;
    let subject = match category {
        ToolCategory::Read => path.map(str::to_owned).or_else(|| {
            first_text(&[
                target.path.as_deref(),
                target.file_path.as_deref(),
                target.file.as_deref(),
                target.pattern.as_deref(),
            ])
        }),
        ToolCategory::Search => first_text(&[
            target.pattern.as_deref(),
            target.query.as_deref(),
            target.description.as_deref(),
            target.path.as_deref(),
        ]),
        ToolCategory::Edit => path.map(str::to_owned).or_else(|| {
            first_text(&[
                target.path.as_deref(),
                target.file_path.as_deref(),
                target.file.as_deref(),
                target.patch_text.as_deref(),
            ])
        }),
        ToolCategory::Shell => {
            first_text(&[target.command.as_deref(), target.description.as_deref()])
        }
        ToolCategory::Code => first_text(&[
            target.description.as_deref(),
            target.language.as_deref(),
            target.code.as_deref(),
        ]),
        ToolCategory::Web => first_text(&[
            target.url.as_deref(),
            target.query.as_deref(),
            target.description.as_deref(),
        ]),
        ToolCategory::Delegate => first_text(&[
            target.description.as_deref(),
            target.prompt.as_deref(),
            target.task.as_deref(),
            target.agent.as_deref(),
            target.name.as_deref(),
            target.id.as_deref(),
        ]),
        ToolCategory::Other => first_text(&[
            target.description.as_deref(),
            target.path.as_deref(),
            target.command.as_deref(),
            target.query.as_deref(),
        ]),
    };
    let prefix = match category {
        ToolCategory::Read => "Read",
        ToolCategory::Search => "Search",
        ToolCategory::Edit => "Edit",
        ToolCategory::Shell => "Shell",
        ToolCategory::Code => "Code",
        ToolCategory::Web => "Fetch",
        ToolCategory::Delegate => "Delegate",
        ToolCategory::Other => tool.name.as_str(),
    };
    let mut text = match subject.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(subject) => format!("{prefix} {}", first_line(subject)),
        None => prefix.to_owned(),
    };
    if let Some((additions, deletions)) = totals {
        if additions + deletions > 0 {
            text.push_str(&format!("  +{additions} −{deletions}"));
        }
    }
    clip(&text, SUBJECT_CHARS).0
}

/// The body a tool's typed output contributes: the bounded text so far, and
/// whether any of it was cut, either here or by the store.
fn output_body(output: Option<&ToolOutput>) -> (String, bool) {
    let Some(output) = output else {
        return (String::new(), false);
    };
    let (body, clipped) = clip(&output.text, BODY_CHARS);
    (body, clipped || output.truncated)
}

fn presentation(tool: &ToolCall) -> (ItemStatus, String, bool, bool) {
    match &tool.state {
        // Streamed arguments are raw input, which a running row never shows
        // as its body; the body waits for typed output.
        ToolState::Streaming { .. } => (ItemStatus::Running, String::new(), false, false),
        ToolState::Running { output, .. } => {
            let (body, truncated) = output_body(output.as_ref());
            (ItemStatus::Running, body, false, truncated)
        }
        ToolState::Completed {
            content, output, ..
        } => {
            // The terminal result is canonical; streamed output only stands in
            // for it when the settle carried no content.
            if content.is_empty() {
                let (body, truncated) = output_body(output.as_ref());
                return (ItemStatus::Completed, body, true, truncated);
            }
            let mut preview = crate::preview::BoundedPreview::new(BODY_CHARS);
            for part in content {
                append_content_bounded(&mut preview, part);
            }
            let (body, truncated) = preview.finish();
            (ItemStatus::Completed, body, true, truncated)
        }
        ToolState::Error {
            error,
            content,
            output,
            ..
        } => {
            let mut preview = crate::preview::BoundedPreview::new(BODY_CHARS);
            preview.push_str(&error.message);
            preview.push_char('\n');
            for part in content {
                append_content_bounded(&mut preview, part);
            }
            if content.is_empty() {
                if let Some(output) = output {
                    preview.push_str(&output.text);
                }
            }
            let (body, truncated) = preview.finish();
            let stored = output.as_ref().is_some_and(|output| output.truncated);
            (ItemStatus::Failed, body, true, truncated || stored)
        }
        ToolState::Unknown(_) => (ItemStatus::Unknown, String::new(), false, false),
    }
}

/// Removes terminal control sequences from text intended for a transcript row.
///
/// The inspector retains the original available text; this display copy only
/// drops escape sequences that could move the cursor or change colours outside
/// the row. Newlines and tabs are preserved.
#[must_use]
pub fn sanitize_terminal_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(character) = chars.next() {
        if character == '\u{1b}' {
            match chars.next() {
                Some('[') => {
                    // CSI: consume parameter/intermediate bytes up to a final.
                    for byte in chars.by_ref() {
                        if ('\u{40}'..='\u{7e}').contains(&byte) {
                            break;
                        }
                    }
                }
                Some(']') => {
                    // OSC: consume until BEL or ST.
                    while let Some(byte) = chars.next() {
                        if byte == '\u{7}' {
                            break;
                        }
                        if byte == '\u{1b}' && chars.peek() == Some(&'\\') {
                            chars.next();
                            break;
                        }
                    }
                }
                Some(other) => {
                    // A two-byte escape; drop it.
                    let _ = other;
                }
                None => break,
            }
            continue;
        }
        if character == '\n' || character == '\t' || !character.is_control() {
            out.push(character);
        }
    }
    out
}

fn append_content_bounded(output: &mut crate::preview::BoundedPreview, part: &ToolContent) {
    // Separators key on the accumulated text, exactly as the unbounded
    // builder did: an empty leading part must not leave a stray newline.
    if !output.is_empty() {
        output.push_char('\n');
    }
    match part {
        ToolContent::Text(text) => output.push_str(text),
        ToolContent::File { name, mime, .. } => output.push_str(&format!(
            "file: {} ({mime})",
            name.as_deref().unwrap_or("unnamed")
        )),
        ToolContent::Unknown(_) => output.push_str("[unsupported tool content]"),
    }
}

/// File path an edit-like call claims to touch.
#[must_use]
pub(crate) fn tool_path(tool: &ToolCall) -> Option<String> {
    let target = &tool.input_target;
    first_text(&[
        target.file_path.as_deref(),
        target.path.as_deref(),
        target.file.as_deref(),
        target.file_name.as_deref(),
    ])
    .or_else(|| {
        metadata(tool).and_then(|metadata| {
            for key in ["diffFile", "file", "path", "filePath"] {
                if let Some(value) = object_string(metadata, key) {
                    return Some(value.to_owned());
                }
            }
            None
        })
    })
}

/// The file changes a tool call reported, as one bounded diff per file, in
/// the order the server reported them.
///
/// Reads only the typed `changes` that the backend adapter filled from the
/// server's own report. Nothing is synthesized from edit input or write
/// content, so a call without reported changes has no diff, and every
/// numbered line comes from a server hunk header. Each file keeps its own
/// path and hunks, so a call that touches three files yields three previews.
/// A file with no patch text has nothing to show and is skipped.
#[must_use]
pub(crate) fn edit_diffs(tool: &ToolCall) -> Vec<DiffPreview> {
    tool.changes
        .iter()
        .filter(|change| !change.patch.trim().is_empty())
        .map(|change| parse_patch(Some(change.file.clone()), &change.patch, true))
        .collect()
}

fn parse_patch(path: Option<String>, patch: &str, numbered: bool) -> DiffPreview {
    let mut additions = 0;
    let mut deletions = 0;
    let mut lines = Vec::new();
    let mut hidden = 0;
    let mut old_next: Option<u32> = None;
    let mut new_next: Option<u32> = None;
    let mut seen_hunk = false;
    for raw in patch.replace("\r\n", "\n").split('\n') {
        // "\ No newline at end of file" annotates the previous line; it is
        // not content and must not advance either line counter.
        if raw.starts_with('\\') {
            continue;
        }
        // A patch ending in "\n" splits into a trailing "" that is not a row.
        // A real blank context line is a single space, so it is kept.
        if raw.is_empty() {
            continue;
        }
        // Before the first hunk, the git preamble is not diff content. Inside
        // a hunk a line starting "--" or "++" is removed/added content.
        if !seen_hunk && is_preamble(raw) {
            continue;
        }
        let kind = if raw.starts_with("@@") {
            DiffLineKind::Header
        } else if raw.starts_with('+') {
            additions += 1;
            DiffLineKind::Add
        } else if raw.starts_with('-') {
            deletions += 1;
            DiffLineKind::Remove
        } else {
            DiffLineKind::Context
        };
        // Numbering follows the hunk headers of a server patch: context
        // advances both counters, `-` old only, `+` new only. A malformed
        // header leaves this hunk unnumbered rather than guessing.
        if kind == DiffLineKind::Header && raw.starts_with("@@") {
            seen_hunk = true;
        }
        if numbered && kind == DiffLineKind::Header && raw.starts_with("@@") {
            match parse_hunk_header(raw) {
                Some((old_start, new_start)) => {
                    old_next = Some(old_start);
                    new_next = Some(new_start);
                }
                None => {
                    old_next = None;
                    new_next = None;
                }
            }
        }
        let (old_line, new_line) = if !numbered || kind == DiffLineKind::Header {
            (None, None)
        } else {
            let old_line = match kind {
                DiffLineKind::Add => None,
                _ => old_next,
            };
            let new_line = match kind {
                DiffLineKind::Remove => None,
                _ => new_next,
            };
            match kind {
                DiffLineKind::Add => new_next = new_next.map(|n| n.saturating_add(1)),
                DiffLineKind::Remove => old_next = old_next.map(|n| n.saturating_add(1)),
                DiffLineKind::Context => {
                    old_next = old_next.map(|n| n.saturating_add(1));
                    new_next = new_next.map(|n| n.saturating_add(1));
                }
                DiffLineKind::Header => {}
            }
            (old_line, new_line)
        };
        if lines.len() < DIFF_LINES {
            lines.push(DiffLine {
                kind,
                text: sanitize_terminal_text(raw),
                old_line,
                new_line,
            });
        } else {
            hidden += 1;
        }
    }
    DiffPreview {
        path,
        lines,
        additions,
        deletions,
        hidden,
        numbered,
    }
}

/// Whether a line before the first hunk is patch preamble rather than
/// content: the `Index:` line, the `=====` separator, and `---`/`+++`.
fn is_preamble(raw: &str) -> bool {
    raw.starts_with("Index:")
        || raw.starts_with("=====")
        || raw.starts_with("---")
        || raw.starts_with("+++")
}

/// Parses `@@ -a[,b] +c[,d] @@`, returning the hunk starts. Both starts and
/// counts must parse as numbers; a malformed header leaves the hunk
/// unnumbered instead of trusting its starts.
fn parse_hunk_header(raw: &str) -> Option<(u32, u32)> {
    let mut parts = raw.split_whitespace();
    if parts.next()? != "@@" {
        return None;
    }
    let old = parts.next()?;
    let new = parts.next()?;
    let parse = |part: &str, sign: char| -> Option<u32> {
        let body = part.strip_prefix(sign)?;
        let (start, count) = match body.split_once(',') {
            Some((start, count)) => (start, count),
            None => (body, "1"),
        };
        let start: u32 = start.parse().ok()?;
        // The count is validated even though numbering only needs the
        // start; a header whose count is not a number is malformed.
        let _: u32 = count.parse().ok()?;
        // A zero start means "no lines on this side"; the next numbered
        // line is still start + 1 for the other side's counterpart.
        Some(start)
    };
    Some((parse(old, '-')?, parse(new, '+')?))
}

/// Language name inferred from a file extension.
#[must_use]
pub(crate) fn language_for(path: &str) -> Option<&'static str> {
    let extension = path.rsplit_once('.')?.1.to_ascii_lowercase();
    Some(match extension.as_str() {
        "rs" => "rust",
        "ts" | "tsx" | "mts" | "cts" => "typescript",
        "js" | "jsx" | "mjs" | "cjs" => "javascript",
        "py" => "python",
        "go" => "go",
        "zig" => "zig",
        "c" | "h" => "c",
        "cc" | "cpp" | "cxx" | "hpp" => "cpp",
        "json" => "json",
        "md" => "markdown",
        "sh" | "bash" | "zsh" => "bash",
        "yml" | "yaml" => "yaml",
        "html" => "html",
        "css" => "css",
        _ => return None,
    })
}

fn object_string<'a>(value: &'a DataValue, key: &str) -> Option<&'a str> {
    let DataValue::Object(values) = value else {
        return None;
    };
    match values.get(key)? {
        DataValue::Text(text) => Some(text),
        _ => None,
    }
}

fn metadata(tool: &ToolCall) -> Option<&DataValue> {
    match &tool.state {
        ToolState::Running { metadata, .. }
        | ToolState::Completed { metadata, .. }
        | ToolState::Error { metadata, .. } => Some(metadata),
        ToolState::Streaming { .. } | ToolState::Unknown(_) => None,
    }
}

/// The first non-empty value, in the order the keys were listed.
fn first_text(values: &[Option<&str>]) -> Option<String> {
    values
        .iter()
        .flatten()
        .find(|value| !value.is_empty())
        .map(|value| (*value).to_owned())
}

fn first_line(text: &str) -> &str {
    text.lines().next().unwrap_or(text)
}

fn clip(text: &str, limit: usize) -> (String, bool) {
    let mut out = String::with_capacity(text.len().min(limit));
    for (count, ch) in text.chars().enumerate() {
        if count >= limit {
            return (out, true);
        }
        out.push(ch);
    }
    (out, false)
}

#[cfg(test)]
mod tests {
    use harness_api::ContentError;
    use harness_api::ConversationTime;
    use serde_json::Value;

    use super::*;
    use crate::TodoStatus;

    fn value(raw: Value) -> DataValue {
        match raw {
            Value::Null => DataValue::Null,
            Value::Bool(value) => DataValue::Boolean(value),
            Value::Number(number) => {
                if let Some(value) = number.as_i64() {
                    DataValue::Signed(value)
                } else if let Some(value) = number.as_u64() {
                    DataValue::Unsigned(value)
                } else {
                    DataValue::Float(number.as_f64().expect("number"))
                }
            }
            Value::String(text) => DataValue::Text(text),
            Value::Array(items) => DataValue::Sequence(items.into_iter().map(value).collect()),
            Value::Object(items) => DataValue::Object(
                items
                    .into_iter()
                    .map(|(key, item)| (key, value(item)))
                    .collect(),
            ),
        }
    }

    fn edit(kind: harness_api::ToolKind, name: &str, input: Value) -> ToolCall {
        ToolCall {
            delegate: None,
            input_target: harness_api::ToolInputTarget::from_input(&value(input.clone())),
            title: None,
            summary: None,
            kind,
            id: "tool_1".into(),
            name: name.into(),
            executed: true,
            state: ToolState::Completed {
                output: None,
                input: value(input),
                content: Vec::new(),
                metadata: DataValue::Null,
            },
            time: ConversationTime::default(),
            children: Vec::new(),
            changes: Vec::new(),
        }
    }

    #[test]
    fn a_reported_change_renders_with_its_counts() {
        let tool = server_patch_tool("@@ -1,1 +1,1 @@\n-old\n+new\n");
        let diff = edit_diffs(&tool).into_iter().next().expect("diff");
        assert_eq!(diff.path.as_deref(), Some("src/lib.rs"));
        assert_eq!((diff.additions, diff.deletions), (1, 1));
        assert!(diff.lines.iter().any(|line| line.kind == DiffLineKind::Add));
        assert!(diff
            .lines
            .iter()
            .any(|line| line.kind == DiffLineKind::Remove));
    }

    #[test]
    fn each_changed_file_keeps_its_own_preview_in_report_order() {
        let mut tool = server_patch_tool("");
        tool.changes = ["src/a.rs", "src/b.rs", "src/c.rs"]
            .into_iter()
            .map(|file| harness_api::FileDiff {
                file: file.to_owned(),
                patch: "@@ -1 +1 @@\n-old\n+new\n".to_owned(),
                additions: 1,
                deletions: 1,
                status: harness_api::FileStatus::Modified,
                more: false,
            })
            .collect();
        let diffs = edit_diffs(&tool);
        let paths: Vec<Option<&str>> = diffs.iter().map(|diff| diff.path.as_deref()).collect();
        assert_eq!(
            paths,
            [Some("src/a.rs"), Some("src/b.rs"), Some("src/c.rs")]
        );
        assert!(diffs
            .iter()
            .all(|diff| (diff.additions, diff.deletions) == (1, 1) && diff.lines.len() == 3));
        let child = build_child(&tool, TranscriptItemId::from_encoded("multi"));
        assert_eq!(child.diffs, diffs);
        assert_eq!(child.body.lines().count(), 3, "one body line per file");
        assert!(
            child.label.ends_with("+3 −3"),
            "the label sums every file: {}",
            child.label
        );
    }

    fn server_patch_tool(patch: &str) -> ToolCall {
        let mut tool = edit(
            harness_api::ToolKind::Edit,
            "edit",
            serde_json::json!({ "filePath": "src/lib.rs" }),
        );
        tool.state = ToolState::Completed {
            output: None,
            input: value(serde_json::json!({ "filePath": "src/lib.rs" })),
            content: Vec::new(),
            metadata: DataValue::Null,
        };
        tool.changes = vec![harness_api::FileDiff {
            file: "src/lib.rs".to_owned(),
            patch: patch.to_owned(),
            additions: 0,
            deletions: 0,
            status: harness_api::FileStatus::Modified,
            more: false,
        }];
        tool
    }

    #[test]
    fn server_patch_numbers_restart_at_each_hunk() {
        let patch = "--- a/src/lib.rs\n+++ b/src/lib.rs\n@@ -10,3 +20,3 @@\n ctx\n-old\n+new\n@@ -100,2 +200,2 @@\n ctx2\n+added\n";
        let diff = edit_diffs(&server_patch_tool(patch))
            .into_iter()
            .next()
            .expect("diff");
        assert!(diff.numbered);
        let numbered: Vec<(DiffLineKind, Option<u32>, Option<u32>)> = diff
            .lines
            .iter()
            .map(|line| (line.kind, line.old_line, line.new_line))
            .collect();
        assert_eq!(
            numbered,
            vec![
                (DiffLineKind::Header, None, None),
                (DiffLineKind::Context, Some(10), Some(20)),
                (DiffLineKind::Remove, Some(11), None),
                (DiffLineKind::Add, None, Some(21)),
                (DiffLineKind::Header, None, None),
                (DiffLineKind::Context, Some(100), Some(200)),
                (DiffLineKind::Add, None, Some(201)),
            ]
        );
    }

    #[test]
    fn malformed_hunk_header_leaves_the_hunk_unnumbered() {
        let patch = "--- a/f\n+++ b/f\n@@ nonsense @@\n ctx\n+new\n";
        let diff = edit_diffs(&server_patch_tool(patch))
            .into_iter()
            .next()
            .expect("diff");
        assert!(diff.numbered, "provenance is still the server");
        assert!(diff
            .lines
            .iter()
            .all(|line| line.old_line.is_none() && line.new_line.is_none()));
    }

    #[test]
    fn edit_input_without_reported_changes_has_no_diff() {
        let tool = edit(
            harness_api::ToolKind::Edit,
            "edit",
            serde_json::json!({"filePath": "src/lib.rs", "oldString": "old", "newString": "new"}),
        );
        assert!(edit_diffs(&tool).is_empty());
    }

    #[test]
    fn a_huge_completed_body_is_bounded_and_its_tail_never_read() {
        // The bound is observable here, not just in the final length: a
        // 2M-char first part fills the budget on its own, so the tail
        // marker part contributes nothing. Concatenate-then-clip would
        // also drop the tail, but only after copying the whole body;
        // the bounded builder stops consuming parts once full.
        let mut tool = edit(
            harness_api::ToolKind::Read,
            "read",
            serde_json::json!({ "filePath": "big.rs" }),
        );
        tool.state = ToolState::Completed {
            output: None,
            input: value(serde_json::json!({ "filePath": "big.rs" })),
            content: vec![
                ToolContent::Text("x".repeat(2_000_000)),
                ToolContent::Text("TAILMARKER".into()),
            ],
            metadata: DataValue::Null,
        };
        let child = build_child(&tool, TranscriptItemId::from_encoded("huge"));
        assert!(child.truncated);
        assert_eq!(child.body.chars().count(), BODY_CHARS);
        assert!(!child.body.contains("TAILMARKER"));
    }

    #[test]
    fn an_empty_leading_part_adds_no_separator() {
        let mut tool = edit(
            harness_api::ToolKind::Read,
            "read",
            serde_json::json!({ "filePath": "a.rs" }),
        );
        tool.state = ToolState::Completed {
            output: None,
            input: value(serde_json::json!({ "filePath": "a.rs" })),
            content: vec![
                ToolContent::Text(String::new()),
                ToolContent::Text("hello".into()),
            ],
            metadata: DataValue::Null,
        };
        let child = build_child(&tool, TranscriptItemId::from_encoded("empty-first"));
        assert_eq!(child.body, "hello");
    }

    #[test]
    fn write_content_without_reported_changes_has_no_diff() {
        let tool = edit(
            harness_api::ToolKind::Write,
            "write",
            serde_json::json!({"filePath": "src/new.rs", "content": "fn main() {}\n"}),
        );
        assert!(edit_diffs(&tool).is_empty());
    }

    #[test]
    fn patch_parser_treats_marker_content_as_content_and_skips_no_newline_notes() {
        // A removed line whose content starts "--" and an added line whose
        // content starts "++" are content inside a hunk, not file headers.
        // The "\ No newline" note advances neither counter.
        let patch = "--- a/f\n+++ b/f\n@@ -10,3 +20,3 @@\n ctx\n---not-a-header\n\\ No newline at end of file\n+++not-a-header\n";
        let diff = edit_diffs(&server_patch_tool(patch))
            .into_iter()
            .next()
            .expect("diff");
        assert_eq!((diff.additions, diff.deletions), (1, 1), "{diff:?}");
        let numbered: Vec<(DiffLineKind, Option<u32>, Option<u32>)> = diff
            .lines
            .iter()
            .map(|line| (line.kind, line.old_line, line.new_line))
            .collect();
        assert_eq!(
            numbered,
            vec![
                (DiffLineKind::Header, None, None),
                (DiffLineKind::Context, Some(10), Some(20)),
                (DiffLineKind::Remove, Some(11), None),
                (DiffLineKind::Add, None, Some(21)),
            ]
        );
    }

    #[test]
    fn patch_preamble_is_dropped_leaving_only_hunk_rows() {
        let patch = "Index: src/lib.rs\n===================================================================\n--- a/src/lib.rs\n+++ b/src/lib.rs\n@@ -10,2 +10,2 @@\n-old\n+new\n ctx\n";
        let diff = edit_diffs(&server_patch_tool(patch))
            .into_iter()
            .next()
            .expect("diff");
        let kinds: Vec<(DiffLineKind, &str)> = diff
            .lines
            .iter()
            .map(|line| (line.kind, line.text.as_str()))
            .collect();
        assert_eq!(
            kinds,
            vec![
                (DiffLineKind::Header, "@@ -10,2 +10,2 @@"),
                (DiffLineKind::Remove, "-old"),
                (DiffLineKind::Add, "+new"),
                (DiffLineKind::Context, " ctx"),
            ]
        );
        assert_eq!((diff.additions, diff.deletions), (1, 1));
    }

    #[test]
    fn trailing_newline_adds_no_empty_row_and_blank_context_is_kept() {
        // " " is a real empty context line; the final "\n" is not a row.
        let patch = "@@ -1,3 +1,3 @@\n a\n \n-b\n+c\n";
        let diff = edit_diffs(&server_patch_tool(patch))
            .into_iter()
            .next()
            .expect("diff");
        let texts: Vec<&str> = diff.lines.iter().map(|line| line.text.as_str()).collect();
        assert_eq!(texts, vec!["@@ -1,3 +1,3 @@", " a", " ", "-b", "+c"]);
        assert!(diff.lines.iter().all(|line| !line.text.is_empty()));
        assert_eq!(diff.hidden, 0);
    }

    #[test]
    fn a_hunk_header_with_a_non_numeric_count_is_malformed() {
        let patch = "--- a/f\n+++ b/f\n@@ -10,x +20,2 @@\n ctx\n";
        let diff = edit_diffs(&server_patch_tool(patch))
            .into_iter()
            .next()
            .expect("diff");
        assert!(diff
            .lines
            .iter()
            .all(|line| line.old_line.is_none() && line.new_line.is_none()));
    }

    #[test]
    fn labels_stay_short_and_prefer_the_file_path() {
        let tool = edit(
            harness_api::ToolKind::Read,
            "read",
            serde_json::json!({ "filePath": "a/very/long/path/that/still/reads.rs" }),
        );
        let child = build_child(&tool, TranscriptItemId::from_encoded("x"));
        assert!(child.label.starts_with("Read "));
        assert!(child.label.contains("still/reads.rs"));
    }

    #[test]
    fn terminal_colour_escapes_never_reach_a_transcript_row() {
        assert_eq!(
            sanitize_terminal_text("\u{1b}[31;1mred\u{1b}[0m normal"),
            "red normal"
        );
    }

    #[test]
    fn a_failed_edit_keeps_its_error_text_instead_of_the_diff_summary() {
        let tool = ToolCall {
            delegate: None,
            input_target: harness_api::ToolInputTarget::from_input(&value(
                serde_json::json!({"filePath": "src/lib.rs", "oldString": "old", "newString": "new"}),
            )),
            title: None,
            summary: None,
            kind: harness_api::ToolKind::Edit,
            id: "tool_2".into(),
            name: "edit".into(),
            executed: true,
            state: ToolState::Error {
                output: None,
                input: value(
                    serde_json::json!({"filePath": "src/lib.rs", "oldString": "old", "newString": "new"}),
                ),
                error: ContentError {
                    kind: "tool".into(),
                    message: "the file changed on disk".into(),
                    status: None,
                    response_body: None,
                    retry_after_ms: None,
                },
                content: Vec::new(),
                metadata: DataValue::Null,
            },
            time: ConversationTime::default(),
            children: Vec::new(),
            changes: vec![harness_api::FileDiff {
                file: "src/lib.rs".into(),
                patch: "@@ -1 +1 @@\n-old\n+new\n".into(),
                additions: 1,
                deletions: 1,
                status: harness_api::FileStatus::Modified,
                more: false,
            }],
        };
        let child = build_child(&tool, TranscriptItemId::from_encoded("failed"));
        assert_eq!(child.status, ItemStatus::Failed);
        assert!(child.body.contains("the file changed on disk"));
        assert!(
            !child.diffs.is_empty(),
            "the failed patch is still inspectable"
        );
    }

    #[test]
    fn an_mcp_prefix_is_named_only_when_the_location_reports_that_server() {
        let tool = build_child(
            &edit(
                harness_api::ToolKind::Other,
                "github.issue",
                serde_json::json!({}),
            ),
            TranscriptItemId::from_encoded("mcp"),
        );
        let mut attributed = tool.clone();
        attribute_mcp_server(
            &mut attributed,
            &std::collections::BTreeSet::from(["github".to_owned()]),
        );
        assert_eq!(attributed.mcp_server.as_deref(), Some("github"));
        assert_eq!(summarize(&[attributed]), "Called github 1 time");

        let mut unknown = tool;
        attribute_mcp_server(&mut unknown, &std::collections::BTreeSet::new());
        assert_eq!(unknown.mcp_server, None);
        assert_eq!(
            summarize(&[unknown]),
            "Ran 1 other tool",
            "an unknown prefix is never attributed to a server"
        );
    }

    #[test]
    fn agent_family_classifies_and_summarises_as_delegate() {
        assert_eq!(
            ToolCategory::from(ToolKind::Delegate),
            ToolCategory::Delegate
        );
        assert_eq!(ToolCategory::from(ToolKind::Other), ToolCategory::Other);
        let children: Vec<ToolChild> = ["agent", "agent_result", "agent_send"]
            .iter()
            .enumerate()
            .map(|(index, name)| {
                build_child(
                    &edit(
                        harness_api::ToolKind::Delegate,
                        name,
                        serde_json::json!({ "agent": "scout" }),
                    ),
                    TranscriptItemId::from_encoded(format!("agent-{index}")),
                )
            })
            .collect();
        assert!(
            children[0].label.starts_with("Delegate scout"),
            "{}",
            children[0].label
        );
        assert_eq!(summarize(&children), "Delegated 3 tasks");
    }

    #[test]
    fn todo_input_projects_typed_items_with_mixed_statuses() {
        let tool = edit(
            harness_api::ToolKind::Todo,
            "todowrite",
            serde_json::json!({
                "todos": [
                    { "content": "done", "status": "completed" },
                    { "content": "working", "status": "in_progress" },
                    { "content": "open", "status": "pending" },
                    { "content": "dropped", "status": "cancelled" },
                    { "content": "odd", "status": "weird" },
                    { "content": "unstated" }
                ]
            }),
        );
        let child = build_child(&tool, TranscriptItemId::from_encoded("todo-mixed"));
        let todos = child.todos.expect("the input carried a list");
        let texts: Vec<&str> = todos.iter().map(|item| item.text.as_str()).collect();
        assert_eq!(
            texts,
            ["done", "working", "open", "dropped", "odd", "unstated"]
        );
        assert!(todos[0].status.is_checked());
        assert!(todos[1].status.is_unchecked());
        assert!(todos[2].status.is_unchecked());
        assert!(todos[3].status.is_unchecked());
        assert_eq!(todos[4].status, TodoStatus::Unknown(Some("weird".into())));
        assert!(todos[5].status.is_unknown());
        assert_eq!(todos[5].status, TodoStatus::Unknown(None));
    }

    #[test]
    fn an_empty_todo_list_is_not_a_missing_one() {
        let empty = build_child(
            &edit(
                harness_api::ToolKind::Todo,
                "todowrite",
                serde_json::json!({ "todos": [] }),
            ),
            TranscriptItemId::from_encoded("todo-empty"),
        );
        let missing = build_child(
            &edit(
                harness_api::ToolKind::Todo,
                "todowrite",
                serde_json::json!({ "description": "list" }),
            ),
            TranscriptItemId::from_encoded("todo-missing"),
        );
        assert_eq!(empty.todos, Some(Vec::new()));
        assert_eq!(missing.todos, None);
    }

    #[test]
    fn a_non_todo_call_never_carries_todo_items() {
        let child = build_child(
            &edit(
                harness_api::ToolKind::Other,
                "todowrite",
                serde_json::json!({ "todos": [{ "content": "x", "status": "pending" }] }),
            ),
            TranscriptItemId::from_encoded("not-todo"),
        );
        assert_eq!(child.todos, None);
    }

    #[test]
    fn a_summary_counts_by_category_in_first_appearance_order() {
        let read = build_child(
            &edit(
                harness_api::ToolKind::Read,
                "read",
                serde_json::json!({ "filePath": "a.rs" }),
            ),
            TranscriptItemId::from_encoded("a"),
        );
        let shell = build_child(
            &edit(
                harness_api::ToolKind::Shell,
                "shell",
                serde_json::json!({ "command": "cargo test" }),
            ),
            TranscriptItemId::from_encoded("b"),
        );
        let edit = build_child(
            &edit(
                harness_api::ToolKind::Edit,
                "edit",
                serde_json::json!({ "filePath": "b.rs", "oldString": "x", "newString": "y" }),
            ),
            TranscriptItemId::from_encoded("c"),
        );
        let summary = summarize(&[read, shell, edit]);
        assert_eq!(summary, "Read 1 file, ran 1 shell command, edited 1 file");
    }
}
