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
use harness_api::ToolState;

use crate::ItemStatus;
use crate::TranscriptItemId;

/// Longest argument summary shown on one child row.
const SUBJECT_CHARS: usize = 72;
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
    /// Whether the patch came from server metadata or `patchText` with
    /// real hunk headers. `false` for synthesised `oldString`/`newString`
    /// diffs, whose file position is unknown; only `true` previews carry
    /// line numbers.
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
    /// Lifecycle state.
    pub status: ItemStatus,
    /// Bounded result preview.
    pub body: String,
    /// Parsed edit patch, when this is an edit-like call.
    pub diff: Option<DiffPreview>,
    /// Whether the inspector can retrieve more for this call.
    pub has_full_content: bool,
    /// Whether `body` is a truncation.
    pub truncated: bool,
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
pub fn build_child(tool: &ToolCall, id: TranscriptItemId) -> ToolChild {
    let (status, mut body, has_full_content, mut truncated) = presentation(tool);
    let diff = edit_diff(tool);
    let path = tool_path(tool);
    let label = sanitize_terminal_text(&label(tool, path.as_deref(), diff.as_ref()));
    if let Some(diff) = &diff {
        if status != ItemStatus::Failed {
            // The patch is the useful evidence, not the raw input JSON. A
            // failed edit keeps its error text so the failure is never hidden.
            body = format!(
                "{}{}",
                diff.path.as_deref().unwrap_or("file"),
                if diff.additions + diff.deletions == 0 {
                    String::new()
                } else {
                    format!("  {}", diff.counts())
                }
            );
            truncated = diff.hidden > 0;
        }
    }
    ToolChild {
        kind: tool.kind,
        id,
        name: tool.name.clone(),
        label,
        status,
        body: sanitize_terminal_text(&body),
        diff,
        has_full_content,
        truncated,
    }
}

/// Summary for a folded row, in first-appearance order.
///
/// The wording follows Margarita: `Read 3 files, ran 2 shell commands,
/// edited 1 file`. A known MCP namespace is counted by server name; an
/// unknown tool is never attributed to a server that did not claim it.
#[must_use]
pub fn summarize(children: &[ToolChild]) -> String {
    summarize_with(children, &std::collections::BTreeSet::new())
}

/// Summary that attributes a tool prefix to an MCP server only when the
/// location's catalog named that server.
#[must_use]
pub fn summarize_with(
    children: &[ToolChild],
    known_servers: &std::collections::BTreeSet<String>,
) -> String {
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
            ToolCategory::Other => match child
                .name
                .split_once('.')
                .filter(|(server, _)| known_servers.contains(*server))
            {
                Some((server, _)) => (format!("server:{server}"), format!("Called {server}")),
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
pub fn label(tool: &ToolCall, path: Option<&str>, diff: Option<&DiffPreview>) -> String {
    let category = ToolCategory::from(tool.kind);
    let input = input(tool);
    let subject = match category {
        ToolCategory::Read => path
            .map(str::to_owned)
            .or_else(|| string_arg(input, &["path", "filePath", "file", "pattern"])),
        ToolCategory::Search => string_arg(input, &["pattern", "query", "description", "path"]),
        ToolCategory::Edit => path
            .map(str::to_owned)
            .or_else(|| string_arg(input, &["path", "filePath", "file", "patchText"])),
        ToolCategory::Shell => string_arg(input, &["command", "description"]),
        ToolCategory::Code => string_arg(input, &["description", "language", "code"]),
        ToolCategory::Web => string_arg(input, &["url", "query", "description"]),
        ToolCategory::Delegate => string_arg(
            input,
            &["description", "prompt", "task", "agent", "name", "id"],
        ),
        ToolCategory::Other => string_arg(input, &["description", "path", "command", "query"]),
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
    if let Some(diff) = diff {
        if diff.additions + diff.deletions > 0 {
            text.push_str("  ");
            text.push_str(&diff.counts());
        }
    }
    clip(&text, SUBJECT_CHARS).0
}

fn presentation(tool: &ToolCall) -> (ItemStatus, String, bool, bool) {
    match &tool.state {
        ToolState::Streaming { input } => {
            let (body, truncated) = clip(input, BODY_CHARS);
            (ItemStatus::Running, body, false, truncated)
        }
        ToolState::Running { input, metadata } => {
            if let Some(status) =
                object_string(metadata, "output").or_else(|| object_string(metadata, "progress"))
            {
                let (body, truncated) = clip(status, BODY_CHARS);
                let output_truncated = matches!(
                    metadata,
                    DataValue::Object(fields)
                        if fields.get("outputTruncated") == Some(&DataValue::Boolean(true))
                );
                return (
                    ItemStatus::Running,
                    body,
                    false,
                    truncated || output_truncated,
                );
            }
            let (body, truncated) = crate::preview::data_preview(input, BODY_CHARS);
            (ItemStatus::Running, body, true, truncated)
        }
        ToolState::Completed { content, .. } => {
            let mut preview = crate::preview::BoundedPreview::new(BODY_CHARS);
            for part in content {
                append_content_bounded(&mut preview, part);
            }
            let (body, truncated) = preview.finish();
            (ItemStatus::Completed, body, true, truncated)
        }
        ToolState::Error { error, content, .. } => {
            let mut preview = crate::preview::BoundedPreview::new(BODY_CHARS);
            preview.push_str(&error.message);
            preview.push_char('\n');
            for part in content {
                append_content_bounded(&mut preview, part);
            }
            let (body, truncated) = preview.finish();
            (ItemStatus::Failed, body, true, truncated)
        }
        ToolState::Unknown(_) => (ItemStatus::None, String::new(), false, false),
    }
}

/// Removes terminal control sequences from text intended for a transcript row.
///
/// The inspector retains the original available text; this display copy only
/// drops escape sequences that could move the cursor or change colours outside
/// the row. Newlines and tabs are preserved.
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
pub fn tool_path(tool: &ToolCall) -> Option<String> {
    let input = input(tool);
    for key in ["filePath", "path", "file", "fileName"] {
        if let Some(value) = object_string(input, key) {
            if !value.is_empty() {
                return Some(value.to_owned());
            }
        }
    }
    metadata(tool).and_then(|metadata| {
        for key in ["diffFile", "file", "path", "filePath"] {
            if let Some(value) = object_string(metadata, key) {
                return Some(value.to_owned());
            }
        }
        None
    })
}

/// A unified diff for an edit-like call, bounded for inline display.
///
/// Prefers the server's own patch, then `patchText`, then a patch synthesised
/// from `oldString`/`newString` (or `content` for `write`). A synthesised
/// patch carries no hunk header and no line numbers: the file position of the
/// edit is unknown, so none are fabricated.
#[must_use]
pub fn edit_diff(tool: &ToolCall) -> Option<DiffPreview> {
    let category = ToolCategory::from(tool.kind);
    if category != ToolCategory::Edit {
        return None;
    }
    let input = input(tool);
    let path = tool_path(tool);
    // Provenance decides numbering: a server patch or `patchText` carries
    // real `@@` headers; a synthesised diff does not know where in the
    // file the edit is, so it is never numbered from 1.
    let (patch, numbered) = metadata(tool)
        .and_then(|metadata| {
            for key in ["diff", "patch", "patchText"] {
                if let Some(value) = object_string(metadata, key) {
                    if !value.trim().is_empty() {
                        return Some((value.to_owned(), true));
                    }
                }
            }
            None
        })
        .or_else(|| {
            object_string(input, "patchText")
                .filter(|value| !value.trim().is_empty())
                .map(|value| (value.to_owned(), true))
        })
        .or_else(|| {
            let old = object_string(input, "oldString")?;
            let new = object_string(input, "newString")?;
            Some((unified(path.as_deref(), old, new), false))
        })
        .or_else(|| {
            if tool.name.eq_ignore_ascii_case("write") {
                let content = object_string(input, "content")?;
                Some((unified(path.as_deref(), "", content), false))
            } else {
                None
            }
        })?;
    Some(parse_patch(path, &patch, numbered))
}

fn unified(path: Option<&str>, removed: &str, added: &str) -> String {
    let path = path.unwrap_or("file");
    let removed = normalized_lines(removed);
    let added = normalized_lines(added);
    // No hunk header: the edit's position in the file is unknown, and a
    // fabricated `@@ -1,N +1,N @@` would display invented line numbers.
    let mut out = format!("--- a/{path}\n+++ b/{path}");
    for line in &removed {
        out.push('\n');
        out.push('-');
        out.push_str(line);
    }
    for line in &added {
        out.push('\n');
        out.push('+');
        out.push_str(line);
    }
    out
}

fn normalized_lines(text: &str) -> Vec<String> {
    let normalized = text.replace("\r\n", "\n");
    let mut lines: Vec<String> = normalized.split('\n').map(str::to_owned).collect();
    if lines.last().is_some_and(String::is_empty) {
        lines.pop();
    }
    lines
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
        // File headers only precede the first hunk. Inside a hunk a line
        // starting "--" or "++" is removed/added content, not a header.
        let is_file_header = !seen_hunk && (raw.starts_with("+++") || raw.starts_with("---"));
        let kind = if is_file_header || raw.starts_with("@@") {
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
pub fn language_for(path: &str) -> Option<&'static str> {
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

fn input(tool: &ToolCall) -> &DataValue {
    match &tool.state {
        ToolState::Running { input, .. }
        | ToolState::Completed { input, .. }
        | ToolState::Error { input, .. } => input,
        ToolState::Streaming { .. } | ToolState::Unknown(_) => &DataValue::Null,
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

fn string_arg(input: &DataValue, keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Some(value) = object_string(input, key) {
            if !value.is_empty() {
                return Some(value.to_owned());
            }
        }
    }
    None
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
            kind,
            id: "tool_1".into(),
            name: name.into(),
            executed: true,
            state: ToolState::Completed {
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
    fn an_edit_synthesises_a_patch_and_counts() {
        let tool = edit(
            harness_api::ToolKind::Edit,
            "edit",
            serde_json::json!({
                "filePath": "src/lib.rs",
                "oldString": "old",
                "newString": "new",
            }),
        );
        let diff = edit_diff(&tool).expect("diff");
        assert_eq!(diff.path.as_deref(), Some("src/lib.rs"));
        assert_eq!((diff.additions, diff.deletions), (1, 1));
        assert!(diff.lines.iter().any(|line| line.kind == DiffLineKind::Add));
        assert!(diff
            .lines
            .iter()
            .any(|line| line.kind == DiffLineKind::Remove));
    }

    fn server_patch_tool(patch: &str) -> ToolCall {
        let mut tool = edit(
            harness_api::ToolKind::Edit,
            "edit",
            serde_json::json!({ "filePath": "src/lib.rs" }),
        );
        tool.state = ToolState::Completed {
            input: value(serde_json::json!({ "filePath": "src/lib.rs" })),
            content: Vec::new(),
            metadata: value(serde_json::json!({ "diff": patch })),
        };
        tool
    }

    #[test]
    fn server_patch_numbers_restart_at_each_hunk() {
        let patch = "--- a/src/lib.rs\n+++ b/src/lib.rs\n@@ -10,3 +20,3 @@\n ctx\n-old\n+new\n@@ -100,2 +200,2 @@\n ctx2\n+added\n";
        let diff = edit_diff(&server_patch_tool(patch)).expect("diff");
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
                (DiffLineKind::Header, None, None),
                (DiffLineKind::Header, None, None),
                (DiffLineKind::Context, Some(10), Some(20)),
                (DiffLineKind::Remove, Some(11), None),
                (DiffLineKind::Add, None, Some(21)),
                (DiffLineKind::Header, None, None),
                (DiffLineKind::Context, Some(100), Some(200)),
                (DiffLineKind::Add, None, Some(201)),
                (DiffLineKind::Context, Some(101), Some(202)),
            ]
        );
    }

    #[test]
    fn malformed_hunk_header_leaves_the_hunk_unnumbered() {
        let patch = "--- a/f\n+++ b/f\n@@ nonsense @@\n ctx\n+new\n";
        let diff = edit_diff(&server_patch_tool(patch)).expect("diff");
        assert!(diff.numbered, "provenance is still the server");
        assert!(diff
            .lines
            .iter()
            .all(|line| line.old_line.is_none() && line.new_line.is_none()));
    }

    #[test]
    fn synthesised_diff_is_unnumbered() {
        let tool = edit(
            harness_api::ToolKind::Edit,
            "edit",
            serde_json::json!({
                "filePath": "src/lib.rs",
                "oldString": "old",
                "newString": "new",
            }),
        );
        let diff = edit_diff(&tool).expect("diff");
        assert!(!diff.numbered);
        assert!(diff
            .lines
            .iter()
            .all(|line| line.old_line.is_none() && line.new_line.is_none()));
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
    fn synthesised_diff_has_no_fabricated_hunk_header() {
        let tool = edit(
            harness_api::ToolKind::Edit,
            "edit",
            serde_json::json!({
                "filePath": "src/lib.rs",
                "oldString": "old",
                "newString": "new",
            }),
        );
        let diff = edit_diff(&tool).expect("diff");
        assert!(
            diff.lines.iter().all(|line| !line.text.starts_with("@@")),
            "a synthesised patch must not invent hunk positions: {:?}",
            diff.lines
        );
    }

    #[test]
    fn patch_parser_treats_marker_content_as_content_and_skips_no_newline_notes() {
        // A removed line whose content starts "--" and an added line whose
        // content starts "++" are content inside a hunk, not file headers.
        // The "\ No newline" note advances neither counter.
        let patch = "--- a/f\n+++ b/f\n@@ -10,3 +20,3 @@\n ctx\n---not-a-header\n\\ No newline at end of file\n+++not-a-header\n";
        let diff = edit_diff(&server_patch_tool(patch)).expect("diff");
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
                (DiffLineKind::Header, None, None),
                (DiffLineKind::Header, None, None),
                (DiffLineKind::Context, Some(10), Some(20)),
                (DiffLineKind::Remove, Some(11), None),
                (DiffLineKind::Add, None, Some(21)),
                (DiffLineKind::Context, Some(12), Some(22)),
            ]
        );
    }

    #[test]
    fn a_hunk_header_with_a_non_numeric_count_is_malformed() {
        let patch = "--- a/f\n+++ b/f\n@@ -10,x +20,2 @@\n ctx\n";
        let diff = edit_diff(&server_patch_tool(patch)).expect("diff");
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
            kind: harness_api::ToolKind::Edit,
            id: "tool_2".into(),
            name: "edit".into(),
            executed: true,
            state: ToolState::Error {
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
            changes: Vec::new(),
        };
        let child = build_child(&tool, TranscriptItemId::from_encoded("failed"));
        assert_eq!(child.status, ItemStatus::Failed);
        assert!(child.body.contains("the file changed on disk"));
        assert!(
            child.diff.is_some(),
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
        let known = std::collections::BTreeSet::from(["github".to_owned()]);
        assert_eq!(
            summarize_with(std::slice::from_ref(&tool), &known),
            "Called github 1 time"
        );
        assert_eq!(
            summarize_with(&[tool], &std::collections::BTreeSet::new()),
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
