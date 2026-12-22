use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;

use harness_api as domain;
use harness_api::DecodedHistory;
use harness_api::HistoryRecord as HistoryEntry;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use identity::ToolCallId;
use protocol_v2::event::DecodedEvent;
use protocol_v2::message as wire;
use serde_json::Value;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum TranslationError {
    #[error("invalid OpenCode history row: {0}")]
    History(#[from] serde_json::Error),
    #[error("invalid OpenCode event: {0}")]
    Event(#[from] protocol_v2::DecodeError),
    #[error("cannot retain OpenCode event diagnostic: {0}")]
    EventDiagnostic(serde_json::Error),
    #[error("invalid qualified identity: {0}")]
    Identity(String),
    #[error("invalid numeric value")]
    Number,
}

fn diagnostic(kind: &str, raw: &Value) -> domain::Diagnostic {
    fn limit(text: &str) -> (&str, bool) {
        if text.len() <= domain::Diagnostic::MAX_FIELD_BYTES {
            return (text, false);
        }
        let mut end = domain::Diagnostic::MAX_FIELD_BYTES;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        (&text[..end], true)
    }
    let encoded = raw.to_string();
    let (kind, kind_cut) = limit(kind);
    let (excerpt, excerpt_cut) = limit(&encoded);
    // Both strings have already been shortened on UTF-8 boundaries.
    domain::Diagnostic::new(kind.to_owned(), excerpt.to_owned(), kind_cut || excerpt_cut)
        .expect("diagnostic fields were bounded")
}

fn data(value: &Value) -> Result<domain::DataValue, TranslationError> {
    Ok(match value {
        Value::Null => domain::DataValue::Null,
        Value::Bool(value) => domain::DataValue::Boolean(*value),
        Value::Number(value) => {
            if let Some(value) = value.as_i64() {
                domain::DataValue::Signed(value)
            } else if let Some(value) = value.as_u64() {
                domain::DataValue::Unsigned(value)
            } else {
                domain::DataValue::Float(value.as_f64().ok_or(TranslationError::Number)?)
            }
        }
        Value::String(value) => domain::DataValue::Text(value.clone()),
        Value::Array(values) => {
            domain::DataValue::Sequence(values.iter().map(data).collect::<Result<_, _>>()?)
        }
        Value::Object(values) => domain::DataValue::Object(
            values
                .iter()
                .map(|(key, value)| Ok((key.clone(), data(value)?)))
                .collect::<Result<_, TranslationError>>()?,
        ),
    })
}

fn owned_data(value: Value) -> Result<domain::DataValue, TranslationError> {
    match value {
        Value::String(value) => Ok(domain::DataValue::Text(value)),
        Value::Array(values) => Ok(domain::DataValue::Sequence(
            values
                .into_iter()
                .map(owned_data)
                .collect::<Result<_, _>>()?,
        )),
        Value::Object(values) => Ok(domain::DataValue::Object(
            values
                .into_iter()
                .map(|(key, value)| Ok((key, owned_data(value)?)))
                .collect::<Result<_, TranslationError>>()?,
        )),
        value => data(&value),
    }
}

fn time(value: wire::MessageTime) -> domain::ConversationTime {
    domain::ConversationTime {
        created: Some(value.created),
        first_token: value.first_token,
        streamed: value.streamed,
        completed: value.completed,
        ran: value.ran,
    }
}

fn error(value: &protocol_v2::error::StructuredError) -> domain::ContentError {
    domain::ContentError {
        kind: value.kind.clone(),
        message: value.message.clone(),
        status: value.status,
        response_body: value
            .response
            .as_ref()
            .map(|response| response.body.clone()),
        retry_after_ms: value.retry_after_ms,
    }
}

/// Translates server-reported token counters.
#[must_use]
pub fn usage(value: &protocol_v2::session::TokenUsage) -> domain::Usage {
    domain::Usage {
        input: value.input,
        output: value.output,
        reasoning: value.reasoning,
        cache_read: value.cache.read,
        cache_write: value.cache.write,
    }
}

fn contents(
    values: impl IntoIterator<Item = wire::ToolContent>,
    raw: Option<&Value>,
) -> Vec<domain::ToolContent> {
    values
        .into_iter()
        .enumerate()
        .map(|(index, value)| match value {
            wire::ToolContent::Text { text } => domain::ToolContent::Text(text),
            wire::ToolContent::File { uri, mime, name } => {
                domain::ToolContent::File { uri, mime, name }
            }
            wire::ToolContent::Unknown => domain::ToolContent::Unknown(
                raw.and_then(|raw| raw.get(index))
                    .map(|raw| diagnostic("tool-content", raw)),
            ),
        })
        .collect()
}

/// Most children one execute call may carry. OpenCode itself lists
/// at most 50 changed files per execute part; this cap is the same
/// order, and bounds the wholesale child lists live events re-emit
/// on every metadata update. Rows past it are dropped with a
/// diagnostic.
const MAX_EXECUTE_CHILDREN: usize = 64;

/// Most diagnostics one derivation records. Every skipped row is
/// noted up to this bound, so a metadata value of thousands of bad
/// rows cannot produce thousands of diagnostic records.
const MAX_EXECUTE_CHILD_DIAGNOSTICS: usize = 16;

/// Children derived from one execute call's metadata, plus a bounded
/// diagnostic for every row in it that could not be represented.
/// Returned by [`execute_children`].
///
/// `applicable` is false when the metadata is not an execute-shaped
/// object at all (no `toolCalls`/`files`, or `toolCalls` is not an
/// array): callers must not read that as "the script made no calls"
/// and clear children an earlier event installed.
#[derive(Debug)]
pub struct ExecuteChildren {
    /// Whether the metadata was execute-shaped at all. When false,
    /// callers must not read the empty child list as "the script
    /// made no calls" and clear children an earlier event installed.
    pub applicable: bool,
    /// Derived children in row order (synthetic patch children last).
    pub children: Vec<domain::ToolCall>,
    /// One bounded diagnostic per skipped row, up to
    /// `MAX_EXECUTE_CHILD_DIAGNOSTICS`.
    pub diagnostics: Vec<domain::Diagnostic>,
}

/// Derives nested calls from execute metadata. This is the pure
/// building block behind live execute-child derivation: callers who
/// track tool names themselves (the stateless translators in this
/// crate deliberately do not) gate on the name being `execute`
/// before applying the result as a `ToolChildrenReplaced` change.
///
/// Derives nested calls from execute metadata
/// (`{toolCalls: [{tool, status, input?}], files?: [{file, status,
/// patch?}]}`), in order. Rows that do not parse are skipped and
/// noted, never invented. A file entry carries no call id, but it names its
/// path: it goes to the first completed edit or write of that path that has no
/// change yet (see `attach_file_change`). The execute call itself also
/// carries every file as its own change (see `session_values::tool_changes`).
pub fn execute_children(parent_id: &str, metadata: &Value) -> ExecuteChildren {
    let not_applicable = |diagnostics: Vec<domain::Diagnostic>| ExecuteChildren {
        applicable: false,
        children: Vec::new(),
        diagnostics,
    };
    let Some(object) = metadata.as_object() else {
        return not_applicable(Vec::new());
    };
    let calls_raw = object.get("toolCalls");
    let files_raw = object.get("files");
    if calls_raw.is_none() && files_raw.is_none() {
        return not_applicable(Vec::new());
    }
    if let Some(calls) = calls_raw {
        if !calls.is_array() {
            return not_applicable(vec![diagnostic("execute-tool-calls", calls)]);
        }
    }
    let mut diagnostics: Vec<domain::Diagnostic> = Vec::new();
    let mut note = |kind: &str, raw: &Value| {
        if diagnostics.len() < MAX_EXECUTE_CHILD_DIAGNOSTICS {
            diagnostics.push(diagnostic(kind, raw));
        }
    };
    let mut children: Vec<domain::ToolCall> = Vec::new();
    if let Some(calls) = calls_raw.and_then(Value::as_array) {
        for (index, row) in calls.iter().enumerate() {
            let Some(row_object) = row.as_object() else {
                note("execute-tool-calls", row);
                continue;
            };
            let Some(tool_name) = row_object
                .get("tool")
                .and_then(Value::as_str)
                .filter(|name| !name.is_empty())
            else {
                note("execute-tool-calls", row);
                continue;
            };
            let input = match row_object.get("input") {
                None => domain::DataValue::Null,
                Some(value) => match data(value) {
                    Ok(value) => value,
                    Err(_) => {
                        note("execute-tool-calls", row);
                        continue;
                    }
                },
            };
            let (state, executed) = match row_object.get("status").and_then(Value::as_str) {
                Some("running") => (
                    domain::ToolState::Running {
                        output: None,
                        input,
                        metadata: domain::DataValue::Null,
                    },
                    false,
                ),
                Some("completed") => (
                    domain::ToolState::Completed {
                        output: None,
                        input,
                        content: Vec::new(),
                        metadata: domain::DataValue::Null,
                    },
                    true,
                ),
                Some("error") => (
                    domain::ToolState::Error {
                        output: None,
                        input,
                        // The wire row carries no per-call error text;
                        // the host call's own error/context stands for
                        // the failure as a whole.
                        error: domain::ContentError {
                            kind: "tool_error".to_owned(),
                            message: "tool failed".to_owned(),
                            status: None,
                            response_body: None,
                            retry_after_ms: None,
                        },
                        content: Vec::new(),
                        metadata: domain::DataValue::Null,
                    },
                    true,
                ),
                _ => {
                    note("execute-tool-calls", row);
                    continue;
                }
            };
            if children.len() >= MAX_EXECUTE_CHILDREN {
                note("execute-tool-calls", row);
                break;
            }
            children.push(domain::ToolCall {
                delegate: None,
                input_target: domain::ToolInputTarget::from_state(&state),
                title: None,
                summary: None,
                kind: tool_kind(tool_name),
                id: format!("{parent_id}/call-{index}"),
                name: tool_name.to_owned(),
                executed,
                state,
                time: domain::ConversationTime::default(),
                children: Vec::new(),
                changes: Vec::new(),
            });
        }
    }
    // Each entry that does not decode is noted. Every decodable entry also
    // reaches the execute call's own changes through `tool()`.
    if let Some(files) = files_raw {
        let Some(entries) = files.as_array() else {
            note("execute-files", files);
            return ExecuteChildren {
                applicable: true,
                children,
                diagnostics,
            };
        };
        for entry in entries {
            let named = entry
                .get("file")
                .and_then(Value::as_str)
                .is_some_and(|file| !file.is_empty());
            match crate::session_values::file_change(entry).filter(|_| named) {
                Some(change) => attach_file_change(&mut children, change),
                None => note("execute-files", entry),
            }
        }
    }
    ExecuteChildren {
        applicable: true,
        children,
        diagnostics,
    }
}

/// Gives one reported file change to the edit that made it: the first
/// completed edit or write of that path without a change. OpenCode reports one
/// entry per completed edit, and entries for one path in call order. An entry
/// no call matches stays on the execute call alone.
fn attach_file_change(children: &mut [domain::ToolCall], change: domain::FileDiff) {
    let made_it = |child: &&mut domain::ToolCall| {
        let target = &child.input_target;
        matches!(child.kind, domain::ToolKind::Edit | domain::ToolKind::Write)
            && matches!(child.state, domain::ToolState::Completed { .. })
            && child.changes.is_empty()
            && [&target.path, &target.file_path, &target.file]
                .into_iter()
                .flatten()
                .any(|path| names_file(path, &change.file))
    };
    if let Some(child) = children.iter_mut().find(made_it) {
        child.changes.push(change);
    }
}

/// Whether a call's `path` is the reported `file`. A call may name a file
/// absolutely, from the home folder or with a leading `./`, where the report
/// is relative to the session or the other way round.
fn names_file(path: &str, file: &str) -> bool {
    let is_tail = |whole: &str, tail: &str| {
        whole == tail
            || whole
                .strip_suffix(tail)
                .is_some_and(|head| head.ends_with('/'))
    };
    let plain = |text: &'_ str| -> String {
        let text = text.strip_prefix("~/").unwrap_or(text);
        text.strip_prefix("./").unwrap_or(text).to_owned()
    };
    let (path, file) = (plain(path), plain(file));
    !path.is_empty() && (is_tail(&path, &file) || is_tail(&file, &path))
}

/// A delegate launch's typed launch facts. OpenCode reports a background
/// child through the launch's metadata: `status` stays `running` until the
/// child finishes, and `sessionID` names the child session. Other tool kinds
/// have no launch facts.
fn delegate_launch(kind: domain::ToolKind, metadata: &Value) -> Option<domain::DelegateLaunch> {
    if kind != domain::ToolKind::Delegate {
        return None;
    }
    let status = metadata.get("status").and_then(Value::as_str);
    Some(domain::DelegateLaunch {
        child_session: metadata
            .get("sessionID")
            .and_then(Value::as_str)
            .map(str::to_owned),
        background: status.is_some_and(|status| status != "completed"),
    })
}

/// The metadata a settled or running tool state carries, or `Null` when the
/// state has none. Streaming and unknown states carry no metadata.
fn state_metadata(state: &wire::ToolState) -> Value {
    match state {
        wire::ToolState::Running(state) => state.metadata.clone(),
        wire::ToolState::Completed(state) => state.metadata.clone(),
        wire::ToolState::Error(state) => state.metadata.clone(),
        wire::ToolState::Streaming { .. } | wire::ToolState::Unknown => Value::Null,
    }
}

fn tool(
    value: wire::ToolPart,
    raw: Option<&Value>,
) -> Result<(domain::ToolCall, Vec<domain::Diagnostic>), TranslationError> {
    // An execute part carries its nested calls in state metadata; keep
    // the raw value for derivation before the state is translated.
    let execute_metadata = (value.name == "execute").then(|| match &value.state {
        wire::ToolState::Running(state) => state.metadata.clone(),
        wire::ToolState::Completed(state) => state.metadata.clone(),
        wire::ToolState::Error(state) => state.metadata.clone(),
        wire::ToolState::Streaming { .. } | wire::ToolState::Unknown => Value::Null,
    });
    let metadata = state_metadata(&value.state);
    let delegate = delegate_launch(tool_kind(&value.name), &metadata);
    let changes = crate::session_values::tool_changes(&metadata);
    let raw_state = raw.and_then(|raw| raw.get("state"));
    let state = match value.state {
        wire::ToolState::Streaming { input } => domain::ToolState::Streaming { input },
        wire::ToolState::Running(state) => domain::ToolState::Running {
            output: None,
            input: owned_data(state.input)?,
            metadata: owned_data(state.metadata)?,
        },
        wire::ToolState::Completed(state) => domain::ToolState::Completed {
            output: None,
            input: owned_data(state.input)?,
            content: contents(
                state.content,
                raw_state.and_then(|state| state.get("content")),
            ),
            metadata: owned_data(state.metadata)?,
        },
        wire::ToolState::Error(state) => domain::ToolState::Error {
            output: None,
            input: owned_data(state.input)?,
            error: error(&state.error),
            content: contents(
                state.content,
                raw_state.and_then(|state| state.get("content")),
            ),
            metadata: owned_data(state.metadata)?,
        },
        wire::ToolState::Unknown => {
            domain::ToolState::Unknown(raw_state.map(|raw| diagnostic("tool-state", raw)))
        }
    };
    let (children, children_diagnostics) = match &execute_metadata {
        Some(metadata) => {
            let derived = execute_children(&value.id, metadata);
            (derived.children, derived.diagnostics)
        }
        None => (Vec::new(), Vec::new()),
    };
    Ok((
        domain::ToolCall {
            delegate,
            input_target: domain::ToolInputTarget::from_state(&state),
            title: None,
            summary: None,
            kind: tool_kind(&value.name),
            id: value.id,
            name: value.name,
            executed: value.executed,
            state,
            time: time(value.time),
            children,
            changes,
        },
        children_diagnostics,
    ))
}

/// Names each committed part by the identity its live path uses. Text and
/// reasoning take their per-kind position: opencode numbers each kind from 0
/// and committed parts arrive in the same order, so the k-th text part is
/// ordinal k. Tool and unknown parts have no live identity; they take their
/// position in `parts`, which keeps the list the same length as `parts`.
fn committed_part_ids(
    message: &str,
    parts: &[domain::ContentPart],
) -> Result<Vec<domain::PartId>, TranslationError> {
    let mut texts = 0_u64;
    let mut reasonings = 0_u64;
    parts
        .iter()
        .enumerate()
        .map(|(index, part)| {
            let native = match part {
                domain::ContentPart::Text(_) => {
                    texts += 1;
                    format!("{message}/text/{}", texts - 1)
                }
                domain::ContentPart::Reasoning { .. } => {
                    reasonings += 1;
                    format!("{message}/reasoning/{}", reasonings - 1)
                }
                domain::ContentPart::Tool(_) => format!("{message}/tool/{index}"),
                domain::ContentPart::Unknown(_) => format!("{message}/unknown/{index}"),
            };
            domain::PartId::try_new(native)
                .map_err(|error| TranslationError::Identity(error.to_string()))
        })
        .collect()
}

fn assistant(
    message: &str,
    value: wire::AssistantMessage,
    raw: &Value,
) -> Result<domain::AssistantContent, TranslationError> {
    let mut parts = Vec::new();
    for (index, part) in value.content.into_iter().enumerate() {
        let raw = raw.get("content").and_then(|content| content.get(index));
        match part {
            wire::AssistantPart::Text(value) => parts.push(domain::ContentPart::Text(value.text)),
            wire::AssistantPart::Reasoning(value) => {
                parts.push(domain::ContentPart::Reasoning {
                    text: value.text,
                    created: value.time.map(|time| time.created),
                    completed: value.time.and_then(|time| time.completed),
                });
            }
            wire::AssistantPart::Tool(value) => {
                let (tool, children_diagnostics) = tool(value, raw)?;
                parts.push(domain::ContentPart::Tool(Box::new(tool)));
                // Malformed parts of an execute call's nested-call
                // metadata are retained as unknown parts carrying the
                // bounded diagnostics, right after the call they came
                // from.
                for detail in children_diagnostics {
                    parts.push(domain::ContentPart::Unknown(Some(detail)));
                }
            }
            wire::AssistantPart::Unknown => {
                parts.push(domain::ContentPart::Unknown(
                    raw.map(|raw| diagnostic("assistant-part", raw)),
                ));
            }
        }
    }
    let finish = value.finish.map(|value| match value {
        wire::FinishReason::Stop => domain::FinishReason::Stop,
        wire::FinishReason::Length => domain::FinishReason::Length,
        wire::FinishReason::ToolCalls => domain::FinishReason::ToolCalls,
        wire::FinishReason::ContentFilter => domain::FinishReason::ContentFilter,
        wire::FinishReason::Error => domain::FinishReason::Error,
        wire::FinishReason::Unknown => domain::FinishReason::Unknown,
        wire::FinishReason::Other => domain::FinishReason::Other,
    });
    Ok(domain::AssistantContent {
        part_ids: committed_part_ids(message, &parts)?,
        agent: value.agent,
        model: value.model.map(|model| domain::ObservedModel {
            provider: model.provider_id,
            model: model.id,
            variant: model.variant,
        }),
        parts,
        finish,
        raw_finish: value.raw_finish,
        error: value.error.as_ref().map(error),
        cost: value.cost,
        usage: value.tokens.as_ref().map(usage),
    })
}

/// Reads a background-result notice once, at the adapter boundary: the
/// `state`, `description` and `sessionID` attributes of the opening tag and
/// the body after it. Downstream code never sees the notice text.
fn background_result(text: &str) -> domain::BackgroundResult {
    let trimmed = text.trim_start();
    let tag_end = trimmed.find('>').unwrap_or(trimmed.len());
    let tag = &trimmed[..tag_end];
    let body = trimmed.get(tag_end + 1..).unwrap_or("").trim();
    let body = body
        .strip_suffix("</background-result>")
        .unwrap_or(body)
        .trim();
    let outcome = match tag_attribute(tag, "state") {
        Some("completed") => domain::BackgroundOutcome::Succeeded,
        Some("error") => domain::BackgroundOutcome::Failed,
        Some("cancelled") => domain::BackgroundOutcome::Cancelled,
        Some("running") => domain::BackgroundOutcome::Running,
        Some(other) => domain::BackgroundOutcome::unknown("state", other),
        None => domain::BackgroundOutcome::unknown("state", ""),
    };
    domain::BackgroundResult {
        agent: tag_attribute(tag, "description")
            .unwrap_or_default()
            .to_owned(),
        session: tag_attribute(tag, "sessionID").map(str::to_owned),
        outcome,
        summary: (!body.is_empty()).then(|| body.to_owned()),
    }
}

/// The value of `name="..."` in an opening tag, matched as a whole attribute
/// name so that `id` never matches inside `sessionID`.
fn tag_attribute<'a>(tag: &'a str, name: &str) -> Option<&'a str> {
    let needle = format!(" {name}=\"");
    let start = tag.find(&needle)? + needle.len();
    let end = tag[start..].find('"')?;
    Some(&tag[start..start + end])
}

/// Whether user text is a background-result notice: after leading
/// whitespace it opens with the tag name at a boundary (whitespace,
/// `>`, `/`, or end of text), so `<background-resultfoo` is prose.
fn is_background_result_notice(text: &str) -> bool {
    match text.trim_start().strip_prefix("<background-result") {
        None => false,
        Some(rest) => match rest.chars().next() {
            None => true,
            Some(char) => char.is_whitespace() || char == '>' || char == '/',
        },
    }
}

/// Decodes an individual raw history row before wire `Unknown` variants lose
/// their original data. Input order is retained by the caller.
/// # Errors
///
/// Returns [`TranslationError::History`] when `raw` does not decode as an
/// OpenCode message. Known messages whose identifiers or numbers are invalid
/// return the `Identity` or `Number` variant.
pub fn decode_history_entry(
    session: &SessionKey,
    raw: &Value,
) -> Result<HistoryEntry, TranslationError> {
    let message: wire::Message = serde::Deserialize::deserialize(raw)?;
    let (id, timestamp, content) = match message {
        wire::Message::Unknown => return Ok(HistoryEntry::Diagnostic(diagnostic("message", raw))),
        wire::Message::User(m) => {
            // A background-result notice is harness input delivered
            // in a user message, not user prose: mark it synthetic
            // (text verbatim) so renderers can tell it apart from
            // what the person actually typed. The tag name must end
            // at a boundary, so lookalike text such as
            // `<background-resultfoo` stays ordinary user text. A
            // notice carrying attachments stays User instead:
            // synthetic entries have nowhere to carry them, and data
            // wins over styling (this per-row API has no side channel
            // for a diagnostic, so the preservation is silent here).
            let notice = is_background_result_notice(&m.text);
            let content = if notice && m.files.is_empty() {
                domain::EntryContent::Synthetic {
                    background: Some(background_result(&m.text)),
                    text: m.text,
                    description: Some(domain::BACKGROUND_RESULT_DESCRIPTION.to_owned()),
                }
            } else {
                domain::EntryContent::User {
                    text: m.text,
                    attachments: m
                        .files
                        .into_iter()
                        .map(owned_data)
                        .collect::<Result<_, _>>()?,
                }
            };
            (m.id, m.time, content)
        }
        wire::Message::Synthetic(m) => (
            m.id,
            m.time,
            domain::EntryContent::Synthetic {
                background: None,
                text: m.text,
                description: m.description,
            },
        ),
        wire::Message::System(m) => (
            m.id,
            m.time,
            // The wire description is free text with no typed meaning here,
            // so it is dropped rather than guessed into a level or marker.
            domain::EntryContent::System {
                text: m.text,
                level: None,
                marker: None,
            },
        ),
        wire::Message::Skill(m) => (
            m.id,
            m.time,
            domain::EntryContent::Skill {
                id: m.skill,
                name: m.name,
                text: m.text,
            },
        ),
        wire::Message::Shell(m) => (
            m.id,
            m.time,
            domain::EntryContent::Shell {
                id: m.shell_id,
                command: m.command,
                status: match m.status {
                    wire::ShellStatus::Running => domain::ShellStatus::Running,
                    wire::ShellStatus::Exited => domain::ShellStatus::Exited,
                    wire::ShellStatus::Timeout => domain::ShellStatus::Timeout,
                    wire::ShellStatus::Killed => domain::ShellStatus::Killed,
                    wire::ShellStatus::Unknown => domain::ShellStatus::Unknown,
                },
                exit: m.exit.map(owned_data).transpose()?,
                output: m.output.map(|output| domain::ShellOutput {
                    text: output.output,
                    cursor: output.cursor,
                    size: output.size,
                    truncated: output.truncated,
                }),
            },
        ),
        wire::Message::Assistant(m) => (
            m.id.clone(),
            m.time,
            domain::EntryContent::Assistant(Box::new(assistant(&m.id.shared_spelling(), m, raw)?)),
        ),
        wire::Message::Compaction(m) => (
            m.id,
            m.time,
            domain::EntryContent::Compaction(Box::new(domain::CompactionContent {
                status: match m.status {
                    protocol_v2::CompactionStatus::Running => domain::CompactionStatus::Running,
                    protocol_v2::CompactionStatus::Completed => domain::CompactionStatus::Completed,
                    protocol_v2::CompactionStatus::Failed => domain::CompactionStatus::Failed,
                    protocol_v2::CompactionStatus::Unknown => domain::CompactionStatus::Unknown,
                },
                reason: match m.reason {
                    protocol_v2::CompactionReason::Auto => domain::CompactionReason::Auto,
                    protocol_v2::CompactionReason::Manual => domain::CompactionReason::Manual,
                    protocol_v2::CompactionReason::Unknown => domain::CompactionReason::Unknown,
                },
                summary: m.summary,
                error: m.error.as_ref().map(error),
                cost: m.cost,
                usage: m.tokens.as_ref().map(usage),
                tokens_before: None,
                tokens_after: None,
                restored: domain::CompactionRestored::default(),
                interrupted: false,
                extra: m
                    .extra
                    .into_iter()
                    .map(|(key, value)| Ok((key, owned_data(value)?)))
                    .collect::<Result<BTreeMap<_, _>, TranslationError>>()?,
            })),
        ),
        wire::Message::Idle(m) => (
            m.id,
            m.time,
            domain::EntryContent::Idle {
                outcome: match m.outcome {
                    protocol_v2::SessionOutcome::Succeeded => domain::TurnOutcome::Succeeded,
                    protocol_v2::SessionOutcome::Failed => domain::TurnOutcome::Failed,
                    protocol_v2::SessionOutcome::Interrupted => domain::TurnOutcome::Interrupted,
                    protocol_v2::SessionOutcome::Unknown => domain::TurnOutcome::Unknown,
                },
                error: m.error.as_ref().map(error),
            },
        ),
        wire::Message::AgentSelected(m) => (
            m.id,
            m.time,
            domain::EntryContent::AgentSelected {
                agent: m.agent,
                previous: m.previous,
            },
        ),
        wire::Message::ModelSelected(m) => (m.id, m.time, domain::EntryContent::ModelSelected),
        wire::Message::LocationSwitched(m) => {
            (m.id, m.time, domain::EntryContent::LocationSwitched)
        }
    };
    // OpenCode messages are the ordered entries; their native message ID also
    // identifies the corresponding item in this adapter's item namespace.
    let message = domain::MessageId::from_upstream(session.clone(), &id);
    let item = domain::ItemId::from_message(&message);
    let entry = domain::ConversationEntry::new(item, Some(message), time(timestamp), content)
        .map_err(|error| TranslationError::Identity(error.to_string()))?;
    Ok(HistoryEntry::Entry(Box::new(entry)))
}

/// An OpenCode message is one ordered entry, so its native ID names the item.
/// # Errors
///
/// Never fails: the message identifier is already valid, so the `Result` only
/// keeps the signature aligned with the other translation functions.
pub fn item_id(
    session: &SessionKey,
    message: &identity::MessageId,
) -> Result<domain::ItemId, TranslationError> {
    let message = domain::MessageId::from_upstream(session.clone(), message);
    Ok(domain::ItemId::from_message(&message))
}

/// Decodes one row of a `sandcat.transcript.v1` export, which stored raw
/// OpenCode messages.
/// # Errors
///
/// Returns the message of the [`decode_history_entry`] error as a `String` when
/// the row is not a valid OpenCode message.
pub fn decode_legacy_row(session: &SessionKey, row: &Value) -> Result<HistoryEntry, String> {
    decode_history_entry(session, row).map_err(|error| error.to_string())
}

/// Translate raw rows. A malformed known row fails the whole page, as a typed
/// decode of the page did before extraction.
/// # Errors
///
/// Returns the first error from [`decode_history_entry`]: one malformed known
/// row fails the whole page.
pub fn decode_history(
    session: &SessionKey,
    rows: &[Value],
) -> Result<DecodedHistory, TranslationError> {
    rows.iter()
        .map(|row| decode_history_entry(session, row))
        .collect()
}

/// Opencode has no part id on the wire. A part is named by its message, its
/// kind and its ordinal. The ordinal is stable within a kind because opencode
/// counts text and reasoning fragments separately, so the triple does not
/// shift when the other kind interleaves.
fn part_target(
    server: ServerId,
    session: &SessionId,
    message: &identity::MessageId,
    ordinal: u64,
    kind: domain::TextKind,
) -> Result<domain::PartTarget, TranslationError> {
    let message =
        domain::MessageId::from_upstream(SessionKey::new(server, session.clone()), message);
    let kind_name = match kind {
        domain::TextKind::Answer => "text",
        domain::TextKind::Reasoning => "reasoning",
    };
    let part = domain::PartId::try_new(format!("{}/{kind_name}/{ordinal}", message.native()))
        .map_err(|error| TranslationError::Identity(error.to_string()))?;
    let item = domain::ItemId::from_message(&message);
    domain::PartTarget::new(item, Some(message), part, ordinal)
        .map_err(|error| TranslationError::Identity(error.to_string()))
}

fn tool_target(
    server: ServerId,
    session: &SessionId,
    message: &identity::MessageId,
    tool: &ToolCallId,
) -> Result<domain::ToolTarget, TranslationError> {
    let message =
        domain::MessageId::from_upstream(SessionKey::new(server, session.clone()), message);
    let item = domain::ItemId::from_message(&message);
    domain::ToolTarget::new(item, message, tool.as_str().to_owned())
        .map_err(|error| TranslationError::Identity(error.to_string()))
}

/// tool_call_id) triple, spelled in native ids.
pub(crate) type ToolNameKey = (String, String, String);

/// Cap on tracked tool targets and remembered diagnostics per
/// stream. A server that keeps a session busy and mints fresh
/// targets that never settle must not grow this state forever;
/// eviction is FIFO, and an evicted name only loses live child
/// derivation (history re-reads still carry the children).
pub(crate) const TOOL_TRACKING_CAP: usize = 512;

type DiagnosticKey = (ToolNameKey, String, String);

/// Per-target state a stateful live translation carries between
/// envelopes: learned tool names (for gating child derivation) and
/// the diagnostics already emitted per target (so a repeated bad
/// progress envelope does not re-emit them). Entries are evicted
/// when a target settles and swept wholesale when its session goes
/// idle, so targets abandoned by a disconnect leak nothing. Both
/// collections are additionally capped FIFO at
/// [`TOOL_TRACKING_CAP`]: a busy session that never settles its
/// targets cannot grow them without bound.
#[derive(Default)]
pub(crate) struct ToolTracking {
    names: HashMap<ToolNameKey, String>,
    names_order: std::collections::VecDeque<ToolNameKey>,
    diagnostics: HashSet<DiagnosticKey>,
    diagnostics_order: std::collections::VecDeque<DiagnosticKey>,
    /// The output text each target has been sent so far, so a cumulative
    /// progress snapshot can be sent as its new suffix only.
    outputs: HashMap<ToolNameKey, String>,
    outputs_order: std::collections::VecDeque<ToolNameKey>,
}

impl ToolTracking {
    fn sweep_session(&mut self, session: &str) {
        self.names.retain(|key, _| key.0 != session);
        self.outputs.retain(|key, _| key.0 != session);
        self.outputs_order.retain(|key| key.0 != session);
        self.names_order.retain(|key| key.0 != session);
        self.diagnostics.retain(|(key, _, _)| key.0 != session);
        self.diagnostics_order
            .retain(|(key, _, _)| key.0 != session);
    }

    /// Seeds a running target name from a history tail refetch, for
    /// streams that attached or reconnected after the target input-started
    /// event named it.
    pub(crate) fn knows(&self, session: &str, message: &str, tool: &str) -> bool {
        self.names
            .contains_key(&(session.to_owned(), message.to_owned(), tool.to_owned()))
    }

    pub(crate) fn seed(&mut self, session: &str, message: &str, tool: &str, name: &str) {
        self.record_name(
            (session.to_owned(), message.to_owned(), tool.to_owned()),
            name.to_owned(),
        );
    }

    fn record_name(&mut self, key: ToolNameKey, name: String) {
        if self.names.insert(key.clone(), name).is_none() {
            self.names_order.push_back(key);
            while self.names.len() > TOOL_TRACKING_CAP {
                let Some(oldest) = self.names_order.pop_front() else {
                    break;
                };
                self.names.remove(&oldest);
            }
        }
    }

    /// Records a diagnostic identity, returning true when it is new
    /// (and so should be emitted). FIFO-capped like the names.
    fn record_diagnostic(&mut self, key: DiagnosticKey) -> bool {
        if !self.diagnostics.insert(key.clone()) {
            return false;
        }
        self.diagnostics_order.push_back(key);
        while self.diagnostics.len() > TOOL_TRACKING_CAP {
            let Some(oldest) = self.diagnostics_order.pop_front() else {
                break;
            };
            self.diagnostics.remove(&oldest);
        }
        true
    }

    /// Records the output text sent for a target, FIFO-capped like the names.
    fn record_output(&mut self, key: ToolNameKey, text: String) {
        if self.outputs.insert(key.clone(), text).is_none() {
            self.outputs_order.push_back(key);
            while self.outputs.len() > TOOL_TRACKING_CAP {
                let Some(oldest) = self.outputs_order.pop_front() else {
                    break;
                };
                self.outputs.remove(&oldest);
            }
        }
    }

    fn evict_target(&mut self, key: &ToolNameKey) {
        self.outputs.remove(key);
        self.outputs_order.retain(|queued| queued != key);
        self.names.remove(key);
        self.names_order.retain(|queued| queued != key);
        self.diagnostics.retain(|(seen, _, _)| seen != key);
        self.diagnostics_order.retain(|(seen, _, _)| seen != key);
    }
}

fn tool_name_key(
    session: &SessionId,
    message: &identity::MessageId,
    tool: &ToolCallId,
) -> ToolNameKey {
    (
        session.as_str().to_owned(),
        message.as_str().to_owned(),
        tool.as_str().to_owned(),
    )
}

/// The changes an execute target's metadata-bearing event adds
/// besides its own: the wholesale child replacement derived from
/// that metadata, and a bounded diagnostic when part of the metadata
/// could not be represented. Metadata that is not execute-shaped at
/// all adds nothing, so other tools keep their single change.
fn children_changes(
    server: ServerId,
    session: &SessionId,
    message: &identity::MessageId,
    tool: &ToolCallId,
    metadata: &Value,
    known_name: Option<&str>,
    tracking: &mut ToolTracking,
) -> Result<Vec<domain::ConversationChange>, TranslationError> {
    // Live derivation is gated on the target being an execute call,
    // learned from its input-started event. Any other tool whose
    // metadata happens to carry `toolCalls`/`files` keys keeps its
    // own single change and can never vanish behind derived
    // children in projection. An unknown name (a stream attached
    // mid-turn) gates off the same way; history re-reads carry the
    // children for those.
    if known_name != Some("execute") {
        return Ok(Vec::new());
    }
    let derived = execute_children(tool.as_str(), metadata);
    if !derived.applicable && derived.diagnostics.is_empty() {
        return Ok(Vec::new());
    }
    let mut changes = Vec::new();
    if derived.applicable {
        changes.push(domain::ConversationChange::ToolChildrenReplaced {
            target: tool_target(server, session, message, tool)?,
            children: derived.children,
        });
    }
    // Repeated envelopes carrying the same bad metadata must not
    // re-emit the same diagnostics for this target.
    let key = tool_name_key(session, message, tool);
    changes.extend(
        derived
            .diagnostics
            .into_iter()
            .filter(|detail| {
                tracking.record_diagnostic((
                    key.clone(),
                    detail.kind().to_owned(),
                    detail.excerpt().to_owned(),
                ))
            })
            .map(domain::ConversationChange::Diagnostic),
    );
    Ok(changes)
}

/// The typed-output change a metadata snapshot adds. Opencode reports a
/// tool's output so far in `metadata.output`, so the adapter sends only the
/// suffix this target has not received yet, as a `ToolOutputDelta`. A
/// snapshot that does not extend what was already sent cannot be an append;
/// it reports a bounded diagnostic instead.
fn output_change(
    server: ServerId,
    session: &SessionId,
    message: &identity::MessageId,
    tool: &ToolCallId,
    metadata: &Value,
    tracking: &mut ToolTracking,
) -> Result<Option<domain::ConversationChange>, TranslationError> {
    let Some(text) = metadata.get("output").and_then(Value::as_str) else {
        return Ok(None);
    };
    let key = tool_name_key(session, message, tool);
    let sent = tracking.outputs.get(&key).map_or("", String::as_str);
    if text == sent {
        return Ok(None);
    }
    if let Some(suffix) = text.strip_prefix(sent) {
        let delta = suffix.to_owned();
        tracking.record_output(key, text.to_owned());
        return Ok(Some(domain::ConversationChange::ToolOutputDelta {
            target: tool_target(server, session, message, tool)?,
            delta,
        }));
    }
    let detail = diagnostic("tool-output", metadata);
    let fresh =
        tracking.record_diagnostic((key, detail.kind().to_owned(), detail.excerpt().to_owned()));
    Ok(fresh.then_some(domain::ConversationChange::Diagnostic(detail)))
}

/// Translate transcript events. Other known event families yield no
/// events and remain the responsibility of their own capability;
/// unknown events become bounded diagnostics. Malformed known events
/// return an error for repair. One wire event can yield more than
/// one change (an execute call's own settle plus its derived
/// children): the envelope's own change comes first and carries its
/// native event identity, companions carry none, since their
/// wholesale replacement is idempotent and the store's duplicate
/// suppression would otherwise drop a companion.
///
/// **Stateless — no live execute children.** This entry point learns
/// no tool names, and live child derivation is gated on the target
/// being an `execute` call, so it never emits `ToolChildrenReplaced`
/// for live events. Use the stateful `ServerEventTranslator` for a
/// live stream, or compose [`execute_children`] yourself when you
/// track names. History translation is unaffected: part translation
/// derives children from the part's own name.
/// # Errors
///
/// Returns [`TranslationError::Event`] when the envelope does not decode as a
/// v2 event. Fields that fail to translate return the `Identity`, `Number`, or
/// `EventDiagnostic` variant instead.
pub fn translate_event(
    server: ServerId,
    envelope: &protocol_v2::EventEnvelope,
) -> Result<Vec<domain::ConversationEvent>, TranslationError> {
    let event = envelope.decode()?;
    translate_decoded_event(server, envelope, &event, &mut ToolTracking::default())
}

pub(crate) fn translate_decoded_event(
    server: ServerId,
    envelope: &protocol_v2::EventEnvelope,
    event: &DecodedEvent,
    tracking: &mut ToolTracking,
) -> Result<Vec<domain::ConversationEvent>, TranslationError> {
    let mut extras: Vec<domain::ConversationChange> = Vec::new();
    let (session, change) = match event {
        DecodedEvent::TextStarted {
            session_id,
            message_id,
            ordinal,
        } => (
            session_id,
            domain::ConversationChange::TextStarted {
                target: part_target(
                    server,
                    session_id,
                    message_id,
                    *ordinal,
                    domain::TextKind::Answer,
                )?,
                kind: domain::TextKind::Answer,
            },
        ),
        DecodedEvent::TextDelta {
            session_id,
            message_id,
            ordinal,
            delta,
        } => (
            session_id,
            domain::ConversationChange::TextDelta {
                target: part_target(
                    server,
                    session_id,
                    message_id,
                    *ordinal,
                    domain::TextKind::Answer,
                )?,
                kind: domain::TextKind::Answer,
                delta: delta.clone(),
            },
        ),
        DecodedEvent::TextEnded {
            session_id,
            message_id,
            ordinal,
            text,
        } => (
            session_id,
            domain::ConversationChange::TextFinalized {
                target: part_target(
                    server,
                    session_id,
                    message_id,
                    *ordinal,
                    domain::TextKind::Answer,
                )?,
                kind: domain::TextKind::Answer,
                text: text.clone(),
            },
        ),
        DecodedEvent::ReasoningStarted {
            session_id,
            message_id,
            ordinal,
        } => (
            session_id,
            domain::ConversationChange::TextStarted {
                target: part_target(
                    server,
                    session_id,
                    message_id,
                    *ordinal,
                    domain::TextKind::Reasoning,
                )?,
                kind: domain::TextKind::Reasoning,
            },
        ),
        DecodedEvent::ReasoningDelta {
            session_id,
            message_id,
            ordinal,
            delta,
        } => (
            session_id,
            domain::ConversationChange::TextDelta {
                target: part_target(
                    server,
                    session_id,
                    message_id,
                    *ordinal,
                    domain::TextKind::Reasoning,
                )?,
                kind: domain::TextKind::Reasoning,
                delta: delta.clone(),
            },
        ),
        DecodedEvent::ReasoningEnded {
            session_id,
            message_id,
            ordinal,
            text,
        } => (
            session_id,
            domain::ConversationChange::TextFinalized {
                target: part_target(
                    server,
                    session_id,
                    message_id,
                    *ordinal,
                    domain::TextKind::Reasoning,
                )?,
                kind: domain::TextKind::Reasoning,
                text: text.clone(),
            },
        ),
        DecodedEvent::ToolInputStarted {
            session_id,
            message_id,
            tool_call_id,
            name,
        } => {
            // The only lifecycle event that names the tool (the
            // decoded called event carries no name); remember it so
            // later metadata events for this target can be gated.
            tracking.record_name(
                tool_name_key(session_id, message_id, tool_call_id),
                name.clone(),
            );
            (
                session_id,
                domain::ConversationChange::ToolInputStarted {
                    target: tool_target(server, session_id, message_id, tool_call_id)?,
                    name: name.clone(),
                    kind: tool_kind(name),
                },
            )
        }
        DecodedEvent::ToolInputDelta {
            session_id,
            message_id,
            tool_call_id,
            delta,
        } => (
            session_id,
            domain::ConversationChange::ToolInputDelta {
                target: tool_target(server, session_id, message_id, tool_call_id)?,
                delta: delta.clone(),
            },
        ),
        DecodedEvent::ToolInputEnded {
            session_id,
            message_id,
            tool_call_id,
            text,
        } => (
            session_id,
            domain::ConversationChange::ToolInputFinalized {
                target: tool_target(server, session_id, message_id, tool_call_id)?,
                text: text.clone(),
            },
        ),
        DecodedEvent::ToolCalled {
            session_id,
            message_id,
            tool_call_id,
            input,
            executed,
        } => (
            session_id,
            domain::ConversationChange::ToolCalled {
                target: tool_target(server, session_id, message_id, tool_call_id)?,
                input: data(input)?,
                executed: *executed,
            },
        ),
        DecodedEvent::ToolProgress {
            session_id,
            message_id,
            tool_call_id,
            metadata,
        } => {
            let known = tracking
                .names
                .get(&tool_name_key(session_id, message_id, tool_call_id))
                .cloned();
            extras = children_changes(
                server,
                session_id,
                message_id,
                tool_call_id,
                metadata,
                known.as_deref(),
                tracking,
            )?;
            if let Some(change) = output_change(
                server,
                session_id,
                message_id,
                tool_call_id,
                metadata,
                tracking,
            )? {
                extras.push(change);
            }
            (
                session_id,
                domain::ConversationChange::ToolProgress {
                    title: None,
                    target: tool_target(server, session_id, message_id, tool_call_id)?,
                    metadata: data(metadata)?,
                    changes: crate::session_values::tool_changes(metadata),
                },
            )
        }
        DecodedEvent::ToolSucceeded {
            session_id,
            message_id,
            tool_call_id,
            content,
            executed,
        } => {
            // The decoded success carries no metadata field; the
            // final metadata rides in the raw envelope data. Derive
            // from it here, before the store application of the
            // success below resets the host's metadata to null.
            let key = tool_name_key(session_id, message_id, tool_call_id);
            let known = tracking.names.get(&key).cloned();
            extras = children_changes(
                server,
                session_id,
                message_id,
                tool_call_id,
                envelope.data.get("metadata").unwrap_or(&Value::Null),
                known.as_deref(),
                tracking,
            )?;
            if let Some(metadata) = envelope
                .data
                .get("metadata")
                .filter(|metadata| !metadata.is_null())
            {
                // The settle carries no metadata slot, so the final
                // metadata (an edit diff, a bash exit) rides a progress
                // update emitted before the settle; the store keeps the
                // running metadata across the settle instead of nulling it.
                extras.insert(
                    0,
                    domain::ConversationChange::ToolProgress {
                        title: None,
                        target: tool_target(server, session_id, message_id, tool_call_id)?,
                        metadata: data(metadata)?,
                        changes: crate::session_values::tool_changes(metadata),
                    },
                );
                if let Some(change) = output_change(
                    server,
                    session_id,
                    message_id,
                    tool_call_id,
                    metadata,
                    tracking,
                )? {
                    extras.insert(1, change);
                }
            }
            tracking.evict_target(&key);
            (
                session_id,
                domain::ConversationChange::ToolSucceeded {
                    target: tool_target(server, session_id, message_id, tool_call_id)?,
                    content: contents(content.iter().cloned(), envelope.data.get("content")),
                    executed: *executed,
                    summary: None,
                },
            )
        }
        DecodedEvent::ToolFailed {
            session_id,
            message_id,
            tool_call_id,
            error: failure,
            content,
            executed,
        } => {
            let key = tool_name_key(session_id, message_id, tool_call_id);
            let known = tracking.names.get(&key).cloned();
            extras = children_changes(
                server,
                session_id,
                message_id,
                tool_call_id,
                envelope.data.get("metadata").unwrap_or(&Value::Null),
                known.as_deref(),
                tracking,
            )?;
            if let Some(metadata) = envelope
                .data
                .get("metadata")
                .filter(|metadata| !metadata.is_null())
            {
                // The settle carries no metadata slot, so the final
                // metadata (an edit diff, a bash exit) rides a progress
                // update emitted before the settle; the store keeps the
                // running metadata across the settle instead of nulling it.
                extras.insert(
                    0,
                    domain::ConversationChange::ToolProgress {
                        title: None,
                        target: tool_target(server, session_id, message_id, tool_call_id)?,
                        metadata: data(metadata)?,
                        changes: crate::session_values::tool_changes(metadata),
                    },
                );
                if let Some(change) = output_change(
                    server,
                    session_id,
                    message_id,
                    tool_call_id,
                    metadata,
                    tracking,
                )? {
                    extras.insert(1, change);
                }
            }
            tracking.evict_target(&key);
            (
                session_id,
                domain::ConversationChange::ToolFailed {
                    target: tool_target(server, session_id, message_id, tool_call_id)?,
                    error: error(failure),
                    content: contents(content.iter().cloned(), envelope.data.get("content")),
                    executed: *executed,
                    summary: None,
                },
            )
        }
        DecodedEvent::SessionIdle { session_id } => {
            // The turn ended: targets this session never settled
            // (a disconnect mid-call) leave nothing behind.
            tracking.sweep_session(session_id.as_str());
            return Ok(Vec::new());
        }
        DecodedEvent::SessionStatus { session_id, status } => {
            if *status == protocol_v2::SessionStatus::Idle {
                tracking.sweep_session(session_id.as_str());
            }
            return Ok(Vec::new());
        }
        DecodedEvent::Unknown { .. } => {
            // Unknown events need not carry a session ID. Do not invent one.
            let raw = serde_json::to_value(envelope).map_err(TranslationError::EventDiagnostic)?;
            let change = domain::ConversationChange::Diagnostic(diagnostic(&envelope.kind, &raw));
            return domain::ConversationEvent::new(None, change)
                .map(|event| vec![event])
                .map_err(|error| TranslationError::Identity(error.to_string()));
        }
        // Deliberately ignored here: these families are applied by their own
        // capability (session, permission, inbox, compaction, shell, revert, form,
        // usage and step lifecycle), so the transcript translator yields nothing.
        DecodedEvent::AgentSelected { .. }
        | DecodedEvent::CatalogChanged { .. }
        | DecodedEvent::CompactionDelta { .. }
        | DecodedEvent::CompactionEnded { .. }
        | DecodedEvent::CompactionFailed { .. }
        | DecodedEvent::CompactionStarted { .. }
        | DecodedEvent::FilesystemChanged
        | DecodedEvent::FormCancelled { .. }
        | DecodedEvent::FormCreated { .. }
        | DecodedEvent::FormReplied { .. }
        | DecodedEvent::GoalChanged { .. }
        | DecodedEvent::Ignored { .. }
        | DecodedEvent::InboxCancelled { .. }
        | DecodedEvent::InboxDelivered { .. }
        | DecodedEvent::InboxDeliveryChanged { .. }
        | DecodedEvent::InboxEnqueued { .. }
        | DecodedEvent::LocationShutdown
        | DecodedEvent::MessageContentUpdated { .. }
        | DecodedEvent::ModelSelected { .. }
        | DecodedEvent::PermissionAsked { .. }
        | DecodedEvent::PermissionReplied { .. }
        | DecodedEvent::RetryScheduled { .. }
        | DecodedEvent::RevertCleared { .. }
        | DecodedEvent::RevertCommitted { .. }
        | DecodedEvent::RevertStaged { .. }
        | DecodedEvent::SessionArchived { .. }
        | DecodedEvent::SessionChanged { .. }
        | DecodedEvent::SessionCreated { .. }
        | DecodedEvent::SessionDeleted { .. }
        | DecodedEvent::SessionExecution { .. }
        | DecodedEvent::SessionMoved { .. }
        | DecodedEvent::SessionRenamed { .. }
        | DecodedEvent::SessionUnarchived { .. }
        | DecodedEvent::ShellEnded { .. }
        | DecodedEvent::ShellStarted { .. }
        | DecodedEvent::StepEnded { .. }
        | DecodedEvent::StepFailed { .. }
        | DecodedEvent::StepFirstToken { .. }
        | DecodedEvent::StepStarted { .. }
        | DecodedEvent::StepStreamed { .. }
        | DecodedEvent::UsageUpdated { .. }
        | DecodedEvent::ServerConnected => return Ok(Vec::new()),
    };
    let id = domain::NativeEventId::try_new(SessionKey::new(server, session.clone()), &envelope.id)
        .map_err(|error| TranslationError::Identity(error.to_string()))?;
    let identity_error =
        |error: domain::ForeignEvent| TranslationError::Identity(error.to_string());
    // The envelope's own change first, derived companions after:
    // applying a settle preserves the children field, so installing
    // children after it is safe, and the envelope's ServerChange
    // then rides the event that carries its native identity.
    // A settle final-metadata progress update must land while the call
    // is still running (the store keeps running metadata across the
    // settle), so progress companions precede the settle and the
    // remaining companions (derived children) follow it.
    let (progress, companions): (Vec<_>, Vec<_>) = extras.into_iter().partition(|extra| {
        matches!(
            extra,
            domain::ConversationChange::ToolProgress { .. }
                | domain::ConversationChange::ToolOutputDelta { .. }
        )
    });
    let mut events = Vec::with_capacity(progress.len() + companions.len() + 1);
    for extra in progress {
        events.push(domain::ConversationEvent::new(None, extra).map_err(identity_error)?);
    }
    events.push(domain::ConversationEvent::new(Some(id), change).map_err(identity_error)?);
    for extra in companions {
        events.push(domain::ConversationEvent::new(None, extra).map_err(identity_error)?);
    }
    Ok(events)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn session() -> SessionKey {
        SessionKey::new(ServerId::new(), SessionId::try_new("ses_test").unwrap())
    }

    #[test]
    fn history_preserves_order_tool_values_and_fractional_times() {
        let raw = json!({"type":"assistant", "id":"msg_1", "time":{"created":1.25,"firstToken":2.5}, "agent":"build", "model":{"providerID":"vendor","id":"model","variant":"fast"}, "content":[{"type":"reasoning","text":"think","time":{"created":3.25,"completed":4.5}},{"type":"text","text":"answer"},{"type":"tool","id":"tool_1","name":"shell","executed":true,"time":{"created":5.5},"state":{"status":"completed","input":{"n":3,"nested":[false,null]},"metadata":{"exit":0},"content":[{"type":"text","text":"done"},{"type":"future","detail":"preserved"}]}}], "finish":"stop", "rawFinish":"stop_raw", "cost":0.1, "tokens":{"input":10,"output":2,"reasoning":1,"cache":{"read":4,"write":5}}});
        let HistoryEntry::Entry(entry) = decode_history_entry(&session(), &raw).unwrap() else {
            panic!("expected entry")
        };
        assert_eq!(entry.time.created, Some(1.25));
        assert_eq!(entry.time.first_token, Some(2.5));
        let domain::EntryContent::Assistant(assistant) = &entry.content else {
            panic!("expected assistant")
        };
        assert_eq!(assistant.model.as_ref().unwrap().provider, "vendor");
        assert_eq!(assistant.raw_finish.as_deref(), Some("stop_raw"));
        assert_eq!(assistant.usage.as_ref().unwrap().cache_write, 5.0);
        assert!(
            matches!(&assistant.parts[0], domain::ContentPart::Reasoning { text, created: Some(3.25), completed: Some(4.5) } if text == "think")
        );
        assert!(matches!(&assistant.parts[1], domain::ContentPart::Text(text) if text == "answer"));
        let domain::ContentPart::Tool(tool) = &assistant.parts[2] else {
            panic!("expected tool")
        };
        let domain::ToolState::Completed { input, content, .. } = &tool.state else {
            panic!("expected completed tool")
        };
        assert!(
            matches!(input, domain::DataValue::Object(values) if values.contains_key("nested"))
        );
        assert!(
            matches!(&content[1], domain::ToolContent::Unknown(Some(detail)) if detail.excerpt().contains("preserved"))
        );
        let encoded = serde_json::to_string(&entry).unwrap();
        assert_eq!(
            serde_json::from_str::<domain::ConversationEntry>(&encoded).unwrap(),
            *entry
        );
    }

    #[test]
    fn unknown_and_malformed_history_are_not_fabricated_messages() {
        let unknown = json!({"type":"future","id":"msg_1","payload":"details"});
        let HistoryEntry::Diagnostic(detail) = decode_history_entry(&session(), &unknown).unwrap()
        else {
            panic!("expected diagnostic")
        };
        assert!(detail.excerpt().contains("details"));
        assert!(decode_history_entry(&session(), &json!({"type":"user","id":"msg_1"})).is_err());
    }

    #[test]
    fn remaining_history_families_keep_their_payloads() {
        let session = session();
        let cases = [
            json!({"type":"user","id":"msg_1","time":{"created":1},"text":"prompt","files":[{"uri":"file:///x"}]}),
            json!({"type":"synthetic","id":"msg_2","time":{"created":2},"text":"generated","description":"details"}),
            json!({"type":"system","id":"msg_3","time":{"created":3},"text":"system","description":"details"}),
            json!({"type":"skill","id":"msg_4","time":{"created":4},"skill":"skill_1","name":"Skill","text":"activate"}),
            json!({"type":"shell","id":"msg_5","time":{"created":5},"shellID":"shell_1","command":"echo hi","status":"exited","exit":{"code":0},"output":{"output":"hi","cursor":2,"size":2,"truncated":false}}),
            json!({"type":"compaction","id":"msg_6","time":{"created":6},"status":"completed","reason":"manual","summary":"summary","extraField":{"x":1}}),
            json!({"type":"idle","id":"msg_7","time":{"created":7},"outcome":"interrupted"}),
            json!({"type":"agent-switched","id":"msg_8","time":{"created":8},"agent":"new","previous":"old"}),
            json!({"type":"model-switched","id":"msg_9","time":{"created":9}}),
            json!({"type":"location-switched","id":"msg_10","time":{"created":10}}),
        ];
        let entries: Vec<_> = cases
            .iter()
            .map(|raw| match decode_history_entry(&session, raw).unwrap() {
                HistoryEntry::Entry(entry) => entry,
                HistoryEntry::Diagnostic(_) => panic!("known entry became diagnostic"),
            })
            .collect();
        assert!(
            matches!(&entries[0].content, domain::EntryContent::User { text, attachments } if text == "prompt" && attachments.len() == 1)
        );
        assert!(
            matches!(&entries[1].content, domain::EntryContent::Synthetic { description: Some(text), .. } if text == "details")
        );
        assert!(
            matches!(&entries[2].content, domain::EntryContent::System { text, .. } if text == "system")
        );
        assert!(
            matches!(&entries[3].content, domain::EntryContent::Skill { id, .. } if id == "skill_1")
        );
        assert!(
            matches!(&entries[4].content, domain::EntryContent::Shell { status: domain::ShellStatus::Exited, output: Some(output), exit: Some(_), .. } if output.text == "hi")
        );
        assert!(
            matches!(&entries[5].content, domain::EntryContent::Compaction(compaction) if compaction.status == domain::CompactionStatus::Completed && compaction.extra.contains_key("extraField"))
        );
        assert!(matches!(
            &entries[6].content,
            domain::EntryContent::Idle {
                outcome: domain::TurnOutcome::Interrupted,
                ..
            }
        ));
        assert!(
            matches!(&entries[7].content, domain::EntryContent::AgentSelected { previous: Some(previous), .. } if previous == "old")
        );
        assert!(matches!(
            &entries[8].content,
            domain::EntryContent::ModelSelected
        ));
        assert!(matches!(
            &entries[9].content,
            domain::EntryContent::LocationSwitched
        ));
    }

    #[test]
    fn text_final_is_replacement_and_target_is_server_qualified() {
        let server = ServerId::new();
        let envelope: protocol_v2::EventEnvelope = serde_json::from_value(json!({"id":"evt_1","type":"session.text.ended","data":{"sessionID":"ses_test","assistantMessageID":"msg_1","ordinal":2,"text":"final"}})).unwrap();
        let mut events = translate_event(server, &envelope).unwrap();
        assert_eq!(events.len(), 1);
        let event = events.pop().unwrap();
        assert!(
            matches!(event.change(), domain::ConversationChange::TextFinalized { target, kind: domain::TextKind::Answer, text } if target.ordinal() == 2 && target.item().session().server() == server && text == "final")
        );
        assert_eq!(event.native_event().unwrap().native(), "evt_1");
        let other = translate_event(ServerId::new(), &envelope).unwrap()[0].clone();
        assert_ne!(event.native_event(), other.native_event());
    }

    #[test]
    fn colliding_ordinals_of_different_kinds_keep_separate_part_ids() {
        let server = ServerId::new();
        let part_of = |value: serde_json::Value| -> String {
            let envelope: protocol_v2::EventEnvelope =
                serde_json::from_value(value).expect("well-formed envelope");
            let mut events = translate_event(server, &envelope).expect("translates");
            let event = events.pop().expect("one change");
            match event.change() {
                domain::ConversationChange::TextStarted { target, .. }
                | domain::ConversationChange::TextDelta { target, .. }
                | domain::ConversationChange::TextFinalized { target, .. } => {
                    target.part().as_str().to_owned()
                }
                other => panic!("expected a text change, got {other:?}"),
            }
        };
        let text = json!({"id":"evt_text","type":"session.text.delta","data":{"sessionID":"ses_test","assistantMessageID":"msg_1","ordinal":0,"delta":"a"}});
        let reasoning = json!({"id":"evt_reason","type":"session.reasoning.delta","data":{"sessionID":"ses_test","assistantMessageID":"msg_1","ordinal":0,"delta":"b"}});
        let text_part = part_of(text.clone());
        let reasoning_part = part_of(reasoning);
        assert_ne!(text_part, reasoning_part);
        assert_eq!(text_part, part_of(text), "redelivery names the same part");
        assert!(text_part.ends_with("/text/0"), "{text_part}");
    }

    #[test]
    fn all_transcript_event_families_are_translated() {
        let server = ServerId::new();
        let cases = [
            ("session.text.started", json!({"ordinal": 1})),
            ("session.text.delta", json!({"ordinal": 1, "delta": "x"})),
            ("session.text.ended", json!({"ordinal": 1, "text": "x"})),
            ("session.reasoning.started", json!({"ordinal": 1})),
            (
                "session.reasoning.delta",
                json!({"ordinal": 1, "delta": "x"}),
            ),
            (
                "session.reasoning.ended",
                json!({"ordinal": 1, "text": "x"}),
            ),
            (
                "session.tool.input.started",
                json!({"id":"call_1", "name":"tool"}),
            ),
            (
                "session.tool.input.delta",
                json!({"id":"call_1", "delta":"x"}),
            ),
            (
                "session.tool.input.ended",
                json!({"id":"call_1", "text":"x"}),
            ),
            (
                "session.tool.called",
                json!({"id":"call_1", "input":{"x":1}, "executed":true}),
            ),
            (
                "session.tool.progress",
                json!({"id":"call_1", "metadata":{"x":1}}),
            ),
            (
                "session.tool.success",
                json!({"id":"call_1", "content":[{"type":"text","text":"ok"}], "executed":true}),
            ),
            (
                "session.tool.failed",
                json!({"id":"call_1", "error":{"type":"failure","message":"bad"}, "content":[], "executed":true}),
            ),
        ];
        for (kind, mut payload) in cases {
            let object = payload.as_object_mut().unwrap();
            object.insert("sessionID".into(), json!("ses_test"));
            object.insert("assistantMessageID".into(), json!("msg_1"));
            let envelope: protocol_v2::EventEnvelope =
                serde_json::from_value(json!({"id":"evt_1", "type":kind, "data":payload})).unwrap();
            assert!(
                !translate_event(server, &envelope).unwrap().is_empty(),
                "missing {kind}"
            );
        }
    }

    fn host_tool(entry: &domain::ConversationEntry) -> domain::ToolCall {
        let domain::EntryContent::Assistant(assistant) = &entry.content else {
            panic!("expected assistant")
        };
        let domain::ContentPart::Tool(tool) = &assistant.parts[0] else {
            panic!("expected tool part")
        };
        (**tool).clone()
    }

    #[test]
    fn execute_part_derives_children_and_file_patches() {
        let patch_lib = "--- a/src/lib.rs\n+++ b/src/lib.rs\n@@ -1 +1 @@\n-old\n+new\n";
        let patch_other = "--- a/src/other.rs\n+++ b/src/other.rs\n@@ -0,0 +1 @@\n+added\n";
        let raw = json!({
            "type": "assistant", "id": "msg_1", "time": {"created": 1},
            "content": [{
                "type": "tool", "id": "call_1", "name": "execute", "executed": true,
                "time": {"created": 1},
                "state": {
                    "status": "completed",
                    "input": {"code": "run()"},
                    "metadata": {
                        "toolCalls": [
                            {"tool": "bash", "status": "completed", "input": {"command": "cargo test"}},
                            {"tool": "edit", "status": "completed", "input": {"filePath": "src/lib.rs"}},
                            {"tool": "read", "status": "error", "input": {"path": "src/read.rs"}}
                        ],
                        "files": [
                            {"file": "src/lib.rs", "status": "modified", "additions": 1, "deletions": 1, "patch": patch_lib},
                            {"file": "src/other.rs", "status": "added", "additions": 1, "deletions": 0, "patch": patch_other}
                        ]
                    },
                    "content": [{"type": "text", "text": "script done"}]
                }
            }]
        });
        let HistoryEntry::Entry(entry) = decode_history_entry(&session(), &raw).unwrap() else {
            panic!("expected entry")
        };
        let host = host_tool(&entry);
        // The host part's own state is untouched by derivation.
        assert!(
            matches!(&host.state, domain::ToolState::Completed { content, .. }
            if content == &[domain::ToolContent::Text("script done".to_owned())])
        );
        let children = &host.children;
        assert_eq!(children.len(), 3);
        let names: Vec<&str> = children.iter().map(|child| child.name.as_str()).collect();
        assert_eq!(names, ["bash", "edit", "read"]);
        let ids: Vec<&str> = children.iter().map(|child| child.id.as_str()).collect();
        assert_eq!(ids, ["call_1/call-0", "call_1/call-1", "call_1/call-2"]);
        assert!(matches!(
            &children[0].state,
            domain::ToolState::Completed { .. }
        ));
        assert!(
            matches!(&children[2].state, domain::ToolState::Error { error, .. }
            if error.message == "tool failed")
        );
        // The edit gets the change that names its file; the entry no call
        // matches stays on the execute call.
        assert_eq!(children[1].changes.len(), 1);
        assert_eq!(children[1].changes[0].patch, patch_lib);
        assert!(children[0].changes.is_empty() && children[2].changes.is_empty());
        // Every reported file is a change on the execute call, in order.
        let patches: Vec<&str> = host
            .changes
            .iter()
            .map(|change| change.patch.as_str())
            .collect();
        assert_eq!(patches, [patch_lib, patch_other]);
        let files: Vec<&str> = host
            .changes
            .iter()
            .map(|change| change.file.as_str())
            .collect();
        assert_eq!(files, ["src/lib.rs", "src/other.rs"]);
    }

    #[test]
    fn two_edits_to_one_file_each_get_their_own_change() {
        let first = "@@ -1 +1 @@\n-a\n+b\n";
        let second = "@@ -5 +5 @@\n-c\n+d\n";
        let raw = json!({
            "type": "assistant", "id": "msg_1", "time": {"created": 1},
            "content": [{
                "type": "tool", "id": "call_1", "name": "execute", "executed": true,
                "time": {"created": 1},
                "state": {
                    "status": "completed",
                    "input": {"code": "edit()"},
                    "metadata": {
                        "toolCalls": [
                            {"tool": "edit", "status": "completed", "input": {"filePath": "src/lib.rs"}},
                            {"tool": "edit", "status": "completed", "input": {"filePath": "src/lib.rs"}}
                        ],
                        "files": [
                            {"file": "src/lib.rs", "status": "modified", "additions": 1, "deletions": 1, "patch": first},
                            {"file": "src/lib.rs", "status": "modified", "additions": 1, "deletions": 1, "patch": second},
                            {"file": "src/count.rs", "status": "modified", "additions": 2, "deletions": 1}
                        ]
                    },
                    "content": [{"type": "text", "text": "done"}]
                }
            }]
        });
        let HistoryEntry::Entry(entry) = decode_history_entry(&session(), &raw).unwrap() else {
            panic!("expected entry")
        };
        let host = host_tool(&entry);
        assert_eq!(
            host.changes.len(),
            3,
            "one FileDiff per metadata.files entry"
        );
        assert_eq!(host.changes[0].patch, first);
        assert_eq!(host.changes[1].patch, second);
        assert_eq!(host.changes[2].file, "src/count.rs");
        assert_eq!(host.changes[2].patch, "", "a count-only entry has no hunks");
        assert_eq!(
            (host.changes[2].additions, host.changes[2].deletions),
            (2, 1)
        );
        let patches: Vec<&str> = host
            .children
            .iter()
            .flat_map(|child| &child.changes)
            .map(|change| change.patch.as_str())
            .collect();
        assert_eq!(patches, [first, second]);
        assert!(host.children.iter().all(|child| child.changes.len() == 1));
    }

    #[test]
    fn a_reported_file_matches_the_way_its_call_named_it() {
        for (path, file) in [
            ("src/a.rs", "src/a.rs"),
            ("./src/a.rs", "src/a.rs"),
            ("/home/me/work/src/a.rs", "src/a.rs"),
            ("~/scratch/a.py", "/home/me/scratch/a.py"),
        ] {
            assert!(names_file(path, file), "{path} is {file}");
        }
        for (path, file) in [
            ("src/aa.rs", "a.rs"),
            ("src/b.rs", "src/a.rs"),
            ("", "src/a.rs"),
        ] {
            assert!(!names_file(path, file), "{path} is not {file}");
        }
    }

    #[test]
    fn malformed_execute_metadata_yields_no_invented_children() {
        let wrong_type = execute_children("call_1", &json!({"toolCalls": {"tool": "bash"}}));
        assert!(!wrong_type.applicable);
        assert!(wrong_type.children.is_empty());
        assert_eq!(wrong_type.diagnostics.len(), 1);

        let mixed = execute_children(
            "call_1",
            &json!({"toolCalls": [{"status": "completed"}, {"tool": "bash", "status": "completed"}]}),
        );
        assert!(mixed.applicable);
        assert_eq!(mixed.children.len(), 1, "the nameless row is skipped");
        assert_eq!(mixed.children[0].name, "bash");
        assert_eq!(mixed.children[0].id, "call_1/call-1");
        assert_eq!(mixed.diagnostics.len(), 1);

        // Through history, the skipped row's diagnostic rides as an
        // unknown part right after the execute part.
        let raw = json!({
            "type": "assistant", "id": "msg_1", "time": {"created": 1},
            "content": [{
                "type": "tool", "id": "call_1", "name": "execute", "executed": true,
                "time": {"created": 1},
                "state": {
                    "status": "completed", "input": {"code": "run()"},
                    "metadata": {"toolCalls": [{"status": "completed"}, {"tool": "bash", "status": "completed"}]},
                    "content": []
                }
            }]
        });
        let HistoryEntry::Entry(entry) = decode_history_entry(&session(), &raw).unwrap() else {
            panic!("expected entry")
        };
        let host = host_tool(&entry);
        assert_eq!(host.children.len(), 1);
        let domain::EntryContent::Assistant(assistant) = &entry.content else {
            panic!("expected assistant")
        };
        assert_eq!(assistant.parts.len(), 2);
        assert!(
            matches!(&assistant.parts[1], domain::ContentPart::Unknown(Some(detail))
            if detail.kind() == "execute-tool-calls")
        );
    }

    #[test]
    fn execute_progress_and_success_install_derived_children() {
        let session = session();
        let server = session.server();
        let raw = json!({
            "type": "assistant", "id": "msg_1", "time": {"created": 1},
            "content": [{
                "type": "tool", "id": "call_1", "name": "execute", "executed": false,
                "time": {"created": 1},
                "state": {"status": "running", "input": {"code": "run()"}, "metadata": {}}
            }]
        });
        let HistoryEntry::Entry(entry) = decode_history_entry(&session, &raw).unwrap() else {
            panic!("expected entry")
        };
        let item = entry.item().clone();
        let mut store = conversations::ConversationStore::new(session.clone());
        store
            .apply_event(
                &domain::ConversationEvent::new(
                    None,
                    domain::ConversationChange::EntryStarted((*entry).clone()),
                )
                .unwrap(),
            )
            .unwrap();
        let mut tracking = ToolTracking::default();
        let mut translate = |id: &str, kind: &str, data: Value| {
            let envelope: protocol_v2::EventEnvelope =
                serde_json::from_value(json!({"id": id, "type": kind, "data": data})).unwrap();
            let decoded = envelope.decode().unwrap();
            translate_decoded_event(server, &envelope, &decoded, &mut tracking).unwrap()
        };
        // The input-started event names the target execute; without
        // it live derivation stays gated off.
        let started = translate(
            "evt_started",
            "session.tool.input.started",
            json!({
                "sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_1", "name": "execute"
            }),
        );
        for event in &started {
            store.apply_event(event).unwrap();
        }

        // Progress: children are replaced alongside the host metadata update.
        let progress = translate(
            "evt_progress",
            "session.tool.progress",
            json!({
                "sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_1",
                "metadata": {"toolCalls": [{"tool": "bash", "status": "running", "input": {"command": "cargo test"}}]}
            }),
        );
        assert!(progress.iter().any(|event| matches!(
            event.change(),
            domain::ConversationChange::ToolChildrenReplaced { children, .. } if children.len() == 1
        )));
        for event in &progress {
            store.apply_event(event).unwrap();
        }
        let host = host_tool(store.message(&item).expect("entry in store"));
        assert_eq!(host.children.len(), 1);
        assert_eq!(host.children[0].name, "bash");
        assert!(matches!(
            &host.children[0].state,
            domain::ToolState::Running { .. }
        ));
        assert!(
            matches!(&host.state, domain::ToolState::Running { metadata, .. }
            if matches!(metadata, domain::DataValue::Object(fields) if fields.contains_key("toolCalls")))
        );

        // Success: the envelope's own settle comes first (carrying
        // its ServerChange), then the final children derived from
        // the envelope's final metadata; applying the settle
        // preserves the children field, so installing them after
        // it is safe.
        let success = translate(
            "evt_success",
            "session.tool.success",
            json!({
                "sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_1",
                "content": [{"type": "text", "text": "done"}], "executed": true,
                "metadata": {"toolCalls": [
                    {"tool": "bash", "status": "completed", "input": {"command": "cargo test"}},
                    {"tool": "read", "status": "completed", "input": {"path": "src/lib.rs"}}
                ]}
            }),
        );
        assert!(matches!(
            success.first().map(|event| event.change()),
            Some(domain::ConversationChange::ToolProgress { .. })
        ));
        assert!(matches!(
            success.get(1).map(|event| event.change()),
            Some(domain::ConversationChange::ToolSucceeded { .. })
        ));
        assert!(matches!(
            success.last().map(|event| event.change()),
            Some(domain::ConversationChange::ToolChildrenReplaced { children, .. }) if children.len() == 2
        ));
        for event in &success {
            store.apply_event(event).unwrap();
        }
        let host = host_tool(store.message(&item).expect("entry in store"));
        assert!(
            matches!(&host.state, domain::ToolState::Completed { metadata, .. }
            if matches!(metadata, domain::DataValue::Object(fields) if fields.contains_key("toolCalls"))),
            "the final settle metadata survives on the completed call"
        );
        let names: Vec<&str> = host
            .children
            .iter()
            .map(|child| child.name.as_str())
            .collect();
        assert_eq!(names, ["bash", "read"]);
        assert!(host
            .children
            .iter()
            .all(|child| matches!(child.state, domain::ToolState::Completed { .. })));
    }

    #[test]
    fn file_entries_never_create_child_rows() {
        // The nameless first row is skipped, so the surviving bash
        // row keeps its raw index (call-1). A valid file entry adds
        // no row and no diagnostic: it belongs to the execute call.
        let derived = execute_children(
            "call_1",
            &json!({
                "toolCalls": [
                    {"status": "completed"},
                    {"tool": "bash", "status": "completed", "input": {"command": "x"}}
                ],
                "files": [{"file": "src/other.rs", "status": "added", "additions": 1, "deletions": 0, "patch": "patch"}]
            }),
        );
        assert!(derived.applicable);
        let ids: std::collections::HashSet<&str> = derived
            .children
            .iter()
            .map(|child| child.id.as_str())
            .collect();
        assert_eq!(ids.len(), derived.children.len(), "child ids are unique");
        assert!(ids.contains("call_1/call-1"));
        assert_eq!(derived.children.len(), 1);
        assert!(derived
            .children
            .iter()
            .all(|child| child.changes.is_empty()));
        assert_eq!(derived.diagnostics.len(), 1, "only the nameless row");
    }

    #[test]
    fn tool_tracking_is_fifo_capped() {
        let mut tracking = ToolTracking::default();
        for index in 0..(TOOL_TRACKING_CAP + 5) {
            tracking.seed("ses_1", "msg_1", &format!("call_{index}"), "execute");
            tracking.record_diagnostic((
                (
                    "ses_1".to_owned(),
                    "msg_1".to_owned(),
                    format!("call_{index}"),
                ),
                "kind".to_owned(),
                "excerpt".to_owned(),
            ));
        }
        assert_eq!(tracking.names.len(), TOOL_TRACKING_CAP);
        assert_eq!(tracking.diagnostics.len(), TOOL_TRACKING_CAP);
        assert!(
            !tracking.knows("ses_1", "msg_1", "call_0"),
            "the oldest target is evicted first"
        );
        assert!(tracking.knows("ses_1", "msg_1", &format!("call_{}", TOOL_TRACKING_CAP + 4)));
    }

    #[test]
    fn execute_derivation_caps_children_and_diagnostics() {
        let calls: Vec<Value> = (0..MAX_EXECUTE_CHILDREN + 5)
            .map(
                |index| json!({"tool": "bash", "status": "completed", "input": {"command": index}}),
            )
            .collect();
        let derived = execute_children("call_1", &json!({"toolCalls": calls}));
        assert_eq!(derived.children.len(), MAX_EXECUTE_CHILDREN);
        assert_eq!(derived.diagnostics.len(), 1, "overflow is noted once");

        let bad: Vec<Value> = (0..MAX_EXECUTE_CHILD_DIAGNOSTICS + 4)
            .map(|_| json!({"status": "completed"}))
            .collect();
        let derived = execute_children("call_1", &json!({"toolCalls": bad}));
        assert!(derived.children.is_empty());
        assert_eq!(
            derived.diagnostics.len(),
            MAX_EXECUTE_CHILD_DIAGNOSTICS,
            "every skipped row is noted up to the bound"
        );

        let derived = execute_children(
            "call_1",
            &json!({"toolCalls": [], "files": [{"file": "src/x.rs", "status": "modified", "additions": 0, "deletions": 0, "patch": ""}]}),
        );
        assert!(derived.applicable);
        assert!(derived.children.is_empty(), "an empty patch is no patch");
        assert!(derived.diagnostics.is_empty());
    }

    fn background_of(state: &str, description: &str) -> domain::BackgroundResult {
        let text = format!(
            "<background-result kind=\"subagent\" sessionID=\"ses_child\" state=\"{state}\" description=\"{description}\">\nanswer text\n</background-result>"
        );
        let raw = json!({"type": "user", "id": "msg_1", "time": {"created": 1}, "text": text});
        let HistoryEntry::Entry(entry) = decode_history_entry(&session(), &raw).unwrap() else {
            panic!("expected entry")
        };
        let domain::EntryContent::Synthetic {
            background: Some(result),
            ..
        } = entry.content
        else {
            panic!("expected a typed background result")
        };
        result
    }

    #[test]
    fn background_result_states_are_typed_once_at_the_adapter() {
        let completed = background_of("completed", "Explore");
        assert_eq!(completed.outcome, domain::BackgroundOutcome::Succeeded);
        assert_eq!(completed.agent, "Explore");
        assert_eq!(completed.session.as_deref(), Some("ses_child"));
        assert_eq!(completed.summary.as_deref(), Some("answer text"));
        assert_eq!(
            background_of("error", "Explore").outcome,
            domain::BackgroundOutcome::Failed
        );
        assert_eq!(
            background_of("cancelled", "Explore").outcome,
            domain::BackgroundOutcome::Cancelled
        );
        assert_eq!(
            background_of("running", "Explore").outcome,
            domain::BackgroundOutcome::Running
        );
        let unknown = background_of("paused", "Explore");
        let domain::BackgroundOutcome::Unknown(Some(diagnostic)) = unknown.outcome else {
            panic!("an unrecognised state must carry a diagnostic")
        };
        assert_eq!(diagnostic.kind(), "background state");
        assert_eq!(diagnostic.excerpt(), "paused");
    }

    #[test]
    fn a_child_named_error_handler_that_succeeded_is_succeeded() {
        let result = background_of("completed", "error-handler");
        assert_eq!(result.agent, "error-handler");
        assert_eq!(result.outcome, domain::BackgroundOutcome::Succeeded);
    }

    #[test]
    fn background_result_user_messages_become_synthetic() {
        let text = "<background-result id=\"b1\">agent answer</background-result>";
        let raw = json!({"type": "user", "id": "msg_1", "time": {"created": 1}, "text": text});
        let HistoryEntry::Entry(entry) = decode_history_entry(&session(), &raw).unwrap() else {
            panic!("expected entry")
        };
        assert!(
            matches!(&entry.content, domain::EntryContent::Synthetic { text: kept, description, .. }
            if kept == text && description.as_deref() == Some("background result"))
        );

        // Leading whitespace does not disguise a notice, and the
        // text is preserved verbatim either way.
        let padded = format!("  {text}");
        let raw = json!({"type": "user", "id": "msg_1", "time": {"created": 1}, "text": padded});
        let HistoryEntry::Entry(entry) = decode_history_entry(&session(), &raw).unwrap() else {
            panic!("expected entry")
        };
        assert!(
            matches!(&entry.content, domain::EntryContent::Synthetic { text: kept, .. }
            if kept == &padded)
        );

        let raw = json!({"type": "user", "id": "msg_1", "time": {"created": 1}, "text": "hello"});
        let HistoryEntry::Entry(entry) = decode_history_entry(&session(), &raw).unwrap() else {
            panic!("expected entry")
        };
        assert!(
            matches!(&entry.content, domain::EntryContent::User { text, .. } if text == "hello")
        );

        // No word boundary after the tag name: lookalike prose.
        let raw = json!({"type": "user", "id": "msg_1", "time": {"created": 1}, "text": "<background-resultfoo>prose</background-resultfoo>"});
        let HistoryEntry::Entry(entry) = decode_history_entry(&session(), &raw).unwrap() else {
            panic!("expected entry")
        };
        assert!(
            matches!(&entry.content, domain::EntryContent::User { text, .. }
                if text == "<background-resultfoo>prose</background-resultfoo>")
        );

        // A notice carrying attachments stays User so the data is
        // not silently dropped (synthetic entries cannot carry it).
        let raw = json!({"type": "user", "id": "msg_1", "time": {"created": 1}, "text": text, "files": [{"uri": "file:///x"}]});
        let HistoryEntry::Entry(entry) = decode_history_entry(&session(), &raw).unwrap() else {
            panic!("expected entry")
        };
        assert!(
            matches!(&entry.content, domain::EntryContent::User { text: kept, attachments }
                if kept == text && attachments.len() == 1)
        );
    }

    #[test]
    fn other_capabilities_and_malformed_known_events_are_distinct() {
        let server = ServerId::new();
        let known: protocol_v2::EventEnvelope = serde_json::from_value(
            json!({"id":"evt_1", "type":"session.idle", "data":{"sessionID":"ses_test"}}),
        )
        .unwrap();
        assert!(translate_event(server, &known).unwrap().is_empty());
        let malformed: protocol_v2::EventEnvelope = serde_json::from_value(
            json!({"id":"evt_1", "type":"session.text.delta", "data":{"delta":"x"}}),
        )
        .unwrap();
        assert!(translate_event(server, &malformed).is_err());
        let unknown: protocol_v2::EventEnvelope = serde_json::from_value(
            json!({"id":"evt_1", "type":"session.future", "data":{"detail":"retained"}}),
        )
        .unwrap();
        let result = translate_event(server, &unknown).unwrap();
        assert_eq!(result.len(), 1);
        assert!(
            matches!(result[0].change(), domain::ConversationChange::Diagnostic(detail) if detail.excerpt().contains("retained"))
        );
    }
}

#[cfg(test)]
mod audit_regressions {
    use super::*;
    use serde_json::json;

    fn output_deltas(events: &[domain::ConversationEvent]) -> Vec<String> {
        events
            .iter()
            .filter_map(|event| match event.change() {
                domain::ConversationChange::ToolOutputDelta { delta, .. } => Some(delta.clone()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn progress_output_is_sent_as_the_new_suffix_of_typed_output() {
        // The bash-run-finish replay shape: a started call, its cumulative
        // progress output, then a success that carries no metadata.
        let server = ServerId::new();
        let mut tracking = ToolTracking::default();
        let mut translate = |id: &str, kind: &str, data: Value| {
            let envelope: protocol_v2::EventEnvelope =
                serde_json::from_value(json!({"id": id, "type": kind, "data": data})).unwrap();
            let decoded = envelope.decode().unwrap();
            translate_decoded_event(server, &envelope, &decoded, &mut tracking).unwrap()
        };
        translate(
            "evt_bash_1",
            "session.tool.input.started",
            json!({"sessionID": "ses_replay", "assistantMessageID": "msg_asst_bash", "id": "call_bash_1", "name": "bash"}),
        );
        let first = translate(
            "evt_bash_5",
            "session.tool.progress",
            json!({"sessionID": "ses_replay", "assistantMessageID": "msg_asst_bash", "id": "call_bash_1",
                   "metadata": {"output": "running 3 tests\ntest parser ... ok\n"}}),
        );
        assert_eq!(
            output_deltas(&first),
            vec!["running 3 tests\ntest parser ... ok\n".to_owned()]
        );

        let grown = translate(
            "evt_bash_5b",
            "session.tool.progress",
            json!({"sessionID": "ses_replay", "assistantMessageID": "msg_asst_bash", "id": "call_bash_1",
                   "metadata": {"output": "running 3 tests\ntest parser ... ok\ntest lexer ... ok\n"}}),
        );
        assert_eq!(
            output_deltas(&grown),
            vec!["test lexer ... ok\n".to_owned()]
        );

        let repeated = translate(
            "evt_bash_5c",
            "session.tool.progress",
            json!({"sessionID": "ses_replay", "assistantMessageID": "msg_asst_bash", "id": "call_bash_1",
                   "metadata": {"output": "running 3 tests\ntest parser ... ok\ntest lexer ... ok\n"}}),
        );
        assert!(output_deltas(&repeated).is_empty());

        let rewritten = translate(
            "evt_bash_5d",
            "session.tool.progress",
            json!({"sessionID": "ses_replay", "assistantMessageID": "msg_asst_bash", "id": "call_bash_1",
                   "metadata": {"output": "a different snapshot"}}),
        );
        assert!(output_deltas(&rewritten).is_empty());
        assert!(rewritten.iter().any(|event| matches!(
            event.change(),
            domain::ConversationChange::Diagnostic(detail) if detail.kind() == "tool-output"
        )));

        let settle = translate(
            "evt_bash_6",
            "session.tool.success",
            json!({"sessionID": "ses_replay", "assistantMessageID": "msg_asst_bash", "id": "call_bash_1",
                   "content": [{"type": "text", "text": "test result: ok. 3 passed; 0 failed"}], "executed": true}),
        );
        assert!(output_deltas(&settle).is_empty());
        assert!(matches!(
            settle.last().map(|event| event.change()),
            Some(domain::ConversationChange::ToolSucceeded { .. })
        ));
    }

    #[test]
    fn non_execute_settle_metadata_rides_progress_before_the_settle() {
        let server = ServerId::new();
        let mut tracking = ToolTracking::default();
        let mut translate = |id: &str, kind: &str, data: Value| {
            let envelope: protocol_v2::EventEnvelope =
                serde_json::from_value(json!({"id": id, "type": kind, "data": data})).unwrap();
            let decoded = envelope.decode().unwrap();
            translate_decoded_event(server, &envelope, &decoded, &mut tracking).unwrap()
        };
        translate(
            "evt_started",
            "session.tool.input.started",
            json!({"sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_bash", "name": "bash"}),
        );
        let events = translate(
            "evt_success",
            "session.tool.success",
            json!({
                "sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_bash",
                "content": [{"type": "text", "text": "done"}], "executed": true,
                "metadata": {"exit": 3, "diff": "patch text"}
            }),
        );
        assert_eq!(
            events.len(),
            2,
            "progress then settle, no children for bash"
        );
        assert!(matches!(
            events[0].change(),
            domain::ConversationChange::ToolProgress { metadata, .. }
                if matches!(metadata, domain::DataValue::Object(fields) if fields.get("exit") == Some(&domain::DataValue::Signed(3)))
        ));
        assert!(matches!(
            events[1].change(),
            domain::ConversationChange::ToolSucceeded { .. }
        ));
    }

    #[test]
    fn delegate_launch_reads_the_child_session_and_background_status() {
        let running = json!({"status": "running", "sessionID": "ses_child"});
        assert_eq!(
            delegate_launch(domain::ToolKind::Delegate, &running),
            Some(domain::DelegateLaunch {
                child_session: Some("ses_child".to_owned()),
                background: true,
            })
        );
        let finished = json!({"status": "completed", "sessionID": "ses_child"});
        assert_eq!(
            delegate_launch(domain::ToolKind::Delegate, &finished),
            Some(domain::DelegateLaunch {
                child_session: Some("ses_child".to_owned()),
                background: false,
            })
        );
        assert_eq!(
            delegate_launch(domain::ToolKind::Read, &running),
            None,
            "only delegate calls carry launch facts"
        );
    }

    #[test]
    fn tool_kind_maps_mcp_resource_tools() {
        assert!(matches!(
            tool_kind("read_mcp_resource"),
            domain::ToolKind::Read
        ));
        assert!(matches!(
            tool_kind("list_mcp_resources"),
            domain::ToolKind::Search
        ));
    }
}

/// Maps an OpenCode tool name to its typed kind. OpenCode's names are its own
/// vocabulary, so this table is the only place they are interpreted.
fn tool_kind(name: &str) -> domain::ToolKind {
    match name.to_ascii_lowercase().as_str() {
        "read_mcp_resource" => domain::ToolKind::Read,
        "list_mcp_resources" => domain::ToolKind::Search,
        // Legacy names older opencode versions emitted; kept so stored sessions keep their kind.
        "read" | "view" => domain::ToolKind::Read,
        "list" | "ls" | "glob" | "grep" | "search" | "codesearch" => domain::ToolKind::Search,
        "edit" | "patch" | "apply_patch" | "multiedit" | "replace" => domain::ToolKind::Edit,
        "write" => domain::ToolKind::Write,
        "bash" | "shell" => domain::ToolKind::Shell,
        "execute" => domain::ToolKind::Code,
        "webfetch" | "websearch" | "fetch" => domain::ToolKind::Web,
        "task" | "agent" | "agent_result" | "agent_send" | "agent_status" | "agent_stop"
        | "agent_integrate" | "subagent" => domain::ToolKind::Delegate,
        "todowrite" | "todoread" => domain::ToolKind::Todo,
        _ => domain::ToolKind::Other,
    }
}

#[cfg(test)]
mod committed_part_identity_tests {
    use super::*;
    use serde_json::json;

    fn session() -> SessionKey {
        SessionKey::new(ServerId::new(), SessionId::try_new("ses_test").unwrap())
    }

    #[test]
    fn committed_part_ids_match_the_streamed_identity_of_the_same_part() {
        let raw = json!({"type":"assistant", "id":"msg_1", "time":{"created":1.0}, "content":[{"type":"reasoning","text":"think"},{"type":"text","text":"answer"}], "finish":"stop"});
        let HistoryEntry::Entry(entry) = decode_history_entry(&session(), &raw).unwrap() else {
            panic!("expected entry")
        };
        let domain::EntryContent::Assistant(assistant) = &entry.content else {
            panic!("expected assistant")
        };
        let committed: Vec<&str> = assistant
            .part_ids
            .iter()
            .map(domain::PartId::as_str)
            .collect();
        assert_eq!(committed, ["msg_1/reasoning/0", "msg_1/text/0"]);

        let streamed: protocol_v2::EventEnvelope = serde_json::from_value(json!({"id":"evt_1","type":"session.text.delta","data":{"sessionID":"ses_test","assistantMessageID":"msg_1","ordinal":0,"delta":"a"}})).unwrap();
        let mut events = translate_event(ServerId::new(), &streamed).unwrap();
        let event = events.pop().unwrap();
        let domain::ConversationChange::TextDelta { target, .. } = event.change() else {
            panic!("expected a text delta")
        };
        assert_eq!(target.part().as_str(), committed[1]);
    }
}
