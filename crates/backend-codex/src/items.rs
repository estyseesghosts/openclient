//! Translation of thread items into canonical entries.
//!
//! History and live completion both go through [`item_record`], so replaying a
//! finished stream and reading it back produce equal entries.
//!
//! Codex item identifiers repeat across turns. The item identity is qualified
//! by its turn, and the message identity spells both, so neither collides.

use std::collections::BTreeMap;

use harness_api::AssistantContent;
use harness_api::CompactionContent;
use harness_api::CompactionReason;
use harness_api::CompactionStatus;
use harness_api::ContentError;
use harness_api::ContentPart;
use harness_api::ConversationEntry;
use harness_api::ConversationTime;
use harness_api::DataValue;
use harness_api::Diagnostic;
use harness_api::EntryContent;
use harness_api::FileDiff;
use harness_api::FileStatus;
use harness_api::FinishReason;
use harness_api::HistoryRecord;
use harness_api::ItemId;
use harness_api::MessageId;
use harness_api::PartId;
use harness_api::ToolCall;
use harness_api::ToolContent;
use harness_api::ToolKind;
use harness_api::ToolState;
use harness_api::TurnId;
use harness_api::TurnOutcome;
use identity::SessionKey;
use serde_json::Value;

use crate::wire::ChangeKind;
use crate::wire::FileChange;
use crate::wire::Item;
use crate::wire::ItemHeader;
use crate::wire::Turn;
use crate::wire::TurnStatus;
use crate::wire::UserContent;

/// Retained bytes of one command's output or one file's patch.
const MAX_BODY_BYTES: usize = 256 * 1024;

/// The identities of one item within one turn.
#[derive(Clone)]
pub(crate) struct Place {
    pub item: ItemId,
    pub message: MessageId,
}

/// Qualifies a native item identifier by its turn.
pub(crate) fn place(session: &SessionKey, turn: &str, item: &str) -> Option<Place> {
    let turn_id = TurnId::try_new(session.clone(), turn).ok()?;
    Some(Place {
        item: ItemId::try_new(session.clone(), Some(turn_id), item).ok()?,
        message: MessageId::try_new(session.clone(), format!("{turn}:{item}")).ok()?,
    })
}

/// A row this build does not represent. Only its type is kept, never its body.
fn diagnostic(kind: &str) -> HistoryRecord {
    let kind: String = kind.chars().take(64).collect();
    match Diagnostic::new("codex.item".into(), kind, false) {
        Ok(diagnostic) => HistoryRecord::Diagnostic(diagnostic),
        Err(_) => unreachable!("a 64 character excerpt is within the limit"),
    }
}

pub(crate) fn bounded(mut text: String) -> String {
    if text.len() <= MAX_BODY_BYTES {
        return text;
    }
    let mut end = MAX_BODY_BYTES;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    text.push_str("\n[truncated by Sandcat]");
    text
}

fn data(value: Value) -> DataValue {
    match value {
        Value::Null => DataValue::Null,
        Value::Bool(value) => DataValue::Boolean(value),
        Value::Number(value) => value
            .as_i64()
            .map(DataValue::Signed)
            .or_else(|| value.as_u64().map(DataValue::Unsigned))
            .unwrap_or_else(|| DataValue::Float(value.as_f64().unwrap_or(0.0))),
        Value::String(value) => DataValue::Text(bounded(value)),
        Value::Array(values) => DataValue::Sequence(values.into_iter().map(data).collect()),
        Value::Object(values) => DataValue::Object(
            values
                .into_iter()
                .map(|(key, value)| (key, data(value)))
                .collect(),
        ),
    }
}

fn object<const N: usize>(members: [(&str, DataValue); N]) -> DataValue {
    DataValue::Object(
        members
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect(),
    )
}

fn content_error(message: impl Into<String>) -> ContentError {
    ContentError {
        kind: "codex".into(),
        message: message.into(),
        status: None,
        response_body: None,
        retry_after_ms: None,
    }
}

/// Builds a tool state from a native status. A declined action is an error
/// with that reason, never a success.
fn tool_state(
    status: &str,
    input: DataValue,
    content: Vec<ToolContent>,
    metadata: DataValue,
    failure: Option<String>,
) -> ToolState {
    match status {
        "inProgress" => ToolState::Running {
            input,
            metadata,
            output: None,
        },
        "completed" => ToolState::Completed {
            output: None,
            input,
            content,
            metadata,
        },
        "failed" | "declined" => ToolState::Error {
            output: None,
            input,
            error: content_error(failure.unwrap_or_else(|| status.to_owned())),
            content,
            metadata,
        },
        _ => ToolState::Unknown(None),
    }
}

fn tool(
    id: String,
    name: String,
    kind: ToolKind,
    state: ToolState,
    time: ConversationTime,
) -> ContentPart {
    ContentPart::Tool(Box::new(ToolCall {
        delegate: None,
        input_target: harness_api::ToolInputTarget::from_state(&state),
        title: None,
        summary: None,
        kind,
        id,
        name,
        executed: false,
        state,
        time,
        children: Vec::new(),
        changes: Vec::new(),
    }))
}

/// Names committed parts by the ids their live path uses. An agent message or
/// plan is one part named by its item. A reasoning item's parts are its summary
/// sections, named by item and section index, which is the `summaryIndex` on
/// the live delta. Other parts take their position in the item. Empty when any
/// identity cannot be formed, so the store derives one instead.
fn committed_part_ids(native: &str, parts: &[ContentPart]) -> Vec<PartId> {
    let ids: Option<Vec<PartId>> = parts
        .iter()
        .enumerate()
        .map(|(index, part)| {
            let id = match part {
                ContentPart::Text(_) => native.to_owned(),
                ContentPart::Reasoning { .. } => format!("{native}/summary/{index}"),
                ContentPart::Tool(_) | ContentPart::Unknown(_) => format!("{native}/part/{index}"),
            };
            PartId::try_new(id).ok()
        })
        .collect();
    ids.unwrap_or_default()
}

fn assistant(native: &str, parts: Vec<ContentPart>, finish: Option<FinishReason>) -> EntryContent {
    EntryContent::Assistant(Box::new(AssistantContent {
        part_ids: committed_part_ids(native, &parts),
        agent: None,
        model: None,
        parts,
        finish,
        raw_finish: None,
        error: None,
        cost: None,
        usage: None,
    }))
}

/// Codex sends bare file text for added and deleted files and a unified patch
/// for changed ones.
fn patch(change: &FileChange) -> String {
    let sign = match change.kind {
        ChangeKind::Add => '+',
        ChangeKind::Delete => '-',
        ChangeKind::Update | ChangeKind::Unknown => return bounded(change.diff.clone()),
    };
    let mut patch = String::new();
    for line in bounded(change.diff.clone()).lines() {
        patch.push(sign);
        patch.push_str(line);
        patch.push('\n');
    }
    patch
}

/// One file change as a neutral diff row.
///
/// The patch is Codex's own text, made whole for added and deleted files; the
/// counts are read off it. A change kind this build does not interpret keeps
/// [`FileStatus::Unknown`], never a guessed `Modified`.
pub(crate) fn file_diff(change: &FileChange) -> FileDiff {
    let patch = patch(change);
    let (additions, deletions) = match change.kind {
        ChangeKind::Add => (patch.lines().count() as u64, 0),
        ChangeKind::Delete => (0, patch.lines().count() as u64),
        ChangeKind::Update | ChangeKind::Unknown => {
            let mut additions = 0;
            let mut deletions = 0;
            for line in patch.lines() {
                if line.starts_with("+++") || line.starts_with("---") {
                    continue;
                }
                if line.starts_with('+') {
                    additions += 1;
                } else if line.starts_with('-') {
                    deletions += 1;
                }
            }
            (additions, deletions)
        }
    };
    FileDiff {
        file: change.path.clone(),
        patch,
        additions,
        deletions,
        status: match change.kind {
            ChangeKind::Add => FileStatus::Added,
            ChangeKind::Delete => FileStatus::Deleted,
            ChangeKind::Update => FileStatus::Modified,
            ChangeKind::Unknown => FileStatus::Unknown,
        },
        more: false,
    }
}

fn user_text(content: Vec<UserContent>) -> (String, Vec<DataValue>) {
    let mut text = String::new();
    let mut attachments = Vec::new();
    for part in content {
        match part {
            UserContent::Text { text: more } => text.push_str(&more),
            UserContent::Mention { name } | UserContent::Skill { name } => {
                attachments.push(object([("name", DataValue::Text(name))]));
            }
            UserContent::Other => {
                attachments.push(object([("name", DataValue::Text("attachment".into()))]));
            }
        }
    }
    (text, attachments)
}

/// Translates one item. `None` means it has nothing to show yet, such as a
/// message before its first text.
pub(crate) fn item_record(session: &SessionKey, turn: &str, raw: Value) -> Option<HistoryRecord> {
    let Ok(header) = serde_json::from_value::<ItemHeader>(raw.clone()) else {
        return Some(diagnostic("undecodable"));
    };
    let Ok(item) = serde_json::from_value::<Item>(raw) else {
        return Some(diagnostic(&header.kind));
    };
    let time = ConversationTime {
        created: header.started_at_ms,
        completed: header.completed_at_ms,
        ..ConversationTime::default()
    };
    let mut native = header.id;
    let content = match item {
        Item::UserMessage { client_id, content } => {
            // Sandcat names its own prompts, so an admitted prompt can be
            // found again in the transcript.
            if let Some(client_id) = client_id.filter(|id| !id.is_empty()) {
                native = client_id;
            }
            let (text, attachments) = user_text(content);
            EntryContent::User { text, attachments }
        }
        Item::AgentMessage { text, phase } => {
            if text.is_empty() {
                return None;
            }
            let finish = (phase.as_deref() == Some("final_answer")).then_some(FinishReason::Stop);
            assistant(&native, vec![ContentPart::Text(text)], finish)
        }
        Item::Plan { text } => {
            if text.is_empty() {
                return None;
            }
            assistant(&native, vec![ContentPart::Text(text)], None)
        }
        Item::Reasoning { summary, content } => {
            let source = if summary.is_empty() { content } else { summary };
            if source.iter().all(String::is_empty) {
                return None;
            }
            let parts = source
                .into_iter()
                .map(|text| ContentPart::Reasoning {
                    text,
                    created: None,
                    completed: None,
                })
                .collect();
            assistant(&native, parts, None)
        }
        Item::CommandExecution {
            command,
            cwd,
            status,
            aggregated_output,
            exit_code,
        } => {
            let input = object([
                ("command", DataValue::Text(command)),
                ("cwd", cwd.map_or(DataValue::Null, DataValue::Text)),
            ]);
            let output = aggregated_output
                .into_iter()
                .map(|output| ToolContent::Text(bounded(output)))
                .collect();
            let metadata = object([("exit", exit_code.map_or(DataValue::Null, DataValue::Signed))]);
            let failure = exit_code.map(|code| format!("{status} with exit code {code}"));
            let state = tool_state(&status, input, output, metadata, failure);
            assistant(
                &native,
                vec![tool(
                    native.clone(),
                    "shell".into(),
                    ToolKind::Shell,
                    state,
                    time,
                )],
                None,
            )
        }
        Item::FileChange { changes, status } => {
            let parts = changes
                .into_iter()
                .enumerate()
                .map(|(index, change)| {
                    let path = DataValue::Text(change.path.clone());
                    let diff = DataValue::Text(patch(&change));
                    let state = tool_state(
                        &status,
                        object([("path", path)]),
                        Vec::new(),
                        object([("diff", diff)]),
                        None,
                    );
                    tool(
                        format!("{native}:{index}"),
                        "apply_patch".into(),
                        ToolKind::Edit,
                        state,
                        time,
                    )
                })
                .collect();
            assistant(&native, parts, None)
        }
        Item::McpToolCall {
            server,
            tool: name,
            status,
            arguments,
            result,
            error,
        } => {
            let output = result
                .into_iter()
                .map(|result| ToolContent::Text(bounded(result.to_string())))
                .collect();
            let state = tool_state(
                &status,
                data(arguments),
                output,
                DataValue::Null,
                error.map(|error| error.message),
            );
            let name = format!("{server}_{name}");
            assistant(
                &native,
                vec![tool(native.clone(), name, ToolKind::Other, state, time)],
                None,
            )
        }
        Item::DynamicToolCall {
            tool: name,
            status,
            arguments,
        } => {
            let state = tool_state(&status, data(arguments), Vec::new(), DataValue::Null, None);
            assistant(
                &native,
                vec![tool(native.clone(), name, ToolKind::Other, state, time)],
                None,
            )
        }
        Item::WebSearch { query } => {
            let state = ToolState::Completed {
                output: None,
                input: object([("query", DataValue::Text(query))]),
                content: Vec::new(),
                metadata: DataValue::Null,
            };
            assistant(
                &native,
                vec![tool(
                    native.clone(),
                    "websearch".into(),
                    ToolKind::Web,
                    state,
                    time,
                )],
                None,
            )
        }
        Item::ContextCompaction {} => EntryContent::Compaction(Box::new(CompactionContent {
            status: if time.completed.is_some() {
                CompactionStatus::Completed
            } else {
                CompactionStatus::Running
            },
            reason: CompactionReason::Unknown,
            summary: None,
            error: None,
            cost: None,
            usage: None,
            tokens_before: None,
            tokens_after: None,
            restored: harness_api::CompactionRestored::default(),
            interrupted: false,
            extra: BTreeMap::new(),
        })),
        Item::Unknown => return Some(diagnostic(&header.kind)),
    };
    Some(match entry(session, turn, &native, time, content) {
        Some(entry) => HistoryRecord::Entry(Box::new(entry)),
        None => diagnostic(&header.kind),
    })
}

fn entry(
    session: &SessionKey,
    turn: &str,
    native: &str,
    time: ConversationTime,
    content: EntryContent,
) -> Option<ConversationEntry> {
    let place = place(session, turn, native)?;
    ConversationEntry::new(place.item, Some(place.message), time, content).ok()
}

/// The boundary closing a finished turn, which response grouping relies on.
pub(crate) fn turn_end(session: &SessionKey, turn: &Turn) -> Option<ConversationEntry> {
    let outcome = match turn.status {
        TurnStatus::Completed => TurnOutcome::Succeeded,
        TurnStatus::Failed => TurnOutcome::Failed,
        TurnStatus::Interrupted => TurnOutcome::Interrupted,
        TurnStatus::InProgress | TurnStatus::Unknown => return None,
    };
    let time = ConversationTime {
        created: turn.completed_at.map(|seconds| seconds as f64 * 1000.0),
        ..ConversationTime::default()
    };
    let error = turn
        .error
        .as_ref()
        .map(|error| content_error(error.message.clone()));
    entry(
        session,
        &turn.id,
        "turn-end",
        time,
        EntryContent::Idle { outcome, error },
    )
}

/// What one stored turn reports beyond its transcript rows.
pub(crate) struct TurnReport {
    /// File changes of the turn, merged per path.
    pub files: Vec<FileDiff>,
    /// Whether the turn has an end, so an empty report means no changes
    /// rather than no report yet.
    pub complete: bool,
}

/// Aggregates a stored turn's file changes and whether it is complete.
pub(crate) fn turn_report(turn: &Turn) -> TurnReport {
    let mut files = Vec::new();
    for raw in &turn.items {
        if raw.get("type").and_then(Value::as_str) != Some("fileChange") {
            continue;
        }
        let Some(changes) = raw.get("changes").and_then(Value::as_array) else {
            continue;
        };
        for change in changes {
            if let Ok(change) = serde_json::from_value::<FileChange>(change.clone()) {
                crate::turn_diffs::merge(&mut files, &[file_diff(&change)]);
            }
        }
    }
    TurnReport {
        files,
        complete: !matches!(turn.status, TurnStatus::InProgress | TurnStatus::Unknown),
    }
}

/// One turn's records, oldest first.
pub(crate) fn turn_records(session: &SessionKey, mut turn: Turn) -> Vec<HistoryRecord> {
    let items = std::mem::take(&mut turn.items);
    let mut records: Vec<_> = items
        .into_iter()
        .filter_map(|item| item_record(session, &turn.id, item))
        .collect();
    records.extend(turn_end(session, &turn).map(|end| HistoryRecord::Entry(Box::new(end))));
    records
}

#[cfg(test)]
mod tests {
    use super::*;
    use identity::ServerId;
    use identity::SessionId;
    use serde_json::json;

    fn session() -> SessionKey {
        SessionKey::new(ServerId::new(), SessionId::try_new("thread").unwrap())
    }

    fn content(raw: Value) -> Option<HistoryRecord> {
        item_record(&session(), "turn", raw)
    }

    #[test]
    fn committed_part_ids_are_the_live_ids_of_the_same_parts() {
        let session = session();
        let message = item_record(
            &session,
            "t1",
            json!({"type": "agentMessage", "id": "msg1", "text": "a"}),
        );
        let reasoning = item_record(
            &session,
            "t1",
            json!({"type": "reasoning", "id": "rs4", "summary": ["a", "b"]}),
        );
        let (Some(HistoryRecord::Entry(message)), Some(HistoryRecord::Entry(reasoning))) =
            (message, reasoning)
        else {
            panic!("expected entries");
        };
        let ids = |entry: &ConversationEntry| -> Vec<String> {
            let EntryContent::Assistant(content) = &entry.content else {
                panic!("expected assistant content")
            };
            content
                .part_ids
                .iter()
                .map(|id| id.as_str().to_owned())
                .collect()
        };
        assert_eq!(ids(&message), ["msg1"]);
        assert_eq!(ids(&reasoning), ["rs4/summary/0", "rs4/summary/1"]);
    }

    #[test]
    fn repeated_provider_ids_stay_apart_across_turns() {
        let session = session();
        let raw = json!({"type": "agentMessage", "id": "msg1", "text": "a"});
        let one = item_record(&session, "t1", raw.clone());
        let two = item_record(&session, "t2", raw);
        let (Some(HistoryRecord::Entry(one)), Some(HistoryRecord::Entry(two))) = (one, two) else {
            panic!("expected entries");
        };
        assert_ne!(one.item(), two.item());
        assert_ne!(one.message(), two.message());
    }

    #[test]
    fn empty_messages_make_no_bubble_and_unknown_types_keep_no_body() {
        assert!(content(json!({"type": "agentMessage", "id": "a", "text": ""})).is_none());
        assert!(content(json!({"type": "reasoning", "id": "r"})).is_none());
        let unknown = content(json!({"type": "future", "id": "f", "secret": "private"}));
        let Some(HistoryRecord::Diagnostic(diagnostic)) = unknown else {
            panic!("expected a diagnostic");
        };
        assert_eq!(diagnostic.excerpt(), "future");
    }

    #[test]
    fn a_declined_command_is_not_a_success() {
        let record = content(json!({"type": "commandExecution", "id": "c",
            "command": "x", "status": "declined"}));
        let Some(HistoryRecord::Entry(entry)) = record else {
            panic!("expected an entry");
        };
        let EntryContent::Assistant(assistant) = &entry.content else {
            panic!("expected assistant content");
        };
        assert!(matches!(&assistant.parts[0],
            ContentPart::Tool(tool) if matches!(tool.state, ToolState::Error { .. })));
    }

    #[test]
    fn a_file_change_item_decodes() {
        let record = content(
            json!({"type": "fileChange", "id": "x", "status": "completed",
            "changes": [{ "path": "a", "kind": { "type": "update" },
                "diff": "@@ -1 +1 @@\n-a\n+b\n" }]}),
        );
        assert!(
            matches!(record, Some(HistoryRecord::Entry(_))),
            "{record:?}"
        );
    }

    #[test]
    fn added_files_become_patches() {
        let change = FileChange {
            path: "a".into(),
            diff: "one\ntwo\n".into(),
            kind: ChangeKind::Add,
        };
        assert_eq!(patch(&change), "+one\n+two\n");
        let diff = file_diff(&change);
        assert_eq!(diff.additions, 2);
        assert_eq!(diff.deletions, 0);
        assert_eq!(diff.status, FileStatus::Added);
    }
}
