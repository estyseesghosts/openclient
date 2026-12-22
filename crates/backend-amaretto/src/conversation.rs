//! Translation of committed Amaretto events into canonical entries.
//!
//! Batch projection (history) folds a whole event slice at once: a
//! tool call enters its assistant entry from the IR block, tool
//! results settle it, and nested script calls are carried as
//! children of their parent (execute) call, keyed by the synthetic id
//! `{parent_call_id}/{script_id}/{call_id}` (docs 01). The first
//! script result wins, a started call whose parent ends settles as a
//! synthetic failure, and a result without a started call synthesises
//! its row from the result alone. Compaction ranges suppress the
//! events they replace.
//!
//! The live translator is stateful instead: it only sees one event at
//! a time, so it remembers which assistant message owns each tool id
//! and reports an error (meaning re-read history) when that context
//! is missing, for example after attaching mid-turn.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;

use amaretto_proto::client::ViewFrame;
use amaretto_proto::events::AssistantMessagePayload;
use amaretto_proto::events::CheckpointPayload;
use amaretto_proto::events::CompactionFailedPayload;
use amaretto_proto::events::CompactionPayload;
use amaretto_proto::events::ConfigChangedPayload;
use amaretto_proto::events::Event;
use amaretto_proto::events::IrBlock;
use amaretto_proto::events::McpServerStatePayload;
use amaretto_proto::events::NoticePayload;
use amaretto_proto::events::PlanProposedPayload;
use amaretto_proto::events::ResourceEndedPayload;
use amaretto_proto::events::ResourceStartedPayload;
use amaretto_proto::events::RewindPayload;
use amaretto_proto::events::ScriptCallResultPayload;
use amaretto_proto::events::ScriptCallStartedPayload;
use amaretto_proto::events::SkillInvokedPayload;
use amaretto_proto::events::SysCoreExitedPayload;
use amaretto_proto::events::ToolResultPayload;
use amaretto_proto::events::ToolStartedPayload;
use amaretto_proto::events::TurnEndedPayload;
use amaretto_proto::events::TurnNotePayload;
use amaretto_proto::events::TurnStartedPayload;
use amaretto_proto::events::UndoPayload;
use amaretto_proto::events::UserMessagePayload;
use amaretto_proto::live::LiveFrame;
use harness_api::AssistantContent;
use harness_api::CommandOutputKind;
use harness_api::CompactionContent;
use harness_api::CompactionReason;
use harness_api::CompactionStatus;
use harness_api::ContentError;
use harness_api::ContentPart;
use harness_api::ContentUpdate;
use harness_api::ContentUpdateError;
use harness_api::ConversationChange;
use harness_api::ConversationEntry;
use harness_api::ConversationEvent;
use harness_api::ConversationTime;
use harness_api::DataValue;
use harness_api::Diagnostic;
use harness_api::EntryContent;
use harness_api::FinishReason;
use harness_api::HistoryRecord;
use harness_api::ItemId;
use harness_api::McpStatus;
use harness_api::MessageId;
use harness_api::NativeEventId;
use harness_api::NoticeSeverity;
use harness_api::ObservedModel;
use harness_api::ServerChange;
use harness_api::ServerEvent;
use harness_api::SessionStatus;
use harness_api::SystemMarker;
use harness_api::TextKind;
use harness_api::ToolCall;
use harness_api::ToolContent;
use harness_api::ToolKind;
use harness_api::ToolState;
use harness_api::ToolTarget;
use harness_api::TurnOutcome;
use harness_api::Usage;
use harness_api::{PartId, PartTarget};
use identity::SessionId;
use identity::SessionKey;
use serde_json::Value;

use crate::transport::is_known_event_kind;

/// Builds a ServerEvent through its validating constructor; a
/// session mismatch (an adapter bug, never trusted wire data alone)
/// degrades to the bare change with no content, so the supervisor
/// re-reads instead of applying mismatched content.
fn checked_server_event(
    created: Option<f64>,
    change: harness_api::ServerChange,
    content: Option<harness_api::ContentUpdate>,
) -> harness_api::ServerEvent {
    match harness_api::ServerEvent::new(created, change.clone(), content) {
        Ok(event) => event,
        Err(_) => harness_api::ServerEvent::new(created, change, None)
            .expect("a content-less event cannot mismatch"),
    }
}

/// The message slot of one event whose native message id cannot be used.
/// It is derived from the event seq, so two such events never share a slot.
fn event_message_id(event: &Event) -> identity::MessageId {
    identity::MessageId::try_new(format!("event-{}", event.seq))
        .expect("an event-seq message id is valid")
}

/// The native message id of an assistant message when it is present but
/// names no valid message. An absent id is not invalid; it keeps the
/// event-derived identity it has always had.
fn invalid_message_id<'a>(
    session: &SessionKey,
    payload: &'a AssistantMessagePayload,
) -> Option<&'a str> {
    payload
        .message_id
        .as_deref()
        .filter(|native| assistant_ids(session, native).is_none())
}

/// Builds a ContentUpdate through its validating constructor; a
/// session mismatch degrades the event to a translation error, which
/// the supervisor answers with a history re-read (OC-13#13).
fn checked_content_update(
    session: identity::SessionId,
    message: identity::MessageId,
    streamed: bool,
    event: Result<Option<harness_api::ConversationEvent>, harness_api::ContentUpdateError>,
) -> harness_api::ContentUpdate {
    let delivery = if streamed {
        harness_api::PartDelivery::Streamed
    } else {
        harness_api::PartDelivery::Complete
    };
    match harness_api::ContentUpdate::new(session.clone(), message.clone(), delivery, event) {
        Ok(update) => update,
        Err(_) => harness_api::ContentUpdate::new(
            session,
            message,
            delivery,
            Err(harness_api::ContentUpdateError::new(
                "translated content belonged to another session",
            )),
        )
        .expect("an error event cannot mismatch"),
    }
}

/// One projected record plus the seq of the event that produced it.
/// Paging keys on the seq because most events produce zero or one
/// record and tool results only settle an earlier record.
#[derive(Clone, Debug)]
pub(crate) struct DecodedRecord {
    /// Seq of the producing event.
    pub seq: i64,
    /// The canonical record.
    pub record: HistoryRecord,
}

/// Message used when a parent ends with a nested call still open.
/// This mirrors the synthetic result Amaretto's own core logs on
/// interrupt, so the adapter and the core agree.
const INTERRUPTED_SCRIPT_MESSAGE: &str = "Interrupted before this call completed.";

/// Most script-internal calls one parent may carry. Real scripts stay
/// far below this; the cap bounds the live list that is re-emitted
/// wholesale on every script-call event (and the batch entry built
/// from it), so a hostile or buggy daemon cannot make either grow
/// without bound. Calls past it are dropped with one diagnostic.
const MAX_SCRIPT_CHILDREN_PER_PARENT: usize = 64;

/// Parses an RFC 3339 timestamp to milliseconds since the Unix epoch.
///
/// Accepts the daemon's `YYYY-MM-DDTHH:MM:SS.mmmZ` spelling and an
/// explicit numeric offset. Anything else is `None`, never a guess.
pub(crate) fn parse_ts_ms(text: &str) -> Option<f64> {
    let bytes = text.as_bytes();
    if bytes.len() < 19 {
        return None;
    }
    let number =
        |start: usize, len: usize| -> Option<i64> { text.get(start..start + len)?.parse().ok() };
    let year = number(0, 4)?;
    if bytes.get(4) != Some(&b'-') || bytes.get(7) != Some(&b'-') {
        return None;
    }
    let month = number(5, 2)?;
    let day = number(8, 2)?;
    if !matches!(bytes.get(10), Some(b'T') | Some(b' ')) {
        return None;
    }
    let hour = number(11, 2)?;
    let minute = number(14, 2)?;
    let second = number(17, 2)?;
    if bytes.get(13) != Some(&b':') || bytes.get(16) != Some(&b':') {
        return None;
    }
    let mut rest = text.get(19..)?;
    let mut millis: i64 = 0;
    if let Some(frac) = rest.strip_prefix('.') {
        let digits: String = frac.chars().take_while(char::is_ascii_digit).collect();
        if digits.is_empty() {
            return None;
        }
        let mut padded = digits.clone();
        while padded.len() < 3 {
            padded.push('0');
        }
        millis = padded[..3].parse().ok()?;
        rest = &frac[digits.len()..];
    }
    let offset_ms: i64 = if rest == "Z" || rest.is_empty() {
        0
    } else {
        let off = rest.strip_prefix('+').or_else(|| rest.strip_prefix('-'))?;
        let sign: i64 = if rest.starts_with('-') { -1 } else { 1 };
        let (oh, om) = off.split_once(':')?;
        let oh: i64 = oh.parse().ok()?;
        let om: i64 = om.parse().ok()?;
        if oh < 0 || om < 0 || oh > 23 || om > 59 {
            return None;
        }
        sign.checked_mul(
            oh.checked_mul(3_600_000)?
                .checked_add(om.checked_mul(60_000)?)?,
        )?
    };
    if !(1..=12).contains(&month) || hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days_in_month: i64 = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    if day < 1 || day > days_in_month {
        return None;
    }
    // Days from civil (Howard Hinnant's algorithm), epoch 1970-01-01.
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let total = days
        .checked_mul(86_400_000)?
        .checked_add(hour.checked_mul(3_600_000)?)?
        .checked_add(minute.checked_mul(60_000)?)?
        .checked_add(second.checked_mul(1_000)?)?
        .checked_add(millis)?
        .checked_sub(offset_ms)?;
    Some(total as f64)
}

/// The resource kinds amaretto documents on `resource-started` and
/// `resource-ended` (docs/00-INIT.md, `proc`, `child`, `worktree`).
const DOCUMENTED_RESOURCE_KINDS: [&str; 3] = ["proc", "child", "worktree"];

/// The diagnostic for a live resource whose kind is not one amaretto
/// documents. The change still carries the resource; this records that the
/// kind had no interpretation, so it is not dropped without a trace. A
/// documented kind yields nothing.
fn undocumented_resource_kind_diagnostic(session: SessionId, kind: &str) -> Option<ServerEvent> {
    if DOCUMENTED_RESOURCE_KINDS.contains(&kind) {
        return None;
    }
    Some(checked_server_event(
        None,
        ServerChange::SessionDiagnostic {
            session,
            diagnostic: diagnostic("resource-kind", kind),
        },
        None,
    ))
}

/// The duplicate-call report for a streamed or committed tool call id that an
/// earlier message in the same session already held.
fn duplicate_tool_call(call_id: &str, earlier: &str) -> ConversationChange {
    ConversationChange::Diagnostic(diagnostic(
        "duplicate-tool-call-id",
        &format!("{call_id} also in message {earlier}"),
    ))
}

fn diagnostic(kind: &str, raw: &str) -> Diagnostic {
    fn limit(text: &str) -> (&str, bool) {
        if text.len() <= Diagnostic::MAX_FIELD_BYTES {
            return (text, false);
        }
        let mut end = Diagnostic::MAX_FIELD_BYTES;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        (&text[..end], true)
    }
    let (kind, kind_cut) = limit(kind);
    let (excerpt, excerpt_cut) = limit(raw);
    Diagnostic::new(kind.to_owned(), excerpt.to_owned(), kind_cut || excerpt_cut)
        .expect("diagnostic fields were bounded")
}

fn data_value(value: &Value) -> DataValue {
    match value {
        Value::Null => DataValue::Null,
        Value::Bool(value) => DataValue::Boolean(*value),
        Value::Number(value) => {
            if let Some(value) = value.as_i64() {
                DataValue::Signed(value)
            } else if let Some(value) = value.as_u64() {
                DataValue::Unsigned(value)
            } else {
                DataValue::Float(value.as_f64().unwrap_or(0.0))
            }
        }
        Value::String(value) => DataValue::Text(value.clone()),
        Value::Array(values) => DataValue::Sequence(values.iter().map(data_value).collect()),
        Value::Object(values) => DataValue::Object(
            values
                .iter()
                .map(|(key, value)| (key.clone(), data_value(value)))
                .collect(),
        ),
    }
}

/// The canonical tool name for an Amaretto catalogue name.
fn canonical_name(original: &str) -> String {
    match original {
        "read_file" => "read".to_owned(),
        "write_file" => "write".to_owned(),
        "edit_file" => "edit".to_owned(),
        other => other.to_owned(),
    }
}

/// Maps an Amaretto tool's catalogue name to its typed kind. Runs on the native
/// name, before [`canonical_name`] renames the file tools.
fn tool_kind(original: &str) -> ToolKind {
    match original.to_ascii_lowercase().as_str() {
        "read_file" | "read_tool_result" => ToolKind::Read,
        "write_file" => ToolKind::Write,
        "edit_file" => ToolKind::Edit,
        "glob" | "grep" | "mcp_search" => ToolKind::Search,
        "shell" | "shell_output" => ToolKind::Shell,
        "execute" | "repl_start" | "repl_send" | "repl_read" | "repl_stop" => ToolKind::Code,
        "webfetch" => ToolKind::Web,
        "agent" | "agent_result" | "agent_send" | "agent_status" | "agent_stop"
        | "agent_integrate" => ToolKind::Delegate,
        _ => ToolKind::Other,
    }
}

/// Canonical input for a top-level call: Amaretto's `old_string` and
/// `new_string` become projection's `oldString` and `newString`.
fn canonical_input(value: &Value) -> DataValue {
    match value {
        Value::Object(values) => DataValue::Object(
            values
                .iter()
                .map(|(key, value)| {
                    let key = match key.as_str() {
                        "old_string" => "oldString".to_owned(),
                        "new_string" => "newString".to_owned(),
                        other => other.to_owned(),
                    };
                    (key, data_value(value))
                })
                .collect(),
        ),
        other => data_value(other),
    }
}

fn object_data(pairs: Vec<(&str, DataValue)>) -> DataValue {
    DataValue::Object(
        pairs
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect::<BTreeMap<_, _>>(),
    )
}

/// Synthesises the minimal input a nested or started call can carry. The
/// started summary is the call's subject (path, pattern or command by tool).
///
/// Deficiency B3: amaretto sends no typed input for nested calls. A started
/// call names its subject; for a result or an older session it is recovered
/// from display text here. Edit diffs never come through
/// this path; a result's `ui.diff` settles as typed `changes`. Remove this
/// once nested calls carry typed input.
fn synthesized_input(canonical: &str, summary: &str) -> DataValue {
    if canonical == "edit" {
        if summary.is_empty() {
            return DataValue::Object(BTreeMap::new());
        }
        // A result summary reads "edited <rel> (+n -m)"; a started
        // summary is the path itself. Both give the path honestly.
        let path = summary
            .strip_prefix("edited ")
            .map_or(summary, |rest| rest.split(" (").next().unwrap_or(rest));
        return object_data(vec![("path", DataValue::Text(path.to_owned()))]);
    }
    let key = match canonical {
        "read" | "write" | "edit" => "path",
        "glob" | "grep" => "pattern",
        "shell" => "command",
        "webfetch" => "url",
        _ => return DataValue::Object(BTreeMap::new()),
    };
    if summary.is_empty() {
        return DataValue::Object(BTreeMap::new());
    }
    object_data(vec![(key, DataValue::Text(summary.to_owned()))])
}

/// The input of a started nested call: its typed subject and description, or
/// the subject read from its summary for a session logged before those fields.
fn started_input(payload: &ScriptCallStartedPayload) -> DataValue {
    let ui = &payload.ui;
    let subject = ui.subject.as_deref().unwrap_or(&ui.summary);
    let mut input = synthesized_input(&canonical_name(&payload.name), subject);
    if let (DataValue::Object(fields), Some(description)) = (&mut input, &ui.description) {
        fields.insert(
            "description".to_owned(),
            DataValue::Text(description.clone()),
        );
    }
    input
}

fn entry(
    session: &SessionKey,
    native: &str,
    event: &Event,
    content: EntryContent,
) -> ConversationEntry {
    let (item, message) = assistant_ids(session, native).unwrap_or_else(|| {
        assistant_ids(session, &format!("event-{}", event.seq))
            .expect("fallback native id is valid")
    });
    ConversationEntry::new(
        item,
        Some(message),
        ConversationTime {
            created: parse_ts_ms(&event.ts),
            ..ConversationTime::default()
        },
        content,
    )
    .expect("message and item share a session")
}

fn usage(value: &amaretto_proto::events::Usage) -> Usage {
    // Wire totals are signed; a negative means unknown, never a
    // negative usage figure. Clamp the same way status_detail
    // filters its figures.
    fn tokens(value: i64) -> f64 {
        u64::try_from(value).unwrap_or(0) as f64
    }
    Usage {
        input: tokens(value.input_tokens),
        output: tokens(value.output_tokens),
        reasoning: 0.0,
        cache_read: tokens(value.cache_read_input_tokens),
        cache_write: tokens(value.cache_creation_input_tokens),
    }
}

fn finish_reason(reason: &str) -> FinishReason {
    match reason {
        "end_turn" | "stop" => FinishReason::Stop,
        "tool_use" => FinishReason::ToolCalls,
        "max_tokens" | "length" => FinishReason::Length,
        "error" => FinishReason::Error,
        "content_filter" => FinishReason::ContentFilter,
        _ => FinishReason::Other,
    }
}

fn tool_metadata(original_name: &str, pairs: Vec<(&str, DataValue)>) -> DataValue {
    let mut map: BTreeMap<String, DataValue> = BTreeMap::new();
    map.insert(
        "amaretto_name".to_owned(),
        DataValue::Text(original_name.to_owned()),
    );
    for (key, value) in pairs {
        map.insert(key.to_owned(), value);
    }
    DataValue::Object(map)
}

fn merge_metadata(base: &DataValue, pairs: Vec<(&str, DataValue)>) -> DataValue {
    let mut map = match base {
        DataValue::Object(values) => values.clone(),
        _ => BTreeMap::new(),
    };
    for (key, value) in pairs {
        map.insert(key.to_owned(), value);
    }
    DataValue::Object(map)
}

fn tool_part(
    native_id: String,
    original_name: &str,
    input: DataValue,
    metadata: DataValue,
) -> ContentPart {
    ContentPart::Tool(Box::new(ToolCall {
        delegate: None,
        input_target: harness_api::ToolInputTarget::from_input(&input),
        title: None,
        summary: None,
        kind: tool_kind(original_name),
        id: native_id,
        name: canonical_name(original_name),
        executed: false,
        state: ToolState::Running {
            input,
            metadata,
            output: None,
        },
        time: ConversationTime::default(),
        children: Vec::new(),
        changes: Vec::new(),
    }))
}

/// Names each committed block by the identity its live path uses: the block's
/// position in the committed content, which the stream carries as its
/// `block_index` (Z1). Empty when an identity cannot be formed, so the store
/// derives one instead of getting a partial list.
fn committed_block_ids(message: &MessageId, count: usize) -> Vec<PartId> {
    let ids: Option<Vec<PartId>> = (0..count)
        .map(|index| {
            u32::try_from(index)
                .ok()
                .and_then(|index| block_part(message, index).ok())
        })
        .collect();
    ids.unwrap_or_default()
}

fn assistant_entry(
    session: &SessionKey,
    event: &Event,
    payload: &AssistantMessagePayload,
) -> ConversationEntry {
    let parts: Vec<ContentPart> = payload
        .content
        .iter()
        .map(|block| match block {
            IrBlock::Text { text } => ContentPart::Text(text.clone()),
            IrBlock::Reasoning { text, .. } => ContentPart::Reasoning {
                text: text.clone(),
                created: None,
                completed: None,
            },
            IrBlock::ToolCall {
                id,
                name,
                input,
                input_raw,
            } => {
                let state = match input_raw {
                    Some(raw) => ToolState::Streaming { input: raw.clone() },
                    None => ToolState::Running {
                        output: None,
                        input: canonical_input(input),
                        metadata: tool_metadata(name, Vec::new()),
                    },
                };
                ContentPart::Tool(Box::new(ToolCall {
                    delegate: None,
                    input_target: harness_api::ToolInputTarget::from_state(&state),
                    title: None,
                    summary: None,
                    kind: tool_kind(name),
                    id: id.clone(),
                    name: canonical_name(name),
                    executed: false,
                    state,
                    time: ConversationTime::default(),
                    children: Vec::new(),
                    changes: Vec::new(),
                }))
            }
            IrBlock::Image { .. } | IrBlock::Document { .. } | IrBlock::Audio { .. } => {
                let raw = serde_json::to_string(block).unwrap_or_default();
                ContentPart::Unknown(Some(diagnostic("ir-block", &raw)))
            }
        })
        .collect();
    let native = payload
        .message_id
        .clone()
        .filter(|id| MessageId::try_new(session.clone(), id.clone()).is_ok())
        .unwrap_or_else(|| format!("assistant-{}", event.seq));
    let part_ids = MessageId::try_new(session.clone(), native.clone())
        .ok()
        .map(|message| committed_block_ids(&message, parts.len()))
        .unwrap_or_default();
    entry(
        session,
        &native,
        event,
        EntryContent::Assistant(Box::new(AssistantContent {
            part_ids,
            agent: None,
            model: Some(ObservedModel {
                provider: payload.provider.clone(),
                model: payload.model.clone(),
                variant: None,
            }),
            parts,
            finish: Some(finish_reason(&payload.stop_reason)),
            raw_finish: Some(payload.stop_reason.clone()),
            error: None,
            cost: None,
            usage: Some(usage(&payload.usage)),
        })),
    )
}

fn tool_input_of(tool: &ToolCall) -> DataValue {
    match &tool.state {
        ToolState::Streaming { input } => streamed_input(input),
        ToolState::Running { input, .. }
        | ToolState::Completed { input, .. }
        | ToolState::Error { input, .. } => input.clone(),
        ToolState::Unknown(_) => DataValue::Null,
    }
}

/// The input a streamed call carries once it settles. The raw argument text
/// is JSON; keeping it as text leaves the call without its named fields (the
/// delegate's `description`, for one), so an object parses into typed input.
/// Text that is not a JSON object stays text.
fn streamed_input(raw: &str) -> DataValue {
    match serde_json::from_str::<Value>(raw) {
        Ok(value @ Value::Object(_)) => canonical_input(&value),
        _ => DataValue::Text(raw.to_owned()),
    }
}

fn tool_metadata_of(tool: &ToolCall) -> DataValue {
    match &tool.state {
        ToolState::Running { metadata, .. }
        | ToolState::Completed { metadata, .. }
        | ToolState::Error { metadata, .. } => metadata.clone(),
        ToolState::Streaming { .. } | ToolState::Unknown(_) => {
            tool_metadata(&tool.name, Vec::new())
        }
    }
}

/// Settles every still-open child in place as a synthetic failure
/// (the batch projector's `settle_open_scripts` behaviour), returning
/// whether anything changed.
fn settle_open_children(children: &mut [ToolCall]) -> bool {
    let mut changed = false;
    for child in children {
        if matches!(
            child.state,
            ToolState::Running { .. } | ToolState::Streaming { .. }
        ) {
            let metadata = merge_metadata(
                &tool_metadata_of(child),
                vec![
                    ("synthetic", DataValue::Boolean(true)),
                    (
                        "origin",
                        DataValue::Text("started-without-result".to_owned()),
                    ),
                ],
            );
            settle_tool(child, true, INTERRUPTED_SCRIPT_MESSAGE, metadata);
            changed = true;
        }
    }
    changed
}

/// The diagnostic event for a script call dropped past the
/// per-parent cap, matching batch's `script-children-overflow`.
fn script_overflow_event(
    session: &SessionKey,
    event: &Event,
    created: Option<f64>,
    message: &MessageId,
    synthetic: &str,
) -> ServerEvent {
    checked_server_event(
        created,
        ServerChange::Other,
        Some(LiveTranslator::content_update(
            session,
            event,
            &message.clone(),
            ConversationChange::Diagnostic(diagnostic("script-children-overflow", synthetic)),
        )),
    )
}

/// The running child a script-call-started event opens: the same
/// shape the batch projector builds from `tool_part`, marked
/// executed because the live `"started"` fact is what the old
/// top-level `ToolCalled` carried.
fn script_started_child(payload: &ScriptCallStartedPayload, synthetic: &str) -> ToolCall {
    let metadata = tool_metadata(
        &payload.name,
        vec![
            (
                "parent_call_id",
                DataValue::Text(payload.parent_call_id.clone()),
            ),
            ("script_id", DataValue::Text(payload.script_id.clone())),
            ("origin", DataValue::Text("script-call".to_owned())),
        ],
    );
    ToolCall {
        delegate: None,
        input_target: harness_api::ToolInputTarget::from_input(&started_input(payload)),
        title: Some(payload.ui.title.clone()).filter(|value| !value.is_empty()),
        summary: None,
        kind: tool_kind(&payload.name),
        id: synthetic.to_owned(),
        name: canonical_name(&payload.name),
        executed: true,
        state: ToolState::Running {
            output: None,
            input: started_input(payload),
            metadata,
        },
        time: ConversationTime::default(),
        children: Vec::new(),
        changes: Vec::new(),
    }
}

/// Settles the matching child in a live parent's accumulated list,
/// synthesising it from the result alone (marked
/// `result-without-started`, as in batch) when no started call
/// opened it.
fn settle_script_child(
    children: &mut Vec<ToolCall>,
    synthetic: &str,
    payload: &ScriptCallResultPayload,
) -> bool {
    let synthesized = synthesized_input(&canonical_name(&payload.name), &payload.ui.summary);
    if let Some(child) = children.iter_mut().find(|child| child.id == synthetic) {
        apply_script_result(child, payload, synthesized);
        return true;
    }
    if children.len() >= MAX_SCRIPT_CHILDREN_PER_PARENT {
        // Past the cap the call is dropped, as in batch; the caller
        // emits the overflow diagnostic for it.
        return false;
    }
    let metadata = tool_metadata(
        &payload.name,
        script_result_metadata(payload)
            .into_iter()
            .chain([(
                "origin",
                DataValue::Text("result-without-started".to_owned()),
            )])
            .collect::<Vec<_>>(),
    );
    let mut child = ToolCall {
        delegate: None,
        input_target: harness_api::ToolInputTarget::from_input(&synthesized),
        title: None,
        summary: None,
        kind: tool_kind(&payload.name),
        id: synthetic.to_owned(),
        name: canonical_name(&payload.name),
        executed: false,
        state: ToolState::Running {
            output: None,
            input: synthesized.clone(),
            metadata,
        },
        time: ConversationTime::default(),
        children: Vec::new(),
        changes: Vec::new(),
    };
    apply_script_result(&mut child, payload, synthesized);
    children.push(child);
    true
}

/// Settles one running script-internal call in place from its result
/// payload: the edit-diff repair into old/new input (so projection's
/// `edit_diff` still produces the diff), the merged result metadata,
/// then the terminal state. `synthesized` is the input synthesised
/// from the result alone, used only when the started call carried no
/// usable input of its own.
fn apply_script_result(
    child: &mut ToolCall,
    payload: &ScriptCallResultPayload,
    synthesized: DataValue,
) {
    let message = if payload.is_error {
        if !payload.content.is_empty() {
            payload.content.clone()
        } else if !payload.ui.summary.is_empty() {
            payload.ui.summary.clone()
        } else {
            "tool failed".to_owned()
        }
    } else {
        payload.content.clone()
    };
    // The typed diff is the change report; the input is never rebuilt from it.
    child.changes = payload
        .ui
        .diff
        .iter()
        .map(|file| {
            crate::operations::file_diff(file, crate::operations::DiffCompleteness::Complete)
        })
        .collect();
    // A summary-only input may be filled from the result when the start
    // gave none (B3 fallback, see `synthesized_input`).
    let replacement = match tool_input_of(child) {
        DataValue::Object(ref map) if map.is_empty() => Some(synthesized),
        _ => None,
    };
    if let (Some(replacement), ToolState::Running { input: slot, .. }) =
        (replacement, &mut child.state)
    {
        *slot = replacement;
    }
    let metadata = merge_metadata(&tool_metadata_of(child), script_result_metadata(payload));
    child.summary = Some(payload.ui.summary.clone()).filter(|value| !value.is_empty());
    settle_tool(child, payload.is_error, &message, metadata);
}

fn settle_tool(tool: &mut ToolCall, is_error: bool, content_text: &str, metadata: DataValue) {
    let input = tool_input_of(tool);
    tool.executed = true;
    let content = if content_text.is_empty() {
        Vec::new()
    } else {
        vec![ToolContent::Text(content_text.to_owned())]
    };
    tool.state = if is_error {
        let message = if content_text.is_empty() {
            "tool failed".to_owned()
        } else {
            content_text.to_owned()
        };
        ToolState::Error {
            output: None,
            input,
            error: ContentError {
                kind: "tool_error".to_owned(),
                message,
                status: None,
                response_body: None,
                retry_after_ms: None,
            },
            content,
            metadata,
        }
    } else {
        ToolState::Completed {
            output: None,
            input,
            content,
            metadata,
        }
    };
}

/// The typed file changes a tool result reports in its structured
/// `ui.diff`, rendered to patch text by the operations mapping. A result
/// without `ui.diff` reports none. Edit input is never turned into a change.
fn result_changes(payload: &ToolResultPayload) -> Vec<harness_api::FileDiff> {
    payload
        .ui
        .diff
        .iter()
        .map(|file| {
            crate::operations::file_diff(file, crate::operations::DiffCompleteness::Complete)
        })
        .collect()
}

/// The server's one-line result summary for a settled call. The result frame
/// carries no title (the started frame does), and an empty summary means none.
fn result_summary(payload: &ToolResultPayload) -> Option<String> {
    Some(payload.ui.summary.clone()).filter(|value| !value.is_empty())
}

/// The launch facts an agent launch's result carries, typed from the result's
/// `ui` (the child session and the background flag), never from the prose.
/// `None` for every other tool, and for a launch that names no child session
/// and is not background.
fn delegate_result(payload: &ToolResultPayload) -> Option<harness_api::DelegateLaunch> {
    if tool_kind(&payload.name) != ToolKind::Delegate {
        return None;
    }
    let ui = &payload.ui;
    if ui.child_session.is_none() && !ui.background {
        return None;
    }
    Some(harness_api::DelegateLaunch {
        child_session: ui.child_session.clone(),
        background: ui.background,
    })
}

fn result_metadata(payload: &ToolResultPayload) -> DataValue {
    let mut pairs: Vec<(&str, DataValue)> = vec![
        ("synthetic", DataValue::Boolean(payload.synthetic)),
        ("duration_ms", DataValue::Signed(payload.duration_ms)),
    ];
    if let Some(blob) = &payload.blob {
        pairs.push(("blob", DataValue::Text(blob.clone())));
    }
    tool_metadata(&payload.name, pairs)
}

fn script_result_metadata(payload: &ScriptCallResultPayload) -> Vec<(&str, DataValue)> {
    vec![
        ("synthetic", DataValue::Boolean(payload.synthetic)),
        ("duration_ms", DataValue::Signed(payload.duration_ms)),
    ]
}

/// The typed result of a subagent completion note, read from the note's own
/// fields. The prose is never parsed: the child's turn-ended reason maps to
/// the outcome, and a note without one is Unknown.
fn amaretto_background(payload: &TurnNotePayload) -> harness_api::BackgroundResult {
    let outcome = match payload.outcome.as_deref() {
        Some("end_turn") => harness_api::BackgroundOutcome::Succeeded,
        // A child out of budget or stuck did not finish its task.
        Some("error" | "budget" | "stuck") => harness_api::BackgroundOutcome::Failed,
        Some("interrupted") => harness_api::BackgroundOutcome::Cancelled,
        Some("waiting") => harness_api::BackgroundOutcome::Running,
        Some(other) => harness_api::BackgroundOutcome::unknown("outcome", other),
        None => harness_api::BackgroundOutcome::unknown("outcome", ""),
    };
    harness_api::BackgroundResult {
        agent: payload.agent.clone().unwrap_or_default(),
        session: payload.sid.clone(),
        outcome,
        summary: Some(payload.text.clone()),
    }
}

fn payload_of<T>(event: &Event) -> Option<T>
where
    T: serde::de::DeserializeOwned,
{
    serde_json::from_value(event.payload.clone()).ok()
}

/// Events a compaction range suppresses, by seq.
fn suppressed_seqs(events: &[Event]) -> HashSet<i64> {
    let mut suppressed: HashSet<i64> = HashSet::new();
    for event in events {
        if event.kind != amaretto_proto::events::COMPACTION {
            continue;
        }
        let Some(payload) = payload_of::<CompactionPayload>(event) else {
            continue;
        };
        if let Some(range) = &payload.range {
            for other in events {
                if other.seq >= range.from_seq && other.seq <= range.to_seq {
                    suppressed.insert(other.seq);
                }
            }
        } else if let Some(cut) = payload.cut_seq {
            for other in events {
                if other.seq < cut && other.seq != event.seq {
                    suppressed.insert(other.seq);
                }
            }
        }
    }
    suppressed
}

fn compaction_failed_entry(
    session: &SessionKey,
    event: &Event,
    payload: &CompactionFailedPayload,
) -> ConversationEntry {
    let reason = match payload.reason.as_str() {
        "auto" => CompactionReason::Auto,
        "manual" => CompactionReason::Manual,
        _ => CompactionReason::Unknown,
    };
    entry(
        session,
        &format!("compaction-{}", event.seq),
        event,
        EntryContent::Compaction(Box::new(CompactionContent {
            status: CompactionStatus::Failed,
            reason,
            summary: None,
            error: Some(ContentError {
                kind: "compaction_failed".to_owned(),
                message: payload.detail.clone(),
                status: None,
                response_body: None,
                retry_after_ms: None,
            }),
            cost: None,
            usage: None,
            tokens_before: None,
            tokens_after: None,
            restored: harness_api::CompactionRestored::default(),
            interrupted: payload.outcome == "interrupted",
            extra: BTreeMap::new(),
        })),
    )
}

/// Batch projector over one session's committed events.
struct Projector<'a> {
    session: &'a SessionKey,
    records: Vec<DecodedRecord>,
    /// Record index of the assistant entry that holds each tool, keyed by
    /// (message native id, tool call id). Call ids are unique only within a
    /// message, so the same call id in two messages keeps two tools.
    tools: HashMap<(String, String), usize>,
    /// Synthetic script id to (record index, parent native tool id).
    /// The child hangs off the parent's `ToolCall` in that record, so
    /// the parent id travels with the index rather than being parsed
    /// back out of the synthetic id (native ids may contain `/`). The
    /// synthetic id keeps the `{parent}/{script}/{call}` shape: it
    /// only needs uniqueness inside the parent's entry, and that
    /// shape already distinguishes script and call within it.
    scripts: HashMap<String, (usize, String)>,
    /// Script ids already settled (first result wins).
    script_settled: HashSet<String>,
    /// Open script ids by parent tool call id.
    script_open_by_parent: HashMap<String, Vec<String>>,
}

impl<'a> Projector<'a> {
    /// Record index of the tool with this call id in the most recently
    /// registered message that holds it. Tool events carry only the call id,
    /// so they resolve through the latest registrant.
    fn tool_index(&self, call_id: &str) -> Option<usize> {
        self.tools
            .iter()
            .filter(|((_, call), _)| call == call_id)
            .max_by_key(|(_, index)| **index)
            .map(|(_, index)| *index)
    }

    /// The (message native id, call id) pairs of the tool parts of the
    /// assistant entry at record `index`.
    fn committed_tool_ids(&self, index: usize) -> Vec<(String, String)> {
        let Some(DecodedRecord {
            seq,
            record: HistoryRecord::Entry(entry),
        }) = self.records.get(index)
        else {
            return Vec::new();
        };
        let EntryContent::Assistant(assistant) = &entry.content else {
            return Vec::new();
        };
        let message = entry.message().map_or_else(
            || format!("event-{seq}"),
            |message| message.native().to_owned(),
        );
        assistant
            .parts
            .iter()
            .filter_map(|part| match part {
                ContentPart::Tool(tool) => Some((message.clone(), tool.id.clone())),
                _ => None,
            })
            .collect()
    }

    fn push(&mut self, seq: i64, record: HistoryRecord) -> usize {
        self.records.push(DecodedRecord { seq, record });
        self.records.len() - 1
    }

    fn diagnostic(&mut self, event: &Event, kind: &str, excerpt: &str) {
        let raw = if excerpt.is_empty() {
            serde_json::to_string(&event.payload).unwrap_or_default()
        } else {
            excerpt.to_owned()
        };
        self.push(event.seq, HistoryRecord::Diagnostic(diagnostic(kind, &raw)));
    }

    /// Runs `f` on the tool part with this native id in record `index`.
    fn with_tool(&mut self, index: usize, tool_id: &str, f: impl FnOnce(&mut ToolCall)) -> bool {
        let Some(DecodedRecord {
            record: HistoryRecord::Entry(entry),
            ..
        }) = self.records.get_mut(index)
        else {
            return false;
        };
        let EntryContent::Assistant(assistant) = &mut entry.content else {
            return false;
        };
        for part in &mut assistant.parts {
            if let ContentPart::Tool(tool) = part {
                if tool.id == tool_id {
                    f(tool);
                    return true;
                }
            }
        }
        false
    }

    /// Runs `f` on the script-internal child with this synthetic id
    /// under the parent tool part in record `index`.
    fn with_child_tool(
        &mut self,
        index: usize,
        parent_call_id: &str,
        child_id: &str,
        f: impl FnOnce(&mut ToolCall),
    ) -> bool {
        let Some(DecodedRecord {
            record: HistoryRecord::Entry(entry),
            ..
        }) = self.records.get_mut(index)
        else {
            return false;
        };
        let EntryContent::Assistant(assistant) = &mut entry.content else {
            return false;
        };
        for part in &mut assistant.parts {
            if let ContentPart::Tool(tool) = part {
                if tool.id == parent_call_id {
                    for child in &mut tool.children {
                        if child.id == child_id {
                            f(child);
                            return true;
                        }
                    }
                }
            }
        }
        false
    }

    /// How many children the parent tool part in record `index`
    /// already carries (0 when it is missing).
    fn parent_children_len(&mut self, index: usize, parent_call_id: &str) -> usize {
        let mut len = 0;
        self.with_tool(index, parent_call_id, |tool| {
            len = tool.children.len();
        });
        len
    }

    fn settle_open_scripts(&mut self, parent_call_id: &str) {
        let Some(open) = self.script_open_by_parent.remove(parent_call_id) else {
            return;
        };
        for synthetic in open {
            if self.script_settled.contains(&synthetic) {
                continue;
            }
            self.script_settled.insert(synthetic.clone());
            if let Some((index, parent)) = self.scripts.get(&synthetic).cloned() {
                self.with_child_tool(index, &parent, &synthetic, |tool| {
                    let metadata = merge_metadata(
                        &tool_metadata_of(tool),
                        vec![
                            ("synthetic", DataValue::Boolean(true)),
                            (
                                "origin",
                                DataValue::Text("started-without-result".to_owned()),
                            ),
                        ],
                    );
                    settle_tool(tool, true, INTERRUPTED_SCRIPT_MESSAGE, metadata);
                });
            }
        }
    }

    fn settle_script_result(&mut self, event: &Event, payload: &ScriptCallResultPayload) {
        let synthetic = format!(
            "{}/{}/{}",
            payload.parent_call_id, payload.script_id, payload.call_id
        );
        if self.script_settled.contains(&synthetic) {
            self.diagnostic(event, "duplicate-script-call-result", &synthetic);
            return;
        }
        let input = synthesized_input(&canonical_name(&payload.name), &payload.ui.summary);
        let message = if payload.is_error {
            if !payload.content.is_empty() {
                payload.content.clone()
            } else if !payload.ui.summary.is_empty() {
                payload.ui.summary.clone()
            } else {
                "tool failed".to_owned()
            }
        } else {
            payload.content.clone()
        };
        if let Some((index, parent)) = self.scripts.get(&synthetic).cloned() {
            self.script_settled.insert(synthetic.clone());
            let settled = self.with_child_tool(index, &parent, &synthetic, |tool| {
                apply_script_result(tool, payload, input.clone());
            });
            if !settled {
                self.script_settled.remove(&synthetic);
            }
            return;
        }
        // Result without a started call: synthesise the row from the
        // result alone, in the parent's entry when it is known.
        self.script_settled.insert(synthetic.clone());
        let Some(parent_index) = self.tool_index(&payload.parent_call_id) else {
            self.diagnostic(event, "script-call-result-without-parent", &synthetic);
            return;
        };
        let metadata = tool_metadata(
            &payload.name,
            script_result_metadata(payload)
                .into_iter()
                .chain([(
                    "origin",
                    DataValue::Text("result-without-started".to_owned()),
                )])
                .collect::<Vec<_>>(),
        );
        let mut tool = ToolCall {
            delegate: None,
            input_target: harness_api::ToolInputTarget::from_input(&input),
            title: None,
            summary: None,
            kind: tool_kind(&payload.name),
            id: synthetic.clone(),
            name: canonical_name(&payload.name),
            executed: true,
            state: ToolState::Running {
                input,
                metadata,
                output: None,
            },
            time: ConversationTime::default(),
            children: Vec::new(),
            changes: Vec::new(),
        };
        let metadata = tool_metadata_of(&tool);
        settle_tool(&mut tool, payload.is_error, &message, metadata);
        if self.parent_children_len(parent_index, &payload.parent_call_id)
            >= MAX_SCRIPT_CHILDREN_PER_PARENT
        {
            self.diagnostic(event, "script-children-overflow", &synthetic);
            return;
        }
        let appended = self.append_child_tool(parent_index, &payload.parent_call_id, tool);
        if !appended {
            self.diagnostic(event, "script-call-result-without-parent", &synthetic);
            return;
        }
        self.scripts
            .insert(synthetic, (parent_index, payload.parent_call_id.clone()));
    }

    /// Appends a script-internal call to its parent's children, in
    /// the order events arrive (seq order at this layer). Returns
    /// false when the record, the assistant entry, or the parent part
    /// is missing, or when a child with this id is already nested.
    fn append_child_tool(
        &mut self,
        index: usize,
        parent_call_id: &str,
        new_tool: ToolCall,
    ) -> bool {
        let Some(DecodedRecord {
            record: HistoryRecord::Entry(entry),
            ..
        }) = self.records.get_mut(index)
        else {
            return false;
        };
        let EntryContent::Assistant(assistant) = &mut entry.content else {
            return false;
        };
        for part in &mut assistant.parts {
            if let ContentPart::Tool(tool) = part {
                if tool.id == parent_call_id {
                    if tool.children.iter().any(|child| child.id == new_tool.id) {
                        return false;
                    }
                    tool.children.push(new_tool);
                    return true;
                }
            }
        }
        false
    }

    fn project(&mut self, event: &Event) {
        match event.kind.as_str() {
            amaretto_proto::events::USER_MESSAGE => {
                let Some(payload) = payload_of::<UserMessagePayload>(event) else {
                    self.diagnostic(event, "user-message", "");
                    return;
                };
                let mut text = String::new();
                let mut attachments = Vec::new();
                for block in &payload.content {
                    match block {
                        IrBlock::Text { text: part } => {
                            if !text.is_empty() {
                                text.push('\n');
                            }
                            text.push_str(part);
                        }
                        other => {
                            if let Ok(value) = serde_json::to_value(other) {
                                attachments.push(data_value(&value));
                            }
                        }
                    }
                }
                let entry = entry(
                    self.session,
                    &format!("user-{}", event.seq),
                    event,
                    EntryContent::User { text, attachments },
                );
                self.push(event.seq, HistoryRecord::Entry(Box::new(entry)));
            }
            amaretto_proto::events::ASSISTANT_MESSAGE => {
                let Some(payload) = payload_of::<AssistantMessagePayload>(event) else {
                    self.diagnostic(event, "assistant-message", "");
                    return;
                };
                if let Some(native) = invalid_message_id(self.session, &payload) {
                    self.diagnostic(event, "invalid-native-id", native);
                    return;
                }
                let entry = assistant_entry(self.session, event, &payload);
                let index = self.push(event.seq, HistoryRecord::Entry(Box::new(entry)));
                for (message, call_id) in self.committed_tool_ids(index) {
                    let shadows = self
                        .tools
                        .keys()
                        .any(|(owner, call)| call == &call_id && owner != &message);
                    self.tools.insert((message, call_id.clone()), index);
                    if shadows {
                        self.diagnostic(event, "duplicate-tool-call-id", &call_id);
                    }
                }
            }
            amaretto_proto::events::TOOL_STARTED => {
                let Some(payload) = payload_of::<ToolStartedPayload>(event) else {
                    self.diagnostic(event, "tool-started", "");
                    return;
                };
                let Some(index) = self.tool_index(&payload.tool_call_id) else {
                    self.diagnostic(event, "tool-started", &payload.tool_call_id);
                    return;
                };
                self.with_tool(index, &payload.tool_call_id, |tool| {
                    tool.name = canonical_name(&payload.name);
                    tool.executed = true;
                    // The started frame is the only carrier of the server's title.
                    tool.title = Some(payload.ui.title.clone()).filter(|value| !value.is_empty());
                });
            }
            amaretto_proto::events::TOOL_RESULT => {
                let Some(payload) = payload_of::<ToolResultPayload>(event) else {
                    self.diagnostic(event, "tool-result", "");
                    return;
                };
                self.settle_open_scripts(&payload.tool_call_id);
                let Some(index) = self.tool_index(&payload.tool_call_id) else {
                    self.diagnostic(event, "tool-result", &payload.tool_call_id);
                    return;
                };
                let text = payload.content.text();
                let metadata = result_metadata(&payload);
                let changes = result_changes(&payload);
                let summary = result_summary(&payload);
                self.with_tool(index, &payload.tool_call_id, |tool| {
                    settle_tool(tool, payload.is_error, &text, metadata);
                    tool.delegate = delegate_result(&payload);
                    // The result is authoritative for the change report: a
                    // result without `ui.diff` settles with no changes.
                    tool.changes = changes;
                    tool.summary = summary;
                });
            }
            amaretto_proto::events::SCRIPT_CALL_STARTED => {
                let Some(payload) = payload_of::<ScriptCallStartedPayload>(event) else {
                    self.diagnostic(event, "script-call-started", "");
                    return;
                };
                let synthetic = format!(
                    "{}/{}/{}",
                    payload.parent_call_id, payload.script_id, payload.call_id
                );
                if self.scripts.contains_key(&synthetic) {
                    self.diagnostic(event, "duplicate-script-call-started", &synthetic);
                    return;
                }
                let Some(parent_index) = self.tool_index(&payload.parent_call_id) else {
                    self.diagnostic(event, "script-call-started", &synthetic);
                    return;
                };
                if self.parent_children_len(parent_index, &payload.parent_call_id)
                    >= MAX_SCRIPT_CHILDREN_PER_PARENT
                {
                    self.diagnostic(event, "script-children-overflow", &synthetic);
                    return;
                }
                let input = started_input(&payload);
                let metadata = tool_metadata(
                    &payload.name,
                    vec![
                        (
                            "parent_call_id",
                            DataValue::Text(payload.parent_call_id.clone()),
                        ),
                        ("script_id", DataValue::Text(payload.script_id.clone())),
                        ("origin", DataValue::Text("script-call".to_owned())),
                    ],
                );
                let part = tool_part(synthetic.clone(), &payload.name, input, metadata);
                let ContentPart::Tool(mut tool) = part else {
                    return;
                };
                tool.title = Some(payload.ui.title.clone()).filter(|value| !value.is_empty());
                if self.append_child_tool(parent_index, &payload.parent_call_id, *tool) {
                    self.scripts.insert(
                        synthetic.clone(),
                        (parent_index, payload.parent_call_id.clone()),
                    );
                    self.script_open_by_parent
                        .entry(payload.parent_call_id.clone())
                        .or_default()
                        .push(synthetic);
                } else {
                    self.diagnostic(event, "duplicate-script-call-started", &synthetic);
                }
            }
            amaretto_proto::events::SCRIPT_CALL_RESULT => {
                let Some(payload) = payload_of::<ScriptCallResultPayload>(event) else {
                    self.diagnostic(event, "script-call-result", "");
                    return;
                };
                self.settle_script_result(event, &payload);
            }
            amaretto_proto::events::TURN_ENDED => {
                let parents: Vec<String> = self.script_open_by_parent.keys().cloned().collect();
                for parent in parents {
                    self.settle_open_scripts(&parent);
                }
                let Some(payload) = payload_of::<TurnEndedPayload>(event) else {
                    self.diagnostic(event, "turn-ended", "");
                    return;
                };
                let outcome = match payload.reason.as_str() {
                    "end_turn" => TurnOutcome::Succeeded,
                    "interrupted" => TurnOutcome::Interrupted,
                    "error" => TurnOutcome::Failed,
                    _ => TurnOutcome::Unknown,
                };
                let error = payload.detail.clone().map(|message| ContentError {
                    kind: "turn_ended".to_owned(),
                    message,
                    status: None,
                    response_body: None,
                    retry_after_ms: None,
                });
                let entry = entry(
                    self.session,
                    &format!("turn-ended-{}", event.seq),
                    event,
                    EntryContent::Idle { outcome, error },
                );
                self.push(event.seq, HistoryRecord::Entry(Box::new(entry)));
            }
            amaretto_proto::events::TURN_NOTE => {
                // Turn notes are system messages from the harness to
                // the agent, not user prose. A subagent completion
                // note (a background agent finished; read its answer
                // with agent_result) is retained as a synthetic
                // entry so renderers can mark it as harness input;
                // other notes (instructions, context, permission
                // changes) stay out of the transcript. A malformed
                // note is still worth flagging.
                match payload_of::<TurnNotePayload>(event) {
                    Some(payload) if payload.source == "subagent" => {
                        let entry = entry(
                            self.session,
                            &format!("turn-note-{}", event.seq),
                            event,
                            EntryContent::Synthetic {
                                background: Some(amaretto_background(&payload)),
                                text: payload.text,
                                description: Some(
                                    harness_api::BACKGROUND_RESULT_DESCRIPTION.to_owned(),
                                ),
                            },
                        );
                        self.push(event.seq, HistoryRecord::Entry(Box::new(entry)));
                    }
                    Some(_) => {}
                    None => self.diagnostic(event, "turn-note", ""),
                }
            }
            amaretto_proto::events::NOTICE => {
                let Some(payload) = payload_of::<NoticePayload>(event) else {
                    self.diagnostic(event, "notice", "");
                    return;
                };
                let entry = entry(
                    self.session,
                    &format!("notice-{}", event.seq),
                    event,
                    EntryContent::System {
                        text: payload.text,
                        level: Some(match payload.level {
                            amaretto_proto::events::NoticeLevel::Info => NoticeSeverity::Info,
                            amaretto_proto::events::NoticeLevel::Warn => NoticeSeverity::Warning,
                            amaretto_proto::events::NoticeLevel::Error => NoticeSeverity::Error,
                        }),
                        marker: None,
                    },
                );
                self.push(event.seq, HistoryRecord::Entry(Box::new(entry)));
            }
            amaretto_proto::events::CONFIG_CHANGED => {
                let Some(payload) = payload_of::<ConfigChangedPayload>(event) else {
                    self.diagnostic(event, "config-changed", "");
                    return;
                };
                // One event can name both a model and an agent
                // switch; both rows are emitted, never either/or.
                let named_model = payload.model.is_some();
                if named_model {
                    let entry = entry(
                        self.session,
                        &format!("config-{}", event.seq),
                        event,
                        EntryContent::ModelSelected,
                    );
                    self.push(event.seq, HistoryRecord::Entry(Box::new(entry)));
                }
                if let Some(agent) = payload.agent {
                    let native = if named_model {
                        format!("config-{}-agent", event.seq)
                    } else {
                        format!("config-{}", event.seq)
                    };
                    let entry = entry(
                        self.session,
                        &native,
                        event,
                        EntryContent::AgentSelected {
                            agent,
                            previous: None,
                        },
                    );
                    self.push(event.seq, HistoryRecord::Entry(Box::new(entry)));
                }
            }
            amaretto_proto::events::SKILL_INVOKED => {
                let Some(payload) = payload_of::<SkillInvokedPayload>(event) else {
                    self.diagnostic(event, "skill-invoked", "");
                    return;
                };
                let entry = entry(
                    self.session,
                    &format!("skill-{}", event.seq),
                    event,
                    EntryContent::Skill {
                        id: payload.name.clone(),
                        name: payload.name,
                        text: payload.source,
                    },
                );
                self.push(event.seq, HistoryRecord::Entry(Box::new(entry)));
            }
            amaretto_proto::events::COMPACTION => {
                let Some(payload) = payload_of::<CompactionPayload>(event) else {
                    self.diagnostic(event, "compaction", "");
                    return;
                };
                let mut extra: BTreeMap<String, DataValue> = BTreeMap::new();
                extra.insert(
                    "tokens_before_est".to_owned(),
                    DataValue::Signed(payload.tokens_before_est),
                );
                if let Some(mode) = &payload.mode {
                    extra.insert("mode".to_owned(), DataValue::Text(mode.clone()));
                }
                if let Some(focus) = &payload.focus {
                    extra.insert("focus".to_owned(), DataValue::Text(focus.clone()));
                }
                if !payload.rehydration.is_empty() {
                    let text = payload
                        .rehydration
                        .iter()
                        .map(|item| format!("{}: {}", item.title, item.text))
                        .collect::<Vec<_>>()
                        .join("\n\n");
                    extra.insert("rehydration".to_owned(), DataValue::Text(text));
                }
                let files = payload
                    .rehydration
                    .iter()
                    .filter(|item| matches!(item.kind.as_str(), "file" | "file_ref"))
                    .count();
                let skills = payload
                    .rehydration
                    .iter()
                    .filter(|item| item.kind == "skill")
                    .count();
                let entry = entry(
                    self.session,
                    &format!("compaction-{}", event.seq),
                    event,
                    EntryContent::Compaction(Box::new(CompactionContent {
                        status: CompactionStatus::Completed,
                        reason: CompactionReason::Unknown,
                        summary: Some(payload.summary),
                        error: None,
                        cost: None,
                        usage: Some(usage(&payload.usage)),
                        tokens_before: u64::try_from(payload.tokens_before_est).ok(),
                        tokens_after: payload
                            .tokens_after_est
                            .and_then(|tokens| u64::try_from(tokens).ok()),
                        restored: harness_api::CompactionRestored {
                            files: u32::try_from(files).unwrap_or(u32::MAX),
                            skills: u32::try_from(skills).unwrap_or(u32::MAX),
                        },
                        interrupted: false,
                        extra,
                    })),
                );
                self.push(event.seq, HistoryRecord::Entry(Box::new(entry)));
            }
            amaretto_proto::events::COMPACTION_FAILED => {
                let Some(payload) = payload_of::<CompactionFailedPayload>(event) else {
                    self.diagnostic(event, "compaction-failed", "");
                    return;
                };
                let entry = compaction_failed_entry(self.session, event, &payload);
                self.push(event.seq, HistoryRecord::Entry(Box::new(entry)));
            }
            amaretto_proto::events::UNDO => {
                let Some(payload) = payload_of::<UndoPayload>(event) else {
                    self.diagnostic(event, "undo", "");
                    return;
                };
                let text = if payload.redo {
                    format!("Redid files to checkpoint {}", payload.to_checkpoint)
                } else {
                    format!("Restored files to checkpoint {}", payload.to_checkpoint)
                };
                let entry = entry(
                    self.session,
                    &format!("undo-{}", event.seq),
                    event,
                    EntryContent::System {
                        text,
                        level: None,
                        marker: Some(if payload.redo {
                            SystemMarker::Redo
                        } else {
                            SystemMarker::Undo
                        }),
                    },
                );
                self.push(event.seq, HistoryRecord::Entry(Box::new(entry)));
            }
            amaretto_proto::events::REWIND => {
                let Some(payload) = payload_of::<RewindPayload>(event) else {
                    self.diagnostic(event, "rewind", "");
                    return;
                };
                let text = match &payload.new_sid {
                    Some(new_sid) => format!(
                        "Rewound to turn {} (forked session {new_sid})",
                        payload.to_turn_id
                    ),
                    None => format!("Rewound to turn {}", payload.to_turn_id),
                };
                let entry = entry(
                    self.session,
                    &format!("rewind-{}", event.seq),
                    event,
                    EntryContent::System {
                        text,
                        level: None,
                        marker: Some(SystemMarker::Rewind),
                    },
                );
                self.push(event.seq, HistoryRecord::Entry(Box::new(entry)));
            }
            amaretto_proto::events::PLAN_PROPOSED => {
                let Some(payload) = payload_of::<PlanProposedPayload>(event) else {
                    self.diagnostic(event, "plan-proposed", "");
                    return;
                };
                let entry = entry(
                    self.session,
                    &format!("plan-proposed-{}", event.seq),
                    event,
                    EntryContent::System {
                        text: payload.text,
                        level: None,
                        marker: Some(SystemMarker::PlanProposed),
                    },
                );
                self.push(event.seq, HistoryRecord::Entry(Box::new(entry)));
            }
            amaretto_proto::events::SYS_CORE_EXITED => {
                let Some(payload) = payload_of::<SysCoreExitedPayload>(event) else {
                    self.diagnostic(event, "sys.core-exited", "");
                    return;
                };
                let text = match (payload.exit_code, payload.signal) {
                    (Some(code), _) => format!("Core process exited (code {code})"),
                    (None, Some(signal)) => format!("Core process exited (signal {signal})"),
                    (None, None) => "Core process exited".to_owned(),
                };
                let entry = entry(
                    self.session,
                    &format!("core-exited-{}", event.seq),
                    event,
                    EntryContent::System {
                        text,
                        level: None,
                        marker: Some(SystemMarker::CoreExited),
                    },
                );
                self.push(event.seq, HistoryRecord::Entry(Box::new(entry)));
            }
            amaretto_proto::events::CHECKPOINT => {
                // A checkpoint is snapshot bookkeeping, not a
                // transcript moment: availability rides the
                // session status detail and the checkpoint list,
                // and the live translator reports each taken
                // checkpoint as CheckpointTaken. Only a malformed
                // payload is worth a diagnostic here.
                if payload_of::<CheckpointPayload>(event).is_none() {
                    self.diagnostic(event, "checkpoint", "");
                }
            }
            amaretto_proto::events::TURN_STARTED
            | amaretto_proto::events::APPROVAL_REQUESTED
            | amaretto_proto::events::APPROVAL_RESOLVED
            | amaretto_proto::events::QUESTION_ASKED
            | amaretto_proto::events::QUESTION_ANSWERED
            | amaretto_proto::events::WAIT_RESOLVED
            | amaretto_proto::events::RESOURCE_STARTED
            | amaretto_proto::events::RESOURCE_ENDED
            | amaretto_proto::events::MCP_SERVER_STATE
            | amaretto_proto::events::PLAN_RESOLVED
            | amaretto_proto::events::SYS_CORE_STARTED
            | amaretto_proto::events::SYS_FORKED => {
                // Lifecycle facts with no entry shape in this
                // contract, carried live where they mean anything:
                // resource and MCP state changes, a plan resolution
                // (no neutral slot: the proposal already reached the
                // client, and its resolution is the prompt outcome,
                // not a new transcript fact). Approvals and
                // questions also arrive live as prompts.
            }
            other if is_known_event_kind(other) => {
                // A known extension (plugin.*) or another known kind
                // with no entry shape is not a decode failure.
            }
            other => {
                self.diagnostic(event, other, "");
            }
        }
    }
}

/// Projects committed events (any order) into records in seq order.
pub(crate) fn decode_events(session: &SessionKey, events: &[Event]) -> Vec<DecodedRecord> {
    let mut sorted: Vec<&Event> = events.iter().collect();
    sorted.sort_by_key(|event| event.seq);
    let suppressed = suppressed_seqs(events);
    let mut projector = Projector {
        session,
        records: Vec::new(),
        tools: HashMap::new(),
        scripts: HashMap::new(),
        script_settled: HashSet::new(),
        script_open_by_parent: HashMap::new(),
    };
    for event in sorted {
        if suppressed.contains(&event.seq) && event.kind != amaretto_proto::events::COMPACTION {
            continue;
        }
        // A later compaction may suppress an earlier compaction
        // entry: its own seq is in the range, so skip it too.
        if suppressed.contains(&event.seq)
            && event.kind == amaretto_proto::events::COMPACTION
            && events.iter().any(|other| {
                other.seq > event.seq
                    && other.kind == amaretto_proto::events::COMPACTION
                    && payload_of::<CompactionPayload>(other).is_some_and(|payload| {
                        payload.range.is_some_and(|range| {
                            event.seq >= range.from_seq && event.seq <= range.to_seq
                        })
                    })
            })
        {
            continue;
        }
        projector.project(event);
    }
    projector.records
}

/// Where a live tool id lives, learned from assistant messages.
#[derive(Clone)]
struct ToolLoc {
    item: ItemId,
    message: MessageId,
    input: DataValue,
    /// Server display title learned from `tool-started`, so the live
    /// result progress can carry it instead of clearing it.
    title: Option<String>,
}

/// Wire `kind` of a `resource-started`/`resource-ended` payload that names a
/// child (subagent) session. Read only by [`ResourceKind::from_wire`].
const SUBAGENT_RESOURCE_KIND: &str = "child";

/// The kind of resource a resource event names, parsed once where the wire
/// payload is decoded. The adapter matches this value, never the raw string.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ResourceKind {
    /// A child (subagent) session.
    Subagent,
    /// Any other kind, carried through as the wire word.
    Other(String),
}

impl ResourceKind {
    fn from_wire(kind: String) -> Self {
        if kind == SUBAGENT_RESOURCE_KIND {
            Self::Subagent
        } else {
            Self::Other(kind)
        }
    }
}

/// The neutral state word for one MCP state payload, by the
/// same state-word mapping the MCP catalog uses: ready is
/// connected, starting is pending, failed is failed with the
/// detail the daemon sent (or a neutral sentence where it sent
/// none), and stopped or any unrecognised word is Unknown,
/// never connected.
fn mcp_status(payload: &McpServerStatePayload) -> McpStatus {
    match payload.state.as_str() {
        "ready" => McpStatus::Connected,
        "starting" => McpStatus::Pending,
        "failed" => McpStatus::Failed {
            error: payload
                .detail
                .clone()
                .filter(|detail| !detail.is_empty())
                .unwrap_or_else(|| "amaretto reports this server as failed".to_owned()),
        },
        _ => McpStatus::Unknown,
    }
}

/// The native id a streamed `tool_use` block is keyed by. The core sends the
/// committed call's id on the wire, so the streamed tool and the committed
/// entry share one identity and the commit replaces it in place. Cores that
/// predate the field send no id; their streamed tool keeps a block-scoped
/// placeholder, which the committed entry replaces by identity.
/// Amaretto names a block by its message and its IR block index (Z1). The
/// index is the wire position, so it does not move when an earlier block is
/// absent from a later snapshot the way a per-kind ordinal does.
fn block_part(message: &MessageId, block_index: u32) -> Result<PartId, identity::IdentityError> {
    PartId::try_new(format!("{}/block/{block_index}", message.native()))
}

fn streamed_tool_native(tool_call_id: Option<&str>, block_index: u32) -> String {
    tool_call_id.map_or_else(|| format!("stream-tool-{block_index}"), str::to_owned)
}

/// Tool locations of one connection. `by_message` is the authoritative
/// registry keyed by (session native id, message native id, tool call id),
/// because call ids are unique only within a message. `by_call` is the
/// call-id view keyed by (session native id, tool call id), pointing at the
/// message that registered the call last, so a call id that arrives without
/// its message (live output, child parents) still finds one location.
#[derive(Default)]
struct ToolRegistry {
    by_message: HashMap<(String, String, String), ToolLoc>,
    by_call: HashMap<(String, String), String>,
}

impl ToolRegistry {
    /// The call-id view's location for `key` (session, call id).
    fn get(&self, key: &(String, String)) -> Option<&ToolLoc> {
        let message = self.by_call.get(key)?;
        self.by_message
            .get(&(key.0.clone(), message.clone(), key.1.clone()))
    }

    /// Registers one tool under its message. Returns the earlier message that
    /// held the same call id in this session, when it differs.
    fn insert(
        &mut self,
        session: &str,
        message: &str,
        call_id: &str,
        loc: ToolLoc,
    ) -> Option<String> {
        let shadowed = self
            .by_call
            .insert((session.to_owned(), call_id.to_owned()), message.to_owned())
            .filter(|earlier| earlier != message);
        self.by_message.insert(
            (session.to_owned(), message.to_owned(), call_id.to_owned()),
            loc,
        );
        shadowed
    }

    /// Records the server title `tool-started` gave a registered tool.
    fn set_title(&mut self, key: &(String, String), title: Option<String>) {
        let Some(message) = self.by_call.get(key).cloned() else {
            return;
        };
        if let Some(loc) = self
            .by_message
            .get_mut(&(key.0.clone(), message, key.1.clone()))
        {
            loc.title = title;
        }
    }

    /// Forgets one tool of one message, and its call-id view when that view
    /// points at this message.
    fn remove_in(&mut self, session: &str, message: &str, call_id: &str) {
        self.by_message
            .remove(&(session.to_owned(), message.to_owned(), call_id.to_owned()));
        let key = (session.to_owned(), call_id.to_owned());
        if self
            .by_call
            .get(&key)
            .is_some_and(|latest| latest == message)
        {
            self.by_call.remove(&key);
        }
    }

    /// Drops every location of one session.
    fn retain_session(&mut self, session: &str) {
        self.by_message.retain(|(owner, _, _), _| owner != session);
        self.by_call.retain(|(owner, _), _| owner != session);
    }

    /// Number of registered tools across messages.
    #[cfg(test)]
    fn len(&self) -> usize {
        self.by_message.len()
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.by_message.is_empty()
    }

    #[cfg(test)]
    fn contains_call(&self, key: &(String, String)) -> bool {
        self.by_call.contains_key(key)
    }

    #[cfg(test)]
    fn calls(&self) -> impl Iterator<Item = &(String, String)> {
        self.by_call.keys()
    }
}

/// Stateful translator for live committed events on one connection.
#[derive(Default)]
pub(crate) struct LiveTranslator {
    /// Tool locations of this connection; see [`ToolRegistry`].
    tools: ToolRegistry,
    /// Session native id to the turn currently running there,
    /// learned from turn-started events. A diff body is only
    /// attributed to a turn when this knows one; otherwise the
    /// change stays a plain tool finish rather than inventing a turn.
    turns: HashMap<String, String>,
    /// Settled synthetic script ids, keyed like `tools` so one
    /// session's turn end cannot clear another session's set.
    script_settled: HashSet<(String, String)>,
    /// Live tool output whose call no committed entry had named when it
    /// arrived, keyed like `tools`. A committed entry can still name the call
    /// later, so each is diagnosed only at its turn end, and only when it is
    /// still unnamed then.
    unnamed_live_tools: HashSet<(String, String)>,
    /// Server events queued behind the event currently being
    /// translated (a parent's synthetic child failures ride behind
    /// the children replacement that carries them, ahead of the
    /// parent's own settle). The connection drains these after each
    /// `translate` call.
    pending: std::collections::VecDeque<ServerEvent>,
    /// Accumulated script-internal calls keyed by (session native
    /// id, parent native tool id), in arrival order. Every
    /// script-call event re-emits the parent's whole list as
    /// `ToolChildrenReplaced`; nested calls are never addressed as
    /// top-level tool targets.
    script_children: HashMap<(String, String), Vec<ToolCall>>,
    /// Prompt kinds keyed by (session native id, prompt id), like
    /// `tools`: prompt ids are only unique inside one session, so
    /// a bare id would let one session's prompt overwrite another's
    /// and a resolution could emit the wrong replied kind.
    prompts: HashMap<(String, String), amaretto_proto::client::PromptKind>,
    /// The in-flight streamed response per session native id, opened by
    /// stream.start (or by the first delta of an unannounced stream) and
    /// closed by its committed assistant-message or its reset.
    streams: HashMap<String, InFlight>,
    /// Counts provisional stream identities so each unannounced stream
    /// gets its own id.
    provisional_streams: u64,
    /// Committed assistant messages per (session native id, message native
    /// id). A seed naming one of these is a stale attach snapshot, because
    /// the message already settled.
    committed_messages: HashSet<(String, String)>,
    /// Sessions that committed an assistant message since their last
    /// stream opened. A seed carrying no message id here is stale too.
    committed_since_open: HashSet<String>,
}

/// One streamed response in flight: the ids its parts and its committed
/// entry share, and which blocks already have an open part.
struct InFlight {
    item: ItemId,
    message: MessageId,
    opened: HashSet<u32>,
    /// Per-kind part ordinal assigned to each text or thinking block.
    part_ordinals: HashMap<u32, u64>,
    /// Next per-kind ordinal, indexed by `reasoning as usize`.
    kind_counts: [u64; 2],
}

impl InFlight {
    /// The store numbers answer and reasoning parts separately, so a block's
    /// part ordinal is its position among blocks of its own kind in first-seen
    /// order. The content index is not that ordinal: a thinking block after a
    /// text block would otherwise leave a gap the store pads with unknown parts.
    fn part_ordinal(&mut self, block_index: u32, reasoning: bool) -> u64 {
        if let Some(ordinal) = self.part_ordinals.get(&block_index) {
            return *ordinal;
        }
        let counter = &mut self.kind_counts[usize::from(reasoning)];
        let ordinal = *counter;
        *counter += 1;
        self.part_ordinals.insert(block_index, ordinal);
        ordinal
    }
}

/// The message identity of one streamed response.
#[derive(Clone, Debug, PartialEq, Eq)]
enum StreamIdentity {
    /// The core named the message; the committed entry carries the same id.
    Declared(String),
    /// The core did not name the message yet. The stream lives under this
    /// provisional native id until the session's next assistant-message.
    Provisional(String),
}

/// Decides the message identity of one streamed response.
///
/// This is the temporary compromise from the plan (ADR-0007, Z1). A core
/// that predates message identity sends stream.start without a message_id,
/// so the stream is held under a provisional id, and the next committed
/// assistant-message of the session names its message, which replaces the
/// provisional parts. The Z1 message_id replaces this fallback; nothing
/// else in the adapter may assume that ordering.
fn stream_identity(
    session: &SessionKey,
    message_id: Option<&str>,
    provisional_seq: u64,
) -> StreamIdentity {
    match message_id {
        Some(id) if assistant_ids(session, id).is_some() => StreamIdentity::Declared(id.to_owned()),
        _ => StreamIdentity::Provisional(format!("stream-{provisional_seq}")),
    }
}

/// The item and message ids of an assistant entry with native id `native`.
/// Committed assistant-message events and streamed parts both derive their
/// ids here, so a streamed entry and its committed entry share them.
fn assistant_ids(session: &SessionKey, native: &str) -> Option<(ItemId, MessageId)> {
    let message = MessageId::try_new(session.clone(), native).ok()?;
    let item = ItemId::try_new(session.clone(), None, native).ok()?;
    Some((item, message))
}

impl LiveTranslator {
    /// Remembers a daemon prompt so its resolution maps to the right
    /// permission or form change.
    pub(crate) fn note_prompt(
        &mut self,
        prompt_id: &str,
        sid: &str,
        kind: amaretto_proto::client::PromptKind,
    ) {
        self.prompts
            .insert((sid.to_owned(), prompt_id.to_owned()), kind);
    }

    /// The turn currently running in one session, when a
    /// turn-started event named one and no turn-ended closed it.
    pub(crate) fn current_turn(&self, sid: &str) -> Option<String> {
        self.turns.get(sid).cloned()
    }

    /// Translates one ephemeral live frame. Streamed content becomes
    /// identified transcript changes keyed by the stream's message id
    /// (ADR-0007), so the committed entry replaces it in place:
    ///
    /// - activity: LiveActivity (None clears the line).
    /// - stream.start: opens the in-flight message; LiveStreamStarted.
    /// - stream.reset: removes the in-flight parts; LiveStreamReset.
    /// - stream.delta text / thinking: TextStarted then TextDelta, answer
    ///   or reasoning, at part ordinal block_index.
    /// - stream.delta tool_use: ToolInputStarted then ToolInputDelta.
    /// - stream.delta with any other block type: Other. The committed
    ///   assistant entry carries it canonically.
    /// - tool.output: ToolOutputDelta under its tool call id, once the
    ///   committed entry has named the tool.
    /// - task.activity: LiveTaskActivity (None clears the task line).
    /// - compaction.started / compaction.failed: the existing compaction
    ///   changes, settled by the committed compaction event.
    ///
    /// Changes beyond the first are queued behind this event.
    pub(crate) fn translate_live(&mut self, session: &SessionKey, frame: LiveFrame) -> ServerEvent {
        let sid = session.session().clone();
        let turn = self.current_turn(session.session().as_str());
        let plain = |change: ServerChange| checked_server_event(None, change, None);
        match frame {
            LiveFrame::Activity { text } => plain(ServerChange::LiveActivity {
                session: sid,
                turn,
                text,
            }),
            LiveFrame::StreamStart { message_id } => {
                if let Some((item, message)) = self.open_stream(session, message_id.as_deref()) {
                    let removal = Self::stream_update(
                        session,
                        &message,
                        ConversationChange::EntryRemoved(item),
                    );
                    self.pending.push_back(removal);
                }
                plain(ServerChange::LiveStreamStarted { session: sid, turn })
            }
            LiveFrame::StreamReset => {
                if let Some(stream) = self.streams.remove(session.session().as_str()) {
                    let removal = Self::stream_update(
                        session,
                        &stream.message,
                        ConversationChange::EntryRemoved(stream.item),
                    );
                    self.pending.push_back(removal);
                }
                plain(ServerChange::LiveStreamReset { session: sid, turn })
            }
            LiveFrame::StreamDelta {
                block_index,
                block_type,
                text,
                tool_name,
                tool_call_id,
            } => self.stream_delta(
                session,
                block_index,
                &block_type,
                text,
                tool_name,
                tool_call_id.as_deref(),
            ),
            LiveFrame::ToolOutput { tool_call_id, data } => {
                let key = (session.session().as_str().to_owned(), tool_call_id.clone());
                let Some(loc) = self.tools.get(&key) else {
                    // The committed entry has not named this tool yet; the
                    // committed tool events settle it, so no live change.
                    // Remember it so the turn end can say it never was named.
                    self.unnamed_live_tools.insert(key);
                    return plain(ServerChange::Other);
                };
                let message = loc.message.clone();
                let Ok(target) = Self::tool_target(loc, &tool_call_id) else {
                    return plain(ServerChange::Other);
                };
                self.stream_changes(
                    session,
                    &message,
                    vec![ConversationChange::ToolOutputDelta {
                        target,
                        delta: data,
                    }],
                )
            }
            LiveFrame::TaskActivity { task, text } => plain(ServerChange::LiveTaskActivity {
                session: sid,
                turn,
                task,
                text,
            }),
            LiveFrame::CompactionStarted => plain(ServerChange::CompactionStarted {
                session: sid,
                input: None,
            }),
            LiveFrame::CompactionFailed { reason } => plain(ServerChange::CompactionFailed {
                session: sid,
                reason,
                input: None,
            }),
        }
    }

    /// Opens the session's in-flight stream. Returns the ids of the stream
    /// it replaces, when one was still open, so its parts can be removed.
    fn open_stream(
        &mut self,
        session: &SessionKey,
        message_id: Option<&str>,
    ) -> Option<(ItemId, MessageId)> {
        self.committed_since_open.remove(session.session().as_str());
        let identity = stream_identity(session, message_id, self.provisional_streams);
        let native = match identity {
            StreamIdentity::Declared(native) => native,
            StreamIdentity::Provisional(native) => {
                self.provisional_streams += 1;
                native
            }
        };
        let (item, message) =
            assistant_ids(session, &native).expect("stream identity names a valid message");
        self.streams
            .insert(
                session.session().as_str().to_owned(),
                InFlight {
                    item: item.clone(),
                    message: message.clone(),
                    opened: HashSet::new(),
                    part_ordinals: HashMap::new(),
                    kind_counts: [0; 2],
                },
            )
            .map(|previous| (previous.item, previous.message))
    }

    /// Folds one streamed block delta into the in-flight message's part.
    /// A delta with no open stream opens an unannounced one. A `tool_use`
    /// delta carrying `tool_call_id` is keyed by that call id, so its
    /// tool output and committed entry share one identity.
    fn stream_delta(
        &mut self,
        session: &SessionKey,
        block_index: u32,
        block_type: &str,
        text: String,
        tool_name: Option<String>,
        tool_call_id: Option<&str>,
    ) -> ServerEvent {
        let key = session.session().as_str().to_owned();
        if !self.streams.contains_key(&key) {
            self.open_stream(session, None);
        }
        let Some(stream) = self.streams.get_mut(&key) else {
            return checked_server_event(None, ServerChange::Other, None);
        };
        let first = stream.opened.insert(block_index);
        let (item, message) = (stream.item.clone(), stream.message.clone());
        let changes = match block_type {
            "text" | "thinking" => {
                let kind = if block_type == "text" {
                    TextKind::Answer
                } else {
                    TextKind::Reasoning
                };
                let ordinal = stream.part_ordinal(block_index, kind == TextKind::Reasoning);
                let Ok(part) = block_part(&message, block_index) else {
                    return checked_server_event(None, ServerChange::Other, None);
                };
                let Ok(target) = PartTarget::new(item, Some(message.clone()), part, ordinal) else {
                    return checked_server_event(None, ServerChange::Other, None);
                };
                let mut changes = Vec::new();
                if first {
                    changes.push(ConversationChange::TextStarted {
                        target: target.clone(),
                        kind,
                    });
                }
                changes.push(ConversationChange::TextDelta {
                    target,
                    kind,
                    delta: text,
                });
                changes
            }
            "tool_use" => {
                let name = tool_name.unwrap_or_default();
                let native = streamed_tool_native(tool_call_id, block_index);
                let shadowed = tool_call_id.and_then(|call_id| {
                    Self::register_streamed_tool(&mut self.tools, session, call_id, &item, &message)
                        .map(|earlier| duplicate_tool_call(call_id, &earlier))
                });
                let Ok(target) = ToolTarget::new(item, message.clone(), native) else {
                    return checked_server_event(None, ServerChange::Other, None);
                };
                let mut changes = Vec::new();
                changes.extend(shadowed);
                if first {
                    changes.push(ConversationChange::ToolInputStarted {
                        target: target.clone(),
                        name: canonical_name(&name),
                        kind: tool_kind(&name),
                    });
                }
                changes.push(ConversationChange::ToolInputDelta {
                    target,
                    delta: text,
                });
                changes
            }
            _ => return checked_server_event(None, ServerChange::Other, None),
        };
        self.stream_changes(session, &message, changes)
    }

    /// Turns streamed changes into one event, queueing the rest in order.
    fn stream_changes(
        &mut self,
        session: &SessionKey,
        message: &MessageId,
        changes: Vec<ConversationChange>,
    ) -> ServerEvent {
        let mut events = changes
            .into_iter()
            .map(|change| Self::stream_update(session, message, change));
        let first = events
            .next()
            .unwrap_or_else(|| checked_server_event(None, ServerChange::Other, None));
        self.pending.extend(events);
        first
    }

    /// One streamed content change, which changes no usage figure and has no
    /// event sequence to dedupe on: live frames carry none.
    fn stream_update(
        session: &SessionKey,
        message: &MessageId,
        change: ConversationChange,
    ) -> ServerEvent {
        // Live frames carry no event seq, so there is no per-event slot to
        // address an invalid id with. Ask for a re-read instead of inventing one.
        let Ok(message) = identity::MessageId::try_new(message.native()) else {
            return checked_server_event(
                None,
                ServerChange::Undecodable("invalid-native-id".to_owned()),
                None,
            );
        };
        let outcome = ConversationEvent::new(None, change)
            .map(Some)
            .map_err(|error| ContentUpdateError::new(error.to_string()));
        let update = checked_content_update(session.session().clone(), message, true, outcome);
        checked_server_event(None, ServerChange::Other, Some(update))
    }

    /// Closes the session's in-flight stream at its committed entry. Returns
    /// the stream's ids only when they differ from the committed item: the
    /// commit replaces the stream's parts in place when the ids match, and
    /// otherwise its provisional parts must be removed.
    fn close_stream_at_commit(
        &mut self,
        session: &SessionKey,
        committed: &ItemId,
    ) -> Option<(ItemId, MessageId)> {
        let stream = self.streams.remove(session.session().as_str())?;
        (stream.item != *committed).then_some((stream.item, stream.message))
    }

    /// Seeds in-flight parts from an attach snapshot's live state, for a
    /// stream this translator never saw start (attach mid-stream). The
    /// snapshot's blocks are whole text, so they land as finalized parts,
    /// which replace rather than append: seeding is idempotent. Nothing is
    /// seeded over a stream already open for the session.
    pub(crate) fn seed_stream(
        &mut self,
        session: &SessionKey,
        live: &amaretto_proto::live::LiveState,
    ) -> Vec<ServerEvent> {
        let key = session.session().as_str().to_owned();
        if self.streams.contains_key(&key) || (live.message_id.is_none() && live.blocks.is_empty())
        {
            return Vec::new();
        }
        // Attach replies are read asynchronously, so a snapshot taken while
        // a message streamed can arrive after that message committed. Its
        // blocks would reopen the committed message, so drop the seed: the
        // commit already settled those parts, and the seed is not a fault.
        let stale = match live.message_id.as_deref() {
            Some(id) => self
                .committed_messages
                .contains(&(key.clone(), id.to_owned())),
            None => self.committed_since_open.contains(&key),
        };
        if stale {
            return Vec::new();
        }
        self.open_stream(session, live.message_id.as_deref());
        let Some(stream) = self.streams.get_mut(&key) else {
            return Vec::new();
        };
        let (item, message) = (stream.item.clone(), stream.message.clone());
        let mut changes = Vec::new();
        let mut opened = HashSet::new();
        for block in &live.blocks {
            match block.block_type.as_str() {
                "text" | "thinking" => {
                    let kind = if block.block_type == "text" {
                        TextKind::Answer
                    } else {
                        TextKind::Reasoning
                    };
                    let ordinal =
                        stream.part_ordinal(block.block_index, kind == TextKind::Reasoning);
                    let Ok(part) = block_part(&message, block.block_index) else {
                        continue;
                    };
                    let Ok(target) =
                        PartTarget::new(item.clone(), Some(message.clone()), part, ordinal)
                    else {
                        continue;
                    };
                    changes.push(ConversationChange::TextStarted {
                        target: target.clone(),
                        kind,
                    });
                    changes.push(ConversationChange::TextFinalized {
                        target,
                        kind,
                        text: block.text.clone(),
                    });
                    opened.insert(block.block_index);
                }
                "tool_use" => {
                    let name = block.tool_name.clone().unwrap_or_default();
                    let native =
                        streamed_tool_native(block.tool_call_id.as_deref(), block.block_index);
                    if let Some(call_id) = block.tool_call_id.as_deref() {
                        if let Some(earlier) = Self::register_streamed_tool(
                            &mut self.tools,
                            session,
                            call_id,
                            &item,
                            &message,
                        ) {
                            changes.push(duplicate_tool_call(call_id, &earlier));
                        }
                    }
                    let Ok(target) = ToolTarget::new(item.clone(), message.clone(), native) else {
                        continue;
                    };
                    changes.push(ConversationChange::ToolInputStarted {
                        target: target.clone(),
                        name: canonical_name(&name),
                        kind: tool_kind(&name),
                    });
                    changes.push(ConversationChange::ToolInputFinalized {
                        target,
                        text: block.text.clone(),
                    });
                    opened.insert(block.block_index);
                }
                _ => {}
            }
        }
        if let Some(stream) = self.streams.get_mut(&key) {
            stream.opened.extend(opened);
        }
        changes
            .into_iter()
            .map(|change| Self::stream_update(session, &message, change))
            .collect()
    }

    /// Translates one view frame (the renderable output of a core command).
    ///
    /// A diff view with a known running turn and a non-empty body becomes
    /// the existing TurnDiff for that turn. Everything else becomes a
    /// CommandOutput a consumer renders transiently: text views, diff views
    /// naming no known turn (the turn is never invented), empty diff views
    /// (nothing to attribute as a change, but the title still reaches the
    /// client), and view kinds this build does not interpret (kept as
    /// Other with the server's kind string).
    pub(crate) fn translate_view(&self, session: &SessionKey, view: ViewFrame) -> ServerEvent {
        let plain = |change: ServerChange| checked_server_event(None, change, None);
        let turn = self.current_turn(session.session().as_str());
        if let Some(change) = self.turn_diff(session, &view.kind, &view.body) {
            return plain(change);
        }
        let kind = match view.kind.as_str() {
            "text" => CommandOutputKind::Text,
            "diff" => CommandOutputKind::Diff,
            other => CommandOutputKind::Other(other.to_owned()),
        };
        plain(ServerChange::CommandOutput {
            session: session.session().clone(),
            turn,
            kind,
            title: view.title,
            body: view.body,
            meta: data_value(&view.meta),
        })
    }
    /// The turn-diff change for a diff-bodied result, when the
    /// body kind is `diff`, the body is non-empty, and the current
    /// turn is known. Anything else is not a turn diff.
    fn turn_diff(&self, session: &SessionKey, body_kind: &str, body: &str) -> Option<ServerChange> {
        if body_kind != "diff" || body.is_empty() {
            return None;
        }
        let turn = self.turns.get(session.session().as_str())?;
        Some(ServerChange::TurnDiff {
            session: session.session().clone(),
            turn: turn.clone(),
            diff: body.to_owned(),
        })
    }

    /// Takes the session and kind recorded for a prompt id, forgetting
    /// the entry: a resolution consumes the prompt, so resolved ids
    /// never accumulate for the life of the connection.
    pub(crate) fn take_prompt(
        &mut self,
        sid: &str,
        prompt_id: &str,
    ) -> Option<amaretto_proto::client::PromptKind> {
        self.prompts.remove(&(sid.to_owned(), prompt_id.to_owned()))
    }

    /// Takes a prompt by id alone, for a resolution frame that
    /// named no session. Ids repeat across sessions, so this is
    /// only the fallback when the frame envelope carried no
    /// session; the session-named take above is the exact path.
    pub(crate) fn take_prompt_any(
        &mut self,
        prompt_id: &str,
    ) -> Option<(String, amaretto_proto::client::PromptKind)> {
        let key = self
            .prompts
            .keys()
            .find(|(_, id)| id == prompt_id)
            .cloned()?;
        let kind = self.prompts.remove(&key)?;
        Some((key.0, kind))
    }

    fn content_update(
        session: &SessionKey,
        event: &Event,
        message: &MessageId,
        change: ConversationChange,
    ) -> ContentUpdate {
        let Ok(message) = identity::MessageId::try_new(message.native()) else {
            let diagnostic_change =
                ConversationChange::Diagnostic(diagnostic("invalid-native-id", message.native()));
            return Self::event_slot_update(session, event, diagnostic_change);
        };
        Self::addressed_update(session, event, message, change)
    }

    /// A follow-up update for the same committed event that carries no
    /// native event id: the primary update owns the event's dedup slot, and
    /// this content is idempotent so redelivery changes nothing.
    fn extra_content_update(
        session: &SessionKey,
        event: &Event,
        message: &MessageId,
        change: ConversationChange,
    ) -> ContentUpdate {
        let Ok(message) = identity::MessageId::try_new(message.native()) else {
            let diagnostic_change =
                ConversationChange::Diagnostic(diagnostic("invalid-native-id", message.native()));
            return Self::event_slot_update(session, event, diagnostic_change);
        };
        let outcome = ConversationEvent::new(None, change)
            .map(Some)
            .map_err(|error| ContentUpdateError::new(error.to_string()));
        checked_content_update(session.session().clone(), message, false, outcome)
    }

    /// An update addressed to this event's own slot. Used when an event's
    /// native message id cannot name a message: the slot is unique to the
    /// event, so no other event can settle into it.
    fn event_slot_update(
        session: &SessionKey,
        event: &Event,
        change: ConversationChange,
    ) -> ContentUpdate {
        Self::addressed_update(session, event, event_message_id(event), change)
    }

    fn addressed_update(
        session: &SessionKey,
        event: &Event,
        message: identity::MessageId,
        change: ConversationChange,
    ) -> ContentUpdate {
        let outcome = NativeEventId::try_new(session.clone(), format!("event-{}", event.seq))
            .map_err(|error| ContentUpdateError::new(error.to_string()))
            .and_then(|native| {
                ConversationEvent::new(Some(native), change)
                    .map(Some)
                    .map_err(|error| ContentUpdateError::new(error.to_string()))
            });
        checked_content_update(session.session().clone(), message, false, outcome)
    }

    fn entry_update(
        &self,
        session: &SessionKey,
        event: &Event,
        entry: ConversationEntry,
    ) -> ContentUpdate {
        self.entry_update_with(session, event, entry, ConversationChange::EntryStarted)
    }

    /// Wraps a whole entry in the change `wrap` names: EntryStarted for a
    /// new entry, EntryReplaced for one that streamed parts already occupy.
    fn entry_update_with(
        &self,
        session: &SessionKey,
        event: &Event,
        entry: ConversationEntry,
        wrap: fn(ConversationEntry) -> ConversationChange,
    ) -> ContentUpdate {
        let message = entry.message().cloned().unwrap_or_else(|| {
            MessageId::from_upstream(
                session.clone(),
                &identity::MessageId::try_new(format!("event-{}", event.seq))
                    .expect("fallback id is valid"),
            )
        });
        Self::content_update(session, event, &message, wrap(entry))
    }

    fn tool_target(loc: &ToolLoc, native: &str) -> Result<ToolTarget, String> {
        ToolTarget::new(loc.item.clone(), loc.message.clone(), native.to_owned())
            .map_err(|error| error.to_string())
    }

    /// Makes a streamed tool reachable by its call id before the committed
    /// entry names it, so running output lands on the streamed tool. The
    /// committed `assistant-message` overwrites this location.
    fn register_streamed_tool(
        tools: &mut ToolRegistry,
        session: &SessionKey,
        call_id: &str,
        item: &ItemId,
        message: &MessageId,
    ) -> Option<String> {
        Self::register_tool(tools, session, call_id, item, message, DataValue::Null)
    }

    /// Registers one tool under its message. Returns the earlier message that
    /// held the same call id in this session, when it differs.
    fn register_tool(
        tools: &mut ToolRegistry,
        session: &SessionKey,
        call_id: &str,
        item: &ItemId,
        message: &MessageId,
        input: DataValue,
    ) -> Option<String> {
        let loc = ToolLoc {
            item: item.clone(),
            message: message.clone(),
            input,
            title: None,
        };
        tools.insert(session.session().as_str(), message.native(), call_id, loc)
    }

    /// Registers the assistant entry's tools. Returns `(call id, earlier
    /// message)` for each call id that an earlier message already held.
    fn register_assistant(
        &mut self,
        session: &SessionKey,
        entry: &ConversationEntry,
    ) -> Vec<(String, String)> {
        let (Some(item), Some(message)) = (Some(entry.item().clone()), entry.message().cloned())
        else {
            return Vec::new();
        };
        let key = session.session().as_str().to_owned();
        self.committed_messages
            .insert((key.clone(), message.native().to_owned()));
        self.committed_since_open.insert(key);
        let mut shadowed = Vec::new();
        if let EntryContent::Assistant(assistant) = &entry.content {
            for part in &assistant.parts {
                if let ContentPart::Tool(tool) = part {
                    if let Some(earlier) = Self::register_tool(
                        &mut self.tools,
                        session,
                        &tool.id,
                        &item,
                        &message,
                        tool_input_of(tool),
                    ) {
                        shadowed.push((tool.id.clone(), earlier));
                    }
                }
            }
        }
        shadowed
    }

    /// The `ToolChildrenReplaced` change carrying the parent's whole
    /// accumulated child list, addressed to the parent call itself.
    fn children_change(
        parent: &ToolLoc,
        parent_call_id: &str,
        children: &[ToolCall],
    ) -> Result<ConversationChange, String> {
        Self::tool_target(parent, parent_call_id).map(|target| {
            ConversationChange::ToolChildrenReplaced {
                target,
                children: children.to_vec(),
            }
        })
    }

    /// Translates one committed event for one session.
    pub(crate) fn translate(&mut self, session: &SessionKey, event: &Event) -> ServerEvent {
        let created = parse_ts_ms(&event.ts);
        let sid: SessionId = session.session().clone();
        let plain = |change: ServerChange| checked_server_event(created, change, None);
        match event.kind.as_str() {
            amaretto_proto::events::USER_MESSAGE
            | amaretto_proto::events::NOTICE
            | amaretto_proto::events::SKILL_INVOKED => {
                let mut projector = Projector {
                    session,
                    records: Vec::new(),
                    tools: HashMap::new(),
                    scripts: HashMap::new(),
                    script_settled: HashSet::new(),
                    script_open_by_parent: HashMap::new(),
                };
                projector.project(event);
                match projector.records.into_iter().next() {
                    Some(DecodedRecord {
                        record: HistoryRecord::Entry(entry),
                        ..
                    }) => checked_server_event(
                        created,
                        ServerChange::Other,
                        Some(self.entry_update(session, event, *entry)),
                    ),
                    _ => plain(ServerChange::Other),
                }
            }
            amaretto_proto::events::ASSISTANT_MESSAGE => {
                let Some(payload) = payload_of::<AssistantMessagePayload>(event) else {
                    return plain(ServerChange::Undecodable(event.kind.clone()));
                };
                if let Some(native) = invalid_message_id(session, &payload) {
                    let change =
                        ConversationChange::Diagnostic(diagnostic("invalid-native-id", native));
                    return checked_server_event(
                        created,
                        ServerChange::Other,
                        Some(Self::event_slot_update(session, event, change)),
                    );
                }
                let entry = assistant_entry(session, event, &payload);
                for (call_id, earlier) in self.register_assistant(session, &entry) {
                    let change = ConversationChange::Diagnostic(diagnostic(
                        "duplicate-tool-call-id",
                        &format!("{call_id} also in message {earlier}"),
                    ));
                    let report = checked_server_event(
                        created,
                        ServerChange::Other,
                        Some(Self::event_slot_update(session, event, change)),
                    );
                    self.pending.push_back(report);
                }
                let superseded = self.close_stream_at_commit(session, entry.item());
                let update = self.entry_update_with(
                    session,
                    event,
                    entry,
                    ConversationChange::EntryReplaced,
                );
                if let Some((item, message)) = superseded {
                    // The removal is its own update, not the commit's: the
                    // store dedupes by native event id, so a removal that
                    // shared the commit's seq would be dropped as a duplicate
                    // and the provisional entry would stay beside the commit.
                    let removal = Self::stream_update(
                        session,
                        &message,
                        ConversationChange::EntryRemoved(item),
                    );
                    self.pending.push_back(removal);
                }
                checked_server_event(created, ServerChange::Other, Some(update))
            }
            amaretto_proto::events::TOOL_STARTED => {
                let Some(payload) = payload_of::<ToolStartedPayload>(event) else {
                    return plain(ServerChange::Undecodable(event.kind.clone()));
                };
                let loc_key = (sid.as_str().to_owned(), payload.tool_call_id.clone());
                let Some(loc) = self.tools.get(&loc_key).cloned() else {
                    return checked_server_event(
                        created,
                        ServerChange::Other,
                        Some(checked_content_update(
                            sid,
                            event_message_id(event),
                            false,
                            Err(ContentUpdateError::new(
                                "tool-started without assistant context",
                            )),
                        )),
                    );
                };
                let target = Self::tool_target(&loc, &payload.tool_call_id);
                let title = Some(payload.ui.title.clone()).filter(|value| !value.is_empty());
                self.tools.set_title(&loc_key, title.clone());
                let change = target.clone().map(|target| ConversationChange::ToolCalled {
                    target,
                    input: loc.input.clone(),
                    executed: true,
                });
                if let (Ok(target), Some(title)) = (&target, title) {
                    self.pending.push_back(checked_server_event(
                        created,
                        ServerChange::Other,
                        Some(Self::extra_content_update(
                            session,
                            event,
                            &loc.message,
                            ConversationChange::ToolProgress {
                                target: target.clone(),
                                metadata: DataValue::Null,
                                changes: Vec::new(),
                                title: Some(title),
                            },
                        )),
                    ));
                }
                let message = loc.message.clone();
                checked_server_event(
                    created,
                    ServerChange::Other,
                    Some(Self::content_update(
                        session,
                        event,
                        &message,
                        change.unwrap_or(ConversationChange::Diagnostic(diagnostic(
                            "tool-started",
                            &payload.tool_call_id,
                        ))),
                    )),
                )
            }
            amaretto_proto::events::TOOL_RESULT => {
                let Some(payload) = payload_of::<ToolResultPayload>(event) else {
                    return plain(ServerChange::Undecodable(event.kind.clone()));
                };
                self.tool_result(session, event, created, &payload)
            }
            amaretto_proto::events::SCRIPT_CALL_STARTED => {
                let Some(payload) = payload_of::<ScriptCallStartedPayload>(event) else {
                    return plain(ServerChange::Undecodable(event.kind.clone()));
                };
                let synthetic = format!(
                    "{}/{}/{}",
                    payload.parent_call_id, payload.script_id, payload.call_id
                );
                let parent_key = (sid.as_str().to_owned(), payload.parent_call_id.clone());
                let Some(parent) = self.tools.get(&parent_key).cloned() else {
                    return plain(ServerChange::Other);
                };
                let message = parent.message.clone();
                let key = (sid.as_str().to_owned(), payload.parent_call_id.clone());
                let dropped = {
                    let children = self.script_children.entry(key.clone()).or_default();
                    if children.iter().any(|child| child.id == synthetic) {
                        false
                    } else if children.len() >= MAX_SCRIPT_CHILDREN_PER_PARENT {
                        true
                    } else {
                        children.push(script_started_child(&payload, &synthetic));
                        false
                    }
                };
                let current: &[ToolCall] =
                    self.script_children.get(&key).map_or(&[], Vec::as_slice);
                let primary = match Self::children_change(&parent, &payload.parent_call_id, current)
                {
                    Ok(change) => checked_server_event(
                        created,
                        ServerChange::Other,
                        Some(Self::content_update(
                            session,
                            event,
                            &message.clone(),
                            change,
                        )),
                    ),
                    Err(_) => plain(ServerChange::Other),
                };
                if dropped {
                    self.pending.push_back(script_overflow_event(
                        session, event, created, &message, &synthetic,
                    ));
                }
                primary
            }
            amaretto_proto::events::SCRIPT_CALL_RESULT => {
                let Some(payload) = payload_of::<ScriptCallResultPayload>(event) else {
                    return plain(ServerChange::Undecodable(event.kind.clone()));
                };
                let synthetic = format!(
                    "{}/{}/{}",
                    payload.parent_call_id, payload.script_id, payload.call_id
                );
                let settled_key = (sid.as_str().to_owned(), synthetic.clone());
                if self.script_settled.contains(&settled_key) {
                    return plain(ServerChange::Other);
                }
                let parent_key = (sid.as_str().to_owned(), payload.parent_call_id.clone());
                let Some(parent) = self.tools.get(&parent_key).cloned() else {
                    return plain(ServerChange::Other);
                };
                self.script_settled.insert(settled_key);
                let message = parent.message.clone();
                let key = (sid.as_str().to_owned(), payload.parent_call_id.clone());
                let (primary, dropped) = {
                    let children = self.script_children.entry(key).or_default();
                    let applied = settle_script_child(children, &synthetic, &payload);
                    let primary =
                        match Self::children_change(&parent, &payload.parent_call_id, children) {
                            Ok(change) => checked_server_event(
                                created,
                                self.turn_diff(session, &payload.ui.body_kind, &payload.ui.body)
                                    .unwrap_or(ServerChange::ToolFinished { session: sid }),
                                Some(Self::content_update(
                                    session,
                                    event,
                                    &message.clone(),
                                    change,
                                )),
                            ),
                            Err(_) => plain(ServerChange::Other),
                        };
                    (primary, !applied)
                };
                if dropped {
                    self.pending.push_back(script_overflow_event(
                        session, event, created, &message, &synthetic,
                    ));
                }
                primary
            }
            amaretto_proto::events::TURN_STARTED => {
                if let Some(payload) = payload_of::<TurnStartedPayload>(event) {
                    if !payload.turn_id.is_empty() {
                        self.turns
                            .insert(session.session().as_str().to_owned(), payload.turn_id);
                    }
                }
                plain(ServerChange::SessionStatus {
                    session: sid,
                    status: SessionStatus::Busy,
                })
            }
            amaretto_proto::events::TURN_ENDED => {
                let Some(payload) = payload_of::<TurnEndedPayload>(event) else {
                    return plain(ServerChange::Undecodable(event.kind.clone()));
                };
                let ended_sid = sid.as_str().to_owned();
                self.script_settled.retain(|(owner, _)| owner != &ended_sid);
                // Live output for a call no committed entry ever named is a
                // dropped frame; say so, once the turn can name no more calls.
                let unnamed: Vec<(String, String)> = self
                    .unnamed_live_tools
                    .iter()
                    .filter(|(owner, call)| {
                        owner == &ended_sid
                            && self.tools.get(&(owner.clone(), call.clone())).is_none()
                    })
                    .cloned()
                    .collect();
                self.unnamed_live_tools
                    .retain(|(owner, _)| owner != &ended_sid);
                for (_, call) in unnamed {
                    let diagnostic = diagnostic(
                        "live-tool-output",
                        &format!("{call} was never named by a committed entry"),
                    );
                    self.pending.push_back(checked_server_event(
                        None,
                        ServerChange::SessionDiagnostic {
                            session: sid.clone(),
                            diagnostic,
                        },
                        None,
                    ));
                }
                // Open script children synthetic-fail as in batch
                // when their parent's turn ends; the replacements
                // queue behind this event for the connection to
                // drain. A parent whose location is already gone
                // cannot be addressed, so its list is dropped and
                // history (which settles them in batch) reconciles.
                let parents: Vec<String> = self
                    .script_children
                    .keys()
                    .filter(|(owner, _)| owner == &ended_sid)
                    .map(|(_, parent)| parent.clone())
                    .collect();
                let mut parents = parents;
                parents.sort();
                for parent_call_id in parents {
                    let key = (ended_sid.clone(), parent_call_id.clone());
                    let Some(loc) = self.tools.get(&key).cloned() else {
                        self.script_children.remove(&key);
                        continue;
                    };
                    if let Some(children_event) = self.close_script_children(
                        session,
                        event,
                        created,
                        &key,
                        &loc,
                        &parent_call_id,
                    ) {
                        self.pending.push_back(children_event);
                    }
                }
                // The turn is over, so its tool locations are dead:
                // a call that never returned a result would
                // otherwise accumulate for the connection's life.
                // Script children above already consumed what they
                // needed from this map.
                self.tools.retain_session(&ended_sid);
                self.turns.remove(session.session().as_str());
                let outcome = match payload.reason.as_str() {
                    "end_turn" => TurnOutcome::Succeeded,
                    "interrupted" => TurnOutcome::Interrupted,
                    "error" => TurnOutcome::Failed,
                    _ => TurnOutcome::Unknown,
                };
                let error = payload.detail.clone().map(|message| ContentError {
                    kind: "turn_ended".to_owned(),
                    message,
                    status: None,
                    response_body: None,
                    retry_after_ms: None,
                });
                let entry = entry(
                    session,
                    &format!("turn-ended-{}", event.seq),
                    event,
                    EntryContent::Idle { outcome, error },
                );
                let update = self.entry_update(session, event, entry);
                checked_server_event(
                    created,
                    ServerChange::SessionIdle { session: sid },
                    Some(update),
                )
            }
            amaretto_proto::events::COMPACTION => {
                let mut projector = Projector {
                    session,
                    records: Vec::new(),
                    tools: HashMap::new(),
                    scripts: HashMap::new(),
                    script_settled: HashSet::new(),
                    script_open_by_parent: HashMap::new(),
                };
                projector.project(event);
                match projector.records.into_iter().next() {
                    Some(DecodedRecord {
                        record: HistoryRecord::Entry(entry),
                        ..
                    }) => checked_server_event(
                        created,
                        ServerChange::CompactionEnded { session: sid },
                        Some(self.entry_update(session, event, *entry)),
                    ),
                    _ => plain(ServerChange::Other),
                }
            }
            amaretto_proto::events::COMPACTION_FAILED => {
                let Some(payload) = payload_of::<CompactionFailedPayload>(event) else {
                    return plain(ServerChange::Undecodable(event.kind.clone()));
                };
                let reason = payload.detail.clone();
                let entry = compaction_failed_entry(session, event, &payload);
                checked_server_event(
                    created,
                    ServerChange::CompactionFailed {
                        session: sid,
                        reason,
                        input: None,
                    },
                    Some(self.entry_update(session, event, entry)),
                )
            }
            // A child session's spawn and end are the same kind of
            // re-read hint an OpenCode tool call or finish gives: the
            // parent's job list gains or settles the child on the next
            // read. Other resources (processes, worktrees) carry no
            // job change here.
            amaretto_proto::events::RESOURCE_STARTED => {
                match payload_of::<ResourceStartedPayload>(event) {
                    Some(payload) => match ResourceKind::from_wire(payload.kind) {
                        ResourceKind::Subagent => plain(ServerChange::ToolCalled { session: sid }),
                        ResourceKind::Other(kind) => {
                            self.pending
                                .extend(undocumented_resource_kind_diagnostic(sid.clone(), &kind));
                            plain(ServerChange::ResourceChanged {
                                session: sid,
                                kind,
                                id: payload.id,
                                name: Some(payload.name),
                                outcome: None,
                            })
                        }
                    },
                    None => plain(ServerChange::Undecodable(event.kind.clone())),
                }
            }
            amaretto_proto::events::RESOURCE_ENDED => {
                match payload_of::<ResourceEndedPayload>(event) {
                    Some(payload) => match ResourceKind::from_wire(payload.kind) {
                        ResourceKind::Subagent => {
                            plain(ServerChange::ToolFinished { session: sid })
                        }
                        ResourceKind::Other(kind) => {
                            self.pending
                                .extend(undocumented_resource_kind_diagnostic(sid.clone(), &kind));
                            plain(ServerChange::ResourceChanged {
                                session: sid,
                                kind,
                                id: payload.id,
                                name: None,
                                outcome: Some(payload.outcome),
                            })
                        }
                    },
                    None => plain(ServerChange::Undecodable(event.kind.clone())),
                }
            }
            amaretto_proto::events::MCP_SERVER_STATE => {
                match payload_of::<McpServerStatePayload>(event) {
                    Some(payload) => {
                        let status = mcp_status(&payload);
                        plain(ServerChange::McpServerChanged {
                            session: sid,
                            server: payload.server,
                            status,
                            detail: payload.detail,
                            tool_count: payload.tool_count,
                        })
                    }
                    None => plain(ServerChange::Undecodable(event.kind.clone())),
                }
            }
            amaretto_proto::events::TURN_NOTE => match payload_of::<TurnNotePayload>(event) {
                Some(payload) => {
                    // A subagent completion note also lands in the
                    // store as a synthetic entry (as in batch); the
                    // TurnNote change stays as the live hint. Other
                    // notes remain ephemeral only.
                    let content = (payload.source == "subagent").then(|| {
                        let entry = entry(
                            session,
                            &format!("turn-note-{}", event.seq),
                            event,
                            EntryContent::Synthetic {
                                background: Some(amaretto_background(&payload)),
                                text: payload.text.clone(),
                                description: Some(
                                    harness_api::BACKGROUND_RESULT_DESCRIPTION.to_owned(),
                                ),
                            },
                        );
                        self.entry_update(session, event, entry)
                    });
                    checked_server_event(
                        created,
                        ServerChange::TurnNote {
                            session: sid,
                            source: payload.source,
                            reference: payload.reference,
                            text: payload.text,
                        },
                        content,
                    )
                }
                None => plain(ServerChange::Undecodable(event.kind.clone())),
            },
            amaretto_proto::events::PLAN_PROPOSED => {
                match payload_of::<PlanProposedPayload>(event) {
                    Some(payload) => plain(ServerChange::PlanProposed {
                        session: sid,
                        plan_id: payload.plan_id,
                        text: payload.text,
                        tool_call_id: payload.tool_call_id,
                    }),
                    None => plain(ServerChange::Undecodable(event.kind.clone())),
                }
            }
            amaretto_proto::events::CHECKPOINT => match payload_of::<CheckpointPayload>(event) {
                Some(payload) => plain(ServerChange::CheckpointTaken {
                    session: sid,
                    checkpoint_id: payload.checkpoint_id,
                    reason: payload.reason,
                    turn_id: payload.turn_id,
                }),
                None => plain(ServerChange::Undecodable(event.kind.clone())),
            },
            amaretto_proto::events::UNDO => match payload_of::<UndoPayload>(event) {
                Some(payload) => plain(ServerChange::CheckpointRestored {
                    session: sid,
                    from_checkpoint: payload.from_checkpoint,
                    to_checkpoint: payload.to_checkpoint,
                    redo: payload.redo,
                    forced: payload.forced,
                    conflicts: payload.conflicts,
                }),
                None => plain(ServerChange::Undecodable(event.kind.clone())),
            },
            amaretto_proto::events::REWIND => match payload_of::<RewindPayload>(event) {
                Some(payload) => plain(ServerChange::SessionRewound {
                    session: sid,
                    to_turn_id: payload.to_turn_id,
                    fork_seq: payload.fork_seq,
                    new_sid: payload.new_sid,
                    restored_checkpoint: payload.restored_checkpoint,
                }),
                None => plain(ServerChange::Undecodable(event.kind.clone())),
            },
            amaretto_proto::events::SYS_CORE_EXITED => {
                match payload_of::<SysCoreExitedPayload>(event) {
                    Some(payload) => plain(ServerChange::CoreExited {
                        session: sid,
                        exit_code: payload.exit_code,
                        signal: payload.signal,
                        during_turn: payload.during_turn,
                    }),
                    None => plain(ServerChange::Undecodable(event.kind.clone())),
                }
            }
            // A restarted core changes what a re-read would find;
            // the exit itself already carried the visible fact.
            amaretto_proto::events::SYS_CORE_STARTED => plain(ServerChange::Reload),
            amaretto_proto::events::CONFIG_CHANGED => plain(ServerChange::Reload),
            amaretto_proto::events::APPROVAL_REQUESTED
            | amaretto_proto::events::APPROVAL_RESOLVED
            | amaretto_proto::events::QUESTION_ASKED
            | amaretto_proto::events::QUESTION_ANSWERED
            | amaretto_proto::events::WAIT_RESOLVED
            | amaretto_proto::events::PLAN_RESOLVED
            | amaretto_proto::events::SYS_FORKED => plain(ServerChange::Other),
            other if is_known_event_kind(other) => plain(ServerChange::Other),
            other => plain(ServerChange::Unknown(other.to_owned())),
        }
    }

    /// Events queued behind the one `translate` just returned, for
    /// the connection to hand out next.
    pub(crate) fn take_pending(&mut self) -> std::collections::VecDeque<ServerEvent> {
        std::mem::take(&mut self.pending)
    }

    /// Takes one parent's accumulated children out of the map,
    /// synthetic-fails any still open, and returns the
    /// `ToolChildrenReplaced` event carrying them when anything was
    /// open. `None` when the parent had no open children.
    fn close_script_children(
        &mut self,
        session: &SessionKey,
        event: &Event,
        created: Option<f64>,
        parent_key: &(String, String),
        parent: &ToolLoc,
        parent_call_id: &str,
    ) -> Option<ServerEvent> {
        let mut children = self.script_children.remove(parent_key)?;
        if !settle_open_children(&mut children) {
            return None;
        }
        let change = Self::children_change(parent, parent_call_id, &children).ok()?;
        Some(checked_server_event(
            created,
            ServerChange::Other,
            Some(Self::content_update(
                session,
                event,
                &parent.message.clone(),
                change,
            )),
        ))
    }

    fn tool_result(
        &mut self,
        session: &SessionKey,
        event: &Event,
        created: Option<f64>,
        payload: &ToolResultPayload,
    ) -> ServerEvent {
        let sid = session.session().clone();
        let tool_key = (sid.as_str().to_owned(), payload.tool_call_id.clone());
        let Some(loc) = self.tools.get(&tool_key).cloned() else {
            return checked_server_event(
                created,
                ServerChange::Other,
                Some(checked_content_update(
                    sid,
                    event_message_id(event),
                    false,
                    Err(ContentUpdateError::new(
                        "tool-result without assistant context",
                    )),
                )),
            );
        };
        // A result settles the call: drop its location so a
        // duplicate or late result cannot settle it twice and the
        // map does not grow for the life of the connection. Script
        // children still open are synthetic-failed first (as in
        // batch) and their replacement goes out ahead of the
        // parent's own settle, which queues behind it. The parent
        // has ended either way, so a late script result finds no
        // parent to nest under and stays unemitted, as in batch.
        let children_event = self.close_script_children(
            session,
            event,
            created,
            &tool_key,
            &loc,
            &payload.tool_call_id,
        );
        self.tools
            .remove_in(&tool_key.0, loc.message.native(), &tool_key.1);
        let text = payload.content.text();
        let content = if text.is_empty() {
            Vec::new()
        } else {
            vec![ToolContent::Text(text)]
        };
        let message = loc.message.clone();
        let changes = result_changes(payload);
        let change = Self::tool_target(&loc, &payload.tool_call_id).map(|target| {
            if payload.is_error {
                ConversationChange::ToolFailed {
                    target,
                    error: ContentError {
                        kind: "tool_error".to_owned(),
                        message: if payload.content.text().is_empty() {
                            payload.ui.summary.clone()
                        } else {
                            payload.content.text()
                        },
                        status: None,
                        response_body: None,
                        retry_after_ms: None,
                    },
                    content,
                    executed: true,
                    summary: result_summary(payload),
                }
            } else {
                ConversationChange::ToolSucceeded {
                    target,
                    content,
                    executed: true,
                    summary: result_summary(payload),
                }
            }
        });
        // Only the event returned to the caller carries the event's native
        // id: the store dedupes by native event id, so a queued companion
        // sharing it would be dropped as a duplicate and the settle would
        // never apply. Companions are idempotent and carry no id, as the
        // opencode adapter does.
        let has_children = children_event.is_some();
        let update_for = |message: &MessageId, change: ConversationChange, primary: bool| {
            if primary {
                Self::content_update(session, event, message, change)
            } else {
                Self::extra_content_update(session, event, message, change)
            }
        };
        // The launch facts go out ahead of the settle, so the settled call
        // already names its child session when the row reads it.
        let delegate_event = match (
            delegate_result(payload),
            Self::tool_target(&loc, &payload.tool_call_id),
        ) {
            (Some(delegate), Ok(target)) => Some((target, delegate)),
            _ => None,
        };
        let delegate_event = delegate_event.map(|(target, delegate)| {
            checked_server_event(
                created,
                ServerChange::Other,
                Some(update_for(
                    &loc.message,
                    ConversationChange::ToolDelegate { target, delegate },
                    !has_children,
                )),
            )
        });
        // The settle carries no changes, so the file changes ride a progress
        // update emitted just before the settle, as the opencode adapter does.
        // The summary rides the settle itself, so it survives without changes.
        // Nothing to carry means no extra event.
        let progress = match Self::tool_target(&loc, &payload.tool_call_id) {
            Ok(target) if !changes.is_empty() => Some(checked_server_event(
                created,
                ServerChange::Other,
                Some(update_for(
                    &loc.message,
                    ConversationChange::ToolProgress {
                        target,
                        metadata: result_metadata(payload),
                        changes,
                        title: loc.title.clone(),
                    },
                    !has_children && delegate_event.is_none(),
                )),
            )),
            _ => None,
        };
        let progress = match (delegate_event, progress) {
            (Some(delegate_event), Some(progress)) => {
                self.pending.push_back(progress);
                Some(delegate_event)
            }
            (delegate_event, progress) => delegate_event.or(progress),
        };
        let host_event = match change {
            Ok(change) => checked_server_event(
                created,
                self.turn_diff(session, &payload.ui.body_kind, &payload.ui.body)
                    .unwrap_or(ServerChange::ToolFinished { session: sid }),
                Some(update_for(
                    &message,
                    change,
                    !has_children && progress.is_none(),
                )),
            ),
            Err(_) => checked_server_event(created, ServerChange::Other, None),
        };
        match (children_event, progress) {
            (Some(children_event), progress) => {
                self.pending.extend(progress);
                self.pending.push_back(host_event);
                children_event
            }
            (None, Some(progress)) => {
                self.pending.push_back(host_event);
                progress
            }
            (None, None) => host_event,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use amaretto_proto::events::AssistantMessagePayload;
    use amaretto_proto::events::IrBlock;
    use amaretto_proto::events::ToolResultContent;
    use amaretto_proto::events::ToolResultPayload;
    use amaretto_proto::events::ToolResultUi;
    use amaretto_proto::events::TurnEndedPayload;
    use amaretto_proto::events::TurnStartedPayload;
    use amaretto_proto::events::Usage as ProtoUsage;
    use amaretto_proto::events::UserMessagePayload;
    use identity::ServerId;

    fn session() -> SessionKey {
        SessionKey::new(
            ServerId::new(),
            SessionId::try_new("ses_test").expect("valid session id"),
        )
    }

    fn event(seq: i64, kind: &str, payload: impl serde::Serialize) -> Event {
        Event {
            seq,
            ts: "2026-01-01T00:00:00.000Z".to_owned(),
            kind: kind.to_owned(),
            payload: serde_json::to_value(payload).expect("payload serialises"),
        }
    }

    fn assistant_with_execute() -> Event {
        event(
            3,
            amaretto_proto::events::ASSISTANT_MESSAGE,
            AssistantMessagePayload {
                provider: "p".to_owned(),
                model: "m".to_owned(),
                message_id: Some("msg_1".to_owned()),
                content: vec![IrBlock::ToolCall {
                    id: "call_1".to_owned(),
                    name: "execute".to_owned(),
                    input: serde_json::json!({"code": "tools.read_file({path: 'a.rs'})"}),
                    input_raw: None,
                }],
                stop_reason: "tool_use".to_owned(),
                usage: ProtoUsage {
                    input_tokens: 10,
                    output_tokens: 5,
                    cache_read_input_tokens: 7,
                    cache_creation_input_tokens: 2,
                },
                interrupted: false,
                usage_raw: None,
                request_sha256: None,
                tail_sha256: None,
                request_blob: None,
            },
        )
    }

    #[test]
    fn an_agent_launch_result_names_its_child_session_and_background_status() {
        // A recorded launch result, as the daemon sends it. The child session
        // and the background flag come from `ui`; the prose is not parsed.
        let launch = r#"{"tool_call_id":"call_1","name":"agent","content":"Started background agent scout (01CHILD). You will be notified when it finishes.","is_error":false,"blob":null,"synthetic":false,"duration_ms":3,"ui":{"summary":"started 01CHILD","body_kind":"none","body":"","child_session":"01CHILDSESSIONULID","background":true}}"#;
        let payload: ToolResultPayload =
            serde_json::from_str(launch).expect("the recorded launch is a tool-result");
        assert_eq!(
            delegate_result(&payload),
            Some(harness_api::DelegateLaunch {
                child_session: Some("01CHILDSESSIONULID".to_owned()),
                background: true,
            })
        );
        let blocking = r#"{"tool_call_id":"call_2","name":"agent","content":"done","is_error":false,"blob":null,"synthetic":false,"duration_ms":3,"ui":{"summary":"done","body_kind":"none","body":""}}"#;
        let payload: ToolResultPayload =
            serde_json::from_str(blocking).expect("the recorded result is a tool-result");
        assert_eq!(delegate_result(&payload), None);
        let other = r#"{"tool_call_id":"call_3","name":"execute","content":"ok","is_error":false,"blob":null,"synthetic":false,"duration_ms":3,"ui":{"summary":"ok","body_kind":"none","body":"","child_session":"01CHILD","background":true}}"#;
        let payload: ToolResultPayload =
            serde_json::from_str(other).expect("the recorded result is a tool-result");
        assert_eq!(
            delegate_result(&payload),
            None,
            "only delegate calls carry launch facts"
        );
    }

    fn tool_result(seq: i64, is_error: bool, content: &str) -> Event {
        event(
            seq,
            amaretto_proto::events::TOOL_RESULT,
            ToolResultPayload {
                tool_call_id: "call_1".to_owned(),
                name: "execute".to_owned(),
                content: ToolResultContent::Text(content.to_owned()),
                is_error,
                blob: None,
                synthetic: false,
                duration_ms: 42,
                ui: ToolResultUi {
                    summary: "1 calls, ok".to_owned(),
                    body_kind: "code".to_owned(),
                    body: String::new(),
                    diff: Vec::new(),
                    child_session: None,
                    background: false,
                },
            },
        )
    }

    fn script_started(seq: i64, call_id: &str, name: &str, summary: &str) -> Event {
        event(
            seq,
            amaretto_proto::events::SCRIPT_CALL_STARTED,
            ScriptCallStartedPayload {
                parent_call_id: "call_1".to_owned(),
                script_id: "s-1".to_owned(),
                call_id: call_id.to_owned(),
                name: name.to_owned(),
                ui: amaretto_proto::events::ToolStartedUi {
                    subject: None,
                    description: None,
                    title: "Read".to_owned(),
                    summary: summary.to_owned(),
                },
            },
        )
    }

    fn script_result(
        seq: i64,
        call_id: &str,
        name: &str,
        is_error: bool,
        content: &str,
        summary: &str,
        body: &str,
    ) -> Event {
        event(
            seq,
            amaretto_proto::events::SCRIPT_CALL_RESULT,
            ScriptCallResultPayload {
                parent_call_id: "call_1".to_owned(),
                script_id: "s-1".to_owned(),
                call_id: call_id.to_owned(),
                name: name.to_owned(),
                is_error,
                content: content.to_owned(),
                synthetic: false,
                duration_ms: 3,
                ui: ToolResultUi {
                    summary: summary.to_owned(),
                    body_kind: "text".to_owned(),
                    body: body.to_owned(),
                    diff: Vec::new(),
                    child_session: None,
                    background: false,
                },
            },
        )
    }

    fn assistant_parts(records: &[DecodedRecord]) -> Vec<ToolCall> {
        let mut tools = Vec::new();
        for record in records {
            if let HistoryRecord::Entry(entry) = &record.record {
                if let EntryContent::Assistant(assistant) = &entry.content {
                    for part in &assistant.parts {
                        if let ContentPart::Tool(tool) = part {
                            tools.push((**tool).clone());
                        }
                    }
                }
            }
        }
        tools
    }

    fn diagnostics(records: &[DecodedRecord]) -> Vec<String> {
        records
            .iter()
            .filter_map(|record| match &record.record {
                HistoryRecord::Diagnostic(diag) => Some(diag.kind().to_owned()),
                HistoryRecord::Entry(_) => None,
            })
            .collect()
    }

    #[test]
    fn known_lifecycle_events_are_other_not_unknown_and_replay_adds_no_diagnostics() {
        let key = session();
        let plugin = format!("{}example", amaretto_proto::events::PLUGIN_KIND_PREFIX);
        let known = [
            amaretto_proto::events::APPROVAL_REQUESTED,
            amaretto_proto::events::APPROVAL_RESOLVED,
            amaretto_proto::events::QUESTION_ASKED,
            amaretto_proto::events::QUESTION_ANSWERED,
            amaretto_proto::events::WAIT_RESOLVED,
            amaretto_proto::events::PLAN_RESOLVED,
            amaretto_proto::events::SYS_FORKED,
            plugin.as_str(),
        ];
        let mut translator = LiveTranslator::default();
        for kind in known {
            let server = translator.translate(&key, &event(1, kind, serde_json::json!({})));
            assert!(
                matches!(server.change, ServerChange::Other),
                "{kind} must map to Other, got {:?}",
                server.change
            );
        }
        let unknown = translator.translate(&key, &event(2, "future.thing", serde_json::json!({})));
        assert!(
            matches!(&unknown.change, ServerChange::Unknown(kind) if kind == "future.thing"),
            "a truly unknown kind must still surface: {:?}",
            unknown.change
        );

        let events: Vec<Event> = known
            .iter()
            .enumerate()
            .map(|(index, kind)| {
                event(
                    i64::try_from(index).expect("index") + 1,
                    kind,
                    serde_json::json!({"title": "Approve", "question": "Which?"}),
                )
            })
            .collect();
        let records = decode_events(&key, &events);
        assert!(
            diagnostics(&records).is_empty(),
            "known lifecycle kinds must not replay as diagnostics: {:?}",
            diagnostics(&records)
        );
        let unknown_records =
            decode_events(&key, &[event(1, "future.thing", serde_json::json!({}))]);
        assert_eq!(diagnostics(&unknown_records), vec!["future.thing"]);
    }

    #[test]
    fn script_calls_nest_with_first_result_and_synthetic_failure() {
        let key = session();
        let events = vec![
            assistant_with_execute(),
            script_started(4, "sc-1", "read_file", "src/main.rs"),
            script_started(5, "sc-2", "shell", "cargo test"),
            script_result(6, "sc-1", "read_file", false, "file body", "1 lines", ""),
            script_result(7, "sc-1", "read_file", false, "second body", "1 lines", ""),
            tool_result(8, false, "script done"),
        ];
        let records = decode_events(&key, &events);
        let tools = assistant_parts(&records);
        assert_eq!(tools.len(), 1, "only the execute part is top-level");
        assert_eq!(tools[0].name, "execute");
        // Nested children carry the synthetic ids and canonical names.
        let children = &tools[0].children;
        assert_eq!(children.len(), 2);
        assert_eq!(children[0].id, "call_1/s-1/sc-1");
        assert_eq!(children[0].name, "read");
        assert_eq!(
            tool_input_of(&children[0]),
            object_data(vec![("path", DataValue::Text("src/main.rs".to_owned()))])
        );
        assert!(
            matches!(&children[0].state, ToolState::Completed { content, .. }
                if content == &[ToolContent::Text("file body".to_owned())]),
            "first result wins"
        );
        // Started without a result settles synthetic-failed at parent end.
        assert_eq!(children[1].id, "call_1/s-1/sc-2");
        assert_eq!(children[1].name, "shell");
        assert!(matches!(&children[1].state, ToolState::Error { error, .. }
                if error.message == INTERRUPTED_SCRIPT_MESSAGE));
        assert_eq!(diagnostics(&records), vec!["duplicate-script-call-result"]);
    }

    #[test]
    fn script_result_without_started_synthesises_its_row() {
        let key = session();
        let events = vec![
            assistant_with_execute(),
            script_result(
                4,
                "sc-9",
                "edit_file",
                true,
                "boom",
                "edited a.rs",
                "@@ a.rs\n- old\n+ new\n",
            ),
            tool_result(5, false, "done"),
        ];
        let records = decode_events(&key, &events);
        let tools = assistant_parts(&records);
        assert_eq!(tools.len(), 1, "only the execute part is top-level");
        let edit = tools[0]
            .children
            .iter()
            .find(|tool| tool.id == "call_1/s-1/sc-9")
            .expect("synthesised child");
        assert_eq!(edit.name, "edit");
        // Input is the summary's path only; the diff body is no longer
        // re-parsed into old and new strings (deficiency B3).
        assert_eq!(
            tool_input_of(edit),
            object_data(vec![("path", DataValue::Text("a.rs".to_owned()))])
        );
        assert!(matches!(&edit.state, ToolState::Error { .. }));
    }

    #[test]
    fn compaction_range_suppresses_replaced_events() {
        let key = session();
        let user = |seq: i64, text: &str| {
            event(
                seq,
                amaretto_proto::events::USER_MESSAGE,
                UserMessagePayload {
                    content: vec![IrBlock::Text {
                        text: text.to_owned(),
                    }],
                    steer: false,
                    from_session: None,
                    hop: None,
                },
            )
        };
        let compaction = event(
            4,
            amaretto_proto::events::COMPACTION,
            CompactionPayload {
                v: Some(2),
                mode: Some("full".to_owned()),
                range: Some(amaretto_proto::events::CompactionRange {
                    from_seq: 1,
                    to_seq: 3,
                }),
                summary: "what happened".to_owned(),
                cut_seq: None,
                focus: None,
                rehydration: Vec::new(),
                tokens_before_est: 900,
                tokens_after_est: None,
                provider: "p".to_owned(),
                model: "m".to_owned(),
                usage: ProtoUsage::default(),
            },
        );
        let events = vec![
            user(1, "old one"),
            user(2, "old two"),
            user(3, "old three"),
            compaction,
            user(5, "fresh"),
        ];
        let records = decode_events(&key, &events);
        let texts: Vec<String> = records
            .iter()
            .filter_map(|record| match &record.record {
                HistoryRecord::Entry(entry) => match &entry.content {
                    EntryContent::User { text, .. } => Some(text.clone()),
                    EntryContent::Compaction(content) => content.summary.clone(),
                    _ => None,
                },
                HistoryRecord::Diagnostic(_) => None,
            })
            .collect();
        assert_eq!(texts, vec!["what happened", "fresh"]);
    }

    #[test]
    fn turn_ended_projects_idle_and_usage_maps() {
        let key = session();
        let events = vec![
            event(
                1,
                amaretto_proto::events::TURN_STARTED,
                TurnStartedPayload {
                    turn_id: "t-1".to_owned(),
                    trigger: "input".to_owned(),
                    wait_id: None,
                },
            ),
            assistant_with_execute(),
            event(
                4,
                amaretto_proto::events::TURN_ENDED,
                TurnEndedPayload {
                    turn_id: "t-1".to_owned(),
                    reason: "interrupted".to_owned(),
                    detail: None,
                    wait: None,
                },
            ),
        ];
        let records = decode_events(&key, &events);
        let mut saw_idle = false;
        for record in &records {
            if let HistoryRecord::Entry(entry) = &record.record {
                match &entry.content {
                    EntryContent::Idle { outcome, .. } => {
                        assert_eq!(*outcome, TurnOutcome::Interrupted);
                        saw_idle = true;
                    }
                    EntryContent::Assistant(assistant) => {
                        let usage = assistant.usage.expect("usage");
                        assert_eq!(usage.input, 10.0);
                        assert_eq!(usage.cache_read, 7.0);
                    }
                    _ => {}
                }
            }
        }
        assert!(saw_idle);
    }

    #[test]
    fn a_resolved_prompt_is_forgotten() {
        let mut translator = LiveTranslator::default();
        translator.note_prompt(
            "prompt-1",
            "ses_test",
            amaretto_proto::client::PromptKind::Approval,
        );
        let taken = translator.take_prompt("ses_test", "prompt-1");
        assert_eq!(taken, Some(amaretto_proto::client::PromptKind::Approval));
        assert!(
            translator.take_prompt("ses_test", "prompt-1").is_none(),
            "resolution must evict"
        );
    }

    #[test]
    fn prompt_ids_are_scoped_to_their_session() {
        use amaretto_proto::client::PromptKind;
        let mut translator = LiveTranslator::default();
        translator.note_prompt("prompt-1", "ses_a", PromptKind::Approval);
        translator.note_prompt("prompt-1", "ses_b", PromptKind::Question);
        assert_eq!(
            translator.take_prompt("ses_a", "prompt-1"),
            Some(PromptKind::Approval),
            "the same id in another session keeps its own kind"
        );
        assert_eq!(
            translator.take_prompt("ses_b", "prompt-1"),
            Some(PromptKind::Question)
        );
        translator.note_prompt("prompt-2", "ses_a", PromptKind::Question);
        assert_eq!(
            translator.take_prompt_any("prompt-2"),
            Some(("ses_a".to_owned(), PromptKind::Question)),
            "a session-less resolution still finds its prompt by id"
        );
        assert!(translator.prompts.is_empty());
    }

    #[test]
    fn a_config_change_naming_model_and_agent_emits_both_rows() {
        let key = session();
        let changed = event(
            7,
            amaretto_proto::events::CONFIG_CHANGED,
            serde_json::json!({ "model": "p/m", "agent": "builder" }),
        );
        let records = decode_events(&key, &[changed]);
        let contents: Vec<&EntryContent> = records
            .iter()
            .filter_map(|record| match &record.record {
                HistoryRecord::Entry(entry) => Some(&entry.content),
                _ => None,
            })
            .collect();
        assert_eq!(contents.len(), 2, "both changes are rows, not either/or");
        assert!(matches!(contents[0], EntryContent::ModelSelected));
        assert!(matches!(
            contents[1],
            EntryContent::AgentSelected { agent, .. } if agent == "builder"
        ));
    }

    #[test]
    fn live_diff_tool_result_becomes_turn_diff_only_with_a_turn() {
        let key = session();
        let mut translator = LiveTranslator::default();
        // No turn started: a diff body alone must not invent one.
        translator.translate(&key, &assistant_with_execute());
        let early = translator.translate(&key, &{
            let mut result = tool_result(4, false, "edited");
            result.payload = serde_json::json!({
                "tool_call_id": "call_1",
                "name": "execute",
                "content": "edited",
                "is_error": false,
                "synthetic": false,
                "duration_ms": 3,
                "ui": {"summary": "edited a.rs", "body_kind": "diff", "body": "@@ a.rs\n-old\n+new"},
            });
            result
        });
        assert!(
            matches!(early.change, ServerChange::ToolFinished { .. }),
            "{:?}",
            early.change
        );

        // A late duplicate result is the real-world case here: the
        // first result settled and evicted the call's location, so
        // even with a turn now running the duplicate finds no
        // assistant context and surfaces that error instead of a
        // TurnDiff. It must not settle the call twice.
        translator.translate(
            &key,
            &event(
                5,
                amaretto_proto::events::TURN_STARTED,
                TurnStartedPayload {
                    turn_id: "t-9".to_owned(),
                    trigger: "input".to_owned(),
                    wait_id: None,
                },
            ),
        );
        let diff_event = translator.translate(&key, &{
            let mut result = tool_result(6, false, "edited");
            result.payload = serde_json::json!({
                "tool_call_id": "call_1",
                "name": "execute",
                "content": "edited",
                "is_error": false,
                "synthetic": false,
                "duration_ms": 3,
                "ui": {"summary": "edited a.rs", "body_kind": "diff", "body": "@@ a.rs\n-old\n+new"},
            });
            result
        });
        assert!(
            matches!(diff_event.change, ServerChange::Other),
            "late duplicate must not become a TurnDiff: {:?}",
            diff_event.change
        );
        match diff_event.content {
            Some(update) => assert_eq!(
                update.event,
                Err(ContentUpdateError::new(
                    "tool-result without assistant context"
                )),
                "the no-context error drives a history re-read"
            ),
            None => panic!("late duplicate must surface the no-context error"),
        }
    }

    #[test]
    fn live_diff_tool_result_with_a_turn_becomes_turn_diff_on_first_result() {
        let key = session();
        let mut translator = LiveTranslator::default();
        // The honest sequence: turn starts, the assistant entry
        // registers the call, and its first result carries the diff.
        translator.translate(
            &key,
            &event(
                1,
                amaretto_proto::events::TURN_STARTED,
                TurnStartedPayload {
                    turn_id: "t-9".to_owned(),
                    trigger: "input".to_owned(),
                    wait_id: None,
                },
            ),
        );
        translator.translate(&key, &assistant_with_execute());
        let diff_event = translator.translate(&key, &{
            let mut result = tool_result(6, false, "edited");
            result.payload = serde_json::json!({
                "tool_call_id": "call_1",
                "name": "execute",
                "content": "edited",
                "is_error": false,
                "synthetic": false,
                "duration_ms": 3,
                "ui": {"summary": "edited a.rs", "body_kind": "diff", "body": "@@ a.rs\n-old\n+new"},
            });
            result
        });
        match diff_event.change {
            ServerChange::TurnDiff { turn, diff, .. } => {
                assert_eq!(turn, "t-9");
                assert_eq!(diff, "@@ a.rs\n-old\n+new");
            }
            other => panic!("expected TurnDiff, got {other:?}"),
        }
    }

    fn other_session() -> SessionKey {
        SessionKey::new(
            ServerId::new(),
            SessionId::try_new("ses_other").expect("valid session id"),
        )
    }

    fn assistant_call(seq: i64, message_id: &str, code: &str) -> Event {
        event(
            seq,
            amaretto_proto::events::ASSISTANT_MESSAGE,
            AssistantMessagePayload {
                provider: "p".to_owned(),
                model: "m".to_owned(),
                message_id: Some(message_id.to_owned()),
                content: vec![IrBlock::ToolCall {
                    id: "call_1".to_owned(),
                    name: "execute".to_owned(),
                    input: serde_json::json!({"code": code}),
                    input_raw: None,
                }],
                stop_reason: "tool_use".to_owned(),
                usage: ProtoUsage::default(),
                interrupted: false,
                usage_raw: None,
                request_sha256: None,
                tail_sha256: None,
                request_blob: None,
            },
        )
    }

    #[test]
    fn resource_kind_is_parsed_once_and_only_child_is_a_subagent() {
        assert_eq!(
            ResourceKind::from_wire("child".to_owned()),
            ResourceKind::Subagent
        );
        assert_eq!(
            ResourceKind::from_wire("child-error".to_owned()),
            ResourceKind::Other("child-error".to_owned()),
            "a kind that merely contains the word is not a child"
        );
        assert_eq!(
            ResourceKind::from_wire(String::new()),
            ResourceKind::Other(String::new())
        );
    }

    #[test]
    fn child_resource_start_is_a_tool_call_and_other_kinds_are_resource_changes() {
        let key = session();
        let mut translator = LiveTranslator::default();
        let child = translator.translate(
            &key,
            &event(
                5,
                amaretto_proto::events::RESOURCE_STARTED,
                serde_json::json!({"kind": "child", "id": "child-1", "name": "scout"}),
            ),
        );
        assert!(
            matches!(child.change, ServerChange::ToolCalled { .. }),
            "{:?}",
            child.change
        );
        let other = translator.translate(
            &key,
            &event(
                6,
                amaretto_proto::events::RESOURCE_STARTED,
                serde_json::json!({"kind": "child-error", "id": "x-1", "name": "watch"}),
            ),
        );
        assert!(
            matches!(&other.change, ServerChange::ResourceChanged { kind, .. } if kind == "child-error"),
            "{:?}",
            other.change
        );
    }

    #[test]
    fn history_same_call_id_in_two_messages_keeps_two_tools_and_settles_the_latest() {
        let key = session();
        let mut projector = Projector {
            session: &key,
            records: Vec::new(),
            tools: HashMap::new(),
            scripts: HashMap::new(),
            script_settled: HashSet::new(),
            script_open_by_parent: HashMap::new(),
        };
        projector.project(&assistant_call(
            3,
            "msg_a",
            "tools.read_file({path: 'a.rs'})",
        ));
        projector.project(&assistant_call(
            4,
            "msg_b",
            "tools.read_file({path: 'b.rs'})",
        ));
        projector.project(&tool_result(5, false, "done"));
        let records = projector.records;
        let tools = assistant_parts(&records);
        assert_eq!(tools.len(), 2, "one tool per message");
        assert!(
            !matches!(tools[0].state, ToolState::Completed { .. }),
            "the earlier message's tool is not settled by the result"
        );
        assert!(
            matches!(&tools[1].state, ToolState::Completed { content, .. }
                if content.iter().any(|part| matches!(part, ToolContent::Text(text) if text == "done"))),
            "the latest message's tool settles"
        );
        let shadowed = records.iter().any(|record| {
            matches!(&record.record, HistoryRecord::Diagnostic(diag)
                if diag.kind() == "duplicate-tool-call-id")
        });
        assert!(shadowed, "the shared call id is reported");
    }

    #[test]
    fn same_call_id_in_two_messages_keeps_two_tools_and_settles_the_latest() {
        let key = session();
        let mut translator = LiveTranslator::default();
        translator.translate(
            &key,
            &assistant_call(3, "msg_a", "tools.read_file({path: 'a.rs'})"),
        );
        translator.translate(
            &key,
            &assistant_call(4, "msg_b", "tools.read_file({path: 'b.rs'})"),
        );
        assert_eq!(
            translator.tools.len(),
            2,
            "both messages keep their own tool"
        );
        let latest = translator
            .tools
            .get(&("ses_test".to_owned(), "call_1".to_owned()))
            .map(|loc| loc.message.native().to_owned());
        assert_eq!(
            latest.as_deref(),
            Some("msg_b"),
            "call id view is the latest"
        );
        let reported: Vec<String> = translator
            .pending
            .iter()
            .map(|event| format!("{:?}", event.content))
            .collect();
        assert_eq!(reported.len(), 1, "one shadowing diagnostic");
        assert!(
            reported[0].contains("duplicate-tool-call-id"),
            "{}",
            reported[0]
        );

        let settled = translator.translate(&key, &tool_result(5, false, "done"));
        let settled_text = format!("{:?}", settled.content);
        assert!(settled_text.contains("msg_b"), "{settled_text}");
        assert!(!settled_text.contains("msg_a"), "{settled_text}");
        assert_eq!(
            translator.tools.len(),
            1,
            "the earlier message keeps its tool"
        );
        assert!(translator.tools.by_message.contains_key(&(
            "ses_test".to_owned(),
            "msg_a".to_owned(),
            "call_1".to_owned()
        )));
    }

    #[test]
    fn invalid_native_message_ids_become_one_diagnostic_each() {
        let key = session();
        let mut translator = LiveTranslator::default();
        let first = translator.translate(
            &key,
            &assistant_call(3, "", "tools.read_file({path: 'a.rs'})"),
        );
        let second = translator.translate(
            &key,
            &assistant_call(4, "", "tools.read_file({path: 'b.rs'})"),
        );
        let first_content = format!("{:?}", first.content.as_ref().expect("diagnostic content"));
        let second_content = format!("{:?}", second.content.as_ref().expect("diagnostic content"));
        for content in [&first_content, &second_content] {
            assert!(content.contains("invalid-native-id"), "{content}");
            assert!(!content.contains("EntryReplaced"), "{content}");
            assert!(!content.contains("EntryStarted"), "{content}");
        }
        assert!(first_content.contains("event-3"), "{first_content}");
        assert!(second_content.contains("event-4"), "{second_content}");
        assert!(
            !first_content.contains("\"event\""),
            "no shared placeholder id: {first_content}"
        );
    }

    #[test]
    fn tool_locations_are_keyed_by_session_and_evicted_on_result() {
        let key_a = session();
        let key_b = other_session();
        let mut translator = LiveTranslator::default();
        translator.translate(
            &key_a,
            &assistant_call(3, "msg_a", "tools.read_file({path: 'a.rs'})"),
        );
        translator.translate(
            &key_b,
            &assistant_call(3, "msg_b", "tools.read_file({path: 'b.rs'})"),
        );
        assert_eq!(translator.tools.len(), 2, "same native id in two sessions");
        let loc_a = translator
            .tools
            .get(&("ses_test".to_owned(), "call_1".to_owned()))
            .expect("session A loc");
        assert!(format!("{:?}", loc_a.input).contains("a.rs"));
        let loc_b = translator
            .tools
            .get(&("ses_other".to_owned(), "call_1".to_owned()))
            .expect("session B loc");
        assert!(format!("{:?}", loc_b.input).contains("b.rs"));

        let settled = translator.translate(&key_a, &tool_result(4, false, "done"));
        assert!(
            settled
                .content
                .as_ref()
                .is_some_and(|update| update.event.is_ok()),
            "session A result settles against A: {:?}",
            settled.content
        );
        assert!(
            !translator
                .tools
                .contains_call(&("ses_test".to_owned(), "call_1".to_owned())),
            "settled loc evicted"
        );
        assert!(
            translator
                .tools
                .contains_call(&("ses_other".to_owned(), "call_1".to_owned())),
            "session B loc untouched"
        );
        let duplicate = translator.translate(&key_a, &tool_result(5, false, "again"));
        assert!(
            duplicate
                .content
                .as_ref()
                .is_some_and(|update| update.event.is_err()),
            "a duplicate result finds no loc and cannot settle twice"
        );
        let settled_b = translator.translate(&key_b, &tool_result(6, false, "done b"));
        assert!(
            settled_b
                .content
                .as_ref()
                .is_some_and(|update| update.event.is_ok()),
            "session B result still settles"
        );
        assert!(translator.tools.is_empty(), "both locs evicted");
    }

    #[test]
    fn live_tool_started_title_matches_reloaded_history_and_survives_result_progress() {
        let key = session();
        let started = event(
            4,
            amaretto_proto::events::TOOL_STARTED,
            ToolStartedPayload {
                tool_call_id: "call_1".to_owned(),
                name: "execute".to_owned(),
                ui: amaretto_proto::events::ToolStartedUi {
                    subject: None,
                    description: None,
                    title: "Read".to_owned(),
                    summary: "a.rs".to_owned(),
                },
            },
        );
        let records = decode_events(&key, &[assistant_with_execute(), started.clone()]);
        let tools = assistant_parts(&records);
        assert_eq!(tools[0].title.as_deref(), Some("Read"));

        let mut translator = LiveTranslator::default();
        translator.translate(&key, &assistant_with_execute());
        let called = translator.translate(&key, &started);
        assert!(matches!(
            content_change(&called),
            ConversationChange::ToolCalled { .. }
        ));
        let queued: Vec<ServerEvent> = translator.take_pending().into_iter().collect();
        assert_eq!(
            queued.len(),
            1,
            "the title rides one follow-up progress update"
        );
        let ConversationChange::ToolProgress { title, .. } = content_change(&queued[0]) else {
            panic!(
                "expected title progress, got {:?}",
                content_change(&queued[0])
            );
        };
        assert_eq!(title.as_deref(), Some("Read"));

        let mut result = tool_result(5, false, "edited a.txt");
        result.payload = serde_json::json!({
            "tool_call_id": "call_1",
            "name": "execute",
            "content": "edited a.txt",
            "is_error": false,
            "synthetic": false,
            "duration_ms": 3,
            "ui": {
                "summary": "edited a.txt (+1 −1)", "body_kind": "diff", "body": "",
                "diff": [{
                    "path": "a.txt", "status": "modified", "old_path": null,
                    "binary": false, "additions": 1, "deletions": 1,
                    "hunks": [{
                        "old_start": 2, "old_lines": 1, "new_start": 2, "new_lines": 1,
                        "lines": [
                            {"kind": "deleted", "text": "b", "old_lineno": 2, "new_lineno": null},
                            {"kind": "added", "text": "B", "old_lineno": null, "new_lineno": 2}
                        ]
                    }]
                }]
            }
        });
        let settled = translator.translate(&key, &result);
        let ConversationChange::ToolProgress { title, .. } = content_change(&settled) else {
            panic!("the result's file changes ride progress first");
        };
        assert_eq!(
            title.as_deref(),
            Some("Read"),
            "the result progress keeps the title"
        );
    }

    #[test]
    fn live_tool_result_file_changes_ride_a_progress_before_the_settle() {
        let key = session();
        let mut translator = LiveTranslator::default();
        translator.translate(&key, &assistant_with_execute());
        let mut result = tool_result(4, false, "edited a.txt");
        result.payload = serde_json::json!({
            "tool_call_id": "call_1",
            "name": "execute",
            "content": "edited a.txt",
            "is_error": false,
            "synthetic": false,
            "duration_ms": 3,
            "ui": {
                "summary": "edited a.txt (+1 −1)", "body_kind": "diff", "body": "",
                "diff": [{
                    "path": "a.txt", "status": "modified", "old_path": null,
                    "binary": false, "additions": 1, "deletions": 1,
                    "hunks": [{
                        "old_start": 2, "old_lines": 1, "new_start": 2, "new_lines": 1,
                        "lines": [
                            {"kind": "deleted", "text": "b", "old_lineno": 2, "new_lineno": null},
                            {"kind": "added", "text": "B", "old_lineno": null, "new_lineno": 2}
                        ]
                    }]
                }]
            }
        });
        let first = translator.translate(&key, &result);
        let ConversationChange::ToolProgress { changes, .. } = content_change(&first) else {
            panic!("the file changes must arrive as progress before the settle");
        };
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].file, "a.txt");
        assert!(changes[0].patch.contains("@@ -2,1 +2,1 @@"));
        let queued: Vec<ServerEvent> = translator.take_pending().into_iter().collect();
        assert_eq!(queued.len(), 1, "the settle queues behind the progress");
        assert!(matches!(
            content_change(&queued[0]),
            ConversationChange::ToolSucceeded { .. }
        ));
    }

    #[test]
    fn live_tool_result_file_changes_settle_in_the_real_store() {
        let key = session();
        let mut translator = LiveTranslator::default();
        let mut events = vec![translator.translate(&key, &assistant_with_execute())];
        events.extend(translator.take_pending());
        let mut result = tool_result(4, false, "edited a.txt");
        result.payload = serde_json::json!({
            "tool_call_id": "call_1",
            "name": "execute",
            "content": "edited a.txt",
            "is_error": false,
            "synthetic": false,
            "duration_ms": 3,
            "ui": {
                "summary": "edited a.txt (+1 -1)", "body_kind": "diff", "body": "",
                "diff": [{
                    "path": "a.txt", "status": "modified", "old_path": null,
                    "binary": false, "additions": 1, "deletions": 1,
                    "hunks": [{
                        "old_start": 2, "old_lines": 1, "new_start": 2, "new_lines": 1,
                        "lines": [
                            {"kind": "deleted", "text": "b", "old_lineno": 2, "new_lineno": null},
                            {"kind": "added", "text": "B", "old_lineno": null, "new_lineno": 2}
                        ]
                    }]
                }]
            }
        });
        events.push(translator.translate(&key, &result));
        events.extend(translator.take_pending());

        let mut store = conversations::ConversationStore::new(key.clone());
        for event in &events {
            let Some(content) = &event.content else {
                continue;
            };
            let Ok(Some(conversation)) = &content.event else {
                continue;
            };
            store
                .apply_event(conversation)
                .expect("conversation event applies to the store");
        }
        let item = ItemId::try_new(key.clone(), None, "msg_1").expect("item id");
        let entry = store.message(&item).expect("assistant entry");
        let EntryContent::Assistant(assistant) = &entry.content else {
            panic!("assistant entry");
        };
        let tool = assistant
            .parts
            .iter()
            .find_map(|part| match part {
                ContentPart::Tool(tool) => Some(tool),
                _ => None,
            })
            .expect("tool call");
        assert!(
            matches!(tool.state, harness_api::ToolState::Completed { .. }),
            "the settle must apply after the progress update: {:?}",
            tool.state
        );
    }

    #[test]
    fn live_settle_without_diff_keeps_the_server_summary() {
        let key = session();
        let mut translator = LiveTranslator::default();
        translator.translate(&key, &assistant_with_execute());
        let mut result = tool_result(4, false, "done");
        result.payload = serde_json::json!({
            "tool_call_id": "call_1",
            "name": "execute",
            "content": "done",
            "is_error": false,
            "synthetic": false,
            "duration_ms": 3,
            "ui": {"summary": "wrote a.txt", "body_kind": "text", "body": ""}
        });
        let settle = translator.translate(&key, &result);
        let ConversationChange::ToolSucceeded { summary, .. } = content_change(&settle) else {
            panic!("a result without ui.diff settles directly");
        };
        assert_eq!(summary.as_deref(), Some("wrote a.txt"));
    }

    #[test]
    fn script_children_take_their_title_from_the_started_record() {
        let key = session();
        let started = script_started(7, "c-1", "read_file", "a.rs");
        let payload = payload_of::<ScriptCallStartedPayload>(&started)
            .expect("fixture is a script-call-started payload");
        let live = script_started_child(&payload, "call_1/s-1/c-1");
        assert_eq!(live.title.as_deref(), Some("Read"));

        let mut projector = Projector {
            session: &key,
            records: Vec::new(),
            tools: HashMap::new(),
            scripts: HashMap::new(),
            script_settled: HashSet::new(),
            script_open_by_parent: HashMap::new(),
        };
        projector.project(&assistant_with_execute());
        projector.project(&started);
        let parents = assistant_parts(&projector.records);
        let child = parents
            .first()
            .and_then(|parent| parent.children.first())
            .expect("the script child is nested under its parent");
        assert_eq!(child.title.as_deref(), Some("Read"));
    }

    #[test]
    fn a_nested_call_keeps_its_command_apart_from_its_description() {
        let started = script_started(4, "c-1", "shell", "Listing the directory");
        let mut payload = payload_of::<ScriptCallStartedPayload>(&started)
            .expect("fixture is a script-call-started payload");
        let old = script_started_child(&payload, "call_1/s-1/c-1").input_target;
        assert_eq!(old.command.as_deref(), Some("Listing the directory"));
        assert_eq!(old.description, None);

        payload.ui.subject = Some("ls -la".to_owned());
        payload.ui.description = Some("Listing the directory".to_owned());
        let new = script_started_child(&payload, "call_1/s-1/c-1").input_target;
        assert_eq!(new.command.as_deref(), Some("ls -la"));
        assert_eq!(new.description.as_deref(), Some("Listing the directory"));
    }

    fn content_change(event: &ServerEvent) -> &ConversationChange {
        let update = event.content.as_ref().expect("content update");
        match &update.event {
            Ok(Some(translated)) => translated.change(),
            other => panic!("expected a translated event, got {other:?}"),
        }
    }

    #[test]
    fn live_open_script_children_synthetic_fail_when_parent_result_ends_them() {
        let key = session();
        let mut translator = LiveTranslator::default();
        translator.translate(&key, &assistant_with_execute());
        translator.translate(&key, &script_started(4, "sc-1", "read_file", "src/main.rs"));
        translator.translate(&key, &script_started(5, "sc-2", "shell", "cargo test"));
        translator.translate(
            &key,
            &script_result(6, "sc-1", "read_file", false, "file body", "1 lines", ""),
        );
        // The parent result returns the children replacement first:
        // the settled child keeps its result, the open one is
        // synthetic-failed exactly as batch settles it.
        let first = translator.translate(&key, &tool_result(7, false, "script done"));
        match content_change(&first) {
            ConversationChange::ToolChildrenReplaced { children, .. } => {
                assert_eq!(children.len(), 2);
                assert!(
                    matches!(&children[0].state, ToolState::Completed { content, .. }
                    if content == &[ToolContent::Text("file body".to_owned())])
                );
                assert!(matches!(&children[1].state, ToolState::Error { error, .. }
                    if error.message == INTERRUPTED_SCRIPT_MESSAGE));
            }
            other => panic!("expected children replacement, got {other:?}"),
        }
        // The parent's own settle queues behind it.
        let host = translator
            .take_pending()
            .pop_front()
            .expect("queued host settle");
        assert!(matches!(
            content_change(&host),
            ConversationChange::ToolSucceeded { .. }
        ));
        assert!(
            translator.script_children.is_empty(),
            "accumulated children are dropped at parent end"
        );
    }

    #[test]
    fn live_open_script_children_synthetic_fail_on_turn_end() {
        let key = session();
        let mut translator = LiveTranslator::default();
        translator.translate(&key, &assistant_with_execute());
        translator.translate(&key, &script_started(4, "sc-1", "read_file", "src/main.rs"));
        let ended = translator.translate(
            &key,
            &event(
                5,
                amaretto_proto::events::TURN_ENDED,
                TurnEndedPayload {
                    turn_id: "t-1".to_owned(),
                    reason: "interrupted".to_owned(),
                    detail: None,
                    wait: None,
                },
            ),
        );
        assert!(matches!(ended.change, ServerChange::SessionIdle { .. }));
        let queued = translator
            .take_pending()
            .pop_front()
            .expect("queued children replacement");
        match content_change(&queued) {
            ConversationChange::ToolChildrenReplaced { children, .. } => {
                assert_eq!(children.len(), 1);
                assert!(matches!(&children[0].state, ToolState::Error { error, .. }
                    if error.message == INTERRUPTED_SCRIPT_MESSAGE));
            }
            other => panic!("expected children replacement, got {other:?}"),
        }
        assert!(translator.script_children.is_empty());
    }

    #[test]
    fn turn_end_evicts_the_sessions_tool_locations_only() {
        let key = session();
        let other = SessionKey::new(
            identity::ServerId::new(),
            SessionId::try_new("ses_other").expect("valid session id"),
        );
        let ended = |seq| {
            event(
                seq,
                amaretto_proto::events::TURN_ENDED,
                TurnEndedPayload {
                    turn_id: "t-1".to_owned(),
                    reason: "end_turn".to_owned(),
                    detail: None,
                    wait: None,
                },
            )
        };
        let mut translator = LiveTranslator::default();
        translator.translate(&key, &assistant_with_execute());
        translator.translate(&other, &assistant_with_execute());
        assert_eq!(translator.tools.len(), 2, "both sessions registered a call");
        translator.translate(&key, &ended(9));
        assert!(
            translator
                .tools
                .calls()
                .all(|(owner, _)| owner == "ses_other"),
            "the ended session's calls are evicted even without a result; the other session is untouched"
        );
    }

    #[test]
    fn script_children_past_the_cap_are_dropped_with_a_diagnostic() {
        let key = session();
        let overflow = MAX_SCRIPT_CHILDREN_PER_PARENT as i64;
        let mut events = vec![assistant_with_execute()];
        for index in 0..(overflow + 3) {
            events.push(script_started(
                4 + index,
                &format!("sc-{index}"),
                "read_file",
                "src/main.rs",
            ));
        }
        events.push(tool_result(4 + overflow + 3, false, "done"));
        let records = decode_events(&key, &events);
        let tools = assistant_parts(&records);
        assert_eq!(tools.len(), 1);
        assert_eq!(
            tools[0].children.len(),
            MAX_SCRIPT_CHILDREN_PER_PARENT,
            "children stop at the cap"
        );
        assert!(
            diagnostics(&records)
                .iter()
                .any(|kind| kind == "script-children-overflow"),
            "overflow is diagnosed, not silent: {:?}",
            diagnostics(&records)
        );
    }

    #[test]
    fn live_script_children_past_the_cap_are_dropped_with_diagnostics() {
        let key = session();
        let mut translator = LiveTranslator::default();
        translator.translate(&key, &assistant_with_execute());
        let overflow = MAX_SCRIPT_CHILDREN_PER_PARENT as i64;
        for index in 0..(overflow + 2) {
            translator.translate(
                &key,
                &script_started(
                    4 + index,
                    &format!("sc-{index}"),
                    "read_file",
                    "src/main.rs",
                ),
            );
        }
        let parent_key = (key.session().as_str().to_owned(), "call_1".to_owned());
        assert_eq!(
            translator.script_children.get(&parent_key).map(Vec::len),
            Some(MAX_SCRIPT_CHILDREN_PER_PARENT)
        );
        let queued: Vec<ServerEvent> = translator.take_pending().into_iter().collect();
        assert_eq!(queued.len(), 2, "one diagnostic per dropped start");
        for event in &queued {
            assert!(matches!(
                content_change(event),
                ConversationChange::Diagnostic(detail) if detail.kind() == "script-children-overflow"
            ));
        }
        // A result for a call that was never admitted past the cap
        // is dropped the same way, not synthesised into the list.
        translator.translate(
            &key,
            &script_result(
                4 + overflow + 2,
                "sc-new",
                "read_file",
                false,
                "body",
                "1 lines",
                "",
            ),
        );
        let queued: Vec<ServerEvent> = translator.take_pending().into_iter().collect();
        assert_eq!(queued.len(), 1);
        assert!(matches!(
            content_change(&queued[0]),
            ConversationChange::Diagnostic(detail) if detail.kind() == "script-children-overflow"
        ));
        let children = translator
            .script_children
            .get(&parent_key)
            .expect("children");
        assert!(
            !children.iter().any(|child| child.id == "call_1/s-1/sc-new"),
            "the past-cap result was not synthesised into the list"
        );
    }

    #[test]
    fn subagent_wake_notes_become_synthetic_entries_in_batch_and_live() {
        let key = session();
        let wake_text = "Background agent scout (child-1) finished (done). \
                         Read its answer with agent_result id child-1.\n\nfinal answer";
        let wake = event(
            1,
            amaretto_proto::events::TURN_NOTE,
            TurnNotePayload {
                source: "subagent".to_owned(),
                reference: Some("child-1".to_owned()),
                text: wake_text.to_owned(),
                agent: None,
                sid: None,
                outcome: None,
            },
        );
        let user = event(
            2,
            amaretto_proto::events::USER_MESSAGE,
            UserMessagePayload {
                content: vec![IrBlock::Text {
                    text: "hi".to_owned(),
                }],
                steer: false,
                from_session: None,
                hop: None,
            },
        );
        let records = decode_events(&key, &[wake.clone(), user.clone()]);
        assert_eq!(records.len(), 2);
        let HistoryRecord::Entry(entry) = &records[0].record else {
            panic!("expected entry")
        };
        assert!(
            matches!(&entry.content, EntryContent::Synthetic { text, description, .. }
            if text == wake_text && description.as_deref() == Some("background result"))
        );
        let HistoryRecord::Entry(entry) = &records[1].record else {
            panic!("expected entry")
        };
        assert!(matches!(&entry.content, EntryContent::User { text, .. } if text == "hi"));

        // Live, the same note carries a synthetic entry update
        // alongside its TurnNote hint; ordinary user text stays User.
        let mut translator = LiveTranslator::default();
        let live_wake = translator.translate(&key, &wake);
        assert!(matches!(
            content_change(&live_wake),
            ConversationChange::EntryStarted(entry) if matches!(&entry.content, EntryContent::Synthetic { text, .. } if text == wake_text)
        ));
        let live_user = translator.translate(&key, &user);
        assert!(matches!(
            content_change(&live_user),
            ConversationChange::EntryStarted(entry) if matches!(&entry.content, EntryContent::User { text, .. } if text == "hi")
        ));
    }

    #[test]
    fn settled_scripts_clear_per_session_on_turn_end() {
        let key_a = session();
        let key_b = other_session();
        let mut translator = LiveTranslator::default();
        for key in [&key_a, &key_b] {
            translator.translate(key, &assistant_with_execute());
            translator.translate(key, &script_started(4, "sc-1", "read_file", "src/main.rs"));
            translator.translate(
                key,
                &script_result(5, "sc-1", "read_file", false, "body", "1 lines", ""),
            );
        }
        let dup_b = translator.translate(
            &key_b,
            &script_result(6, "sc-1", "read_file", false, "second", "1 lines", ""),
        );
        assert!(
            matches!(dup_b.change, ServerChange::Other),
            "B duplicate settled"
        );
        translator.translate(
            &key_a,
            &event(
                7,
                amaretto_proto::events::TURN_ENDED,
                TurnEndedPayload {
                    turn_id: "t-a".to_owned(),
                    reason: "end_turn".to_owned(),
                    detail: None,
                    wait: None,
                },
            ),
        );
        let dup_b_after = translator.translate(
            &key_b,
            &script_result(8, "sc-1", "read_file", false, "second", "1 lines", ""),
        );
        assert!(
            matches!(dup_b_after.change, ServerChange::Other),
            "A turn end must not clear B settled scripts"
        );
        translator.translate(&key_a, &assistant_with_execute());
        let again_a = translator.translate(
            &key_a,
            &script_result(9, "sc-1", "read_file", false, "new body", "1 lines", ""),
        );
        assert!(
            again_a.content.is_some(),
            "A settled set cleared for its own next turn"
        );
    }

    #[test]
    fn timestamps_parse_daemon_spelling() {
        assert_eq!(parse_ts_ms("1970-01-01T00:00:01.500Z"), Some(1500.0));
        assert_eq!(
            parse_ts_ms("2026-01-01T00:00:00.000Z"),
            parse_ts_ms("2026-01-01T01:00:00+01:00")
        );
        assert_eq!(parse_ts_ms("not a timestamp"), None);
        // Impossible dates and huge offsets are rejected, never
        // wrapped into garbage or silently rolled over.
        assert_eq!(parse_ts_ms("2026-02-31T00:00:00Z"), None);
        assert_eq!(parse_ts_ms("2026-02-29T00:00:00Z"), None);
        assert_eq!(
            parse_ts_ms("2024-02-29T00:00:00Z"),
            parse_ts_ms("2024-02-29T00:00:00.000Z")
        );
        assert_eq!(parse_ts_ms("2026-01-01T00:00:00+3000000000000:00"), None);
        assert_eq!(parse_ts_ms("2026-01-01T00:00:00+24:00"), None);
        assert_eq!(parse_ts_ms("2026-01-01T00:00:00+01:60"), None);
        assert_eq!(parse_ts_ms("2026-04-31T00:00:00Z"), None);
        // Signed offset components are rejected: the sign is
        // the prefix, a component's own sign is malformed.
        assert_eq!(parse_ts_ms("2026-01-01T00:00:00+-01:00"), None);
        assert_eq!(parse_ts_ms("2026-01-01T00:00:00+-5:00"), None);
        assert_eq!(parse_ts_ms("2026-01-01T00:00:00+01:-30"), None);
    }
    fn compaction_content(event: &Event) -> CompactionContent {
        let key = session();
        let records = decode_events(&key, std::slice::from_ref(event));
        records
            .into_iter()
            .find_map(|record| match record.record {
                HistoryRecord::Entry(entry) => match entry.content {
                    EntryContent::Compaction(content) => Some(*content),
                    _ => None,
                },
                HistoryRecord::Diagnostic(_) => None,
            })
            .expect("compaction entry")
    }

    fn rehydration(kind: &str) -> amaretto_proto::events::RehydrationEntry {
        amaretto_proto::events::RehydrationEntry {
            kind: kind.to_owned(),
            title: kind.to_owned(),
            text: kind.to_owned(),
            source: String::new(),
        }
    }

    #[test]
    fn compaction_payload_fills_sizes_and_restored_counts() {
        let event = event(
            1,
            amaretto_proto::events::COMPACTION,
            CompactionPayload {
                v: Some(2),
                mode: Some("full".to_owned()),
                range: None,
                summary: "summary".to_owned(),
                cut_seq: None,
                focus: None,
                rehydration: vec![
                    rehydration("file"),
                    rehydration("file_ref"),
                    rehydration("skill"),
                    rehydration("skill"),
                    rehydration("git_status"),
                    rehydration("note"),
                ],
                tokens_before_est: 106_000,
                tokens_after_est: Some(9_000),
                provider: "p".to_owned(),
                model: "m".to_owned(),
                usage: ProtoUsage::default(),
            },
        );
        let content = compaction_content(&event);
        assert_eq!(content.tokens_before, Some(106_000));
        assert_eq!(content.tokens_after, Some(9_000));
        assert_eq!(
            content.restored,
            harness_api::CompactionRestored {
                files: 2,
                skills: 2,
            }
        );
    }

    #[test]
    fn old_compaction_payload_without_tokens_after_est_still_projects_sizes() {
        let old = Event {
            seq: 1,
            ts: "2026-01-01T00:00:00.000Z".to_owned(),
            kind: amaretto_proto::events::COMPACTION.to_owned(),
            payload: serde_json::json!({
                "summary": "old",
                "cut_seq": 1,
                "tokens_before_est": 12_345,
                "provider": "p",
                "model": "m",
                "usage": {}
            }),
        };
        let content = compaction_content(&old);
        assert_eq!(content.tokens_before, Some(12_345));
        assert_eq!(content.tokens_after, None);
        assert_eq!(content.restored, harness_api::CompactionRestored::default());
    }

    #[test]
    fn negative_compaction_sizes_become_none() {
        let payload = |tokens_before_est, tokens_after_est| {
            event(
                1,
                amaretto_proto::events::COMPACTION,
                CompactionPayload {
                    v: Some(2),
                    mode: None,
                    range: None,
                    summary: "s".to_owned(),
                    cut_seq: None,
                    focus: None,
                    rehydration: Vec::new(),
                    tokens_before_est,
                    tokens_after_est,
                    provider: "p".to_owned(),
                    model: "m".to_owned(),
                    usage: ProtoUsage::default(),
                },
            )
        };
        let both = compaction_content(&payload(-1, Some(-2)));
        assert_eq!(both.tokens_before, None);
        assert_eq!(both.tokens_after, None);
        let before = compaction_content(&payload(500, Some(-2)));
        assert_eq!(before.tokens_before, Some(500));
        assert_eq!(before.tokens_after, None);
    }

    #[test]
    fn compaction_failed_projects_failed_and_interrupted_rows_without_suppressing() {
        let key = session();
        let user = |seq: i64, text: &str| {
            event(
                seq,
                amaretto_proto::events::USER_MESSAGE,
                UserMessagePayload {
                    content: vec![IrBlock::Text {
                        text: text.to_owned(),
                    }],
                    steer: false,
                    from_session: None,
                    hop: None,
                },
            )
        };
        let events = vec![
            user(1, "keep before"),
            event(
                2,
                amaretto_proto::events::COMPACTION_FAILED,
                amaretto_proto::events::CompactionFailedPayload {
                    v: 1,
                    reason: "manual".to_owned(),
                    outcome: "failed".to_owned(),
                    detail: "the summary request was cut off".to_owned(),
                },
            ),
            event(
                3,
                amaretto_proto::events::COMPACTION_FAILED,
                amaretto_proto::events::CompactionFailedPayload {
                    v: 1,
                    reason: "auto".to_owned(),
                    outcome: "interrupted".to_owned(),
                    detail: "the session core exited".to_owned(),
                },
            ),
            user(4, "keep after"),
        ];
        let records = decode_events(&key, &events);
        let mut compactions = Vec::new();
        let mut users = Vec::new();
        for record in records {
            let HistoryRecord::Entry(entry) = record.record else {
                panic!("unexpected diagnostic")
            };
            match entry.content {
                EntryContent::Compaction(content) => compactions.push(*content),
                EntryContent::User { text, .. } => users.push(text),
                other => panic!("unexpected entry: {other:?}"),
            }
        }
        assert_eq!(users, vec!["keep before", "keep after"]);
        assert_eq!(compactions.len(), 2);
        assert_eq!(compactions[0].status, CompactionStatus::Failed);
        assert_eq!(compactions[0].reason, CompactionReason::Manual);
        assert!(!compactions[0].interrupted);
        assert_eq!(
            compactions[0]
                .error
                .as_ref()
                .map(|error| error.message.as_str()),
            Some("the summary request was cut off")
        );
        assert_eq!(compactions[1].status, CompactionStatus::Failed);
        assert_eq!(compactions[1].reason, CompactionReason::Auto);
        assert!(compactions[1].interrupted);
        assert_eq!(
            compactions[1]
                .error
                .as_ref()
                .map(|error| error.message.as_str()),
            Some("the session core exited")
        );
    }

    #[test]
    fn compaction_failed_live_frame_and_durable_event_make_one_row_and_one_failed_change() {
        let key = session();
        let mut translator = LiveTranslator::default();
        let live = translator.translate_live(
            &key,
            LiveFrame::CompactionFailed {
                reason: "the summary request was cut off".to_owned(),
            },
        );
        assert_eq!(
            live.change,
            ServerChange::CompactionFailed {
                session: key.session().clone(),
                reason: "the summary request was cut off".to_owned(),
                input: None,
            }
        );
        assert!(
            live.content.is_none(),
            "the live frame has no durable row of its own"
        );

        let durable = translator.translate(
            &key,
            &event(
                5,
                amaretto_proto::events::COMPACTION_FAILED,
                amaretto_proto::events::CompactionFailedPayload {
                    v: 1,
                    reason: "manual".to_owned(),
                    outcome: "failed".to_owned(),
                    detail: "the summary request was cut off".to_owned(),
                },
            ),
        );
        assert_eq!(
            durable.change,
            ServerChange::CompactionFailed {
                session: key.session().clone(),
                reason: "the summary request was cut off".to_owned(),
                input: None,
            }
        );
        let updates: Vec<&harness_api::ContentUpdate> = [&live, &durable]
            .into_iter()
            .filter_map(|event| event.content.as_ref())
            .collect();
        assert_eq!(updates.len(), 1, "exactly one content update makes one row");
        let ConversationChange::EntryStarted(entry) = content_change(&durable) else {
            panic!("the durable event must create the row")
        };
        let EntryContent::Compaction(content) = &entry.content else {
            panic!("the row must be a compaction")
        };
        assert_eq!(content.status, CompactionStatus::Failed);
        assert!(!content.interrupted);
        assert_eq!(
            content.error.as_ref().map(|error| error.message.as_str()),
            Some("the summary request was cut off")
        );
    }
}

#[cfg(test)]
mod result_change_tests {
    use amaretto_proto::events::ToolResultPayload;
    use serde_json::json;

    use super::result_changes;

    fn payload(ui: &serde_json::Value) -> ToolResultPayload {
        serde_json::from_value(json!({
            "tool_call_id": "c1", "name": "edit_file", "content": "edited a.txt",
            "is_error": false, "ui": ui,
        }))
        .expect("tool result payload")
    }

    #[test]
    fn a_two_file_ui_diff_becomes_two_changes_in_report_order() {
        let changes = result_changes(&payload(&json!({
            "summary": "edited two files", "body_kind": "diff", "body": "",
            "diff": [
                {
                    "path": "a.txt", "status": "modified", "old_path": null,
                    "binary": false, "additions": 1, "deletions": 1,
                    "hunks": [{
                        "old_start": 1, "old_lines": 1, "new_start": 1, "new_lines": 1,
                        "lines": [
                            {"kind": "deleted", "text": "a", "old_lineno": 1, "new_lineno": null},
                            {"kind": "added", "text": "A", "old_lineno": null, "new_lineno": 1}
                        ]
                    }]
                },
                {
                    "path": "b.txt", "status": "added", "old_path": null,
                    "binary": false, "additions": 1, "deletions": 0,
                    "hunks": [{
                        "old_start": 0, "old_lines": 0, "new_start": 1, "new_lines": 1,
                        "lines": [
                            {"kind": "added", "text": "B", "old_lineno": null, "new_lineno": 1}
                        ]
                    }]
                }
            ]
        })));
        let files: Vec<&str> = changes.iter().map(|change| change.file.as_str()).collect();
        assert_eq!(files, ["a.txt", "b.txt"]);
        assert!(changes[0].patch.contains("-a"), "{}", changes[0].patch);
        assert!(changes[1].patch.contains("+B"), "{}", changes[1].patch);
        assert!(
            !changes[1].patch.contains("-a"),
            "the second file keeps only its own hunks: {}",
            changes[1].patch
        );
    }

    #[test]
    fn a_structured_ui_diff_becomes_one_numbered_change() {
        let changes = result_changes(&payload(&json!({
            "summary": "edited a.txt (+1 −1)", "body_kind": "diff", "body": "",
            "diff": [{
                "path": "a.txt", "status": "modified", "old_path": null,
                "binary": false, "additions": 1, "deletions": 1,
                "hunks": [{
                    "old_start": 2, "old_lines": 1, "new_start": 2, "new_lines": 1,
                    "lines": [
                        {"kind": "deleted", "text": "b", "old_lineno": 2, "new_lineno": null},
                        {"kind": "added", "text": "B", "old_lineno": null, "new_lineno": 2}
                    ]
                }]
            }]
        })));
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].file, "a.txt");
        assert_eq!(changes[0].status, harness_api::FileStatus::Modified);
        assert_eq!((changes[0].additions, changes[0].deletions), (1, 1));
        assert!(
            changes[0].patch.contains("@@ -2,1 +2,1 @@"),
            "patch carries the hunk header from the frame's line numbers: {}",
            changes[0].patch
        );
    }

    #[test]
    fn two_hunks_keep_their_own_line_numbers_in_the_change() {
        let changes = result_changes(&payload(&json!({
            "summary": "edited a.txt (+2 −2)", "body_kind": "diff", "body": "",
            "diff": [{
                "path": "a.txt", "status": "modified", "old_path": null,
                "binary": false, "additions": 2, "deletions": 2,
                "hunks": [
                    {
                        "old_start": 2, "old_lines": 1, "new_start": 2, "new_lines": 1,
                        "lines": [
                            {"kind": "deleted", "text": "b", "old_lineno": 2, "new_lineno": null},
                            {"kind": "added", "text": "B", "old_lineno": null, "new_lineno": 2}
                        ]
                    },
                    {
                        "old_start": 9, "old_lines": 1, "new_start": 9, "new_lines": 1,
                        "lines": [
                            {"kind": "context", "text": "x", "old_lineno": 8, "new_lineno": 8},
                            {"kind": "deleted", "text": "y", "old_lineno": 9, "new_lineno": null},
                            {"kind": "added", "text": "Y", "old_lineno": null, "new_lineno": 9}
                        ]
                    }
                ]
            }]
        })));
        assert_eq!(changes.len(), 1);
        let patch = &changes[0].patch;
        assert!(
            patch.contains("@@ -2,1 +2,1 @@"),
            "first hunk header: {patch}"
        );
        assert!(
            patch.contains("@@ -9,1 +9,1 @@"),
            "second hunk header: {patch}"
        );
        assert!(
            patch.contains("\n x\n-y\n+Y\n"),
            "context and both lines kept: {patch}"
        );
        assert_eq!((changes[0].additions, changes[0].deletions), (2, 2));
    }

    #[test]
    fn a_result_without_ui_diff_reports_no_change() {
        let changes = result_changes(&payload(&json!({
            "summary": "wrote a.txt", "body_kind": "text",
            "body": "@@ a.txt\n+ hello\n",
        })));
        assert!(changes.is_empty());
    }
}

#[cfg(test)]
mod tool_kind_tests {
    use super::tool_kind;
    use harness_api::ToolKind;

    #[test]
    fn bash_is_not_an_amaretto_tool_name() {
        assert!(matches!(tool_kind("bash"), ToolKind::Other));
    }

    #[test]
    fn tool_kind_maps_catalogue_tools() {
        assert!(matches!(tool_kind("shell_output"), ToolKind::Shell));
        assert!(matches!(tool_kind("read_tool_result"), ToolKind::Read));
        assert!(matches!(tool_kind("mcp_search"), ToolKind::Search));
        assert!(matches!(tool_kind("repl_start"), ToolKind::Code));
        assert!(matches!(tool_kind("repl_stop"), ToolKind::Code));
    }
}

#[cfg(test)]
mod identified_streaming_tests {
    use super::*;

    fn session() -> SessionKey {
        SessionKey::new(
            identity::ServerId::new(),
            SessionId::try_new("ses_test").expect("valid session id"),
        )
    }

    fn stream_start(message_id: Option<&str>) -> LiveFrame {
        LiveFrame::StreamStart {
            message_id: message_id.map(str::to_owned),
        }
    }

    fn delta(block_index: u32, block_type: &str, text: &str, tool: Option<&str>) -> LiveFrame {
        LiveFrame::StreamDelta {
            block_index,
            block_type: block_type.to_owned(),
            text: text.to_owned(),
            tool_name: tool.map(str::to_owned),
            tool_call_id: None,
        }
    }

    pub(super) fn committed(seq: i64, message_id: &str, content: Vec<IrBlock>) -> Event {
        Event {
            seq,
            ts: "2026-01-01T00:00:00.000Z".to_owned(),
            kind: amaretto_proto::events::ASSISTANT_MESSAGE.to_owned(),
            payload: serde_json::to_value(AssistantMessagePayload {
                provider: "p".to_owned(),
                model: "m".to_owned(),
                message_id: Some(message_id.to_owned()),
                content,
                stop_reason: "end_turn".to_owned(),
                usage: amaretto_proto::events::Usage {
                    input_tokens: 1,
                    output_tokens: 1,
                    cache_read_input_tokens: 0,
                    cache_creation_input_tokens: 0,
                },
                interrupted: false,
                usage_raw: None,
                request_sha256: None,
                tail_sha256: None,
                request_blob: None,
            })
            .expect("payload serialises"),
        }
    }

    /// Every content change a live translation carries, primary first,
    /// then whatever the translator queued behind it.
    fn drained(translator: &mut LiveTranslator, primary: ServerEvent) -> Vec<ConversationChange> {
        let mut events = vec![primary];
        events.extend(translator.take_pending());
        events
            .iter()
            .filter_map(|event| event.content.as_ref())
            .filter_map(|update| update.event.as_ref().ok())
            .filter_map(|event| event.as_ref())
            .map(|event| event.change().clone())
            .collect()
    }

    fn item_of(session: &SessionKey, native: &str) -> ItemId {
        ItemId::try_new(session.clone(), None, native).expect("valid item id")
    }

    fn message_of(session: &SessionKey, native: &str) -> MessageId {
        MessageId::try_new(session.clone(), native).expect("valid message id")
    }

    #[test]
    fn thinking_and_text_deltas_become_identified_parts() {
        let session = session();
        let mut translator = LiveTranslator::default();
        let start = translator.translate_live(&session, stream_start(Some("msg_1")));
        assert!(drained(&mut translator, start).is_empty());

        // The store numbers answer and reasoning parts separately, so a part's
        // ordinal is its position among blocks of its own kind in block order.
        let mut streamed = Vec::new();
        for frame in [
            delta(0, "text", "Hel", None),
            delta(1, "thinking", "why", None),
            delta(3, "text", "lo", None),
        ] {
            let event = translator.translate_live(&session, frame);
            streamed.extend(started_parts(drained(&mut translator, event)));
        }
        assert_eq!(
            streamed,
            vec![
                (TextKind::Answer, 0),
                (TextKind::Reasoning, 0),
                (TextKind::Answer, 1),
            ],
            "per-kind ordinals follow block order, not block index"
        );

        let commit = translator.translate(
            &session,
            &committed(
                5,
                "msg_1",
                vec![
                    IrBlock::Text {
                        text: "Hel".to_owned(),
                    },
                    IrBlock::Reasoning {
                        text: "why".to_owned(),
                        opaque: amaretto_proto::events::ReasoningOpaque {
                            provider: "p".to_owned(),
                            data: serde_json::json!({}),
                        },
                    },
                    IrBlock::Text {
                        text: "lo".to_owned(),
                    },
                ],
            ),
        );
        let changes = drained(&mut translator, commit);
        let entry = match changes.as_slice() {
            [ConversationChange::EntryReplaced(entry)] => entry,
            other => panic!("expected one EntryReplaced, got {other:?}"),
        };
        let EntryContent::Assistant(assistant) = &entry.content else {
            panic!("expected assistant entry");
        };
        let (mut answers, mut reasoning) = (0_u64, 0_u64);
        let committed_parts: Vec<(TextKind, u64)> = assistant
            .parts
            .iter()
            .filter_map(|part| match part {
                ContentPart::Text(_) => {
                    answers += 1;
                    Some((TextKind::Answer, answers - 1))
                }
                ContentPart::Reasoning { .. } => {
                    reasoning += 1;
                    Some((TextKind::Reasoning, reasoning - 1))
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            committed_parts, streamed,
            "the committed message yields the same (kind, ordinal) per part"
        );
    }

    /// The (kind, ordinal) of each text part started by these changes.
    fn started_parts(changes: Vec<ConversationChange>) -> Vec<(TextKind, u64)> {
        changes
            .into_iter()
            .filter_map(|change| match change {
                ConversationChange::TextStarted { target, kind } => Some((kind, target.ordinal())),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn committed_message_replaces_streamed_parts_in_place() {
        let session = session();
        let item = item_of(&session, "msg_1");
        let mut translator = LiveTranslator::default();
        translator.translate_live(&session, stream_start(Some("msg_1")));
        let streamed = translator.translate_live(&session, delta(0, "text", "Hel", None));
        drained(&mut translator, streamed);

        let commit = translator.translate(
            &session,
            &committed(
                5,
                "msg_1",
                vec![IrBlock::Text {
                    text: "Hello".to_owned(),
                }],
            ),
        );
        let changes = drained(&mut translator, commit);
        assert_eq!(
            changes.len(),
            1,
            "the commit is one replacement, no extra parts"
        );
        match &changes[0] {
            ConversationChange::EntryReplaced(entry) => {
                assert_eq!(entry.item(), &item, "same identity as the streamed parts");
            }
            other => panic!("expected EntryReplaced, got {other:?}"),
        }
    }

    #[test]
    fn tool_use_deltas_commit_and_output_produce_one_typed_tool() {
        let session = session();
        let item = item_of(&session, "msg_1");
        let message = message_of(&session, "msg_1");
        let mut translator = LiveTranslator::default();
        translator.translate_live(&session, stream_start(Some("msg_1")));

        let input =
            translator.translate_live(&session, delta(0, "tool_use", "{\"pa", Some("read_file")));
        let streamed = drained(&mut translator, input);
        assert!(
            matches!(
                streamed.first(),
                Some(ConversationChange::ToolInputStarted { target, name, kind })
                    if target.item() == &item
                        && target.message() == &message
                        && name == "read"
                        && *kind == tool_kind("read_file")
            ),
            "tool_use opens one streamed tool of the read_file kind: {streamed:?}"
        );
        assert!(
            matches!(
                streamed.get(1),
                Some(ConversationChange::ToolInputDelta { .. })
            ),
            "tool input deltas follow the start"
        );

        let commit = translator.translate(
            &session,
            &committed(
                5,
                "msg_1",
                vec![IrBlock::ToolCall {
                    id: "call_1".to_owned(),
                    name: "read_file".to_owned(),
                    input: serde_json::json!({"path": "a.rs"}),
                    input_raw: None,
                }],
            ),
        );
        drained(&mut translator, commit);

        let output = translator.translate_live(
            &session,
            LiveFrame::ToolOutput {
                tool_call_id: "call_1".to_owned(),
                data: "line\n".to_owned(),
            },
        );
        let output = drained(&mut translator, output);
        assert_eq!(output.len(), 1, "one output change: {output:?}");
        match &output[0] {
            ConversationChange::ToolOutputDelta { target, delta } => {
                assert_eq!(target.native(), "call_1");
                assert_eq!(target.item(), &item);
                assert_eq!(delta, "line\n");
            }
            other => panic!("expected ToolOutputDelta, got {other:?}"),
        }
    }

    #[test]
    fn live_output_for_a_call_nothing_names_is_diagnosed_at_turn_end() {
        let key = session();
        let mut translator = LiveTranslator::default();
        let output = translator.translate_live(
            &key,
            LiveFrame::ToolOutput {
                tool_call_id: "ghost".to_owned(),
                data: "tail\n".to_owned(),
            },
        );
        let mut before = vec![output];
        before.extend(translator.take_pending());
        assert!(
            !before
                .iter()
                .any(|event| matches!(event.change, ServerChange::SessionDiagnostic { .. })),
            "a call may still be named later, so no diagnostic yet: {before:?}"
        );

        let turn_end = TurnEndedPayload {
            turn_id: "t-1".to_owned(),
            reason: "end_turn".to_owned(),
            detail: None,
            wait: None,
        };
        let ended = translator.translate(
            &key,
            &Event {
                seq: 9,
                ts: "2026-01-01T00:00:00.000Z".to_owned(),
                kind: amaretto_proto::events::TURN_ENDED.to_owned(),
                payload: serde_json::to_value(turn_end).expect("payload serialises"),
            },
        );
        let mut after = vec![ended];
        after.extend(translator.take_pending());
        let diagnostics: Vec<&Diagnostic> = after
            .iter()
            .filter_map(|event| match &event.change {
                ServerChange::SessionDiagnostic { diagnostic, .. } => Some(diagnostic),
                _ => None,
            })
            .collect();
        assert_eq!(
            diagnostics.len(),
            1,
            "one diagnostic at turn end: {after:?}"
        );
        assert_eq!(diagnostics[0].kind(), "live-tool-output");
    }

    #[test]
    fn a_resource_kind_this_adapter_does_not_interpret_is_diagnosed() {
        let key = session();
        let mut translator = LiveTranslator::default();
        let started = translator.translate(
            &key,
            &Event {
                seq: 6,
                ts: "2026-01-01T00:00:00.000Z".to_owned(),
                kind: amaretto_proto::events::RESOURCE_STARTED.to_owned(),
                payload: serde_json::json!({"kind": "process", "id": "p-1", "name": "watch"}),
            },
        );
        assert!(
            matches!(started.change, ServerChange::ResourceChanged { .. }),
            "{:?}",
            started.change
        );
        let pending: Vec<ServerEvent> = translator.take_pending().into_iter().collect();
        assert!(
            pending.iter().any(|event| matches!(
                &event.change,
                ServerChange::SessionDiagnostic { diagnostic, .. }
                    if diagnostic.kind() == "resource-kind"
            )),
            "the unknown kind must leave a trace: {pending:?}"
        );
    }

    #[test]
    fn a_streamed_tool_reusing_a_committed_call_id_is_reported() {
        let key = session();
        let mut translator = LiveTranslator::default();
        let commit = translator.translate(
            &key,
            &committed(
                3,
                "msg_a",
                vec![IrBlock::ToolCall {
                    id: "call_1".to_owned(),
                    name: "read_file".to_owned(),
                    input: serde_json::json!({"path": "a.rs"}),
                    input_raw: None,
                }],
            ),
        );
        drained(&mut translator, commit);

        translator.translate_live(&key, stream_start(Some("msg_b")));
        let streamed = translator.translate_live(
            &key,
            LiveFrame::StreamDelta {
                block_index: 0,
                block_type: "tool_use".to_owned(),
                text: String::new(),
                tool_name: Some("read_file".to_owned()),
                tool_call_id: Some("call_1".to_owned()),
            },
        );
        let changes = drained(&mut translator, streamed);
        let reported = changes.iter().any(|change| {
            matches!(change, ConversationChange::Diagnostic(diagnostic)
                if diagnostic.kind() == "duplicate-tool-call-id")
        });
        assert!(
            reported,
            "a streamed call id already held by an earlier message is reported: {changes:?}"
        );
    }

    #[test]
    fn documented_resource_kinds_are_not_diagnosed() {
        for kind in ["proc", "worktree"] {
            let key = session();
            let mut translator = LiveTranslator::default();
            let started = translator.translate(
                &key,
                &Event {
                    seq: 6,
                    ts: "2026-01-01T00:00:00.000Z".to_owned(),
                    kind: amaretto_proto::events::RESOURCE_STARTED.to_owned(),
                    payload: serde_json::json!({"kind": kind, "id": "r-1", "name": "res"}),
                },
            );
            assert!(
                matches!(&started.change, ServerChange::ResourceChanged { kind: seen, .. } if seen == kind),
                "{:?}",
                started.change
            );
            let pending: Vec<ServerEvent> = translator.take_pending().into_iter().collect();
            assert!(
                pending.is_empty(),
                "documented kind {kind} needs no diagnostic: {pending:?}"
            );
        }
    }

    #[test]
    fn a_block_keeps_its_part_id_when_an_earlier_block_is_absent() {
        let session = session();
        let mut full = LiveTranslator::default();
        full.translate_live(&session, stream_start(Some("msg_1")));
        for (index, kind, text) in [(0, "text", "a"), (1, "thinking", "b")] {
            let event = full.translate_live(&session, delta(index, kind, text, None));
            drained(&mut full, event);
        }
        let event = full.translate_live(&session, delta(2, "text", "c", None));
        let full_changes = drained(&mut full, event);

        // An attach that never saw blocks 0 and 1: block 2 is the first text
        // part it knows about, so its per-kind ordinal restarts at 0.
        let mut attached = LiveTranslator::default();
        attached.translate_live(&session, stream_start(Some("msg_1")));
        let event = attached.translate_live(&session, delta(2, "text", "c", None));
        let attached_changes = drained(&mut attached, event);

        let identity_of = |changes: &[ConversationChange]| {
            changes
                .iter()
                .find_map(|change| match change {
                    ConversationChange::TextStarted { target, .. }
                    | ConversationChange::TextDelta { target, .. } => {
                        Some((target.part().clone(), target.ordinal()))
                    }
                    _ => None,
                })
                .expect("a text change")
        };
        let (full_part, full_ordinal) = identity_of(&full_changes);
        let (attached_part, attached_ordinal) = identity_of(&attached_changes);
        assert_eq!(
            full_part, attached_part,
            "the block's identity is its index"
        );
        assert_eq!((full_ordinal, attached_ordinal), (1, 0));
    }

    #[test]
    fn committed_block_ids_name_the_same_block_as_its_stream() {
        let session = session();
        let mut translator = LiveTranslator::default();
        translator.translate_live(&session, stream_start(Some("msg_1")));
        let streamed = translator.translate_live(&session, delta(2, "text", "c", None));
        let streamed_id = drained(&mut translator, streamed)
            .iter()
            .find_map(|change| match change {
                ConversationChange::TextStarted { target, .. }
                | ConversationChange::TextDelta { target, .. } => Some(target.part().clone()),
                _ => None,
            })
            .expect("a streamed text part");

        let blocks = vec![
            IrBlock::Text {
                text: "a".to_owned(),
            },
            IrBlock::Text {
                text: "b".to_owned(),
            },
            IrBlock::Text {
                text: "c".to_owned(),
            },
        ];
        let commit = translator.translate(&session, &committed(5, "msg_1", blocks));
        let changes = drained(&mut translator, commit);
        let ConversationChange::EntryReplaced(entry) = &changes[0] else {
            panic!("expected EntryReplaced, got {changes:?}")
        };
        let EntryContent::Assistant(content) = &entry.content else {
            panic!("expected assistant content")
        };
        assert_eq!(content.part_ids.len(), content.parts.len());
        assert_eq!(
            content.part_ids[2], streamed_id,
            "block 2 keeps its identity"
        );
    }

    #[test]
    fn thinking_after_text_starts_its_own_kind_ordinal() {
        let session = session();
        let mut translator = LiveTranslator::default();
        translator.translate_live(&session, stream_start(Some("msg_1")));
        let text = translator.translate_live(&session, delta(0, "text", "Hel", None));
        drained(&mut translator, text);

        let thinking = translator.translate_live(&session, delta(1, "thinking", "rea", None));
        let changes = drained(&mut translator, thinking);
        let ordinal = changes.iter().find_map(|change| match change {
            ConversationChange::TextStarted {
                target,
                kind: TextKind::Reasoning,
            } => Some(target.ordinal()),
            _ => None,
        });
        assert_eq!(
            ordinal,
            Some(0),
            "the first reasoning part is ordinal 0, not a gap after the text: {changes:?}"
        );
    }

    #[test]
    fn tool_call_id_on_the_delta_is_the_committed_tool_identity() {
        let session = session();
        let item = item_of(&session, "msg_1");
        let mut translator = LiveTranslator::default();
        translator.translate_live(&session, stream_start(Some("msg_1")));

        let input = translator.translate_live(
            &session,
            LiveFrame::StreamDelta {
                block_index: 0,
                block_type: "tool_use".to_owned(),
                text: "{\"pa".to_owned(),
                tool_name: Some("read_file".to_owned()),
                tool_call_id: Some("toolu_1".to_owned()),
            },
        );
        let streamed = drained(&mut translator, input);
        assert!(
            matches!(
                streamed.first(),
                Some(ConversationChange::ToolInputStarted { target, .. })
                    if target.native() == "toolu_1"
            ),
            "the streamed tool is keyed by the wire call id: {streamed:?}"
        );

        let output = translator.translate_live(
            &session,
            LiveFrame::ToolOutput {
                tool_call_id: "toolu_1".to_owned(),
                data: "line\n".to_owned(),
            },
        );
        let output = drained(&mut translator, output);
        assert!(
            matches!(
                output.as_slice(),
                [ConversationChange::ToolOutputDelta { target, delta }]
                    if target.native() == "toolu_1" && target.item() == &item && delta == "line\n"
            ),
            "running output lands on the streamed tool: {output:?}"
        );

        let commit = translator.translate(
            &session,
            &committed(
                5,
                "msg_1",
                vec![IrBlock::ToolCall {
                    id: "toolu_1".to_owned(),
                    name: "read_file".to_owned(),
                    input: serde_json::json!({"path": "a.rs"}),
                    input_raw: None,
                }],
            ),
        );
        let changes = drained(&mut translator, commit);
        match changes.as_slice() {
            [ConversationChange::EntryReplaced(entry)] => {
                assert_eq!(
                    entry.item(),
                    &item,
                    "the commit replaces the streamed entry"
                );
            }
            other => panic!("expected one EntryReplaced and no removal, got {other:?}"),
        }
    }

    #[test]
    fn live_output_after_commit_and_tool_started_reaches_the_committed_tool() {
        let session = session();
        let item = item_of(&session, "msg_live");
        let mut translator = LiveTranslator::default();
        translator.translate_live(&session, stream_start(Some("msg_live")));
        let input = translator.translate_live(
            &session,
            LiveFrame::StreamDelta {
                block_index: 0,
                block_type: "tool_use".to_owned(),
                text: "{\"pa".to_owned(),
                tool_name: Some("read_file".to_owned()),
                tool_call_id: Some("toolu_1".to_owned()),
            },
        );
        drained(&mut translator, input);
        let commit = translator.translate(
            &session,
            &committed(
                81,
                "msg_live",
                vec![IrBlock::ToolCall {
                    id: "toolu_1".to_owned(),
                    name: "read_file".to_owned(),
                    input: serde_json::json!({"path": "a.rs"}),
                    input_raw: None,
                }],
            ),
        );
        drained(&mut translator, commit);
        let started = translator.translate(
            &session,
            &Event {
                seq: 82,
                ts: "2026-01-01T00:00:00.000Z".to_owned(),
                kind: amaretto_proto::events::TOOL_STARTED.to_owned(),
                payload: serde_json::to_value(ToolStartedPayload {
                    tool_call_id: "toolu_1".to_owned(),
                    name: "read_file".to_owned(),
                    ui: amaretto_proto::events::ToolStartedUi {
                        subject: None,
                        description: None,
                        title: "Read".to_owned(),
                        summary: "a.rs".to_owned(),
                    },
                })
                .expect("payload serializes"),
            },
        );
        drained(&mut translator, started);
        let output = translator.translate_live(
            &session,
            LiveFrame::ToolOutput {
                tool_call_id: "toolu_1".to_owned(),
                data: "line1\n".to_owned(),
            },
        );
        let output = drained(&mut translator, output);
        assert!(
            matches!(
                output.as_slice(),
                [ConversationChange::ToolOutputDelta { target, delta }]
                    if target.native() == "toolu_1" && target.item() == &item && delta == "line1\n"
            ),
            "output after the commit lands on the committed tool: {output:?}"
        );
    }

    #[test]
    fn fallback_stream_removal_is_its_own_event_so_the_store_applies_it() {
        let session = session();
        let provisional = assistant_ids(&session, "stream-0")
            .expect("provisional identity is valid")
            .0;
        let mut translator = LiveTranslator::default();
        translator.translate_live(&session, stream_start(None));
        let text = translator.translate_live(&session, delta(0, "text", "Hello", None));
        drained(&mut translator, text);

        let commit = translator.translate(
            &session,
            &committed(
                7,
                "msg_9",
                vec![IrBlock::Text {
                    text: "Hello".to_owned(),
                }],
            ),
        );
        let mut events = vec![commit];
        events.extend(translator.take_pending());
        let conversation_events: Vec<&ConversationEvent> = events
            .iter()
            .filter_map(|event| event.content.as_ref())
            .filter_map(|update| update.event.as_ref().ok())
            .filter_map(|event| event.as_ref())
            .collect();
        let removal = conversation_events
            .iter()
            .find(|event| matches!(event.change(), ConversationChange::EntryRemoved(item) if item == &provisional))
            .expect("the provisional Hello is removed by the commit");
        assert!(
            removal.native_event().is_none(),
            "the removal shares the commit's event id, so the store drops it as a duplicate: {:?}",
            removal.change()
        );
    }

    #[test]
    fn stream_reset_removes_in_flight_parts() {
        let session = session();
        let item = item_of(&session, "msg_1");
        let mut translator = LiveTranslator::default();
        translator.translate_live(&session, stream_start(Some("msg_1")));
        let streamed = translator.translate_live(&session, delta(0, "text", "hi", None));
        drained(&mut translator, streamed);

        let reset = translator.translate_live(&session, LiveFrame::StreamReset);
        assert_eq!(
            drained(&mut translator, reset),
            vec![ConversationChange::EntryRemoved(item)],
            "a reset removes the in-flight message's parts"
        );
    }

    #[test]
    fn old_core_stream_without_message_id_uses_the_fallback() {
        let session = session();
        let mut translator = LiveTranslator::default();
        translator.translate_live(&session, stream_start(None));
        let streamed = translator.translate_live(&session, delta(0, "text", "Hi", None));
        let streamed_item = drained(&mut translator, streamed)
            .into_iter()
            .find_map(|change| match change {
                ConversationChange::TextDelta { target, .. } => Some(target.item().clone()),
                _ => None,
            })
            .expect("the streamed delta names a part");

        let commit = translator.translate(
            &session,
            &committed(
                5,
                "msg_9",
                vec![IrBlock::Text {
                    text: "Hi".to_owned(),
                }],
            ),
        );
        let changes = drained(&mut translator, commit);
        assert!(
            changes.contains(&ConversationChange::EntryRemoved(streamed_item)),
            "the provisional stream is removed once the next assistant-message names its id: {changes:?}"
        );
        assert!(
            changes.iter().any(|change| matches!(
                change,
                ConversationChange::EntryReplaced(entry)
                    if entry.item() == &item_of(&session, "msg_9")
            )),
            "the committed message lands under its own id"
        );
    }
}

#[cfg(test)]
mod stream_identity_tests {
    use super::identified_streaming_tests::committed;
    use super::*;

    fn session() -> SessionKey {
        SessionKey::new(
            identity::ServerId::new(),
            SessionId::try_new("ses_test").expect("valid session id"),
        )
    }

    #[test]
    fn a_declared_message_id_is_the_stream_identity() {
        assert_eq!(
            stream_identity(&session(), Some("msg_1"), 0),
            StreamIdentity::Declared("msg_1".to_owned()),
        );
    }

    #[test]
    fn an_unannounced_stream_gets_the_provisional_fallback() {
        assert_eq!(
            stream_identity(&session(), None, 3),
            StreamIdentity::Provisional("stream-3".to_owned()),
        );
    }

    #[test]
    fn an_invalid_message_id_falls_back_to_provisional() {
        assert_eq!(
            stream_identity(&session(), Some(""), 4),
            StreamIdentity::Provisional("stream-4".to_owned()),
        );
    }

    #[test]
    fn attach_mid_stream_seeds_parts_and_later_deltas_append() {
        let session = session();
        let item = ItemId::try_new(session.clone(), None, "msg_1").expect("item");
        let message = MessageId::try_new(session.clone(), "msg_1").expect("message");
        let live = amaretto_proto::live::LiveState {
            message_id: Some("msg_1".to_owned()),
            blocks: vec![amaretto_proto::live::LiveBlock {
                block_index: 0,
                block_type: "text".to_owned(),
                text: "Hel".to_owned(),
                tool_name: None,
                tool_call_id: None,
            }],
            ..Default::default()
        };
        let mut translator = LiveTranslator::default();
        let seeded: Vec<ConversationChange> = translator
            .seed_stream(&session, &live)
            .iter()
            .filter_map(|event| event.content.as_ref())
            .filter_map(|update| update.event.as_ref().ok())
            .filter_map(|event| event.as_ref())
            .map(|event| event.change().clone())
            .collect();
        assert_eq!(
            seeded,
            vec![
                ConversationChange::TextStarted {
                    target: PartTarget::new(
                        item.clone(),
                        Some(message.clone()),
                        block_part(&message, 0).expect("valid part id"),
                        0
                    )
                    .expect("same session"),
                    kind: harness_api::TextKind::Answer,
                },
                ConversationChange::TextFinalized {
                    target: PartTarget::new(
                        item.clone(),
                        Some(message.clone()),
                        block_part(&message, 0).expect("valid part id"),
                        0
                    )
                    .expect("same session"),
                    kind: harness_api::TextKind::Answer,
                    text: "Hel".to_owned(),
                },
            ],
        );

        let delta = translator.translate_live(
            &session,
            LiveFrame::StreamDelta {
                block_index: 0,
                block_type: "text".to_owned(),
                text: "lo".to_owned(),
                tool_name: None,
                tool_call_id: None,
            },
        );
        let update = delta.content.expect("a delta carries content");
        match update.event.expect("no error").expect("change").change() {
            ConversationChange::TextDelta { target, delta, .. } => {
                assert_eq!(target.item(), &item);
                assert_eq!(delta, "lo", "the seeded text is not repeated");
            }
            other => panic!("expected TextDelta, got {other:?}"),
        }
    }

    fn live_text(message_id: Option<&str>, text: &str) -> amaretto_proto::live::LiveState {
        amaretto_proto::live::LiveState {
            message_id: message_id.map(str::to_owned),
            blocks: vec![amaretto_proto::live::LiveBlock {
                block_index: 0,
                block_type: "text".to_owned(),
                text: text.to_owned(),
                tool_name: None,
                tool_call_id: None,
            }],
            ..Default::default()
        }
    }

    #[test]
    fn a_seed_for_a_committed_message_is_dropped() {
        let session = session();
        let mut translator = LiveTranslator::default();
        translator.translate(&session, &committed(90, "msg_1", Vec::new()));
        let seeded = translator.seed_stream(&session, &live_text(Some("msg_1"), "Hel"));
        assert!(
            seeded.is_empty(),
            "a stale attach snapshot must not reopen a committed message",
        );
    }

    #[test]
    fn a_seed_without_message_id_is_dropped_after_a_commit() {
        let session = session();
        let mut translator = LiveTranslator::default();
        translator.translate(&session, &committed(91, "msg_1", Vec::new()));
        let seeded = translator.seed_stream(&session, &live_text(None, "Hel"));
        assert!(seeded.is_empty());
    }

    #[test]
    fn a_seed_for_an_open_uncommitted_message_still_seeds() {
        let session = session();
        let mut translator = LiveTranslator::default();
        translator.translate(&session, &committed(92, "msg_1", Vec::new()));
        let seeded = translator.seed_stream(&session, &live_text(Some("msg_2"), "Hel"));
        assert!(
            !seeded.is_empty(),
            "a message that has not committed is still seeded",
        );
    }
}

#[cfg(test)]
mod background_result_tests {
    use super::*;

    fn note(outcome: Option<&str>) -> TurnNotePayload {
        TurnNotePayload {
            source: "subagent".to_owned(),
            reference: None,
            text: "Background agent error-handler (s) finished (done).".to_owned(),
            agent: Some("error-handler".to_owned()),
            sid: Some("s".to_owned()),
            outcome: outcome.map(str::to_owned),
        }
    }

    #[test]
    fn turn_ended_reasons_map_to_typed_outcomes() {
        let outcome = |reason: &str| amaretto_background(&note(Some(reason))).outcome;
        assert_eq!(
            outcome("end_turn"),
            harness_api::BackgroundOutcome::Succeeded
        );
        assert_eq!(outcome("error"), harness_api::BackgroundOutcome::Failed);
        assert_eq!(
            outcome("interrupted"),
            harness_api::BackgroundOutcome::Cancelled
        );
        assert_eq!(outcome("waiting"), harness_api::BackgroundOutcome::Running);
        assert_eq!(outcome("budget"), harness_api::BackgroundOutcome::Failed);
        assert_eq!(outcome("stuck"), harness_api::BackgroundOutcome::Failed);
        assert!(matches!(
            outcome("forked"),
            harness_api::BackgroundOutcome::Unknown(Some(_))
        ));
        assert!(matches!(
            amaretto_background(&note(None)).outcome,
            harness_api::BackgroundOutcome::Unknown(Some(_))
        ));
    }

    #[test]
    fn error_handler_child_that_succeeded_is_succeeded() {
        let result = amaretto_background(&note(Some("end_turn")));
        assert_eq!(result.agent, "error-handler");
        assert_eq!(result.outcome, harness_api::BackgroundOutcome::Succeeded);
        assert_eq!(result.session.as_deref(), Some("s"));
    }

    #[test]
    fn the_background_note_keys_by_the_child_session_its_launch_named() {
        // A recorded background launch: the adapter reads the child session
        // from the launch result, and the child's turn note carries the same sid.
        let launch = r#"{"tool_call_id":"call_1","name":"agent","content":"Started background agent error-handler (s).","is_error":false,"blob":null,"synthetic":false,"duration_ms":3,"ui":{"summary":"started s","body_kind":"none","body":"","child_session":"s","background":true}}"#;
        let payload: ToolResultPayload =
            serde_json::from_str(launch).expect("the recorded launch is a tool-result");
        let launched = delegate_result(&payload).expect("a background launch carries facts");
        let finished = amaretto_background(&note(Some("end_turn")));
        assert_eq!(launched.child_session, finished.session);
        assert_eq!(
            amaretto_background(&note(Some("waiting"))).outcome,
            harness_api::BackgroundOutcome::Running,
            "a child still busy reports running, so its launch row stays running",
        );
        assert_eq!(
            amaretto_background(&note(Some("error"))).outcome,
            harness_api::BackgroundOutcome::Failed,
        );
    }
}

#[cfg(test)]
mod streamed_input_tests {
    use super::*;

    #[test]
    fn a_streamed_delegate_call_settles_with_its_named_input() {
        let raw = r#"{"description":"Audit the scout crate","subagent_type":"explore"}"#;
        let mut tool = ToolCall {
            input_target: Default::default(),
            delegate: None,
            title: None,
            summary: None,
            kind: ToolKind::Delegate,
            id: "c1".to_owned(),
            name: "agent".to_owned(),
            executed: false,
            state: ToolState::Streaming {
                input: raw.to_owned(),
            },
            time: ConversationTime::default(),
            children: Vec::new(),
            changes: Vec::new(),
        };
        settle_tool(&mut tool, false, "done", DataValue::Null);
        let DataValue::Object(fields) = tool_input_of(&tool) else {
            panic!("a settled JSON argument must be an object input")
        };
        assert_eq!(
            fields.get("description"),
            Some(&DataValue::Text("Audit the scout crate".to_owned()))
        );
        assert_eq!(
            streamed_input("not json"),
            DataValue::Text("not json".to_owned()),
            "text that is not an object stays text"
        );
    }
}
