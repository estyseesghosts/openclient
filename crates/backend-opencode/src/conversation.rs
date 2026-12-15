use std::collections::BTreeMap;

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

fn tool(value: wire::ToolPart, raw: Option<&Value>) -> Result<domain::ToolCall, TranslationError> {
    let raw_state = raw.and_then(|raw| raw.get("state"));
    let state = match value.state {
        wire::ToolState::Streaming { input } => domain::ToolState::Streaming { input },
        wire::ToolState::Running(state) => domain::ToolState::Running {
            input: owned_data(state.input)?,
            metadata: owned_data(state.metadata)?,
        },
        wire::ToolState::Completed(state) => domain::ToolState::Completed {
            input: owned_data(state.input)?,
            content: contents(
                state.content,
                raw_state.and_then(|state| state.get("content")),
            ),
            metadata: owned_data(state.metadata)?,
        },
        wire::ToolState::Error(state) => domain::ToolState::Error {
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
    Ok(domain::ToolCall {
        id: value.id,
        name: value.name,
        executed: value.executed,
        state,
        time: time(value.time),
        children: Vec::new(),
    })
}

fn assistant(
    value: wire::AssistantMessage,
    raw: &Value,
) -> Result<domain::AssistantContent, TranslationError> {
    let parts = value
        .content
        .into_iter()
        .enumerate()
        .map(|(index, part)| {
            let raw = raw.get("content").and_then(|content| content.get(index));
            Ok(match part {
                wire::AssistantPart::Text(value) => domain::ContentPart::Text(value.text),
                wire::AssistantPart::Reasoning(value) => domain::ContentPart::Reasoning {
                    text: value.text,
                    created: value.time.map(|time| time.created),
                    completed: value.time.and_then(|time| time.completed),
                },
                wire::AssistantPart::Tool(value) => {
                    domain::ContentPart::Tool(Box::new(tool(value, raw)?))
                }
                wire::AssistantPart::Unknown => {
                    domain::ContentPart::Unknown(raw.map(|raw| diagnostic("assistant-part", raw)))
                }
            })
        })
        .collect::<Result<_, TranslationError>>()?;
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

/// Decodes an individual raw history row before wire `Unknown` variants lose
/// their original data. Input order is retained by the caller.
pub fn decode_history_entry(
    session: &SessionKey,
    raw: &Value,
) -> Result<HistoryEntry, TranslationError> {
    let message: wire::Message = serde::Deserialize::deserialize(raw)?;
    let (id, timestamp, content) = match message {
        wire::Message::Unknown => return Ok(HistoryEntry::Diagnostic(diagnostic("message", raw))),
        wire::Message::User(m) => (
            m.id,
            m.time,
            domain::EntryContent::User {
                text: m.text,
                attachments: m
                    .files
                    .into_iter()
                    .map(owned_data)
                    .collect::<Result<_, _>>()?,
            },
        ),
        wire::Message::Synthetic(m) => (
            m.id,
            m.time,
            domain::EntryContent::Synthetic {
                text: m.text,
                description: m.description,
            },
        ),
        wire::Message::System(m) => (
            m.id,
            m.time,
            domain::EntryContent::System {
                text: m.text,
                description: m.description,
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
            domain::EntryContent::Assistant(Box::new(assistant(m, raw)?)),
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
pub fn item_id(
    session: &SessionKey,
    message: &identity::MessageId,
) -> Result<domain::ItemId, TranslationError> {
    let message = domain::MessageId::from_upstream(session.clone(), message);
    Ok(domain::ItemId::from_message(&message))
}

/// Decodes one row of a `sandcat.transcript.v1` export, which stored raw
/// OpenCode messages.
pub fn decode_legacy_row(session: &SessionKey, row: &Value) -> Result<HistoryEntry, String> {
    decode_history_entry(session, row).map_err(|error| error.to_string())
}

/// Translate raw rows. A malformed known row fails the whole page, as a typed
/// decode of the page did before extraction.
pub fn decode_history(
    session: &SessionKey,
    rows: &[Value],
) -> Result<DecodedHistory, TranslationError> {
    rows.iter()
        .map(|row| decode_history_entry(session, row))
        .collect()
}

fn part_target(
    server: ServerId,
    session: &SessionId,
    message: &identity::MessageId,
    ordinal: u64,
) -> Result<domain::PartTarget, TranslationError> {
    let message =
        domain::MessageId::from_upstream(SessionKey::new(server, session.clone()), message);
    let item = domain::ItemId::from_message(&message);
    domain::PartTarget::new(item, Some(message), ordinal)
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

/// Translate transcript events. Other known event families return `None` and
/// remain the responsibility of their own capability; unknown events become
/// bounded diagnostics. Malformed known events return an error for repair.
pub fn translate_event(
    server: ServerId,
    envelope: &protocol_v2::EventEnvelope,
) -> Result<Option<domain::ConversationEvent>, TranslationError> {
    let event = envelope.decode()?;
    translate_decoded_event(server, envelope, &event)
}

pub(crate) fn translate_decoded_event(
    server: ServerId,
    envelope: &protocol_v2::EventEnvelope,
    event: &DecodedEvent,
) -> Result<Option<domain::ConversationEvent>, TranslationError> {
    let (session, change) = match event {
        DecodedEvent::TextStarted {
            session_id,
            message_id,
            ordinal,
        } => (
            session_id,
            domain::ConversationChange::TextStarted {
                target: part_target(server, session_id, message_id, *ordinal)?,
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
                target: part_target(server, session_id, message_id, *ordinal)?,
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
                target: part_target(server, session_id, message_id, *ordinal)?,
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
                target: part_target(server, session_id, message_id, *ordinal)?,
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
                target: part_target(server, session_id, message_id, *ordinal)?,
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
                target: part_target(server, session_id, message_id, *ordinal)?,
                kind: domain::TextKind::Reasoning,
                text: text.clone(),
            },
        ),
        DecodedEvent::ToolInputStarted {
            session_id,
            message_id,
            tool_call_id,
            name,
        } => (
            session_id,
            domain::ConversationChange::ToolInputStarted {
                target: tool_target(server, session_id, message_id, tool_call_id)?,
                name: name.clone(),
            },
        ),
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
        } => (
            session_id,
            domain::ConversationChange::ToolProgress {
                target: tool_target(server, session_id, message_id, tool_call_id)?,
                metadata: data(metadata)?,
            },
        ),
        DecodedEvent::ToolSucceeded {
            session_id,
            message_id,
            tool_call_id,
            content,
            executed,
        } => (
            session_id,
            domain::ConversationChange::ToolSucceeded {
                target: tool_target(server, session_id, message_id, tool_call_id)?,
                content: contents(content.iter().cloned(), envelope.data.get("content")),
                executed: *executed,
            },
        ),
        DecodedEvent::ToolFailed {
            session_id,
            message_id,
            tool_call_id,
            error: failure,
            content,
            executed,
        } => (
            session_id,
            domain::ConversationChange::ToolFailed {
                target: tool_target(server, session_id, message_id, tool_call_id)?,
                error: error(failure),
                content: contents(content.iter().cloned(), envelope.data.get("content")),
                executed: *executed,
            },
        ),
        DecodedEvent::Unknown { .. } => {
            // Unknown events need not carry a session ID. Do not invent one.
            let raw = serde_json::to_value(envelope).map_err(TranslationError::EventDiagnostic)?;
            let change = domain::ConversationChange::Diagnostic(diagnostic(&envelope.kind, &raw));
            return domain::ConversationEvent::new(None, change)
                .map(Some)
                .map_err(|error| TranslationError::Identity(error.to_string()));
        }
        _ => return Ok(None),
    };
    let id = domain::NativeEventId::try_new(SessionKey::new(server, session.clone()), &envelope.id)
        .map_err(|error| TranslationError::Identity(error.to_string()))?;
    domain::ConversationEvent::new(Some(id), change)
        .map(Some)
        .map_err(|error| TranslationError::Identity(error.to_string()))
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
        let event = translate_event(server, &envelope).unwrap().unwrap();
        assert!(
            matches!(event.change(), domain::ConversationChange::TextFinalized { target, kind: domain::TextKind::Answer, text } if target.ordinal() == 2 && target.item().session().server() == server && text == "final")
        );
        assert_eq!(event.native_event().unwrap().native(), "evt_1");
        let other = translate_event(ServerId::new(), &envelope)
            .unwrap()
            .unwrap();
        assert_ne!(event.native_event(), other.native_event());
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
                translate_event(server, &envelope).unwrap().is_some(),
                "missing {kind}"
            );
        }
    }

    #[test]
    fn other_capabilities_and_malformed_known_events_are_distinct() {
        let server = ServerId::new();
        let known: protocol_v2::EventEnvelope = serde_json::from_value(
            json!({"id":"evt_1", "type":"session.idle", "data":{"sessionID":"ses_test"}}),
        )
        .unwrap();
        assert!(translate_event(server, &known).unwrap().is_none());
        let malformed: protocol_v2::EventEnvelope = serde_json::from_value(
            json!({"id":"evt_1", "type":"session.text.delta", "data":{"delta":"x"}}),
        )
        .unwrap();
        assert!(translate_event(server, &malformed).is_err());
        let unknown: protocol_v2::EventEnvelope = serde_json::from_value(
            json!({"id":"evt_1", "type":"session.future", "data":{"detail":"retained"}}),
        )
        .unwrap();
        let result = translate_event(server, &unknown).unwrap().unwrap();
        assert!(
            matches!(result.change(), domain::ConversationChange::Diagnostic(detail) if detail.excerpt().contains("retained"))
        );
    }
}
