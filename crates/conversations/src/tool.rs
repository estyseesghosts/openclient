//! Tool-call state machine.
//!
//! Every tool event reaches the store through [`apply`], so the legal
//! transitions are written in one place:
//!
//! - `Streaming` -> `Running` (call), `Completed` or `Error` (settle).
//! - `Running` -> `Running` (progress, output, and a repeated call that
//!   refreshes the input), `Completed` or `Error` (settle).
//! - `Completed` and `Error` are terminal. Any event on them is dropped.
//!
//! An event the current state cannot accept changes nothing and yields a
//! [`ToolTransition::Dropped`] diagnostic. Settling a streamed tool keeps its
//! streamed input: JSON is parsed into [`DataValue`], and text that does not
//! parse is kept verbatim as [`DataValue::Text`].

use std::collections::BTreeMap;

use harness_api::ContentError;
use harness_api::DataValue;
use harness_api::DelegateLaunch;
use harness_api::Diagnostic;
use harness_api::FileDiff;
use harness_api::ToolCall;
use harness_api::ToolContent;
use harness_api::ToolOutput;
use harness_api::ToolState;

use crate::error::ConversationError;
use crate::event::append_tool_output;
use crate::event::check_streamed_growth;

/// Diagnostic kind recorded for every event the state machine drops.
pub(crate) const DROPPED_KIND: &str = "tool-transition-dropped";

/// One tool event, with its target already resolved to a tool.
pub(crate) enum ToolEvent<'a> {
    /// `ToolInputStarted`: creates nothing here; accepted only while streaming.
    Started,
    /// `ToolInputDelta` (`replace` false) or `ToolInputFinalized` (`replace`
    /// true) for a streaming tool.
    Input { text: &'a str, replace: bool },
    /// `ToolCalled`: the tool starts running with the given input.
    Called {
        input: &'a DataValue,
        executed: bool,
    },
    /// `ToolProgress`: running metadata and file changes replace the old ones.
    Progress {
        metadata: &'a DataValue,
        changes: &'a [FileDiff],
        title: Option<&'a str>,
    },
    /// `ToolDelegate`: the launch facts of a delegate call, in any state.
    Delegate { delegate: &'a DelegateLaunch },
    /// `ToolOutputDelta`: streamed output while running.
    Output { delta: &'a str },
    /// `ToolSucceeded`: the tool completes. A `Some` summary replaces the stored one.
    Succeeded {
        content: &'a [ToolContent],
        executed: bool,
        summary: Option<&'a str>,
    },
    /// `ToolFailed`: the tool settles as an error. Same summary rule as `Succeeded`.
    Failed {
        error: &'a ContentError,
        content: &'a [ToolContent],
        executed: bool,
        summary: Option<&'a str>,
    },
}

impl ToolEvent<'_> {
    /// The wire-level event name, used in diagnostics.
    fn name(&self) -> &'static str {
        match self {
            Self::Started => "ToolInputStarted",
            Self::Input { replace: true, .. } => "ToolInputFinalized",
            Self::Input { replace: false, .. } => "ToolInputDelta",
            Self::Called { .. } => "ToolCalled",
            Self::Progress { .. } => "ToolProgress",
            Self::Delegate { .. } => "ToolDelegate",
            Self::Output { .. } => "ToolOutputDelta",
            Self::Succeeded { .. } => "ToolSucceeded",
            Self::Failed { .. } => "ToolFailed",
        }
    }

    /// The `executed` flag the event carries, if any.
    fn executed(&self) -> Option<bool> {
        match self {
            Self::Called { executed, .. }
            | Self::Succeeded { executed, .. }
            | Self::Failed { executed, .. } => Some(*executed),
            _ => None,
        }
    }
}

/// What applying one tool event did.
#[must_use]
pub(crate) enum ToolTransition {
    /// The tool changed.
    Changed,
    /// The event was valid but left the tool as it was.
    Unchanged,
    /// The event is impossible in the tool's current state and was dropped.
    /// The caller records the diagnostic.
    Dropped(Diagnostic),
}

/// Applies one event to `tool`. `entry_total` is the streamed byte total of
/// the owning entry; it is read only for input events.
pub(crate) fn apply(
    tool: &mut ToolCall,
    event: ToolEvent<'_>,
    entry_total: usize,
) -> Result<ToolTransition, ConversationError> {
    match event {
        ToolEvent::Input { text, replace } => apply_input(tool, text, replace, entry_total),
        ToolEvent::Started => Ok(match &tool.state {
            ToolState::Streaming { .. } => ToolTransition::Unchanged,
            other => dropped(tool, ToolEvent::Started.name(), other),
        }),
        ToolEvent::Delegate { delegate } => Ok(apply_delegate(tool, delegate)),
        event => Ok(apply_by_value(tool, event)),
    }
}

/// Stores a delegate call's launch facts. Every state accepts them, since they
/// describe the call rather than its run, and an unchanged value reports no
/// change.
fn apply_delegate(tool: &mut ToolCall, delegate: &DelegateLaunch) -> ToolTransition {
    if tool.delegate.as_ref() == Some(delegate) {
        return ToolTransition::Unchanged;
    }
    tool.delegate = Some(delegate.clone());
    ToolTransition::Changed
}

/// Input text only grows a streaming tool, or replaces its whole text when
/// finalized. Every other state drops it.
fn apply_input(
    tool: &mut ToolCall,
    text: &str,
    replace: bool,
    entry_total: usize,
) -> Result<ToolTransition, ConversationError> {
    let name = if replace {
        "ToolInputFinalized"
    } else {
        "ToolInputDelta"
    };
    let state_name = state_label(&tool.state);
    let ToolState::Streaming { input } = &mut tool.state else {
        return Ok(dropped_named(&tool.id, name, state_name));
    };
    if replace {
        if input == text {
            return Ok(ToolTransition::Unchanged);
        }
        check_streamed_growth(entry_total, input.len(), text.len())?;
        input.clear();
        input.push_str(text);
        return Ok(ToolTransition::Changed);
    }
    if text.is_empty() {
        return Ok(ToolTransition::Unchanged);
    }
    check_streamed_growth(entry_total, input.len(), input.len() + text.len())?;
    input.push_str(text);
    Ok(ToolTransition::Changed)
}

/// Applies the events that replace or update the state wholesale. The state
/// is moved out, transformed, and put back, so a settle keeps the streamed
/// or running input instead of rebuilding it from nothing.
fn apply_by_value(tool: &mut ToolCall, event: ToolEvent<'_>) -> ToolTransition {
    let name = event.name();
    let state_name = state_label(&tool.state);
    let executed = event.executed();
    let settle_summary = match &event {
        ToolEvent::Succeeded { summary, .. } | ToolEvent::Failed { summary, .. } => *summary,
        _ => None,
    };
    let current = std::mem::replace(&mut tool.state, ToolState::Unknown(None));
    let (next, transition) = match (current, event) {
        (ToolState::Streaming { .. }, ToolEvent::Called { input: called, .. }) => (
            ToolState::Running {
                input: called.clone(),
                metadata: DataValue::Null,
                output: None,
            },
            ToolTransition::Changed,
        ),
        (
            ToolState::Running {
                input,
                metadata,
                output,
            },
            ToolEvent::Called { input: called, .. },
        ) => {
            let changed = input != *called;
            (
                ToolState::Running {
                    input: if changed { called.clone() } else { input },
                    metadata,
                    output,
                },
                if changed {
                    ToolTransition::Changed
                } else {
                    ToolTransition::Unchanged
                },
            )
        }
        (
            ToolState::Running {
                input,
                metadata,
                output,
            },
            ToolEvent::Progress {
                metadata: next_metadata,
                changes,
                title,
            },
        ) => {
            let metadata_differs = metadata != *next_metadata;
            let changes_differ = tool.changes != changes;
            if changes_differ {
                tool.changes = changes.to_vec();
            }
            let display_differs = tool.title.as_deref() != title;
            if display_differs {
                tool.title = title.map(str::to_owned);
            }
            let metadata = if metadata_differs {
                next_metadata.clone()
            } else {
                metadata
            };
            (
                ToolState::Running {
                    input,
                    metadata,
                    output,
                },
                if metadata_differs || changes_differ || display_differs {
                    ToolTransition::Changed
                } else {
                    ToolTransition::Unchanged
                },
            )
        }
        (
            ToolState::Running {
                input,
                metadata,
                mut output,
            },
            ToolEvent::Output { delta },
        ) => {
            let changed = append_tool_output(&mut output, delta);
            (
                ToolState::Running {
                    input,
                    metadata,
                    output,
                },
                if changed {
                    ToolTransition::Changed
                } else {
                    ToolTransition::Unchanged
                },
            )
        }
        (ToolState::Streaming { input }, ToolEvent::Succeeded { content, .. }) => (
            ToolState::Completed {
                input: parse_streamed_input(input),
                content: content.to_vec(),
                metadata: DataValue::Null,
                output: None,
            },
            ToolTransition::Changed,
        ),
        (
            ToolState::Running {
                input,
                metadata,
                output,
            },
            ToolEvent::Succeeded { content, .. },
        ) => (
            ToolState::Completed {
                input,
                content: content.to_vec(),
                metadata,
                output: settled_output(output),
            },
            ToolTransition::Changed,
        ),
        (ToolState::Streaming { input }, ToolEvent::Failed { error, content, .. }) => (
            ToolState::Error {
                input: parse_streamed_input(input),
                error: error.clone(),
                content: content.to_vec(),
                metadata: DataValue::Null,
                output: None,
            },
            ToolTransition::Changed,
        ),
        (
            ToolState::Running {
                input,
                metadata,
                output,
            },
            ToolEvent::Failed { error, content, .. },
        ) => (
            ToolState::Error {
                input,
                error: error.clone(),
                content: content.to_vec(),
                metadata,
                output: settled_output(output),
            },
            ToolTransition::Changed,
        ),
        // Every other pairing is impossible, including any event on a
        // terminal state. Put the untouched state back.
        (state, _) => {
            let transition = dropped_named(&tool.id, name, state_name);
            (state, transition)
        }
    };
    tool.state = next;
    tool.input_target = harness_api::ToolInputTarget::from_state(&tool.state);
    if !matches!(transition, ToolTransition::Dropped(_)) {
        if let Some(executed) = executed {
            tool.executed = executed;
        }
        if let Some(summary) = settle_summary {
            tool.summary = Some(summary.to_owned());
        }
    }
    transition
}

/// Streamed input settles as JSON when it parses, and as raw text when it does
/// not, so a settle never discards what the stream carried.
fn parse_streamed_input(raw: String) -> DataValue {
    // A stream that never sent input has absent input, not an empty string.
    if raw.is_empty() {
        return DataValue::Null;
    }
    match serde_json::from_str::<serde_json::Value>(&raw) {
        Ok(value) => data_from_json(value),
        Err(_) => DataValue::Text(raw),
    }
}

fn data_from_json(value: serde_json::Value) -> DataValue {
    match value {
        serde_json::Value::Null => DataValue::Null,
        serde_json::Value::Bool(flag) => DataValue::Boolean(flag),
        serde_json::Value::Number(number) => number
            .as_i64()
            .map(DataValue::Signed)
            .or_else(|| number.as_u64().map(DataValue::Unsigned))
            .or_else(|| number.as_f64().map(DataValue::Float))
            .unwrap_or(DataValue::Null),
        serde_json::Value::String(text) => DataValue::Text(text),
        serde_json::Value::Array(items) => {
            DataValue::Sequence(items.into_iter().map(data_from_json).collect())
        }
        serde_json::Value::Object(fields) => DataValue::Object(
            fields
                .into_iter()
                .map(|(key, value)| (key, data_from_json(value)))
                .collect::<BTreeMap<String, DataValue>>(),
        ),
    }
}

/// Output a settled tool keeps: what it accumulated while running, no longer
/// streaming.
fn settled_output(output: Option<ToolOutput>) -> Option<ToolOutput> {
    output.map(|output| ToolOutput {
        streaming: false,
        ..output
    })
}

fn state_label(state: &ToolState) -> &'static str {
    match state {
        ToolState::Streaming { .. } => "streaming",
        ToolState::Running { .. } => "running",
        ToolState::Completed { .. } => "completed",
        ToolState::Error { .. } => "error",
        ToolState::Unknown(_) => "unknown",
    }
}

fn dropped(tool: &ToolCall, event: &'static str, state: &ToolState) -> ToolTransition {
    dropped_named(&tool.id, event, state_label(state))
}

/// Builds the diagnostic for a dropped event. The excerpt is bounded to the
/// diagnostic field limit; the tool id comes from the wire and is untrusted.
fn dropped_named(tool_id: &str, event: &str, state: &str) -> ToolTransition {
    let full = format!("{event} dropped on {state} tool {tool_id}");
    let limit = Diagnostic::MAX_FIELD_BYTES;
    let truncated = full.len() > limit;
    let mut end = full.len().min(limit);
    while !full.is_char_boundary(end) {
        end -= 1;
    }
    // `end` is at most the field limit, so the constructor cannot reject it.
    let diagnostic = Diagnostic::new(DROPPED_KIND.to_owned(), full[..end].to_owned(), truncated)
        .expect("dropped-transition excerpt is bounded to the diagnostic field limit");
    ToolTransition::Dropped(diagnostic)
}
