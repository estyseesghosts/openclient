//! Shared transcript fixture and semantic conformance trace.
//!
//! Both renderers replay the same redacted canonical messages through
//! [`ConversationStore`] and this projector, then compare the trace returned by
//! [`replay`]. Pixel metrics stay renderer-specific; semantic ordering,
//! identity and revisions must not diverge.

use std::sync::Arc;

use conversations::ConversationStore;
use harness_api::AssistantContent;
use harness_api::ContentPart;
use harness_api::ConversationEntry;
use harness_api::ConversationTime;
use harness_api::DataValue;
use harness_api::EntryContent;
use harness_api::ItemId;
use harness_api::MessageId;
use harness_api::ObservedModel;
use harness_api::ToolCall;
use harness_api::ToolContent;
use harness_api::ToolState;
use harness_api::TurnOutcome;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;

use crate::ItemKind;
use crate::Projection;
use crate::TranscriptItem;

/// Fixed identity for the shared fixture. Tests are deterministic across
/// renderers because both decode the same UUID spelling.
pub(crate) const FIXTURE_SERVER_ID: &str = "11111111-1111-4111-8111-111111111111";
/// Fixed upstream session identity for the shared fixture.
pub(crate) const FIXTURE_SESSION_ID: &str = "ses_conformance";

/// Builds the qualified fixture session.
///
/// # Panics
///
/// Panics if either fixture constant stops parsing. Both are literals that parse today.
#[must_use]
pub fn fixture_session() -> SessionKey {
    let server = FIXTURE_SERVER_ID
        .parse::<ServerId>()
        .expect("the fixture UUID is a compile-time constant");
    let session = SessionId::try_new(FIXTURE_SESSION_ID).expect("the fixture session ID is static");
    SessionKey::new(server, session)
}

/// Redacted canonical messages for renderer conformance.
///
/// The content is synthetic: no real prompt, credential or tool output is
/// copied into fixtures. It intentionally contains a reasoning part, prose and
/// a folded tool run. The trailing idle marker is reconciled but emits no row.
///
/// # Errors
///
/// Returns `Err` with the message of the first fixture entry whose identity or content fails to build.
pub fn fixture_messages() -> Result<Vec<ConversationEntry>, String> {
    let session = fixture_session();
    let entry = |id: &str, created: f64, completed: Option<f64>, content| {
        let item = ItemId::try_new(session.clone(), None, id).map_err(|e| e.to_string())?;
        let message = MessageId::try_new(session.clone(), id).map_err(|e| e.to_string())?;
        ConversationEntry::new(
            item,
            Some(message),
            ConversationTime {
                created: Some(created),
                completed,
                ..ConversationTime::default()
            },
            content,
        )
        .map_err(|e| e.to_string())
    };
    let model = || {
        Some(ObservedModel {
            provider: "fixture".into(),
            model: "fixture-model".into(),
            variant: None,
        })
    };
    let tool = |kind: harness_api::ToolKind,
                id: &str,
                name: &str,
                key: &str,
                value: &str,
                output: &str,
                created,
                completed| {
        ContentPart::Tool(Box::new(ToolCall {
            delegate: None,
            input_target: Default::default(),
            title: None,
            summary: None,
            kind,
            id: id.into(),
            name: name.into(),
            executed: true,
            time: ConversationTime {
                created: Some(created),
                completed: Some(completed),
                ..ConversationTime::default()
            },
            state: ToolState::Completed {
                output: None,
                input: DataValue::Object(
                    [(key.into(), DataValue::Text(value.into()))]
                        .into_iter()
                        .collect(),
                ),
                content: vec![ToolContent::Text(output.into())],
                metadata: DataValue::Null,
            },
            children: Vec::new(),
            changes: Vec::new(),
        }))
    };
    let assistant = |parts| {
        EntryContent::Assistant(Box::new(AssistantContent {
            part_ids: Vec::new(),
            agent: Some("build".into()),
            model: model(),
            parts,
            finish: None,
            raw_finish: None,
            error: None,
            cost: None,
            usage: None,
        }))
    };
    Ok(vec![
        entry(
            "msg_user",
            1.0,
            None,
            EntryContent::User {
                text: "Show the conformance fixture.".into(),
                attachments: vec![],
            },
        )?,
        entry(
            "msg_assistant",
            2.0,
            Some(4.0),
            assistant(vec![
                ContentPart::Reasoning {
                    text: "The fixture has one folded tool run.".into(),
                    created: None,
                    completed: None,
                },
                ContentPart::Text("The fixture answer stays short.".into()),
                tool(
                    harness_api::ToolKind::Read,
                    "call_read",
                    "read",
                    "path",
                    "fixture.txt",
                    "fixture text",
                    3.0,
                    4.0,
                ),
            ]),
        )?,
        entry(
            "msg_tools",
            5.0,
            Some(6.0),
            assistant(vec![tool(
                harness_api::ToolKind::Search,
                "call_grep",
                "grep",
                "pattern",
                "fixture",
                "one match",
                5.0,
                6.0,
            )]),
        )?,
        entry(
            "msg_idle",
            7.0,
            None,
            EntryContent::Idle {
                outcome: TurnOutcome::Succeeded,
                error: None,
            },
        )?,
    ])
}

/// Stable label for one semantic row family.
#[must_use]
pub(crate) const fn kind_label(kind: ItemKind) -> &'static str {
    match kind {
        ItemKind::UserText => "user",
        ItemKind::AssistantText => "text",
        ItemKind::Reasoning => "reasoning",
        ItemKind::Tool => "tool",
        ItemKind::ToolGroup => "tool_group",
        ItemKind::Shell => "shell",
        ItemKind::System => "system",
        ItemKind::Skill => "skill",
        ItemKind::Compaction => "compaction",
        ItemKind::Marker => "marker",
    }
}

/// Expected semantic row order for the shared fixture.
#[must_use]
pub const fn expected_shape() -> &'static [&'static str] {
    // Projection emits one item per tool call, so the fixture's two calls in
    // one message are two items. Presentation groups them.
    &["user", "reasoning", "text", "tool_group", "tool_group"]
}

/// A renderer-independent trace of the projected transcript.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConformanceTrace {
    /// Semantic row families in transcript order.
    pub shape: Vec<&'static str>,
    /// Stable identities in transcript order, encoded as strings.
    pub ids: Vec<String>,
    /// Content revisions paired with the ids.
    pub revisions: Vec<u64>,
}

/// A fault injected into playback before authoritative reconciliation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PlaybackFault {
    /// Repeat one message in the transient page.
    Duplicate { index: usize, times: usize },
    /// Move one message to another position in the transient page.
    Reorder { from: usize, to: usize },
}

/// Replays canonical messages into a fresh store and projection.
///
/// Faults are applied to a transient page first; the authoritative page is
/// applied last, modelling the reconciliation every renderer must perform
/// after duplicates or reordering. This function never reads a network or a
/// renderer widget.
///
/// # Errors
///
/// Returns `Err` if a playback fault names an index outside `messages`, or if an entry's identity or content cannot be rebuilt; the error is the message of the failing conversion.
pub fn replay(
    messages: Vec<ConversationEntry>,
    faults: &[PlaybackFault],
) -> Result<ConformanceTrace, String> {
    let session = fixture_session();
    let mut store = ConversationStore::new(session.clone());

    let mut transient = messages.clone();
    for fault in faults {
        match *fault {
            PlaybackFault::Duplicate { index, times } => {
                let Some(message) = transient.get(index).cloned() else {
                    return Err("fault index is out of range".to_owned());
                };
                for _ in 0..times {
                    transient.push(message.clone());
                }
            }
            PlaybackFault::Reorder { from, to } => {
                if from >= transient.len() || to >= transient.len() {
                    return Err("fault index is out of range".to_owned());
                }
                let message = transient.remove(from);
                transient.insert(to, message);
            }
        }
    }
    {
        let ticket = store.snapshot_ticket();
        store
            .apply_snapshot(ticket, transient)
            .map_err(|error| error.to_string())?;
    }
    {
        let ticket = store.snapshot_ticket();
        store
            .apply_snapshot(ticket, messages)
            .map_err(|error| error.to_string())?;
    }

    let mut projection = Projection::new(session);
    projection.refresh(&store);
    Ok(trace(projection.items()))
}

/// Converts projected rows into a comparable trace.
#[must_use]
pub fn trace(items: &[Arc<TranscriptItem>]) -> ConformanceTrace {
    ConformanceTrace {
        shape: items.iter().map(|item| kind_label(item.kind)).collect(),
        ids: items
            .iter()
            .map(|item| item.id.as_str().to_owned())
            .collect(),
        revisions: items.iter().map(|item| item.content_rev).collect(),
    }
}

/// Reports any difference between a renderer trace and the canonical fixture.
///
/// # Panics
///
/// Panics if the canonical fixture fails to decode or its canonical replay fails. Both are fixed inputs.
#[must_use]
pub fn conformance_errors(actual: &ConformanceTrace) -> Vec<String> {
    let expected = replay(fixture_messages().expect("the fixture decodes"), &[])
        .expect("the canonical replay succeeds");
    let mut errors = Vec::new();
    if actual.shape != expected.shape {
        errors.push(format!(
            "semantic row order differs: expected {:?}, got {:?}",
            expected.shape, actual.shape
        ));
    }
    if actual.ids != expected.ids {
        errors.push("stable item identities differ between renderers".to_owned());
    }
    if actual.revisions != expected.revisions {
        errors.push("content revisions differ between renderers".to_owned());
    }
    errors
}

#[cfg(test)]
mod tests {
    use super::conformance_errors;
    use super::expected_shape;
    use super::fixture_messages;
    use super::replay;

    #[test]
    fn the_fixture_has_the_documented_semantic_shape() {
        let messages = fixture_messages().expect("fixture decodes");
        let result = replay(messages, &[]).expect("replay succeeds");
        assert_eq!(result.shape, expected_shape());
        assert!(conformance_errors(&result).is_empty());
    }

    #[test]
    fn replay_is_deterministic() {
        let first = replay(fixture_messages().expect("fixture"), &[]).expect("first");
        let second = replay(fixture_messages().expect("fixture"), &[]).expect("second");
        assert_eq!(first, second);
    }

    #[test]
    fn the_incremental_pipeline_reaches_the_same_trace_as_the_full_walk() {
        // A second construction path (the store change-log entry point)
        // must land on the same trace as `replay`'s full walk; comparing
        // `replay` to itself could not catch a pipeline divergence.
        use conversations::ConversationStore;

        use super::fixture_session;
        use super::trace;
        use crate::Projection;

        let messages = fixture_messages().expect("fixture");
        let session = fixture_session();
        let mut store = ConversationStore::new(session.clone());
        store
            .apply_snapshot(store.snapshot_ticket(), messages)
            .expect("snapshot");
        let changes = store.drain_changes();
        let mut projection = Projection::new(session);
        projection.refresh_changes(&store, &changes);
        let via_changes = trace(projection.items());
        let via_refresh = replay(fixture_messages().expect("fixture"), &[]).expect("replay");
        assert_eq!(via_changes, via_refresh);
    }

    #[test]
    fn duplicate_and_reordered_snapshots_keep_stable_identity() {
        let canonical = replay(fixture_messages().expect("fixture"), &[]).expect("canonical");
        let faults = [
            super::PlaybackFault::Duplicate { index: 2, times: 3 },
            super::PlaybackFault::Reorder { from: 3, to: 0 },
        ];
        let reconciled = replay(fixture_messages().expect("fixture"), &faults).expect("reconciled");
        assert_eq!(reconciled, canonical);
        assert!(conformance_errors(&reconciled).is_empty());
    }
}
