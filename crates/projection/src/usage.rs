//! Honest session usage.
//!
//! Three quantities are kept apart: lifetime consumption (reported by the
//! server on the session), current context occupancy (the latest assistant
//! step since the last completed compaction, against that step's own model),
//! and activity counted from the loaded messages. Anything that cannot be
//! measured is absent, never zero.

use harness_api::CompactionStatus;
use harness_api::ContentPart;
use harness_api::ConversationEntry;
use harness_api::EntryContent;
use harness_api::ObservedModel;
use harness_api::ToolState;
use harness_api::Usage;

use crate::responses::HistoryWindow;
use crate::tools::ToolCategory;

/// Tool calls in the loaded messages, by category.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ToolCategories {
    /// Reading a file or directory.
    pub read: u64,
    /// Searching.
    pub search: u64,
    /// Changing files.
    pub edit: u64,
    /// Shell commands.
    pub shell: u64,
    /// Code Mode scripts.
    pub code: u64,
    /// Network access.
    pub web: u64,
    /// Child agents.
    pub delegate: u64,
    /// MCP and unrecognised tools.
    pub other: u64,
}

impl ToolCategories {
    fn add(&mut self, category: ToolCategory) {
        let count = match category {
            ToolCategory::Read => &mut self.read,
            ToolCategory::Search => &mut self.search,
            ToolCategory::Edit => &mut self.edit,
            ToolCategory::Shell => &mut self.shell,
            ToolCategory::Code => &mut self.code,
            ToolCategory::Web => &mut self.web,
            ToolCategory::Delegate => &mut self.delegate,
            ToolCategory::Other => &mut self.other,
        };
        *count += 1;
    }
}

/// Tool and turn counts from the loaded messages only.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Activity {
    /// Prompts whose reply completed. Several steps are still one turn.
    pub completed_turns: u64,
    /// Completed turns that called a tool.
    pub tool_turns: u64,
    /// All tool calls.
    pub tool_calls: u64,
    /// Calls by category.
    pub categories: ToolCategories,
    /// Calls that succeeded.
    pub succeeded: u64,
    /// Calls that failed.
    pub failed: u64,
    /// Calls the server reports as running.
    pub running: u64,
    /// Streaming or unrecognised states.
    pub other: u64,
}

/// One assistant step's reported usage.
#[derive(Clone, Debug, PartialEq)]
pub struct Step {
    /// Sum of every token category. OpenCode reports cached input separately
    /// from input, so nothing is counted twice.
    pub tokens: f64,
    /// The model that produced the step, when reported.
    pub model: Option<ObservedModel>,
}

/// Server-reported output of the current turn (steps after the newest
/// user entry). Absent until a step reports usage; never estimated.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct TurnUsage {
    /// Summed output tokens of this turn's steps.
    pub output_tokens: f64,
    /// Summed reasoning tokens of this turn's steps.
    pub reasoning_tokens: f64,
    /// Steps that reported usage.
    pub steps: u64,
}

/// What the loaded messages show. Computed once per structural change.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct MessageUsage {
    /// Current turn's reported output, when a step since the newest user
    /// entry has reported usage. `None` means unknown, never zero.
    pub current_turn: Option<TurnUsage>,
    /// Latest step with usage since the last completed compaction.
    pub latest_step: Option<Step>,
    /// Tokens of the steps since that compaction, when there was one.
    pub since_compaction: Option<f64>,
    /// Completed compactions in the loaded messages.
    pub compactions: u64,
    /// Creation time of the last completed compaction, in milliseconds.
    pub last_compaction_ms: Option<f64>,
    /// Tool and turn counts.
    pub activity: Activity,
}

fn step_tokens(usage: &Usage) -> Option<f64> {
    let parts = [
        usage.input,
        usage.output,
        usage.reasoning,
        usage.cache_read,
        usage.cache_write,
    ];
    if parts.iter().any(|value| !value.is_finite() || *value < 0.0) {
        return None;
    }
    let total: f64 = parts.iter().sum();
    // A step that reports nothing at all was never measured.
    (total.is_finite() && total > 0.0).then_some(total)
}

#[derive(Default)]
struct Turn {
    open: bool,
    completed: bool,
    used_tools: bool,
}

impl Turn {
    fn finish(&mut self, activity: &mut Activity) {
        if self.open && self.completed {
            activity.completed_turns += 1;
            activity.tool_turns += u64::from(self.used_tools);
        }
        *self = Self::default();
    }
}

/// Reads usage out of canonical messages in transcript order.
#[must_use]
pub fn message_usage<'a>(messages: impl Iterator<Item = &'a ConversationEntry>) -> MessageUsage {
    let mut usage = MessageUsage::default();
    let mut turn = Turn::default();
    let mut since = 0.0;
    let mut current: Option<TurnUsage> = None;
    for message in messages {
        match &message.content {
            // Only a completed compaction replaces the context.
            EntryContent::Compaction(compaction)
                if compaction.status == CompactionStatus::Completed =>
            {
                usage.compactions += 1;
                usage.last_compaction_ms = message.time.created;
                usage.latest_step = None;
                since = 0.0;
            }
            EntryContent::User { .. } => {
                turn.finish(&mut usage.activity);
                turn.open = true;
                current = None;
            }
            EntryContent::Assistant(assistant) => {
                if let Some(reported) = assistant.usage.as_ref().filter(|reported| {
                    reported.output.is_finite()
                        && reported.reasoning.is_finite()
                        && reported.output >= 0.0
                        && reported.reasoning >= 0.0
                }) {
                    let entry = current.get_or_insert_with(TurnUsage::default);
                    entry.output_tokens += reported.output;
                    entry.reasoning_tokens += reported.reasoning;
                    entry.steps += 1;
                }
                if let Some(tokens) = assistant.usage.as_ref().and_then(step_tokens) {
                    since += tokens;
                    usage.latest_step = Some(Step {
                        tokens,
                        model: assistant.model.clone(),
                    });
                }
                turn.completed |= message.time.completed.is_some();
                for part in &assistant.parts {
                    let ContentPart::Tool(tool) = part else {
                        continue;
                    };
                    turn.used_tools = true;
                    count_tool(tool, 0, &mut usage.activity);
                }
            }
            _ => {}
        }
    }
    turn.finish(&mut usage.activity);
    usage.current_turn =
        current.filter(|turn| turn.output_tokens.is_finite() && turn.reasoning_tokens.is_finite());
    usage.since_compaction = (usage.compactions > 0 && since.is_finite()).then_some(since);
    usage
}

/// Counts one tool call the way the projector expands it: a call with
/// children contributes its children (recursively, to the projector's
/// depth cap) instead of itself, plus itself when it failed, so usage and
/// the transcript's tool rows count the same calls.
fn count_tool(tool: &harness_api::ToolCall, depth: usize, activity: &mut Activity) {
    if !tool.children.is_empty() && depth < crate::projector::MAX_TOOL_CHILD_DEPTH {
        for child in &tool.children {
            count_tool(child, depth + 1, activity);
        }
        if !matches!(tool.state, ToolState::Error { .. }) {
            return;
        }
    }
    activity.tool_calls += 1;
    activity.categories.add(ToolCategory::from(tool.kind));
    let count = match tool.state {
        ToolState::Completed { .. } => &mut activity.succeeded,
        ToolState::Error { .. } => &mut activity.failed,
        ToolState::Running { .. } => &mut activity.running,
        ToolState::Streaming { .. } | ToolState::Unknown(_) => &mut activity.other,
    };
    *count += 1;
}

/// How full the context was at the latest step.
#[derive(Clone, Debug, PartialEq)]
pub enum Context {
    /// No step with usage is loaded.
    Unknown,
    /// Compacted, and no step has run since.
    AwaitingStep,
    /// A measured step.
    Measured {
        /// Tokens of that step.
        tokens: f64,
        /// Context limit of the step's model, when the catalog has it.
        limit: Option<u64>,
        /// Percentage, only when the limit is known.
        percent: Option<f64>,
        /// The step's model, not the one selected now.
        model: Option<ObservedModel>,
    },
}

/// A provider-qualified model and its reported context limit.
///
/// `None` means no limit was reported; it is never interpreted as zero.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelContextLimit {
    /// Provider identity as observed in the catalog.
    pub provider: String,
    /// Model identity within that provider.
    pub model: String,
    /// Maximum context tokens, when known.
    pub context: Option<u64>,
}

/// Everything a usage display shows, from one calculation.
#[derive(Clone, Debug, PartialEq)]
pub struct UsageSnapshot {
    /// Lifetime server totals for the session.
    pub lifetime: Usage,
    /// Lifetime server-reported cost in US dollars. `None` means the
    /// server did not report a cost, which is not a reported zero.
    pub cost: Option<f64>,
    /// Occupancy at the latest step.
    pub context: Context,
    /// Message-derived figures.
    pub messages: MessageUsage,
    /// Whether older messages are not loaded, so counts are partial.
    pub loaded_only: bool,
    /// Whether the figures may be out of date.
    pub stale: bool,
}

/// Whether the usage figures may be out of date.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Staleness {
    /// The figures are current.
    Fresh,
    /// The figures may be out of date.
    Stale,
}

/// Combines message figures with the session's totals and the model catalog.
#[must_use]
pub fn usage_snapshot(
    messages: &MessageUsage,
    lifetime: &Usage,
    cost: Option<f64>,
    models: &[ModelContextLimit],
    loaded_only: HistoryWindow,
    stale: Staleness,
) -> UsageSnapshot {
    let context = match &messages.latest_step {
        None if messages.compactions > 0 => Context::AwaitingStep,
        None => Context::Unknown,
        Some(step) => {
            let limit = step
                .model
                .as_ref()
                .and_then(|model| {
                    models
                        .iter()
                        .find(|info| info.provider == model.provider && info.model == model.model)
                })
                .and_then(|info| info.context)
                .filter(|limit| *limit > 0);
            Context::Measured {
                tokens: step.tokens,
                limit,
                percent: limit.map(|limit| (step.tokens / limit as f64 * 100.0).min(100.0)),
                model: step.model.clone(),
            }
        }
    };
    UsageSnapshot {
        lifetime: *lifetime,
        cost,
        context,
        messages: messages.clone(),
        loaded_only: loaded_only == HistoryWindow::Partial,
        stale: stale == Staleness::Stale,
    }
}

#[cfg(test)]
mod tests {
    use backend_opencode::decode_history_entry;
    use backend_opencode::HistoryEntry;
    use harness_api::Usage;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;
    use serde_json::json;

    use super::message_usage;
    use super::usage_snapshot;
    use super::Context;
    use super::MessageUsage;
    use super::ModelContextLimit;
    use super::Staleness;
    use super::TurnUsage;
    use crate::responses::HistoryWindow;

    fn read(values: &[serde_json::Value]) -> MessageUsage {
        let session = SessionKey::new(
            ServerId::new(),
            SessionId::try_new("usage").expect("session"),
        );
        let messages: Vec<_> = values
            .iter()
            .map(
                |value| match decode_history_entry(&session, value).expect("message") {
                    HistoryEntry::Entry(entry) => *entry,
                    HistoryEntry::Diagnostic(_) => panic!("expected known message"),
                },
            )
            .collect();
        message_usage(messages.iter())
    }

    fn user(id: &str) -> serde_json::Value {
        json!({"type": "user", "id": id, "time": {"created": 1.0}, "text": "go"})
    }

    fn step(id: &str, model: &str, input: f64, tools: &[&str]) -> serde_json::Value {
        let content: Vec<_> = tools
            .iter()
            .map(|name| {
                json!({"type": "tool", "id": name, "name": name, "time": {"created": 1.0},
                    "state": {"status": "streaming", "input": ""}})
            })
            .collect();
        json!({"type": "assistant", "id": id, "time": {"created": 1.0, "completed": 2.0},
            "model": {"id": model, "providerID": "p"}, "content": content,
            "tokens": {"input": input, "output": 10.0, "reasoning": 5.0,
                "cache": {"read": 3.0, "write": 2.0}}})
    }

    fn usage_step(id: &str, output: f64, reasoning: f64) -> serde_json::Value {
        json!({"type": "assistant", "id": id, "time": {"created": 1.0, "completed": 2.0},
            "model": {"id": "m", "providerID": "p"}, "content": [],
            "tokens": {"input": 1.0, "output": output, "reasoning": reasoning,
                "cache": {"read": 0.0, "write": 0.0}}})
    }

    fn compaction(id: &str, status: &str) -> serde_json::Value {
        json!({"type": "compaction", "id": id, "time": {"created": 7.0}, "status": status})
    }

    fn catalog() -> Vec<ModelContextLimit> {
        vec![ModelContextLimit {
            provider: "p".into(),
            model: "old".into(),
            context: Some(1000),
        }]
    }

    #[test]
    fn steps_of_one_prompt_are_one_turn_and_use_their_own_model() {
        let usage = read(&[
            user("msg_u1"),
            step("msg_a1", "new", 50.0, &["read", "bash"]),
            step("msg_a2", "old", 80.0, &[]),
            user("msg_u2"),
        ]);
        assert_eq!(usage.activity.completed_turns, 1);
        assert_eq!(usage.activity.tool_turns, 1);
        assert_eq!(usage.activity.tool_calls, 2);
        assert_eq!(usage.activity.categories.shell, 1);
        assert_eq!(usage.activity.other, 2);
        assert_eq!(usage.since_compaction, None);
        // Lifetime totals never stand in for occupancy.
        let lifetime = Usage {
            input: 9_999.0,
            ..Usage::default()
        };
        let snapshot = usage_snapshot(
            &usage,
            &lifetime,
            Some(0.5),
            &catalog(),
            HistoryWindow::Complete,
            Staleness::Fresh,
        );
        let Context::Measured {
            tokens,
            limit,
            percent,
            ..
        } = snapshot.context
        else {
            panic!("a measured step");
        };
        assert_eq!((tokens, limit, percent), (100.0, Some(1000), Some(10.0)));
        assert_eq!(snapshot.lifetime.input, 9_999.0);
    }

    #[test]
    fn a_model_without_a_limit_has_tokens_but_no_percentage() {
        let usage = read(&[user("msg_u1"), step("msg_a1", "new", 1.0, &[])]);
        let snapshot = usage_snapshot(
            &usage,
            &Usage::default(),
            None,
            &catalog(),
            HistoryWindow::Partial,
            Staleness::Fresh,
        );
        assert!(matches!(
            snapshot.context,
            Context::Measured {
                limit: None,
                percent: None,
                ..
            }
        ));
    }

    #[test]
    fn only_a_completed_compaction_resets_the_context() {
        let before = [user("msg_u1"), step("msg_a1", "old", 80.0, &[])];
        let failed = read(&[&before[..], &[compaction("msg_c1", "failed")]].concat());
        assert!(failed.latest_step.is_some());
        assert_eq!(failed.compactions, 0);

        let done = read(&[&before[..], &[compaction("msg_c1", "completed")]].concat());
        assert_eq!(done.latest_step, None);
        assert_eq!(done.since_compaction, Some(0.0));
        assert_eq!(done.last_compaction_ms, Some(7.0));
        let snapshot = usage_snapshot(
            &done,
            &Usage::default(),
            None,
            &catalog(),
            HistoryWindow::Complete,
            Staleness::Fresh,
        );
        assert_eq!(snapshot.context, Context::AwaitingStep);
    }

    #[test]
    fn missing_or_impossible_usage_is_unknown_rather_than_zero() {
        let mut absent = step("msg_a1", "old", 1.0, &[]);
        absent.as_object_mut().expect("object").remove("tokens");
        let usage = read(&[user("msg_u1"), absent, step("msg_a2", "old", -1.0, &[])]);
        assert_eq!(usage.latest_step, None);
        let snapshot = usage_snapshot(
            &usage,
            &Usage::default(),
            None,
            &catalog(),
            HistoryWindow::Complete,
            Staleness::Fresh,
        );
        assert_eq!(snapshot.context, Context::Unknown);
        assert_eq!(snapshot.cost, None, "unreported cost is absent, never zero");
    }

    #[test]
    fn current_turn_sums_reported_steps_after_newest_user() {
        let usage = read(&[
            user("msg_u1"),
            usage_step("msg_a1", 120.0, 30.0),
            usage_step("msg_a2", 80.0, 20.0),
        ]);
        assert_eq!(
            usage.current_turn,
            Some(TurnUsage {
                output_tokens: 200.0,
                reasoning_tokens: 50.0,
                steps: 2,
            })
        );
    }

    #[test]
    fn current_turn_is_none_without_reported_usage() {
        let mut absent = usage_step("msg_a1", 5.0, 5.0);
        absent.as_object_mut().expect("object").remove("tokens");
        let usage = read(&[user("msg_u1"), absent]);
        assert_eq!(usage.current_turn, None);
    }

    #[test]
    fn nested_tool_children_count_like_the_projected_rows() {
        use harness_api::AssistantContent;
        use harness_api::ContentPart;
        use harness_api::ConversationEntry;
        use harness_api::ConversationTime;
        use harness_api::DataValue;
        use harness_api::EntryContent;
        use harness_api::ItemId;
        use harness_api::MessageId as DomainMessageId;
        use harness_api::ToolCall;
        use harness_api::ToolState;

        fn tool(kind: harness_api::ToolKind, name: &str, children: Vec<ToolCall>) -> ToolCall {
            ToolCall {
                delegate: None,
                input_target: Default::default(),
                title: None,
                summary: None,
                kind,
                id: format!("call-{name}"),
                name: name.into(),
                executed: true,
                time: ConversationTime::default(),
                state: ToolState::Completed {
                    output: None,
                    input: DataValue::Null,
                    content: Vec::new(),
                    metadata: DataValue::Null,
                },
                children,
                changes: Vec::new(),
            }
        }
        let session = SessionKey::new(
            ServerId::new(),
            SessionId::try_new("usage-nested").expect("session"),
        );
        let item = ItemId::try_new(session.clone(), None, "msg_nested").expect("item");
        let message = DomainMessageId::try_new(session.clone(), "msg_nested").expect("message");
        let host = tool(
            harness_api::ToolKind::Code,
            "execute",
            vec![
                tool(harness_api::ToolKind::Read, "read", Vec::new()),
                tool(harness_api::ToolKind::Shell, "bash", Vec::new()),
            ],
        );
        let entry = ConversationEntry::new(
            item,
            Some(message),
            ConversationTime::default(),
            EntryContent::Assistant(Box::new(AssistantContent {
                part_ids: Vec::new(),
                agent: None,
                model: None,
                parts: vec![ContentPart::Tool(Box::new(host))],
                finish: None,
                raw_finish: None,
                error: None,
                cost: None,
                usage: None,
            })),
        )
        .expect("entry");
        let usage = message_usage(std::iter::once(&entry));
        assert_eq!(usage.activity.tool_calls, 2, "children, not the host alone");
        assert_eq!(usage.activity.categories.read, 1);
        assert_eq!(usage.activity.categories.shell, 1);
        assert_eq!(usage.activity.categories.code, 0);
        assert_eq!(usage.activity.succeeded, 2);
    }

    #[test]
    fn new_user_message_resets_current_turn() {
        let usage = read(&[
            user("msg_u1"),
            usage_step("msg_a1", 120.0, 30.0),
            user("msg_u2"),
        ]);
        assert_eq!(usage.current_turn, None);
        let usage = read(&[
            user("msg_u1"),
            usage_step("msg_a1", 120.0, 30.0),
            user("msg_u2"),
            usage_step("msg_a2", 7.0, 3.0),
        ]);
        assert_eq!(usage.current_turn.expect("turn").output_tokens, 7.0);
    }
}
