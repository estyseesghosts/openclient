//! Ephemeral live state per session: the fold of harness-neutral live
//! and command-output events since the last stream start.
//!
//! Only live events add content here; committed transcript content only
//! retires what it supersedes (a committed assistant message clears its
//! streamed blocks and activity line, a settled tool drops its output
//! tail), and nothing here is persisted. A turn ending (the session
//! going idle or reaching a terminal execution) forgets the session
//! whole, and a new connection generation clears every entry, so a
//! replaced stream cannot leave its blocks on screen. Folding rules
//! mirror the daemon live-state fold (stream start/reset discard blocks,
//! block and tool-tail counts and task lines are capped oldest-first,
//! older turns never leak into a newer one).

use std::collections::VecDeque;
use std::sync::Arc;

use harness_api::ContentPart;
use harness_api::ContentUpdate;
use harness_api::ConversationChange;
use harness_api::EntryContent;
use harness_api::ServerChange;
use harness_api::ToolState;
use identity::SessionKey;

use crate::snapshot::CommandOutputView;
use crate::snapshot::LiveBlock;
use crate::snapshot::LiveBlockKind;
use crate::snapshot::LiveState;
use crate::snapshot::LiveTaskActivity;
use crate::snapshot::LiveToolTail;

/// Sessions retained, least recently updated dropped first.
const RETAINED: usize = 16;
/// Maximum retained text per streamed block, keeping the tail.
const MAX_BLOCK_TEXT_BYTES: usize = 256 * 1024;
/// Maximum retained streamed blocks per turn, oldest evicted first.
const MAX_BLOCKS: usize = 64;
/// Maximum retained output tail per running tool.
const MAX_TOOL_TAIL_BYTES: usize = 4 * 1024;
/// Maximum retained running-tool tails, oldest evicted first.
const MAX_TOOL_TAILS: usize = 16;
/// Maximum retained background task activity lines.
const MAX_TASK_ACTIVITIES: usize = 8;
/// Maximum retained transient command outputs per session.
const MAX_COMMAND_OUTPUTS: usize = 16;
/// Maximum retained bytes of one command-output body, keeping the tail
/// like streamed block text.
const MAX_COMMAND_OUTPUT_BODY_BYTES: usize = 256 * 1024;
/// Maximum retained bytes of one command-output title.
const MAX_COMMAND_OUTPUT_TITLE_BYTES: usize = 4 * 1024;
/// Maximum retained text bytes across one command-output metadata.
const MAX_COMMAND_OUTPUT_META_BYTES: usize = 4 * 1024;
/// Sessions held behind a deferred transcript change at once. The least
/// recently held one is released by dropping its live state, never published.
const MAX_HELD_SESSIONS: usize = 16;
/// Deferred transcript updates kept per held session for replay.
const MAX_DEFERRED_UPDATES: usize = 64;

#[derive(Default)]
pub(super) struct LiveStates {
    /// Least recently updated first.
    entries: VecDeque<(SessionKey, Arc<LiveState>)>,
    /// Sessions whose transcript change is deferred, least recently held
    /// first. Their live state keeps folding in arrival order but is withheld
    /// from every snapshot until the transcript catches up, so a live region
    /// never shows ahead of an earlier transcript change.
    held: VecDeque<(SessionKey, Held)>,
}

/// The transcript state a held session is waiting on.
#[derive(Default)]
pub(super) struct Held {
    /// Updates to replay in arrival order once the catalog names the session.
    pub(super) deferred: Vec<ContentUpdate>,
    /// An update was dropped, so only a history read can restore the transcript.
    lost: bool,
}

impl LiveStates {
    /// The session's live state for publication. Withheld while its transcript
    /// change is deferred.
    pub(super) fn get(&self, session: &SessionKey) -> Option<Arc<LiveState>> {
        if self.is_held(session) {
            return None;
        }
        self.entries
            .iter()
            .find(|(key, _)| key == session)
            .map(|(_, state)| Arc::clone(state))
    }

    pub(super) fn forget(&mut self, session: &SessionKey) {
        self.entries.retain(|(key, _)| key != session);
    }

    pub(super) fn clear(&mut self) {
        self.entries.clear();
        self.held.clear();
    }

    pub(super) fn is_held(&self, session: &SessionKey) -> bool {
        self.held.iter().any(|(key, _)| key == session)
    }

    /// Whether a dropped update leaves the session waiting for a history read.
    pub(super) fn is_lost(&self, session: &SessionKey) -> bool {
        self.held
            .iter()
            .any(|(key, held)| key == session && held.lost)
    }

    /// Holds `session` behind a deferred transcript change. `update` is the
    /// change to replay on the next catalog landing; `None` means it was
    /// dropped (no resident view), so only a history read releases the hold.
    pub(super) fn hold(&mut self, session: &SessionKey, update: Option<ContentUpdate>) {
        let index = match self.held.iter().position(|(key, _)| key == session) {
            Some(index) => index,
            None => {
                if self.held.len() >= MAX_HELD_SESSIONS {
                    if let Some((evicted, _)) = self.held.pop_front() {
                        tracing::warn!(
                            "evicting a held session over the cap; its live state is dropped"
                        );
                        self.forget(&evicted);
                    }
                }
                self.held.push_back((session.clone(), Held::default()));
                self.held.len() - 1
            }
        };
        let held = &mut self.held[index].1;
        match update {
            Some(update) if !held.lost && held.deferred.len() < MAX_DEFERRED_UPDATES => {
                held.deferred.push(update);
            }
            _ => {
                held.lost = true;
                held.deferred.clear();
            }
        }
    }

    /// Releases `session` and returns what it was waiting on. Its live state is
    /// published again from the next snapshot.
    pub(super) fn take_held(&mut self, session: &SessionKey) -> Option<Held> {
        let index = self.held.iter().position(|(key, _)| key == session)?;
        self.held.remove(index).map(|(_, held)| held)
    }

    pub(super) fn held_keys(&self) -> Vec<SessionKey> {
        self.held.iter().map(|(key, _)| key.clone()).collect()
    }

    /// Folds one server change into its session state. Returns whether the
    /// change is a live or command-output variant this store owns.
    pub(super) fn apply(&mut self, session: SessionKey, change: &ServerChange) -> bool {
        let turn = match change {
            ServerChange::LiveTextDelta { turn, .. }
            | ServerChange::LiveToolInputDelta { turn, .. }
            | ServerChange::LiveToolOutput { turn, .. }
            | ServerChange::LiveActivity { turn, .. }
            | ServerChange::LiveTaskActivity { turn, .. }
            | ServerChange::LiveStreamStarted { turn, .. }
            | ServerChange::LiveStreamReset { turn, .. }
            | ServerChange::CommandOutput { turn, .. } => turn.as_deref(),
            _ => return false,
        };
        let mut retained = self.take_arc(&session, turn);
        // Mutate in place when the retained Arc is uniquely owned: after
        // the strong-count check, Arc::get_mut reuses the allocation and
        // no deep clone of the retained blocks happens. A published
        // snapshot holding the Arc is the shared case, where
        // Arc::make_mut copies on write and the snapshot keeps the old
        // state untouched.
        let state = if Arc::strong_count(&retained) == 1 {
            Arc::get_mut(&mut retained)
                .expect("strong count 1 and no Weak<LiveState> is ever created")
        } else {
            Arc::make_mut(&mut retained)
        };
        if state.turn.is_none() {
            state.turn = turn.map(ToOwned::to_owned);
        }
        fold(state, change, turn);
        self.store(session, retained);
        true
    }

    /// Retires live state superseded by a committed conversation change,
    /// mirroring the daemon's own fold (`amaretto` `proto::live::on_event`):
    /// a committed assistant message replaces the streamed blocks and
    /// activity line it just committed, and a settled tool drops its output
    /// tail. Without this, reasoning and shell tails linger in the live
    /// region until the turn ends. Returns whether anything was retired.
    pub(super) fn retire_committed(
        &mut self,
        session: &SessionKey,
        change: &ConversationChange,
    ) -> bool {
        match change {
            ConversationChange::EntryStarted(entry) | ConversationChange::EntryReplaced(entry) => {
                let EntryContent::Assistant(assistant) = &entry.content else {
                    return false;
                };
                let settled: Vec<&str> = assistant
                    .parts
                    .iter()
                    .filter_map(|part| match part {
                        ContentPart::Tool(tool)
                            if matches!(
                                &tool.state,
                                ToolState::Completed { .. } | ToolState::Error { .. }
                            ) =>
                        {
                            Some(tool.id.as_str())
                        }
                        _ => None,
                    })
                    .collect();
                self.update_state(session, |state| {
                    let had_blocks = !state.blocks.is_empty();
                    state.blocks.clear();
                    let had_activity = state.activity.take().is_some();
                    let before = state.tool_tails.len();
                    state
                        .tool_tails
                        .retain(|tail| !settled.contains(&tail.tool_call_id.as_str()));
                    had_blocks || had_activity || state.tool_tails.len() != before
                })
            }
            ConversationChange::ToolSucceeded { target, .. }
            | ConversationChange::ToolFailed { target, .. } => {
                self.update_state(session, |state| {
                    let before = state.tool_tails.len();
                    state
                        .tool_tails
                        .retain(|tail| tail.tool_call_id != target.native());
                    state.tool_tails.len() != before
                })
            }
            _ => false,
        }
    }

    /// Runs `update` over the session's retained live state and reports
    /// whether it changed anything. A session with no live state is left
    /// untouched (no empty entry is manufactured), and a retained state
    /// still shared with a published snapshot is copied on write.
    fn update_state(
        &mut self,
        session: &SessionKey,
        update: impl FnOnce(&mut LiveState) -> bool,
    ) -> bool {
        if self.get(session).is_none() {
            return false;
        }
        let mut retained = self.take_arc(session, None);
        let state = if Arc::strong_count(&retained) == 1 {
            Arc::get_mut(&mut retained)
                .expect("strong count 1 and no Weak<LiveState> is ever created")
        } else {
            Arc::make_mut(&mut retained)
        };
        let changed = update(state);
        self.store(session.clone(), retained);
        changed
    }

    /// Takes the session entry out for mutation, starting fresh when the
    /// incoming turn names a different turn than the retained one. A
    /// change that names no turn joins whatever turn is retained.
    fn take_arc(&mut self, session: &SessionKey, turn: Option<&str>) -> Arc<LiveState> {
        let existing = self
            .entries
            .iter()
            .position(|(key, _)| key == session)
            .and_then(|index| self.entries.remove(index))
            .map(|(_, state)| state);
        match existing {
            Some(state)
                if matches!(
                    (state.turn.as_deref(), turn),
                    (Some(retained), Some(incoming)) if retained == incoming
                ) || state.turn.is_none()
                    || turn.is_none() =>
            {
                state
            }
            _ => Arc::new(LiveState::default()),
        }
    }

    fn store(&mut self, session: SessionKey, state: Arc<LiveState>) {
        if self.entries.len() >= RETAINED {
            self.entries.pop_front();
        }
        self.entries.push_back((session, state));
    }
}

/// Folds one owned live change into its session state.
fn fold(state: &mut LiveState, change: &ServerChange, turn: Option<&str>) {
    match change {
        ServerChange::LiveStreamStarted { .. } | ServerChange::LiveStreamReset { .. } => {
            state.blocks.clear();
        }
        ServerChange::LiveTextDelta {
            block_index,
            kind,
            delta,
            ..
        } => {
            let block = text_block(state, *block_index, LiveBlockKind::Text(*kind));
            block.text.push_str(delta);
            cap_block(&mut block.text);
        }
        ServerChange::LiveToolInputDelta {
            block_index,
            tool_name,
            delta,
            ..
        } => {
            let block = text_block(state, *block_index, LiveBlockKind::ToolInput);
            if block.tool_name.is_none() {
                block.tool_name.clone_from(tool_name);
            }
            block.text.push_str(delta);
            cap_block(&mut block.text);
        }
        ServerChange::LiveToolOutput {
            tool_call_id,
            delta,
            ..
        } => {
            let position = match state
                .tool_tails
                .iter()
                .position(|tool| tool.tool_call_id == *tool_call_id)
            {
                Some(position) => position,
                None => {
                    if state.tool_tails.len() >= MAX_TOOL_TAILS {
                        state.tool_tails.remove(0);
                    }
                    state.tool_tails.push(LiveToolTail {
                        tool_call_id: tool_call_id.clone(),
                        tail: String::new(),
                    });
                    state.tool_tails.len() - 1
                }
            };
            let tool = &mut state.tool_tails[position];
            tool.tail.push_str(delta);
            if tool.tail.len() > MAX_TOOL_TAIL_BYTES {
                tool.tail = cap_tail(&tool.tail, MAX_TOOL_TAIL_BYTES).to_owned();
            }
        }
        ServerChange::LiveActivity { text, .. } => state.activity.clone_from(text),
        ServerChange::LiveTaskActivity { task, text, .. } => {
            state.task_activities.retain(|entry| entry.task != *task);
            if let Some(text) = text {
                if state.task_activities.len() >= MAX_TASK_ACTIVITIES {
                    state.task_activities.remove(0);
                }
                state.task_activities.push(LiveTaskActivity {
                    task: task.clone(),
                    text: text.clone(),
                });
            }
        }
        ServerChange::CommandOutput {
            kind,
            title,
            body,
            meta,
            ..
        } => {
            if state.command_outputs.len() >= MAX_COMMAND_OUTPUTS {
                state.command_outputs.remove(0);
            }
            let mut meta = meta.clone();
            let mut meta_budget = MAX_COMMAND_OUTPUT_META_BYTES;
            cap_data_value(&mut meta, &mut meta_budget);
            state.command_outputs.push(CommandOutputView {
                turn: turn.map(ToOwned::to_owned),
                kind: kind.clone(),
                title: cap_tail_owned(title, MAX_COMMAND_OUTPUT_TITLE_BYTES),
                body: cap_tail_owned(body, MAX_COMMAND_OUTPUT_BODY_BYTES),
                meta,
            });
        }
        _ => {}
    }
}

fn text_block(state: &mut LiveState, block_index: u32, kind: LiveBlockKind) -> &mut LiveBlock {
    let position = match state
        .blocks
        .iter()
        .position(|block| block.block_index == block_index && block.kind == kind)
    {
        Some(position) => position,
        None => {
            if state.blocks.len() >= MAX_BLOCKS {
                state.blocks.remove(0);
            }
            state.blocks.push(LiveBlock {
                block_index,
                kind,
                tool_name: None,
                text: String::new(),
            });
            state.blocks.len() - 1
        }
    };
    &mut state.blocks[position]
}

fn cap_tail_owned(text: &str, max_bytes: usize) -> String {
    cap_tail(text, max_bytes).to_owned()
}

fn cap_data_value(value: &mut harness_api::DataValue, budget: &mut usize) {
    use harness_api::DataValue;
    match value {
        DataValue::Text(text) => {
            let kept = cap_tail(text, (*budget).min(text.len())).to_owned();
            *budget = budget.saturating_sub(kept.len());
            *text = kept;
        }
        DataValue::Sequence(items) => {
            for item in items {
                if *budget == 0 {
                    break;
                }
                cap_data_value(item, budget);
            }
        }
        DataValue::Object(fields) => {
            for item in fields.values_mut() {
                if *budget == 0 {
                    break;
                }
                cap_data_value(item, budget);
            }
        }
        _ => {}
    }
}

fn cap_block(text: &mut String) {
    if text.len() > MAX_BLOCK_TEXT_BYTES {
        let tail = cap_tail(text, MAX_BLOCK_TEXT_BYTES).to_owned();
        *text = format!("\u{2026}{tail}");
    }
}

/// Keeps the last `max_bytes` of `text`, snapped forward to a UTF-8
/// character boundary.
fn cap_tail(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut start = text.len() - max_bytes;
    while start < text.len() && !text.is_char_boundary(start) {
        start += 1;
    }
    &text[start..]
}

#[cfg(test)]
mod tests {
    use super::*;
    use harness_api::TextKind;
    use identity::ServerId;
    use identity::SessionId;

    fn key() -> SessionKey {
        SessionKey::new(
            ServerId::new(),
            SessionId::try_new("ses_live").expect("session id"),
        )
    }

    fn text_delta(block_index: u32, delta: &str) -> ServerChange {
        ServerChange::LiveTextDelta {
            session: SessionId::try_new("ses_live").expect("session id"),
            turn: Some("t-1".to_owned()),
            block_index,
            kind: TextKind::Answer,
            delta: delta.to_owned(),
        }
    }

    #[test]
    fn interleaved_deltas_accumulate_in_arrival_order() {
        let mut states = LiveStates::default();
        let session = key();
        assert!(states.apply(session.clone(), &text_delta(0, "hel")));
        assert!(states.apply(
            session.clone(),
            &ServerChange::LiveTextDelta {
                session: SessionId::try_new("ses_live").expect("session id"),
                turn: Some("t-1".to_owned()),
                block_index: 1,
                kind: TextKind::Reasoning,
                delta: "thi".to_owned(),
            },
        ));
        assert!(states.apply(session.clone(), &text_delta(0, "lo")));
        let state = states.get(&session).expect("live state");
        assert_eq!(state.blocks.len(), 2);
        assert_eq!(state.blocks[0].text, "hello");
        assert_eq!(state.blocks[1].text, "thi");
        assert_eq!(state.turn.as_deref(), Some("t-1"));
    }

    #[test]
    fn many_distinct_blocks_stay_bounded_until_idle() {
        let mut states = LiveStates::default();
        let session = key();
        let total = (MAX_BLOCKS * 3) as u32;
        for index in 0..total {
            assert!(states.apply(session.clone(), &text_delta(index, "x")));
        }
        let state = states.get(&session).expect("live state");
        assert_eq!(state.blocks.len(), MAX_BLOCKS);
        assert_eq!(state.blocks[0].block_index, total - MAX_BLOCKS as u32);
        assert_eq!(state.blocks[MAX_BLOCKS - 1].block_index, total - 1);
        states.forget(&session);
        assert!(states.get(&session).is_none());
    }

    #[test]
    fn many_tool_tails_stay_bounded_oldest_first() {
        let mut states = LiveStates::default();
        let session = key();
        let sid = SessionId::try_new("ses_live").expect("session id");
        let total = MAX_TOOL_TAILS * 2;
        for index in 0..total {
            states.apply(
                session.clone(),
                &ServerChange::LiveToolOutput {
                    session: sid.clone(),
                    turn: Some("t-1".to_owned()),
                    tool_call_id: format!("toolu_{index}"),
                    delta: "out".to_owned(),
                },
            );
        }
        let state = states.get(&session).expect("live state");
        assert_eq!(state.tool_tails.len(), MAX_TOOL_TAILS);
        assert_eq!(
            state.tool_tails[0].tool_call_id,
            format!("toolu_{}", total - MAX_TOOL_TAILS)
        );
        assert_eq!(
            state.tool_tails[MAX_TOOL_TAILS - 1].tool_call_id,
            format!("toolu_{}", total - 1)
        );
    }

    #[test]
    fn stream_reset_and_start_discard_blocks_only() {
        let mut states = LiveStates::default();
        let session = key();
        states.apply(session.clone(), &text_delta(0, "first"));
        states.apply(
            session.clone(),
            &ServerChange::LiveStreamReset {
                session: SessionId::try_new("ses_live").expect("session id"),
                turn: Some("t-1".to_owned()),
            },
        );
        let state = states.get(&session).expect("live state");
        assert!(state.blocks.is_empty());
    }

    #[test]
    fn a_new_turn_never_inherits_the_old_turn_state() {
        let mut states = LiveStates::default();
        let session = key();
        states.apply(session.clone(), &text_delta(0, "old"));
        states.apply(
            session.clone(),
            &ServerChange::LiveActivity {
                session: SessionId::try_new("ses_live").expect("session id"),
                turn: Some("t-2".to_owned()),
                text: Some("working".to_owned()),
            },
        );
        let state = states.get(&session).expect("live state");
        assert_eq!(state.turn.as_deref(), Some("t-2"));
        assert!(state.blocks.is_empty());
        assert_eq!(state.activity.as_deref(), Some("working"));
    }

    #[test]
    fn command_output_and_task_lines_are_retained_and_cleared() {
        let mut states = LiveStates::default();
        let session = key();
        let sid = SessionId::try_new("ses_live").expect("session id");
        states.apply(
            session.clone(),
            &ServerChange::CommandOutput {
                session: sid.clone(),
                turn: None,
                kind: harness_api::CommandOutputKind::Text,
                title: "out".to_owned(),
                body: "body".to_owned(),
                meta: harness_api::DataValue::Null,
            },
        );
        states.apply(
            session.clone(),
            &ServerChange::LiveTaskActivity {
                session: sid.clone(),
                turn: None,
                task: "task-1".to_owned(),
                text: Some("running".to_owned()),
            },
        );
        states.apply(
            session.clone(),
            &ServerChange::LiveTaskActivity {
                session: sid,
                turn: None,
                task: "task-1".to_owned(),
                text: None,
            },
        );
        let state = states.get(&session).expect("live state");
        assert_eq!(state.command_outputs.len(), 1);
        assert_eq!(state.command_outputs[0].body, "body");
        assert!(state.task_activities.is_empty());
        states.forget(&session);
        assert!(states.get(&session).is_none());
    }

    #[test]
    fn uniquely_owned_state_is_mutated_in_place_without_a_new_allocation() {
        let mut states = LiveStates::default();
        let session = key();
        states.apply(session.clone(), &text_delta(0, "hel"));
        // Drop the Arc handed out by get() so the retained state is
        // uniquely owned again, as it is when no snapshot is published.
        let first_ptr = {
            let held = states.get(&session).expect("live state");
            Arc::as_ptr(&held) as usize
        };
        states.apply(session.clone(), &text_delta(0, "lo"));
        let held = states.get(&session).expect("live state");
        assert_eq!(
            Arc::as_ptr(&held) as usize,
            first_ptr,
            "a uniquely owned retained state is mutated in place"
        );
        assert_eq!(held.blocks[0].text, "hello");
    }

    #[test]
    fn shared_state_is_copied_on_write_leaving_the_snapshot_untouched() {
        let mut states = LiveStates::default();
        let session = key();
        states.apply(session.clone(), &text_delta(0, "hel"));
        let published = states.get(&session).expect("live state");
        states.apply(session.clone(), &text_delta(0, "lo"));
        assert_eq!(
            published.blocks[0].text, "hel",
            "a published snapshot must never observe later deltas"
        );
        let current = states.get(&session).expect("live state");
        assert_eq!(current.blocks[0].text, "hello");
        assert!(!Arc::ptr_eq(&published, &current));
    }

    #[test]
    fn command_output_bodies_titles_and_meta_are_byte_capped() {
        let mut states = LiveStates::default();
        let session = key();
        let sid = SessionId::try_new("ses_live").expect("session id");
        let body = "x".repeat(MAX_COMMAND_OUTPUT_BODY_BYTES + 100);
        states.apply(
            session.clone(),
            &ServerChange::CommandOutput {
                session: sid,
                turn: None,
                kind: harness_api::CommandOutputKind::Text,
                title: "t".repeat(MAX_COMMAND_OUTPUT_TITLE_BYTES + 10),
                body,
                meta: harness_api::DataValue::Text("m".repeat(10_000)),
            },
        );
        let state = states.get(&session).expect("live state");
        assert_eq!(state.command_outputs.len(), 1);
        assert!(state.command_outputs[0].body.len() <= MAX_COMMAND_OUTPUT_BODY_BYTES);
        assert!(state.command_outputs[0].title.len() <= MAX_COMMAND_OUTPUT_TITLE_BYTES);
        match &state.command_outputs[0].meta {
            harness_api::DataValue::Text(text) => {
                assert!(text.len() <= MAX_COMMAND_OUTPUT_META_BYTES)
            }
            other => panic!("meta text expected, got {other:?}"),
        }
    }

    #[test]
    fn unrelated_changes_are_not_live() {
        let mut states = LiveStates::default();
        assert!(!states.apply(
            key(),
            &ServerChange::SessionIdle {
                session: SessionId::try_new("ses_live").expect("session id"),
            },
        ));
    }

    fn live_activity(text: Option<&str>) -> ServerChange {
        ServerChange::LiveActivity {
            session: SessionId::try_new("ses_live").expect("session id"),
            turn: Some("t-1".to_owned()),
            text: text.map(ToOwned::to_owned),
        }
    }

    fn live_tool_output(tool_call_id: &str, data: &str) -> ServerChange {
        ServerChange::LiveToolOutput {
            session: SessionId::try_new("ses_live").expect("session id"),
            turn: Some("t-1".to_owned()),
            tool_call_id: tool_call_id.to_owned(),
            delta: data.to_owned(),
        }
    }

    fn assistant_entry(parts: Vec<ContentPart>) -> harness_api::ConversationEntry {
        let item = harness_api::ItemId::try_new(key(), None, "assistant").expect("item id");
        let content = EntryContent::Assistant(Box::new(harness_api::AssistantContent {
            part_ids: Vec::new(),
            agent: None,
            model: None,
            parts,
            finish: None,
            raw_finish: None,
            error: None,
            cost: None,
            usage: None,
        }));
        harness_api::ConversationEntry::new(
            item,
            None,
            harness_api::ConversationTime::default(),
            content,
        )
        .expect("assistant entry")
    }

    fn tool_target(native: &str) -> harness_api::ToolTarget {
        let session = key();
        let item =
            harness_api::ItemId::try_new(session.clone(), None, "tool-item").expect("item id");
        let message = harness_api::MessageId::try_new(session, "message").expect("message id");
        harness_api::ToolTarget::new(item, message, native.to_owned()).expect("tool target")
    }

    #[test]
    fn a_committed_assistant_message_retires_streamed_blocks_and_activity() {
        let mut states = LiveStates::default();
        let session = key();
        states.apply(session.clone(), &text_delta(0, "thinking out loud"));
        states.apply(session.clone(), &live_activity(Some("working")));
        let change = ConversationChange::EntryStarted(assistant_entry(Vec::new()));
        assert!(states.retire_committed(&session, &change));
        let state = states.get(&session).expect("live state");
        assert!(
            state.blocks.is_empty(),
            "committed text replaces the stream"
        );
        assert_eq!(
            state.activity, None,
            "the activity line ends with the commit"
        );
    }

    #[test]
    fn a_settled_tool_part_retires_its_live_tail() {
        let mut states = LiveStates::default();
        let session = key();
        states.apply(
            session.clone(),
            &live_tool_output("toolu_1", "half the output"),
        );
        let tool = harness_api::ToolCall {
            delegate: None,
            input_target: Default::default(),
            title: None,
            summary: None,
            kind: harness_api::ToolKind::Shell,
            id: "toolu_1".to_owned(),
            name: "shell".to_owned(),
            executed: true,
            state: ToolState::Completed {
                output: None,
                input: harness_api::DataValue::Null,
                content: Vec::new(),
                metadata: harness_api::DataValue::Null,
            },
            time: harness_api::ConversationTime::default(),
            children: Vec::new(),
            changes: Vec::new(),
        };
        let change = ConversationChange::EntryStarted(assistant_entry(vec![ContentPart::Tool(
            Box::new(tool),
        )]));
        assert!(states.retire_committed(&session, &change));
        assert!(states
            .get(&session)
            .expect("live state")
            .tool_tails
            .is_empty());
    }

    #[test]
    fn a_tool_success_retires_only_that_tools_tail() {
        let mut states = LiveStates::default();
        let session = key();
        states.apply(session.clone(), &live_tool_output("toolu_1", "first"));
        states.apply(session.clone(), &live_tool_output("toolu_2", "second"));
        let change = ConversationChange::ToolSucceeded {
            target: tool_target("toolu_1"),
            content: Vec::new(),
            executed: true,
            summary: None,
        };
        assert!(states.retire_committed(&session, &change));
        let tails = &states.get(&session).expect("live state").tool_tails;
        assert_eq!(tails.len(), 1);
        assert_eq!(tails[0].tool_call_id, "toolu_2");
    }

    #[test]
    fn retiring_without_live_state_creates_no_entry() {
        let mut states = LiveStates::default();
        let change = ConversationChange::ToolSucceeded {
            target: tool_target("toolu_1"),
            content: Vec::new(),
            executed: true,
            summary: None,
        };
        assert!(!states.retire_committed(&key(), &change));
        assert!(states.get(&key()).is_none());
    }

    #[test]
    fn the_least_recently_held_session_is_evicted_over_the_cap() {
        let mut states = LiveStates::default();
        let first = key();
        states.apply(first.clone(), &live_activity(Some("working")));
        states.hold(&first, None);
        for index in 0..super::MAX_HELD_SESSIONS {
            let session =
                identity::SessionId::try_new(format!("ses_held_{index}")).expect("session id");
            states.hold(&SessionKey::new(first.server(), session), None);
        }
        assert!(!states.is_held(&first), "the oldest hold is evicted");
        assert!(
            states.entries.iter().all(|(key, _)| key != &first),
            "eviction drops the evicted session's live state"
        );
    }
}
