use harness_api::AssistantContent;
use harness_api::ContentPart;
use harness_api::ConversationChange;
use harness_api::ConversationEntry;
use harness_api::ConversationEvent;
use harness_api::ConversationTime;
use harness_api::DataValue;
use harness_api::EntryContent;
use harness_api::ItemId;
use harness_api::MessageId;
use harness_api::PartTarget;
use harness_api::TextKind;
use harness_api::ToolCall;
use harness_api::ToolKind;
use harness_api::ToolOutput;
use harness_api::ToolState;
use harness_api::ToolTarget;

use crate::error::ConversationError;
use crate::store::ConversationStore;
use crate::store::MessageEntry;
use crate::types::EventOutcome;
use crate::types::IgnoreReason;
use crate::types::MAX_PARTS_PER_MESSAGE;
use crate::types::MAX_PART_GAP;
use crate::types::MAX_STREAMED_ENTRY_BYTES;
use crate::types::MAX_STREAMED_PART_BYTES;

const RUNNING_OUTPUT_LIMIT: usize = 16 * 1024;

/// Streamed bytes retained by one entry: text and reasoning part text
/// plus the input of tool calls still streaming.
fn streamed_entry_bytes(parts: &[ContentPart]) -> usize {
    let mut total = 0_usize;
    for part in parts {
        let bytes = match part {
            ContentPart::Text(text) => text.len(),
            ContentPart::Reasoning { text, .. } => text.len(),
            ContentPart::Tool(tool) => match &tool.state {
                ToolState::Streaming { input } => input.len(),
                _ => 0,
            },
            _ => 0,
        };
        total = total.saturating_add(bytes);
    }
    total
}

fn check_streamed_growth(
    entry_total: usize,
    old_part_len: usize,
    new_part_len: usize,
) -> Result<(), ConversationError> {
    if new_part_len > MAX_STREAMED_PART_BYTES {
        return Err(ConversationError::ContentTooLarge {
            limit: MAX_STREAMED_PART_BYTES,
        });
    }
    let prospective = entry_total
        .saturating_sub(old_part_len)
        .saturating_add(new_part_len);
    if prospective > MAX_STREAMED_ENTRY_BYTES {
        return Err(ConversationError::ContentTooLarge {
            limit: MAX_STREAMED_ENTRY_BYTES,
        });
    }
    Ok(())
}

/// Where one streamed fragment belongs in an entry's parts vector.
enum PartSlot {
    /// Turn-qualified items share one ordinal counter across kinds.
    Shared(usize),
    /// The (kind, ordinal) pair already owns this parts index.
    Existing(usize),
    /// The fragment starts a new part at the end, in arrival order.
    Append,
    /// Earlier fragments of this kind were lost; fill unknown slots first.
    Gap,
}

/// Appends streamed output to a running tool, bounded by
/// [`RUNNING_OUTPUT_LIMIT`]. Returns false when nothing changed.
fn append_tool_output(output: &mut Option<ToolOutput>, delta: &str) -> bool {
    if delta.is_empty() {
        return false;
    }
    let output = output.get_or_insert_with(|| ToolOutput {
        text: String::new(),
        truncated: false,
        streaming: true,
    });
    if output.truncated {
        return false;
    }
    let mut end = delta
        .len()
        .min(RUNNING_OUTPUT_LIMIT.saturating_sub(output.text.len()));
    while !delta.is_char_boundary(end) {
        end -= 1;
    }
    output.text.push_str(&delta[..end]);
    if end < delta.len() {
        output.truncated = true;
    }
    true
}

/// The output a settled tool keeps: what it accumulated while running,
/// no longer streaming.
fn settled_output(state: &ToolState) -> Option<ToolOutput> {
    match state {
        ToolState::Running { output, .. }
        | ToolState::Completed { output, .. }
        | ToolState::Error { output, .. } => output.as_ref().map(|output| ToolOutput {
            streaming: false,
            ..output.clone()
        }),
        _ => None,
    }
}

impl ConversationStore {
    /// Apply a qualified event. Native event identity is independent of local
    /// revision and snapshot tickets. Foreign targets never enter dedup history.
    pub fn apply_event(
        &mut self,
        event: &ConversationEvent,
    ) -> Result<EventOutcome, ConversationError> {
        if let Some(id) = event.native_event() {
            self.ensure_session(id.session())?;
        }
        let id = match event.change() {
            ConversationChange::TurnStarted(id) => {
                self.ensure_session(id.session())?;
                return Ok(EventOutcome::Ignored(IgnoreReason::NotTranscriptContent));
            }
            ConversationChange::Diagnostic(diagnostic) => {
                self.record_diagnostics([diagnostic.clone()]);
                return Ok(EventOutcome::Ignored(IgnoreReason::Unknown));
            }
            ConversationChange::EntryStarted(entry) | ConversationChange::EntryReplaced(entry) => {
                entry.item()
            }
            ConversationChange::EntryRemoved(item) => item,
            ConversationChange::TextStarted { target, .. }
            | ConversationChange::TextDelta { target, .. }
            | ConversationChange::TextFinalized { target, .. }
            | ConversationChange::ToolReplaced { target, .. } => target.item(),
            ConversationChange::ToolInputStarted { target, .. }
            | ConversationChange::ToolInputDelta { target, .. }
            | ConversationChange::ToolInputFinalized { target, .. }
            | ConversationChange::ToolCalled { target, .. }
            | ConversationChange::ToolProgress { target, .. }
            | ConversationChange::ToolOutputDelta { target, .. }
            | ConversationChange::ToolSucceeded { target, .. }
            | ConversationChange::ToolFailed { target, .. }
            | ConversationChange::ToolChildrenReplaced { target, .. } => target.item(),
        };
        self.ensure_session(id.session())?;
        let pending_event_id = event.native_event().cloned();
        if let Some(event_id) = &pending_event_id {
            if self.seen_set.contains(event_id) {
                return Ok(EventOutcome::Ignored(IgnoreReason::Duplicate));
            }
        }
        // Once seen-history eviction may have forgotten a replayable id,
        // appends are no longer safely dedupable: fail closed (the event
        // stays unseen) until an authoritative snapshot reconciles. The
        // runtime treats this error as a cue to fetch the history tail.
        // Replacement-style changes stay available; they are idempotent
        // by content.
        let append_item = match event.change() {
            ConversationChange::TextDelta { target, .. } => Some(target.item()),
            ConversationChange::ToolInputDelta { target, .. }
            | ConversationChange::ToolOutputDelta { target, .. } => Some(target.item()),
            _ => None,
        };
        if self.seen_history_overflowed
            && append_item.is_some_and(|item| !self.seen_overflow_reconciled.contains(item))
        {
            return Err(ConversationError::SeenHistoryOverflow);
        }
        let existed_before = self.index.contains_key(id);
        let removed_before = self.removed.get(id).copied();
        // Snapshot the target entry, its ordinal slots and the pending
        // change log so a failed apply can be rolled back in full, not
        // only when the failing event created the entry.
        let prior_entry = self
            .index
            .get(id)
            .copied()
            .and_then(|index| self.entries.get(index))
            .cloned();
        let prior_ordinals = [
            self.part_ordinals.get(&(id.clone(), false)).cloned(),
            self.part_ordinals.get(&(id.clone(), true)).cloned(),
        ];
        let prior_changes = self.changes.clone();
        let changed_result = {
            let mut apply_change = || -> Result<bool, ConversationError> {
                Ok(match event.change() {
                    ConversationChange::EntryStarted(entry) => {
                        if self.index.contains_key(entry.item()) {
                            false
                        } else {
                            self.removed.remove(entry.item());
                            self.entries.push(MessageEntry {
                                message: entry.clone(),
                                content_rev: self.revision,
                            });
                            self.rebuild_index();
                            self.rebuild_part_ordinals(entry.item());
                            true
                        }
                    }
                    ConversationChange::EntryReplaced(entry) => {
                        if let Some(index) = self.index.get(entry.item()).copied() {
                            if self.entries[index].message == *entry {
                                false
                            } else {
                                self.entries[index].message = entry.clone();
                                self.rebuild_part_ordinals(entry.item());
                                true
                            }
                        } else {
                            self.removed.remove(entry.item());
                            self.entries.push(MessageEntry {
                                message: entry.clone(),
                                content_rev: self.revision,
                            });
                            self.rebuild_index();
                            self.rebuild_part_ordinals(entry.item());
                            true
                        }
                    }
                    ConversationChange::EntryRemoved(item) => {
                        // An unknown item still tombstones: a removal can legitimately
                        // arrive before the snapshot page that carried the item, and
                        // forgetting it would let that stale page resurrect it.
                        if let Some(index) = self.index.get(item).copied() {
                            self.seen_overflow_reconciled.remove(item);
                            self.entries.remove(index);
                            self.rebuild_index();
                            self.part_ordinals
                                .retain(|(part_item, _), _| part_item != item);
                            self.record_full_rebuild();
                            true
                        } else {
                            // Absent: only the tombstone is recorded (see
                            // the caller). No entry changed, so no update
                            // record is owed.
                            false
                        }
                    }
                    ConversationChange::TextStarted { target, kind } => {
                        self.ensure_part(target, *kind)?
                    }
                    ConversationChange::TextDelta {
                        target,
                        kind,
                        delta,
                    } => self.update_text(target, *kind, delta, false)?,
                    ConversationChange::TextFinalized { target, kind, text } => {
                        self.update_text(target, *kind, text, true)?
                    }
                    ConversationChange::ToolInputStarted { target, name, kind } => {
                        self.ensure_tool(target, name, *kind)?
                    }
                    ConversationChange::ToolInputDelta { target, delta } => {
                        self.update_tool_input(target, delta, false)?
                    }
                    ConversationChange::ToolInputFinalized { target, text } => {
                        self.update_tool_input(target, text, true)?
                    }
                    ConversationChange::ToolCalled {
                        target,
                        input,
                        executed,
                    } => {
                        let tool = self.tool_mut(target)?;
                        tool.executed = *executed;
                        tool.state = ToolState::Running {
                            output: None,
                            input: input.clone(),
                            metadata: DataValue::Null,
                        };
                        true
                    }
                    ConversationChange::ToolProgress {
                        target,
                        metadata,
                        changes,
                    } => {
                        let tool = self.tool_mut(target)?;
                        let changes_differ = tool.changes != *changes;
                        if let ToolState::Running {
                            metadata: current, ..
                        } = &mut tool.state
                        {
                            let metadata_differs = current != metadata;
                            if metadata_differs {
                                *current = metadata.clone();
                            }
                            if changes_differ {
                                tool.changes = changes.clone();
                            }
                            metadata_differs || changes_differ
                        } else {
                            false
                        }
                    }
                    ConversationChange::ToolOutputDelta { target, delta } => {
                        // Like every sibling tool event, an unknown target
                        // stays unseen so redelivery after the tool-intro
                        // event lands can still apply the preview.
                        let tool = self.tool_mut(target)?;
                        match &mut tool.state {
                            ToolState::Running { output, .. } => append_tool_output(output, delta),
                            _ => false,
                        }
                    }
                    ConversationChange::ToolSucceeded {
                        target,
                        content,
                        executed,
                    } => {
                        let tool = self.tool_mut(target)?;
                        let (input, metadata) = match &tool.state {
                            ToolState::Running {
                                input, metadata, ..
                            } => (input.clone(), metadata.clone()),
                            ToolState::Completed {
                                input, metadata, ..
                            } => (input.clone(), metadata.clone()),
                            ToolState::Error {
                                input, metadata, ..
                            } => (input.clone(), metadata.clone()),
                            _ => (DataValue::Null, DataValue::Null),
                        };
                        let output = settled_output(&tool.state);
                        tool.executed = *executed;
                        // A settle with no metadata slot of its own must not
                        // erase the running metadata: live adapters emit the
                        // final metadata as a progress update just before
                        // settling, and history carries it on the part.
                        tool.state = ToolState::Completed {
                            output,
                            input,
                            content: content.clone(),
                            metadata,
                        };
                        true
                    }
                    ConversationChange::ToolFailed {
                        target,
                        error,
                        content,
                        executed,
                    } => {
                        let tool = self.tool_mut(target)?;
                        let (input, metadata) = match &tool.state {
                            ToolState::Running {
                                input, metadata, ..
                            } => (input.clone(), metadata.clone()),
                            ToolState::Completed {
                                input, metadata, ..
                            } => (input.clone(), metadata.clone()),
                            ToolState::Error {
                                input, metadata, ..
                            } => (input.clone(), metadata.clone()),
                            _ => (DataValue::Null, DataValue::Null),
                        };
                        let output = settled_output(&tool.state);
                        tool.executed = *executed;
                        tool.state = ToolState::Error {
                            output,
                            input,
                            error: error.clone(),
                            content: content.clone(),
                            metadata,
                        };
                        true
                    }
                    ConversationChange::ToolReplaced { target, tool } => {
                        self.replace_tool(target, tool)?
                    }
                    ConversationChange::ToolChildrenReplaced { target, children } => {
                        let tool = self.tool_mut(target)?;
                        if tool.children == *children {
                            false
                        } else {
                            tool.children = children.clone();
                            true
                        }
                    }
                    ConversationChange::TurnStarted(_) | ConversationChange::Diagnostic(_) => {
                        unreachable!("non-content events returned above")
                    }
                })
            };
            apply_change()
        };
        let changed = match changed_result {
            Ok(changed) => changed,
            Err(error) => {
                // Roll back everything the failed apply touched: a helper
                // may have pushed gap pads or recorded ordinals on a
                // pre-existing entry before failing at a cap, and those
                // pads must not survive invisibly under a later retry.
                // Leave the event unseen so a redelivery can be applied
                // once its prerequisites land.
                if let Some(prior) = prior_entry {
                    if let Some(position) = self.index.get(id).copied() {
                        self.entries[position] = prior;
                    }
                    for (reasoning, slots) in [false, true].into_iter().zip(prior_ordinals) {
                        match slots {
                            Some(slots) => {
                                self.part_ordinals.insert((id.clone(), reasoning), slots);
                            }
                            None => {
                                self.part_ordinals.remove(&(id.clone(), reasoning));
                            }
                        }
                    }
                } else if !existed_before {
                    if let Some(position) = self.index.get(id).copied() {
                        self.entries.remove(position);
                        self.rebuild_index();
                    }
                    self.part_ordinals.retain(|(item, _), _| *item != *id);
                }
                self.changes = prior_changes;
                match removed_before {
                    Some(revision) => {
                        self.removed.insert(id.clone(), revision);
                    }
                    None => {
                        self.removed.remove(id);
                    }
                }
                return Err(error);
            }
        };
        if let Some(event_id) = &pending_event_id {
            self.remember_event(event_id);
        }
        if changed {
            match event.change() {
                ConversationChange::TextStarted { .. }
                | ConversationChange::TextDelta { .. }
                | ConversationChange::TextFinalized { .. }
                | ConversationChange::ToolInputDelta { .. }
                | ConversationChange::ToolInputFinalized { .. }
                | ConversationChange::ToolProgress { .. }
                | ConversationChange::ToolOutputDelta { .. } => self.bump_content_revision(),
                _ => self.bump_revision(),
            }
            if matches!(event.change(), ConversationChange::EntryRemoved(_)) {
                self.record_removal(id);
            }
            self.touch(id);
            self.record_updated(id);
            Ok(EventOutcome::Changed {
                revision: self.revision,
            })
        } else if !existed_before && matches!(event.change(), ConversationChange::EntryRemoved(_)) {
            // Tombstone-only removal of a never-seen item: advance the
            // revision so the tombstone orders after earlier snapshot
            // tickets, and record it, but emit no updated entry and no
            // payload touch for a row that never existed here.
            self.bump_revision();
            self.record_removal(id);
            Ok(EventOutcome::Changed {
                revision: self.revision,
            })
        } else {
            Ok(EventOutcome::Ignored(IgnoreReason::Inconsistent))
        }
    }

    fn ensure_assistant(
        &mut self,
        item: &ItemId,
        message: Option<&MessageId>,
    ) -> Result<(), ConversationError> {
        if let Some(index) = self.index.get(item).copied() {
            let existing = &self.entries[index].message;
            if let (Some(existing), Some(message)) = (existing.message(), message) {
                if existing != message {
                    return Err(ConversationError::ConflictingMessage);
                }
            }
            if !matches!(&existing.content, EntryContent::Assistant(_)) {
                return Err(ConversationError::NotAssistant(Box::new(item.clone())));
            }
            return Ok(());
        }
        let content = EntryContent::Assistant(Box::new(AssistantContent {
            agent: None,
            model: None,
            parts: Vec::new(),
            finish: None,
            raw_finish: None,
            error: None,
            cost: None,
            usage: None,
        }));
        let entry = ConversationEntry::new(
            item.clone(),
            message.cloned(),
            ConversationTime::default(),
            content,
        )
        .map_err(|_| ConversationError::ConflictingMessage)?;
        self.removed.remove(item);
        self.entries.push(MessageEntry {
            message: entry,
            content_rev: self.revision,
        });
        self.rebuild_index();
        Ok(())
    }
    fn assistant_mut(&mut self, item: &ItemId) -> Result<&mut AssistantContent, ConversationError> {
        let index = self
            .index
            .get(item)
            .copied()
            .ok_or_else(|| ConversationError::UnknownMessage(Box::new(item.clone())))?;
        match &mut self
            .entries
            .get_mut(index)
            .ok_or(ConversationError::InternalIndex)?
            .message
            .content
        {
            EntryContent::Assistant(assistant) => Ok(assistant),
            _ => Err(ConversationError::NotAssistant(Box::new(item.clone()))),
        }
    }
    /// Resolves one streamed fragment to its slot in the parts vector.
    ///
    /// Some servers (OpenCode's stream publisher) number text and reasoning
    /// fragments with independent counters, so ordinal 0 legitimately names
    /// one part of each kind in the same message, interleaved in arrival
    /// order. Turn-qualified items (Codex) share one counter across kinds,
    /// so their ordinal names the slot directly. Both readings are resolved
    /// without overwriting a part the reader may already have seen.
    fn part_slot(
        &self,
        item: &ItemId,
        kind: TextKind,
        ordinal: usize,
        parts_len: usize,
    ) -> Result<PartSlot, ConversationError> {
        if item.turn().is_some() {
            return Ok(PartSlot::Shared(ordinal));
        }
        // A bounded gap within one counter is tolerated exactly as the
        // shared-counter path tolerates it: the missing slots are recorded
        // as unknown parts by the caller. The gap is measured against the
        // parts vector, which is the hostile-ordinal bound.
        let known = self
            .part_ordinals
            .get(&(item.clone(), kind == TextKind::Reasoning))
            .map_or(0, Vec::len);
        if ordinal < known {
            let slots = self
                .part_ordinals
                .get(&(item.clone(), kind == TextKind::Reasoning))
                .expect("known slot count");
            return Ok(PartSlot::Existing(slots[ordinal]));
        }
        if ordinal > known.saturating_add(MAX_PART_GAP) {
            return Err(ConversationError::SparsePartGap {
                ordinal,
                current: known,
            });
        }
        let _ = parts_len;
        Ok(if ordinal == known {
            PartSlot::Append
        } else {
            PartSlot::Gap
        })
    }
    fn ensure_part(
        &mut self,
        target: &PartTarget,
        kind: TextKind,
    ) -> Result<bool, ConversationError> {
        let ordinal =
            usize::try_from(target.ordinal()).map_err(|_| ConversationError::OrdinalTooLarge)?;
        if ordinal >= MAX_PARTS_PER_MESSAGE {
            return Err(ConversationError::OrdinalTooLarge);
        }
        if !self.index.contains_key(target.item()) && ordinal > MAX_PART_GAP {
            return Err(ConversationError::SparsePartGap {
                ordinal,
                current: 0,
            });
        }
        self.ensure_assistant(target.item(), target.message())?;
        let item = target.item().clone();
        let parts_len = {
            let assistant = self.assistant_mut(&item)?;
            assistant.parts.len()
        };
        match self.part_slot(&item, kind, ordinal, parts_len)? {
            PartSlot::Shared(index) => {
                let assistant = self.assistant_mut(&item)?;
                if index > assistant.parts.len().saturating_add(MAX_PART_GAP) {
                    return Err(ConversationError::SparsePartGap {
                        ordinal,
                        current: assistant.parts.len(),
                    });
                }
                while assistant.parts.len() < index {
                    assistant.parts.push(ContentPart::Unknown(None));
                }
                let desired = match kind {
                    TextKind::Answer => ContentPart::Text(String::new()),
                    TextKind::Reasoning => ContentPart::Reasoning {
                        text: String::new(),
                        created: None,
                        completed: None,
                    },
                };
                if index < assistant.parts.len() {
                    match (&assistant.parts[index], kind) {
                        (ContentPart::Text(_), TextKind::Answer)
                        | (ContentPart::Reasoning { .. }, TextKind::Reasoning) => Ok(false),
                        (ContentPart::Unknown(None), _) => {
                            assistant.parts[index] = desired;
                            Ok(true)
                        }
                        _ => Err(ConversationError::InconsistentPart { ordinal }),
                    }
                } else {
                    assistant.parts.push(desired);
                    Ok(true)
                }
            }
            PartSlot::Existing(index) => {
                let assistant = self.assistant_mut(&item)?;
                let desired = match kind {
                    TextKind::Answer => ContentPart::Text(String::new()),
                    TextKind::Reasoning => ContentPart::Reasoning {
                        text: String::new(),
                        created: None,
                        completed: None,
                    },
                };
                match (&assistant.parts[index], kind) {
                    (ContentPart::Text(_), TextKind::Answer)
                    | (ContentPart::Reasoning { .. }, TextKind::Reasoning) => Ok(false),
                    (ContentPart::Unknown(None), _) => {
                        assistant.parts[index] = desired;
                        Ok(true)
                    }
                    _ => Err(ConversationError::InconsistentPart { ordinal }),
                }
            }
            PartSlot::Append | PartSlot::Gap => {
                let desired = match kind {
                    TextKind::Answer => ContentPart::Text(String::new()),
                    TextKind::Reasoning => ContentPart::Reasoning {
                        text: String::new(),
                        created: None,
                        completed: None,
                    },
                };
                self.append_part(item, kind, ordinal, desired)
            }
        }
    }
    fn append_part(
        &mut self,
        item: ItemId,
        kind: TextKind,
        ordinal: usize,
        desired: ContentPart,
    ) -> Result<bool, ConversationError> {
        // For a within-bound gap, earlier lost fragments of this kind occupy
        // unknown slots so later ordinals stay aligned.
        let known = self
            .part_ordinals
            .get(&(item.clone(), kind == TextKind::Reasoning))
            .map_or(0, Vec::len);
        let mut wanted = known;
        while wanted < ordinal {
            let slot = {
                let assistant = self.assistant_mut(&item)?;
                if assistant.parts.len() >= MAX_PARTS_PER_MESSAGE {
                    return Err(ConversationError::OrdinalTooLarge);
                }
                let slot = assistant.parts.len();
                assistant.parts.push(ContentPart::Unknown(None));
                slot
            };
            self.part_ordinals
                .entry((item.clone(), kind == TextKind::Reasoning))
                .or_default()
                .push(slot);
            wanted += 1;
        }
        let index = {
            let assistant = self.assistant_mut(&item)?;
            if assistant.parts.len() >= MAX_PARTS_PER_MESSAGE {
                return Err(ConversationError::OrdinalTooLarge);
            }
            let index = assistant.parts.len();
            assistant.parts.push(desired);
            index
        };
        self.part_ordinals
            .entry((item, kind == TextKind::Reasoning))
            .or_default()
            .push(index);
        Ok(true)
    }
    fn update_text(
        &mut self,
        target: &PartTarget,
        kind: TextKind,
        value: &str,
        replace: bool,
    ) -> Result<bool, ConversationError> {
        let ordinal =
            usize::try_from(target.ordinal()).map_err(|_| ConversationError::OrdinalTooLarge)?;
        let created = self.ensure_part(target, kind)?;
        // The slot is now recorded (or already existed); resolve it again
        // against the parts the ensure step left behind.
        let item = target.item().clone();
        let index = match self.part_slot(&item, kind, ordinal, 0)? {
            PartSlot::Shared(index) | PartSlot::Existing(index) => index,
            PartSlot::Append | PartSlot::Gap => {
                let slots = self
                    .part_ordinals
                    .get(&(item.clone(), kind == TextKind::Reasoning))
                    .expect("ensure recorded the slot");
                *slots.last().expect("recorded slot")
            }
        };
        let entry_total = {
            let assistant = self.assistant_mut(&item)?;
            streamed_entry_bytes(&assistant.parts)
        };
        let assistant = self.assistant_mut(&item)?;
        let text = match (&mut assistant.parts[index], kind) {
            (ContentPart::Text(text), TextKind::Answer)
            | (ContentPart::Reasoning { text, .. }, TextKind::Reasoning) => text,
            _ => return Err(ConversationError::InconsistentPart { ordinal }),
        };
        if replace {
            if text == value {
                Ok(created)
            } else {
                check_streamed_growth(entry_total, text.len(), value.len())?;
                text.clear();
                text.push_str(value);
                Ok(true)
            }
        } else if value.is_empty() {
            Ok(created)
        } else {
            check_streamed_growth(entry_total, text.len(), text.len() + value.len())?;
            text.push_str(value);
            Ok(true)
        }
    }
    fn ensure_tool(
        &mut self,
        target: &ToolTarget,
        name: &str,
        kind: ToolKind,
    ) -> Result<bool, ConversationError> {
        self.ensure_assistant(target.item(), Some(target.message()))?;
        let assistant = self.assistant_mut(target.item())?;
        if assistant
            .parts
            .iter()
            .any(|part| matches!(part, ContentPart::Tool(tool) if tool.id == target.native()))
        {
            return Ok(false);
        }
        if assistant.parts.len() >= MAX_PARTS_PER_MESSAGE {
            return Err(ConversationError::OrdinalTooLarge);
        }
        assistant.parts.push(ContentPart::Tool(Box::new(ToolCall {
            kind,
            id: target.native().into(),
            name: name.into(),
            executed: false,
            state: ToolState::Streaming {
                input: String::new(),
            },
            time: ConversationTime::default(),
            children: Vec::new(),
            changes: Vec::new(),
        })));
        Ok(true)
    }
    fn tool_mut(&mut self, target: &ToolTarget) -> Result<&mut ToolCall, ConversationError> {
        if let Some(existing) = self
            .message(target.item())
            .and_then(ConversationEntry::message)
        {
            if existing != target.message() {
                return Err(ConversationError::ConflictingMessage);
            }
        }
        let assistant = self.assistant_mut(target.item())?;
        assistant
            .parts
            .iter_mut()
            .find_map(|part| match part {
                ContentPart::Tool(tool) if tool.id == target.native() => Some(tool.as_mut()),
                _ => None,
            })
            .ok_or_else(|| ConversationError::UnknownToolCall(target.native().into()))
    }
    fn update_tool_input(
        &mut self,
        target: &ToolTarget,
        value: &str,
        replace: bool,
    ) -> Result<bool, ConversationError> {
        let entry_total = {
            let assistant = self.assistant_mut(target.item())?;
            streamed_entry_bytes(&assistant.parts)
        };
        let tool = self.tool_mut(target)?;
        match &mut tool.state {
            ToolState::Streaming { input } => {
                if replace {
                    if input == value {
                        Ok(false)
                    } else {
                        check_streamed_growth(entry_total, input.len(), value.len())?;
                        input.clear();
                        input.push_str(value);
                        Ok(true)
                    }
                } else if value.is_empty() {
                    Ok(false)
                } else {
                    check_streamed_growth(entry_total, input.len(), input.len() + value.len())?;
                    input.push_str(value);
                    Ok(true)
                }
            }
            _ => Err(ConversationError::ToolStateOutOfOrder {
                id: target.native().into(),
            }),
        }
    }
    fn replace_tool(
        &mut self,
        target: &PartTarget,
        tool: &ToolCall,
    ) -> Result<bool, ConversationError> {
        let ordinal =
            usize::try_from(target.ordinal()).map_err(|_| ConversationError::OrdinalTooLarge)?;
        if ordinal >= MAX_PARTS_PER_MESSAGE {
            return Err(ConversationError::OrdinalTooLarge);
        }
        if !self.index.contains_key(target.item()) && ordinal > MAX_PART_GAP {
            return Err(ConversationError::SparsePartGap {
                ordinal,
                current: 0,
            });
        }
        self.ensure_assistant(target.item(), target.message())?;
        let assistant = self.assistant_mut(target.item())?;
        if ordinal > assistant.parts.len().saturating_add(MAX_PART_GAP) {
            return Err(ConversationError::SparsePartGap {
                ordinal,
                current: assistant.parts.len(),
            });
        }
        while assistant.parts.len() < ordinal {
            assistant.parts.push(ContentPart::Unknown(None));
        }
        let replacement = ContentPart::Tool(Box::new(tool.clone()));
        if ordinal == assistant.parts.len() {
            assistant.parts.push(replacement);
            Ok(true)
        } else if assistant.parts[ordinal] == replacement {
            Ok(false)
        } else if matches!(
            &assistant.parts[ordinal],
            ContentPart::Tool(_) | ContentPart::Unknown(None)
        ) {
            assistant.parts[ordinal] = replacement;
            Ok(true)
        } else {
            Err(ConversationError::InconsistentPart { ordinal })
        }
    }
}

#[cfg(test)]
mod tests {
    use harness_api::DataValue;

    use harness_api::ToolOutput;
    use harness_api::ToolState;

    use super::append_tool_output;
    use super::settled_output;
    use super::RUNNING_OUTPUT_LIMIT;

    #[test]
    fn deltas_accumulate_and_a_settle_keeps_the_text_without_streaming() {
        let mut output = None;
        assert!(append_tool_output(&mut output, "running "));
        assert!(append_tool_output(&mut output, "tests"));
        assert!(!append_tool_output(&mut output, ""));
        assert_eq!(
            output.clone(),
            Some(ToolOutput {
                text: "running tests".into(),
                truncated: false,
                streaming: true,
            })
        );
        let settled = ToolState::Completed {
            input: DataValue::Null,
            content: Vec::new(),
            metadata: DataValue::Null,
            output,
        };
        assert_eq!(
            settled_output(&settled),
            Some(ToolOutput {
                text: "running tests".into(),
                truncated: false,
                streaming: false,
            })
        );
    }

    #[test]
    fn running_output_keeps_a_bounded_utf8_prefix() {
        let mut output = None;
        let prefix = "x".repeat(RUNNING_OUTPUT_LIMIT - 1);
        assert!(append_tool_output(&mut output, &prefix));
        assert!(append_tool_output(&mut output, "é"));
        assert!(!append_tool_output(&mut output, "later"));
        assert_eq!(
            output,
            Some(ToolOutput {
                text: prefix,
                truncated: true,
                streaming: true,
            })
        );
    }
}
