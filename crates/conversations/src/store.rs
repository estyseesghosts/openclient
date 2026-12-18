use std::cell::Cell;
use std::cell::RefCell;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::io::Write;
use std::mem::size_of;

use harness_api::ContentPart;
use harness_api::ConversationEntry;
use harness_api::Diagnostic;
use harness_api::EntryContent;
use harness_api::ItemId;
use harness_api::MessageId;
use harness_api::NativeEventId;
use harness_api::PartId;
use identity::SessionKey;

use crate::error::ConversationError;
use crate::types::ConversationRevision;
use crate::types::SnapshotTicket;
use crate::types::StoreChanges;
use crate::types::SEEN_EVENT_HISTORY;

const MAX_DIAGNOSTICS: usize = 128;

#[derive(Clone, Debug)]
pub(crate) struct MessageEntry {
    pub(crate) message: ConversationEntry,
    pub(crate) content_rev: ConversationRevision,
}

/// Canonical ordered state for one qualified session.
pub struct ConversationStore {
    pub(crate) session: SessionKey,
    pub(crate) revision: ConversationRevision,
    usage_revision: ConversationRevision,
    pub(crate) entries: Vec<MessageEntry>,
    pub(crate) index: HashMap<ItemId, usize>,
    pub(crate) seen_events: VecDeque<NativeEventId>,
    pub(crate) seen_set: HashSet<NativeEventId>,
    /// Set when seen-history eviction may have dropped the id of an event
    /// that could still be replayed. While set, streamed appends fail
    /// closed instead of risking a duplicate application, except for
    /// entries an authoritative page has actually carried (see
    /// `seen_overflow_reconciled`). The flag itself clears only once
    /// every retained entry has been reconciled.
    pub(crate) seen_history_overflowed: bool,
    /// Entries whose streamed appends are safe again because an
    /// authoritative page carried them after the seen-history overflow.
    /// Bounded by the retained entries: pruned whenever a page lands.
    pub(crate) seen_overflow_reconciled: HashSet<ItemId>,
    pub(crate) diagnostics: VecDeque<Diagnostic>,
    pub(crate) removed: HashMap<ItemId, ConversationRevision>,
    pub(crate) removal_order: VecDeque<(ItemId, ConversationRevision)>,
    pub(crate) oldest_safe_ticket: ConversationRevision,
    pub(crate) requires_reconciliation: bool,
    /// Per-kind ordinal -> index into the entry's parts, for entries built
    /// from streamed events. Some servers number text and reasoning
    /// fragments with independent counters, so both kinds can legitimately
    /// use ordinal 0 in one message; the parts vector stays in arrival
    /// order and this map says which slot each (kind, ordinal) owns.
    /// Rebuilt from the parts themselves whenever a snapshot replaces an
    /// entry wholesale.
    pub(crate) part_ordinals: HashMap<(ItemId, bool), Vec<usize>>,
    /// Part identity -> index into the entry's parts, per item. A streamed
    /// fragment resolves here first; only a new identity appends a part.
    pub(crate) part_slots: HashMap<ItemId, HashMap<PartId, usize>>,
    pub(crate) changes: StoreChanges,
    estimated_payloads: RefCell<HashMap<ItemId, usize>>,
    dirty_payload_ids: RefCell<HashSet<ItemId>>,
    estimated_payload_bytes: Cell<usize>,
    rebuild_payload_estimates: Cell<bool>,
}

impl ConversationStore {
    #[must_use]
    pub fn new(session: SessionKey) -> Self {
        Self {
            session,
            revision: ConversationRevision::INITIAL,
            usage_revision: ConversationRevision::INITIAL,
            entries: Vec::new(),
            index: HashMap::new(),
            seen_events: VecDeque::new(),
            seen_set: HashSet::new(),
            seen_history_overflowed: false,
            seen_overflow_reconciled: HashSet::new(),
            diagnostics: VecDeque::new(),
            removed: HashMap::new(),
            removal_order: VecDeque::new(),
            oldest_safe_ticket: ConversationRevision::INITIAL,
            requires_reconciliation: false,
            part_ordinals: HashMap::new(),
            part_slots: HashMap::new(),
            changes: StoreChanges::default(),
            estimated_payloads: RefCell::new(HashMap::new()),
            dirty_payload_ids: RefCell::new(HashSet::new()),
            estimated_payload_bytes: Cell::new(0),
            rebuild_payload_estimates: Cell::new(false),
        }
    }
    #[must_use]
    pub const fn session(&self) -> &SessionKey {
        &self.session
    }
    #[must_use]
    pub const fn revision(&self) -> ConversationRevision {
        self.revision
    }
    /// Changes when message order, token figures, or tool activity can change.
    #[must_use]
    pub const fn usage_revision(&self) -> ConversationRevision {
        self.usage_revision
    }
    #[must_use]
    pub const fn requires_reconciliation(&self) -> bool {
        self.requires_reconciliation
    }
    pub fn messages(&self) -> impl Iterator<Item = &ConversationEntry> {
        self.entries.iter().map(|entry| &entry.message)
    }
    /// Entries in order with their content revisions, without a lookup each.
    pub fn revisioned_messages(
        &self,
    ) -> impl Iterator<Item = (&ConversationEntry, ConversationRevision)> {
        self.entries
            .iter()
            .map(|entry| (&entry.message, entry.content_rev))
    }
    /// Bounded unknown-event excerpts, retained independently of transcript rows.
    pub fn diagnostics(&self) -> impl Iterator<Item = &Diagnostic> {
        self.diagnostics.iter()
    }
    /// Retains the newest bounded set of unrepresentable provider records.
    pub fn record_diagnostics(&mut self, diagnostics: impl IntoIterator<Item = Diagnostic>) {
        for diagnostic in diagnostics {
            // A re-read page repeats its rows; keep one copy of each.
            if self.diagnostics.contains(&diagnostic) {
                continue;
            }
            self.diagnostics.push_back(diagnostic);
            while self.diagnostics.len() > MAX_DIAGNOSTICS {
                self.diagnostics.pop_front();
            }
        }
    }

    #[must_use]
    pub fn message(&self, id: &ItemId) -> Option<&ConversationEntry> {
        self.index
            .get(id)
            .and_then(|index| self.entries.get(*index))
            .map(|entry| &entry.message)
    }
    #[must_use]
    pub fn message_revision(&self, id: &ItemId) -> Option<ConversationRevision> {
        self.index
            .get(id)
            .and_then(|index| self.entries.get(*index))
            .map(|entry| entry.content_rev)
    }
    #[must_use]
    pub const fn snapshot_ticket(&self) -> SnapshotTicket {
        SnapshotTicket {
            revision: self.revision,
        }
    }
    #[must_use]
    pub fn last_message_id(&self) -> Option<ItemId> {
        self.entries
            .last()
            .map(|entry| entry.message.item().clone())
    }

    /// Approximate retained payload and collection bytes, refreshed only for dirty items.
    #[must_use]
    pub fn estimated_retained_bytes(&self) -> usize {
        let payload_bytes = self.refresh_payload_estimates();
        let mut bytes = size_of::<Self>()
            .saturating_add(
                self.entries
                    .capacity()
                    .saturating_mul(size_of::<MessageEntry>()),
            )
            .saturating_add(
                self.index
                    .capacity()
                    .saturating_mul(size_of::<(ItemId, usize)>() + 1),
            )
            .saturating_add(
                self.seen_events
                    .capacity()
                    .saturating_mul(size_of::<NativeEventId>()),
            )
            .saturating_add(
                self.seen_set
                    .capacity()
                    .saturating_mul(size_of::<NativeEventId>() + 1),
            )
            .saturating_add(
                self.estimated_payloads
                    .borrow()
                    .capacity()
                    .saturating_mul(size_of::<(ItemId, usize)>() + 1),
            )
            .saturating_add(
                self.removed
                    .capacity()
                    .saturating_mul(size_of::<(ItemId, ConversationRevision)>() + 1),
            )
            .saturating_add(
                self.removal_order
                    .capacity()
                    .saturating_mul(size_of::<(ItemId, ConversationRevision)>()),
            )
            .saturating_add(
                self.diagnostics
                    .capacity()
                    .saturating_mul(size_of::<Diagnostic>()),
            )
            .saturating_add(
                self.part_ordinals
                    .capacity()
                    .saturating_mul(size_of::<((ItemId, bool), Vec<usize>)>() + 1),
            )
            .saturating_add(
                self.dirty_payload_ids
                    .borrow()
                    .capacity()
                    .saturating_mul(size_of::<ItemId>() + 1),
            )
            .saturating_add(
                self.changes
                    .updated
                    .capacity()
                    .saturating_mul(size_of::<ItemId>()),
            )
            .saturating_add(
                self.changes
                    .moved
                    .capacity()
                    .saturating_mul(size_of::<ItemId>()),
            )
            .saturating_add(payload_bytes);
        for id in self
            .index
            .keys()
            .chain(self.removed.keys())
            .chain(self.estimated_payloads.borrow().keys())
            .chain(self.dirty_payload_ids.borrow().iter())
            .chain(self.changes.updated.iter())
            .chain(self.changes.moved.iter())
        {
            bytes = bytes.saturating_add(item_heap_bytes(id));
        }
        for (id, _) in &self.removal_order {
            bytes = bytes.saturating_add(item_heap_bytes(id));
        }
        for id in self.seen_events.iter().chain(self.seen_set.iter()) {
            bytes = bytes
                .saturating_add(id.native().len())
                .saturating_add(id.session().session().as_str().len());
        }
        for diagnostic in &self.diagnostics {
            bytes = bytes
                .saturating_add(diagnostic.kind().len())
                .saturating_add(diagnostic.excerpt().len());
        }
        for (id, slots) in &self.part_slots {
            bytes = bytes.saturating_add(item_heap_bytes(id)).saturating_add(
                slots
                    .capacity()
                    .saturating_mul(size_of::<(PartId, usize)>()),
            );
        }
        for ((id, _), slots) in &self.part_ordinals {
            bytes = bytes
                .saturating_add(item_heap_bytes(id))
                .saturating_add(slots.capacity().saturating_mul(size_of::<usize>()))
                .saturating_add(size_of::<usize>());
        }
        bytes
    }
    fn refresh_payload_estimates(&self) -> usize {
        if self.rebuild_payload_estimates.replace(false) {
            let mut payloads = self.estimated_payloads.borrow_mut();
            payloads.clear();
            let mut total = 0usize;
            for entry in &self.entries {
                let Some(bytes) = estimated_payload(&entry.message) else {
                    self.rebuild_payload_estimates.set(true);
                    return usize::MAX;
                };
                payloads.insert(entry.message.item().clone(), bytes);
                total = total.saturating_add(bytes);
            }
            self.dirty_payload_ids.borrow_mut().clear();
            self.estimated_payload_bytes.set(total);
            return total;
        }
        let dirty_ids = std::mem::take(&mut *self.dirty_payload_ids.borrow_mut());
        let mut payloads = self.estimated_payloads.borrow_mut();
        let mut total = self.estimated_payload_bytes.get();
        for id in dirty_ids {
            if let Some(previous) = payloads.remove(&id) {
                total = total.saturating_sub(previous);
            }
            let Some(message) = self.message(&id) else {
                continue;
            };
            let Some(bytes) = estimated_payload(message) else {
                self.dirty_payload_ids.borrow_mut().insert(id);
                return usize::MAX;
            };
            payloads.insert(id, bytes);
            total = total.saturating_add(bytes);
        }
        self.estimated_payload_bytes.set(total);
        total
    }
    pub(crate) fn ensure_session(&self, session: &SessionKey) -> Result<(), ConversationError> {
        if session != &self.session {
            Err(ConversationError::WrongSession {
                expected: self.session.clone(),
                actual: session.clone(),
            })
        } else {
            Ok(())
        }
    }
    pub(crate) fn bump_revision(&mut self) {
        self.bump_content_revision();
        self.usage_revision = self.revision;
    }
    pub(crate) fn bump_content_revision(&mut self) {
        self.revision = ConversationRevision(self.revision.get() + 1);
    }
    pub(crate) fn touch(&mut self, id: &ItemId) {
        if let Some(index) = self.index.get(id).copied() {
            if let Some(entry) = self.entries.get_mut(index) {
                entry.content_rev = self.revision;
            }
        }
    }
    pub(crate) fn rebuild_index(&mut self) {
        self.index.clear();
        for (index, entry) in self.entries.iter().enumerate() {
            self.index.insert(entry.message.item().clone(), index);
        }
    }
    pub fn drain_changes(&mut self) -> StoreChanges {
        std::mem::take(&mut self.changes)
    }
    pub(crate) fn record_updated(&mut self, id: &ItemId) {
        if !self.changes.updated.contains(id) {
            self.changes.updated.push(id.clone());
        }
        self.dirty_payload_ids.borrow_mut().insert(id.clone());
    }
    pub(crate) fn record_moved(&mut self, id: &ItemId) {
        if !self.changes.moved.contains(id) {
            self.changes.moved.push(id.clone());
        }
    }
    pub(crate) fn record_full_rebuild(&mut self) {
        self.changes.full_rebuild = true;
        self.rebuild_payload_estimates.set(true);
    }
    pub(crate) fn record_removal(&mut self, id: &ItemId) {
        const MAX_TOMBSTONES: usize = 4096;
        self.removed.insert(id.clone(), self.revision);
        self.removal_order.push_back((id.clone(), self.revision));
        while self.removal_order.len() > MAX_TOMBSTONES {
            if let Some((expired, revision)) = self.removal_order.pop_front() {
                self.oldest_safe_ticket = self.oldest_safe_ticket.max(revision);
                if self.removed.get(&expired) == Some(&revision) {
                    self.removed.remove(&expired);
                }
            }
        }
    }
    /// Rebuilds one entry's part identities from its canonical parts.
    ///
    /// Committed content names its parts with `part_ids` when the backend
    /// supplied them; otherwise [`derived_part_ids`] names them. Live
    /// fragments arriving after the snapshot resolve against these
    /// identities. The per-kind positions are rebuilt alongside them, for
    /// the ordinal gap bookkeeping.
    pub(crate) fn rebuild_part_slots(&mut self, item: &ItemId) {
        self.part_ordinals.remove(&(item.clone(), false));
        self.part_ordinals.remove(&(item.clone(), true));
        self.part_slots.remove(item);
        let mut positions: Vec<(usize, bool, PartId)> = Vec::new();
        if let Some(entry) = self.message(item) {
            if let EntryContent::Assistant(assistant) = &entry.content {
                let ids = committed_part_ids(
                    item,
                    entry.message(),
                    &assistant.parts,
                    &assistant.part_ids,
                );
                for (index, (part, id)) in assistant.parts.iter().zip(ids).enumerate() {
                    let reasoning = match part {
                        ContentPart::Text(_) => false,
                        ContentPart::Reasoning { .. } => true,
                        _ => continue,
                    };
                    positions.push((index, reasoning, id));
                }
            }
        }
        let mut slots = HashMap::new();
        for (index, reasoning, id) in positions {
            self.part_ordinals
                .entry((item.clone(), reasoning))
                .or_default()
                .push(index);
            slots.insert(id, index);
        }
        if !slots.is_empty() {
            self.part_slots.insert(item.clone(), slots);
        }
    }
    /// Marks entries an authoritative page carried as safe for streamed
    /// appends again, pruning ids that are no longer retained. The
    /// overflow flag clears only when every retained entry is reconciled,
    /// so a partial or empty page cannot switch the protection off for
    /// entries it never carried.
    pub(crate) fn reconcile_seen_overflow(&mut self, carried: impl IntoIterator<Item = ItemId>) {
        self.seen_overflow_reconciled.extend(carried);
        self.seen_overflow_reconciled
            .retain(|id| self.index.contains_key(id));
        if self.seen_history_overflowed
            && self
                .entries
                .iter()
                .all(|entry| self.seen_overflow_reconciled.contains(entry.message.item()))
        {
            self.seen_history_overflowed = false;
            self.seen_overflow_reconciled.clear();
        }
    }
    pub(crate) fn remember_event(&mut self, id: &NativeEventId) -> bool {
        if !self.seen_set.insert(id.clone()) {
            return false;
        }
        self.seen_events.push_back(id.clone());
        while self.seen_events.len() > SEEN_EVENT_HISTORY {
            if let Some(expired) = self.seen_events.pop_front() {
                self.seen_set.remove(&expired);
                // An evicted id can no longer be recognized as a duplicate,
                // so a replayed stream may apply twice. Flag reconciliation
                // and remember the overflow so streamed appends can fail
                // closed until an authoritative snapshot lands, instead of
                // pretending dedupe still covers the whole stream.
                self.requires_reconciliation = true;
                self.seen_history_overflowed = true;
                // A fresh eviction may concern any entry, including ones
                // an earlier page reconciled, so their protection lapses
                // until a page carries them again.
                self.seen_overflow_reconciled.clear();
            }
        }
        true
    }
}

#[derive(Default)]
struct ByteCounter(usize);

fn item_heap_bytes(id: &ItemId) -> usize {
    let mut bytes = id
        .native()
        .len()
        .saturating_add(id.session().session().as_str().len());
    if let Some(turn) = id.turn() {
        bytes = bytes
            .saturating_add(turn.native().len())
            .saturating_add(turn.session().session().as_str().len());
    }
    bytes
}
fn estimated_payload(message: &ConversationEntry) -> Option<usize> {
    let mut counter = ByteCounter::default();
    serde_json::to_writer(&mut counter, message).ok()?;
    Some(counter.0)
}
impl Write for ByteCounter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(bytes.len());
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Names the parts of committed content. The backend's ids are used when they
/// cover every part; otherwise the ids are derived from kind and position.
pub(crate) fn committed_part_ids(
    item: &ItemId,
    message: Option<&MessageId>,
    parts: &[ContentPart],
    explicit: &[PartId],
) -> Vec<PartId> {
    if !explicit.is_empty() && explicit.len() == parts.len() {
        return explicit.to_vec();
    }
    derived_part_ids(item, message, parts)
}

/// The one derivation of part identity for committed content that carries no
/// ids: data written before `part_ids` existed, or a backend that cannot supply
/// them. Text and reasoning are named `{message}/{kind}/{k}`, where k is the
/// part's position among parts of its own kind, which is how opencode numbers
/// its streams. Tool and unknown parts are named by their position. The
/// message is its native id, or the item's native id when it has none.
pub(crate) fn derived_part_ids(
    item: &ItemId,
    message: Option<&MessageId>,
    parts: &[ContentPart],
) -> Vec<PartId> {
    let owner = message.map_or_else(
        || item.native().to_owned(),
        |message| message.native().to_owned(),
    );
    let mut texts = 0_usize;
    let mut reasonings = 0_usize;
    parts
        .iter()
        .enumerate()
        .map(|(index, part)| {
            let native = match part {
                ContentPart::Text(_) => {
                    texts += 1;
                    format!("{owner}/text/{}", texts - 1)
                }
                ContentPart::Reasoning { .. } => {
                    reasonings += 1;
                    format!("{owner}/reasoning/{}", reasonings - 1)
                }
                ContentPart::Tool(_) => format!("{owner}/tool/{index}"),
                ContentPart::Unknown(_) => format!("{owner}/unknown/{index}"),
            };
            PartId::try_new(native)
                .or_else(|_| PartId::try_new(format!("part/{index}")))
                .expect("a short fixed part id is valid")
        })
        .collect()
}
