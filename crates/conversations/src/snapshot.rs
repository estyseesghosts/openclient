use std::collections::HashMap;
use std::collections::HashSet;

use harness_api::ConversationEntry;
use harness_api::ItemId;

use crate::error::ConversationError;
use crate::store::ConversationStore;
use crate::store::MessageEntry;
use crate::types::SnapshotOutcome;
use crate::types::SnapshotTicket;

impl ConversationStore {
    /// Merge a server-ordered page without overwriting items newer than the ticket.
    /// Every target is validated before the first mutation.
    ///
    /// # Errors
    ///
    /// Returns [`ConversationError::WrongSession`] if a message belongs to another session, and [`ConversationError::StaleSnapshot`] if the ticket is older than the oldest safe ticket. A stale ticket also marks the store for reconciliation.
    pub fn apply_snapshot(
        &mut self,
        ticket: SnapshotTicket,
        messages: Vec<ConversationEntry>,
    ) -> Result<SnapshotOutcome, ConversationError> {
        for message in &messages {
            self.ensure_session(message.item().session())?;
        }
        if ticket.revision < self.oldest_safe_ticket {
            self.requires_reconciliation = true;
            return Err(ConversationError::StaleSnapshot);
        }
        let mut incoming = Vec::with_capacity(messages.len());
        let mut incoming_ids = HashSet::with_capacity(messages.len());
        let mut preserved_newer = false;
        for message in messages {
            let id = message.item().clone();
            if !incoming_ids.insert(id.clone()) {
                continue;
            }
            if self
                .removed
                .get(&id)
                .is_some_and(|revision| *revision > ticket.revision)
            {
                preserved_newer = true;
                continue;
            }
            self.removed.remove(&id);
            let existing = self
                .index
                .get(&id)
                .and_then(|index| self.entries.get(*index));
            if let Some(existing) = existing {
                if existing.content_rev > ticket.revision {
                    preserved_newer |= existing.message != message;
                    incoming.push(existing.clone());
                    continue;
                }
                let rev = if existing.message == message {
                    existing.content_rev
                } else {
                    self.bump_revision();
                    self.revision
                };
                incoming.push(MessageEntry {
                    message,
                    content_rev: rev,
                });
            } else {
                self.bump_revision();
                incoming.push(MessageEntry {
                    message,
                    content_rev: self.revision,
                });
            }
        }
        // Entries absent from the snapshot are preserved when they precede
        // the first overlap (older pages already loaded) or are newer than
        // the ticket. Reinsert each at its original neighbors instead of
        // appending at the end, so a newer local row keeps its place.
        let first_overlap = self
            .entries
            .iter()
            .position(|entry| incoming_ids.contains(entry.message.item()));
        let old_ids: Vec<ItemId> = self
            .entries
            .iter()
            .map(|entry| entry.message.item().clone())
            .collect();
        let mut preserved: Vec<MessageEntry> = Vec::new();
        for (index, entry) in self.entries.iter().enumerate() {
            let id = entry.message.item();
            if incoming_ids.contains(id) {
                continue;
            }
            let in_prefix = first_overlap.is_some_and(|first| index < first);
            let streaming = self.live_only.get(id).copied().unwrap_or(false);
            if in_prefix || entry.content_rev > ticket.revision || streaming {
                preserved_newer |= entry.content_rev > ticket.revision;
                preserved.push(entry.clone());
            }
        }
        // Reinsert preserved entries in one linear pass: a single walk
        // over the old order records, for each preserved entry, the
        // nearest preceding incoming neighbour, and a reverse walk
        // records the nearest following one. Bucketing by anchor keeps
        // the merge linear instead of rescanning both lists per entry.
        let incoming_positions: HashMap<ItemId, usize> = incoming
            .iter()
            .enumerate()
            .map(|(position, entry)| (entry.message.item().clone(), position))
            .collect();
        let preserved_ids: HashSet<ItemId> = preserved
            .iter()
            .map(|entry| entry.message.item().clone())
            .collect();
        let mut after_anchor: HashMap<ItemId, Option<usize>> = HashMap::new();
        let mut last_incoming: Option<usize> = None;
        for old_id in &old_ids {
            if let Some(position) = incoming_positions.get(old_id) {
                last_incoming = Some(*position);
            } else if preserved_ids.contains(old_id) {
                after_anchor.insert(old_id.clone(), last_incoming);
            }
        }
        let mut before_anchor: HashMap<ItemId, Option<usize>> = HashMap::new();
        let mut next_incoming: Option<usize> = None;
        for old_id in old_ids.iter().rev() {
            if let Some(position) = incoming_positions.get(old_id) {
                next_incoming = Some(*position);
            } else if preserved_ids.contains(old_id) {
                before_anchor.insert(old_id.clone(), next_incoming);
            }
        }
        let mut after_buckets: HashMap<usize, Vec<MessageEntry>> = HashMap::new();
        let mut before_buckets: HashMap<usize, Vec<MessageEntry>> = HashMap::new();
        let mut tail: Vec<MessageEntry> = Vec::new();
        for entry in preserved {
            let id = entry.message.item();
            match after_anchor.get(id).copied().flatten() {
                Some(position) => after_buckets.entry(position).or_default().push(entry),
                None => match before_anchor.get(id).copied().flatten() {
                    Some(position) => before_buckets.entry(position).or_default().push(entry),
                    None => tail.push(entry),
                },
            }
        }
        let mut merged: Vec<MessageEntry> = Vec::with_capacity(incoming.len() + tail.len());
        for (position, entry) in incoming.into_iter().enumerate() {
            if let Some(mut bucket) = before_buckets.remove(&position) {
                merged.append(&mut bucket);
            }
            merged.push(entry);
            if let Some(mut bucket) = after_buckets.remove(&position) {
                merged.append(&mut bucket);
            }
        }
        merged.extend(tail);
        let incoming = merged;
        let changed =
            self.entries.len() != incoming.len()
                || self.entries.iter().zip(&incoming).any(|(old, new)| {
                    old.message != new.message || old.content_rev != new.content_rev
                });
        // An entry whose message did not change keeps the part identities its
        // stream gave it. Deriving them again would name them differently, and
        // the next fragment would open a second copy of the part.
        let unchanged: HashSet<ItemId> = incoming
            .iter()
            .filter(|entry| self.message(entry.message.item()) == Some(&entry.message))
            .map(|entry| entry.message.item().clone())
            .collect();
        self.entries = incoming;
        self.rebuild_index();
        let current_ids: HashSet<ItemId> = self.index.keys().cloned().collect();
        self.part_ordinals
            .retain(|(id, _), _| current_ids.contains(id));
        self.part_slots.retain(|id, _| current_ids.contains(id));
        self.live_only.retain(|id, _| current_ids.contains(id));
        if changed {
            self.record_full_rebuild();
        }
        let ordinal_items: Vec<ItemId> = self
            .entries
            .iter()
            .map(|entry| entry.message.item().clone())
            .filter(|id| !unchanged.contains(id) || !self.part_slots.contains_key(id))
            .collect();
        for id in &ordinal_items {
            self.rebuild_part_slots(id);
        }
        // Only entries this page actually carried are reconciled against
        // server state; entries outside the page keep fail-closed append
        // protection until a page carries them too.
        let carried: Vec<ItemId> = incoming_ids.into_iter().collect();
        for id in &carried {
            self.live_only.remove(id);
        }
        self.reconcile_seen_overflow(carried);
        if preserved_newer {
            self.requires_reconciliation = true;
            Ok(SnapshotOutcome::MergedWithNewerLocalState)
        } else {
            self.requires_reconciliation = false;
            Ok(SnapshotOutcome::Applied)
        }
    }

    /// Prepend older rows in native order, discarding overlapping IDs.
    ///
    /// # Errors
    ///
    /// Returns [`ConversationError::WrongSession`] if a message belongs to another session. An older ticket marks the store for reconciliation instead of failing.
    pub fn prepend_history(
        &mut self,
        ticket: SnapshotTicket,
        messages: Vec<ConversationEntry>,
    ) -> Result<usize, ConversationError> {
        for message in &messages {
            self.ensure_session(message.item().session())?;
        }
        if ticket.revision < self.oldest_safe_ticket {
            self.requires_reconciliation = true;
            return Err(ConversationError::StaleSnapshot);
        }
        let mut known: HashSet<ItemId> = self
            .entries
            .iter()
            .map(|entry| entry.message.item().clone())
            .collect();
        let mut older = Vec::with_capacity(messages.len());
        for message in messages {
            if self
                .removed
                .get(message.item())
                .is_some_and(|revision| *revision > ticket.revision)
            {
                self.requires_reconciliation = true;
                continue;
            }
            if !known.insert(message.item().clone()) {
                continue;
            }
            self.removed.remove(message.item());
            self.bump_revision();
            older.push(MessageEntry {
                message,
                content_rev: self.revision,
            });
        }
        let added = older.len();
        if added > 0 {
            let new_ids: Vec<_> = older
                .iter()
                .map(|entry| entry.message.item().clone())
                .collect();
            let moved: Vec<_> = self
                .entries
                .iter()
                .map(|entry| entry.message.item().clone())
                .collect();
            for id in &new_ids {
                self.record_updated(id);
            }
            for id in &moved {
                self.record_moved(id);
            }
            let carried: Vec<ItemId> = older
                .iter()
                .map(|entry| entry.message.item().clone())
                .collect();
            older.append(&mut self.entries);
            self.entries = older;
            self.rebuild_index();
            self.reconcile_seen_overflow(carried);
            // Only the new rows need part identities. The loaded ones keep
            // theirs, which a stream may still be writing to.
            for id in &new_ids {
                self.rebuild_part_slots(id);
            }
        }
        Ok(added)
    }

    /// Insert a fetched authoritative entry immediately after the captured anchor.
    ///
    /// # Errors
    ///
    /// Returns [`ConversationError::WrongSession`] if the message or the anchor belongs to another session, and [`ConversationError::StaleSnapshot`] if the ticket is older than the oldest safe ticket.
    pub fn insert_authoritative(
        &mut self,
        ticket: SnapshotTicket,
        message: ConversationEntry,
        after: Option<&ItemId>,
    ) -> Result<bool, ConversationError> {
        self.ensure_session(message.item().session())?;
        if let Some(anchor) = after {
            self.ensure_session(anchor.session())?;
        }
        if ticket.revision < self.oldest_safe_ticket {
            self.requires_reconciliation = true;
            return Err(ConversationError::StaleSnapshot);
        }
        let id = message.item().clone();
        if self
            .removed
            .get(&id)
            .is_some_and(|revision| *revision > ticket.revision)
        {
            self.requires_reconciliation = true;
            return Ok(false);
        }
        if let Some(index) = self.index.get(&id).copied() {
            if self.entries[index].content_rev > ticket.revision
                && self.entries[index].message != message
            {
                self.requires_reconciliation = true;
                return Ok(false);
            }
        }
        self.removed.remove(&id);
        if let Some(index) = self.index.get(&id).copied() {
            if self.entries[index].message == message {
                self.reconcile_seen_overflow([id]);
                return Ok(false);
            }
            self.bump_revision();
            {
                let entry = &mut self.entries[index];
                entry.message = message;
                entry.content_rev = self.revision;
            }
            self.rebuild_part_slots(&id);
            self.record_updated(&id);
            self.reconcile_seen_overflow([id]);
            return Ok(true);
        }
        self.bump_revision();
        let position = after
            .and_then(|after| self.index.get(after).copied())
            .map_or(self.entries.len(), |index| index + 1);
        let moved: Vec<_> = self.entries[position..]
            .iter()
            .map(|entry| entry.message.item().clone())
            .collect();
        self.entries.insert(
            position,
            MessageEntry {
                message,
                content_rev: self.revision,
            },
        );
        self.record_updated(&id);
        for id in moved {
            self.record_moved(&id);
        }
        self.rebuild_index();
        self.rebuild_part_slots(&id);
        self.reconcile_seen_overflow([id]);
        Ok(true)
    }
}
