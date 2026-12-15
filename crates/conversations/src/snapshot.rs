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
            if in_prefix || entry.content_rev > ticket.revision {
                preserved_newer |= entry.content_rev > ticket.revision;
                preserved.push(entry.clone());
            }
        }
        for entry in preserved {
            let id = entry.message.item();
            let old_position = old_ids.iter().position(|old| old == id).unwrap_or(0);
            let mut insert_at = None;
            for previous in old_ids[..old_position].iter().rev() {
                if let Some(position) = incoming
                    .iter()
                    .position(|existing| existing.message.item() == previous)
                {
                    insert_at = Some(position + 1);
                    break;
                }
            }
            if insert_at.is_none() {
                for following in &old_ids[old_position + 1..] {
                    if let Some(position) = incoming
                        .iter()
                        .position(|existing| existing.message.item() == following)
                    {
                        insert_at = Some(position);
                        break;
                    }
                }
            }
            match insert_at {
                Some(position) => incoming.insert(position, entry),
                None => incoming.push(entry),
            }
        }
        let changed =
            self.entries.len() != incoming.len()
                || self.entries.iter().zip(&incoming).any(|(old, new)| {
                    old.message != new.message || old.content_rev != new.content_rev
                });
        self.entries = incoming;
        self.rebuild_index();
        let current_ids: HashSet<ItemId> = self.index.keys().cloned().collect();
        self.part_ordinals
            .retain(|(id, _), _| current_ids.contains(id));
        if changed {
            self.record_full_rebuild();
        }
        let ordinal_items: Vec<ItemId> = self
            .entries
            .iter()
            .map(|entry| entry.message.item().clone())
            .collect();
        for id in &ordinal_items {
            self.rebuild_part_ordinals(id);
        }
        // An authoritative page landed: dedupe risk from evicted ids is
        // reconciled against server state, so streamed appends may flow
        // again even when newer local rows were preserved.
        self.seen_history_overflowed = false;
        if preserved_newer {
            self.requires_reconciliation = true;
            Ok(SnapshotOutcome::MergedWithNewerLocalState)
        } else {
            self.requires_reconciliation = false;
            Ok(SnapshotOutcome::Applied)
        }
    }

    /// Prepend older rows in native order, discarding overlapping IDs.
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
            older.append(&mut self.entries);
            self.entries = older;
            self.rebuild_index();
            let ordinal_items: Vec<ItemId> = self
                .entries
                .iter()
                .map(|entry| entry.message.item().clone())
                .collect();
            for id in &ordinal_items {
                self.rebuild_part_ordinals(id);
            }
        }
        Ok(added)
    }

    /// Insert a fetched authoritative entry immediately after the captured anchor.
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
                return Ok(false);
            }
            self.bump_revision();
            {
                let entry = &mut self.entries[index];
                entry.message = message;
                entry.content_rev = self.revision;
            }
            self.rebuild_part_ordinals(&id);
            self.record_updated(&id);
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
        self.rebuild_part_ordinals(&id);
        Ok(true)
    }
}
