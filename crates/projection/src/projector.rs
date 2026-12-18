use std::sync::Arc;

use crate::model::ChangeSet;
use crate::model::ItemKind;
use crate::model::ItemStatus;
use crate::model::TranscriptItem;
use crate::model::TranscriptItemId;
use crate::model::INLINE_PREVIEW_CHARS;
use crate::tools::ToolChild;

use crate::preview::text_preview;
use crate::tools::build_child;
use crate::tools::summarize;
use crate::tools::summarize_with;
use conversations::ConversationRevision;
use conversations::ConversationStore;
use harness_api::AssistantContent;
use harness_api::CompactionStatus;
use harness_api::ContentPart;
use harness_api::ConversationEntry;
use harness_api::ConversationTime;
use harness_api::DataValue;
use harness_api::EntryContent;
use harness_api::ItemId;
use harness_api::MessageId as DomainMessageId;
use harness_api::ObservedModel;
use harness_api::ShellStatus;
use harness_api::ToolCall;
use identity::MessageId;
use identity::MessageKey;
use identity::PartId;
use identity::PartKey;
use identity::SessionKey;
use identity::ToolCallId;

/// Materialized transcript with stable identities.
pub struct Projection {
    session: SessionKey,
    items: Vec<Arc<TranscriptItem>>,
    index: std::collections::HashMap<TranscriptItemId, usize>,
    /// Per-message projected rows in store order.
    raw: Vec<RawMessage>,
    /// Index of each message in `raw`.
    slots: std::collections::HashMap<ItemId, usize>,
    recomputed_last: usize,
    revision: u64,
    /// MCP server names reported for this transcript's location. Only these
    /// may be used to attribute a `server.tool` name.
    mcp_servers: std::collections::BTreeSet<String>,
}

struct RawMessage {
    revision: ConversationRevision,
    rows: Vec<Arc<TranscriptItem>>,
}

impl Projection {
    /// Creates an empty projection for one session.
    #[must_use]
    pub fn new(session: SessionKey) -> Self {
        Self {
            session,
            items: Vec::new(),
            index: std::collections::HashMap::new(),
            raw: Vec::new(),
            slots: std::collections::HashMap::new(),
            recomputed_last: 0,
            revision: 0,
            mcp_servers: std::collections::BTreeSet::new(),
        }
    }

    /// Replaces the location's MCP server names.
    ///
    /// Returns true when the visible labels can change; the caller must then
    /// refresh the projection. Cached message rows are cleared because a
    /// folded summary embeds the attribution.
    pub fn set_mcp_servers<'a>(&mut self, servers: impl IntoIterator<Item = &'a str>) -> bool {
        let next: std::collections::BTreeSet<String> =
            servers.into_iter().map(str::to_owned).collect();
        if next == self.mcp_servers {
            return false;
        }
        self.mcp_servers = next;
        self.raw.clear();
        self.slots.clear();
        true
    }

    /// The projected session.
    #[must_use]
    pub const fn session(&self) -> &SessionKey {
        &self.session
    }

    /// Current projection revision.
    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }

    /// Items in transcript order.
    #[must_use]
    pub fn items(&self) -> &[Arc<TranscriptItem>] {
        &self.items
    }

    /// Number of messages whose rows were rebuilt by the last refresh.
    ///
    /// Unchanged messages reuse their cached immutable rows, so a streamed
    /// delta normally reports one. This is a diagnostic for the incremental
    /// contract, not a public scaling promise.
    #[must_use]
    pub const fn recomputed_last(&self) -> usize {
        self.recomputed_last
    }

    /// Looks up one item by stable identity.
    #[must_use]
    pub fn item(&self, id: &TranscriptItemId) -> Option<&TranscriptItem> {
        self.index
            .get(id)
            .and_then(|index| self.items.get(*index))
            .map(Arc::as_ref)
    }

    /// Recomputes the whole projection from the store.
    ///
    /// Callers that own the store should drain its change log and use
    /// [`Self::refresh_changes`] so a streamed delta does not walk every
    /// message. This full walk remains the fallback for a new session, a bulk
    /// replacement and conformance tests.
    pub fn refresh(&mut self, store: &ConversationStore) -> ChangeSet {
        // Fail closed on a foreign store, like `inspect_item`: projecting
        // another session's messages would mix sessions row by row.
        if store.session() != &self.session {
            self.recomputed_last = 0;
            return ChangeSet {
                revision: self.revision,
                ..ChangeSet::default()
            };
        }
        let mut recomputed = 0;
        let count = store.messages().count();
        let mut raw = Vec::with_capacity(count);
        let mut slots = std::collections::HashMap::with_capacity(count);
        for (message, revision) in store.revisioned_messages() {
            // A known identity moves to the new map instead of being cloned.
            let (id, slot) = match self.slots.remove_entry(message.item()) {
                Some((id, slot)) => (id, Some(slot)),
                None => (message.item().clone(), None),
            };
            let reuse = slot
                .and_then(|slot| self.raw.get(slot))
                .filter(|cached| cached.revision == revision);
            let rows = match reuse {
                Some(cached) => cached.rows.clone(),
                None => {
                    recomputed += 1;
                    project_rows(&self.session, message, &self.mcp_servers)
                }
            };
            slots.insert(id, raw.len());
            raw.push(RawMessage { revision, rows });
        }
        self.replace_raw(raw, slots, recomputed)
    }

    /// Applies only the messages named by the store's change log.
    ///
    /// A change the log cannot express (`full_rebuild`) or any positional move
    /// falls back to the full walk. Content-only updates splice one message's
    /// rows and leave every other explicit row reference untouched.
    pub fn refresh_changes(
        &mut self,
        store: &ConversationStore,
        changes: &conversations::StoreChanges,
    ) -> ChangeSet {
        if store.session() != &self.session {
            self.recomputed_last = 0;
            return ChangeSet {
                revision: self.revision,
                ..ChangeSet::default()
            };
        }
        if changes.is_empty() {
            self.recomputed_last = 0;
            return ChangeSet {
                revision: self.revision,
                ..ChangeSet::default()
            };
        }
        if changes.full_rebuild
            || !changes.moved.is_empty()
            || changes
                .updated
                .iter()
                .any(|id| !self.slots.contains_key(id))
        {
            return self.refresh(store);
        }

        if let Some(published) = self.extend_tail_run(store, changes) {
            return published;
        }

        let mut recomputed = 0;
        let mut replacements = Vec::new();
        let mut same_shape = true;
        for id in &changes.updated {
            let Some(slot) = self.slots.get(id).copied() else {
                // A repeated removal can appear in a caller-supplied log.
                continue;
            };
            let Some(revision) = store.message_revision(id) else {
                self.raw.remove(slot);
                self.slots.remove(id);
                for index in self.slots.values_mut() {
                    if *index > slot {
                        *index -= 1;
                    }
                }
                same_shape = false;
                continue;
            };
            if self
                .raw
                .get(slot)
                .is_some_and(|cached| cached.revision == revision)
            {
                continue;
            }
            let Some(message) = store.message(id) else {
                return self.refresh(store);
            };
            let rows = project_rows(&self.session, message, &self.mcp_servers);
            if let Some(entry) = self.raw.get_mut(slot) {
                // Unfolded rows with unchanged identities cannot affect
                // adjacent tool runs or shift any published row.
                if same_shape
                    && entry.rows.len() == rows.len()
                    && entry.rows.iter().zip(&rows).all(|(old, new)| {
                        old.id == new.id && !is_mergeable_group(old) && !is_mergeable_group(new)
                    })
                {
                    replacements.extend(rows.iter().cloned());
                } else {
                    same_shape = false;
                }
                entry.revision = revision;
                entry.rows = rows;
            }
            recomputed += 1;
        }

        self.recomputed_last = recomputed;
        if same_shape {
            let mut published = ChangeSet::default();
            for item in replacements {
                // A replacement id missing from the published index (for
                // example a duplicate row id across messages) must not
                // panic mid-splice with `raw` already mutated; fall back
                // to rebuilding every row from the updated `raw`.
                let Some(&index) = self.index.get(&item.id) else {
                    return self.rebuild_items();
                };
                if self.items.get(index).is_none() {
                    return self.rebuild_items();
                }
                if item.content_rev != self.items[index].content_rev {
                    published.updated.push(item.id.clone());
                    self.items[index] = item;
                }
            }
            if !published.is_empty() {
                self.revision += 1;
            }
            published.revision = self.revision;
            return published;
        }
        self.rebuild_items()
    }

    fn replace_raw(
        &mut self,
        raw: Vec<RawMessage>,
        slots: std::collections::HashMap<ItemId, usize>,
        recomputed: usize,
    ) -> ChangeSet {
        self.raw = raw;
        self.slots = slots;
        self.recomputed_last = recomputed;
        self.rebuild_items()
    }

    /// Appends one new message that joins the open tool run at the transcript
    /// tail. The run row is rebuilt from its own children plus the joining
    /// call and replaced in place, so the merge is never recomputed over every
    /// row. Anything else (a text, reasoning or marker row, a failed call, an
    /// update to an older message, several changes at once) returns `None` and
    /// takes the general path, which produces the same rows.
    fn extend_tail_run(
        &mut self,
        store: &ConversationStore,
        changes: &conversations::StoreChanges,
    ) -> Option<ChangeSet> {
        let [id] = changes.updated.as_slice() else {
            return None;
        };
        if changes.full_rebuild || !changes.moved.is_empty() || self.slots.contains_key(id) {
            return None;
        }
        if store.messages().last().map(ConversationEntry::item) != Some(id) {
            return None;
        }
        let revision = store.message_revision(id)?;
        let tail = self.items.last()?.clone();
        if !is_mergeable_group(&tail) {
            return None;
        }
        let rows = project_rows(&self.session, store.messages().last()?, &self.mcp_servers);
        let [joining] = rows.as_slice() else {
            return None;
        };
        if !is_mergeable_group(joining) || joining.model != tail.model {
            return None;
        }
        let mut children = tail.children.clone();
        children.extend(joining.children.iter().cloned());
        let merged = Arc::new(tool_group(
            &tail.session,
            tail.item.clone(),
            tail.message.clone(),
            children,
            &tail.model,
            Some(&self.mcp_servers),
        ));
        if merged.id != tail.id {
            return None;
        }

        let mut published = ChangeSet::default();
        if merged.content_rev != tail.content_rev {
            published.updated.push(merged.id.clone());
            self.revision += 1;
        }
        let index = self.items.len() - 1;
        self.items[index] = merged;
        self.raw.push(RawMessage { revision, rows });
        self.slots.insert(id.clone(), self.raw.len() - 1);
        self.recomputed_last = 1;
        published.revision = self.revision;
        Some(published)
    }

    /// Flattens the cached message rows, merges adjacent tool runs and reuses
    /// the previous `Arc` for any run whose content revision did not move.
    fn rebuild_items(&mut self) -> ChangeSet {
        let total: usize = self.raw.iter().map(|entry| entry.rows.len()).sum();
        let mut flat = Vec::with_capacity(total);
        for entry in &self.raw {
            flat.extend(entry.rows.iter().cloned());
        }
        let trees = merge_delegate_trees(flat, &self.mcp_servers);
        let merged = merge_adjacent_tool_groups(trees, &self.mcp_servers);
        let next_items: Vec<Arc<TranscriptItem>> = merged
            .into_iter()
            .map(|item| {
                match self
                    .index
                    .get(&item.id)
                    .and_then(|index| self.items.get(*index))
                {
                    Some(existing) if existing.content_rev == item.content_rev => existing.clone(),
                    _ => item,
                }
            })
            .collect();

        let mut changes = ChangeSet::default();
        let same_shape = next_items.len() == self.items.len()
            && next_items
                .iter()
                .zip(&self.items)
                .all(|(new, old)| new.id == old.id);
        if same_shape {
            // Streaming updates keep every row in place. Compare by index so a
            // delta does not rebuild a 10,000-entry identity map.
            for (new, old) in next_items.iter().zip(&self.items) {
                if new.content_rev != old.content_rev {
                    changes.updated.push(new.id.clone());
                }
            }
            self.items = next_items;
        } else {
            let mut next_index = std::collections::HashMap::with_capacity(next_items.len());
            for (index, item) in next_items.iter().enumerate() {
                let id = item.id.clone();
                match self
                    .index
                    .get(&id)
                    .and_then(|current| self.items.get(*current))
                {
                    None => changes.inserted.push(id.clone()),
                    Some(existing) if existing.content_rev != item.content_rev => {
                        changes.updated.push(id.clone());
                    }
                    Some(_) => {}
                }
                next_index.insert(id, index);
            }
            for id in self.index.keys() {
                if !next_index.contains_key(id) {
                    changes.removed.push(id.clone());
                }
            }
            changes.reordered = relative_order_changed(&self.items, &next_items);
            self.items = next_items;
            self.index = next_index;
        }
        if !changes.is_empty() {
            self.revision += 1;
        }
        changes.revision = self.revision;
        changes
    }
}

/// Whether two item sequences place their common identities in a different
/// relative order.
///
/// Insertions and removals shift positions without reordering anything, so
/// they do not count. Comparing the surviving subsequence catches a genuine
/// structural move while leaving ordinary append/prepend refreshes unchanged.
fn relative_order_changed(old: &[Arc<TranscriptItem>], new: &[Arc<TranscriptItem>]) -> bool {
    let positions: std::collections::HashMap<&TranscriptItemId, usize> = old
        .iter()
        .enumerate()
        .map(|(index, item)| (&item.id, index))
        .collect();
    let mut last = None;
    for item in new {
        let Some(&position) = positions.get(&item.id) else {
            continue;
        };
        if last.is_some_and(|previous| position < previous) {
            return true;
        }
        last = Some(position);
    }
    false
}

/// Projects one canonical message into its own rows.
fn project_rows(
    session: &SessionKey,
    message: &ConversationEntry,
    mcp_servers: &std::collections::BTreeSet<String>,
) -> Vec<Arc<TranscriptItem>> {
    let mut projected = Vec::new();
    project_message(session, message, &mut projected);
    projected
        .into_iter()
        .map(|mut item| {
            if item.kind == ItemKind::ToolGroup && !item.children.is_empty() {
                item.heading = summarize_with(&item.children, mcp_servers);
            }
            Arc::new(item)
        })
        .collect()
}

fn plain_item(
    id: TranscriptItemId,
    entry: &ConversationEntry,
    kind: ItemKind,
    content_rev: u64,
    heading: String,
    body: String,
    status: ItemStatus,
) -> TranscriptItem {
    TranscriptItem {
        background: None,
        id,
        session: entry.item().session().clone(),
        item: entry.item().clone(),
        message: entry.message().cloned(),
        kind,
        content_rev,
        heading,
        body,
        status,
        has_full_content: false,
        truncated: false,
        shell_id: None,
        model: None,
        children: Vec::new(),
        diffs: Vec::new(),
        created_ms: None,
        duration_ms: None,
        exit_code: None,
        shell_end: None,
        marker: None,
    }
}

fn shell_duration_ms(time: &ConversationTime) -> Option<u64> {
    let created = time.created?;
    let completed = time.completed?;
    if !created.is_finite() || !completed.is_finite() || completed < created {
        return None;
    }
    Some((completed - created).round().max(0.0) as u64)
}

fn shell_exit_code(exit: Option<&DataValue>) -> Option<i32> {
    match exit? {
        DataValue::Signed(value) => i32::try_from(*value).ok(),
        DataValue::Unsigned(value) => i32::try_from(*value).ok(),
        DataValue::Text(value) => value.trim().parse().ok(),
        _ => None,
    }
}

/// Whether a failed call is split into its own row.
///
/// Failed calls split out, so a failure is never hidden inside a folded run
/// (E2). Delegate launches are the exception (M8): a failed delegate stays in
/// its tree with its failed status.
fn splits_out(child: &ToolChild) -> bool {
    child.failed() && child.kind != harness_api::ToolKind::Delegate
}

/// Whether a row is a group made only of delegate launches.
fn is_delegate_group(item: &TranscriptItem) -> bool {
    item.kind == ItemKind::ToolGroup
        && !item.children.is_empty()
        && item
            .children
            .iter()
            .all(|child| child.kind == harness_api::ToolKind::Delegate)
}

/// Whether a row sits between two delegate launches without ending their
/// agent tree. Reasoning and markers are the only such rows.
fn is_tree_interruption(item: &TranscriptItem) -> bool {
    matches!(item.kind, ItemKind::Reasoning | ItemKind::Marker)
}

/// Joins delegate launches into one agent tree across reasoning and markers
/// (M8).
///
/// Consecutive delegate-only groups of one model become one group whose
/// children are the launches in order. The interrupting rows still appear,
/// placed after the tree in their original order, so the reasoning is kept
/// and the tree stays whole. Any other row ends the tree. A tree of one
/// group keeps its original `Arc`.
fn merge_delegate_trees(
    items: Vec<Arc<TranscriptItem>>,
    mcp_servers: &std::collections::BTreeSet<String>,
) -> Vec<Arc<TranscriptItem>> {
    let mut out: Vec<Arc<TranscriptItem>> = Vec::with_capacity(items.len());
    let mut items = items.into_iter().peekable();
    while let Some(first) = items.next() {
        if !is_delegate_group(&first) {
            out.push(first);
            continue;
        }
        // The children are copied only once a second launch joins, so a row
        // that stays alone is never cloned.
        let mut children: Vec<ToolChild> = Vec::new();
        let mut trailing: Vec<Arc<TranscriptItem>> = Vec::new();
        let mut joined = false;
        loop {
            let mut interruptions = Vec::new();
            while items.peek().is_some_and(|next| is_tree_interruption(next)) {
                interruptions.extend(items.next());
            }
            let continues = items
                .peek()
                .is_some_and(|next| is_delegate_group(next) && next.model == first.model);
            if !continues {
                trailing.extend(interruptions);
                break;
            }
            if let Some(next) = items.next() {
                if !joined {
                    children.extend(first.children.iter().cloned());
                }
                children.extend(next.children.iter().cloned());
                joined = true;
                trailing.extend(interruptions);
            }
        }
        if joined {
            out.push(Arc::new(tool_group(
                &first.session,
                first.item.clone(),
                first.message.clone(),
                children,
                &first.model,
                Some(mcp_servers),
            )));
        } else {
            out.push(first);
        }
        out.extend(trailing);
    }
    out
}

/// Merges adjacent folded rows produced by consecutive tool-only messages.
///
/// A user turn, assistant prose or a failed call breaks the run. The run is
/// collected first and emitted once, so a long run does not copy its growing
/// child list at every step. A run of one keeps its original `Arc`; a longer
/// run rebuilds one row with the concatenated children, which keeps the same
/// row identity (the first group's) and the same content revision.
fn merge_adjacent_tool_groups(
    items: Vec<Arc<TranscriptItem>>,
    mcp_servers: &std::collections::BTreeSet<String>,
) -> Vec<Arc<TranscriptItem>> {
    let mut merged: Vec<Arc<TranscriptItem>> = Vec::new();
    let mut run: Vec<Arc<TranscriptItem>> = Vec::new();
    for item in items {
        let mergeable = is_mergeable_group(&item);
        let continues = mergeable && run.first().is_some_and(|first| first.model == item.model);
        if continues {
            run.push(item);
            continue;
        }
        flush_tool_run(&mut merged, &mut run, mcp_servers);
        if mergeable {
            run.push(item);
        } else {
            merged.push(item);
        }
    }
    flush_tool_run(&mut merged, &mut run, mcp_servers);
    merged
}

/// Whether one row can join a folded tool run.
fn is_mergeable_group(item: &TranscriptItem) -> bool {
    item.kind == ItemKind::ToolGroup
        && item.status != ItemStatus::Failed
        && !item.children.is_empty()
}

/// Emits one collected run: a single group is republished as-is, and a longer
/// run is rebuilt once from its concatenated children.
fn flush_tool_run(
    merged: &mut Vec<Arc<TranscriptItem>>,
    run: &mut Vec<Arc<TranscriptItem>>,
    mcp_servers: &std::collections::BTreeSet<String>,
) {
    match run.len() {
        0 => {}
        1 => merged.push(run.remove(0)),
        _ => {
            let first = &run[0];
            let mut children = Vec::new();
            for group in run.iter() {
                children.extend(group.children.iter().cloned());
            }
            merged.push(Arc::new(tool_group(
                &first.session,
                first.item.clone(),
                first.message.clone(),
                children,
                &first.model,
                Some(mcp_servers),
            )));
            run.clear();
        }
    }
}

fn project_message(
    session: &SessionKey,
    entry: &ConversationEntry,
    items: &mut Vec<TranscriptItem>,
) {
    let item = entry.item();
    let message = entry.message();
    match &entry.content {
        EntryContent::User { text, attachments } => {
            let created_ms = entry.time.created.map(|time| time as i64);
            let created_key =
                created_ms.map_or_else(|| "<absent>".to_owned(), |time| time.to_string());
            // Attachments are entry-only: the row carries no attachment
            // field, and export/renderer attachment detail reads the
            // canonical entry. Folding their count into the fingerprint
            // (only when present, so attachment-free rows keep their
            // revision) at least refreshes the row when one is added.
            let attachment_count = attachments.len().to_string();
            let mut fingerprint_parts: Vec<&str> = vec![text, &created_key];
            if !attachments.is_empty() {
                fingerprint_parts.push(&attachment_count);
            }
            let mut row = plain_item(
                TranscriptItemId::entry(item, message, "user"),
                entry,
                ItemKind::UserText,
                fingerprint(&fingerprint_parts),
                String::new(),
                text.clone(),
                ItemStatus::None,
            );
            row.created_ms = created_ms;
            items.push(row);
        }
        EntryContent::Assistant(assistant) => project_assistant(session, entry, assistant, items),
        EntryContent::System { text, .. } => {
            // Level and marker are typed on the entry; the row body is the
            // display text alone, so the projection stays unchanged.
            items.push(plain_item(
                TranscriptItemId::entry(item, message, "system"),
                entry,
                ItemKind::System,
                fingerprint(&[text]),
                String::new(),
                text.clone(),
                ItemStatus::None,
            ));
        }
        EntryContent::Synthetic {
            text,
            description,
            background,
        } => {
            let mut row = plain_item(
                TranscriptItemId::entry(item, message, "system"),
                entry,
                ItemKind::System,
                fingerprint(&[text, description.as_deref().unwrap_or("")]),
                String::new(),
                text.clone(),
                ItemStatus::None,
            );
            // A background-result completion notice keeps a typed
            // identity downstream instead of being recognised by its
            // body shape: presentation shows marked System rows in
            // Compact, like interruption markers.
            if description.as_deref() == Some(harness_api::BACKGROUND_RESULT_DESCRIPTION) {
                row.marker = Some(crate::model::MarkerKind::BackgroundResult);
                row.background = background.clone();
            }
            items.push(row);
        }
        EntryContent::Skill { name, text, .. } => {
            items.push(plain_item(
                TranscriptItemId::entry(item, message, "skill"),
                entry,
                ItemKind::Skill,
                fingerprint(&[name, text]),
                name.clone(),
                text.clone(),
                ItemStatus::Marker,
            ));
        }
        EntryContent::Shell {
            id,
            command,
            status,
            exit,
            output,
        } => {
            let (body, truncated) = output.as_ref().map_or_else(
                || (String::new(), false),
                |output| text_preview(&output.text, INLINE_PREVIEW_CHARS),
            );
            let row_status = match status {
                ShellStatus::Running => ItemStatus::Running,
                ShellStatus::Exited => ItemStatus::Completed,
                ShellStatus::Timeout => ItemStatus::TimedOut,
                ShellStatus::Unknown => ItemStatus::Unknown,
                ShellStatus::Killed => ItemStatus::Failed,
            };
            let shell_end = match status {
                ShellStatus::Exited => Some(crate::model::ShellEnd::Exited),
                ShellStatus::Timeout => Some(crate::model::ShellEnd::TimedOut),
                ShellStatus::Killed => Some(crate::model::ShellEnd::Killed),
                ShellStatus::Running | ShellStatus::Unknown => None,
            };
            let mut row = plain_item(
                TranscriptItemId::entry(item, message, "shell"),
                entry,
                ItemKind::Shell,
                0,
                command.clone(),
                body,
                row_status,
            );
            // `output.truncated` means the server already cut the retained
            // output; the local preview bound is a second, separate cut.
            // A server-truncated body is neither full nor complete, even
            // when it fits under the local preview limit.
            let server_truncated = output.as_ref().is_some_and(|output| output.truncated);
            row.has_full_content = output.is_some() && !server_truncated;
            row.truncated = truncated || server_truncated;
            row.shell_id = Some(id.clone());
            row.duration_ms = shell_duration_ms(&entry.time);
            row.exit_code = shell_exit_code(exit.as_ref());
            row.shell_end = shell_end;
            row.content_rev = fingerprint(&[
                &row.heading,
                &row.body,
                &format!("{row_status:?}"),
                id,
                &format!("{:?}", row.duration_ms),
                &format!("{:?}", row.exit_code),
                if row.has_full_content { "output" } else { "" },
                if row.truncated { "truncated" } else { "" },
                &format!("{:?}", row.shell_end),
            ]);
            items.push(row);
        }
        EntryContent::Compaction(compaction) => {
            let mut row = plain_item(
                TranscriptItemId::entry(item, message, "compaction"),
                entry,
                ItemKind::Compaction,
                fingerprint(&[compaction_status_word(compaction.status)]),
                "Context compacted".into(),
                compaction_status_word(compaction.status).to_owned(),
                ItemStatus::Marker,
            );
            row.has_full_content = true;
            items.push(row);
        }
        EntryContent::AgentSelected { agent, .. } => {
            items.push(plain_item(
                TranscriptItemId::entry(item, message, "agent-switched"),
                entry,
                ItemKind::Marker,
                fingerprint(&[agent]),
                "Agent switched".into(),
                agent.clone(),
                ItemStatus::Marker,
            ));
        }
        EntryContent::ModelSelected | EntryContent::LocationSwitched => {
            items.push(plain_item(
                TranscriptItemId::entry(item, message, "marker"),
                entry,
                ItemKind::Marker,
                fingerprint(&[item.native()]),
                "Session context changed".into(),
                String::new(),
                ItemStatus::Marker,
            ));
        }
        EntryContent::Idle { outcome, .. } => {
            // Only an interrupted end is a visible marker. A failed turn
            // already ends with its error content, and succeeded/unknown
            // idles stay protocol-only, as before. Presentation shows
            // `marker: Some(_)` rows in both modes.
            let marker = match outcome {
                harness_api::TurnOutcome::Interrupted => {
                    Some(crate::model::MarkerKind::Interrupted)
                }
                harness_api::TurnOutcome::Failed
                | harness_api::TurnOutcome::Succeeded
                | harness_api::TurnOutcome::Unknown => None,
            };
            if let Some(marker) = marker {
                let (heading, body) = match marker {
                    crate::model::MarkerKind::Interrupted => {
                        ("Interrupted".to_owned(), "Interrupted".to_owned())
                    }
                    crate::model::MarkerKind::Cancelled => {
                        ("Cancelled".to_owned(), "Cancelled".to_owned())
                    }
                    // Idle outcomes never carry this marker; it rides
                    // System rows for background-result notices.
                    crate::model::MarkerKind::BackgroundResult => {
                        ("Background result".to_owned(), String::new())
                    }
                };
                let mut row = plain_item(
                    TranscriptItemId::entry(item, message, "idle"),
                    entry,
                    ItemKind::Marker,
                    fingerprint(&[item.native()]),
                    heading,
                    body,
                    ItemStatus::Marker,
                );
                row.marker = Some(marker);
                items.push(row);
            }
        }
        EntryContent::Unknown(_) => {}
    }
}

fn project_assistant(
    session: &SessionKey,
    entry: &ConversationEntry,
    assistant: &AssistantContent,
    items: &mut Vec<TranscriptItem>,
) {
    let item = entry.item();
    let message = entry.message();
    let model = assistant.model.clone();
    let model_key = model
        .as_ref()
        .map(|model| format!("{}:{}", model.provider, model.model))
        .unwrap_or_default();
    let variant = model
        .as_ref()
        .and_then(|model| model.variant.as_deref())
        .unwrap_or_default();
    let created_ms = entry.time.created.map(|time| time as i64);
    let created_key = created_ms.map_or_else(|| "<absent>".to_owned(), |time| time.to_string());
    let mut pending: Vec<ToolChild> = Vec::new();
    let identities = assistant.part_identities(item, message);
    let owner = message.map_or_else(
        || item.native().to_owned(),
        |message| message.native().to_owned(),
    );
    for (ordinal, (part, identity)) in assistant.parts.iter().zip(identities.iter()).enumerate() {
        match part {
            ContentPart::Text(text) => {
                if text.trim().is_empty() {
                    continue;
                }
                flush_tools(session, entry, &mut pending, &model, items);
                let id =
                    TranscriptItemId::entry_part(item, message, part_segment(identity, &owner));
                let mut row = plain_item(
                    id,
                    entry,
                    ItemKind::AssistantText,
                    fingerprint(&[text, &model_key, variant, &created_key]),
                    String::new(),
                    text.clone(),
                    ItemStatus::None,
                );
                row.model = model.clone();
                row.created_ms = created_ms;
                items.push(row);
            }
            ContentPart::Reasoning {
                text,
                created,
                completed,
            } => {
                flush_tools(session, entry, &mut pending, &model, items);
                let id =
                    TranscriptItemId::entry_part(item, message, part_segment(identity, &owner));
                let running = created.is_some() && completed.is_none();
                let mut row = plain_item(
                    id,
                    entry,
                    ItemKind::Reasoning,
                    fingerprint(&[
                        text,
                        &model_key,
                        variant,
                        if running { "running" } else { "" },
                    ]),
                    "Reasoning".into(),
                    text.clone(),
                    if running {
                        ItemStatus::Running
                    } else {
                        ItemStatus::None
                    },
                );
                row.model = model.clone();
                items.push(row);
            }
            ContentPart::Tool(tool) => {
                for child in expanded_tool_children(entry, tool, ordinal) {
                    if splits_out(&child) {
                        flush_tools(session, entry, &mut pending, &model, items);
                        items.push(tool_group(
                            session,
                            item.clone(),
                            message.cloned(),
                            vec![child],
                            &model,
                            None,
                        ));
                    } else {
                        pending.push(child);
                    }
                }
            }
            ContentPart::Unknown(_) => {
                flush_tools(session, entry, &mut pending, &model, items);
                let id =
                    TranscriptItemId::entry_part(item, message, part_segment(identity, &owner));
                let mut row = plain_item(
                    id,
                    entry,
                    ItemKind::System,
                    fingerprint(&["unknown-part", &model_key, variant]),
                    "Unsupported part".into(),
                    "This server returned content this client does not understand.".into(),
                    ItemStatus::None,
                );
                row.model = model.clone();
                items.push(row);
            }
        }
    }
    flush_tools(session, entry, &mut pending, &model, items);
}

/// Emits one folded row for the pending tools.
///
/// A single call keeps its own label so a lone edit is not reduced to a vague
/// category. Two or more consecutive calls share a category summary.
fn flush_tools(
    session: &SessionKey,
    entry: &ConversationEntry,
    pending: &mut Vec<ToolChild>,
    model: &Option<ObservedModel>,
    items: &mut Vec<TranscriptItem>,
) {
    if pending.is_empty() {
        return;
    }
    let children = std::mem::take(pending);
    items.push(tool_group(
        session,
        entry.item().clone(),
        entry.message().cloned(),
        children,
        model,
        None,
    ));
}

fn tool_group(
    session: &SessionKey,
    item: ItemId,
    message: Option<DomainMessageId>,
    children: Vec<ToolChild>,
    model: &Option<ObservedModel>,
    mcp_servers: Option<&std::collections::BTreeSet<String>>,
) -> TranscriptItem {
    let first = children.first().expect("a tool group has a child");
    let heading = if children.len() == 1 {
        first.label.clone()
    } else {
        match mcp_servers {
            Some(servers) => summarize_with(&children, servers),
            None => summarize(&children),
        }
    };
    let body = children
        .iter()
        .rev()
        .find(|child| child.status == ItemStatus::Running)
        .map_or_else(String::new, |child| child.label.clone());
    let status = if children
        .iter()
        .any(|child| child.status == ItemStatus::Running)
    {
        ItemStatus::Running
    } else if children.iter().any(ToolChild::failed) {
        ItemStatus::Failed
    } else {
        ItemStatus::Completed
    };
    let mut material = vec![
        heading.clone(),
        body.clone(),
        model
            .as_ref()
            .map(|model| format!("{}:{}", model.provider, model.model))
            .unwrap_or_default(),
    ];
    for child in &children {
        material.push(child.id.as_str().to_owned());
        material.push(child.label.clone());
        material.push(format!("{:?}", child.status));
        material.push(child.body.clone());
        material.push(if child.truncated { "truncated" } else { "" }.to_owned());
        material.push(if child.has_full_content { "full" } else { "" }.to_owned());
        for diff in &child.diffs {
            material.push(diff.path.clone().unwrap_or_default());
            material.push(diff.counts());
            material.push(diff.hidden.to_string());
            material.push(if diff.numbered { "numbered" } else { "" }.to_owned());
            for line in &diff.lines {
                material.push(line.text.clone());
            }
        }
    }
    let refs: Vec<&str> = material.iter().map(String::as_str).collect();
    let truncated = children.iter().any(|child| child.truncated);
    // A group of one call shows that call's cards. A folded run of several
    // calls shows each call's own cards inside its children instead.
    let diffs = if children.len() == 1 {
        first.diffs.clone()
    } else {
        Vec::new()
    };
    TranscriptItem {
        background: None,
        id: TranscriptItemId::group(&first.id),
        session: session.clone(),
        item,
        message,
        kind: ItemKind::ToolGroup,
        content_rev: fingerprint(&refs),
        heading,
        body,
        status,
        has_full_content: false,
        truncated,
        shell_id: None,
        model: model.clone(),
        children,
        diffs,
        created_ms: None,
        duration_ms: None,
        exit_code: None,
        shell_end: None,
        marker: None,
    }
}

fn part_id(message: &MessageKey, suffix: &str) -> TranscriptItemId {
    let part = PartId::try_new(suffix).expect("part suffix is a non-empty static string");
    TranscriptItemId::part(&PartKey::new(message.clone(), part))
}

pub(crate) fn tool_row_id(
    entry: &ConversationEntry,
    native: &str,
    ordinal: usize,
) -> TranscriptItemId {
    let native = tool_native_segment(entry, native, ordinal);
    TranscriptItemId::entry_tool(entry.item(), entry.message(), &native)
}

/// The native segment of a tool row identity: the server's own id when it is a
/// usable tool id, else a local fallback scoped to the item and part ordinal.
/// This is the existing OpenCode behavior; it does not invent a message
/// identity.
pub(crate) fn tool_native_segment(
    entry: &ConversationEntry,
    native: &str,
    ordinal: usize,
) -> String {
    ToolCallId::try_new(native)
        .map(|id| id.as_str().to_owned())
        .unwrap_or_else(|_| format!("{}:local-tool-{ordinal}", entry.item().native()))
}

/// How far below a host call the projection expands nested calls. The host is
/// depth 0; calls at the cap render as ordinary tool rows and their own
/// children are not emitted, so a hostile or buggy server cannot make the
/// projection recurse (or emit rows) without bound.
pub(crate) const MAX_TOOL_CHILD_DEPTH: usize = 3;

/// The native segment for one script-internal call below its parent.
///
/// A child's native id is only meaningful inside its own script, so siblings,
/// nested calls, and calls from two scripts may all spell the same id. The
/// parent segment plus the child's index keep every row distinct even then.
pub(crate) fn tool_child_segment(parent: &str, index: usize, native: &str) -> String {
    let native = ToolCallId::try_new(native)
        .map(|id| id.as_str().to_owned())
        .unwrap_or_else(|_| "local".to_owned());
    format!("{parent}:child-{index}-{native}")
}

/// The rows one tool part contributes, in execution order.
///
/// A call with children (a code-mode script) contributes its children instead
/// of itself; a failed call still contributes its own row after its children,
/// so the script's own error is never hidden behind theirs. A call without
/// children, or at the depth cap, contributes just itself.
fn expanded_tool_children(
    entry: &ConversationEntry,
    tool: &ToolCall,
    ordinal: usize,
) -> Vec<ToolChild> {
    let segment = tool_native_segment(entry, &tool.id, ordinal);
    let id = tool_row_id(entry, &tool.id, ordinal);
    let mut rows = Vec::new();
    expand_tool(entry, tool, id, &segment, 0, &mut rows);
    rows
}

fn expand_tool(
    entry: &ConversationEntry,
    tool: &ToolCall,
    id: TranscriptItemId,
    segment: &str,
    depth: usize,
    rows: &mut Vec<ToolChild>,
) {
    if tool.children.is_empty() || depth >= MAX_TOOL_CHILD_DEPTH {
        rows.push(build_child(tool, id));
        return;
    }
    for (index, child) in tool.children.iter().enumerate() {
        let child_segment = tool_child_segment(segment, index, &child.id);
        let child_id = TranscriptItemId::entry_tool(entry.item(), entry.message(), &child_segment);
        expand_tool(entry, child, child_id, &child_segment, depth + 1, rows);
    }
    let host = build_child(tool, id);
    if host.failed() {
        rows.push(host);
    }
}

/// Returns the server shell identifier for one shell row identity.
///
/// The caller can then request a page of retained output from the server. The
/// returned string is not an identity and must be qualified by the session.
#[must_use]
pub fn shell_id_for_item(
    store: &ConversationStore,
    session: &SessionKey,
    id: &TranscriptItemId,
) -> Option<String> {
    if store.session() != session {
        return None;
    }
    for message in store.messages() {
        let EntryContent::Shell { id: shell_id, .. } = &message.content else {
            continue;
        };
        if &TranscriptItemId::entry(message.item(), message.message(), "shell") == id {
            return Some(shell_id.clone());
        }
    }
    None
}

#[cfg(test)]
fn bound(text: &str) -> (String, bool) {
    text_preview(text, INLINE_PREVIEW_CHARS)
}

/// The server's lifecycle word for one compaction. An unrecognised state is
/// named as unknown rather than shown as finished.
const fn compaction_status_word(status: CompactionStatus) -> &'static str {
    match status {
        CompactionStatus::Running => "running",
        CompactionStatus::Completed => "completed",
        CompactionStatus::Failed => "failed",
        CompactionStatus::Unknown => "unknown",
    }
}

fn fingerprint(parts: &[&str]) -> u64 {
    // FNV-1a keeps content revisions local, cheap and stable within a session.
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for part in parts {
        for byte in part.as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        hash ^= 0xff;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// Returns the stable identity an idle marker would use, for diagnostics.
#[must_use]
pub fn idle_marker_id(session: &SessionKey, message: &MessageId) -> TranscriptItemId {
    TranscriptItemId::message(&MessageKey::new(session.clone(), message.clone()), "idle")
}

/// The segment of an item id that a part contributes. The entry's id already
/// carries its message, so the segment is the part identity without that
/// prefix: `text/0` for opencode's first text part.
fn part_segment<'a>(identity: &'a harness_api::PartId, owner: &str) -> &'a str {
    let identity = identity.as_str();
    identity
        .strip_prefix(owner)
        .and_then(|rest| rest.strip_prefix('/'))
        .unwrap_or(identity)
}

/// Returns the stable identity of an assistant text part.
#[must_use]
pub fn assistant_text_id(
    session: &SessionKey,
    message: &MessageId,
    part: &harness_api::PartId,
) -> TranscriptItemId {
    let key = MessageKey::new(session.clone(), message.clone());
    part_id(&key, part_segment(part, &message.shared_spelling()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inspect_item;
    use conversations::EventOutcome;
    use protocol_v2::AssistantMessage;
    use protocol_v2::AssistantPart;
    use protocol_v2::DecodedEvent;
    use protocol_v2::Message;
    use protocol_v2::MessageTime;
    use protocol_v2::ToolCompleted;
    use protocol_v2::ToolPart;
    use protocol_v2::ToolState;

    // Legacy provider fixtures are translated at the test boundary, leaving the
    // reducer and projector under test on the canonical contract.
    struct ConversationStore(conversations::ConversationStore);

    impl ConversationStore {
        fn new(session: SessionKey) -> Self {
            Self(conversations::ConversationStore::new(session))
        }
        fn entries(&self, messages: Vec<Message>) -> Vec<ConversationEntry> {
            messages
                .into_iter()
                .map(|message| {
                    let raw = serde_json::to_value(message).expect("fixture serializes");
                    match backend_opencode::decode_history_entry(self.0.session(), &raw)
                        .expect("fixture translates")
                    {
                        backend_opencode::HistoryEntry::Entry(entry) => *entry,
                        backend_opencode::HistoryEntry::Diagnostic(_) => {
                            panic!("expected known message")
                        }
                    }
                })
                .collect()
        }
        fn apply_snapshot(
            &mut self,
            ticket: conversations::SnapshotTicket,
            messages: Vec<Message>,
        ) {
            let entries = self.entries(messages);
            self.0.apply_snapshot(ticket, entries).expect("snapshot");
        }
        fn prepend_history(&mut self, messages: Vec<Message>) {
            let entries = self.entries(messages);
            let ticket = self.0.snapshot_ticket();
            self.0.prepend_history(ticket, entries).expect("prepend");
        }
        fn apply_event(
            &mut self,
            id: &str,
            event: &DecodedEvent,
        ) -> Result<EventOutcome, conversations::ConversationError> {
            let (kind, data) = match event {
                DecodedEvent::TextStarted {
                    session_id,
                    message_id,
                    ordinal,
                } => (
                    "session.text.started",
                    serde_json::json!({"sessionID": session_id, "assistantMessageID": message_id, "ordinal": ordinal}),
                ),
                DecodedEvent::TextDelta {
                    session_id,
                    message_id,
                    ordinal,
                    delta,
                } => (
                    "session.text.delta",
                    serde_json::json!({"sessionID": session_id, "assistantMessageID": message_id, "ordinal": ordinal, "delta": delta}),
                ),
                DecodedEvent::ToolInputDelta {
                    session_id,
                    message_id,
                    tool_call_id,
                    delta,
                } => (
                    "session.tool.input.delta",
                    serde_json::json!({"sessionID": session_id, "assistantMessageID": message_id, "id": tool_call_id, "delta": delta}),
                ),
                DecodedEvent::Unknown { kind } => (kind.as_str(), serde_json::json!({})),
                _ => panic!("unsupported fixture event"),
            };
            let envelope: protocol_v2::EventEnvelope =
                serde_json::from_value(serde_json::json!({"id": id, "type": kind, "data": data}))
                    .expect("event fixture");
            let mut events =
                backend_opencode::translate_event(self.0.session().server(), &envelope)
                    .expect("event translates");
            assert_eq!(events.len(), 1, "fixture events translate to one change");
            let event = events.pop().expect("transcript event");
            self.0.apply_event(&event)
        }
    }
    impl std::ops::Deref for ConversationStore {
        type Target = conversations::ConversationStore;
        fn deref(&self) -> &Self::Target {
            &self.0
        }
    }
    impl std::ops::DerefMut for ConversationStore {
        fn deref_mut(&mut self) -> &mut Self::Target {
            &mut self.0
        }
    }

    fn translate_fixture(session: &SessionKey, message: &Message) -> ConversationEntry {
        let raw = serde_json::to_value(message).expect("fixture serializes");
        match backend_opencode::decode_history_entry(session, &raw).expect("fixture translates") {
            backend_opencode::HistoryEntry::Entry(entry) => *entry,
            backend_opencode::HistoryEntry::Diagnostic(_) => panic!("expected known message"),
        }
    }

    fn legacy_project_message(
        session: &SessionKey,
        message: &Message,
        items: &mut Vec<TranscriptItem>,
    ) {
        super::project_message(session, &translate_fixture(session, message), items);
    }

    fn legacy_project_assistant(
        session: &SessionKey,
        assistant: &AssistantMessage,
        items: &mut Vec<TranscriptItem>,
    ) {
        legacy_project_message(session, &Message::Assistant(assistant.clone()), items);
    }

    fn legacy_tool_group(
        session: &SessionKey,
        message: Option<MessageKey>,
        children: Vec<ToolChild>,
        model: &Option<ObservedModel>,
    ) -> TranscriptItem {
        let message = message.expect("group fixture has a message");
        let item =
            ItemId::try_new(session.clone(), None, message.message().as_str()).expect("item");
        let qualified =
            DomainMessageId::try_new(session.clone(), message.message().as_str()).expect("message");
        super::tool_group(session, item, Some(qualified), children, model, None)
    }

    fn legacy_tool(tool: &ToolPart) -> harness_api::ToolCall {
        let message = Message::Assistant(AssistantMessage {
            id: MessageId::try_new("msg_tool").expect("message"),
            time: message_time(),
            agent: None,
            model: None,
            content: vec![AssistantPart::Tool(tool.clone())],
            finish: None,
            raw_finish: None,
            error: None,
            cost: None,
            tokens: None,
        });
        let entry = translate_fixture(&session(), &message);
        let EntryContent::Assistant(assistant) = entry.content else {
            panic!("assistant")
        };
        let ContentPart::Tool(tool) = assistant.parts.into_iter().next().expect("tool") else {
            panic!("tool")
        };
        *tool
    }

    fn session() -> SessionKey {
        SessionKey::new(
            identity::ServerId::new(),
            identity::SessionId::try_new("ses_1").expect("session id"),
        )
    }

    fn store_with_delta() -> (ConversationStore, SessionKey) {
        let session = session();
        let mut store = ConversationStore::new(session.clone());
        store
            .apply_event(
                "evt_1",
                &DecodedEvent::TextDelta {
                    session_id: session.session().clone(),
                    message_id: MessageId::try_new("msg_1").expect("message id"),
                    ordinal: 0,
                    delta: "hello".into(),
                },
            )
            .expect("delta");
        (store, session)
    }

    #[test]
    fn inline_preview_is_bounded_and_reports_truncation() {
        let long = "x".repeat(INLINE_PREVIEW_CHARS + 7);
        let (bounded, truncated) = bound(&long);

        assert!(truncated);
        assert_eq!(bounded.chars().count(), INLINE_PREVIEW_CHARS);

        let exact = "y".repeat(INLINE_PREVIEW_CHARS);
        let (bounded, truncated) = bound(&exact);
        assert!(!truncated);
        assert_eq!(bounded, exact);
    }

    #[test]
    fn projection_has_stable_identity_and_separates_reasoning() {
        let (store, session) = store_with_delta();
        let mut projection = Projection::new(session);
        let changes = projection.refresh(&store);
        assert_eq!(changes.inserted.len(), 1);

        let id = projection.items()[0].id.clone();
        let changes = projection.refresh(&store);
        assert!(changes.is_empty());
        assert_eq!(projection.items()[0].id, id);
    }

    #[test]
    fn text_start_waits_for_visible_content_and_deltas_keep_the_same_id() {
        let session = session();
        let message_id = MessageId::try_new("msg_1").expect("message id");
        let mut store = ConversationStore::new(session.clone());
        let mut projection = Projection::new(session.clone());
        store
            .apply_event(
                "start",
                &DecodedEvent::TextStarted {
                    session_id: session.session().clone(),
                    message_id: message_id.clone(),
                    ordinal: 0,
                },
            )
            .expect("text start");
        projection.refresh(&store);
        assert!(projection.items().is_empty());

        for (event, delta) in [("whitespace", "  "), ("first", "hello"), ("next", " world")] {
            store
                .apply_event(
                    event,
                    &DecodedEvent::TextDelta {
                        session_id: session.session().clone(),
                        message_id: message_id.clone(),
                        ordinal: 0,
                        delta: delta.into(),
                    },
                )
                .expect("text delta");
            let changes = projection.refresh(&store);
            match event {
                "whitespace" => assert!(projection.items().is_empty()),
                "first" => {
                    assert_eq!(changes.inserted.len(), 1);
                    assert_eq!(
                        projection.items()[0].id,
                        assistant_text_id(
                            &session,
                            &message_id,
                            &harness_api::PartId::try_new(format!(
                                "{}/text/0",
                                message_id.shared_spelling()
                            ))
                            .expect("valid part id")
                        )
                    );
                }
                _ => {
                    assert_eq!(changes.updated.len(), 1);
                    assert!(changes.inserted.is_empty());
                    assert_eq!(projection.items()[0].body, "  hello world");
                }
            }
        }
    }

    #[test]
    fn one_text_delta_updates_only_the_tail_item() {
        let (mut store, session) = store_with_delta();
        let mut projection = Projection::new(session.clone());
        projection.refresh(&store);

        store
            .apply_event(
                "evt_2",
                &DecodedEvent::TextDelta {
                    session_id: session.session().clone(),
                    message_id: MessageId::try_new("msg_1").expect("message id"),
                    ordinal: 0,
                    delta: " world".into(),
                },
            )
            .expect("delta");
        let changes = projection.refresh(&store);

        assert!(changes.inserted.is_empty());
        assert_eq!(changes.updated.len(), 1);
        assert_eq!(projection.items()[0].body, "hello world");
    }

    #[test]
    fn unknown_parts_and_idle_markers_degrade_without_empty_rows() {
        let (mut store, session) = store_with_delta();
        store
            .apply_event(
                "evt_unknown",
                &DecodedEvent::Unknown {
                    kind: "session.future".into(),
                },
            )
            .expect("unknown event");
        let mut projection = Projection::new(session);

        projection.refresh(&store);

        assert_eq!(projection.items().len(), 1);
    }

    #[test]
    fn large_transcript_projection_keeps_item_identity() {
        let session = session();
        let mut store = ConversationStore::new(session.clone());
        let mut messages = Vec::new();
        for index in 0..10_000_u32 {
            messages.push(Message::System(protocol_v2::message::TextMessage {
                id: MessageId::try_new(format!("msg_{index}")).expect("message id"),
                time: MessageTime {
                    created: f64::from(index),
                    first_token: None,
                    streamed: None,
                    completed: None,
                    ran: None,
                },
                text: format!("row {index}"),
                description: None,
            }));
        }
        let ticket = store.snapshot_ticket();
        store.apply_snapshot(ticket, messages);

        let mut projection = Projection::new(session.clone());
        let changes = projection.refresh(&store);

        assert_eq!(changes.inserted.len(), 10_000);
        assert_eq!(projection.items().len(), 10_000);
        let first = projection.items()[0].id.clone();
        let last = projection.items()[9_999].id.clone();
        assert_ne!(first, last);
        let changes = projection.refresh(&store);
        assert!(changes.is_empty());
    }

    #[test]
    fn event_outcome_is_used_by_callers() {
        let (mut store, session) = store_with_delta();
        let again = store
            .apply_event(
                "evt_1",
                &DecodedEvent::TextDelta {
                    session_id: session.session().clone(),
                    message_id: MessageId::try_new("msg_1").expect("message id"),
                    ordinal: 0,
                    delta: "hello".into(),
                },
            )
            .expect("duplicate");
        assert!(matches!(again, EventOutcome::Ignored(_)));
    }

    #[test]
    fn incremental_refresh_rebuilds_only_the_changed_message_and_keeps_row_references() {
        fn assistant(id: &str, text: &str) -> Message {
            Message::Assistant(AssistantMessage {
                id: MessageId::try_new(id).expect("message id"),
                time: message_time(),
                agent: None,
                model: None,
                content: vec![AssistantPart::Text(protocol_v2::TextPart {
                    text: text.into(),
                })],
                finish: None,
                raw_finish: None,
                error: None,
                cost: None,
                tokens: None,
            })
        }

        let session = session();
        let mut store = ConversationStore::new(session.clone());
        let ticket = store.snapshot_ticket();
        let messages = (0..3)
            .map(|index| assistant(&format!("msg_{index}"), &format!("answer {index}")))
            .collect();
        store.apply_snapshot(ticket, messages);

        let mut projection = Projection::new(session.clone());
        assert_eq!(projection.refresh(&store).inserted.len(), 3);
        assert_eq!(projection.recomputed_last(), 3);

        let untouched = projection.items()[0].clone();
        let affected = projection.items()[2].clone();
        let affected_id = affected.id.clone();

        store
            .apply_event(
                "evt_delta_2",
                &DecodedEvent::TextDelta {
                    session_id: session.session().clone(),
                    message_id: MessageId::try_new("msg_2").expect("message id"),
                    ordinal: 0,
                    delta: " more".into(),
                },
            )
            .expect("delta");

        let changes = projection.refresh(&store);
        assert_eq!(projection.recomputed_last(), 1, "only one message changed");
        assert_eq!(changes.updated, vec![affected_id]);
        assert!(changes.inserted.is_empty());
        assert!(changes.removed.is_empty());
        assert_eq!(projection.items().len(), 3);
        assert!(
            Arc::ptr_eq(&untouched, &projection.items()[0]),
            "unchanged rows keep the same published reference"
        );
        assert!(
            !Arc::ptr_eq(&affected, &projection.items()[2]),
            "the changed message gets new rows"
        );
        assert_eq!(projection.items()[2].body, "answer 2 more");

        // A no-op refresh rebuilds nothing and publishes no change.
        let changes = projection.refresh(&store);
        assert_eq!(projection.recomputed_last(), 0);
        assert!(changes.is_empty());
    }

    fn assistant_message(id: &str, text: &str) -> Message {
        Message::Assistant(AssistantMessage {
            id: MessageId::try_new(id).expect("message id"),
            time: message_time(),
            agent: None,
            model: None,
            content: vec![AssistantPart::Text(protocol_v2::TextPart {
                text: text.into(),
            })],
            finish: None,
            raw_finish: None,
            error: None,
            cost: None,
            tokens: None,
        })
    }

    #[test]
    fn reordering_two_existing_messages_reports_a_structural_change() {
        let session = session();
        let mut store = ConversationStore::new(session.clone());
        let messages = vec![
            assistant_message("msg_a", "first"),
            assistant_message("msg_b", "second"),
        ];
        store.apply_snapshot(store.snapshot_ticket(), messages.clone());
        let mut projection = Projection::new(session.clone());
        projection.refresh(&store);
        let before = projection.revision();
        let first_id = projection.items()[0].id.clone();
        let second_id = projection.items()[1].id.clone();

        store.apply_snapshot(
            store.snapshot_ticket(),
            vec![messages[1].clone(), messages[0].clone()],
        );
        let changes = projection.refresh(&store);

        assert!(changes.inserted.is_empty());
        assert!(changes.updated.is_empty());
        assert!(changes.removed.is_empty());
        assert!(changes.reordered, "a pure reorder is a structural change");
        assert!(!changes.is_empty(), "a reorder must not look like a no-op");
        assert!(changes.revision > before);
        assert_eq!(projection.items()[0].id, second_id);
        assert_eq!(projection.items()[1].id, first_id);
    }

    #[test]
    fn moving_a_message_within_a_larger_conversation_reports_the_move() {
        let session = session();
        let mut store = ConversationStore::new(session.clone());
        let messages: Vec<Message> = (0..5)
            .map(|index| assistant_message(&format!("msg_{index}"), &format!("answer {index}")))
            .collect();
        store.apply_snapshot(store.snapshot_ticket(), messages.clone());
        let mut projection = Projection::new(session.clone());
        projection.refresh(&store);
        let moved_id = projection.items()[4].id.clone();

        let mut reordered = messages.clone();
        reordered.remove(4);
        reordered.insert(1, messages[4].clone());
        store.apply_snapshot(store.snapshot_ticket(), reordered);
        let changes = projection.refresh(&store);

        assert!(changes.reordered);
        assert!(changes.inserted.is_empty());
        assert!(changes.updated.is_empty());
        assert!(changes.removed.is_empty());
        assert_eq!(projection.items()[1].id, moved_id);
        assert_eq!(projection.items().len(), 5);
    }

    #[test]
    fn a_removed_message_is_reported_without_claiming_a_reorder() {
        let session = session();
        let mut store = ConversationStore::new(session.clone());
        let messages: Vec<Message> = (0..3)
            .map(|index| assistant_message(&format!("msg_{index}"), &format!("answer {index}")))
            .collect();
        store.apply_snapshot(store.snapshot_ticket(), messages.clone());
        let mut projection = Projection::new(session.clone());
        projection.refresh(&store);
        let removed_id = projection.items()[1].id.clone();

        store.apply_snapshot(
            store.snapshot_ticket(),
            vec![messages[0].clone(), messages[2].clone()],
        );
        let changes = projection.refresh(&store);

        assert_eq!(changes.removed, vec![removed_id]);
        assert!(changes.inserted.is_empty());
        assert!(changes.updated.is_empty());
        assert!(!changes.reordered, "a deletion is not a reorder");
        assert!(!changes.is_empty());
        assert_eq!(projection.items().len(), 2);
    }

    #[test]
    fn an_unchanged_snapshot_reports_no_change() {
        let session = session();
        let mut store = ConversationStore::new(session.clone());
        let messages: Vec<Message> = (0..3)
            .map(|index| assistant_message(&format!("msg_{index}"), &format!("answer {index}")))
            .collect();
        store.apply_snapshot(store.snapshot_ticket(), messages.clone());
        let mut projection = Projection::new(session.clone());
        projection.refresh(&store);
        let revision = projection.revision();

        store.apply_snapshot(store.snapshot_ticket(), messages);
        let changes = projection.refresh(&store);

        assert!(changes.is_empty());
        assert!(!changes.reordered);
        assert_eq!(changes.revision, revision);
    }

    #[test]
    fn many_small_tool_parts_share_one_total_budget() {
        let content: Vec<_> = (0..2_000)
            .map(|_| protocol_v2::ToolContent::Text { text: "abc".into() })
            .collect();
        let tool = protocol_v2::ToolPart {
            id: "call_1".into(),
            name: "read".into(),
            executed: true,
            state: protocol_v2::ToolState::Completed(Box::new(ToolCompleted {
                input: serde_json::json!({ "filePath": "a.rs" }),
                content,
                metadata: serde_json::Value::Null,
            })),
            time: message_time(),
        };
        let child = build_child(&legacy_tool(&tool), TranscriptItemId::from_encoded("child"));

        assert!(child.truncated);
        assert!(child.body.chars().count() <= 2_400);
    }

    #[test]
    fn a_live_tool_input_growth_stays_bounded() {
        let session = session();
        let message_id = MessageId::try_new("msg_1").expect("message id");
        let tool = protocol_v2::ToolPart {
            id: "call_1".into(),
            name: "bash".into(),
            executed: false,
            state: protocol_v2::ToolState::Streaming {
                input: String::new(),
            },
            time: message_time(),
        };
        let assistant = Message::Assistant(AssistantMessage {
            id: message_id.clone(),
            time: message_time(),
            agent: None,
            model: None,
            content: vec![AssistantPart::Tool(tool)],
            finish: None,
            raw_finish: None,
            error: None,
            cost: None,
            tokens: None,
        });
        let mut store = ConversationStore::new(session.clone());
        let ticket = store.snapshot_ticket();
        store.apply_snapshot(ticket, vec![assistant]);
        let mut projection = Projection::new(session.clone());
        projection.refresh(&store);

        store
            .apply_event(
                "evt_input",
                &DecodedEvent::ToolInputDelta {
                    session_id: session.session().clone(),
                    message_id,
                    tool_call_id: ToolCallId::try_new("call_1").expect("tool id"),
                    delta: "x".repeat(50_000),
                },
            )
            .expect("tool input delta");
        let changes = projection.refresh(&store);

        // Streamed arguments are raw input: a running row shows no body from
        // them, so the growth changes nothing visible and cannot grow the row.
        assert!(changes.updated.is_empty());
        let item = projection
            .items()
            .iter()
            .find(|item| item.kind == ItemKind::ToolGroup)
            .expect("tool item");
        let child = &item.children[0];
        assert!(!child.truncated);
        assert!(!child.has_full_content);
        assert!(child.body.is_empty());
    }

    fn message_time() -> MessageTime {
        MessageTime {
            created: 1.0,
            first_token: None,
            streamed: None,
            completed: None,
            ran: None,
        }
    }

    #[test]
    fn tool_and_shell_inspection_returns_unbounded_qualified_content() {
        let session = session();
        let long_tool = "x".repeat(10_000);
        let long_shell = "y".repeat(9_000);
        let tool = protocol_v2::ToolPart {
            id: "call_big".into(),
            name: "bash".into(),
            executed: true,
            state: protocol_v2::ToolState::Completed(Box::new(protocol_v2::ToolCompleted {
                input: serde_json::json!({"command": "cat big"}),
                content: vec![protocol_v2::ToolContent::Text {
                    text: long_tool.clone(),
                }],
                metadata: serde_json::Value::Null,
            })),
            time: message_time(),
        };
        let assistant = Message::Assistant(AssistantMessage {
            id: MessageId::try_new("msg_tool").expect("message id"),
            time: message_time(),
            agent: None,
            model: None,
            content: vec![AssistantPart::Tool(tool)],
            finish: None,
            raw_finish: None,
            error: None,
            cost: None,
            tokens: None,
        });
        let shell = Message::Shell(protocol_v2::message::ShellMessage {
            id: MessageId::try_new("msg_shell").expect("message id"),
            time: message_time(),
            shell_id: "sh_1".into(),
            command: "cat big".into(),
            status: protocol_v2::message::ShellStatus::Exited,
            exit: None,
            output: Some(protocol_v2::message::ShellOutput {
                output: long_shell.clone(),
                cursor: 0,
                size: long_shell.len() as u64,
                truncated: false,
            }),
        });

        let mut store = ConversationStore::new(session.clone());
        let ticket = store.snapshot_ticket();
        store.apply_snapshot(ticket, vec![assistant, shell]);
        let mut projection = Projection::new(session.clone());
        projection.refresh(&store);

        let tool_item = projection
            .items()
            .iter()
            .find(|item| item.kind == ItemKind::ToolGroup)
            .expect("tool item");
        let tool_child = &tool_item.children[0];
        assert!(tool_child.has_full_content);
        assert!(tool_child.truncated);
        assert_eq!(tool_child.body.chars().count(), 2_400);
        assert_eq!(
            inspect_item(&store, &session, &tool_child.id)
                .expect("full tool content")
                .chars()
                .count(),
            10_000
        );

        let shell_item = projection
            .items()
            .iter()
            .find(|item| item.kind == ItemKind::Shell)
            .expect("shell item");
        assert!(shell_item.has_full_content);
        assert!(shell_item.truncated);
        assert_eq!(shell_item.body.chars().count(), INLINE_PREVIEW_CHARS);
        assert_eq!(
            inspect_item(&store, &session, &shell_item.id)
                .expect("full shell content")
                .chars()
                .count(),
            9_000
        );

        // Ownership: another session and an unrelated id cannot inspect it.
        let other = SessionKey::new(identity::ServerId::new(), session.session().clone());
        assert!(inspect_item(&store, &other, &tool_child.id).is_none());
        assert!(inspect_item(
            &store,
            &session,
            &TranscriptItemId::from_encoded("not/a/real/item")
        )
        .is_none());
    }

    #[test]
    fn consecutive_successful_tools_fold_into_one_summary_row() {
        fn tool(id: &str, name: &str, input: serde_json::Value) -> AssistantPart {
            AssistantPart::Tool(ToolPart {
                id: id.into(),
                name: name.into(),
                executed: true,
                state: ToolState::Completed(Box::new(ToolCompleted {
                    input,
                    content: Vec::new(),
                    metadata: serde_json::Value::Null,
                })),
                time: MessageTime {
                    created: 0.0,
                    first_token: None,
                    streamed: None,
                    completed: None,
                    ran: None,
                },
            })
        }

        let session = session();
        let assistant = AssistantMessage {
            id: MessageId::try_new("msg_tools").expect("message id"),
            time: MessageTime {
                created: 0.0,
                first_token: None,
                streamed: None,
                completed: None,
                ran: None,
            },
            agent: Some("build".into()),
            model: None,
            content: vec![
                tool("t1", "read", serde_json::json!({ "filePath": "a.rs" })),
                AssistantPart::Text(protocol_v2::TextPart { text: " ".into() }),
                tool("t2", "read", serde_json::json!({ "filePath": "b.rs" })),
                tool(
                    "t3",
                    "shell",
                    serde_json::json!({ "command": "cargo test" }),
                ),
            ],
            finish: None,
            raw_finish: None,
            error: None,
            cost: None,
            tokens: None,
        };
        let mut items = Vec::new();
        legacy_project_assistant(&session, &assistant, &mut items);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].kind, ItemKind::ToolGroup);
        assert_eq!(items[0].children.len(), 3);
        assert_eq!(items[0].heading, "Read 2 files, ran 1 shell command");
        assert_eq!(items[0].children[0].label, "Read a.rs");
    }

    #[test]
    fn a_timed_out_shell_is_not_reported_as_failed() {
        let session = session();
        let shell = |status: &str, exit: serde_json::Value| -> Message {
            serde_json::from_value(serde_json::json!({
                "id": format!("msg_{status}"),
                "type": "shell",
                "time": {"created": 1.0},
                "shellID": format!("sh_{status}"),
                "command": "sleep 900",
                "status": status,
                "exit": exit
            }))
            .expect("shell message")
        };
        let project = |message: Message| {
            let mut items = Vec::new();
            legacy_project_message(&session, &message, &mut items);
            items.remove(0)
        };
        let timed_out = project(shell("timeout", serde_json::Value::Null));
        assert_eq!(
            timed_out.status,
            ItemStatus::TimedOut,
            "timeout is not failure"
        );
        assert_eq!(timed_out.shell_end, Some(crate::model::ShellEnd::TimedOut));
        assert_eq!(timed_out.exit_code, None, "a timeout has no exit code");

        let killed = project(shell("killed", serde_json::Value::Null));
        assert_eq!(killed.status, ItemStatus::Failed);
        assert_eq!(killed.shell_end, Some(crate::model::ShellEnd::Killed));

        let exited = project(shell("exited", serde_json::Value::Null));
        assert_eq!(exited.status, ItemStatus::Completed);
        assert_eq!(exited.shell_end, Some(crate::model::ShellEnd::Exited));

        let running = project(shell("running", serde_json::Value::Null));
        assert_eq!(running.shell_end, None);
    }

    fn domain_tool(
        kind: harness_api::ToolKind,
        id: &str,
        name: &str,
        state: harness_api::ToolState,
        children: Vec<harness_api::ToolCall>,
    ) -> harness_api::ToolCall {
        harness_api::ToolCall {
            title: None,
            summary: None,
            kind,
            id: id.into(),
            name: name.into(),
            executed: true,
            state,
            time: ConversationTime::default(),
            children,
            changes: Vec::new(),
        }
    }

    fn completed_state() -> harness_api::ToolState {
        harness_api::ToolState::Completed {
            output: None,
            input: DataValue::Null,
            content: Vec::new(),
            metadata: DataValue::Null,
        }
    }

    fn data_object(fields: &[(&str, &str)]) -> DataValue {
        DataValue::Object(
            fields
                .iter()
                .map(|(key, value)| ((*key).to_owned(), DataValue::Text((*value).to_owned())))
                .collect(),
        )
    }

    fn text_row_ids(part_ids: Vec<harness_api::PartId>, parts: Vec<ContentPart>) -> Vec<String> {
        let session = session();
        let item = ItemId::try_new(session.clone(), None, "msg_ids").expect("item");
        let message = DomainMessageId::try_new(session.clone(), "msg_ids").expect("message");
        let entry = ConversationEntry::new(
            item,
            Some(message),
            ConversationTime::default(),
            EntryContent::Assistant(Box::new(AssistantContent {
                part_ids,
                agent: None,
                model: None,
                parts,
                finish: None,
                raw_finish: None,
                error: None,
                cost: None,
                usage: None,
            })),
        )
        .expect("entry");
        let mut items = Vec::new();
        project_message(&session, &entry, &mut items);
        items
            .iter()
            .map(|item| item.id.as_str().to_owned())
            .collect()
    }

    #[test]
    fn text_item_ids_follow_part_identity_not_position() {
        let id = |native: &str| harness_api::PartId::try_new(native).expect("valid part id");
        // An unknown part ahead of the text used to shift the text's id from
        // text/0 to text/1. The identity is the same part either way.
        let with_leading_unknown = text_row_ids(
            vec![id("msg_ids/unknown/0"), id("msg_ids/text/0")],
            vec![
                ContentPart::Unknown(None),
                ContentPart::Text("hi".to_owned()),
            ],
        );
        let without = text_row_ids(
            vec![id("msg_ids/text/0")],
            vec![ContentPart::Text("hi".to_owned())],
        );
        let text_of = |ids: &[String]| {
            ids.iter()
                .find(|id| id.contains(":text/"))
                .and_then(|id| id.split_once(':').map(|(_, rest)| rest.to_owned()))
        };
        assert!(text_of(&without).is_some(), "{without:?}");
        assert_eq!(text_of(&with_leading_unknown), text_of(&without));
    }

    #[test]
    fn derived_identities_project_like_explicit_ones_for_old_data() {
        let explicit = text_row_ids(
            vec![harness_api::PartId::try_new("msg_ids/text/0").expect("valid part id")],
            vec![ContentPart::Text("hi".to_owned())],
        );
        let derived = text_row_ids(Vec::new(), vec![ContentPart::Text("hi".to_owned())]);
        let strip = |ids: Vec<String>| -> Vec<String> {
            ids.iter()
                .filter_map(|id| id.split_once(':').map(|(_, rest)| rest.to_owned()))
                .collect()
        };
        assert_eq!(strip(explicit), strip(derived));
    }

    fn project_single_tool(tool: harness_api::ToolCall) -> Vec<TranscriptItem> {
        let session = session();
        let item = ItemId::try_new(session.clone(), None, "msg_children").expect("item");
        let message = DomainMessageId::try_new(session.clone(), "msg_children").expect("message");
        let entry = ConversationEntry::new(
            item,
            Some(message),
            ConversationTime::default(),
            EntryContent::Assistant(Box::new(AssistantContent {
                part_ids: Vec::new(),
                agent: None,
                model: None,
                parts: vec![ContentPart::Tool(Box::new(tool))],
                finish: None,
                raw_finish: None,
                error: None,
                cost: None,
                usage: None,
            })),
        )
        .expect("entry");
        let mut items = Vec::new();
        project_message(&session, &entry, &mut items);
        items
    }

    fn projected_children(items: &[TranscriptItem]) -> Vec<&ToolChild> {
        items.iter().flat_map(|item| item.children.iter()).collect()
    }

    #[test]
    fn execute_children_project_as_the_real_operations_in_order() {
        let patch = "--- a/src/lib.rs\n+++ b/src/lib.rs\n@@ -1 +1 @@\n-old\n+new\n";
        let shell = domain_tool(
            harness_api::ToolKind::Shell,
            "call_shell",
            "bash",
            harness_api::ToolState::Completed {
                output: None,
                input: data_object(&[("command", "cargo test")]),
                content: vec![harness_api::ToolContent::Text("ok".into())],
                metadata: DataValue::Null,
            },
            Vec::new(),
        );
        let mut edit = domain_tool(
            harness_api::ToolKind::Edit,
            "call_edit",
            "edit",
            harness_api::ToolState::Completed {
                output: None,
                input: data_object(&[("filePath", "src/lib.rs")]),
                content: Vec::new(),
                metadata: DataValue::Null,
            },
            Vec::new(),
        );
        edit.changes = vec![harness_api::FileDiff {
            file: "src/lib.rs".into(),
            patch: patch.into(),
            additions: 1,
            deletions: 1,
            status: harness_api::FileStatus::Modified,
            more: false,
        }];
        let read = domain_tool(
            harness_api::ToolKind::Read,
            "call_read",
            "read",
            harness_api::ToolState::Completed {
                output: None,
                input: data_object(&[("path", "src/lib.rs")]),
                content: vec![harness_api::ToolContent::Text("contents".into())],
                metadata: DataValue::Null,
            },
            Vec::new(),
        );
        let failed = domain_tool(
            harness_api::ToolKind::Search,
            "call_grep",
            "grep",
            harness_api::ToolState::Error {
                output: None,
                input: data_object(&[("pattern", "needle")]),
                error: harness_api::ContentError {
                    kind: "tool".into(),
                    message: "exit 1".into(),
                    status: None,
                    response_body: None,
                    retry_after_ms: None,
                },
                content: vec![harness_api::ToolContent::Text("boom".into())],
                metadata: DataValue::Null,
            },
            Vec::new(),
        );
        let host = domain_tool(
            harness_api::ToolKind::Code,
            "call_execute",
            "execute",
            harness_api::ToolState::Completed {
                output: None,
                input: data_object(&[("code", "script")]),
                content: vec![harness_api::ToolContent::Text("script result".into())],
                metadata: DataValue::Null,
            },
            vec![shell, edit, read, failed],
        );
        let items = project_single_tool(host);
        let children = projected_children(&items);
        let names: Vec<&str> = children.iter().map(|child| child.name.as_str()).collect();
        assert_eq!(names, ["bash", "edit", "read", "grep"]);
        let label_prefixes: Vec<&str> = children
            .iter()
            .map(|child| child.label.split_whitespace().next().unwrap_or(""))
            .collect();
        assert_eq!(label_prefixes, ["Shell", "Edit", "Read", "Search"]);
        assert!(
            !children[1].diffs.is_empty(),
            "the edit child keeps its metadata patch as a diff"
        );
        assert_eq!(children[3].status, ItemStatus::Failed);
        assert!(
            items.iter().any(|item| item.status == ItemStatus::Failed),
            "the failed child still surfaces as a failure row"
        );
        let ids: std::collections::HashSet<&str> =
            children.iter().map(|child| child.id.as_str()).collect();
        assert_eq!(ids.len(), children.len(), "child row ids are unique");
    }

    #[test]
    fn a_childless_execute_still_projects_as_one_code_row() {
        let host = domain_tool(
            harness_api::ToolKind::Code,
            "call_execute",
            "execute",
            harness_api::ToolState::Completed {
                output: None,
                input: data_object(&[("code", "script")]),
                content: vec![harness_api::ToolContent::Text("script result".into())],
                metadata: DataValue::Null,
            },
            Vec::new(),
        );
        let items = project_single_tool(host);
        assert_eq!(items.len(), 1);
        let children = projected_children(&items);
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].name, "execute");
        assert!(children[0].label.starts_with("Code"));
    }

    #[test]
    fn a_failed_execute_emits_its_children_then_itself() {
        let read = domain_tool(
            harness_api::ToolKind::Read,
            "call_read",
            "read",
            harness_api::ToolState::Completed {
                output: None,
                input: data_object(&[("path", "src/lib.rs")]),
                content: Vec::new(),
                metadata: DataValue::Null,
            },
            Vec::new(),
        );
        let host = domain_tool(
            harness_api::ToolKind::Code,
            "call_execute",
            "execute",
            harness_api::ToolState::Error {
                output: None,
                input: data_object(&[("code", "script")]),
                error: harness_api::ContentError {
                    kind: "tool".into(),
                    message: "script blew up".into(),
                    status: None,
                    response_body: None,
                    retry_after_ms: None,
                },
                content: Vec::new(),
                metadata: DataValue::Null,
            },
            vec![read],
        );
        let items = project_single_tool(host);
        let children = projected_children(&items);
        let names: Vec<&str> = children.iter().map(|child| child.name.as_str()).collect();
        assert_eq!(names, ["read", "execute"]);
        assert_eq!(children[1].status, ItemStatus::Failed);
        assert!(children[1].body.contains("script blew up"));
    }

    #[test]
    fn nesting_deeper_than_the_cap_stops_expanding() {
        // Each level carries a leaf sibling beside the next level down, so the
        // rows show exactly where expansion stops: leaves above the cap, then
        // the cap node itself as an ordinary row.
        let total = MAX_TOOL_CHILD_DEPTH + 3;
        let mut tool = domain_tool(
            harness_api::ToolKind::Other,
            &format!("level-{total}"),
            &format!("node-{total}"),
            completed_state(),
            Vec::new(),
        );
        for level in (1..total).rev() {
            let leaf = domain_tool(
                harness_api::ToolKind::Other,
                &format!("leaf-{level}"),
                &format!("leaf-{level}"),
                completed_state(),
                Vec::new(),
            );
            tool = domain_tool(
                harness_api::ToolKind::Other,
                &format!("level-{level}"),
                &format!("node-{level}"),
                completed_state(),
                vec![leaf, tool],
            );
        }
        let host = domain_tool(
            harness_api::ToolKind::Code,
            "call_execute",
            "execute",
            completed_state(),
            vec![tool],
        );
        let items = project_single_tool(host);
        let children = projected_children(&items);
        let names: Vec<&str> = children.iter().map(|child| child.name.as_str()).collect();
        let mut expected: Vec<String> = (1..MAX_TOOL_CHILD_DEPTH)
            .map(|level| format!("leaf-{level}"))
            .collect();
        expected.push(format!("node-{MAX_TOOL_CHILD_DEPTH}"));
        assert_eq!(
            names,
            expected.iter().map(String::as_str).collect::<Vec<_>>()
        );
    }

    fn project_entry(content: EntryContent) -> Vec<TranscriptItem> {
        let session = session();
        let item = ItemId::try_new(session.clone(), None, "msg_marker").expect("item");
        let message = DomainMessageId::try_new(session.clone(), "msg_marker").expect("message");
        let entry =
            ConversationEntry::new(item, Some(message), ConversationTime::default(), content)
                .expect("entry");
        let mut items = Vec::new();
        project_message(&session, &entry, &mut items);
        items
    }

    #[test]
    fn backend_produced_background_result_projects_to_the_typed_marker() {
        // End to end: the OpenCode adapter stamps the shared
        // description constant and the projector keys its marker off
        // that same constant, so producer and projector cannot drift
        // apart silently. The literal assertion pins the value
        // itself; rewording the constant must update this test.
        let raw = serde_json::json!({
            "type": "user", "id": "msg_1", "time": {"created": 1},
            "text": "<background-result>agent answer</background-result>"
        });
        let session = session();
        let backend_opencode::HistoryEntry::Entry(entry) =
            backend_opencode::decode_history_entry(&session, &raw).unwrap()
        else {
            panic!("expected entry")
        };
        assert!(
            matches!(&entry.content, EntryContent::Synthetic { description, .. }
            if description.as_deref() == Some("background result"))
        );
        let mut items = Vec::new();
        project_message(&session, &entry, &mut items);
        assert_eq!(items.len(), 1);
        assert_eq!(
            items[0].marker,
            Some(crate::model::MarkerKind::BackgroundResult)
        );
    }

    #[test]
    fn background_result_synthetic_entries_carry_a_typed_marker() {
        let notice = project_entry(EntryContent::Synthetic {
            text: "Background agent scout finished. <background-result shipped</background-result>"
                .to_owned(),
            description: Some("background result".to_owned()),
            background: None,
        });
        assert_eq!(notice.len(), 1);
        assert_eq!(notice[0].kind, ItemKind::System);
        assert_eq!(
            notice[0].marker,
            Some(crate::model::MarkerKind::BackgroundResult)
        );

        // The marker comes from the typed synthetic description, not
        // from anything in the body: the same words under another
        // description (or on a plain System entry) stay unmarked.
        let plain_synthetic = project_entry(EntryContent::Synthetic {
            text: "Background agent scout finished. <background-result shipped</background-result>"
                .to_owned(),
            description: None,
            background: None,
        });
        assert_eq!(plain_synthetic[0].marker, None);
        let system_entry = project_entry(EntryContent::System {
            text: "notice".to_owned(),
            level: None,
            marker: None,
        });
        assert_eq!(system_entry[0].marker, None);
    }

    #[test]
    fn a_run_of_tool_groups_keeps_identity_order_and_revision() {
        let session = session();
        let child = |index: usize| ToolChild {
            id: TranscriptItemId::from_encoded(format!("msg_run/tool/call_{index}")),
            name: "read".into(),
            kind: harness_api::ToolKind::Read,
            label: format!("Read file_{index}.rs"),
            status: ItemStatus::Completed,
            body: String::new(),
            diffs: Vec::new(),
            has_full_content: true,
            truncated: false,
        };
        let message = MessageKey::new(
            session.clone(),
            MessageId::try_new("msg_run").expect("message id"),
        );
        let first = Arc::new(legacy_tool_group(
            &session,
            Some(message.clone()),
            vec![child(1)],
            &None,
        ));
        let first_id = first.id.clone();
        let second = Arc::new(legacy_tool_group(
            &session,
            Some(message.clone()),
            vec![child(2), child(3)],
            &None,
        ));
        let third = Arc::new(legacy_tool_group(
            &session,
            Some(message),
            vec![child(4)],
            &None,
        ));

        let merged = merge_adjacent_tool_groups(
            vec![first, second, third],
            &std::collections::BTreeSet::new(),
        );

        assert_eq!(merged.len(), 1, "a mergeable run is one row");
        assert_eq!(merged[0].id, first_id, "the first group owns the row id");
        assert_eq!(merged[0].heading, "Read 4 files");
        assert_eq!(
            merged[0].content_rev, 17_935_666_245_601_538_285,
            "the merged row keeps the revision the old merge produced"
        );
        let labels: Vec<&str> = merged[0]
            .children
            .iter()
            .map(|child| child.label.as_str())
            .collect();
        assert_eq!(
            labels,
            [
                "Read file_1.rs",
                "Read file_2.rs",
                "Read file_3.rs",
                "Read file_4.rs"
            ],
            "children concatenate in transcript order"
        );
    }

    #[test]
    fn tool_group_revision_moves_when_child_truncation_flags_change() {
        let session = session();
        let message = MessageKey::new(
            session.clone(),
            MessageId::try_new("msg_flags").expect("message id"),
        );
        let child = |truncated: bool, has_full_content: bool| ToolChild {
            id: TranscriptItemId::from_encoded("msg_flags/tool/call_1"),
            name: "read".into(),
            kind: harness_api::ToolKind::Read,
            label: "Read file.rs".into(),
            status: ItemStatus::Completed,
            body: "body".into(),
            diffs: Vec::new(),
            has_full_content,
            truncated,
        };
        let base = legacy_tool_group(
            &session,
            Some(message.clone()),
            vec![child(false, true)],
            &None,
        );
        let truncated = legacy_tool_group(
            &session,
            Some(message.clone()),
            vec![child(true, true)],
            &None,
        );
        let partial = legacy_tool_group(&session, Some(message), vec![child(false, false)], &None);
        assert_ne!(base.content_rev, truncated.content_rev);
        assert_ne!(base.content_rev, partial.content_rev);
        assert!(truncated.truncated);
        assert!(!partial.has_full_content);
    }

    #[test]
    fn tool_group_revision_moves_with_diff_preview_fields() {
        use crate::tools::DiffLine;
        use crate::tools::DiffPreview;
        let session = session();
        let message = MessageKey::new(
            session.clone(),
            MessageId::try_new("msg_diff").expect("message id"),
        );
        let make = |path: Option<&str>, hidden: usize, numbered: bool| {
            legacy_tool_group(
                &session,
                Some(message.clone()),
                vec![ToolChild {
                    id: TranscriptItemId::from_encoded("msg_diff/tool/call_1"),
                    name: "edit".into(),
                    kind: harness_api::ToolKind::Edit,
                    label: "Edit file.rs".into(),
                    status: ItemStatus::Completed,
                    body: "body".into(),
                    diffs: vec![DiffPreview {
                        path: path.map(Into::into),
                        lines: vec![DiffLine {
                            kind: crate::tools::DiffLineKind::Add,
                            text: "x".into(),
                            old_line: None,
                            new_line: None,
                        }],
                        additions: 1,
                        deletions: 0,
                        hidden,
                        numbered,
                    }],
                    has_full_content: true,
                    truncated: false,
                }],
                &None,
            )
            .content_rev
        };
        let base = make(Some("file.rs"), 0, false);
        assert_ne!(base, make(Some("other.rs"), 0, false));
        assert_ne!(base, make(Some("file.rs"), 3, false));
        assert_ne!(base, make(Some("file.rs"), 0, true));
    }

    fn fixture_message(session: &SessionKey) -> MessageKey {
        MessageKey::new(
            session.clone(),
            MessageId::try_new("msg_m8").expect("message id"),
        )
    }

    fn delegate_launch(id: &str, status: ItemStatus) -> ToolChild {
        ToolChild {
            id: TranscriptItemId::from_encoded(id),
            name: "task".into(),
            kind: harness_api::ToolKind::Delegate,
            label: format!("Delegate {id}"),
            status,
            body: String::new(),
            diffs: Vec::new(),
            has_full_content: false,
            truncated: false,
        }
    }

    fn reasoning_row(session: &SessionKey) -> Arc<TranscriptItem> {
        let mut row = legacy_tool_group(
            session,
            Some(fixture_message(session)),
            vec![delegate_launch("reason", ItemStatus::Completed)],
            &None,
        );
        row.kind = ItemKind::Reasoning;
        row.children.clear();
        Arc::new(row)
    }

    #[test]
    fn delegate_launches_form_one_tree_across_reasoning_and_keep_a_failed_one() {
        let session = session();
        let launch = |id: &str, status: ItemStatus| {
            Arc::new(legacy_tool_group(
                &session,
                Some(fixture_message(&session)),
                vec![delegate_launch(id, status)],
                &None,
            ))
        };
        let items = vec![
            launch("a", ItemStatus::Completed),
            reasoning_row(&session),
            launch("b", ItemStatus::Failed),
            launch("c", ItemStatus::Completed),
        ];

        let merged = merge_delegate_trees(items, &std::collections::BTreeSet::new());

        assert_eq!(
            merged.len(),
            2,
            "one tree, then the reasoning it interrupted"
        );
        let tree = &merged[0];
        assert_eq!(tree.kind, ItemKind::ToolGroup);
        let children: Vec<&str> = tree
            .children
            .iter()
            .map(|child| child.id.as_str())
            .collect();
        assert_eq!(children.len(), 3);
        assert!(children[0].ends_with("a"));
        assert!(children[2].ends_with("c"));
        assert_eq!(
            tree.status,
            ItemStatus::Failed,
            "the failed launch stays in the tree"
        );
        assert!(tree.children[1].failed());
        assert_eq!(
            merged[1].kind,
            ItemKind::Reasoning,
            "the reasoning still shows"
        );
    }

    #[test]
    fn reasoning_still_splits_a_run_of_ordinary_tools() {
        let session = session();
        let read = |id: &str| {
            Arc::new(legacy_tool_group(
                &session,
                Some(fixture_message(&session)),
                vec![ToolChild {
                    id: TranscriptItemId::from_encoded(id),
                    name: "read".into(),
                    kind: harness_api::ToolKind::Read,
                    label: format!("Read {id}.rs"),
                    status: ItemStatus::Completed,
                    body: String::new(),
                    diffs: Vec::new(),
                    has_full_content: true,
                    truncated: false,
                }],
                &None,
            ))
        };
        let items = vec![read("a"), reasoning_row(&session), read("b")];

        let merged = merge_adjacent_tool_groups(items, &std::collections::BTreeSet::new());

        assert_eq!(
            merged.len(),
            3,
            "[read, reasoning, read] keeps its order and splits"
        );
    }

    #[test]
    fn a_lone_tool_group_keeps_its_published_reference() {
        let session = session();
        let message = MessageKey::new(
            session.clone(),
            MessageId::try_new("msg_lone").expect("message id"),
        );
        let group = Arc::new(legacy_tool_group(
            &session,
            Some(message),
            vec![ToolChild {
                id: TranscriptItemId::from_encoded("msg_lone/tool/call_1"),
                name: "read".into(),
                kind: harness_api::ToolKind::Read,
                label: "Read lone.rs".into(),
                status: ItemStatus::Completed,
                body: String::new(),
                diffs: Vec::new(),
                has_full_content: true,
                truncated: false,
            }],
            &None,
        ));

        let merged =
            merge_adjacent_tool_groups(vec![group.clone()], &std::collections::BTreeSet::new());

        assert_eq!(merged.len(), 1);
        assert!(
            Arc::ptr_eq(&merged[0], &group),
            "a run of one is not rebuilt"
        );
    }

    #[test]
    fn adjacent_tool_only_messages_merge_into_one_row() {
        let session = session();
        let child = |index: usize| ToolChild {
            id: TranscriptItemId::from_encoded(format!("msg_{index}/tool/call_{index}")),
            name: "read".into(),
            kind: harness_api::ToolKind::Read,
            label: format!("Read file_{index}.rs"),
            status: ItemStatus::Completed,
            body: String::new(),
            diffs: Vec::new(),
            has_full_content: true,
            truncated: false,
        };
        let message = MessageKey::new(
            session.clone(),
            MessageId::try_new("msg_tools").expect("message id"),
        );
        let first = Arc::new(legacy_tool_group(
            &session,
            Some(message.clone()),
            vec![child(1)],
            &None,
        ));
        let second = Arc::new(legacy_tool_group(
            &session,
            Some(message),
            vec![child(2)],
            &None,
        ));
        let merged =
            merge_adjacent_tool_groups(vec![first, second], &std::collections::BTreeSet::new());
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].children.len(), 2);
        assert_eq!(merged[0].heading, "Read 2 files");
    }

    #[test]
    fn a_failed_tool_is_not_folded_into_the_neighbouring_run() {
        let session = session();
        let assistant = AssistantMessage {
            id: MessageId::try_new("msg_fail").expect("message id"),
            time: MessageTime {
                created: 0.0,
                first_token: None,
                streamed: None,
                completed: None,
                ran: None,
            },
            agent: Some("build".into()),
            model: None,
            content: vec![
                AssistantPart::Tool(ToolPart {
                    id: "good".into(),
                    name: "read".into(),
                    executed: true,
                    state: ToolState::Completed(Box::new(ToolCompleted {
                        input: serde_json::json!({ "filePath": "a.rs" }),
                        content: Vec::new(),
                        metadata: serde_json::Value::Null,
                    })),
                    time: MessageTime {
                        created: 0.0,
                        first_token: None,
                        streamed: None,
                        completed: None,
                        ran: None,
                    },
                }),
                AssistantPart::Tool(ToolPart {
                    id: "bad".into(),
                    name: "shell".into(),
                    executed: true,
                    state: ToolState::Error(Box::new(protocol_v2::ToolError {
                        input: serde_json::json!({ "command": "false" }),
                        error: protocol_v2::error::StructuredError {
                            kind: "tool".into(),
                            message: "exit 1".into(),
                            status: None,
                            response: None,
                            retry_after_ms: None,
                        },
                        content: Vec::new(),
                        metadata: serde_json::Value::Null,
                    })),
                    time: MessageTime {
                        created: 0.0,
                        first_token: None,
                        streamed: None,
                        completed: None,
                        ran: None,
                    },
                }),
            ],
            finish: None,
            raw_finish: None,
            error: None,
            cost: None,
            tokens: None,
        };
        let mut items = Vec::new();
        legacy_project_assistant(&session, &assistant, &mut items);
        assert_eq!(items.len(), 2);
        assert_eq!(items[1].kind, ItemKind::ToolGroup);
        assert_eq!(items[1].status, ItemStatus::Failed);
        assert!(items[1].heading.contains("Shell"));
    }

    fn shell_message(
        created: f64,
        completed: Option<f64>,
        exit: Option<serde_json::Value>,
    ) -> protocol_v2::message::ShellMessage {
        protocol_v2::message::ShellMessage {
            id: MessageId::try_new("msg_shell").expect("message id"),
            time: MessageTime {
                created,
                first_token: None,
                streamed: None,
                completed,
                ran: None,
            },
            shell_id: "sh_1".into(),
            command: "cargo test".into(),
            status: protocol_v2::ShellStatus::Exited,
            exit,
            output: None,
        }
    }

    fn project_shell(message: protocol_v2::message::ShellMessage) -> TranscriptItem {
        let session = session();
        let mut items = Vec::new();
        legacy_project_message(&session, &Message::Shell(message), &mut items);
        assert_eq!(items.len(), 1);
        items.remove(0)
    }

    #[test]
    fn a_completed_shell_reports_measured_duration_and_numeric_exit() {
        let item = project_shell(shell_message(
            1_000.0,
            Some(2_200.0),
            Some(serde_json::json!(0)),
        ));
        assert_eq!(item.duration_ms, Some(1_200));
        assert_eq!(item.exit_code, Some(0));

        let string_exit = project_shell(shell_message(
            0.0,
            Some(5.0),
            Some(serde_json::Value::String(" 3 ".into())),
        ));
        assert_eq!(string_exit.exit_code, Some(3));
    }

    #[test]
    fn shell_metadata_updates_without_a_body_or_status_change() {
        let session = session();
        let mut store = ConversationStore::new(session.clone());
        let first = shell_message(1_000.0, Some(2_000.0), None);
        store.apply_snapshot(store.snapshot_ticket(), vec![Message::Shell(first)]);
        store.drain_changes();
        let mut projection = Projection::new(session);
        projection.refresh(&store);
        let id = projection.items()[0].id.clone();

        let corrected = shell_message(1_000.0, Some(2_500.0), Some(serde_json::json!(3)));
        store.apply_snapshot(store.snapshot_ticket(), vec![Message::Shell(corrected)]);
        let changes = store.drain_changes();
        let published = projection.refresh_changes(&store, &changes);

        assert_eq!(published.updated, [id]);
        assert_eq!(projection.items()[0].duration_ms, Some(1_500));
        assert_eq!(projection.items()[0].exit_code, Some(3));
    }

    #[test]
    fn unavailable_or_unordered_shell_metadata_is_omitted_not_guessed() {
        let running = project_shell(shell_message(1_000.0, None, None));
        assert_eq!(running.duration_ms, None);
        assert_eq!(running.exit_code, None);

        let reversed = project_shell(shell_message(2_000.0, Some(1_000.0), None));
        assert_eq!(reversed.duration_ms, None);

        // JSON cannot encode NaN; inject it after translating a valid fixture
        // so this still exercises the projected row rather than its helper only.
        let session = session();
        let wire = Message::Shell(shell_message(0.0, Some(1_000.0), None));
        let mut entry = translate_fixture(&session, &wire);
        entry.time.created = Some(f64::NAN);
        let mut rows = Vec::new();
        super::project_message(&session, &entry, &mut rows);
        assert_eq!(rows[0].duration_ms, None);

        // A free-form status or an object is not a clearly parseable exit.
        let prose = project_shell(shell_message(
            0.0,
            Some(1.0),
            Some(serde_json::Value::String(
                "Process exited with code 1".into(),
            )),
        ));
        assert_eq!(prose.exit_code, None);
        let object = project_shell(shell_message(
            0.0,
            Some(1.0),
            Some(serde_json::json!({"code": 1})),
        ));
        assert_eq!(object.exit_code, None);
    }

    #[test]
    fn change_log_refresh_splices_only_the_changed_message() {
        fn assistant(id: &str, text: &str) -> Message {
            Message::Assistant(AssistantMessage {
                id: MessageId::try_new(id).expect("message id"),
                time: message_time(),
                agent: None,
                model: None,
                content: vec![AssistantPart::Text(protocol_v2::TextPart {
                    text: text.into(),
                })],
                finish: None,
                raw_finish: None,
                error: None,
                cost: None,
                tokens: None,
            })
        }

        let session = session();
        let mut store = ConversationStore::new(session.clone());
        store.apply_snapshot(
            store.snapshot_ticket(),
            vec![
                assistant("msg_a", "a"),
                assistant("msg_b", "b"),
                assistant("msg_c", "c"),
            ],
        );
        store.drain_changes();
        let mut projection = Projection::new(session.clone());
        projection.refresh(&store);

        let untouched_first = projection.items()[0].clone();
        let untouched_last = projection.items()[2].clone();
        store
            .apply_event(
                "evt_splice",
                &DecodedEvent::TextDelta {
                    session_id: session.session().clone(),
                    message_id: MessageId::try_new("msg_b").expect("message id"),
                    ordinal: 0,
                    delta: "!".into(),
                },
            )
            .expect("delta");
        let changes = store.drain_changes();
        let published = projection.refresh_changes(&store, &changes);

        assert_eq!(projection.recomputed_last(), 1);
        assert_eq!(published.updated.len(), 1);
        assert!(Arc::ptr_eq(&untouched_first, &projection.items()[0]));
        assert!(Arc::ptr_eq(&untouched_last, &projection.items()[2]));
        assert_eq!(projection.items()[1].body, "b!");
    }

    #[test]
    fn a_reorder_or_removal_falls_back_to_the_full_walk() {
        fn assistant(id: &str, text: &str) -> Message {
            Message::Assistant(AssistantMessage {
                id: MessageId::try_new(id).expect("message id"),
                time: message_time(),
                agent: None,
                model: None,
                content: vec![AssistantPart::Text(protocol_v2::TextPart {
                    text: text.into(),
                })],
                finish: None,
                raw_finish: None,
                error: None,
                cost: None,
                tokens: None,
            })
        }

        let session = session();
        let mut store = ConversationStore::new(session.clone());
        let first = assistant("msg_a", "a");
        let second = assistant("msg_b", "b");
        store.apply_snapshot(store.snapshot_ticket(), vec![first.clone(), second.clone()]);
        store.drain_changes();
        let mut projection = Projection::new(session.clone());
        projection.refresh(&store);
        let first_id = projection.items()[0].id.clone();
        let second_id = projection.items()[1].id.clone();

        // Reordering unchanged content still needs the new published order.
        store.apply_snapshot(store.snapshot_ticket(), vec![second, first]);
        let changes = store.drain_changes();
        assert!(changes.full_rebuild);
        projection.refresh_changes(&store, &changes);
        assert_eq!(projection.items()[0].id, second_id);
        assert_eq!(projection.items()[1].id, first_id);

        // Removal is likewise a full rebuild and drops the missing row.
        store.apply_snapshot(store.snapshot_ticket(), vec![assistant("msg_b", "b")]);
        let changes = store.drain_changes();
        projection.refresh_changes(&store, &changes);
        assert_eq!(projection.items().len(), 1);
        assert_eq!(projection.items()[0].body, "b");
    }

    #[test]
    fn a_duplicate_event_produces_no_incremental_refresh() {
        let session = session();
        let mut store = ConversationStore::new(session.clone());
        store
            .apply_event(
                "evt_dup",
                &DecodedEvent::TextDelta {
                    session_id: session.session().clone(),
                    message_id: MessageId::try_new("msg_dup").expect("message id"),
                    ordinal: 0,
                    delta: "once".into(),
                },
            )
            .expect("delta");
        store.drain_changes();
        let mut projection = Projection::new(session.clone());
        projection.refresh(&store);
        let revision = projection.revision();

        store
            .apply_event(
                "evt_dup",
                &DecodedEvent::TextDelta {
                    session_id: session.session().clone(),
                    message_id: MessageId::try_new("msg_dup").expect("message id"),
                    ordinal: 0,
                    delta: "once".into(),
                },
            )
            .expect("duplicate");
        let changes = store.drain_changes();
        assert!(changes.is_empty());
        let published = projection.refresh_changes(&store, &changes);
        assert!(published.is_empty());
        assert_eq!(projection.revision(), revision);
    }

    #[test]
    fn an_append_splices_and_a_prepend_keeps_the_new_order() {
        fn assistant(id: &str, text: &str) -> Message {
            Message::Assistant(AssistantMessage {
                id: MessageId::try_new(id).expect("message id"),
                time: message_time(),
                agent: None,
                model: None,
                content: vec![AssistantPart::Text(protocol_v2::TextPart {
                    text: text.into(),
                })],
                finish: None,
                raw_finish: None,
                error: None,
                cost: None,
                tokens: None,
            })
        }

        let session = session();
        let mut store = ConversationStore::new(session.clone());
        store.apply_snapshot(store.snapshot_ticket(), vec![assistant("msg_a", "a")]);
        store.drain_changes();
        let mut projection = Projection::new(session.clone());
        projection.refresh(&store);

        // A new assistant message streams in at the tail.
        store
            .apply_event(
                "evt_append",
                &DecodedEvent::TextDelta {
                    session_id: session.session().clone(),
                    message_id: MessageId::try_new("msg_b").expect("message id"),
                    ordinal: 0,
                    delta: "b".into(),
                },
            )
            .expect("append");
        let changes = store.drain_changes();
        let published = projection.refresh_changes(&store, &changes);
        assert_eq!(published.inserted.len(), 1);
        assert_eq!(projection.items().len(), 2);
        assert_eq!(projection.items()[1].body, "b");

        // An older page is a positional change and must publish the new order.
        store.prepend_history(vec![assistant("msg_older", "older")]);
        let changes = store.drain_changes();
        assert!(!changes.moved.is_empty());
        projection.refresh_changes(&store, &changes);
        let bodies: Vec<&str> = projection
            .items()
            .iter()
            .map(|item| item.body.as_str())
            .collect();
        assert_eq!(bodies, ["older", "a", "b"]);
    }
    fn canonical_entry(session: &SessionKey, id: &str, content: EntryContent) -> ConversationEntry {
        let item = ItemId::try_new(session.clone(), None, id).expect("item id");
        let message = DomainMessageId::try_new(session.clone(), id).expect("message id");
        ConversationEntry::new(
            item,
            Some(message),
            ConversationTime {
                created: Some(1.0),
                ..ConversationTime::default()
            },
            content,
        )
        .expect("entry")
    }

    fn mcp_tool(kind: harness_api::ToolKind, name: &str) -> ContentPart {
        ContentPart::Tool(Box::new(harness_api::ToolCall {
            title: None,
            summary: None,
            kind,
            id: format!("call-{name}"),
            name: name.into(),
            executed: true,
            time: ConversationTime::default(),
            state: harness_api::ToolState::Completed {
                output: None,
                input: DataValue::Null,
                content: vec![harness_api::ToolContent::Text("ok".into())],
                metadata: DataValue::Null,
            },
            changes: Vec::new(),
            children: Vec::new(),
        }))
    }

    #[test]
    fn a_merged_tool_run_keeps_its_mcp_attribution() {
        let session = session();
        let assistant = |id: &str| {
            canonical_entry(
                &session,
                id,
                EntryContent::Assistant(Box::new(harness_api::AssistantContent {
                    part_ids: Vec::new(),
                    agent: None,
                    model: None,
                    parts: vec![mcp_tool(harness_api::ToolKind::Other, "github.issue")],
                    finish: None,
                    raw_finish: None,
                    error: None,
                    cost: None,
                    usage: None,
                })),
            )
        };
        let mut store = ConversationStore::new(session.clone());
        store
            .0
            .apply_snapshot(
                store.snapshot_ticket(),
                vec![assistant("msg_mcp_1"), assistant("msg_mcp_2")],
            )
            .expect("snapshot");
        let mut projection = Projection::new(session);
        projection.set_mcp_servers(["github"]);
        projection.refresh(&store);
        assert_eq!(projection.items().len(), 1, "adjacent runs still merge");
        assert_eq!(projection.items()[0].heading, "Called github 2 times");
    }

    #[test]
    fn applying_messages_one_by_one_matches_a_full_rebuild() {
        let session = crate::fixture_session();
        let messages = crate::fixture_messages().expect("fixture decodes");
        let mut store = ConversationStore::new(session.clone());
        let mut incremental = Projection::new(session.clone());
        for count in 1..=messages.len() {
            store
                .0
                .apply_snapshot(store.snapshot_ticket(), messages[..count].to_vec())
                .expect("snapshot");
            let changes = store.drain_changes();
            incremental.refresh_changes(&store, &changes);
            let mut full = Projection::new(session.clone());
            full.refresh(&store);
            assert_eq!(incremental.items(), full.items(), "after {count} messages");
        }
    }

    #[test]
    fn consecutive_tool_messages_form_one_run_with_a_stable_id() {
        fn time() -> MessageTime {
            MessageTime {
                created: 0.0,
                first_token: None,
                streamed: None,
                completed: None,
                ran: None,
            }
        }
        fn read(call: &str) -> AssistantPart {
            AssistantPart::Tool(ToolPart {
                id: call.into(),
                name: "read".into(),
                executed: true,
                state: ToolState::Completed(Box::new(ToolCompleted {
                    input: serde_json::json!({ "filePath": format!("{call}.rs") }),
                    content: Vec::new(),
                    metadata: serde_json::Value::Null,
                })),
                time: time(),
            })
        }
        fn failing_shell(call: &str) -> AssistantPart {
            AssistantPart::Tool(ToolPart {
                id: call.into(),
                name: "shell".into(),
                executed: true,
                state: ToolState::Error(Box::new(protocol_v2::ToolError {
                    input: serde_json::json!({ "command": "false" }),
                    error: protocol_v2::error::StructuredError {
                        kind: "tool".into(),
                        message: "exit 1".into(),
                        status: None,
                        response: None,
                        retry_after_ms: None,
                    },
                    content: Vec::new(),
                    metadata: serde_json::Value::Null,
                })),
                time: time(),
            })
        }
        fn message(id: &str, content: Vec<AssistantPart>) -> Message {
            Message::Assistant(AssistantMessage {
                id: MessageId::try_new(id).expect("message id"),
                time: time(),
                agent: None,
                model: None,
                content,
                finish: None,
                raw_finish: None,
                error: None,
                cost: None,
                tokens: None,
            })
        }

        // Three single-read messages arrive one at a time. The run keeps its
        // first row id and gains children in place on every arrival.
        let session = session();
        let mut store = ConversationStore::new(session.clone());
        let messages = [
            message("msg_r1", vec![read("c1")]),
            message("msg_r2", vec![read("c2")]),
            message("msg_r3", vec![read("c3")]),
        ];
        let mut projection = Projection::new(session.clone());
        let mut run_id = None;
        for count in 1..=messages.len() {
            store.apply_snapshot(store.snapshot_ticket(), messages[..count].to_vec());
            let changes = store.drain_changes();
            projection.refresh_changes(&store, &changes);
            assert_eq!(projection.items().len(), 1, "a run is one row");
            let id = projection.items()[0].id.clone();
            assert_eq!(*run_id.get_or_insert_with(|| id.clone()), id);
            assert_eq!(projection.items()[0].children.len(), count);
            if count > 1 {
                assert_eq!(
                    projection.recomputed_last, 1,
                    "only the joining message is projected"
                );
            }
        }
        assert_eq!(projection.items()[0].heading, "Read 3 files");

        // A failed call splits the run; a text part ends it outright.
        let mut store = ConversationStore::new(session.clone());
        store.apply_snapshot(
            store.snapshot_ticket(),
            vec![
                message("msg_s1", vec![read("s1")]),
                message("msg_s2", vec![read("s2"), failing_shell("s3")]),
                message("msg_s3", vec![read("s4")]),
            ],
        );
        let mut projection = Projection::new(session.clone());
        projection.refresh(&store);
        let statuses: Vec<ItemStatus> = projection.items().iter().map(|item| item.status).collect();
        assert_eq!(
            statuses,
            [
                ItemStatus::Completed,
                ItemStatus::Failed,
                ItemStatus::Completed
            ],
            "the failed call stays split out between two runs"
        );

        let mut store = ConversationStore::new(session.clone());
        store.apply_snapshot(
            store.snapshot_ticket(),
            vec![
                message("msg_t1", vec![read("t1")]),
                message(
                    "msg_t2",
                    vec![AssistantPart::Text(protocol_v2::TextPart {
                        text: "between".into(),
                    })],
                ),
                message("msg_t3", vec![read("t2")]),
            ],
        );
        let mut projection = Projection::new(session.clone());
        projection.refresh(&store);
        assert_eq!(projection.items().len(), 3, "text ends a run");
        assert_eq!(projection.items()[1].kind, ItemKind::AssistantText);
    }

    #[test]
    fn a_server_truncated_shell_is_neither_full_nor_complete() {
        let session = session();
        let entry = canonical_entry(
            &session,
            "msg_shell_trunc",
            EntryContent::Shell {
                id: "sh_trunc".into(),
                command: "cat big".into(),
                status: ShellStatus::Exited,
                exit: None,
                output: Some(harness_api::ShellOutput {
                    text: "short but server-cut".into(),
                    cursor: 0,
                    size: 999,
                    truncated: true,
                }),
            },
        );
        let mut items = Vec::new();
        super::project_message(&session, &entry, &mut items);
        assert!(items[0].truncated, "server truncation is truncation");
        assert!(
            !items[0].has_full_content,
            "server-truncated output cannot be offered as full content"
        );
    }

    #[test]
    fn a_shell_end_only_change_moves_the_content_revision() {
        let session = session();
        let shell = |status: ShellStatus| {
            canonical_entry(
                &session,
                "msg_shell_end",
                EntryContent::Shell {
                    id: "sh_end".into(),
                    command: "sleep 9".into(),
                    status,
                    exit: None,
                    output: None,
                },
            )
        };
        let project = |entry: &ConversationEntry| {
            let mut items = Vec::new();
            super::project_message(&session, entry, &mut items);
            items.remove(0)
        };
        let timed_out = project(&shell(ShellStatus::Timeout));
        let unknown = project(&shell(ShellStatus::Unknown));
        assert_eq!(timed_out.shell_end, Some(crate::model::ShellEnd::TimedOut));
        assert_eq!(unknown.shell_end, None);
        assert_ne!(
            timed_out.content_rev, unknown.content_rev,
            "Timeout vs Unknown must not share a stale row"
        );
    }

    #[test]
    fn adding_a_user_attachment_moves_the_content_revision() {
        let session = session();
        let user = |attachments: Vec<DataValue>| {
            canonical_entry(
                &session,
                "msg_attach",
                EntryContent::User {
                    text: "hi".into(),
                    attachments,
                },
            )
        };
        let project = |entry: &ConversationEntry| {
            let mut items = Vec::new();
            super::project_message(&session, entry, &mut items);
            items.remove(0)
        };
        let plain = project(&user(Vec::new()));
        let attached = project(&user(vec![DataValue::Text("file.png".into())]));
        assert_ne!(plain.content_rev, attached.content_rev);
    }

    #[test]
    fn refresh_from_a_foreign_session_store_publishes_nothing() {
        let session = session();
        let foreign_session = SessionKey::new(
            identity::ServerId::new(),
            identity::SessionId::try_new("ses_other").expect("session id"),
        );
        let entry = canonical_entry(
            &foreign_session,
            "msg_foreign",
            EntryContent::User {
                text: "not mine".into(),
                attachments: Vec::new(),
            },
        );
        let mut foreign = conversations::ConversationStore::new(foreign_session);
        foreign
            .apply_snapshot(foreign.snapshot_ticket(), vec![entry])
            .expect("snapshot");
        let mut projection = Projection::new(session);
        let changes = projection.refresh(&foreign);
        assert!(projection.items().is_empty());
        assert!(changes.is_empty());
        let foreign_changes = foreign.drain_changes();
        let changes = projection.refresh_changes(&foreign, &foreign_changes);
        assert!(projection.items().is_empty());
        assert!(changes.is_empty());
    }

    #[test]
    fn a_splice_replacement_missing_from_the_index_falls_back_instead_of_panicking() {
        let session = session();
        let entry_session = session.clone();
        let user = |text: &str| {
            canonical_entry(
                &entry_session,
                "msg_splice",
                EntryContent::User {
                    text: text.into(),
                    attachments: Vec::new(),
                },
            )
        };
        let mut store = ConversationStore::new(session.clone());
        store
            .0
            .apply_snapshot(store.snapshot_ticket(), vec![user("one")])
            .expect("snapshot");
        store.drain_changes();
        let mut projection = Projection::new(session);
        projection.refresh(&store);
        assert_eq!(projection.items()[0].body, "one");
        // Simulate a published index that never learned this row (duplicate
        // row ids across messages leave earlier duplicates unindexed).
        projection.index.remove(&projection.items()[0].id.clone());

        store
            .0
            .apply_snapshot(store.snapshot_ticket(), vec![user("two")])
            .expect("snapshot");
        let changes = store.drain_changes();
        let published = projection.refresh_changes(&store, &changes);
        assert_eq!(projection.items()[0].body, "two");
        assert_eq!(published.updated.len(), 1);
    }
}
