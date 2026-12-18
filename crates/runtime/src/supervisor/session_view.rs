//! Detailed conversations indexed by their qualified session identity.
//!
//! Each [`ConversationView`] owns one session's canonical store and projection.
//! A compatibility selection identifies the view used by existing callers;
//! selecting another session retains the previous view for keyed access.
//! [`SessionLedger`] remembers which sessions have had a view so published
//! resources can distinguish summarized sessions from released views.

use std::cell::Cell;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::mem::size_of;
use std::sync::Arc;

use conversations::ConversationRevision;
use conversations::ConversationStore;
use harness_api::ItemId;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::SessionKey;
use identity::ViewGeneration;
use projection::Projection;

use crate::diff_cache::DiffCache;

/// Response index for one canonical revision and history bound.
/// Keyed by the store revision, not the projected items: records such as
/// `idle` close an execution without adding a transcript row.
pub(super) type ResponsesCache = (
    conversations::ConversationRevision,
    bool,
    Arc<projection::responses::ResponseIndex>,
);

impl ConversationView {
    /// The response index for the current canonical history.
    pub(super) fn response_index(&mut self) -> Arc<projection::responses::ResponseIndex> {
        let incomplete = !self.history_complete && self.history_cursor.is_some();
        let revision = self.store.revision();
        if let Some((cached_revision, cached_incomplete, index)) = &self.responses {
            if *cached_revision == revision && *cached_incomplete == incomplete {
                return index.clone();
            }
        }
        let window = if incomplete {
            projection::responses::HistoryWindow::Partial
        } else {
            projection::responses::HistoryWindow::Complete
        };
        let index = Arc::new(projection::responses::ResponseIndex::build(
            self.store.messages(),
            window,
        ));
        self.responses = Some((revision, incomplete, index.clone()));
        index
    }

    /// Reuses the latest usage while events only change visible text or output.
    pub(super) fn message_usage(&mut self) -> Arc<projection::usage::MessageUsage> {
        let revision = self.store.usage_revision();
        if let Some((cached_revision, usage)) = &self.usage {
            if *cached_revision == revision {
                return usage.clone();
            }
        }
        let usage = Arc::new(projection::usage::message_usage(self.store.messages()));
        self.usage = Some((revision, usage.clone()));
        usage
    }
}

/// Usage paired with the canonical revision that can affect its totals.
pub(super) type UsageCache = (ConversationRevision, Arc<projection::usage::MessageUsage>);

/// Identifies one subscriber to detailed conversation state.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct ViewReader(pub u64);

/// Reserved reader lease that keeps a view resident while its shell poller has
/// buffered session output.
pub(super) const SHELL_VIEW_READER: ViewReader = ViewReader(u64::MAX);

/// One shared lease per session while at least one detail receiver exists.
pub(super) const DETAIL_VIEW_READER: ViewReader = ViewReader(u64::MAX - 1);

/// Lease held while the supervisor watches a running child session's facts.
///
/// Like the shell pin it is internal (the watcher owns no `watch` receiver),
/// so [`ConversationState::leased_keys`] excludes it; unlike the shell pin it
/// keeps the view resident against the budget, which is the point of the
/// watch. Opening the child as a detail subscription leases
/// [`DETAIL_VIEW_READER`] on the same view, so no second subscription is
/// created.
pub(super) const CHILD_VIEW_READER: ViewReader = ViewReader(u64::MAX - 2);

/// How many detailed session views a supervisor keeps after their readers go.
///
/// A view with a live reader (a session subscription) is never evicted. When
/// the last reader leaves, the view stays resident until this budget forces
/// it out, oldest released first. A client that switches between recent
/// sessions keeps them hot by raising the budget; a released view that is
/// reacquired is served immediately and reconciled in the background instead
/// of waiting for a first-page read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ResidencyBudget {
    /// Most unleased views kept resident.
    pub max_unleased_views: usize,
    /// Most estimated retained bytes across unleased views.
    pub max_unleased_bytes: usize,
}

impl Default for ResidencyBudget {
    fn default() -> Self {
        Self {
            max_unleased_views: 8,
            max_unleased_bytes: 32 * 1024 * 1024,
        }
    }
}

/// Result of a budget pass, including leases which cannot be reclaimed.
#[derive(Debug)]
pub(super) struct ResidencyReport {
    pub evicted: Vec<SessionKey>,
    pub resident_views: usize,
    pub estimated_bytes: usize,
    pub leased_over_budget: bool,
}

/// The canonical store, projection and cursor for one exact session.
///
/// Invariant: `key`, `store` and every row in `items` name the same session and
/// the same connection/binding generation. Releasing the view drops all of that
/// state without touching the server-side session or any cached draft.
pub(super) struct ConversationView {
    /// Exact session this detailed state belongs to.
    pub key: SessionKey,
    /// Connection generation the view was last reconciled under.
    pub epoch: ConnectionEpoch,
    /// Binding revision the view was last reconciled under.
    pub binding: BindingRevision,
    /// Read lifetime for this particular materialized view.
    pub generation: ViewGeneration,
    /// Cursor for the next older page.
    pub history_cursor: Option<String>,
    /// Whether the first message has been reached.
    pub history_complete: bool,
    /// Whether an authoritative tail page has been applied.
    pub history_loaded: bool,
    /// Last per-session history failure; retained pages remain available stale.
    pub history_error: Option<String>,
    /// Canonical message store bound to `key`.
    pub store: ConversationStore,
    /// Projection built from `store`.
    pub projection: Option<Projection>,
    /// Published transcript rows, chunked so one changed row does not copy the
    /// whole pointer list.
    pub items: projection::TranscriptRows,
    /// Usage figures and the rows they were read for.
    pub usage: Option<UsageCache>,
    /// Execution boundaries, re-derived only when rows or history bounds change.
    pub responses: Option<ResponsesCache>,
    /// Content revisions already offered to the cache.
    pub persisted_messages: HashMap<ItemId, ConversationRevision>,
    /// Revisions queued but not yet acknowledged by the cache worker.
    pub enqueued_messages: HashMap<ItemId, u64>,
    /// Revisions acknowledged durable by the cache worker.
    pub committed_messages: HashMap<ItemId, u64>,
    /// Cache ordering sequence for this session.
    pub cache_sequence: u64,
    /// Settled diff ranges fetched for this view.
    pub diff_cache: DiffCache,
    /// Last delivered message whose transcript fetch is outstanding.
    pub delivery_tail: Option<ItemId>,
    /// Bytes retained by owners outside this view, supplied by the supervisor.
    pub external_bytes: usize,
    estimated_bytes_cache: Cell<Option<usize>>,
}

impl ConversationView {
    fn new(
        key: SessionKey,
        epoch: ConnectionEpoch,
        binding: BindingRevision,
        generation: ViewGeneration,
    ) -> Self {
        Self {
            store: ConversationStore::new(key.clone()),
            key,
            epoch,
            binding,
            generation,
            history_cursor: None,
            history_complete: true,
            history_loaded: false,
            history_error: None,
            projection: None,
            items: projection::TranscriptRows::new(),
            usage: None,
            responses: None,
            persisted_messages: HashMap::new(),
            enqueued_messages: HashMap::new(),
            committed_messages: HashMap::new(),
            cache_sequence: 0,
            diff_cache: DiffCache::new(),
            delivery_tail: None,
            external_bytes: 0,
            estimated_bytes_cache: Cell::new(None),
        }
    }

    /// Estimate visible payloads and references. Other owners must supply their
    /// retained bytes separately; this is not an allocator measurement.
    fn estimated_bytes(&self) -> usize {
        if let Some(estimated) = self.estimated_bytes_cache.get() {
            return estimated;
        }
        let view_metadata = size_of::<Self>().saturating_sub(size_of::<ConversationStore>());
        let mut bytes = view_metadata.saturating_add(self.store.estimated_retained_bytes());
        bytes = bytes.saturating_add(self.history_cursor.as_ref().map_or(0, String::capacity));
        bytes = bytes
            .saturating_add(
                self.persisted_messages
                    .capacity()
                    .saturating_mul(size_of::<(ItemId, ConversationRevision)>()),
            )
            .saturating_add(
                self.enqueued_messages
                    .capacity()
                    .saturating_mul(size_of::<(ItemId, u64)>()),
            )
            .saturating_add(
                self.committed_messages
                    .capacity()
                    .saturating_mul(size_of::<(ItemId, u64)>()),
            );
        bytes = bytes.saturating_add(
            self.items
                .len()
                .saturating_mul(size_of::<Arc<projection::TranscriptItem>>()),
        );
        for row in self.items.iter() {
            bytes = bytes.saturating_add(row_bytes(row));
        }
        // Projection rows can share Arcs with published rows, but can also
        // differ after folding. Counting both is a conservative estimate.
        if let Some(projection) = &self.projection {
            for row in projection.items() {
                bytes = bytes.saturating_add(row_bytes(row));
            }
        }
        let estimated = bytes.saturating_add(self.external_bytes);
        self.estimated_bytes_cache.set(Some(estimated));
        estimated
    }
}

fn diff_bytes(diff: &projection::DiffPreview) -> usize {
    let mut bytes = diff.path.as_ref().map_or(0, String::capacity);
    bytes = bytes.saturating_add(
        diff.lines
            .capacity()
            .saturating_mul(size_of::<projection::DiffLine>()),
    );
    for line in &diff.lines {
        bytes = bytes.saturating_add(line.text.capacity());
    }
    bytes
}

fn row_bytes(row: &projection::TranscriptItem) -> usize {
    let mut bytes = size_of::<projection::TranscriptItem>()
        .saturating_add(row.id.as_str().len())
        .saturating_add(row.heading.capacity())
        .saturating_add(row.body.capacity())
        .saturating_add(row.shell_id.as_ref().map_or(0, String::capacity))
        .saturating_add(
            row.children
                .capacity()
                .saturating_mul(size_of::<projection::ToolChild>()),
        );
    for diff in &row.diffs {
        bytes = bytes.saturating_add(diff_bytes(diff));
    }
    for child in &row.children {
        bytes = bytes
            .saturating_add(child.id.as_str().len())
            .saturating_add(child.name.capacity())
            .saturating_add(child.label.capacity())
            .saturating_add(child.body.capacity());
        for diff in &child.diffs {
            bytes = bytes.saturating_add(diff_bytes(diff));
        }
    }
    bytes
}

/// Session-keyed views and the compatibility selection used by existing callers.
pub(super) struct ConversationState {
    /// Monotonic prompt submission identity.
    pub next_submission: u64,
    next_generation: ViewGeneration,
    active: Option<SessionKey>,
    views: HashMap<SessionKey, ConversationView>,
    leases: HashMap<ViewReader, HashSet<SessionKey>>,
    /// Oldest first; entries exist only for unleased, unselected views.
    unleased: VecDeque<SessionKey>,
}

impl ConversationState {
    pub(super) fn new() -> Self {
        Self {
            next_submission: 0,
            next_generation: ViewGeneration::INITIAL,
            active: None,
            views: HashMap::new(),
            leases: HashMap::new(),
            unleased: VecDeque::new(),
        }
    }

    /// Acquires and selects the detailed view for `key`.
    ///
    /// Acquiring the same session keeps its store and cursor so a reload or
    /// reconnect reconciles rather than relabels. Acquiring another session
    /// leaves the previous view available through its qualified key.
    pub(super) fn acquire(
        &mut self,
        key: SessionKey,
        epoch: ConnectionEpoch,
        binding: BindingRevision,
    ) -> &mut ConversationView {
        // Re-selecting a resident view under the same connection and binding
        // keeps its generation. A history read started for it (by the detail
        // subscription that precedes the selection) is still valid, and a new
        // generation here would discard that page and force a second read.
        let kept = self
            .views
            .get(&key)
            .filter(|view| view.epoch == epoch && view.binding == binding)
            .map(|view| view.generation);
        let generation = kept.unwrap_or_else(|| {
            self.next_generation = self
                .next_generation
                .checked_next()
                .expect("conversation view generation exhausted");
            self.next_generation
        });
        if let Some(previous) = self.active.replace(key.clone()) {
            if previous != key {
                self.queue_if_unleased(&previous);
            }
        }
        self.unleased.retain(|candidate| candidate != &key);
        let view = self
            .views
            .entry(key.clone())
            .or_insert_with(|| ConversationView::new(key, epoch, binding, generation));
        view.epoch = epoch;
        view.binding = binding;
        view.generation = generation;
        view.estimated_bytes_cache.set(None);
        view
    }

    /// Ensures a resident view exists without changing the compatibility route.
    pub(super) fn ensure_resident(
        &mut self,
        key: &SessionKey,
        epoch: ConnectionEpoch,
        binding: BindingRevision,
    ) -> &mut ConversationView {
        if !self.views.contains_key(key) {
            self.next_generation = self
                .next_generation
                .checked_next()
                .expect("conversation view generation exhausted");
            let view = ConversationView::new(key.clone(), epoch, binding, self.next_generation);
            self.views.insert(key.clone(), view);
        }
        self.views.get_mut(key).expect("resident view was inserted")
    }

    /// Ensures a resident view for a background reader without selecting it.
    ///
    /// The view carries a fresh generation (and the current epoch and
    /// binding) so a history read started for it is accepted, but `active`
    /// is untouched: watching a child must never hijack the displayed
    /// session's view.
    pub(super) fn ensure_resident_fresh(
        &mut self,
        key: &SessionKey,
        epoch: ConnectionEpoch,
        binding: BindingRevision,
    ) -> &mut ConversationView {
        self.next_generation = self
            .next_generation
            .checked_next()
            .expect("conversation view generation exhausted");
        let generation = self.next_generation;
        let view = self
            .views
            .entry(key.clone())
            .or_insert_with(|| ConversationView::new(key.clone(), epoch, binding, generation));
        view.epoch = epoch;
        view.binding = binding;
        view.generation = generation;
        view.estimated_bytes_cache.set(None);
        view
    }

    /// Releases the selected view and returns its identity.
    pub(super) fn release(&mut self) -> Option<SessionKey> {
        let key = self.active.take()?;
        if !self.has_reader(&key) {
            self.views.remove(&key);
            self.unleased.retain(|candidate| candidate != &key);
        }
        Some(key)
    }

    /// Removes one qualified session after authoritative deletion.
    pub(super) fn remove(&mut self, key: &SessionKey) -> Option<ConversationView> {
        if self.active.as_ref() == Some(key) {
            self.active = None;
        }
        self.leases.retain(|_, sessions| {
            sessions.remove(key);
            !sessions.is_empty()
        });
        self.unleased.retain(|candidate| candidate != key);
        self.views.remove(key)
    }

    /// Pins an existing view for one reader. Returns false if it is absent.
    pub(super) fn lease(&mut self, reader: ViewReader, key: &SessionKey) -> bool {
        if !self.views.contains_key(key) {
            return false;
        }
        self.leases.entry(reader).or_default().insert(key.clone());
        self.unleased.retain(|candidate| candidate != key);
        true
    }

    /// Sessions some external reader holds a lease on, in a stable order.
    /// The shell pin and the child-activity watch are internal: they keep
    /// buffers resident but are not readers, so neither keeps its own watch
    /// alive.
    pub(super) fn leased_keys(&self) -> Vec<SessionKey> {
        let mut keys: Vec<SessionKey> = self
            .leases
            .iter()
            .filter(|(reader, _)| **reader != SHELL_VIEW_READER && **reader != CHILD_VIEW_READER)
            .flat_map(|(_, sessions)| sessions.iter().cloned())
            .collect();
        keys.sort_by(|left, right| left.session().as_str().cmp(right.session().as_str()));
        keys.dedup();
        keys
    }

    /// Releases only this reader's lease; other readers retain their pins.
    pub(super) fn release_lease(&mut self, reader: ViewReader, key: &SessionKey) -> bool {
        let Some(sessions) = self.leases.get_mut(&reader) else {
            return false;
        };
        let removed = sessions.remove(key);
        if sessions.is_empty() {
            self.leases.remove(&reader);
        }
        if removed {
            self.queue_if_unleased(key);
        }
        removed
    }

    /// Supplies bytes retained for this session by other resource owners.
    pub(super) fn set_external_bytes(&mut self, key: &SessionKey, bytes: usize) -> bool {
        let Some(view) = self.views.get_mut(key) else {
            return false;
        };
        if view.external_bytes == bytes {
            return true;
        }
        view.external_bytes = bytes;
        view.estimated_bytes_cache.set(None);
        true
    }

    /// Evicts oldest unleased views until both limits hold. Call after changes
    /// to retained payloads and after updating external owner accounting.
    pub(super) fn enforce_budget(&mut self, budget: ResidencyBudget) -> ResidencyReport {
        let unleased_bytes = |state: &Self| {
            state.unleased.iter().fold(0usize, |total, key| {
                total.saturating_add(
                    state
                        .views
                        .get(key)
                        .map_or(0, ConversationView::estimated_bytes),
                )
            })
        };
        let mut evicted = Vec::new();
        while self.unleased.len() > budget.max_unleased_views
            || unleased_bytes(self) > budget.max_unleased_bytes
        {
            let Some(key) = self.unleased.pop_front() else {
                break;
            };
            if self.views.remove(&key).is_some() {
                evicted.push(key);
            }
        }
        let estimated_bytes = self.views.values().fold(0usize, |total, view| {
            total.saturating_add(view.estimated_bytes())
        });
        let leased_views = self.views.len().saturating_sub(self.unleased.len());
        let leased_bytes = self
            .views
            .iter()
            .filter(|(key, _)| self.active.as_ref() == Some(*key) || self.has_reader(key))
            .fold(0usize, |total, (_, view)| {
                total.saturating_add(view.estimated_bytes())
            });
        ResidencyReport {
            evicted,
            resident_views: self.views.len(),
            estimated_bytes,
            // Only leased totals count: unleased views are within budget
            // by construction after eviction, so testing totals would
            // flag a healthy cache whenever any lease exists.
            leased_over_budget: leased_views > budget.max_unleased_views
                || leased_bytes > budget.max_unleased_bytes,
        }
    }

    fn has_reader(&self, key: &SessionKey) -> bool {
        self.leases.values().any(|sessions| sessions.contains(key))
    }

    fn queue_if_unleased(&mut self, key: &SessionKey) {
        if self.views.contains_key(key)
            && self.active.as_ref() != Some(key)
            && !self.has_reader(key)
        {
            self.unleased.retain(|candidate| candidate != key);
            self.unleased.push_back(key.clone());
        }
    }

    /// The current detailed view, if any.
    pub(super) fn view(&self) -> Option<&ConversationView> {
        self.active.as_ref().and_then(|key| self.views.get(key))
    }

    /// The current detailed view for mutation.
    pub(super) fn view_mut(&mut self) -> Option<&mut ConversationView> {
        let key = self.active.as_ref()?;
        let view = self.views.get_mut(key)?;
        view.estimated_bytes_cache.set(None);
        Some(view)
    }

    /// The resident view for `key`, including an unselected view.
    pub(super) fn view_for(&self, key: &SessionKey) -> Option<&ConversationView> {
        self.views.get(key)
    }

    /// The resident view for mutation by qualified key.
    pub(super) fn view_for_mut(&mut self, key: &SessionKey) -> Option<&mut ConversationView> {
        let view = self.views.get_mut(key)?;
        view.estimated_bytes_cache.set(None);
        Some(view)
    }

    /// Returns current resident session keys for external owner accounting.
    pub(super) fn resident_keys(&self) -> Vec<SessionKey> {
        self.views.keys().cloned().collect()
    }
}

/// Remembers which sessions have had a detailed view released.
///
/// This is deliberately tiny: a set of qualified identities. It never retains
/// messages, projections, attachments or drafts, and it is pruned whenever a
/// session leaves the authoritative catalog.
#[derive(Debug, Default)]
pub(super) struct SessionLedger {
    materialized: HashSet<SessionKey>,
    dirty: HashSet<SessionKey>,
}

impl SessionLedger {
    /// Records that `key` has had its detailed view materialized.
    pub(super) fn mark_materialized(&mut self, key: &SessionKey) {
        self.materialized.insert(key.clone());
    }

    /// Removes one session from the ledger.
    pub(super) fn forget(&mut self, key: &SessionKey) {
        self.materialized.remove(key);
        self.dirty.remove(key);
    }

    /// Drops entries that are no longer in the authoritative catalog.
    pub(super) fn retain(&mut self, keep: impl Iterator<Item = SessionKey>) {
        let keep: HashSet<SessionKey> = keep.collect();
        self.materialized.retain(|key| keep.contains(key));
        self.dirty.retain(|key| keep.contains(key));
    }

    /// Remembers an event missed by an unresident transcript until its next read.
    pub(super) fn mark_dirty(&mut self, key: &SessionKey) {
        self.dirty.insert(key.clone());
    }

    pub(super) fn clear_dirty(&mut self, key: &SessionKey) {
        self.dirty.remove(key);
    }

    pub(super) fn is_dirty(&self, key: &SessionKey) -> bool {
        self.dirty.contains(key)
    }

    /// Whether a detailed view for `key` has ever been materialized.
    pub(super) fn was_materialized(&self, key: &SessionKey) -> bool {
        self.materialized.contains(key)
    }
}

#[cfg(test)]
mod tests {
    use super::ConversationState;
    use super::ResidencyBudget;
    use super::SessionLedger;
    use super::ViewReader;
    use identity::BindingRevision;
    use identity::ConnectionEpoch;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;
    use identity::ViewGeneration;

    fn session(server: ServerId, name: &str) -> SessionKey {
        SessionKey::new(server, SessionId::try_new(name).expect("session id"))
    }

    #[test]
    fn acquiring_another_session_retains_the_previous_view() {
        let server = ServerId::new();
        let a = session(server, "ses_a");
        let b = session(server, "ses_b");
        let mut state = ConversationState::new();
        let view = state.acquire(a.clone(), ConnectionEpoch::new(1), BindingRevision::new(1));
        view.history_loaded = true;
        view.history_cursor = Some("cursor-a".into());
        let items = view.items.clone();

        let view = state.acquire(b.clone(), ConnectionEpoch::new(1), BindingRevision::new(1));
        assert_eq!(view.key, b);
        assert!(!view.history_loaded, "B starts unloaded");
        assert_eq!(state.view().map(|view| &view.key), Some(&b));
        let retained = state.view_for(&a).expect("A remains resident");
        assert!(retained.history_loaded);
        assert_eq!(retained.history_cursor.as_deref(), Some("cursor-a"));
        assert!(retained.items.same(&items));

        let view = state.acquire(a.clone(), ConnectionEpoch::new(1), BindingRevision::new(1));
        assert_eq!(view.history_cursor.as_deref(), Some("cursor-a"));
        assert!(view.items.same(&items));
        assert_eq!(state.view().map(|view| &view.key), Some(&a));
        assert!(state.view_for(&b).is_some(), "B remains resident as well");
    }

    #[test]
    fn equal_upstream_session_ids_on_different_servers_keep_separate_views() {
        let a = session(ServerId::new(), "ses_shared");
        let b = session(ServerId::new(), "ses_shared");
        let mut state = ConversationState::new();
        state
            .acquire(a.clone(), ConnectionEpoch::new(1), BindingRevision::new(1))
            .history_cursor = Some("cursor-a".into());
        state
            .acquire(b.clone(), ConnectionEpoch::new(1), BindingRevision::new(1))
            .history_cursor = Some("cursor-b".into());

        assert_eq!(
            state
                .view_for(&a)
                .and_then(|view| view.history_cursor.as_deref()),
            Some("cursor-a")
        );
        assert_eq!(
            state
                .view_for(&b)
                .and_then(|view| view.history_cursor.as_deref()),
            Some("cursor-b")
        );
        assert_eq!(state.release(), Some(b.clone()));
        assert!(state.view_for(&b).is_none());
        assert!(state.view_for(&a).is_some());
    }

    #[test]
    fn a_fresh_resident_view_for_a_child_leaves_the_active_view_alone() {
        let server = ServerId::new();
        let parent = session(server, "ses_parent");
        let child = session(server, "ses_child");
        let mut state = ConversationState::new();
        state.acquire(
            parent.clone(),
            ConnectionEpoch::new(1),
            BindingRevision::new(1),
        );
        let parent_generation = state.view().expect("parent view").generation;

        let view = state.ensure_resident_fresh(
            &child.clone(),
            ConnectionEpoch::new(1),
            BindingRevision::new(1),
        );
        assert_ne!(view.generation, parent_generation);
        assert_eq!(
            state.view().map(|view| &view.key),
            Some(&parent),
            "watching a child must not hijack the active view"
        );
        assert!(state.view_for(&child).is_some());
    }

    #[test]
    fn deleting_an_unselected_session_removes_only_its_view() {
        let server = ServerId::new();
        let a = session(server, "ses_a");
        let b = session(server, "ses_b");
        let mut state = ConversationState::new();
        state.acquire(a.clone(), ConnectionEpoch::new(1), BindingRevision::new(1));
        state.acquire(b.clone(), ConnectionEpoch::new(1), BindingRevision::new(1));

        assert!(state.remove(&a).is_some());
        assert!(state.view_for(&a).is_none());
        assert!(state.view_for(&b).is_some());
        assert_eq!(state.view().map(|view| &view.key), Some(&b));
    }

    #[test]
    fn one_reader_releasing_a_view_keeps_another_readers_lease() {
        let server = ServerId::new();
        let a = session(server, "ses_a");
        let b = session(server, "ses_b");
        let mut state = ConversationState::new();
        state.acquire(a.clone(), ConnectionEpoch::new(1), BindingRevision::new(1));
        assert!(state.lease(ViewReader(1), &a));
        assert!(state.lease(ViewReader(2), &a));
        state.acquire(b.clone(), ConnectionEpoch::new(1), BindingRevision::new(1));
        assert!(state.release_lease(ViewReader(1), &a));
        let budget = ResidencyBudget {
            max_unleased_views: 0,
            max_unleased_bytes: 0,
        };
        let report = state.enforce_budget(budget);
        assert!(report.evicted.is_empty());
        assert!(report.leased_over_budget);
        assert!(state.view_for(&a).is_some());
        assert!(state.release_lease(ViewReader(2), &a));
        let report = state.enforce_budget(budget);
        assert_eq!(report.evicted, vec![a.clone()]);
        assert_eq!(report.resident_views, 1);
        assert!(report.estimated_bytes > 0);
        assert!(state.view_for(&a).is_none());
        assert!(state.view_for(&b).is_some());
    }

    #[test]
    fn leased_views_within_limits_are_not_over_budget() {
        // 1 leased + 1 active + 8 unleased against a limit of 8: totals
        // exceed the limit, but leased totals do not, so no flag.
        let server = ServerId::new();
        let mut state = ConversationState::new();
        let mut keys = Vec::new();
        for index in 0..10 {
            let key = session(server, &format!("ses_{index}"));
            state.acquire(
                key.clone(),
                ConnectionEpoch::new(1),
                BindingRevision::new(1),
            );
            keys.push(key);
        }
        assert!(state.lease(ViewReader(9), &keys[0]));
        let budget = ResidencyBudget {
            max_unleased_views: 8,
            max_unleased_bytes: usize::MAX,
        };
        let report = state.enforce_budget(budget);
        assert!(
            report.evicted.is_empty(),
            "unleased views are within budget"
        );
        assert!(
            !report.leased_over_budget,
            "leased totals are within the limit even though total views exceed it"
        );
    }

    #[test]
    fn unleased_views_are_evicted_oldest_first_by_count_and_bytes() {
        let server = ServerId::new();
        let a = session(server, "ses_a");
        let b = session(server, "ses_b");
        let c = session(server, "ses_c");
        let mut state = ConversationState::new();
        for key in [&a, &b, &c] {
            state.acquire(
                key.clone(),
                ConnectionEpoch::new(1),
                BindingRevision::new(1),
            );
        }
        let report = state.enforce_budget(ResidencyBudget {
            max_unleased_views: 1,
            max_unleased_bytes: usize::MAX,
        });
        assert_eq!(report.evicted, vec![a]);
        assert!(state.set_external_bytes(&b, 1_000_000));
        let report = state.enforce_budget(ResidencyBudget {
            max_unleased_views: 10,
            max_unleased_bytes: 100,
        });
        assert_eq!(report.evicted, vec![b]);
        assert!(state.view_for(&c).is_some());
    }

    #[test]
    fn an_unleased_multimegabyte_shell_message_is_evicted_by_the_byte_limit() {
        let server = ServerId::new();
        let a = session(server, "ses_large");
        let b = session(server, "ses_current");
        let output = "x".repeat(2 * 1024 * 1024);
        let raw_message = format!(
            r#"{{"id":"msg_shell","type":"shell","time":{{"created":1.0}},"shellID":"sh_1","command":"build","status":"exited","output":{{"output":"{output}","cursor":2097152,"size":2097152,"truncated":false}}}}"#
        );
        let row = serde_json::from_str(&raw_message).expect("large shell message should parse");
        let backend_opencode::HistoryEntry::Entry(message) =
            backend_opencode::decode_history_entry(&a, &row).expect("shell message should decode")
        else {
            panic!("expected a shell entry");
        };
        let mut state = ConversationState::new();
        let view = state.acquire(a.clone(), ConnectionEpoch::new(1), BindingRevision::new(1));
        let ticket = view.store.snapshot_ticket();
        view.store
            .apply_snapshot(ticket, vec![*message])
            .expect("same session");
        state.acquire(b.clone(), ConnectionEpoch::new(1), BindingRevision::new(1));

        let report = state.enforce_budget(ResidencyBudget {
            max_unleased_views: 8,
            max_unleased_bytes: 1024 * 1024,
        });
        assert_eq!(report.evicted, vec![a.clone()]);
        assert!(state.view_for(&a).is_none());
        assert!(state.view_for(&b).is_some());
    }

    #[test]
    fn deletion_removes_all_reader_leases() {
        let a = session(ServerId::new(), "ses_a");
        let mut state = ConversationState::new();
        state.acquire(a.clone(), ConnectionEpoch::new(1), BindingRevision::new(1));
        assert!(state.lease(ViewReader(1), &a));
        assert!(state.lease(ViewReader(2), &a));
        state.remove(&a);
        assert!(!state.release_lease(ViewReader(1), &a));
        assert!(!state.release_lease(ViewReader(2), &a));
        assert!(!state.lease(ViewReader(1), &a));
    }

    #[test]
    fn acquiring_the_same_session_keeps_its_cursor() {
        let server = ServerId::new();
        let a = session(server, "ses_a");
        let mut state = ConversationState::new();
        state
            .acquire(a.clone(), ConnectionEpoch::new(1), BindingRevision::new(1))
            .history_cursor = Some("cursor".into());
        let view = state.acquire(a.clone(), ConnectionEpoch::new(2), BindingRevision::new(2));
        assert_eq!(view.history_cursor.as_deref(), Some("cursor"));
        assert_eq!(view.epoch, ConnectionEpoch::new(2));
        assert_eq!(view.binding, BindingRevision::new(2));
        assert!(view.generation > ViewGeneration::new(1));
    }

    #[test]
    fn replacing_a_view_advances_view_generation_without_changing_binding() {
        let server = ServerId::new();
        let a = session(server, "ses_a");
        let b = session(server, "ses_b");
        let mut state = ConversationState::new();
        let first_generation = state
            .acquire(a, ConnectionEpoch::new(1), BindingRevision::new(8))
            .generation;
        let view = state.acquire(b, ConnectionEpoch::new(1), BindingRevision::new(3));

        assert!(view.generation > first_generation);
        assert_eq!(view.binding, BindingRevision::new(3));
    }

    #[test]
    fn the_ledger_forgets_only_deleted_sessions() {
        let server = ServerId::new();
        let a = session(server, "ses_a");
        let b = session(server, "ses_b");
        let mut ledger = SessionLedger::default();
        ledger.mark_materialized(&a);
        ledger.mark_materialized(&b);
        ledger.mark_dirty(&a);
        ledger.mark_dirty(&b);
        assert!(ledger.was_materialized(&a));
        ledger.retain(std::iter::once(b.clone()));
        assert!(!ledger.was_materialized(&a));
        assert!(!ledger.is_dirty(&a));
        assert!(ledger.was_materialized(&b));
        assert!(ledger.is_dirty(&b));
        ledger.clear_dirty(&b);
        assert!(!ledger.is_dirty(&b));
        ledger.mark_dirty(&b);
        ledger.forget(&b);
        assert!(!ledger.was_materialized(&b));
        assert!(!ledger.is_dirty(&b));
    }
}
