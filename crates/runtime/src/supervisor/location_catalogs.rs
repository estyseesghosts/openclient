//! Model, agent, command, MCP and skill catalogs, cached per location.
//!
//! OpenCode answers each catalog for one directory, and two projects on the
//! same server can differ. Every read, in-flight marker and failure is kept
//! per location so a background session's catalog is never the displayed
//! session's by accident. The cache is bounded; the least recently used
//! location without a request in flight is dropped first.

use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;

use harness_api::AgentInfo;
use harness_api::CommandInfo;
use harness_api::McpServerInfo;
use harness_api::ModelInfo;
use harness_api::SkillSummary;

use crate::snapshot::CatalogStatus;
use crate::snapshot::CatalogView;
use crate::snapshot::LocationCatalog;

/// Most locations whose catalogs are retained at once.
pub(super) const MAX_CACHED_LOCATIONS: usize = 16;

/// One catalog for one location.
#[derive(Debug)]
pub(super) struct Slot<T> {
    pub(super) status: CatalogStatus,
    pub(super) items: Arc<[T]>,
    pub(super) in_flight: bool,
    /// The request carrying the read, so a dead task can be reaped.
    pub(super) request: Option<super::RequestId>,
    /// A server-reported change arrived while a read was in flight. One
    /// follow-up read is owed when it settles, so a burst coalesces.
    pub(super) refresh_again: bool,
}

impl<T> Default for Slot<T> {
    fn default() -> Self {
        Self {
            status: CatalogStatus::Unloaded,
            items: Arc::from(Vec::new()),
            in_flight: false,
            request: None,
            refresh_again: false,
        }
    }
}

impl<T> Slot<T> {
    /// Marks a read as started. Previously loaded items stay visible but the
    /// status no longer claims they are current.
    pub(super) fn begin(&mut self, request: super::RequestId) {
        self.in_flight = true;
        self.request = Some(request);
        self.status = CatalogStatus::Loading;
    }

    /// Settles a dead task's read as failed, leaving other reads alone.
    fn reap(&mut self, request: super::RequestId) -> bool {
        if self.request == Some(request) && self.in_flight {
            self.finish(Err("the catalog read failed before completion".into()));
            true
        } else {
            false
        }
    }

    /// Applies one read. A failure keeps the last loaded items.
    pub(super) fn finish(&mut self, result: Result<Vec<T>, String>) {
        self.in_flight = false;
        self.request = None;
        match result {
            Ok(items) => {
                self.items = Arc::from(items);
                self.status = CatalogStatus::Loaded;
            }
            Err(message) => self.status = CatalogStatus::Failed { message },
        }
    }

    /// Marks a settled catalog stale after a server-reported change.
    ///
    /// A loaded or failed slot becomes unread so the next refresh reads it;
    /// the last items stay as display hints. While a read is in flight
    /// nothing is discarded: one follow-up read is recorded instead and
    /// started by the completion path when the read settles.
    pub(super) fn invalidate(&mut self) {
        if self.in_flight {
            self.refresh_again = true;
            return;
        }
        self.status = CatalogStatus::Unloaded;
    }

    /// Takes the follow-up flag set by [`Slot::invalidate`] during a read.
    ///
    /// The caller that settles a read owns starting the follow-up; taking
    /// the flag keeps one change from triggering more than one extra read.
    pub(super) fn take_refresh_again(&mut self) -> bool {
        std::mem::take(&mut self.refresh_again)
    }

    fn view(&self) -> CatalogView<T> {
        CatalogView {
            status: self.status.clone(),
            items: self.items.clone(),
        }
    }

    fn forget_connection(&mut self) {
        self.in_flight = false;
        self.request = None;
        self.refresh_again = false;
        self.status = CatalogStatus::Unloaded;
    }
}

/// All catalogs for one location.
#[derive(Debug, Default)]
pub(super) struct Entry {
    pub(super) models: Slot<ModelInfo>,
    pub(super) agents: Slot<AgentInfo>,
    pub(super) commands: Slot<CommandInfo>,
    pub(super) mcp: Slot<McpServerInfo>,
    pub(super) skills: Slot<SkillSummary>,
}

/// Which per-location catalog a read fills.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum CatalogKind {
    Models,
    Agents,
    Commands,
    Mcp,
    Skills,
}

impl Entry {
    /// Invalidates one catalog kind for this location, coalescing a change
    /// that arrives while its read is in flight.
    pub(super) fn invalidate(&mut self, kind: CatalogKind) {
        match kind {
            CatalogKind::Models => self.models.invalidate(),
            CatalogKind::Agents => self.agents.invalidate(),
            CatalogKind::Commands => self.commands.invalidate(),
            CatalogKind::Mcp => self.mcp.invalidate(),
            CatalogKind::Skills => self.skills.invalidate(),
        }
    }

    fn in_flight(&self) -> bool {
        self.models.in_flight
            || self.agents.in_flight
            || self.commands.in_flight
            || self.mcp.in_flight
            || self.skills.in_flight
    }
}

/// Bounded per-location catalog cache.
///
/// Invariant: `order` holds exactly the keys of `entries`, most recently used
/// at the back. `changed` is set by every mutation that alters a published
/// view and cleared when the views are rebuilt.
#[derive(Debug, Default)]
pub(super) struct LocationCatalogs {
    entries: HashMap<String, Entry>,
    order: VecDeque<String>,
    changed: bool,
}

impl LocationCatalogs {
    /// The entry for `location`, created if absent and marked recently used.
    /// Creating one may evict the least recently used idle location.
    pub(super) fn entry(&mut self, location: &str) -> &mut Entry {
        self.changed = true;
        if self.entries.contains_key(location) {
            self.order.retain(|known| known != location);
        } else {
            self.entries.insert(location.to_owned(), Entry::default());
        }
        self.order.push_back(location.to_owned());
        while self.entries.len() > MAX_CACHED_LOCATIONS {
            // Prefer an idle victim; only when every other entry is in
            // flight evict the least recently used one anyway, so the
            // documented bound is hard rather than exceeded. An orphaned
            // read simply recreates its entry when it settles.
            let index = self
                .order
                .iter()
                .position(|known| known != location && !self.entries[known].in_flight())
                .or_else(|| self.order.iter().position(|known| known != location));
            let Some(index) = index else {
                break;
            };
            if let Some(evicted) = self.order.remove(index) {
                self.entries.remove(&evicted);
            }
        }
        self.entries
            .get_mut(location)
            .expect("the entry was inserted above")
    }

    /// The entry for `location`, if cached.
    pub(super) fn get(&self, location: &str) -> Option<&Entry> {
        self.entries.get(location)
    }

    /// Every cached location, in cache order.
    pub(super) fn cached_locations(&self) -> Vec<String> {
        self.order.iter().cloned().collect()
    }

    /// Invalidates one catalog kind for every cached location and returns
    /// those locations in cache order, so the caller can start their reads.
    pub(super) fn invalidate(&mut self, kind: CatalogKind) -> Vec<String> {
        if self.entries.is_empty() {
            return Vec::new();
        }
        for entry in self.entries.values_mut() {
            entry.invalidate(kind);
        }
        self.changed = true;
        self.order.iter().cloned().collect()
    }

    /// Treats every catalog as unread after the connection was replaced. Items
    /// stay as display hints, but nothing is `Loaded` until it is read again.
    pub(super) fn forget_connection(&mut self) {
        for entry in self.entries.values_mut() {
            entry.models.forget_connection();
            entry.agents.forget_connection();
            entry.commands.forget_connection();
            entry.mcp.forget_connection();
            entry.skills.forget_connection();
        }
        self.changed = true;
    }

    /// Settles every slot whose read died with `request`.
    pub(super) fn reap_request(&mut self, request: super::RequestId) -> bool {
        let mut reaped = false;
        for entry in self.entries.values_mut() {
            reaped |= entry.models.reap(request);
            reaped |= entry.agents.reap(request);
            reaped |= entry.commands.reap(request);
            reaped |= entry.mcp.reap(request);
            reaped |= entry.skills.reap(request);
        }
        if reaped {
            self.changed = true;
        }
        reaped
    }

    /// Rebuilds the published views when something changed.
    pub(super) fn take_views(&mut self) -> Option<Arc<[LocationCatalog]>> {
        if !self.changed {
            return None;
        }
        self.changed = false;
        let views: Vec<LocationCatalog> = self
            .order
            .iter()
            .filter_map(|location| {
                let entry = self.entries.get(location)?;
                let key = identity::LocationKey::try_new(location.clone()).ok()?;
                Some(LocationCatalog {
                    location: key,
                    models: entry.models.view(),
                    agents: entry.agents.view(),
                    commands: entry.commands.view(),
                    mcp_servers: entry.mcp.view(),
                    skills: entry.skills.view(),
                })
            })
            .collect();
        Some(Arc::from(views))
    }
}

#[cfg(test)]
mod tests {
    use super::LocationCatalogs;
    use super::MAX_CACHED_LOCATIONS;
    use crate::snapshot::CatalogStatus;

    #[test]
    fn a_failed_read_keeps_loaded_items_and_reports_failure() {
        let mut cache = LocationCatalogs::default();
        let slot = &mut cache.entry("/a").commands;
        slot.begin(super::super::requests::RequestId(1));
        slot.finish(Ok(vec![]));
        assert_eq!(slot.status, CatalogStatus::Loaded);
        slot.begin(super::super::requests::RequestId(1));
        slot.finish(Err("boom".into()));
        assert_eq!(
            slot.status,
            CatalogStatus::Failed {
                message: "boom".into()
            }
        );
    }

    #[test]
    fn eviction_spares_the_requested_and_in_flight_locations() {
        let mut cache = LocationCatalogs::default();
        cache
            .entry("/busy")
            .models
            .begin(super::super::requests::RequestId(1));
        for index in 0..MAX_CACHED_LOCATIONS + 4 {
            cache.entry(&format!("/idle/{index}"));
        }
        assert!(
            cache.get("/busy").is_some(),
            "in-flight reads are never orphaned"
        );
        assert!(
            cache.get("/idle/0").is_none(),
            "the oldest idle location goes first"
        );
        assert!(cache
            .get(&format!("/idle/{}", MAX_CACHED_LOCATIONS + 3))
            .is_some());
    }

    #[test]
    fn the_location_bound_holds_even_when_every_entry_is_in_flight() {
        let mut cache = LocationCatalogs::default();
        for index in 0..MAX_CACHED_LOCATIONS + 4 {
            let location = format!("/busy/{index}");
            cache
                .entry(&location)
                .models
                .begin(super::super::requests::RequestId(1));
        }
        assert_eq!(
            cache.entries.len(),
            MAX_CACHED_LOCATIONS,
            "the bound is hard even with no idle victim"
        );
        assert!(
            cache
                .get(&format!("/busy/{}", MAX_CACHED_LOCATIONS + 3))
                .is_some(),
            "the requested location is retained"
        );
    }

    #[test]
    fn invalidation_resets_a_settled_catalog_and_coalesces_an_in_flight_one() {
        let mut slot: super::Slot<u8> = super::Slot::default();
        slot.begin(super::super::requests::RequestId(1));
        slot.finish(Ok(vec![1]));
        assert_eq!(slot.status, CatalogStatus::Loaded);
        slot.invalidate();
        assert_eq!(
            slot.status,
            CatalogStatus::Unloaded,
            "a loaded catalog is read again"
        );
        assert_eq!(
            slot.items.as_ref(),
            &[1],
            "the last items stay as display hints"
        );

        slot.begin(super::super::requests::RequestId(2));
        slot.invalidate();
        assert!(slot.in_flight, "an in-flight read is never discarded");
        assert_eq!(slot.status, CatalogStatus::Loading);
        assert!(slot.take_refresh_again(), "one follow-up read is owed");
        assert!(!slot.take_refresh_again(), "and only one");
        slot.finish(Ok(vec![2]));
        assert_eq!(slot.status, CatalogStatus::Loaded);
    }

    #[test]
    fn invalidating_a_kind_leaves_other_catalogs_current() {
        let mut cache = LocationCatalogs::default();
        let entry = cache.entry("/a");
        entry.models.begin(super::super::requests::RequestId(1));
        entry.models.finish(Ok(Vec::new()));
        entry.agents.begin(super::super::requests::RequestId(2));
        entry.agents.finish(Ok(Vec::new()));
        assert_eq!(
            cache.invalidate(super::CatalogKind::Models),
            vec!["/a".to_owned()]
        );
        let entry = cache.get("/a").expect("location stays cached");
        assert_eq!(entry.models.status, CatalogStatus::Unloaded);
        assert_eq!(entry.agents.status, CatalogStatus::Loaded);
    }

    #[test]
    fn identical_text_with_different_separators_is_a_different_location() {
        let mut cache = LocationCatalogs::default();
        cache
            .entry("C:\\repo")
            .models
            .begin(super::super::requests::RequestId(1));
        assert!(cache.get("C:/repo").is_none(), "paths are compared exactly");
    }
}
