//! Applies current server snapshots to the portable session overview.
//!
//! The overview is a derived projection: it never holds a mutable catalog and
//! never becomes authoritative. Each refresh reads the latest published
//! snapshots and records only the platform-owned locality fact.

use std::collections::BTreeMap;
use std::sync::Arc;

use identity::ServerId;
use identity::SessionKey;
use runtime::ServerSnapshot;

use crate::overview::OverviewFilter;
use crate::overview::OverviewInput;
use crate::overview::OverviewProject;
use crate::overview::OverviewSession;
use crate::overview::ServerLocality;
use crate::overview::SessionOverview;

/// One portable overview plus the locality classification for each server.
#[derive(Debug, Default)]
pub struct OverviewCoordinator {
    overview: SessionOverview,
    localities: BTreeMap<ServerId, ServerLocality>,
}

impl OverviewCoordinator {
    pub(crate) fn invalidate_server(&mut self, server: ServerId) {
        self.overview.invalidate_server(server);
    }

    pub(crate) fn forget_locality(&mut self, server: ServerId) {
        self.localities.remove(&server);
    }

    /// Creates an empty overview.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records whether one server is local or remote.
    pub fn set_locality(&mut self, server: ServerId, locality: ServerLocality) {
        self.localities.insert(server, locality);
    }

    /// Rebuilds the overview from the latest snapshots.
    ///
    /// Returns whether the published overview changed.
    pub fn refresh(&mut self, snapshots: &[Arc<ServerSnapshot>]) -> bool {
        let inputs: Vec<OverviewInput<'_>> = snapshots
            .iter()
            .map(|snapshot| OverviewInput {
                snapshot: snapshot.as_ref(),
                locality: self
                    .localities
                    .get(&snapshot.server)
                    .copied()
                    .unwrap_or(ServerLocality::Unknown),
            })
            .collect();
        self.overview.refresh(&inputs)
    }

    /// The current derived overview.
    #[must_use]
    pub const fn overview(&self) -> &SessionOverview {
        &self.overview
    }

    /// Revision of the derived overview.
    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.overview.revision()
    }

    /// Projects in stable overview order.
    pub fn projects(&self) -> impl Iterator<Item = &OverviewProject> + '_ {
        self.overview.projects()
    }

    /// Sessions in stable overview order.
    pub fn sessions(&self) -> impl Iterator<Item = &OverviewSession> + '_ {
        self.overview.sessions()
    }

    /// One derived session record.
    #[must_use]
    pub fn session(&self, key: &SessionKey) -> Option<&OverviewSession> {
        self.overview.session(key)
    }

    /// Sessions matching one filter.
    pub fn filtered(&self, filter: OverviewFilter) -> impl Iterator<Item = &OverviewSession> + '_ {
        self.overview.filtered(filter)
    }
}
