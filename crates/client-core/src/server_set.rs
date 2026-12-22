//! Attached servers and authoritative session resolution.
//!
//! The coordinator never owns a second catalog. Attaching a server keeps one
//! clone of the runtime's [`ServerHandle`], and every resolution reads the
//! handle's latest published snapshot. Detaching a coordinator therefore never
//! stops the supervisor or the OpenCode server.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use identity::OperationTarget;
use identity::ServerId;
use identity::SessionKey;
use runtime::ConnectionStatus;
use runtime::ServerHandle;
use runtime::ServerSnapshot;
use runtime::SessionSummary;

/// Why the coordinator refused to construct an operation.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ActionBlocked {
    /// The bounded catalog cannot prove the request belongs to the displayed
    /// session. Verify it with [`crate::ClientCoordinator::verify_request_ancestry`]
    /// and prepare again; an unverified request is never answered.
    AncestryUnverified {
        /// Displayed session.
        displayed: SessionKey,
        /// Request owner whose ancestry is unproven.
        request: SessionKey,
    },
    /// No server with this identity is attached to the coordinator.
    ServerNotAttached(ServerId),
    /// The server is still connecting.
    Connecting(ServerId),
    /// The server is not ready for commands.
    Offline(ServerId),
    /// The session is not in the latest published catalog.
    UnknownSession(SessionKey),
    /// The session must reconcile before another mutation.
    NeedsReconciliation(SessionKey),
    /// The request belonged to a replaced connection.
    StaleRequest {
        /// Session named by the stale request.
        session: SessionKey,
        /// Safe explanation.
        reason: String,
    },
    /// The catalog for this session's location is not available.
    CatalogUnavailable {
        /// Intended session.
        session: SessionKey,
        /// Why the catalog cannot prove a choice.
        reason: String,
    },
    /// The chosen value is not selectable in the intended session's catalog.
    NotSelectable {
        /// Intended session.
        session: SessionKey,
        /// Safe explanation.
        reason: String,
    },
    /// A location-owned request belongs to a replaced connection or an
    /// unknown location.
    StaleLocation {
        /// Owning server.
        server: ServerId,
        /// Safe explanation.
        reason: String,
    },
    /// The request does not belong to the displayed session or its descendants.
    NotOwned {
        /// Session that would have answered.
        session: SessionKey,
        /// Safe explanation.
        reason: String,
    },
    /// The connected harness does not offer the feature this action needs
    /// (a durable inbox for a queue change, staged rewind for a revert).
    UnsupportedFeature {
        /// Intended session.
        session: SessionKey,
        /// Feature the harness does not offer.
        feature: harness_api::Feature,
    },
}

impl fmt::Display for ActionBlocked {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ServerNotAttached(server) => {
                write!(formatter, "server {server} is not attached")
            }
            Self::Connecting(server) => write!(formatter, "server {server} is still connecting"),
            Self::Offline(server) => write!(formatter, "server {server} is offline"),
            Self::AncestryUnverified { displayed, request } => write!(
                formatter,
                "session {} is not yet proven to belong to session {}",
                request.session(),
                displayed.session()
            ),
            Self::UnknownSession(session) => {
                write!(
                    formatter,
                    "session {} is not in the catalog",
                    session.session()
                )
            }
            Self::NeedsReconciliation(session) => write!(
                formatter,
                "session {} must reconcile before another action",
                session.session()
            ),
            Self::StaleRequest { session, reason } => write!(
                formatter,
                "the request for session {} belongs to a replaced connection: {reason}",
                session.session()
            ),
            Self::CatalogUnavailable { session, reason } => write!(
                formatter,
                "the catalog for session {} is unavailable: {reason}",
                session.session()
            ),
            Self::NotSelectable { session, reason } => write!(
                formatter,
                "the choice is not selectable for session {}: {reason}",
                session.session()
            ),
            Self::StaleLocation { server, reason } => {
                write!(
                    formatter,
                    "the location request for {server} is stale: {reason}"
                )
            }
            Self::NotOwned { session, reason } => write!(
                formatter,
                "the request is not owned by session {}: {reason}",
                session.session()
            ),
            Self::UnsupportedFeature { session, feature } => write!(
                formatter,
                "session {} is on a harness without the {feature:?} feature",
                session.session()
            ),
        }
    }
}

impl std::error::Error for ActionBlocked {}

/// The servers a coordinator is attached to, keyed by stable identity.
#[derive(Clone, Default)]
pub struct ServerSet {
    servers: BTreeMap<ServerId, ServerHandle>,
}

impl fmt::Debug for ServerSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerSet").finish_non_exhaustive()
    }
}

impl ServerSet {
    /// Creates an empty set.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Attaches one server handle, returning the previous handle for the same
    /// identity when a connection was replaced.
    pub fn attach(&mut self, handle: ServerHandle) -> Option<ServerHandle> {
        self.servers.insert(handle.server(), handle)
    }

    /// Detaches one server. This does not stop its supervisor.
    pub fn detach(&mut self, server: ServerId) -> Option<ServerHandle> {
        self.servers.remove(&server)
    }

    /// Drops every attached handle. This does not stop any supervisor.
    pub fn clear(&mut self) {
        self.servers.clear();
    }

    /// Whether a server is attached.
    #[must_use]
    pub fn contains(&self, server: ServerId) -> bool {
        self.servers.contains_key(&server)
    }

    /// Attached server identities in stable order.
    pub fn servers(&self) -> impl Iterator<Item = ServerId> + '_ {
        self.servers.keys().copied()
    }

    /// One attached handle.
    #[must_use]
    pub fn handle(&self, server: ServerId) -> Option<&ServerHandle> {
        self.servers.get(&server)
    }

    /// The latest snapshot for one server, without copying the catalog into
    /// coordinator-owned state.
    #[must_use]
    pub fn snapshot(&self, server: ServerId) -> Option<Arc<ServerSnapshot>> {
        self.servers
            .get(&server)
            .map(runtime::ServerHandle::snapshot)
    }

    /// The latest snapshot for every attached server.
    pub fn snapshots(&self) -> impl Iterator<Item = Arc<ServerSnapshot>> + '_ {
        self.servers.values().map(runtime::ServerHandle::snapshot)
    }

    /// One session's summary from its owning server's catalog.
    #[must_use]
    pub fn summary(&self, session: &SessionKey) -> Option<SessionSummary> {
        self.snapshot(session.server()).and_then(|snapshot| {
            snapshot
                .sessions
                .iter()
                .find(|summary| &summary.key == session)
                .cloned()
        })
    }

    /// Resolves the authoritative target for one session.
    ///
    /// The target is derived from the owning server's latest catalog and
    /// connection epoch. It is not derived from the displayed conversation, so
    /// B can be mutated while A is visible.
    ///
    /// # Errors
    ///
    /// Returns [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, or [`ActionBlocked::UnknownSession`] if the session is unknown.
    pub fn action_target(&self, session: &SessionKey) -> Result<OperationTarget, ActionBlocked> {
        let handle = self
            .handle(session.server())
            .ok_or(ActionBlocked::ServerNotAttached(session.server()))?;
        let snapshot = handle.snapshot();
        match snapshot.status {
            ConnectionStatus::Connecting => {
                return Err(ActionBlocked::Connecting(session.server()));
            }
            ConnectionStatus::Ready => {}
            _ => return Err(ActionBlocked::Offline(session.server())),
        }
        handle
            .action_target(session)
            .ok_or_else(|| ActionBlocked::UnknownSession(session.clone()))
    }

    /// Resolves the target for an action that names a place in the transcript.
    ///
    /// A history read that overlaps live events leaves the conversation marked
    /// for another read, which is normal while a turn streams. Only an action
    /// whose meaning depends on the transcript, such as a rewind, waits for it.
    /// Prompts, interrupts, replies and settings use [`Self::action_target`].
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown.
    pub fn reconciled_action_target(
        &self,
        session: &SessionKey,
    ) -> Result<OperationTarget, ActionBlocked> {
        let target = self.action_target(session)?;
        let snapshot = self
            .snapshot(session.server())
            .ok_or(ActionBlocked::ServerNotAttached(session.server()))?;
        if snapshot
            .active
            .as_ref()
            .is_some_and(|active| &active.key == session && active.requires_reconciliation)
        {
            return Err(ActionBlocked::NeedsReconciliation(session.clone()));
        }
        Ok(target)
    }
}

#[cfg(test)]
mod tests {
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::ActionBlocked;
    use super::ServerSet;

    fn session(server: ServerId, name: &str) -> SessionKey {
        SessionKey::new(server, SessionId::try_new(name).expect("session id"))
    }

    #[test]
    fn an_unattached_server_is_named_explicitly() {
        let set = ServerSet::new();
        let server = ServerId::new();
        assert_eq!(
            set.action_target(&session(server, "ses_a")),
            Err(ActionBlocked::ServerNotAttached(server))
        );
    }

    #[test]
    fn an_empty_set_has_no_snapshots_or_handles() {
        let set = ServerSet::new();
        assert_eq!(set.servers().count(), 0);
        assert_eq!(set.snapshots().count(), 0);
    }
}
