//! Portable session selection.
//!
//! A selection is renderer state, but it must always name the exact server and
//! session it came from. The runtime's `ServerRegistry` deliberately has no
//! "selected server": two applications may show different servers at once, and
//! changing the visible conversation never changes connection ownership.

use identity::OperationTarget;
use identity::ServerId;
use identity::SessionKey;
use runtime::ConnectionStatus;
use runtime::ServerSnapshot;

/// Why a session action cannot be captured right now.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ActionBlocker {
    /// The server connection is not ready.
    Offline,
    /// A connection attempt is still in progress.
    Connecting,
    /// No conversation is open.
    NoSession,
    /// The conversation must reconcile before another mutation.
    NeedsReconciliation,
}

/// Captures the current conversation's operation target, or a typed blocker.
///
/// This is the portable "is the session ready?" decision. Renderers map the
/// blocker to a notice or disabled command; they do not re-derive readiness
/// from status strings or a spinner.
///
/// # Errors
///
/// Returns [`ActionBlocker::Connecting`] while the server is connecting or has no snapshot, [`ActionBlocker::Offline`] when it is not ready, [`ActionBlocker::NoSession`] when no session is active, or [`ActionBlocker::NeedsReconciliation`] when the session must be reconciled first.
pub fn ready_action_target(
    snapshot: Option<&ServerSnapshot>,
) -> Result<OperationTarget, ActionBlocker> {
    let Some(snapshot) = snapshot else {
        return Err(ActionBlocker::Connecting);
    };
    if snapshot.status == ConnectionStatus::Connecting {
        return Err(ActionBlocker::Connecting);
    }
    if snapshot.status != ConnectionStatus::Ready {
        return Err(ActionBlocker::Offline);
    }
    let Some(active) = snapshot.active.as_ref() else {
        return Err(ActionBlocker::NoSession);
    };
    if active.requires_reconciliation {
        return Err(ActionBlocker::NeedsReconciliation);
    }
    Ok(active.target.clone())
}

/// One qualified conversation selection.
///
/// Construction rejects a session key that belongs to another server, so an
/// invalid pair cannot exist in application state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SessionSelection {
    server: ServerId,
    session: SessionKey,
}

impl SessionSelection {
    /// Builds a selection only when the session belongs to that server.
    #[must_use]
    pub fn new(server: ServerId, session: SessionKey) -> Option<Self> {
        (session.server() == server).then_some(Self { server, session })
    }

    /// Owning server.
    #[must_use]
    pub const fn server(&self) -> ServerId {
        self.server
    }

    /// Exact qualified session.
    #[must_use]
    pub const fn session(&self) -> &SessionKey {
        &self.session
    }

    /// Whether this selection still names the same revision of server state.
    #[must_use]
    pub fn is_current(&self, server: ServerId, session: Option<&SessionKey>) -> bool {
        self.server == server && session == Some(&self.session)
    }
}

/// Whether a selection can be shown from one server snapshot.
///
/// Presence is not enough: the snapshot must belong to the selected server and
/// still list the exact session. Archived sessions remain listed by the server,
/// so callers decide separately whether they are navigable.
#[must_use]
pub fn selection_is_visible(
    selection: &SessionSelection,
    snapshot: Option<&ServerSnapshot>,
) -> bool {
    snapshot.is_some_and(|snapshot| {
        snapshot.server == selection.server
            && snapshot
                .sessions
                .iter()
                .any(|summary| &summary.key == selection.session())
    })
}

#[cfg(test)]
mod tests {
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::selection_is_visible;
    use super::SessionSelection;

    fn session(server: ServerId, name: &str) -> SessionKey {
        SessionKey::new(server, SessionId::try_new(name).expect("session id"))
    }

    #[test]
    fn a_selection_carries_both_identities() {
        let server = ServerId::new();
        let key = session(server, "ses_shared");
        let selection = SessionSelection::new(server, key.clone()).expect("same server");
        assert_eq!(selection.server(), server);
        assert_eq!(selection.session(), &key);
        assert!(selection.is_current(server, Some(&key)));
    }

    #[test]
    fn a_foreign_session_cannot_be_selected_for_this_server() {
        let server = ServerId::new();
        let foreign = session(ServerId::new(), "ses_shared");
        assert!(SessionSelection::new(server, foreign).is_none());
    }

    #[test]
    fn switching_route_or_server_makes_the_old_selection_not_current() {
        let server = ServerId::new();
        let key = session(server, "ses_a");
        let selection = SessionSelection::new(server, key).expect("selection");
        assert!(!selection.is_current(server, Some(&session(server, "ses_b"))));
        assert!(!selection.is_current(ServerId::new(), None));
    }

    #[test]
    fn visibility_requires_a_matching_published_snapshot() {
        // Building a full snapshot is covered by runtime tests; here the
        // absence of data must fail closed rather than inventing a selection.
        let server = ServerId::new();
        let selection = SessionSelection::new(server, session(server, "ses_a")).expect("selection");
        assert!(!selection_is_visible(&selection, None));
    }
}
