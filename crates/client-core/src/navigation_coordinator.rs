//! Selected route, route generation and stale-navigation policy.
//!
//! Selecting a conversation is application state, not connection ownership:
//! changing the visible session never opens, replaces or stops a server. A
//! comparison with [`RouteGeneration`] additionally makes A → B → A invalidate
//! an older navigation intent even though the visible keys look unchanged.

use identity::ConnectionEpoch;
use identity::ServerId;
use identity::SessionKey;

use crate::navigation::NavigationIntent;
use crate::navigation::RouteCoordinator;
use crate::navigation::RouteGeneration;
use crate::selection::SessionSelection;

/// The one selected route and its navigation generations.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct NavigationCoordinator {
    route: RouteCoordinator,
    server: Option<ServerId>,
    selection: Option<SessionSelection>,
}

impl NavigationCoordinator {
    /// Creates an empty coordinator at the initial route generation.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The selected server, if one is selected.
    #[must_use]
    pub const fn server(&self) -> Option<ServerId> {
        self.server
    }

    /// The selected session, if one is selected.
    #[must_use]
    pub fn session(&self) -> Option<&SessionKey> {
        self.selection.as_ref().map(SessionSelection::session)
    }

    /// The exact qualified selection.
    #[must_use]
    pub const fn selection(&self) -> Option<&SessionSelection> {
        self.selection.as_ref()
    }

    /// The current effective-route generation.
    #[must_use]
    pub const fn generation(&self) -> RouteGeneration {
        self.route.generation()
    }

    /// Selects one conversation and invalidates older navigation intents.
    pub fn select(&mut self, selection: SessionSelection) -> RouteGeneration {
        self.server = Some(selection.server());
        self.selection = Some(selection);
        self.route.route_changed()
    }

    /// Selects a server without a conversation.
    ///
    /// Selecting the already-selected server keeps the current route; selecting
    /// a different server clears the conversation and advances the generation.
    pub fn select_server(&mut self, server: ServerId) -> RouteGeneration {
        if self.server == Some(server) {
            return self.route.generation();
        }
        self.server = Some(server);
        self.selection = None;
        self.route.route_changed()
    }

    /// Clears the selected server and conversation.
    pub fn clear(&mut self) -> RouteGeneration {
        if self.server.is_none() && self.selection.is_none() {
            return self.route.generation();
        }
        self.server = None;
        self.selection = None;
        self.route.route_changed()
    }

    /// Records an effective route change without changing the selection.
    pub fn route_changed(&mut self) -> RouteGeneration {
        self.route.route_changed()
    }

    /// Captures the state a create or fork may navigate from.
    ///
    /// A route belonging to another server can never become eligible for
    /// this server's action, so it is captured as no route rather than
    /// encoding an impossible intent.
    pub fn begin_action(
        &mut self,
        server: ServerId,
        route: Option<SessionKey>,
        epoch: ConnectionEpoch,
    ) -> NavigationIntent {
        let route = route.filter(|route| route.server() == server);
        self.route.begin_action(server, route, epoch)
    }

    /// Whether a completed mutation may change the visible conversation.
    #[must_use]
    pub fn eligible(
        &self,
        intent: &NavigationIntent,
        result_server: ServerId,
        current_epoch: ConnectionEpoch,
    ) -> bool {
        self.route.eligible(
            intent,
            result_server,
            self.server,
            self.session(),
            current_epoch,
        )
    }
}

#[cfg(test)]
mod tests {
    use identity::ConnectionEpoch;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::NavigationCoordinator;
    use crate::selection::SessionSelection;

    fn session(server: ServerId, name: &str) -> SessionKey {
        SessionKey::new(server, SessionId::try_new(name).expect("session id"))
    }

    fn selection(server: ServerId, name: &str) -> SessionSelection {
        SessionSelection::new(server, session(server, name)).expect("same server")
    }

    #[test]
    fn selecting_a_conversation_advances_the_generation() {
        let server = ServerId::new();
        let mut navigation = NavigationCoordinator::new();
        let before = navigation.generation();
        let after = navigation.select(selection(server, "ses_a"));
        assert!(after > before);
        assert_eq!(navigation.server(), Some(server));
        assert_eq!(
            navigation.session(),
            Some(&session(server, "ses_a")),
            "selected session"
        );
    }

    #[test]
    fn a_navigation_intent_is_invalid_after_returning_to_the_same_route() {
        let server = ServerId::new();
        let a = selection(server, "ses_a");
        let b = selection(server, "ses_b");
        let mut navigation = NavigationCoordinator::new();
        navigation.select(a.clone());
        let intent =
            navigation.begin_action(server, Some(a.session().clone()), ConnectionEpoch::new(1));
        navigation.select(b);
        navigation.select(a.clone());
        assert!(
            !navigation.eligible(&intent, server, ConnectionEpoch::new(1)),
            "A -> B -> A must not let the old completion navigate"
        );
    }

    #[test]
    fn an_action_for_another_server_captures_no_foreign_route() {
        let first = ServerId::new();
        let second = ServerId::new();
        let mut navigation = NavigationCoordinator::new();
        let foreign = session(first, "ses_a");
        let intent = navigation.begin_action(second, Some(foreign), ConnectionEpoch::new(1));
        assert_eq!(intent.server, second);
        assert_eq!(
            intent.route, None,
            "a foreign route is permanently ineligible"
        );

        let own = session(second, "ses_b");
        let intent = navigation.begin_action(second, Some(own.clone()), ConnectionEpoch::new(1));
        assert_eq!(intent.route, Some(own));
    }

    #[test]
    fn selecting_another_server_clears_the_conversation() {
        let first = ServerId::new();
        let second = ServerId::new();
        let mut navigation = NavigationCoordinator::new();
        navigation.select(selection(first, "ses_a"));
        navigation.select_server(second);
        assert_eq!(navigation.server(), Some(second));
        assert_eq!(navigation.session(), None);
    }
}
