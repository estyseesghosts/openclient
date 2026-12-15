//! Portable navigation eligiblity for asynchronous session mutations.
//!
//! Creating or forking a session mutates the server catalog. Whether the new
//! conversation becomes visible is a separate, renderer-owned decision. This
//! module owns the portable rule: an intent carries the originating server,
//! route, connection generation and unique action identity, and navigation is
//! eligible only while all three still describe the reader's situation.
//!
//! The runtime never selects a conversation as a side effect of creation.

use identity::ConnectionEpoch;
use identity::ServerId;
use identity::SessionKey;

/// Monotonic identity of one navigation-producing action in a client.
///
/// A bounded counter is enough: the client only compares it with the latest
/// action it issued, it is never persisted or sent on the wire.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct NavigationActionId(u64);

impl NavigationActionId {
    /// Builds an identity from the client's counter.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Raw counter value, for tests and diagnostics.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Monotonic identity of the reader's effective route.
///
/// Unlike [`NavigationActionId`], this advances on every route change,
/// including ordinary navigation that issues no server mutation. A create or
/// fork completion may navigate only while the route generation it captured is
/// still current, so leaving A for B and returning to A before the result
/// arrives still supersedes the original intent.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RouteGeneration(u64);

impl RouteGeneration {
    /// The initial route generation.
    pub const INITIAL: Self = Self(0);

    /// Builds a generation from the client's counter.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Raw counter value, for tests and diagnostics.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Next generation after an effective route change.
    #[must_use]
    /// Saturates at the ceiling instead of wrapping to a generation an
    /// old intent may still carry. This is plain saturating arithmetic;
    /// [`RouteCoordinator`] refuses to advance past the ceiling (see
    /// [`RouteCoordinator::route_changed`]), so saturation here is
    /// never reached through the coordinator.
    pub const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

/// What the reader was looking at when a session mutation began.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NavigationIntent {
    /// Server that owns both the source and the new session.
    pub server: ServerId,
    /// Route/session visible when the action began; `None` for a fresh chat.
    pub route: Option<SessionKey>,
    /// Connection generation that dispatched the action.
    pub epoch: ConnectionEpoch,
    /// Route generation when the action began.
    pub route_generation: RouteGeneration,
    /// Unique identity of this action among the client's navigation actions.
    pub action: NavigationActionId,
}

/// Whether a completed mutation may change the visible conversation.
///
/// All conditions are necessary:
/// - the result belongs to the originating server;
/// - the connection generation is unchanged;
/// - the reader is still on the route that initiated the action;
/// - the effective route has not changed since the action began, even if the
///   reader returned to the same session;
/// - no newer navigation action has superseded this one.
///
/// A skipped navigation never turns a proved creation into a failure; the
/// caller reports the created session and leaves it in the catalog.
#[must_use]
pub fn navigation_eligible(
    intent: &NavigationIntent,
    result_server: ServerId,
    current_server: Option<ServerId>,
    current_session: Option<&SessionKey>,
    current_epoch: ConnectionEpoch,
    current_route_generation: RouteGeneration,
    latest_action: NavigationActionId,
) -> bool {
    result_server == intent.server
        && current_server == Some(intent.server)
        && current_epoch == intent.epoch
        && current_session == intent.route.as_ref()
        && current_route_generation == intent.route_generation
        && latest_action == intent.action
}

/// Client-owned route and action coordination.
///
/// One instance belongs to one window. It owns the effective-route generation
/// and the latest navigation action, so every navigation path and every
/// asynchronous completion consults the same portable rule.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RouteCoordinator {
    generation: RouteGeneration,
    latest_action: NavigationActionId,
    actions_issued: u64,
}

impl RouteCoordinator {
    /// Creates a coordinator at the initial route generation.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The current effective-route generation.
    #[must_use]
    pub const fn generation(&self) -> RouteGeneration {
        self.generation
    }

    /// Records an effective route change and returns the new generation.
    ///
    /// Call this for sidebar selection, inspector navigation, server changes,
    /// keyboard jumps and programmatic navigation alike.
    ///
    /// # Panics
    ///
    /// Panics at the generation ceiling instead of saturating and
    /// leaving intents captured at the ceiling eligible after further
    /// route changes. Exhaustion needs one effective route change per
    /// value in the whole `u64` range and is a programming error.
    pub fn route_changed(&mut self) -> RouteGeneration {
        let next = self
            .generation
            .get()
            .checked_add(1)
            .expect("route generation exhausted at the u64 ceiling");
        self.generation = RouteGeneration::new(next);
        self.generation
    }

    /// Captures the state a create or fork may navigate from.
    ///
    /// # Panics
    ///
    /// Panics at the action-identity ceiling instead of reissuing the
    /// ceiling identity to a later action, which would let an older
    /// completion look like the latest action. Exhaustion is
    /// practically unreachable and is a programming error.
    pub fn begin_action(
        &mut self,
        server: ServerId,
        route: Option<SessionKey>,
        epoch: ConnectionEpoch,
    ) -> NavigationIntent {
        self.actions_issued = self
            .actions_issued
            .checked_add(1)
            .expect("navigation action identity exhausted at the u64 ceiling");
        let action = NavigationActionId::new(self.actions_issued);
        self.latest_action = action;
        NavigationIntent {
            server,
            route,
            epoch,
            route_generation: self.generation,
            action,
        }
    }

    /// Whether a completed mutation may change the visible conversation.
    #[must_use]
    pub fn eligible(
        &self,
        intent: &NavigationIntent,
        result_server: ServerId,
        current_server: Option<ServerId>,
        current_session: Option<&SessionKey>,
        current_epoch: ConnectionEpoch,
    ) -> bool {
        navigation_eligible(
            intent,
            result_server,
            current_server,
            current_session,
            current_epoch,
            self.generation,
            self.latest_action,
        )
    }
}

#[cfg(test)]
mod tests {
    use identity::ConnectionEpoch;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::navigation_eligible;
    use super::NavigationActionId;
    use super::NavigationIntent;
    use super::RouteGeneration;

    const ROUTE_GENERATION: RouteGeneration = RouteGeneration::new(3);

    fn session(server: ServerId, name: &str) -> SessionKey {
        SessionKey::new(server, SessionId::try_new(name).expect("session id"))
    }

    fn intent(server: ServerId, route: Option<SessionKey>) -> NavigationIntent {
        NavigationIntent {
            server,
            route,
            epoch: ConnectionEpoch::new(4),
            route_generation: ROUTE_GENERATION,
            action: NavigationActionId::new(9),
        }
    }

    #[test]
    fn generations_saturate_instead_of_wrapping() {
        assert_eq!(
            RouteGeneration::new(u64::MAX).next(),
            RouteGeneration::new(u64::MAX)
        );
    }

    #[test]
    #[should_panic(expected = "route generation exhausted at the u64 ceiling")]
    fn route_changes_at_the_ceiling_refuse_instead_of_saturating() {
        let mut coordinator = super::RouteCoordinator {
            generation: RouteGeneration::new(u64::MAX),
            latest_action: NavigationActionId::new(0),
            actions_issued: 0,
        };
        coordinator.route_changed();
    }

    #[test]
    #[should_panic(expected = "navigation action identity exhausted at the u64 ceiling")]
    fn actions_at_the_ceiling_refuse_instead_of_reissuing() {
        let mut coordinator = super::RouteCoordinator {
            generation: RouteGeneration::INITIAL,
            latest_action: NavigationActionId::new(0),
            actions_issued: u64::MAX,
        };
        coordinator.begin_action(ServerId::new(), None, ConnectionEpoch::new(1));
    }

    #[test]
    fn an_unchanged_route_navigates_to_the_new_session() {
        let server = ServerId::new();
        let route = session(server, "ses_current");
        let intent = intent(server, Some(route.clone()));
        assert!(navigation_eligible(
            &intent,
            server,
            Some(server),
            Some(&route),
            ConnectionEpoch::new(4),
            ROUTE_GENERATION,
            NavigationActionId::new(9)
        ));
    }

    #[test]
    fn navigating_away_before_the_result_suppresses_navigation() {
        let server = ServerId::new();
        let route = session(server, "ses_current");
        let elsewhere = session(server, "ses_elsewhere");
        let intent = intent(server, Some(route));
        assert!(!navigation_eligible(
            &intent,
            server,
            Some(server),
            Some(&elsewhere),
            ConnectionEpoch::new(4),
            ROUTE_GENERATION.next(),
            NavigationActionId::new(9)
        ));
    }

    #[test]
    fn returning_to_the_same_session_still_supersedes_the_old_intent() {
        let server = ServerId::new();
        let route = session(server, "ses_current");
        let elsewhere = session(server, "ses_elsewhere");
        let intent = intent(server, Some(route.clone()));

        // A -> B -> A. The visible route and action look unchanged, but the
        // effective route changed twice, so the completion must not navigate.
        let after_leave = ROUTE_GENERATION.next();
        assert!(!navigation_eligible(
            &intent,
            server,
            Some(server),
            Some(&elsewhere),
            ConnectionEpoch::new(4),
            after_leave,
            NavigationActionId::new(9)
        ));
        let after_return = after_leave.next();
        assert!(!navigation_eligible(
            &intent,
            server,
            Some(server),
            Some(&route),
            ConnectionEpoch::new(4),
            after_return,
            NavigationActionId::new(9)
        ));
    }

    #[test]
    fn switching_servers_suppresses_navigation() {
        let server = ServerId::new();
        let other = ServerId::new();
        let intent = intent(server, None);
        assert!(!navigation_eligible(
            &intent,
            server,
            Some(other),
            None,
            ConnectionEpoch::new(4),
            ROUTE_GENERATION.next(),
            NavigationActionId::new(9)
        ));
    }

    #[test]
    fn a_replaced_connection_suppresses_navigation() {
        let server = ServerId::new();
        let intent = intent(server, None);
        assert!(!navigation_eligible(
            &intent,
            server,
            Some(server),
            None,
            ConnectionEpoch::new(5),
            ROUTE_GENERATION,
            NavigationActionId::new(9)
        ));
    }

    #[test]
    fn a_newer_action_supersedes_an_older_completion() {
        let server = ServerId::new();
        let intent = intent(server, None);
        assert!(!navigation_eligible(
            &intent,
            server,
            Some(server),
            None,
            ConnectionEpoch::new(4),
            ROUTE_GENERATION,
            NavigationActionId::new(10)
        ));
    }

    #[test]
    fn a_result_from_another_server_never_steers_this_window() {
        let server = ServerId::new();
        let foreign = ServerId::new();
        let intent = intent(server, None);
        assert!(!navigation_eligible(
            &intent,
            foreign,
            Some(server),
            None,
            ConnectionEpoch::new(4),
            ROUTE_GENERATION,
            NavigationActionId::new(9)
        ));
    }

    #[test]
    fn the_coordinator_suppresses_a_completion_after_an_a_b_a_round_trip() {
        use super::RouteCoordinator;

        let server = ServerId::new();
        let a = session(server, "ses_a");
        let b = session(server, "ses_b");
        let mut route = RouteCoordinator::new();
        let intent = route.begin_action(server, Some(a.clone()), ConnectionEpoch::new(4));

        assert!(route.eligible(
            &intent,
            server,
            Some(server),
            Some(&a),
            ConnectionEpoch::new(4)
        ));
        route.route_changed();
        assert!(!route.eligible(
            &intent,
            server,
            Some(server),
            Some(&b),
            ConnectionEpoch::new(4)
        ));
        route.route_changed();
        assert!(
            !route.eligible(
                &intent,
                server,
                Some(server),
                Some(&a),
                ConnectionEpoch::new(4)
            ),
            "returning to the same session does not revive the old intent"
        );
    }

    #[test]
    fn the_coordinator_supersedes_an_older_action() {
        use super::RouteCoordinator;

        let server = ServerId::new();
        let route = session(server, "ses_a");
        let mut coordinator = RouteCoordinator::new();
        let first = coordinator.begin_action(server, Some(route.clone()), ConnectionEpoch::new(4));
        let second = coordinator.begin_action(server, Some(route.clone()), ConnectionEpoch::new(4));
        assert!(!coordinator.eligible(
            &first,
            server,
            Some(server),
            Some(&route),
            ConnectionEpoch::new(4)
        ));
        assert!(coordinator.eligible(
            &second,
            server,
            Some(server),
            Some(&route),
            ConnectionEpoch::new(4)
        ));
    }
}
