//! Portable settlement rules for asynchronous actions captured against a
//! session.
//!
//! A completion always belongs to the operation that started it. Two questions
//! are portable and must not be re-implemented inside GPUI callbacks:
//!
//! - May the result change the composer/selection the reader is looking at?
//! - Which session's in-flight marker does the result retire?
//!
//! Renderers still decide focus, colour and where a notice is painted.

use std::collections::BTreeSet;

use identity::SessionKey;

/// Relationship between an action's originating session and the visible one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ActionScope {
    /// The captured session is still the visible conversation.
    Current,
    /// The reader is now in another conversation.
    OtherSession,
    /// The action was not scoped to a session, or no conversation is open.
    NoSession,
}

/// Compares the captured owner with the currently visible session.
#[must_use]
pub fn action_scope(origin: Option<&SessionKey>, current: Option<&SessionKey>) -> ActionScope {
    match (origin, current) {
        (Some(origin), Some(current)) if origin == current => ActionScope::Current,
        (Some(_), Some(_)) => ActionScope::OtherSession,
        (Some(_), None) => ActionScope::OtherSession,
        (None, _) => ActionScope::NoSession,
    }
}

/// What a settled background-tools request may still touch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BackgroundSettlement {
    /// The settled request owned an entry in the in-flight collection.
    pub clear_in_flight: bool,
    /// The notice belongs to the session the reader still has open.
    pub show_notice: bool,
}

/// Retires one background operation without forgetting another session's.
///
/// The in-flight collection is keyed by the qualified session because the
/// background-tools operation has no server-assigned request id. Independent
/// operations on A and B therefore settle independently and out of order.
#[must_use]
pub fn background_settlement(
    in_flight: &BTreeSet<SessionKey>,
    settled: &SessionKey,
    current: Option<&SessionKey>,
) -> BackgroundSettlement {
    BackgroundSettlement {
        clear_in_flight: in_flight.contains(settled),
        show_notice: current == Some(settled),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::action_scope;
    use super::background_settlement;
    use super::ActionScope;

    fn session(name: &str) -> SessionKey {
        SessionKey::new(
            ServerId::new(),
            SessionId::try_new(name).expect("session id"),
        )
    }

    #[test]
    fn a_completion_for_the_visible_session_is_current() {
        let key = session("ses_a");
        assert_eq!(action_scope(Some(&key), Some(&key)), ActionScope::Current);
    }

    #[test]
    fn a_completion_for_a_route_the_reader_left_is_not_current() {
        let origin = session("ses_a");
        let visible = session("ses_b");
        assert_eq!(
            action_scope(Some(&origin), Some(&visible)),
            ActionScope::OtherSession
        );
        assert_eq!(action_scope(Some(&origin), None), ActionScope::OtherSession);
    }

    #[test]
    fn independent_background_requests_settle_out_of_order() {
        let a = session("ses_a");
        let b = session("ses_b");
        let mut in_flight = BTreeSet::new();
        in_flight.insert(a.clone());
        in_flight.insert(b.clone());

        // B finishes first while A is visible: B's entry retires, A's stays.
        let settlement = background_settlement(&in_flight, &b, Some(&a));
        assert!(settlement.clear_in_flight);
        assert!(!settlement.show_notice);
        in_flight.remove(&b);
        assert!(in_flight.contains(&a), "A must remain tracked");

        // A finishes later and produces the notice.
        let settlement = background_settlement(&in_flight, &a, Some(&a));
        assert!(settlement.clear_in_flight);
        assert!(settlement.show_notice);
        in_flight.remove(&a);
        assert!(in_flight.is_empty(), "both entries are retired");
    }

    #[test]
    fn a_duplicate_completion_cannot_retire_another_sessions_marker() {
        let a = session("ses_a");
        let b = session("ses_b");
        let mut in_flight = BTreeSet::new();
        in_flight.insert(b.clone());

        let settlement = background_settlement(&in_flight, &a, Some(&a));
        assert!(!settlement.clear_in_flight);
        assert!(
            in_flight.contains(&b),
            "an unknown/duplicate completion must not clear B"
        );
    }
}
