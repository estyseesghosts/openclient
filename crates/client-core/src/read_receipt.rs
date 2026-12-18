//! Portable eligibility and dispatch for read receipts.
//!
//! A candidate comes from a displayed conversation's own idle transition. An
//! already-viewed or never-idle session cannot produce a receipt, and a
//! receipt is prepared against one captured connection generation. It is never
//! retried and never marks a newer transition as read.

use identity::OperationTarget;
use identity::SessionKey;
use runtime::MarkViewedOutcome;
use runtime::ServerHandle;

use crate::ActionBlocked;
use crate::OperationId;
use crate::OperationKind;
use crate::OperationOutcome;
use std::fmt;

/// The idle transition a reader actually presented.
#[derive(Clone, Debug, PartialEq)]
pub struct ViewCandidate {
    /// Owning session, from the published catalog.
    pub session: SessionKey,
    /// The server-reported idle transition, when it has one.
    pub idle_ms: Option<f64>,
    /// Whether the server already recorded a view.
    pub viewed: bool,
}

/// Why no receipt may be prepared.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ViewBlocked {
    /// The session action could not be captured against a current connection.
    Action(ActionBlocked),
    /// The session has no authoritative idle transition to name.
    NoIdleTransition(SessionKey),
    /// The transition was already viewed by an eligible reader.
    AlreadyViewed(SessionKey),
}

/// Resolves the exact idle value a receipt is allowed to name.
///
/// Only a finite, non-negative idle transition is authoritative. A
/// missing, negative or non-finite value is refused as no transition:
/// a receipt must never name a transition the server did not report.
///
/// # Errors
///
/// Returns [`ViewBlocked::AlreadyViewed`] if the session was already viewed, or [`ViewBlocked::NoIdleTransition`] if the idle transition is missing, negative, or not finite.
pub fn view_eligibility(candidate: &ViewCandidate) -> Result<f64, ViewBlocked> {
    if candidate.viewed {
        return Err(ViewBlocked::AlreadyViewed(candidate.session.clone()));
    }
    candidate
        .idle_ms
        .filter(|idle| idle.is_finite() && *idle >= 0.0)
        .ok_or_else(|| ViewBlocked::NoIdleTransition(candidate.session.clone()))
}

/// One read receipt captured against the owning session and server.
#[must_use]
pub struct PreparedMarkView {
    operation: OperationId,
    session: SessionKey,
    target: OperationTarget,
    idle: f64,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedMarkView {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedMarkView").finish_non_exhaustive()
    }
}

impl PreparedMarkView {
    pub(crate) fn new(
        operation: OperationId,
        session: SessionKey,
        target: OperationTarget,
        idle: f64,
        handle: ServerHandle,
    ) -> Self {
        Self {
            operation,
            session,
            target,
            idle,
            handle,
        }
    }

    /// Dispatches once. A stale connection or a newer idle transition settles
    /// as stale; the receipt is never replayed.
    pub async fn dispatch(self) -> OperationOutcome<MarkViewedOutcome> {
        let result = self.handle.mark_viewed(self.target, self.idle).await;
        OperationOutcome::new(
            self.operation,
            OperationKind::MarkViewed,
            Some(self.session),
            result,
        )
    }
}

#[cfg(test)]
mod tests {
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::*;

    fn session() -> SessionKey {
        SessionKey::new(
            ServerId::new(),
            SessionId::try_new("ses_view").expect("session id"),
        )
    }

    #[test]
    fn an_observed_idle_transition_is_eligible_once() {
        let candidate = ViewCandidate {
            session: session(),
            idle_ms: Some(1234.0),
            viewed: false,
        };
        assert_eq!(view_eligibility(&candidate), Ok(1234.0));
    }

    #[test]
    fn an_already_viewed_or_never_idle_session_is_refused() {
        let viewed = ViewCandidate {
            session: session(),
            idle_ms: Some(1234.0),
            viewed: true,
        };
        assert_eq!(
            view_eligibility(&viewed),
            Err(ViewBlocked::AlreadyViewed(viewed.session))
        );
        let never_idle = ViewCandidate {
            session: session(),
            idle_ms: None,
            viewed: false,
        };
        assert_eq!(
            view_eligibility(&never_idle),
            Err(ViewBlocked::NoIdleTransition(never_idle.session))
        );
    }

    #[test]
    fn a_non_finite_or_negative_idle_transition_is_refused() {
        for idle in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -1.0] {
            let candidate = ViewCandidate {
                session: session(),
                idle_ms: Some(idle),
                viewed: false,
            };
            assert_eq!(
                view_eligibility(&candidate),
                Err(ViewBlocked::NoIdleTransition(candidate.session.clone())),
                "{idle}"
            );
        }
        let zero = ViewCandidate {
            session: session(),
            idle_ms: Some(0.0),
            viewed: false,
        };
        assert_eq!(view_eligibility(&zero), Ok(0.0));
    }
}
