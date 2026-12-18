//! Bounded, authoritative verification of child-session ancestry.
//!
//! The session catalog is bounded, so a subagent's parent may be absent from
//! it. [`AncestryVerifier`] closes that gap by reading missing parent links
//! from the server, one session at a time, and caching only what the server
//! said. It never infers ancestry from locations, titles or project paths, and
//! a request it cannot prove is reported as [`AncestryVerdict::Unresolved`],
//! never as owned.
//!
//! Lookups are bounded in depth, deduplicated while in flight, individually
//! timed out and capped in number. Evidence is tagged with the connection it
//! was read on and is ignored after the connection is replaced. Dropping a
//! `verify` future cancels only that caller's wait.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use identity::ConnectionEpoch;
use identity::SessionId;
use identity::SessionKey;
use tokio::sync::OnceCell;
use tokio::sync::Semaphore;

use crate::commands::ParentLookup;
use crate::supervisor::ServerHandle;

/// Limits for one verifier.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VerifierLimits {
    /// Most parent links followed for one request.
    pub max_depth: usize,
    /// Deadline for one parent read.
    pub read_timeout: Duration,
    /// Most parent reads outstanding at once across all callers. A lookup
    /// that cannot start immediately is reported unresolved, not queued.
    pub max_outstanding: usize,
}

impl Default for VerifierLimits {
    fn default() -> Self {
        Self {
            max_depth: 16,
            read_timeout: Duration::from_secs(5),
            max_outstanding: 8,
        }
    }
}

/// Why a request was proven not to belong to the displayed session.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum UnrelatedReason {
    /// The request names a session on another server.
    ForeignServer,
    /// The chain reached a root session without meeting the displayed one.
    ReachedRoot,
    /// The server reported that a session in the chain does not exist.
    MissingSession(SessionId),
}

/// Why ancestry could not be established either way.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum UnresolvedReason {
    /// The chain is deeper than [`VerifierLimits::max_depth`].
    DepthLimit,
    /// The chain revisits this session.
    Cycle(SessionId),
    /// A parent read exceeded [`VerifierLimits::read_timeout`].
    Timeout(SessionId),
    /// A parent read failed.
    ReadFailed {
        /// Session whose parent could not be read.
        session: SessionId,
        /// Safe diagnostic text.
        reason: String,
    },
    /// Too many parent reads were already outstanding.
    Saturated,
    /// The server is offline.
    Offline,
    /// The connection was replaced during verification.
    Replaced,
    /// The supervisor stopped.
    SupervisorStopped,
}

/// Outcome of verifying one request against a displayed session.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AncestryVerdict {
    /// The request belongs to the displayed session (`depth` 0) or to a
    /// descendant `depth` parent links below it.
    Verified {
        /// Parent links between the request and the displayed session.
        depth: usize,
    },
    /// The request provably does not belong to the displayed session.
    Unrelated(UnrelatedReason),
    /// Not proven either way; the request must not be treated as owned.
    Unresolved(UnresolvedReason),
}

impl AncestryVerdict {
    /// Whether the displayed session may show and answer the request.
    #[must_use]
    pub const fn is_owned(&self) -> bool {
        matches!(self, Self::Verified { .. })
    }
}

/// Server-proven parent evidence for one session.
#[derive(Clone, Debug, Eq, PartialEq)]
enum Link {
    Parent(Option<SessionId>),
    Missing,
}

#[derive(Clone, Debug)]
enum Lookup {
    Proven { epoch: ConnectionEpoch, link: Link },
    Unresolved(UnresolvedReason),
}

#[derive(Default)]
struct State {
    evidence: HashMap<SessionKey, (ConnectionEpoch, Link)>,
    in_flight: HashMap<SessionKey, Arc<OnceCell<Lookup>>>,
}

/// Verifies child-session ownership for one server.
///
/// Cloning shares the cache, in-flight lookups and read cap.
#[derive(Clone)]
pub struct AncestryVerifier {
    handle: ServerHandle,
    limits: VerifierLimits,
    state: Arc<Mutex<State>>,
    permits: Arc<Semaphore>,
}

impl std::fmt::Debug for AncestryVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AncestryVerifier")
            .field("handle", &self.handle)
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

fn remove_if_named(state: &mut State, session: &SessionKey, cell: &Arc<OnceCell<Lookup>>) {
    if state
        .in_flight
        .get(session)
        .is_some_and(|naming| Arc::ptr_eq(naming, cell))
    {
        state.in_flight.remove(session);
    }
}

/// Caches proven evidence only while the map still names this read's cell.
///
/// Returns false and caches nothing when an invalidation removed the cell
/// while the read was in flight, so a later lookup re-reads instead of
/// reusing evidence the caller was told was forgotten.
fn insert_proven(
    state: &mut State,
    session: &SessionKey,
    cell: &Arc<OnceCell<Lookup>>,
    epoch: ConnectionEpoch,
    link: Link,
) -> bool {
    let current = state
        .in_flight
        .get(session)
        .is_some_and(|naming| Arc::ptr_eq(naming, cell));
    if !current {
        return false;
    }
    state.in_flight.remove(session);
    state.evidence.insert(session.clone(), (epoch, link));
    true
}

impl AncestryVerifier {
    /// Creates a verifier over one server's supervisor.
    #[must_use]
    pub fn new(handle: ServerHandle, limits: VerifierLimits) -> Self {
        Self {
            handle,
            permits: Arc::new(Semaphore::new(limits.max_outstanding)),
            limits,
            state: Arc::new(Mutex::new(State::default())),
        }
    }

    /// Forgets evidence about one session, for example after it moved or
    /// was deleted. In-flight reads for it are not reused afterwards.
    pub fn invalidate(&self, session: &SessionKey) {
        let mut state = self.lock();
        state.evidence.remove(session);
        state.in_flight.remove(session);
    }

    /// Forgets all evidence, for example after a host was unpaired.
    pub fn clear(&self) {
        let mut state = self.lock();
        state.evidence.clear();
        state.in_flight.clear();
    }

    /// Verifies whether `request` is `displayed` or one of its descendants.
    ///
    /// Catalog parents are used first; only links the catalog lacks are read
    /// from the server. Each call reads the current connection epoch, so
    /// evidence from a replaced connection is never used.
    pub async fn verify(&self, displayed: &SessionKey, request: &SessionKey) -> AncestryVerdict {
        if displayed.server() != request.server() || request.server() != self.server() {
            return AncestryVerdict::Unrelated(UnrelatedReason::ForeignServer);
        }
        if displayed == request {
            return AncestryVerdict::Verified { depth: 0 };
        }
        let snapshot = self.handle.snapshot();
        let epoch = snapshot.epoch;
        let catalog: HashMap<&SessionId, Option<&SessionId>> = snapshot
            .sessions
            .iter()
            .map(|summary| (summary.key.session(), summary.parent.as_ref()))
            .collect();
        let mut visited = BTreeSet::new();
        let mut current = request.clone();
        for depth in 1..=self.limits.max_depth {
            if !visited.insert(current.session().clone()) {
                return AncestryVerdict::Unresolved(UnresolvedReason::Cycle(
                    current.session().clone(),
                ));
            }
            let link = match catalog.get(current.session()) {
                Some(parent) => Link::Parent(parent.cloned()),
                None => match self.link(&current, epoch).await {
                    Ok(link) => link,
                    Err(reason) => return AncestryVerdict::Unresolved(reason),
                },
            };
            let parent = match link {
                Link::Missing => {
                    return AncestryVerdict::Unrelated(UnrelatedReason::MissingSession(
                        current.session().clone(),
                    ));
                }
                Link::Parent(None) => {
                    return AncestryVerdict::Unrelated(UnrelatedReason::ReachedRoot);
                }
                Link::Parent(Some(parent)) => SessionKey::new(displayed.server(), parent),
            };
            if &parent == displayed {
                return AncestryVerdict::Verified { depth };
            }
            current = parent;
        }
        AncestryVerdict::Unresolved(UnresolvedReason::DepthLimit)
    }

    fn server(&self) -> identity::ServerId {
        self.handle.server()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        // Poison recovery is a documented exception to the style guide's
        // no-reach-inside rule; see adr/0006-ancestry-poison-recovery.md. A
        // poisoned lock only means another caller panicked mid-update; the
        // maps stay structurally valid, evidence is re-checked by epoch on
        // every use, and insertion after an invalidation is generation-gated
        // in `insert_proven`.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Returns cached evidence for this epoch or reads it once, shared with
    /// concurrent callers asking about the same session.
    async fn link(
        &self,
        session: &SessionKey,
        epoch: ConnectionEpoch,
    ) -> Result<Link, UnresolvedReason> {
        let cell = {
            let mut state = self.lock();
            match state.evidence.get(session) {
                Some((proven, link)) if *proven == epoch => return Ok(link.clone()),
                Some(_) => {
                    state.evidence.remove(session);
                    state.in_flight.remove(session);
                }
                None => {}
            }
            state.in_flight.entry(session.clone()).or_default().clone()
        };
        let lookup = cell
            .get_or_init(|| self.read(session.clone()))
            .await
            .clone();
        let mut state = self.lock();
        match lookup {
            Lookup::Proven {
                epoch: proven,
                link,
            } if proven == epoch => {
                // An invalidate()/clear() during the read removed this cell
                // from the map, so its evidence must not be cached again:
                // the caller was told that evidence was forgotten.
                insert_proven(&mut state, session, &cell, proven, link.clone());
                Ok(link)
            }
            Lookup::Proven { .. } => {
                remove_if_named(&mut state, session, &cell);
                Err(UnresolvedReason::Replaced)
            }
            Lookup::Unresolved(reason) => {
                remove_if_named(&mut state, session, &cell);
                Err(reason)
            }
        }
    }

    async fn read(&self, session: SessionKey) -> Lookup {
        let Ok(_permit) = self.permits.try_acquire() else {
            return Lookup::Unresolved(UnresolvedReason::Saturated);
        };
        let read = self.handle.session_parent(session.clone());
        match tokio::time::timeout(self.limits.read_timeout, read).await {
            Err(_) => Lookup::Unresolved(UnresolvedReason::Timeout(session.session().clone())),
            Ok(Err(_)) => Lookup::Unresolved(UnresolvedReason::SupervisorStopped),
            Ok(Ok(answer)) => match answer {
                ParentLookup::Found { epoch, parent } => Lookup::Proven {
                    epoch,
                    link: Link::Parent(parent),
                },
                ParentLookup::Missing { epoch } => Lookup::Proven {
                    epoch,
                    link: Link::Missing,
                },
                ParentLookup::ForeignServer | ParentLookup::Replaced => {
                    Lookup::Unresolved(UnresolvedReason::Replaced)
                }
                ParentLookup::Offline => Lookup::Unresolved(UnresolvedReason::Offline),
                ParentLookup::Failed { reason } => {
                    Lookup::Unresolved(UnresolvedReason::ReadFailed {
                        session: session.session().clone(),
                        reason,
                    })
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{insert_proven, Link, Lookup, State};
    use identity::ConnectionEpoch;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;
    use std::sync::Arc;
    use tokio::sync::OnceCell;

    fn key() -> SessionKey {
        SessionKey::new(
            ServerId::new(),
            SessionId::try_new("ses_child").expect("session id"),
        )
    }

    #[test]
    fn evidence_landing_after_invalidation_is_not_cached() {
        let session = key();
        let cell: Arc<OnceCell<Lookup>> = Arc::new(OnceCell::new());
        let mut state = State {
            evidence: std::collections::HashMap::new(),
            in_flight: std::collections::HashMap::from([(session.clone(), cell.clone())]),
        };
        // Simulate invalidate() while the read is gated in flight.
        state.in_flight.remove(&session);
        state.evidence.remove(&session);
        assert!(!insert_proven(
            &mut state,
            &session,
            &cell,
            ConnectionEpoch::INITIAL,
            Link::Parent(None),
        ));
        assert!(
            state.evidence.is_empty(),
            "invalidated evidence must not resurrect into the cache"
        );
    }

    #[test]
    fn evidence_is_cached_while_the_cell_is_still_named() {
        let session = key();
        let cell: Arc<OnceCell<Lookup>> = Arc::new(OnceCell::new());
        let mut state = State {
            evidence: std::collections::HashMap::new(),
            in_flight: std::collections::HashMap::from([(session.clone(), cell.clone())]),
        };
        assert!(insert_proven(
            &mut state,
            &session,
            &cell,
            ConnectionEpoch::INITIAL,
            Link::Parent(None),
        ));
        assert!(state.evidence.contains_key(&session));
        assert!(state.in_flight.is_empty());
    }
}
