//! A bounded set of session subscriptions a client keeps open on purpose.
//!
//! A terminal client that switches between many recent sessions, or dives
//! into a subagent and back, should not wait for a first-page read each time.
//! [`HotSessions`] holds one supervisor subscription per hot session, so each
//! stays leased and current; switching is then a lookup. Sessions beyond the
//! capacity are released oldest first, which hands them to the supervisor's
//! residency budget rather than discarding them outright.
//!
//! Prewarmed children enter at the cold end: preloading a parent's subagents
//! never evicts a session the user actually visited.

use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;

use identity::SessionKey;
use runtime::ChildrenOutcome;
use runtime::ServerHandle;
use runtime::SessionViewError;
use runtime::SessionViewSnapshot;
use std::fmt;
use tokio::sync::watch;

/// A live view of one hot session.
pub type SessionView = watch::Receiver<Arc<SessionViewSnapshot>>;

/// Why children could not be prewarmed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PrewarmError {
    /// The child list could not be read.
    Unavailable {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The supervisor stopped.
    SupervisorStopped,
}

/// Result of prewarming one parent's children.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PrewarmReport {
    /// Children now held hot, in server order.
    pub warmed: Vec<SessionKey>,
    /// Children left cold because the capacity was already used by sessions
    /// the user visited.
    pub skipped: Vec<SessionKey>,
    /// Children the supervisor refused, with the reason.
    pub refused: Vec<(SessionKey, SessionViewError)>,
}

/// Bounded, most-recently-used session subscriptions for one server.
///
/// Invariant: `order` and `views` hold the same keys; the front of `order`
/// is the most recently used session.
pub struct HotSessions {
    handle: ServerHandle,
    capacity: usize,
    order: VecDeque<SessionKey>,
    views: HashMap<SessionKey, SessionView>,
}

impl fmt::Debug for HotSessions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HotSessions").finish_non_exhaustive()
    }
}

impl HotSessions {
    /// Creates an empty set holding at most `capacity` sessions.
    ///
    /// # Panics
    ///
    /// Panics when `capacity` is zero: a set that holds nothing cannot
    /// honour `open`, which promises a held view, so zero is a programming
    /// error rather than a way to disable retention. Callers that want no
    /// hot set should not build one.
    #[must_use]
    pub fn new(handle: ServerHandle, capacity: usize) -> Self {
        assert!(
            capacity > 0,
            "hot session capacity must be at least one; zero holds nothing and open cannot honour its contract"
        );
        Self {
            handle,
            capacity,
            order: VecDeque::new(),
            views: HashMap::new(),
        }
    }

    /// Opens (or reuses) a session's view and marks it most recently used.
    ///
    /// # Errors
    ///
    /// Returns the supervisor's refusal; nothing is evicted in that case.
    pub async fn open(&mut self, session: &SessionKey) -> Result<SessionView, SessionViewError> {
        if let Some(view) = self.views.get(session).cloned() {
            self.order.retain(|key| key != session);
            self.order.push_front(session.clone());
            return Ok(view);
        }
        let view = self.handle.subscribe_session(session.clone()).await?;
        self.views.insert(session.clone(), view.clone());
        self.order.push_front(session.clone());
        self.trim();
        Ok(view)
    }

    /// The held view of a hot session, without changing recency.
    #[must_use]
    pub fn view(&self, session: &SessionKey) -> Option<SessionView> {
        self.views.get(session).cloned()
    }

    /// Whether `session` is currently held hot.
    #[must_use]
    pub fn contains(&self, session: &SessionKey) -> bool {
        self.views.contains_key(session)
    }

    /// Hot sessions, most recently used first.
    pub fn sessions(&self) -> impl Iterator<Item = &SessionKey> {
        self.order.iter()
    }

    /// Releases one session, for example after it was deleted.
    pub fn release(&mut self, session: &SessionKey) {
        self.views.remove(session);
        self.order.retain(|key| key != session);
    }

    /// Lists `parent`'s children and holds as many as fit without evicting a
    /// visited session.
    ///
    /// # Errors
    ///
    /// Returns [`PrewarmError`] when the child list cannot be read.
    pub async fn prewarm_children(
        &mut self,
        parent: &SessionKey,
    ) -> Result<PrewarmReport, PrewarmError> {
        let children = match self
            .handle
            .list_children(parent.clone(), harness_api::SessionFilter::default())
            .await
        {
            Ok(ChildrenOutcome::Loaded { children }) => children,
            Ok(ChildrenOutcome::Unavailable { reason }) => {
                return Err(PrewarmError::Unavailable { reason })
            }
            Err(_) => return Err(PrewarmError::SupervisorStopped),
        };
        let mut report = PrewarmReport::default();
        for child in children.into_iter().map(|summary| summary.key) {
            if self.views.contains_key(&child) {
                report.warmed.push(child);
                continue;
            }
            if self.views.len() >= self.capacity {
                report.skipped.push(child);
                continue;
            }
            match self.handle.subscribe_session(child.clone()).await {
                Ok(view) => {
                    self.views.insert(child.clone(), view);
                    self.order.push_back(child.clone());
                    report.warmed.push(child);
                }
                Err(error) => report.refused.push((child, error)),
            }
        }
        Ok(report)
    }

    fn trim(&mut self) {
        while self.order.len() > self.capacity {
            if let Some(oldest) = self.order.pop_back() {
                self.views.remove(&oldest);
            }
        }
    }
}
