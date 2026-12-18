//! Bounded snapshot-wait helpers shared by the runtime integration tests.
//!
//! Every wait here runs against a deadline computed once at entry. The
//! pending change is awaited under the remaining budget, never bare, so a
//! supervisor that stays alive but stops publishing fails the test with the
//! caller's diagnostic instead of hanging until an outer harness timeout.

#![allow(
    dead_code,
    reason = "shared test support; each test crate uses a different subset of these helpers"
)]

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::broadcast;
use tokio::sync::watch;

/// Waits until the predicate holds for the current watch value.
///
/// The diagnostic renders the last observed value for the timeout
/// message; it receives the same value the predicate just rejected.
pub(crate) async fn wait_watch<T: Clone>(
    receiver: &mut watch::Receiver<T>,
    timeout: Duration,
    predicate: impl Fn(&T) -> bool,
    diagnostic: impl Fn(&T) -> String,
) -> T {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let value = receiver.borrow_and_update().clone();
        if predicate(&value) {
            return value;
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!remaining.is_zero(), "{}", diagnostic(&value));
        match tokio::time::timeout(remaining, receiver.changed()).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => panic!("watch sender dropped: {}", diagnostic(&value)),
            Err(_) => panic!("timed out waiting: {}", diagnostic(&value)),
        }
    }
}

/// Waits until the predicate holds for a broadcast snapshot.
///
/// Lagged deliveries are skipped: only the newest snapshots matter to
/// the predicate, and a lag is the registry working as designed.
pub(crate) async fn wait_broadcast(
    receiver: &mut broadcast::Receiver<Arc<runtime::ServerSnapshot>>,
    timeout: Duration,
    mut predicate: impl FnMut(&runtime::ServerSnapshot) -> bool,
) -> Arc<runtime::ServerSnapshot> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!remaining.is_zero(), "timed out waiting for a snapshot");
        match tokio::time::timeout(remaining, receiver.recv()).await {
            Ok(Ok(snapshot)) => {
                if predicate(&snapshot) {
                    return snapshot;
                }
            }
            Ok(Err(broadcast::error::RecvError::Lagged(_))) => {}
            Ok(Err(broadcast::error::RecvError::Closed)) => {
                panic!("registry updates closed")
            }
            Err(_) => panic!("timed out waiting for a snapshot"),
        }
    }
}

/// Waits until the supervisor has no tracked request in flight and no
/// completion queued for the actor.
///
/// Retirement is accounted before a completion is dispatched, so this
/// proves the actor has received every completion, not that it applied
/// them. Callers asserting on an applied (or discarded) result must pair
/// this with a publication-revision wait, a sentinel the actor processes
/// only after the target dispatch finishes, or a following request whose
/// retirement the actor can only enter afterwards. It is the observable
/// that lets absence assertions run after the work they concern is known
/// to be settled, instead of after a fixed sleep.
pub(crate) async fn wait_settled(handle: &runtime::ServerHandle, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let stats = handle.request_stats();
        if stats.in_flight == 0 && stats.completion_depth == 0 {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "supervisor never settled: {stats:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Waits until the supervisor has retired more tracked requests than
/// `after`.
///
/// Retirement is accounted when the actor receives a completion, before
/// it dispatches the payload, so this alone proves receipt, not
/// application. Pair it with a sentinel processed after the target
/// dispatch (the actor is one sequential task, so a sentinel published
/// after this wait can only appear once the dispatch has finished), or
/// with a following request: the actor enters the next retirement only
/// after finishing the current dispatch.
pub(crate) async fn wait_retired(handle: &runtime::ServerHandle, after: u64, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let stats = handle.request_stats();
        if stats.retired > after {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "supervisor never retired the stale request: {stats:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}
