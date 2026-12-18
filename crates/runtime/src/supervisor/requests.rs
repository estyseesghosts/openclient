//! Request lifetime, concurrency classes and caller settlement.
//!
//! The actor owns the map of tracked tasks; these types make the identity,
//! budgets, counters and cancellation classification explicit. They are a leaf
//! module: nothing here reads actor state, and all cross-module fields are
//! `pub(super)` so only the supervisor family can see them.

use std::sync::Arc;
use std::time::Instant;

use tokio::sync::oneshot;
use tokio::sync::Semaphore;

use super::Completion;
use super::NETWORK_CONCURRENCY;
use super::SCENARIO_CONCURRENCY;
use super::SCENARIO_PENDING_LIMIT;
use super::URGENT_CONCURRENCY;
use super::URGENT_PENDING_LIMIT;

/// Identity of one tracked network request.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct RequestId(pub(super) u64);

/// One completion plus the identity of the task that produced it.
///
/// The wrapper is what lets the actor retire the corresponding `JoinHandle`
/// before it dispatches the payload. Capability handlers therefore never need
/// to remember to remove their own request, and a stale completion (from an
/// aborted or replaced task) cannot retire a newer request that reused no id.
pub(super) struct TrackedCompletion {
    pub(super) id: RequestId,
    /// When the network task produced the completion. The actor compares this
    /// with its own clock to record dispatch latency.
    pub(super) ready_at: Instant,
    pub(super) completion: Completion,
}

/// Shared request-lifetime counters.
///
/// The actor owns the map; the handle exposes these atomics so tests and
/// diagnostics can prove that settled work is retired without borrowing actor
/// state across threads.
#[derive(Debug)]
pub(super) struct RequestCounters {
    pub(super) in_flight: std::sync::atomic::AtomicUsize,
    pub(super) issued: std::sync::atomic::AtomicU64,
    pub(super) retired: std::sync::atomic::AtomicU64,
    /// Bulk network permits. Active work is derived from the permits in use,
    /// so aborting a task cannot leave a stale active count.
    pub(super) budget: Arc<Semaphore>,
    /// Urgent and scenario network pools, independent of each other and of the
    /// bulk read pool.
    pub(super) urgent_budget: Arc<Semaphore>,
    pub(super) scenario_budget: Arc<Semaphore>,
    /// Bounded local queues in front of the control pools. A permit here is a
    /// locally admitted request that has not yet reached its network pool.
    pub(super) urgent_queue: Arc<Semaphore>,
    pub(super) scenario_queue: Arc<Semaphore>,
    /// Requests refused because their local queue was full.
    pub(super) local_overloads: std::sync::atomic::AtomicU64,
    /// Bulk tasks waiting for the network budget.
    pub(super) waiting: std::sync::atomic::AtomicUsize,
    /// Completions produced but not yet handled by the actor.
    pub(super) completion_depth: std::sync::atomic::AtomicUsize,
    /// Longest observed delay from completion readiness to actor dispatch.
    pub(super) max_dispatch_ns: std::sync::atomic::AtomicU64,
    /// Times an advisory queue was full and the worker had to wait.
    pub(super) advisory_backpressure: std::sync::atomic::AtomicU64,
}

impl Default for RequestCounters {
    fn default() -> Self {
        Self {
            in_flight: std::sync::atomic::AtomicUsize::new(0),
            issued: std::sync::atomic::AtomicU64::new(0),
            retired: std::sync::atomic::AtomicU64::new(0),
            budget: Arc::new(Semaphore::new(NETWORK_CONCURRENCY)),
            urgent_budget: Arc::new(Semaphore::new(URGENT_CONCURRENCY)),
            scenario_budget: Arc::new(Semaphore::new(SCENARIO_CONCURRENCY)),
            urgent_queue: Arc::new(Semaphore::new(URGENT_PENDING_LIMIT)),
            scenario_queue: Arc::new(Semaphore::new(SCENARIO_PENDING_LIMIT)),
            local_overloads: std::sync::atomic::AtomicU64::new(0),
            waiting: std::sync::atomic::AtomicUsize::new(0),
            completion_depth: std::sync::atomic::AtomicUsize::new(0),
            max_dispatch_ns: std::sync::atomic::AtomicU64::new(0),
            advisory_backpressure: std::sync::atomic::AtomicU64::new(0),
        }
    }
}

/// Decrements a counter without ever wrapping below zero. A bulk abort
/// resets the waiting count while an aborted task's guard may still run;
/// saturation keeps that race at zero instead of a huge phantom count.
fn decrement_saturating(counter: &std::sync::atomic::AtomicUsize) {
    let _ = counter.fetch_update(
        std::sync::atomic::Ordering::Relaxed,
        std::sync::atomic::Ordering::Relaxed,
        |value| Some(value.saturating_sub(1)),
    );
}

/// Counts one bulk task waiting for a network permit.
///
/// The count is released exactly once: by [`Self::release`] when the
/// permit is acquired, or by drop when the task is aborted while waiting
/// (the acquire future never returns, so an inline decrement would leak).
/// Decrementing saturates at zero for the abort-race described on
/// [`decrement_saturating`].
pub(super) struct WaitingGuard {
    counters: Arc<RequestCounters>,
    active: bool,
}

impl WaitingGuard {
    pub(super) fn new(counters: Arc<RequestCounters>) -> Self {
        counters
            .waiting
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self {
            counters,
            active: true,
        }
    }

    pub(super) fn release(&mut self) {
        if self.active {
            self.active = false;
            decrement_saturating(&self.counters.waiting);
        }
    }
}

impl Drop for WaitingGuard {
    fn drop(&mut self) {
        if self.active {
            decrement_saturating(&self.counters.waiting);
        }
    }
}

/// Queues one tracked completion, accounting for its depth.
///
/// The depth is incremented before queueing and is decremented by the
/// actor when it receives the completion. If the channel is already
/// closed, or closes while this task waits on a full channel, nobody will
/// ever receive it, so the increment is undone here instead of leaking.
pub(super) async fn queue_completion(
    sender: &tokio::sync::mpsc::Sender<TrackedCompletion>,
    tracked: TrackedCompletion,
    advisory: CompletionKind,
    counters: &RequestCounters,
) {
    use std::sync::atomic::Ordering::Relaxed;
    use tokio::sync::mpsc::error::TrySendError;

    let advisory = advisory == CompletionKind::Advisory;
    counters.completion_depth.fetch_add(1, Relaxed);
    match sender.try_send(tracked) {
        Ok(()) => {}
        Err(TrySendError::Full(tracked)) => {
            if advisory {
                counters.advisory_backpressure.fetch_add(1, Relaxed);
            }
            if sender.send(tracked).await.is_err() {
                decrement_saturating(&counters.completion_depth);
            }
        }
        Err(TrySendError::Closed(_)) => {
            decrement_saturating(&counters.completion_depth);
        }
    }
}

/// Snapshot of one supervisor's request-lifetime counters.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RequestStats {
    /// Tasks currently tracked as in flight.
    pub in_flight: usize,
    /// Requests spawned since the supervisor started.
    pub issued: u64,
    /// Requests whose tracking entry has been removed (settled, aborted or
    /// reaped after a panic).
    pub retired: u64,
    /// Bulk tasks currently holding a network permit.
    pub active: usize,
    /// Bulk tasks waiting for a network permit.
    pub waiting: usize,
    /// Urgent control requests waiting for an urgent permit.
    pub urgent_waiting: usize,
    /// Scenario control requests waiting for a scenario permit.
    pub scenario_waiting: usize,
    /// Urgent control requests currently holding a permit.
    pub urgent_active: usize,
    /// Scenario control requests currently holding a permit.
    pub scenario_active: usize,
    /// Requests refused because a local control queue was full.
    pub local_overloads: u64,
    /// Completions queued for the actor but not yet handled.
    pub completion_depth: usize,
    /// Worst completion-to-dispatch latency observed, in nanoseconds.
    pub max_dispatch_ns: u64,
    /// Advisory-queue backpressure events; operation acknowledgements never
    /// count here because they use the reliable queue.
    pub advisory_backpressure: u64,
}

/// Which queue and budget a completed request belongs to.
///
/// Urgent control work (interrupts and permission/form replies) has its own
/// small pool and never waits behind scenario work. Scenario work (prompts,
/// commands, creations, mutations, switches, inbox mutations) has a separate
/// pool and a bounded local queue. Bulk reads share the read pool.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RequestClass {
    Urgent,
    Scenario,
    /// Internal work with no network pool, such as a cache flush.
    Internal,
    Bulk,
}

/// Sends a typed outcome if the task is cancelled before it can classify the
/// request itself.
///
/// Before [`Self::mark_dispatched`] the request provably never reached the
/// server. Afterwards it may have, so the caller receives the indeterminate
/// outcome instead of a dropped acknowledgement.
pub(super) struct CallerSettlement<T> {
    sender: Option<oneshot::Sender<T>>,
    before: Option<T>,
    after: Option<T>,
    dispatched: bool,
}

impl<T> CallerSettlement<T> {
    pub(super) fn new(sender: oneshot::Sender<T>, before: T, after: T) -> Self {
        Self {
            sender: Some(sender),
            before: Some(before),
            after: Some(after),
            dispatched: false,
        }
    }

    /// Marks the point after which the request may have reached the server.
    pub(super) fn mark_dispatched(&mut self) {
        self.dispatched = true;
    }

    /// Removes the sender for a normal completion.
    pub(super) fn take_sender(&mut self) -> oneshot::Sender<T> {
        self.before = None;
        self.after = None;
        self.sender
            .take()
            .expect("a caller settlement takes its sender exactly once")
    }
}

impl<T> Drop for CallerSettlement<T> {
    fn drop(&mut self) {
        let outcome = if self.dispatched {
            self.after.take()
        } else {
            self.before.take()
        };
        if let (Some(outcome), Some(sender)) = (outcome, self.sender.take()) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(sender.send(outcome));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::CompletionKind;
    use std::sync::atomic::Ordering::Relaxed;
    use std::sync::Arc;
    use std::time::Instant;

    use super::super::Completion;
    use super::queue_completion;
    use super::RequestCounters;
    use super::RequestId;
    use super::TrackedCompletion;
    use super::WaitingGuard;

    #[test]
    fn waiting_guard_releases_exactly_once_on_drop_or_release() {
        let counters = Arc::new(RequestCounters::default());
        let mut guard = WaitingGuard::new(counters.clone());
        assert_eq!(counters.waiting.load(Relaxed), 1);
        guard.release();
        assert_eq!(counters.waiting.load(Relaxed), 0);
        guard.release();
        assert_eq!(counters.waiting.load(Relaxed), 0, "release is idempotent");
        drop(guard);
        assert_eq!(
            counters.waiting.load(Relaxed),
            0,
            "drop after release is a no-op"
        );

        let aborted = WaitingGuard::new(counters.clone());
        assert_eq!(counters.waiting.load(Relaxed), 1);
        drop(aborted);
        assert_eq!(
            counters.waiting.load(Relaxed),
            0,
            "an aborted waiter releases on drop"
        );
    }

    #[tokio::test]
    async fn a_closed_completion_channel_does_not_leak_depth() {
        let counters = RequestCounters::default();
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        drop(receiver);
        let (completion_sender, _outcome) = tokio::sync::oneshot::channel();
        let tracked = TrackedCompletion {
            id: RequestId(1),
            ready_at: Instant::now(),
            completion: Completion::RemoveShell {
                completion: completion_sender,
                result: Ok(()),
            },
        };
        queue_completion(&sender, tracked, CompletionKind::Authoritative, &counters).await;
        assert_eq!(
            counters.completion_depth.load(Relaxed),
            0,
            "a completion nobody can receive must not stay counted"
        );
    }
}

/// Whether a queued completion is advisory or authoritative.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CompletionKind {
    Advisory,
    Authoritative,
}
