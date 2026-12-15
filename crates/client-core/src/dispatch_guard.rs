//! Retirement of dispatched operations whose future is dropped.
//!
//! The [`crate::ClientCoordinator`] owns the table of outstanding operations
//! and is the only party that removes an entry. A dispatch future cannot reach
//! that table, because it runs on any task while the coordinator stays with its
//! owner. It holds a [`DispatchGuard`] instead, which reports an unfinished
//! drop to a ledger the owner drains.
//!
//! Dropping never sends, retries or interrupts anything, and never waits on
//! the network.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;

use crate::operation::OperationId;

/// Most dropped-dispatch reports the ledger holds before it refuses more.
///
/// The owner drains on every retirement pass, so reaching this bound means
/// it has stopped draining; one entry per abandoned dispatch would otherwise
/// leak for the life of the coordinator.
pub(crate) const MAX_RETIRED_REPORTS: usize = 1024;

/// What can be proven about a request whose future was dropped.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Admission {
    /// The request never left the client.
    NotSent,
    /// The request may have reached the server. It must not be sent again
    /// without reading what the server holds.
    Unknown,
}

/// Operations reported as dropped and not yet retired.
#[derive(Clone, Debug, Default)]
pub(crate) struct RetirementLedger {
    dropped: Arc<Mutex<Vec<(OperationId, Admission)>>>,
}

impl RetirementLedger {
    /// Watches one operation until its guard is completed or dropped.
    pub(crate) fn guard(&self, operation: OperationId) -> DispatchGuard {
        DispatchGuard {
            operation,
            admission: Admission::NotSent,
            ledger: Some(self.clone()),
        }
    }

    /// Takes every report made since the previous call.
    pub(crate) fn drain(&self) -> Vec<(OperationId, Admission)> {
        std::mem::take(&mut *self.lock())
    }

    fn push(&self, report: (OperationId, Admission)) {
        let mut held = self.lock();
        assert!(
            held.len() < MAX_RETIRED_REPORTS,
            "retirement ledger is full: its owner must drain dropped dispatches instead of growing it without bound"
        );
        held.push(report);
    }

    /// Puts reports back, ahead of later ones, for callers that could not
    /// classify them yet. A report is never silently consumed.
    pub(crate) fn restore(&self, mut reports: Vec<(OperationId, Admission)>) {
        if reports.is_empty() {
            return;
        }
        let mut held = self.lock();
        assert!(
            reports.len() + held.len() <= MAX_RETIRED_REPORTS,
            "retirement ledger is full: its owner must drain dropped dispatches instead of growing it without bound"
        );
        // The lock is held for the whole splice: restored reports stay ahead
        // of later ones and no intermediate empty state is ever published.
        let existing = std::mem::take(&mut *held);
        reports.extend(existing);
        *held = reports;
    }

    fn lock(&self) -> MutexGuard<'_, Vec<(OperationId, Admission)>> {
        self.dropped
            .lock()
            .expect("retirement ledger poisoned: a thread panicked while holding it, so its reports cannot be trusted")
    }
}

/// Travels inside one dispatch future.
#[derive(Debug)]
pub(crate) struct DispatchGuard {
    operation: OperationId,
    admission: Admission,
    ledger: Option<RetirementLedger>,
}

impl DispatchGuard {
    /// Marks the point after which the request may reach the server.
    pub(crate) fn sending(&mut self) {
        self.admission = Admission::Unknown;
    }

    /// Disarms the guard because the future produced an outcome.
    pub(crate) fn completed(mut self) {
        self.ledger = None;
    }
}

impl Drop for DispatchGuard {
    fn drop(&mut self) {
        if let Some(ledger) = self.ledger.take() {
            ledger.push((self.operation, self.admission));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Admission;
    use super::RetirementLedger;
    use super::MAX_RETIRED_REPORTS;
    use crate::operation::OperationId;

    #[test]
    fn only_unfinished_guards_are_reported_once() {
        let ledger = RetirementLedger::default();
        drop(ledger.guard(OperationId::new(1)));
        let mut sending = ledger.guard(OperationId::new(2));
        sending.sending();
        drop(sending);
        ledger.guard(OperationId::new(3)).completed();

        assert_eq!(
            ledger.drain(),
            vec![
                (OperationId::new(1), Admission::NotSent),
                (OperationId::new(2), Admission::Unknown),
            ]
        );
        assert!(ledger.drain().is_empty());
    }

    #[test]
    #[should_panic(expected = "retirement ledger is full")]
    fn an_owner_that_stops_draining_hits_the_bound() {
        let ledger = RetirementLedger::default();
        for index in 0..=MAX_RETIRED_REPORTS {
            drop(ledger.guard(OperationId::new(index as u64 + 1)));
        }
    }
}
