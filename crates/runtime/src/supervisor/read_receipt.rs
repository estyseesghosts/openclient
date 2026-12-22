//! Read receipts scoped to one observed idle transition.
//!
//! A receipt is not a conversation mutation and is never retried. The actor
//! revalidates the captured target against its own connection generation; a
//! new idle transition invalidates the older receipt instead of being marked
//! read by it.

use identity::OperationTarget;
use tokio::sync::oneshot;

use super::requests::CallerSettlement;
use super::Actor;
use super::Completion;
use crate::commands::MarkViewedOutcome;

impl Actor {
    pub(super) fn mark_viewed(
        &mut self,
        target: OperationTarget,
        idle: f64,
        completion: oneshot::Sender<MarkViewedOutcome>,
    ) {
        if self
            .feature_block(&target, harness_api::Feature::ReadReceipts)
            .is_some()
        {
            // The requester may have stopped waiting; a lost reply is not an error.
            // The requester may have stopped waiting; a lost reply is not an error.
            let _ = completion.send(MarkViewedOutcome::Stale);
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            // The requester may have stopped waiting; a lost reply is not an error.
            let _ = completion.send(MarkViewedOutcome::Rejected);
            return;
        };
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            MarkViewedOutcome::Rejected,
            MarkViewedOutcome::Unknown,
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result =
                super::bounded_request(client.management().mark_viewed(&target, idle)).await;
            Completion::MarkViewed {
                epoch,
                completion: settle.take_sender(),
                result,
            }
        });
    }

    pub(super) fn complete_mark_viewed(&mut self, completion: Completion) {
        let Completion::MarkViewed {
            epoch,
            completion: sender,
            result,
        } = completion
        else {
            return;
        };
        let outcome = if epoch != self.connection.epoch {
            MarkViewedOutcome::Stale
        } else {
            match result {
                Ok(()) => MarkViewedOutcome::Recorded,
                Err(error) if error.kind.admission_unknown() => MarkViewedOutcome::Unknown,
                Err(_) => MarkViewedOutcome::Rejected,
            }
        };
        // The requester may have stopped waiting; a lost reply is not an error.
        // The requester may have stopped waiting; a lost reply is not an error.
        let _ = sender.send(outcome);
    }
}
