//! Explicit cancellation of one known background job.
//!
//! A cancel is a transition request scoped to the captured session and server
//! generation. A finished job may no-op. A lost acknowledgement is unknown and
//! is never retried; authoritative job state must be reconciled instead.

use identity::OperationTarget;
use tokio::sync::oneshot;

use super::requests::CallerSettlement;
use super::Actor;
use super::Completion;
use crate::commands::JobCancelOutcome;

impl Actor {
    pub(super) fn cancel_job(
        &mut self,
        target: OperationTarget,
        job_id: String,
        completion: oneshot::Sender<JobCancelOutcome>,
    ) {
        if let Some(block) = self.feature_block(&target, harness_api::Feature::Jobs) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(JobCancelOutcome::Stale {
                reason: block.message().to_owned(),
            }));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(JobCancelOutcome::Rejected {
                reason: "offline; the job was not cancelled".into(),
            }));
            return;
        };
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(JobCancelOutcome::Rejected {
                reason: "the local control queue is full; the job was not cancelled".into(),
            }));
            return;
        };
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            JobCancelOutcome::Rejected {
                reason: "cancel was cancelled before dispatch".into(),
            },
            JobCancelOutcome::Unknown {
                reason: "connection changed before the cancel was known".into(),
            },
        );
        self.spawn_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(client.jobs().cancel_at(&target, &job_id)).await;
            Completion::CancelJob {
                epoch,
                completion: settle.take_sender(),
                result,
            }
        });
    }

    pub(super) fn complete_cancel_job(&mut self, completion: Completion) {
        let Completion::CancelJob {
            epoch,
            completion: sender,
            result,
        } = completion
        else {
            return;
        };
        let outcome = if epoch != self.connection.epoch {
            JobCancelOutcome::Stale {
                reason: "connection changed before the cancel was confirmed".into(),
            }
        } else {
            match result {
                Ok(()) => JobCancelOutcome::Accepted,
                Err(error) if error.kind.admission_unknown() => JobCancelOutcome::Unknown {
                    reason: error.message,
                },
                Err(error) => JobCancelOutcome::Rejected {
                    reason: error.message,
                },
            }
        };
        // The requester may have stopped waiting; a lost reply is not an error.
        drop(sender.send(outcome));
    }
}
