//! Transient side questions and what the server proved about them.
//!
//! A side question never admits a turn and never inserts a conversation
//! message. Its usage is authoritative session accounting, which the caller
//! reconciles with usage events rather than adding twice. A failure after
//! dispatch is indeterminate and is never retried automatically.

use identity::OperationTarget;
use tokio::sync::oneshot;

use super::requests::CallerSettlement;
use super::Actor;
use super::Completion;
use crate::commands::SideQuestionOutcome;

impl Actor {
    pub(super) fn side_question(
        &mut self,
        target: OperationTarget,
        question: &str,
        completion: oneshot::Sender<SideQuestionOutcome>,
    ) {
        if let Some(block) = self.feature_block(&target, harness_api::Feature::SideQuestions) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(SideQuestionOutcome::Stale {
                reason: block.message().to_owned(),
            }));
            return;
        }
        let question = question.trim().to_owned();
        if question.is_empty() {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(SideQuestionOutcome::Refused {
                reason: "question is empty".into(),
            }));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(SideQuestionOutcome::Refused {
                reason: "offline; the question was not sent".into(),
            }));
            return;
        };
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(SideQuestionOutcome::Refused {
                reason: "the local control queue is full; the question was not sent".into(),
            }));
            return;
        };
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            SideQuestionOutcome::Refused {
                reason: "the question was cancelled before dispatch".into(),
            },
            SideQuestionOutcome::Unknown {
                reason: "connection changed before the answer was known".into(),
            },
        );
        self.spawn_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result =
                super::bounded_request(client.management().generate(&target, &question)).await;
            Completion::SideQuestion {
                epoch,
                completion: settle.take_sender(),
                result,
            }
        });
    }

    pub(super) fn complete_side_question(&mut self, completion: Completion) {
        let Completion::SideQuestion {
            epoch,
            completion: sender,
            result,
            ..
        } = completion
        else {
            return;
        };
        let outcome = if epoch != self.connection.epoch {
            SideQuestionOutcome::Stale {
                reason: "connection changed before the answer arrived".into(),
            }
        } else {
            match result {
                Ok(generated) => SideQuestionOutcome::Answered {
                    text: generated.text,
                    tokens: generated.tokens,
                    cost: generated.cost,
                },
                Err(error) if error.kind.admission_unknown() => SideQuestionOutcome::Unknown {
                    reason: error.message,
                },
                Err(error) => SideQuestionOutcome::Refused {
                    reason: error.message,
                },
            }
        };
        // The requester may have stopped waiting; a lost reply is not an error.
        drop(sender.send(outcome));
    }
}
