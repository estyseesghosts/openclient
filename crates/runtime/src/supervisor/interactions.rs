//! Permission and form replies and their typed outcomes.

use super::{Actor, CallerSettlement, Completion};
use crate::commands::InteractionReplyOutcome;
use crate::commands::InteractionReplyStale;
use ::interactions::FormKey;
use ::interactions::InteractionError;
use ::interactions::LocationFormKey;
use ::interactions::PermissionKey;
use harness_api::BackendError;
use harness_api::PermissionReply;
use identity::ConnectionEpoch;
use identity::OperationTarget;
use tokio::sync::oneshot;

/// Classifies a reply-time validation failure into the typed reply outcome.
///
/// Stale/ownership failures are reported as [`InteractionReplyStale`]; anything
/// else is an answer the server would reject (bad field, unsupported kind).
pub(super) fn reply_outcome_from_interaction_error(
    error: &InteractionError,
) -> InteractionReplyOutcome {
    let stale = match error {
        InteractionError::NotFound => Some(InteractionReplyStale::NotFound),
        InteractionError::Stale => Some(InteractionReplyStale::StaleConnection),
        InteractionError::StaleTarget => Some(InteractionReplyStale::StaleTarget),
        InteractionError::WrongSession => Some(InteractionReplyStale::WrongSession),
        InteractionError::AlreadyAnswering => Some(InteractionReplyStale::AlreadyAnswering),
        _ => None,
    };
    match stale {
        Some(reason) => InteractionReplyOutcome::Stale { reason },
        None => InteractionReplyOutcome::Rejected {
            reason: error.to_string(),
        },
    }
}

/// Classifies a transport failure that is not a conflict.
pub(super) fn classify_reply_transport_error(error: &BackendError) -> InteractionReplyOutcome {
    match error.kind {
        harness_api::ErrorKind::Unknown => InteractionReplyOutcome::Unknown {
            reason: error.message.clone(),
        },
        harness_api::ErrorKind::Transport
        | harness_api::ErrorKind::Timeout
        | harness_api::ErrorKind::Cancelled
        | harness_api::ErrorKind::Decode => InteractionReplyOutcome::Unavailable {
            reason: error.message.clone(),
        },
        _ => InteractionReplyOutcome::Rejected {
            reason: error.message.clone(),
        },
    }
}

/// Whether a stored interaction was replaced by a different instance while a
/// reply was in flight, so the reply must not settle or modify the new one.
pub(super) fn replaced_instance(pending_generation: Option<u64>, reserved: u64) -> bool {
    pending_generation.is_some_and(|generation| generation != reserved)
}

/// Which pending-entry store a reserved reply settles against.
enum ReplyTarget {
    Permission(PermissionKey),
    Form(FormKey),
    LocationForm(LocationFormKey),
}

impl Actor {
    /// Applies a typed permission or form reply outcome.
    pub(super) fn complete_interaction_reply(
        &mut self,
        id: super::RequestId,
        completion: Completion,
    ) {
        self.interactions.answering.remove(&id);
        match completion {
            Completion::PermissionReply {
                epoch,
                key,
                generation,
                result,
                completion,
            } => {
                let outcome = self.settle_interaction_reply(
                    &ReplyTarget::Permission(key),
                    epoch,
                    generation,
                    result,
                );
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(outcome));
                self.publish();
            }
            Completion::FormReply {
                epoch,
                key,
                generation,
                result,
                completion,
            } => {
                let outcome = self.settle_interaction_reply(
                    &ReplyTarget::Form(key),
                    epoch,
                    generation,
                    result,
                );
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(outcome));
                self.publish();
            }
            Completion::LocationFormReply {
                epoch,
                key,
                generation,
                result,
                completion,
            } => {
                let outcome = self.settle_interaction_reply(
                    &ReplyTarget::LocationForm(key),
                    epoch,
                    generation,
                    result,
                );
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(outcome));
                self.publish();
            }
            Completion::LocationFormCancel {
                epoch,
                key,
                generation,
                result,
                completion,
            } => {
                let outcome = self.settle_interaction_reply(
                    &ReplyTarget::LocationForm(key),
                    epoch,
                    generation,
                    result,
                );
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(outcome));
                self.publish();
            }
            Completion::FormCancel {
                epoch,
                key,
                generation,
                result,
                completion,
            } => {
                let outcome = self.settle_interaction_reply(
                    &ReplyTarget::Form(key),
                    epoch,
                    generation,
                    result,
                );
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(outcome));
                self.publish();
            }
            _ => unreachable!("complete_interaction_reply received another completion"),
        }
    }

    /// Settles one reserved reply against the store entry it reserved.
    ///
    /// This is the one place the reply state machine lives: a replaced
    /// instance is stale, success or an already-settled conflict removes
    /// the entry, and any other failure marks the answer failed unless
    /// the error kind is Unknown (the answer may have landed, so the
    /// entry must not be marked failed). That Unknown rule applies to
    /// every reply kind, location forms included.
    fn settle_interaction_reply(
        &mut self,
        target: &ReplyTarget,
        epoch: ConnectionEpoch,
        generation: u64,
        result: Result<(), BackendError>,
    ) -> InteractionReplyOutcome {
        if epoch != self.connection.epoch {
            // The connection advanced after the reply was reserved; the
            // answer belongs to a replaced generation.
            return InteractionReplyOutcome::Stale {
                reason: InteractionReplyStale::StaleConnection,
            };
        }
        let current = match &target {
            ReplyTarget::Permission(key) => self
                .interactions
                .store
                .permission(key)
                .map(|pending| pending.generation),
            ReplyTarget::Form(key) => self
                .interactions
                .store
                .form(key)
                .map(|pending| pending.generation),
            ReplyTarget::LocationForm(key) => self
                .interactions
                .store
                .location_form(key)
                .map(|pending| pending.generation),
        };
        match result {
            Ok(())
            | Err(BackendError {
                kind: harness_api::ErrorKind::Conflict,
                ..
            }) => {
                if replaced_instance(current, generation) {
                    InteractionReplyOutcome::Stale {
                        reason: InteractionReplyStale::Replaced,
                    }
                } else {
                    // Success, or the request was already settled, means
                    // it is no longer actionable.
                    match &target {
                        ReplyTarget::Permission(key) => {
                            self.interactions
                                .store
                                .remove_permission_if(key, generation);
                            let session = key.session().clone();
                            self.note_pending_change(&session);
                        }
                        ReplyTarget::Form(key) => {
                            self.interactions.store.remove_form_if(key, generation);
                            let session = key.session().clone();
                            self.note_pending_change(&session);
                        }
                        ReplyTarget::LocationForm(key) => {
                            self.interactions
                                .store
                                .remove_location_form_if(key, generation);
                            self.interactions.live_changes += 1;
                        }
                    }
                    self.connection.last_error = None;
                    InteractionReplyOutcome::Settled
                }
            }
            Err(error) => {
                if replaced_instance(current, generation) {
                    InteractionReplyOutcome::Stale {
                        reason: InteractionReplyStale::Replaced,
                    }
                } else {
                    if error.kind != harness_api::ErrorKind::Unknown {
                        match &target {
                            ReplyTarget::Permission(key) => {
                                self.interactions
                                    .store
                                    .permission_answer_failed_if(key, generation);
                            }
                            ReplyTarget::Form(key) => {
                                self.interactions
                                    .store
                                    .form_answer_failed_if(key, generation);
                            }
                            ReplyTarget::LocationForm(key) => {
                                self.interactions
                                    .store
                                    .location_form_answer_failed_if(key, generation);
                            }
                        }
                    }
                    self.connection.last_error = Some(error.message.clone());
                    classify_reply_transport_error(&error)
                }
            }
        }
    }

    pub(super) fn reply_permission(
        &mut self,
        key: &PermissionKey,
        target: &OperationTarget,
        reply: PermissionReply,
        completion: oneshot::Sender<InteractionReplyOutcome>,
    ) {
        if key.session().server() != self.config.server {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(InteractionReplyOutcome::Stale {
                reason: InteractionReplyStale::WrongSession,
            }));
            self.connection.last_error = Some("permission belongs to another server".into());
            self.publish();
            return;
        }
        let ticket = match self
            .interactions
            .store
            .begin_permission_answer(key, target, reply)
        {
            Ok(ticket) => ticket,
            Err(error) => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(reply_outcome_from_interaction_error(&error)));
                self.connection.last_error = Some(format!("permission not answered: {error}"));
                self.publish();
                return;
            }
        };
        let Some(client) = self.connection.client.clone() else {
            self.interactions
                .store
                .permission_answer_failed_if(key, ticket.generation);
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(InteractionReplyOutcome::Unavailable {
                reason: "server is offline".into(),
            }));
            self.connection.last_error = Some("server is offline".into());
            self.publish();
            return;
        };
        let epoch = self.connection.epoch;
        let request_key = key.clone();
        let generation = ticket.generation;
        let id = self.next_request();
        let Some(slot) = self.admit_urgent() else {
            self.interactions
                .store
                .permission_answer_failed_if(key, ticket.generation);
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(InteractionReplyOutcome::LocalOverload {
                reason: "the local urgent queue is full; the permission was not answered".into(),
            }));
            self.publish();
            return;
        };
        let mut settle = CallerSettlement::new(
            completion,
            InteractionReplyOutcome::Unavailable {
                reason: "the permission reply was cancelled before dispatch".into(),
            },
            InteractionReplyOutcome::Unknown {
                reason: "connection changed before the permission reply was known".into(),
            },
        );
        self.interactions.answering.insert(
            id,
            super::AnsweringRequest::Permission(request_key.clone(), generation),
        );
        self.spawn_urgent_request(id, slot, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(client.interactions().reply_permission(
                &ticket.target,
                &ticket.request_id,
                ticket.reply,
            ))
            .await;
            let completion = settle.take_sender();
            Completion::PermissionReply {
                epoch,
                key: request_key,
                generation,
                result,
                completion,
            }
        });
    }

    /// Reads one form by identity without answering it.
    pub(super) fn form_get(
        &mut self,
        key: &FormKey,
        completion: oneshot::Sender<Result<harness_api::FormInfo, String>>,
    ) {
        if key.session().server() != self.config.server {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("the form belongs to another server".into())));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline; the form cannot be read".into())));
            return;
        };
        if !client.supports(harness_api::Feature::FormGet) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(
                completion.send(Err(self
                    .refusal("this server does not support reading a form by identity")
                    .into())),
            );
            return;
        }
        let key = key.clone();
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            Err("the form read was cancelled before dispatch".into()),
            Err("connection changed before the form was read".into()),
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result =
                super::bounded_request(client.interactions().form(key.session(), key.id())).await;
            let completion = settle.take_sender();
            Completion::FormGet { completion, result }
        });
    }

    pub(super) fn reply_form(
        &mut self,
        key: &FormKey,
        target: &OperationTarget,
        answer: harness_api::FormAnswer,
        completion: oneshot::Sender<InteractionReplyOutcome>,
    ) {
        if key.session().server() != self.config.server {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(InteractionReplyOutcome::Stale {
                reason: InteractionReplyStale::WrongSession,
            }));
            self.connection.last_error = Some("form belongs to another server".into());
            self.publish();
            return;
        }
        let ticket = match self
            .interactions
            .store
            .begin_form_answer(key, target, answer)
        {
            Ok(ticket) => ticket,
            Err(error) => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(reply_outcome_from_interaction_error(&error)));
                self.connection.last_error = Some(format!("form not submitted: {error}"));
                self.publish();
                return;
            }
        };
        let Some(client) = self.connection.client.clone() else {
            self.interactions
                .store
                .form_answer_failed_if(key, ticket.generation);
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(InteractionReplyOutcome::Unavailable {
                reason: "server is offline".into(),
            }));
            self.connection.last_error = Some("server is offline".into());
            self.publish();
            return;
        };
        let epoch = self.connection.epoch;
        let request_key = key.clone();
        let generation = ticket.generation;
        let id = self.next_request();
        let Some(slot) = self.admit_urgent() else {
            self.interactions
                .store
                .form_answer_failed_if(key, ticket.generation);
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(InteractionReplyOutcome::LocalOverload {
                reason: "the local urgent queue is full; the form was not submitted".into(),
            }));
            self.publish();
            return;
        };
        let mut settle = CallerSettlement::new(
            completion,
            InteractionReplyOutcome::Unavailable {
                reason: "the form reply was cancelled before dispatch".into(),
            },
            InteractionReplyOutcome::Unknown {
                reason: "connection changed before the form reply was known".into(),
            },
        );
        self.interactions.answering.insert(
            id,
            super::AnsweringRequest::Form(request_key.clone(), generation),
        );
        self.spawn_urgent_request(id, slot, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(client.interactions().reply_form(
                &ticket.target,
                &ticket.form_id,
                &ticket.answer,
            ))
            .await;
            let completion = settle.take_sender();
            Completion::FormReply {
                epoch,
                key: request_key,
                generation,
                result,
                completion,
            }
        });
    }

    /// Answers a form owned by a project location.
    pub(super) fn reply_location_form(
        &mut self,
        key: &::interactions::LocationFormKey,
        target: &identity::LocationTarget,
        answer: harness_api::FormAnswer,
        completion: oneshot::Sender<InteractionReplyOutcome>,
    ) {
        if key.server() != self.config.server {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(InteractionReplyOutcome::Stale {
                reason: InteractionReplyStale::WrongSession,
            }));
            self.connection.last_error = Some("form belongs to another server".into());
            self.publish();
            return;
        }
        let ticket = match self
            .interactions
            .store
            .begin_location_form_answer(key, target, answer)
        {
            Ok(ticket) => ticket,
            Err(error) => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(reply_outcome_from_interaction_error(&error)));
                self.connection.last_error = Some(format!("form not submitted: {error}"));
                self.publish();
                return;
            }
        };
        let Some(client) = self.connection.client.clone() else {
            self.interactions
                .store
                .location_form_answer_failed_if(key, ticket.generation);
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(InteractionReplyOutcome::Unavailable {
                reason: "server is offline".into(),
            }));
            self.connection.last_error = Some("server is offline".into());
            self.publish();
            return;
        };
        let epoch = self.connection.epoch;
        let request_key = key.clone();
        let generation = ticket.generation;
        let id = self.next_request();
        let Some(slot) = self.admit_urgent() else {
            self.interactions
                .store
                .location_form_answer_failed_if(key, ticket.generation);
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(InteractionReplyOutcome::LocalOverload {
                reason: "the local urgent queue is full; the form was not submitted".into(),
            }));
            self.publish();
            return;
        };
        let mut settle = CallerSettlement::new(
            completion,
            InteractionReplyOutcome::Unavailable {
                reason: "the form reply was cancelled before dispatch".into(),
            },
            InteractionReplyOutcome::Unknown {
                reason: "connection changed before the form reply was known".into(),
            },
        );
        self.interactions.answering.insert(
            id,
            super::AnsweringRequest::LocationForm(request_key.clone(), generation),
        );
        self.spawn_urgent_request(id, slot, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(client.interactions().reply_location_form(
                ticket.target.directory().as_str(),
                &ticket.form_id,
                &ticket.answer,
            ))
            .await;
            let completion = settle.take_sender();
            Completion::LocationFormReply {
                epoch,
                key: request_key,
                generation,
                result,
                completion,
            }
        });
    }

    /// Cancels a form owned by a project location.
    pub(super) fn cancel_location_form(
        &mut self,
        key: &::interactions::LocationFormKey,
        target: &identity::LocationTarget,
        completion: oneshot::Sender<InteractionReplyOutcome>,
    ) {
        if key.server() != self.config.server {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(InteractionReplyOutcome::Stale {
                reason: InteractionReplyStale::WrongSession,
            }));
            self.publish();
            return;
        }
        let ticket = match self
            .interactions
            .store
            .begin_location_form_cancel(key, target)
        {
            Ok(ticket) => ticket,
            Err(error) => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(reply_outcome_from_interaction_error(&error)));
                self.publish();
                return;
            }
        };
        let Some(client) = self.connection.client.clone() else {
            self.interactions
                .store
                .location_form_answer_failed_if(key, ticket.generation);
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(InteractionReplyOutcome::Unavailable {
                reason: "server is offline".into(),
            }));
            self.publish();
            return;
        };
        let epoch = self.connection.epoch;
        let request_key = key.clone();
        let generation = ticket.generation;
        let id = self.next_request();
        let Some(slot) = self.admit_urgent() else {
            self.interactions
                .store
                .location_form_answer_failed_if(key, ticket.generation);
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(InteractionReplyOutcome::LocalOverload {
                reason: "the local urgent queue is full; the form was not cancelled".into(),
            }));
            self.publish();
            return;
        };
        let mut settle = CallerSettlement::new(
            completion,
            InteractionReplyOutcome::Unavailable {
                reason: "the cancellation was cancelled before dispatch".into(),
            },
            InteractionReplyOutcome::Unknown {
                reason: "connection changed before the cancellation was known".into(),
            },
        );
        self.interactions.answering.insert(
            id,
            super::AnsweringRequest::LocationForm(request_key.clone(), generation),
        );
        self.spawn_urgent_request(id, slot, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(
                client
                    .interactions()
                    .cancel_location_form(ticket.target.directory().as_str(), &ticket.form_id),
            )
            .await;
            let completion = settle.take_sender();
            Completion::LocationFormCancel {
                epoch,
                key: request_key,
                generation,
                result,
                completion,
            }
        });
    }

    /// Cancels a session-owned form.
    pub(super) fn cancel_form(
        &mut self,
        key: &::interactions::FormKey,
        target: &OperationTarget,
        completion: oneshot::Sender<InteractionReplyOutcome>,
    ) {
        if key.session().server() != self.config.server {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(InteractionReplyOutcome::Stale {
                reason: InteractionReplyStale::WrongSession,
            }));
            self.publish();
            return;
        }
        let ticket = match self.interactions.store.begin_form_cancel(key, target) {
            Ok(ticket) => ticket,
            Err(error) => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(reply_outcome_from_interaction_error(&error)));
                self.publish();
                return;
            }
        };
        let Some(client) = self.connection.client.clone() else {
            self.interactions
                .store
                .form_answer_failed_if(key, ticket.generation);
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(InteractionReplyOutcome::Unavailable {
                reason: "server is offline".into(),
            }));
            self.publish();
            return;
        };
        let epoch = self.connection.epoch;
        let request_key = key.clone();
        let generation = ticket.generation;
        let id = self.next_request();
        let Some(slot) = self.admit_urgent() else {
            self.interactions
                .store
                .form_answer_failed_if(key, ticket.generation);
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(InteractionReplyOutcome::LocalOverload {
                reason: "the local urgent queue is full; the form was not cancelled".into(),
            }));
            self.publish();
            return;
        };
        let mut settle = CallerSettlement::new(
            completion,
            InteractionReplyOutcome::Unavailable {
                reason: "the cancellation was cancelled before dispatch".into(),
            },
            InteractionReplyOutcome::Unknown {
                reason: "connection changed before the cancellation was known".into(),
            },
        );
        self.interactions.answering.insert(
            id,
            super::AnsweringRequest::Form(request_key.clone(), generation),
        );
        self.spawn_urgent_request(id, slot, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(client.interactions().cancel_form(
                &ticket.target,
                &ticket.form_id,
                None,
            ))
            .await;
            let completion = settle.take_sender();
            Completion::FormCancel {
                epoch,
                key: request_key,
                generation,
                result,
                completion,
            }
        });
    }
}
