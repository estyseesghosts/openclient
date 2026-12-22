//! Session-qualified durable inbox state and reads.
//!
//! Only the selected session's queue is published, but every explicitly read or
//! event-touched session keeps a small freshness record. A duplicate read for the
//! same connection and binding is coalesced, and a response from an older ticket
//! is reported as superseded instead of replacing newer state.

use super::session_inbox::InboxFinish;
use super::session_inbox::InboxStart;
use super::{Actor, CallerSettlement, Completion, SteerOrigin};
use crate::commands::InboxMutationOutcome;
use crate::commands::InboxOutcome;
use conversations::SnapshotTicket;
use harness_api::Connection;
use harness_api::Delivery;
use harness_api::InboxUser;
use harness_api::ItemId;
use identity::MessageId;
use identity::MessageKey;
use identity::OperationTarget;
use identity::SessionKey;
use std::sync::Arc;
use tokio::sync::oneshot;

impl Actor {
    /// Fetches one delivered message off the actor.
    pub(super) fn request_delivered_message(
        &mut self,
        client: Arc<dyn Connection>,
        session: SessionKey,
        message: MessageId,
        after: Option<ItemId>,
        ticket: SnapshotTicket,
    ) {
        let id = self.next_request();
        let epoch = self.connection.epoch;
        let key = MessageKey::new(session.clone(), message.clone());
        self.spawn_bulk_request(id, async move {
            let result = super::bounded_request(client.message(&key)).await;
            Completion::DeliveredMessage {
                epoch,
                session,
                message,
                after,
                ticket,
                result,
            }
        });
    }

    /// Publishes the active session's retained queue, if any.
    ///
    /// An unread queue publishes no items and is distinguished from an
    /// authoritative empty queue by the session's resource record.
    pub(super) fn publish_inbox(&mut self) {
        let next = self
            .sessions
            .active_key
            .as_ref()
            .map_or_else(empty_inbox, |key| self.interactions.inboxes.items(key));
        // An authoritative re-read that returns the same inbox is not a visible
        // change, so it must not publish.
        if next.as_ref() != self.interactions.inbox.as_ref() {
            self.interactions.inbox = next;
            self.publication.inbox_revision = self.publication.inbox_revision.wrapping_add(1);
        }
    }

    /// Coalesces or dispatches one background inbox read.
    pub(super) fn request_inbox(&mut self, client: Arc<dyn Connection>, session: SessionKey) {
        if !client.supports(harness_api::Feature::Inbox) {
            return;
        }
        let epoch = self.connection.epoch;
        let binding = self.binding_for(&session);
        match self.interactions.inboxes.start(&session, epoch, binding) {
            InboxStart::Pending | InboxStart::Ready(_) => {}
            InboxStart::Dispatch { ticket } => {
                let (completion, _receiver) = oneshot::channel();
                let id = self.next_request();
                self.spawn_bulk_request(id, async move {
                    let result = super::bounded_request(client.inbox().list(&session)).await;
                    Completion::InboxLoad {
                        epoch,
                        session,
                        ticket,
                        completion,
                        result,
                    }
                });
            }
        }
        self.publish_inbox();
    }

    /// Marks one session's queue as no longer authoritative.
    ///
    /// Used by enqueue events, moves and connection replacement. Retained items
    /// stay displayable, but the resource record reports `Stale` until a new
    /// authoritative read lands.
    pub(super) fn invalidate_inbox(&mut self, session: &SessionKey) {
        self.interactions.inboxes.invalidate(session);
        if self.sessions.active_key.as_ref() == Some(session) {
            self.publish_inbox();
        }
    }

    /// Removes one deleted session's retained queue.
    pub(super) fn retire_inbox(&mut self, session: &SessionKey) {
        self.interactions.inboxes.retire(session);
        if self.sessions.active_key.as_ref() == Some(session) {
            self.publish_inbox();
        }
    }

    /// Applies an inbox read or delivery mutation.
    pub(super) fn complete_inbox(&mut self, completion: Completion) {
        match completion {
            Completion::InboxLoad {
                epoch,
                session,
                ticket,
                completion,
                result,
            } => {
                if epoch != self.connection.epoch {
                    // The requester may have stopped waiting; a lost reply is not an error.
                    drop(completion.send(InboxOutcome::Unavailable {
                        reason: "connection changed before the inbox was read".into(),
                    }));
                    return;
                }
                let binding = self.binding_for(&session);
                let outcome = match self
                    .interactions
                    .inboxes
                    .finish(&session, epoch, ticket, binding, result)
                {
                    InboxFinish::Loaded { items } => {
                        self.clear_inbox_error();
                        InboxOutcome::Loaded {
                            items: items.to_vec(),
                        }
                    }
                    InboxFinish::Failed { error } => {
                        self.connection.last_error = Some(error.message.clone());
                        self.connection.inbox_error = Some(error.message.clone());
                        InboxOutcome::Unavailable {
                            reason: error.message,
                        }
                    }
                    InboxFinish::Superseded => InboxOutcome::Unavailable {
                        reason: "inbox target changed before the read completed".into(),
                    },
                };
                self.publish_inbox();
                self.publish();
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(outcome));
            }
            Completion::InboxMutation {
                epoch,
                session,
                inbox_id,
                delivery,
                completion,
                result,
            } => {
                if epoch != self.connection.epoch {
                    // The mutation was dispatched before the epoch changed,
                    // so it may have been applied; report Unknown, not
                    // Failed, so a caller does not blindly retry it.
                    // The requester may have stopped waiting; a lost reply is not an error.
                    drop(completion.send(InboxMutationOutcome::Unknown {
                        reason: "connection changed before the inbox mutation settled".into(),
                    }));
                    return;
                }
                let visible = self.sessions.active_key.as_ref() == Some(&session);
                let outcome = match result {
                    Ok(()) => {
                        self.interactions
                            .inboxes
                            .apply_delivery(&session, &inbox_id, delivery);
                        if visible {
                            self.publish_inbox();
                            // Task 6: promotion is a steer only after the server
                            // accepted the delivery change. Never background before.
                            if delivery == Some(Delivery::Steer) {
                                self.after_steer_admitted(
                                    session.clone(),
                                    SteerOrigin::Queued(inbox_id.clone()),
                                );
                            }
                        }
                        InboxMutationOutcome::Succeeded
                    }
                    Err(error) if error.kind.admission_unknown() => {
                        self.connection.last_error = Some(error.message.clone());
                        InboxMutationOutcome::Unknown {
                            reason: error.message,
                        }
                    }
                    Err(error) => {
                        self.connection.last_error = Some(error.message.clone());
                        InboxMutationOutcome::Failed {
                            reason: error.message,
                        }
                    }
                };
                self.publish();
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(outcome));
                if let Some(client) = self.connection.client.clone() {
                    self.request_inbox(client, session);
                }
            }
            _ => unreachable!("complete_inbox received another completion"),
        }
    }

    pub(super) fn load_inbox(
        &mut self,
        target: &OperationTarget,
        completion: oneshot::Sender<InboxOutcome>,
    ) {
        let unavailable = |reason: &str| InboxOutcome::Unavailable {
            reason: reason.into(),
        };
        if target.session().server() != self.config.server {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(unavailable("inbox belongs to another server")));
            return;
        }
        if let Some(block) = self.feature_block(target, harness_api::Feature::Inbox) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(unavailable(block.message())));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(unavailable("offline; the inbox cannot be read")));
            return;
        };
        let epoch = self.connection.epoch;
        let binding = self.binding_for(target.session());
        let session = target.session().clone();
        match self.interactions.inboxes.start(&session, epoch, binding) {
            InboxStart::Ready(items) => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(InboxOutcome::Loaded {
                    items: items.to_vec(),
                }));
                self.publish_inbox();
            }
            InboxStart::Pending => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(InboxOutcome::Loading));
            }
            InboxStart::Dispatch { ticket } => {
                let id = self.next_request();
                self.interactions.inboxes.set_request(&session, id);
                let mut settle = CallerSettlement::new(
                    completion,
                    InboxOutcome::Unavailable {
                        reason: "the inbox read was cancelled before dispatch".into(),
                    },
                    InboxOutcome::Unavailable {
                        reason: "connection changed before the inbox read was known".into(),
                    },
                );
                self.spawn_bulk_request(id, async move {
                    settle.mark_dispatched();
                    let result = super::bounded_request(client.inbox().list(&session)).await;
                    let completion = settle.take_sender();
                    Completion::InboxLoad {
                        epoch,
                        session,
                        ticket,
                        completion,
                        result,
                    }
                });
            }
        }
    }

    pub(super) fn mutate_inbox(
        &mut self,
        target: OperationTarget,
        inbox_id: MessageId,
        delivery: Option<Delivery>,
        completion: oneshot::Sender<InboxMutationOutcome>,
    ) {
        let failed = |reason: &str| InboxMutationOutcome::Failed {
            reason: reason.into(),
        };
        if target.session().server() != self.config.server {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed("inbox belongs to another server")));
            return;
        }
        if let Some(block) = self.feature_block(&target, harness_api::Feature::Inbox) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed(block.message())));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed("offline; the inbox was not changed")));
            return;
        };
        let epoch = self.connection.epoch;
        let session = target.session().clone();
        let id = self.next_request();
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(InboxMutationOutcome::LocalOverload {
                reason: "the local control queue is full; the inbox was not changed".into(),
            }));
            return;
        };
        let mut settle = CallerSettlement::new(
            completion,
            InboxMutationOutcome::Failed {
                reason: "the inbox mutation was cancelled before dispatch".into(),
            },
            InboxMutationOutcome::Unknown {
                reason: "connection changed before the inbox mutation was known".into(),
            },
        );
        self.spawn_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result = match delivery {
                Some(delivery) => {
                    super::bounded_request(
                        client.inbox().update_delivery(&target, &inbox_id, delivery),
                    )
                    .await
                }
                None => super::bounded_request(client.inbox().cancel(&target, &inbox_id)).await,
            };
            let completion = settle.take_sender();
            Completion::InboxMutation {
                epoch,
                session,
                inbox_id,
                delivery,
                completion,
                result,
            }
        });
    }
}

fn empty_inbox() -> Arc<[InboxUser]> {
    Arc::from(Vec::new())
}
