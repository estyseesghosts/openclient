//! The client-owned queue for harnesses without a server queue.
//!
//! Storage owns every transition; this decides when one entry may be sent. A
//! queue dispatches only when a person enqueued into it empty or resumed it on
//! this connection, the session is confirmed idle with nothing waiting on a
//! person, and no earlier dispatch is still waiting for its turn to end. A
//! restart, reconnect, account change, failure or interrupt therefore stops
//! it. Servers with their own queue are untouched.

use std::collections::HashMap;
use std::sync::Arc;

use harness_api::BackendError;
use harness_api::Delivery;
use harness_api::ErrorKind;
use harness_api::Feature;
use harness_api::PromptDraft;
use harness_api::PromptFileAttachment;
use harness_api::PromptMention;
use identity::ConnectionEpoch;
use identity::OperationTarget;
use identity::SessionKey;
use storage_redb::QueueChange;
use storage_redb::QueuePause;
use storage_redb::QueueRecord;
use storage_redb::QueueSettlement;
use storage_redb::QueuedFile;
use storage_redb::QueuedPrompt;
use storage_redb::StorageHandle;
use tokio::sync::oneshot;

use super::Actor;
use super::Completion;
use crate::commands::QueueRecallOutcome;
use crate::commands::QueueRequest;
use crate::snapshot::ClientQueue;
use crate::snapshot::SessionActivity;

/// What is known about each session's queue in this run.
#[derive(Default)]
pub(super) struct ClientQueues {
    records: HashMap<SessionKey, Arc<QueueRecord>>,
    /// Sessions a person let dispatch, on the connection they did it on.
    armed: HashMap<SessionKey, ConnectionEpoch>,
    /// Sessions with a dispatch task running, by request id, so a dead
    /// task's dispatch can be reaped by identity.
    sending: HashMap<SessionKey, super::RequestId>,
    /// Sessions whose last dispatch has not seen its turn end, and the
    /// connection it was dispatched on. A hold from an earlier connection
    /// cannot block a resumed queue on the new one.
    held: HashMap<SessionKey, ConnectionEpoch>,
    /// Sessions whose turn end already arrived as a terminal execution on
    /// the current connection, so a trailing idle event does not end the
    /// next dispatched turn a second time.
    ended_turns: HashMap<SessionKey, ConnectionEpoch>,
}

impl ClientQueues {
    fn cache(&mut self, session: SessionKey, record: QueueRecord) {
        let newer = self
            .records
            .get(&session)
            .is_none_or(|old| old.revision <= record.revision);
        if newer {
            self.records.insert(session, Arc::new(record));
        }
    }

    pub(super) fn view(&self, session: &SessionKey, epoch: ConnectionEpoch) -> Option<ClientQueue> {
        let record = Arc::clone(self.records.get(session)?);
        let unarmed = self.armed.get(session) != Some(&epoch);
        let paused = record.paused.or_else(|| {
            (unarmed && record.pending().next().is_some()).then_some(QueuePause::NotResumed)
        });
        Some(ClientQueue { record, paused })
    }

    /// Every queue now needs a person to resume it.
    pub(super) fn disarm_all(&mut self) {
        self.armed.clear();
    }

    pub(super) fn forget(&mut self, session: &SessionKey) {
        self.records.remove(session);
        self.armed.remove(session);
        self.held.remove(session);
        self.ended_turns.remove(session);
        self.sending.remove(session);
    }

    /// Releases sending and held markers owned by a dead dispatch task.
    pub(super) fn reap_request(&mut self, request: super::RequestId) -> bool {
        let sessions: Vec<SessionKey> = self
            .sending
            .iter()
            .filter_map(|(session, id)| (*id == request).then_some(session.clone()))
            .collect();
        for session in &sessions {
            self.sending.remove(session);
            self.held.remove(session);
        }
        !sessions.is_empty()
    }

    /// Test seam: arm and hold a queue as a live dispatch would,
    /// so event tests can observe whether a turn end paused it.
    #[cfg(test)]
    pub(super) fn arm_and_hold_for_test(&mut self, session: SessionKey, epoch: ConnectionEpoch) {
        self.armed.insert(session.clone(), epoch);
        self.held.insert(session, epoch);
    }

    /// Test seam: whether the queue is armed (not paused/stopped).
    #[cfg(test)]
    pub(super) fn is_armed_for_test(&self, session: &SessionKey) -> bool {
        self.armed.contains_key(session)
    }

    /// Test seam: whether a dispatch is still held awaiting its turn end.
    #[cfg(test)]
    pub(super) fn is_held_for_test(&self, session: &SessionKey) -> bool {
        self.held.contains_key(session)
    }
}

/// How one task left a queue.
pub(super) enum QueueDone {
    /// A request to move an exact queue entry to an unsent draft.
    Recall {
        reply: oneshot::Sender<QueueRecallOutcome>,
        result: Result<storage_redb::QueueRecall, storage_redb::StorageError>,
    },
    /// A person's request.
    Request {
        /// Whether it may let the queue dispatch, and on which connection.
        arm: Option<ConnectionEpoch>,
        reply: oneshot::Sender<Result<ClientQueue, String>>,
        result: Result<QueueRecord, String>,
    },
    /// A dispatch attempt. `sent` is false when nothing was claimed.
    Dispatch {
        epoch: ConnectionEpoch,
        sent: bool,
        /// Whether the harness accepted the prompt or a turn is running, so
        /// a turn end will follow.
        turn_follows: bool,
        result: Result<QueueRecord, String>,
    },
    /// A pause written after a turn ended badly.
    Paused { result: Result<QueueRecord, String> },
}

fn change_for(request: QueueRequest) -> Result<Option<QueueChange>, String> {
    Ok(match request {
        QueueRequest::Read => None,
        QueueRequest::Enqueue(draft) => {
            if !draft.agents.is_empty() {
                return Err("agent mentions cannot be queued".into());
            }
            Some(QueueChange::Add {
                text: draft.text,
                files: draft.files.into_iter().map(queued_file).collect(),
            })
        }
        QueueRequest::Edit { id, revision, text } => Some(QueueChange::Edit { id, revision, text }),
        QueueRequest::Remove { id, revision } => Some(QueueChange::Remove { id, revision }),
        QueueRequest::CancelPending { id, revision } => {
            Some(QueueChange::CancelPending { id, revision })
        }
        QueueRequest::Move { id, earlier } => Some(QueueChange::Move { id, earlier }),
        QueueRequest::MoveAtRevision {
            id,
            queue_revision,
            earlier,
        } => Some(QueueChange::MoveAtRevision {
            id,
            queue_revision,
            earlier,
        }),
        QueueRequest::Resume => Some(QueueChange::Resume),
    })
}

fn queued_file(file: PromptFileAttachment) -> QueuedFile {
    QueuedFile {
        uri: file.uri,
        name: file.name,
        mention: file
            .mention
            .map(|mention| (mention.start, mention.end, mention.text)),
    }
}

fn draft_of(prompt: &QueuedPrompt) -> PromptDraft {
    PromptDraft {
        text: prompt.text.clone(),
        // A turn that started meanwhile must refuse this, not be steered.
        delivery: Some(Delivery::Queue),
        files: prompt
            .files
            .iter()
            .map(|file| PromptFileAttachment {
                uri: file.uri.clone(),
                name: file.name.clone(),
                mention: file
                    .mention
                    .clone()
                    .map(|(start, end, text)| PromptMention { start, end, text }),
                ..PromptFileAttachment::default()
            })
            .collect(),
        agents: Vec::new(),
        resume: None,
    }
}

async fn update(
    storage: &StorageHandle,
    session: &SessionKey,
    change: Option<QueueChange>,
) -> Result<QueueRecord, String> {
    match storage
        .update_queue(session.server(), session.session().clone(), change)
        .await
    {
        Ok((record, Ok(()))) => Ok(record),
        Ok((_, Err(refusal))) => Err(refusal.to_string()),
        Err(error) => Err(format!("the queue could not be saved: {error}")),
    }
}

fn settlement(result: Result<String, BackendError>) -> QueueSettlement {
    match result {
        Ok(message) => QueueSettlement::Delivered(message),
        Err(error) if error.kind == ErrorKind::Busy => QueueSettlement::Busy,
        Err(error) if error.kind.admission_unknown() => QueueSettlement::Unknown,
        Err(error) => QueueSettlement::Refused(error.message),
    }
}

impl Actor {
    /// Whether this connection needs the client to hold queued prompts.
    fn queues_locally(&self) -> bool {
        self.connection
            .client
            .as_ref()
            .is_some_and(|client| !client.supports(Feature::Inbox))
    }

    pub(super) fn recall_local_queue(
        &mut self,
        target: &OperationTarget,
        draft_scope: String,
        entry: u64,
        revision: u64,
        reply: oneshot::Sender<QueueRecallOutcome>,
    ) {
        let unavailable = |reason: &str| QueueRecallOutcome::Unavailable(reason.to_owned());
        if let Some(block) = self.action_block(target) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(reply.send(unavailable(block.message())));
            return;
        }
        if !self.queues_locally() {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(reply.send(unavailable("this server keeps its own queue")));
            return;
        }
        let Some(storage) = self.storage.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(reply.send(unavailable("there is no local storage to recall into")));
            return;
        };
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(reply.send(unavailable("the local control queue is full")));
            return;
        };
        let id = self.next_request();
        let session = target.session().clone();
        self.spawn_durable_scenario_request(id, slot, async move {
            let result = storage
                .recall_queued_prompt(session.clone(), draft_scope, entry, revision)
                .await;
            Completion::Queue {
                session,
                done: Box::new(QueueDone::Recall { reply, result }),
            }
        });
    }

    pub(super) fn queue_request(
        &mut self,
        target: &OperationTarget,
        request: QueueRequest,
        reply: oneshot::Sender<Result<ClientQueue, String>>,
    ) {
        let session = target.session().clone();
        if let Some(block) = self.action_block(target) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(reply.send(Err(block.message().to_owned())));
            return;
        }
        if !self.queues_locally() {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(reply.send(Err("this server keeps its own queue".into())));
            return;
        }
        let Some(storage) = self.storage.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(reply.send(Err("there is no local storage to queue in".into())));
            return;
        };
        let resumes = matches!(request, QueueRequest::Resume);
        let adds = matches!(request, QueueRequest::Enqueue(_));
        let change = match change_for(request) {
            Ok(change) => change,
            Err(reason) => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(reply.send(Err(reason)));
                return;
            }
        };
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(reply.send(Err("the local control queue is full".into())));
            return;
        };
        let epoch = self.connection.epoch;
        let sending = self.queues.sending.contains_key(&session);
        let id = self.next_request();
        let key = session.clone();
        self.spawn_durable_scenario_request(id, slot, async move {
            let result = async {
                if !sending {
                    update(&storage, &key, Some(QueueChange::Recover)).await?;
                }
                update(&storage, &key, change).await
            }
            .await;
            // Adding to an empty queue is a request to send it in turn.
            let first = adds
                && result
                    .as_ref()
                    .is_ok_and(|record| record.pending().count() == 1);
            Completion::Queue {
                session: key,
                done: Box::new(QueueDone::Request {
                    arm: (resumes || first).then_some(epoch),
                    reply,
                    result,
                }),
            }
        });
    }

    /// Sends the front entry when everything that must be true is.
    pub(super) fn dispatch_queued(&mut self, session: &SessionKey) {
        let epoch = self.connection.epoch;
        if self.queues.armed.get(session) != Some(&epoch)
            || self.queues.sending.contains_key(session)
            || self.queues.held.get(session) == Some(&epoch)
            || !self.queues_locally()
        {
            return;
        }
        let waiting = self
            .queues
            .records
            .get(session)
            .is_some_and(|record| record.paused.is_none() && record.pending().next().is_some());
        let idle =
            self.sessions.all.iter().any(|summary| {
                &summary.key == session && summary.activity == SessionActivity::Idle
            });
        let asking = self
            .interactions
            .permissions
            .iter()
            .any(|view| !view.stale && view.target.session() == session)
            || self
                .interactions
                .forms
                .iter()
                .any(|view| !view.stale && view.target.session() == session);
        if !waiting || !idle || asking || self.requires_reconciliation_for(session) {
            return;
        }
        let (Some(client), Some(storage)) = (self.connection.client.clone(), self.storage.clone())
        else {
            return;
        };
        let Some(slot) = self.admit_scenario() else {
            return;
        };
        let target = OperationTarget::new(session.clone(), self.binding_for(session), epoch);
        self.queues.held.insert(session.clone(), epoch);
        let id = self.next_request();
        self.queues.sending.insert(session.clone(), id);
        let key = session.clone();
        self.spawn_durable_scenario_request(id, slot, async move {
            let mut sent = false;
            let mut turn_follows = false;
            let result = async {
                let record = update(&storage, &key, Some(QueueChange::Claim)).await?;
                let Some(prompt) = record.claimed() else {
                    return Ok(record);
                };
                sent = true;
                let answer = client
                    .send_prompt(&target, &draft_of(prompt))
                    .await
                    .map(|inbox| inbox.id.as_str().to_owned());
                let settlement = settlement(answer);
                turn_follows = matches!(
                    settlement,
                    QueueSettlement::Delivered(_) | QueueSettlement::Busy
                );
                let change = QueueChange::Settle {
                    id: prompt.id,
                    settlement,
                };
                update(&storage, &key, Some(change)).await
            }
            .await;
            Completion::Queue {
                session: key,
                done: Box::new(QueueDone::Dispatch {
                    epoch,
                    sent,
                    turn_follows,
                    result,
                }),
            }
        });
    }

    pub(super) fn complete_queue(&mut self, session: &SessionKey, done: QueueDone) {
        let mut recall = None;
        match done {
            QueueDone::Recall { reply, result } => {
                let outcome = match result {
                    Ok(Ok((record, draft))) => {
                        self.queues.cache(session.clone(), record);
                        QueueRecallOutcome::Recalled(draft)
                    }
                    Ok(Err(refusal)) => QueueRecallOutcome::Refused(refusal),
                    Err(error) => QueueRecallOutcome::Unavailable(error.to_string()),
                };
                recall = Some((reply, outcome));
            }
            QueueDone::Request { arm, reply, result } => {
                let answer = result.map(|record| {
                    self.queues.cache(session.clone(), record);
                    if let Some(epoch) = arm {
                        self.queues.armed.insert(session.clone(), epoch);
                    }
                });
                let answer = answer.and_then(|()| {
                    self.queues
                        .view(session, self.connection.epoch)
                        .ok_or_else(|| "the queue is unavailable".into())
                });
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(reply.send(answer));
            }
            QueueDone::Dispatch {
                epoch,
                sent,
                turn_follows,
                result,
            } => {
                self.queues.sending.remove(session);
                if (!sent || !turn_follows)
                    && self.queues.held.get(session) == Some(&epoch)
                {
                    self.queues.held.remove(session);
                }
                match result {
                    Ok(record) => self.queues.cache(session.clone(), record),
                    Err(reason) => {
                        // The claim may be on disk; it is recovered as unknown.
                        self.queues.armed.remove(session);
                        self.connection.last_error = Some(reason);
                    }
                }
            }
            QueueDone::Paused { result } => match result {
                Ok(record) => self.queues.cache(session.clone(), record),
                Err(reason) => self.connection.last_error = Some(reason),
            },
        }
        self.publish();
        if let Some((reply, outcome)) = recall {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(reply.send(outcome));
        }
        self.dispatch_queued(session);
    }

    /// A turn ended. Only success lets the queue continue.
    pub(super) fn queue_turn_ended(&mut self, session: &SessionKey, stopped: Option<QueuePause>) {
        self.queues
            .ended_turns
            .insert(session.clone(), self.connection.epoch);
        self.finish_turn(session, stopped);
    }

    /// An idle event ends a turn only when no terminal execution already did.
    ///
    /// Harnesses that report both send the idle event right after the
    /// execution event; the execution handler may already have dispatched
    /// the next queued prompt, whose hold must survive that trailing idle.
    pub(super) fn queue_session_idle(&mut self, session: &SessionKey) {
        if self.queues.ended_turns.get(session) == Some(&self.connection.epoch) {
            self.queues.ended_turns.remove(session);
            return;
        }
        self.finish_turn(session, None);
    }

    fn finish_turn(&mut self, session: &SessionKey, stopped: Option<QueuePause>) {
        self.queues.held.remove(session);
        match stopped {
            Some(reason) => self.stop_queue(session, reason),
            None => self.dispatch_queued(session),
        }
    }

    /// Stops a queue at once, then records why.
    pub(super) fn stop_queue(&mut self, session: &SessionKey, reason: QueuePause) {
        self.queues.armed.remove(session);
        if !self.queues_locally() {
            return;
        }
        let Some(storage) = self.storage.clone() else {
            return;
        };
        let Some(slot) = self.admit_urgent() else {
            return;
        };
        let id = self.next_request();
        let key = session.clone();
        self.spawn_urgent_request(id, slot, async move {
            let result = update(&storage, &key, Some(QueueChange::Pause(reason))).await;
            Completion::Queue {
                session: key,
                done: Box::new(QueueDone::Paused { result }),
            }
        });
    }
}
