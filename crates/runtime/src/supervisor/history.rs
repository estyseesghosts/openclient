//! Conversation history loading, older pages and session reloads.

use super::{
    Actor, CallerSettlement, Completion, ConnectionEpoch, Input, OlderHistoryFlight, RequestId,
};
use crate::commands::HistoryOutcome;
use crate::commands::HistoryRefreshOutcome;
use conversations::SnapshotOutcome;
use harness_api::BackendError;
use harness_api::Connection;
use harness_api::HistoryQuery;
use harness_api::PageOrder;
use identity::MessageId;
use identity::MessageKey;
use identity::OperationTarget;
use identity::SessionKey;
use projection::Projection;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

const MAX_HISTORY_RETRIES: u8 = 3;
const MAX_HISTORY_CURSOR_BYTES: usize = 4096;

fn valid_history_cursor(cursor: &str) -> bool {
    !cursor.is_empty()
        && cursor.len() <= MAX_HISTORY_CURSOR_BYTES
        && !cursor.chars().any(char::is_control)
}

/// Whether two published row sequences represent the same visible transcript.
///
/// A fresh projection rebuilds every `Arc`, so pointer identity is too strict
/// after a full reload. The stable item id and content revision are what
/// presentation observes, so an identical re-fetch keeps the existing rows and
/// does not bump the transcript revision.
fn same_transcript(left: &projection::TranscriptRows, right: &projection::TranscriptRows) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right.iter())
            .all(|(a, b)| a.id == b.id && a.content_rev == b.content_rev)
}

/// Message-page sizes, largest first, when a JSON body crosses the transport
/// budget.
///
/// A page read is idempotent, so narrowing it is safe. The first page that fits
/// wins and its cursor drives `LoadOlderHistory`. A single message larger than
/// the budget still fails instead of being truncated.
const HISTORY_PAGE_LIMITS: [u32; 8] = [200, 100, 50, 25, 10, 5, 2, 1];

/// One message read.
pub(super) struct MessagePageRead {
    history: harness_api::DecodedHistory,
    next: Option<String>,
}

impl MessagePageRead {
    /// Whether the server has rows past this page in the cursor's direction.
    /// Adapters report a cursor only when more rows may exist.
    fn has_more(&self) -> bool {
        self.next.is_some()
    }
}

#[cfg(test)]
impl MessagePageRead {
    /// A page with no rows and no further cursor.
    pub(super) fn empty() -> Self {
        Self {
            history: harness_api::DecodedHistory::default(),
            next: None,
        }
    }
}

async fn list_message_page_bounded(
    client: Arc<dyn Connection>,
    session: SessionKey,
    cursor: Option<String>,
) -> Result<MessagePageRead, BackendError> {
    list_message_page_bounded_with_timeout(client, session, cursor, super::ACTOR_NETWORK_TIMEOUT)
        .await
}

async fn list_message_page_bounded_with_timeout(
    client: Arc<dyn Connection>,
    session: SessionKey,
    cursor: Option<String>,
    timeout: Duration,
) -> Result<MessagePageRead, BackendError> {
    let mut oversize = None;
    for limit in HISTORY_PAGE_LIMITS {
        let query = HistoryQuery {
            limit: Some(limit),
            order: Some(PageOrder::Descending),
            cursor: cursor.clone(),
        };
        // Bound each attempt like every other actor network read: a hung
        // adapter must settle and release its bulk permit instead of
        // holding the history tail reservation indefinitely.
        match tokio::time::timeout(timeout, client.history(&session, &query)).await {
            Ok(Ok(page)) => {
                let history = page.records.into_iter().collect();
                return Ok(MessagePageRead {
                    history,
                    next: page.next,
                });
            }
            Ok(Err(error)) if error.too_large => oversize = Some(error),
            Ok(Err(error)) => return Err(error),
            Err(_) => {
                return Err(BackendError::new(
                    harness_api::ErrorKind::Timeout,
                    "reading session history timed out",
                ));
            }
        }
    }
    Err(oversize.unwrap_or_else(|| BackendError::decode("history page could not be read")))
}

impl Actor {
    pub(super) async fn load_session(
        &mut self,
        key: SessionKey,
        inputs: &mut mpsc::Receiver<Input>,
    ) {
        if key.server() != self.config.server {
            self.connection.last_error =
                Some("refused a session belonging to another server".into());
            self.publish();
            return;
        }
        let same_session = self.conversation.view().is_some_and(|view| view.key == key);
        if !same_session {
            // Conversation data is bound to its owning session. The previous
            // detailed view is retained under its qualified key; never relabel
            // it or discard session-owned shell polling for the new key.
            self.clear_background_intent();
        }
        let seed = if same_session {
            self.conversation
                .view()
                .map_or(0, |view| view.cache_sequence)
        } else {
            0
        };
        let left = self
            .sessions
            .active_key
            .replace(key.clone())
            .filter(|left| *left != key);
        if let Some(left) = left {
            self.release_unwatched(&left);
        }
        // Opening a view changes its read lifetime, not the authoritative
        // project/location binding captured by operation targets.
        let epoch = self.connection.epoch;
        let binding = self.binding_for(&key);
        let view = self.conversation.acquire(key.clone(), epoch, binding);
        let view_generation = view.generation;
        if self.ledger.is_dirty(&key) {
            view.history_error = Some("missed session events; history needs reconciliation".into());
        }
        self.ledger.mark_materialized(&key);
        view.persisted_messages.clear();
        view.enqueued_messages.clear();
        view.committed_messages.clear();
        view.cache_sequence = seed;
        self.publish_inbox();

        if let Some(storage) = self.storage.clone() {
            // The cache-sequence read decodes the session's cached transcript,
            // so it runs off the actor loop like every other storage wait. The
            // rest of the open continues from its completion, keeping the same
            // order of applied state.
            let id = self.next_request();
            let session = key.clone();
            self.spawn_internal_request(id, async move {
                let result = match tokio::time::timeout(
                    super::ACTOR_STORAGE_TIMEOUT,
                    storage.latest_message_revision(session.server(), session.session().clone()),
                )
                .await
                {
                    Ok(Ok(latest)) => Ok(latest),
                    Ok(Err(error)) => Err(format!("could not read the cache sequence: {error}")),
                    Err(_) => Err("reading the cache sequence timed out".into()),
                };
                Completion::CacheSequence {
                    epoch,
                    session,
                    generation: view_generation,
                    seed,
                    result,
                }
            });
            return;
        }
        self.finish_load_session(key, epoch, view_generation, inputs)
            .await;
    }

    /// Continues a session open once its cache sequence (when any) is known.
    pub(super) async fn finish_load_session(
        &mut self,
        key: SessionKey,
        epoch: ConnectionEpoch,
        view_generation: identity::ViewGeneration,
        inputs: &mut mpsc::Receiver<Input>,
    ) {
        if epoch != self.connection.epoch
            || self.sessions.active_key.as_ref() != Some(&key)
            || self
                .conversation
                .view_for(&key)
                .is_none_or(|view| view.generation != view_generation)
        {
            return;
        }
        if let Some(location) = self
            .sessions
            .all
            .iter()
            .find(|summary| summary.key == key)
            .map(|summary| summary.location.clone())
        {
            self.refresh_models(location.clone());
            self.refresh_agents(location.clone());
            self.refresh_commands(location.clone());
            self.refresh_skills(location);
        }
        self.reload_active(inputs).await;
        self.publish();
    }

    /// Applies a finished cache-sequence read and continues the session open.
    pub(super) async fn complete_cache_sequence(
        &mut self,
        completion: Completion,
        inputs: &mut mpsc::Receiver<Input>,
    ) {
        let Completion::CacheSequence {
            epoch,
            session,
            generation,
            seed,
            result,
        } = completion
        else {
            unreachable!("complete_cache_sequence received another completion");
        };
        if epoch != self.connection.epoch {
            return;
        }
        let current = self
            .conversation
            .view_for_mut(&session)
            .filter(|view| view.generation == generation);
        let Some(view) = current else {
            return;
        };
        match result {
            Ok(latest) => view.cache_sequence = seed.max(latest),
            Err(message) => self.connection.last_error = Some(message),
        }
        self.finish_load_session(session, epoch, generation, inputs)
            .await;
    }

    pub(super) async fn reload_active(&mut self, _inputs: &mut mpsc::Receiver<Input>) {
        let Some(key) = self.sessions.active_key.clone() else {
            self.conversation.release();
            return;
        };
        let epoch = self.connection.epoch;
        let binding = self.binding_for(&key);
        self.conversation.acquire(key.clone(), epoch, binding);
        self.ledger.mark_materialized(&key);

        let Some(client) = self.connection.client.clone() else {
            // Offline. Keep the same session's last successful conversation,
            // but publish nothing for a session that has never been loaded.
            return;
        };

        self.request_inbox(client.clone(), key.clone());
        self.request_goal(key.clone());
        // The detail subscription that precedes a selection has already asked
        // for this session's job list; a second request would only queue a
        // repeat of it behind the in-flight read.
        if !self.jobs.in_flight.contains_key(&key) {
            self.request_jobs(key.clone());
        }
        self.request_history_tail(key);
    }

    pub(super) fn request_history_tail(&mut self, session: SessionKey) {
        if let Some(view) = self.conversation.view_for(&session) {
            if self.requests.history_tails.contains_key(&session) {
                // A read for a view that never loaded is already the first
                // page this open needs; only a loaded view wants a refresh.
                if view.history_loaded {
                    self.requests.history_dirty.insert(session);
                }
                return;
            }
        } else if self.requests.history_tails.contains_key(&session) {
            self.requests.history_dirty.insert(session);
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            return;
        };
        let Some(view) = self.conversation.view_for(&session) else {
            return;
        };
        let epoch = self.connection.epoch;
        let binding = self.binding_for(&session);
        let generation = view.generation;
        let ticket = view.store.snapshot_ticket();
        let id = self.next_request();
        self.requests.history_tails.insert(session.clone(), id);
        let request_session = session;
        let read = async move {
            let result = list_message_page_bounded(client, request_session.clone(), None).await;
            Completion::HistoryTail {
                epoch,
                binding,
                session: request_session,
                generation,
                ticket,
                result,
            }
        };
        // The transcript's own page must not queue behind catalog, location
        // and pending-input sweeps that share the bulk pool. Fall back to the
        // bulk pool only when the urgent pool has no free slot.
        match self.admit_urgent() {
            Some(slot) => self.spawn_urgent_request(id, slot, read),
            None => self.spawn_bulk_request(id, read),
        }
    }

    /// Reads one stale message alone and folds it into its resident view.
    ///
    /// One read per message is in flight at a time; a newer stale notice for
    /// the same message queues exactly one follow-up read after it. A session
    /// without a resident view is marked dirty so the next acquire reconciles
    /// it.
    pub(super) fn request_message_read(&mut self, session: SessionKey, message: MessageId) {
        let key = MessageKey::new(session.clone(), message.clone());
        if self.requests.message_reads.contains_key(&key) {
            self.requests.message_reads_dirty.insert(key);
            return;
        }
        let Some(view) = self.conversation.view_for(&session) else {
            self.ledger.mark_dirty(&session);
            return;
        };
        let Some(client) = self.connection.client.clone() else {
            return;
        };
        let epoch = self.connection.epoch;
        let binding = self.binding_for(&session);
        let generation = view.generation;
        let ticket = view.store.snapshot_ticket();
        let id = self.next_request();
        self.requests.message_reads.insert(key.clone(), id);
        let request_session = session;
        self.spawn_bulk_request(id, async move {
            let result = super::bounded_request(client.message(&key)).await;
            Completion::StaleMessage {
                epoch,
                binding,
                session: request_session,
                generation,
                message,
                ticket,
                result,
            }
        });
    }

    /// Folds one single-message read into its view, or falls back to the
    /// session history refresh when the read cannot be applied.
    pub(super) fn complete_stale_message(&mut self, id: RequestId, completion: Completion) {
        let Completion::StaleMessage {
            epoch,
            binding,
            session,
            generation,
            message,
            ticket,
            result,
        } = completion
        else {
            unreachable!("complete_stale_message received another completion");
        };
        let key = MessageKey::new(session.clone(), message.clone());
        if self.requests.message_reads.get(&key) != Some(&id) {
            return;
        }
        self.requests.message_reads.remove(&key);
        let dirty = self.requests.message_reads_dirty.remove(&key);
        let current = self
            .conversation
            .view_for(&session)
            .is_some_and(|view| view.generation == generation && view.binding == binding);
        if epoch != self.connection.epoch || binding != self.binding_for(&session) || !current {
            if dirty {
                self.request_message_read(session, message);
            }
            return;
        }
        let mut fallback = false;
        match result {
            Ok(harness_api::HistoryRecord::Entry(entry)) => {
                let item = entry.item().clone();
                let outcome = {
                    let Some(view) = self.conversation.view_for_mut(&session) else {
                        return;
                    };
                    if view.store.message(&item).is_none() {
                        None
                    } else {
                        Some(view.store.insert_authoritative(ticket, *entry, None))
                    }
                };
                match outcome {
                    None => fallback = true,
                    Some(Ok(true)) => {
                        self.refresh_projection_for(&session);
                        self.persist_message_for(&session, &item);
                        self.publish();
                    }
                    Some(Ok(false)) => {
                        if self
                            .conversation
                            .view_for(&session)
                            .is_some_and(|view| view.store.requires_reconciliation())
                        {
                            fallback = true;
                        }
                    }
                    Some(Err(error)) => {
                        self.connection.last_error = Some(error.to_string());
                        fallback = true;
                    }
                }
            }
            Ok(harness_api::HistoryRecord::Diagnostic(diagnostic)) => {
                if let Some(view) = self.conversation.view_for_mut(&session) {
                    view.store.record_diagnostics([diagnostic]);
                    self.publish();
                }
            }
            Err(_) => fallback = true,
        }
        if fallback {
            // The history refresh covers every stale notice queued behind
            // this failed read.
            self.request_history_tail(session);
            return;
        }
        if dirty {
            self.request_message_read(session, message);
        }
    }

    /// Refresh one already resident view without changing the selected route.
    pub(super) fn refresh_session_history(
        &mut self,
        target: &OperationTarget,
    ) -> HistoryRefreshOutcome {
        if let Some(block) = self.action_block(target) {
            return match block {
                super::ActionBlock::ForeignServer => HistoryRefreshOutcome::ForeignServer,
                super::ActionBlock::UnknownSession => HistoryRefreshOutcome::UnknownSession,
                super::ActionBlock::StaleTarget => HistoryRefreshOutcome::StaleTarget,
                super::ActionBlock::Offline | super::ActionBlock::Unsupported => {
                    HistoryRefreshOutcome::Offline
                }
            };
        }
        let Some(view) = self.conversation.view_for(target.session()) else {
            return HistoryRefreshOutcome::NotResident;
        };
        if view.binding != target.expected_binding() || view.epoch != target.expected_connection() {
            return HistoryRefreshOutcome::StaleTarget;
        }
        self.request_history_tail(target.session().clone());
        HistoryRefreshOutcome::Scheduled
    }

    fn schedule_history_retry(
        &mut self,
        session: SessionKey,
        epoch: ConnectionEpoch,
        binding: identity::BindingRevision,
        generation: identity::ViewGeneration,
        attempt: u8,
    ) {
        let delay_ms =
            250u64.saturating_mul(2u64.saturating_pow(u32::from(attempt.saturating_sub(1))));
        let id = self.next_request();
        self.requests
            .history_retry_attempts
            .insert(session.clone(), attempt);
        self.requests.history_tails.insert(session.clone(), id);
        self.spawn_internal_request(id, async move {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            Completion::HistoryRetry {
                epoch,
                binding,
                session,
                generation,
                attempt,
            }
        });
    }

    fn schedule_older_history_retry(
        &mut self,
        session: SessionKey,
        epoch: ConnectionEpoch,
        binding: identity::BindingRevision,
        generation: identity::ViewGeneration,
        cursor: String,
        attempt: u8,
    ) {
        let delay_ms =
            250u64.saturating_mul(2u64.saturating_pow(u32::from(attempt.saturating_sub(1))));
        let id = self.next_request();
        if let Some(flight) = self.requests.history_older.get_mut(&session) {
            flight.request = id;
            flight.retries = attempt;
        }
        self.spawn_internal_request(id, async move {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            Completion::HistoryOlderRetry {
                epoch,
                binding,
                session,
                generation,
                cursor,
                attempt,
            }
        });
    }

    /// Loads one older page of the active conversation.
    pub(super) fn load_older(
        &mut self,
        target: &OperationTarget,
        completion: oneshot::Sender<HistoryOutcome>,
    ) {
        let unavailable = |reason: &str| HistoryOutcome::Unavailable {
            reason: reason.into(),
        };
        if target.session().server() != self.config.server {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(unavailable("history target belongs to another server")));
            return;
        }
        let Some(view) = self.conversation.view_for(target.session()) else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(unavailable("history target is not materialized")));
            return;
        };
        if target.expected_connection() != self.connection.epoch
            || target.expected_binding() != self.binding_for(target.session())
            || view.binding != target.expected_binding()
        {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(unavailable("history target is stale; reselect the session")));
            return;
        }
        if view.history_complete {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(HistoryOutcome::Exhausted));
            return;
        }
        let Some(cursor) = view.history_cursor.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(unavailable("no older history cursor")));
            return;
        };
        if !valid_history_cursor(&cursor) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(unavailable("history cursor is malformed")));
            return;
        }
        let generation = view.generation;
        let ticket = view.store.snapshot_ticket();
        let binding = target.expected_binding();
        if let Some(flight) = self.requests.history_older.get_mut(target.session()) {
            if flight.cursor == cursor {
                flight.waiters.push(completion);
            } else {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(unavailable("a different history cursor is already loading")));
            }
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(unavailable("server is offline")));
            return;
        };
        let id = self.next_request();
        self.requests.history_older.insert(
            target.session().clone(),
            OlderHistoryFlight {
                request: id,
                cursor: cursor.clone(),
                completion: None,
                waiters: Vec::new(),
                retries: 0,
            },
        );
        let epoch = self.connection.epoch;
        let session = target.session().clone();
        let request_cursor = cursor.clone();
        let mut settle = CallerSettlement::new(
            completion,
            HistoryOutcome::Unavailable {
                reason: "the history page was cancelled before dispatch".into(),
            },
            HistoryOutcome::Unavailable {
                reason: "connection changed before the history page was known".into(),
            },
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result = list_message_page_bounded(client, session.clone(), Some(cursor)).await;
            let completion = settle.take_sender();
            Completion::HistoryOlder {
                epoch,
                binding,
                session,
                generation,
                cursor: request_cursor,
                ticket,
                completion: Some(completion),
                result,
            }
        });
    }

    /// Applies a history completion and keeps the active transcript coherent.
    pub(super) fn complete_history(
        &mut self,
        id: RequestId,
        completion: Completion,
        inputs: &mut mpsc::Receiver<Input>,
    ) {
        match completion {
            Completion::HistoryTail {
                epoch,
                binding,
                session,
                generation,
                ticket,
                result,
            } => {
                if self.requests.history_tails.get(&session) != Some(&id) {
                    return;
                }
                let materialized = self
                    .conversation
                    .view_for(&session)
                    .is_some_and(|view| view.generation == generation && view.binding == binding);
                if epoch != self.connection.epoch
                    || binding != self.binding_for(&session)
                    || !materialized
                {
                    self.requests.history_tails.remove(&session);
                    // A discarded read leaves an unloaded view without its
                    // first page, so it must be read again even when nothing
                    // marked it dirty.
                    let unloaded = self
                        .conversation
                        .view_for(&session)
                        .is_some_and(|view| !view.history_loaded);
                    if self.requests.history_dirty.remove(&session) || unloaded {
                        self.request_history_tail(session);
                    }
                    return;
                }
                self.absorb_queued_events(inputs);
                self.requests.history_tails.remove(&session);
                let mut retryable_failure = false;
                let mut history_succeeded = false;
                match result {
                    Ok(read) => {
                        history_succeeded = true;
                        // A repaired stream must not leave its rejection
                        // notice behind: the follow-up tail proved the
                        // canonical history, so the stale diagnostic clears.
                        // `history_error` stays until reconciliation finishes
                        // (handled below), as before.
                        if self
                            .connection
                            .last_error
                            .as_deref()
                            .is_some_and(|text| text.starts_with("conversation update rejected"))
                        {
                            self.connection.last_error = None;
                        }
                        self.requests.history_retry_attempts.remove(&session);
                        let more = read.has_more();
                        let next = read.next.clone();
                        let cursor_valid = next.as_deref().is_none_or(valid_history_cursor);
                        let mut history = read.history;
                        history.entries.reverse();
                        let mcp_names: Vec<String> = self
                            .catalogs
                            .mcp_servers
                            .iter()
                            .filter(|server| server.status.is_connected())
                            .map(|server| server.name.clone())
                            .collect();
                        let mut projection = None;
                        let mut already_loaded = false;
                        if let Some(view) = self.conversation.view_for_mut(&session) {
                            already_loaded = view.history_loaded;
                            view.store.record_diagnostics(history.diagnostics);
                            match view.store.apply_snapshot(ticket, history.entries) {
                                // A page that overlaps live events keeps the newer
                                // local rows. That is ordinary while a turn streams,
                                // not a connection problem.
                                Ok(
                                    SnapshotOutcome::Applied
                                    | SnapshotOutcome::MergedWithNewerLocalState,
                                ) => {}
                                Err(error) => {
                                    self.connection.last_error =
                                        Some(format!("history page rejected: {error}"));
                                    self.requests.history_dirty.insert(session.clone());
                                }
                            }
                            let mut built = Projection::new(session.clone());
                            built.set_mcp_servers(mcp_names.iter().map(String::as_str));
                            built.refresh(&view.store);
                            projection = Some(built);
                        }
                        if let Some(projection) = projection {
                            let next_items =
                                projection::TranscriptRows::from_items(projection.items());
                            if let Some(view) = self.conversation.view_for_mut(&session) {
                                if !same_transcript(&view.items, &next_items) {
                                    view.items = next_items;
                                }
                                view.projection = Some(projection);
                                if !already_loaded {
                                    view.history_cursor = next.filter(|_| more && cursor_valid);
                                    view.history_complete = !more || !cursor_valid;
                                }
                                view.history_loaded = true;
                                view.history_error = if !cursor_valid {
                                    Some("server returned a malformed history cursor".into())
                                } else if self.requests.history_dirty.contains(&session) {
                                    Some("history changed during reconciliation".into())
                                } else {
                                    None
                                };
                            }
                            self.ledger.mark_materialized(&session);
                            if !self.requests.history_dirty.contains(&session) {
                                self.ledger.clear_dirty(&session);
                                // This read covers every deferred transcript change
                                // for the session, so its live state may publish.
                                // A read that a newer event dirtied releases later.
                                self.live.take_held(&session);
                            }
                            self.persist_messages_for(&session);
                        }
                        // Reconciliation can prove the run ended even if the
                        // idle event was missed; a finished run has no next
                        // shell to background.
                        if !self
                            .sessions
                            .all
                            .iter()
                            .any(|summary| summary.key == session && summary.busy)
                        {
                            self.clear_background_intent();
                        }
                    }
                    Err(error) => {
                        // A failed request is not an empty page. A session that
                        // never loaded stays hidden; a loaded one keeps its
                        // last successful transcript.
                        self.connection.last_error = Some(error.message.clone());
                        if let Some(view) = self.conversation.view_for_mut(&session) {
                            view.history_error = Some(error.message.clone());
                        }
                        retryable_failure = error.kind.retryable_read();
                    }
                }
                if retryable_failure {
                    let attempt = self
                        .requests
                        .history_retry_attempts
                        .get(&session)
                        .copied()
                        .unwrap_or_default();
                    if attempt < MAX_HISTORY_RETRIES {
                        self.schedule_history_retry(
                            session.clone(),
                            epoch,
                            binding,
                            generation,
                            attempt + 1,
                        );
                    } else {
                        self.requests.history_retry_attempts.remove(&session);
                    }
                } else if !history_succeeded {
                    self.requests.history_retry_attempts.remove(&session);
                }
                if let Some(client) = self.connection.client.clone() {
                    self.spawn_pending(client, session.clone());
                }
                self.publish();
                if !self.requests.history_tails.contains_key(&session)
                    && self.requests.history_dirty.remove(&session)
                {
                    self.request_history_tail(session);
                }
            }
            Completion::HistoryRetry {
                epoch,
                binding,
                session,
                generation,
                attempt,
            } => {
                if self.requests.history_tails.get(&session) != Some(&id) {
                    return;
                }
                self.requests.history_tails.remove(&session);
                let current = self
                    .conversation
                    .view_for(&session)
                    .is_some_and(|view| view.generation == generation && view.binding == binding);
                if epoch == self.connection.epoch
                    && binding == self.binding_for(&session)
                    && current
                    && self.requests.history_retry_attempts.get(&session) == Some(&attempt)
                {
                    // This next tail is the reconciliation for all dirty
                    // hints observed before it starts. New events arriving
                    // after the request is installed will set the hint again.
                    self.requests.history_dirty.remove(&session);
                    self.request_history_tail(session);
                } else if self.requests.history_dirty.remove(&session) {
                    self.request_history_tail(session);
                }
            }
            Completion::HistoryOlderRetry {
                epoch,
                binding,
                session,
                generation,
                cursor,
                attempt,
            } => {
                let Some(flight) = self.requests.history_older.get(&session) else {
                    return;
                };
                if flight.request != id || flight.cursor != cursor || flight.retries != attempt {
                    return;
                }
                let materialized = self.conversation.view_for(&session).is_some_and(|view| {
                    view.generation == generation
                        && view.binding == binding
                        && view.history_cursor.as_ref() == Some(&cursor)
                });
                if epoch != self.connection.epoch
                    || binding != self.binding_for(&session)
                    || !materialized
                {
                    let flight = self
                        .requests
                        .history_older
                        .remove(&session)
                        .expect("validated older history flight");
                    let outcome = HistoryOutcome::Unavailable {
                        reason: "history target changed".into(),
                    };
                    if let Some(completion) = flight.completion {
                        // The requester may have stopped waiting; a lost reply is not an error.
                        drop(completion.send(outcome.clone()));
                    }
                    for waiter in flight.waiters {
                        // The requester may have stopped waiting; a lost reply is not an error.
                        drop(waiter.send(outcome.clone()));
                    }
                    return;
                }
                let Some(client) = self.connection.client.clone() else {
                    let flight = self
                        .requests
                        .history_older
                        .remove(&session)
                        .expect("validated older history flight");
                    let outcome = HistoryOutcome::Unavailable {
                        reason: "server is offline".into(),
                    };
                    if let Some(completion) = flight.completion {
                        // The requester may have stopped waiting; a lost reply is not an error.
                        drop(completion.send(outcome.clone()));
                    }
                    for waiter in flight.waiters {
                        // The requester may have stopped waiting; a lost reply is not an error.
                        drop(waiter.send(outcome.clone()));
                    }
                    return;
                };
                let Some(ticket) = self
                    .conversation
                    .view_for(&session)
                    .map(|view| view.store.snapshot_ticket())
                else {
                    return;
                };
                let request_id = self.next_request();
                if let Some(flight) = self.requests.history_older.get_mut(&session) {
                    flight.request = request_id;
                }
                self.spawn_bulk_request(request_id, async move {
                    let result =
                        list_message_page_bounded(client, session.clone(), Some(cursor.clone()))
                            .await;
                    Completion::HistoryOlder {
                        epoch,
                        binding,
                        session,
                        generation,
                        cursor,
                        ticket,
                        completion: None,
                        result,
                    }
                });
            }
            Completion::HistoryOlder {
                epoch,
                binding,
                session,
                generation,
                cursor,
                ticket,
                completion,
                result,
            } => {
                let Some(flight) = self.requests.history_older.get(&session) else {
                    if let Some(completion) = completion {
                        // The requester may have stopped waiting; a lost reply is not an error.
                        drop(completion.send(HistoryOutcome::Unavailable {
                            reason: "history request was cancelled".into(),
                        }));
                    }
                    return;
                };
                if flight.request != id {
                    if let Some(completion) = completion {
                        // The requester may have stopped waiting; a lost reply is not an error.
                        drop(completion.send(HistoryOutcome::Unavailable {
                            reason: "history request was cancelled".into(),
                        }));
                    }
                    return;
                }
                let materialized = self.conversation.view_for(&session).is_some_and(|view| {
                    view.generation == generation
                        && view.binding == binding
                        && view.history_cursor.as_ref() == Some(&cursor)
                });
                if epoch != self.connection.epoch
                    || binding != self.binding_for(&session)
                    || !materialized
                {
                    let Some(flight) = self.requests.history_older.remove(&session) else {
                        return;
                    };
                    let outcome = HistoryOutcome::Unavailable {
                        reason: "history target changed".into(),
                    };
                    if let Some(completion) = completion.or(flight.completion) {
                        // The requester may have stopped waiting; a lost reply is not an error.
                        drop(completion.send(outcome.clone()));
                    }
                    for waiter in flight.waiters {
                        // The requester may have stopped waiting; a lost reply is not an error.
                        drop(waiter.send(outcome.clone()));
                    }
                    return;
                }
                self.absorb_queued_events(inputs);
                let Some(flight) = self.requests.history_older.remove(&session) else {
                    if let Some(completion) = completion {
                        // The requester may have stopped waiting; a lost reply is not an error.
                        drop(completion.send(HistoryOutcome::Unavailable {
                            reason: "history request was cancelled".into(),
                        }));
                    }
                    return;
                };
                let waiters = flight.waiters;
                let mut completion = completion.or(flight.completion);
                let outcome = match result {
                    Ok(read) => {
                        let more = read.has_more();
                        let next = read.next.clone();
                        let next_is_valid = next.as_deref().is_none_or(valid_history_cursor);
                        let cursor_repeated = next.as_ref() == Some(&cursor);
                        if !next_is_valid || cursor_repeated {
                            let reason = if cursor_repeated {
                                "server repeated the history cursor"
                            } else {
                                "server returned a malformed history cursor"
                            };
                            if let Some(view) = self.conversation.view_for_mut(&session) {
                                view.history_cursor = None;
                                view.history_complete = true;
                                view.history_error = Some(reason.into());
                            }
                            self.connection.last_error = Some(reason.into());
                            HistoryOutcome::Unavailable {
                                reason: reason.into(),
                            }
                        } else {
                            let mut history = read.history;
                            history.entries.reverse();
                            let mut added = 0;
                            let mut rejected = None;
                            let mut next_items = None;
                            if let Some(view) = self.conversation.view_for_mut(&session) {
                                view.store.record_diagnostics(history.diagnostics);
                                match view.store.prepend_history(ticket, history.entries) {
                                    Ok(count) => {
                                        added = count;
                                        view.history_cursor = next.filter(|_| more);
                                        view.history_complete = !more;
                                        view.history_error = None;
                                    }
                                    Err(error) => {
                                        // Keep the cursor so the page can be asked again.
                                        view.history_error = Some(error.to_string());
                                        rejected = Some(error.to_string());
                                    }
                                }
                                if let Some(projection) = view.projection.as_mut() {
                                    let changes = view.store.drain_changes();
                                    projection.refresh_changes(&view.store, &changes);
                                    next_items = Some(projection::TranscriptRows::reconcile(
                                        &view.items,
                                        projection.items(),
                                    ));
                                }
                            }
                            if let (Some(view), Some(next_items)) =
                                (self.conversation.view_for_mut(&session), next_items)
                            {
                                if !same_transcript(&view.items, &next_items) {
                                    view.items = next_items;
                                }
                            }
                            let complete = self
                                .conversation
                                .view_for(&session)
                                .is_some_and(|view| view.history_complete);
                            match rejected {
                                Some(reason) => HistoryOutcome::Unavailable { reason },
                                None => HistoryOutcome::Loaded {
                                    added,
                                    more: !complete,
                                },
                            }
                        }
                    }
                    Err(error) => {
                        self.connection.last_error = Some(error.message.clone());
                        if let Some(view) = self.conversation.view_for_mut(&session) {
                            view.history_error = Some(error.message.clone());
                        }
                        if error.kind.retryable_read() && flight.retries < MAX_HISTORY_RETRIES {
                            let attempt = flight.retries + 1;
                            if self.connection.client.is_some() {
                                if let Some(completion) = completion.take() {
                                    self.requests.history_older.insert(
                                        session.clone(),
                                        OlderHistoryFlight {
                                            request: id,
                                            cursor: cursor.clone(),
                                            completion: Some(completion),
                                            waiters,
                                            retries: flight.retries,
                                        },
                                    );
                                    self.schedule_older_history_retry(
                                        session.clone(),
                                        epoch,
                                        binding,
                                        generation,
                                        cursor.clone(),
                                        attempt,
                                    );
                                    self.publish();
                                    return;
                                }
                            }
                        }
                        HistoryOutcome::Unavailable {
                            reason: error.message,
                        }
                    }
                };
                self.publish();
                if let Some(completion) = completion {
                    // The requester may have stopped waiting; a lost reply is not an error.
                    drop(completion.send(outcome.clone()));
                }
                for waiter in waiters {
                    // The requester may have stopped waiting; a lost reply is not an error.
                    drop(waiter.send(outcome.clone()));
                }
                if !self.requests.history_tails.contains_key(&session)
                    && self.requests.history_dirty.remove(&session)
                {
                    self.request_history_tail(session);
                }
            }
            _ => unreachable!("complete_history received another completion"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::Actor;
    use super::super::ConnectionSpec;
    use super::super::RequestCounters;
    use super::super::ResidencyBudget;
    use super::super::SupervisorConfig;
    use super::list_message_page_bounded_with_timeout;
    use super::Completion;
    use super::MessagePageRead;
    use super::OlderHistoryFlight;
    use super::RequestId;
    use crate::commands::HistoryOutcome;
    use crate::snapshot::Capabilities;
    use crate::snapshot::ConnectionStatus;
    use crate::snapshot::ServerSnapshot;
    use harness_api::BackendError;
    use harness_api::Connection;
    use harness_api::Connector;
    use harness_api::Pending;
    use identity::BindingRevision;
    use identity::ConnectionEpoch;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;
    use identity::ViewGeneration;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::mpsc;
    use tokio::sync::oneshot;
    use tokio::sync::watch;

    #[derive(Debug)]
    struct NeverConnector;

    impl Connector for NeverConnector {
        fn connect(
            &self,
            _server: ServerId,
            _epoch: ConnectionEpoch,
        ) -> Result<Arc<dyn Connection>, BackendError> {
            Err(BackendError::decode("test actor never connects"))
        }
    }

    fn history_actor() -> (Actor, mpsc::Receiver<super::super::Input>) {
        let server = ServerId::new();
        let initial = Arc::new(ServerSnapshot {
            server,
            epoch: ConnectionEpoch::INITIAL,
            status: ConnectionStatus::Connecting,
            version: None,
            server_now_ms: 0,
            sessions: Arc::from(Vec::new()),
            resources: Arc::from(Vec::new()),
            models: Arc::from(Vec::new()),
            agents: Arc::from(Vec::new()),
            commands: Arc::from(Vec::new()),
            mcp_servers: Arc::from(Vec::new()),
            location_catalogs: Arc::from(Vec::new()),
            capabilities: Capabilities::default(),
            prompt_policy: harness_api::PromptPolicy::default(),
            inbox: Arc::from(Vec::new()),
            queue: None,
            turn_work: None,
            live: None,
            live_revision: 0,
            active: None,
            revert_phase: None,
            jobs: Default::default(),
            goal: Default::default(),
            compaction: None,
            permissions: Arc::from(Vec::new()),
            forms: Arc::from(Vec::new()),
            location_forms: Arc::from(Vec::new()),
            shell_outputs: Arc::from(Vec::new()),
            last_error: None,
            diagnostics: Arc::from(Vec::new()),
            child_activity: BTreeMap::new(),
            transcript_revision: 0,
            sessions_revision: 0,
            resources_revision: 0,
            interactions_revision: 0,
            inbox_revision: 0,
            catalog_revision: 0,
            shell_output_revision: 0,
            connection_revision: 0,
            publication_revision: 0,
        });
        let (updates, _updates_rx) = watch::channel(initial);
        let (inputs, inputs_rx) = mpsc::channel(8);
        let (completions, _completions_rx) = mpsc::channel(8);
        let (advisories, _advisories_rx) = mpsc::channel(8);
        let config = SupervisorConfig {
            server,
            connection: ConnectionSpec {
                connector: Arc::new(NeverConnector),
            },
            initial_session: None,
            storage: None,
            residency: ResidencyBudget::default(),
        };
        let actor = Actor::new(
            config,
            updates,
            inputs,
            completions,
            advisories,
            Arc::new(RequestCounters::default()),
        );
        (actor, inputs_rx)
    }

    #[tokio::test]
    async fn a_removed_history_flight_still_answers_its_caller() {
        let (mut actor, mut inputs) = history_actor();
        let session = SessionKey::new(
            actor.config.server,
            SessionId::try_new("ses_history").expect("session id"),
        );
        let ticket = conversations::ConversationStore::new(session.clone()).snapshot_ticket();
        let completion = |sender| Completion::HistoryOlder {
            epoch: ConnectionEpoch::INITIAL,
            binding: BindingRevision::INITIAL,
            session: session.clone(),
            generation: ViewGeneration::INITIAL,
            cursor: "cursor".into(),
            ticket,
            completion: Some(sender),
            result: Ok(MessagePageRead::empty()),
        };

        // The flight was removed before its completion was handled.
        let (sender, receiver) = oneshot::channel();
        actor.complete_history(RequestId(1), completion(sender), &mut inputs);
        assert!(matches!(
            receiver.await.expect("the caller gets an answer"),
            HistoryOutcome::Unavailable { .. }
        ));

        // A newer flight owns the session, so this older completion is stale.
        actor.requests.history_older.insert(
            session.clone(),
            OlderHistoryFlight {
                request: RequestId(2),
                cursor: "newer".into(),
                completion: None,
                waiters: Vec::new(),
                retries: 0,
            },
        );
        let (sender, receiver) = oneshot::channel();
        actor.complete_history(RequestId(1), completion(sender), &mut inputs);
        assert!(matches!(
            receiver.await.expect("the caller gets an answer"),
            HistoryOutcome::Unavailable { .. }
        ));
        assert_eq!(
            actor
                .requests
                .history_older
                .get(&session)
                .map(|flight| flight.request),
            Some(RequestId(2)),
            "the newer flight is left in place"
        );
    }

    struct PendingHistory;

    fn ready<'a, T: Send + 'a>(value: Result<T, BackendError>) -> Pending<'a, T> {
        Box::pin(async move { value })
    }

    impl harness_api::SessionBackend for PendingHistory {
        fn info(&self) -> Pending<'_, harness_api::BackendInfo> {
            ready(Ok(harness_api::BackendInfo {
                version: "test".into(),
            }))
        }
        fn events(&self) -> Pending<'_, Box<dyn harness_api::EventSource>> {
            ready(Err(BackendError::unsupported("events")))
        }
        fn list_sessions<'a>(
            &'a self,
            _filter: &'a harness_api::SessionFilter,
        ) -> Pending<'a, harness_api::SessionPage> {
            ready(Ok(harness_api::SessionPage {
                sessions: Vec::new(),
                next: None,
            }))
        }
        fn session<'a>(
            &'a self,
            _session: &'a SessionKey,
        ) -> Pending<'a, harness_api::SessionRecord> {
            ready(Err(BackendError::unsupported("session")))
        }
        fn create_session<'a>(
            &'a self,
            _new: &'a harness_api::NewSession,
        ) -> Pending<'a, harness_api::SessionRecord> {
            ready(Err(BackendError::unsupported("create")))
        }
        fn history<'a>(
            &'a self,
            _session: &'a SessionKey,
            _query: &'a harness_api::HistoryQuery,
        ) -> Pending<'a, harness_api::HistoryPage> {
            Box::pin(std::future::pending())
        }
        fn message<'a>(
            &'a self,
            _message: &'a identity::MessageKey,
        ) -> Pending<'a, harness_api::HistoryRecord> {
            ready(Err(BackendError::unsupported("message")))
        }
        fn send_prompt<'a>(
            &'a self,
            _target: &'a identity::OperationTarget,
            _draft: &'a harness_api::PromptDraft,
        ) -> Pending<'a, harness_api::InboxUser> {
            ready(Err(BackendError::unsupported("prompt")))
        }
        fn interrupt<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, bool> {
            ready(Ok(false))
        }
    }
    impl harness_api::Connection for PendingHistory {}

    #[tokio::test]
    async fn a_pending_history_read_settles_at_the_timeout() {
        let client: Arc<dyn harness_api::Connection> = Arc::new(PendingHistory);
        let server = ServerId::new();
        let key = SessionKey::new(
            server,
            SessionId::try_new("ses_history").expect("session id"),
        );
        let result =
            list_message_page_bounded_with_timeout(client, key, None, Duration::from_millis(20))
                .await;
        match result {
            Ok(_) => panic!("a hung history read must settle, not pend forever"),
            Err(error) => assert_eq!(error.kind, harness_api::ErrorKind::Timeout),
        }
    }
}
