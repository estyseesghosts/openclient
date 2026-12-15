//! Off-thread persistence offers for sessions and messages.

use super::{now_ms, Actor, Completion, ACTOR_STORAGE_TIMEOUT};
use conversations::ConversationRevision;
use harness_api::ItemId;
use identity::SessionKey;
use storage_redb::MessageRecord;
use storage_redb::SessionRecord;

/// Version of the cached neutral entry payload.
const CACHED_ENTRY_FORMAT: &str = "sandcat.entry.v1";

impl Actor {
    pub(super) async fn persist_sessions(&mut self) {
        let Some(storage) = self.storage.clone() else {
            return;
        };
        // One deadline for the whole batch: a wedged storage worker costs
        // the actor one storage bound total, not one per session.
        let deadline = std::time::Instant::now() + ACTOR_STORAGE_TIMEOUT;
        for summary in &self.sessions.all {
            let record = SessionRecord {
                session_id: summary.key.session().as_str().to_owned(),
                project_id: summary.project_id.as_str().to_owned(),
                location: summary.location.clone(),
                title: summary.title.clone(),
                parent_session_id: summary
                    .parent
                    .as_ref()
                    .map(|parent| parent.as_str().to_owned()),
                updated_ms: summary.updated_ms,
                archived: summary.archived,
                revision: u64::try_from(summary.updated_ms.max(0)).unwrap_or(0),
            };
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                self.connection.last_error = Some("queueing the session cache timed out".into());
                break;
            }
            let cached = tokio::time::timeout(
                remaining,
                storage.cache_session(summary.key.server(), record),
            )
            .await;
            match cached {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    self.connection.last_error =
                        Some(format!("could not queue the session cache: {error}"));
                    break;
                }
                Err(_) => {
                    self.connection.last_error =
                        Some("queueing the session cache timed out".into());
                    break;
                }
            }
        }
    }

    pub(super) fn persist_messages_for(&mut self, key: &SessionKey) {
        let ids: Vec<ItemId> = self
            .conversation
            .view_for(key)
            .map_or_else(Vec::new, |view| {
                view.store
                    .messages()
                    .map(|message| message.item().clone())
                    .collect()
            });
        for id in ids {
            self.persist_message_for(key, &id);
        }
    }

    /// Enqueues one changed message, coalescing per identity and revision.
    ///
    /// The enqueued revision is tracked separately from what the worker has
    /// acknowledged; a failed enqueue or commit never advances committed state.
    pub(super) fn persist_message_for(&mut self, key: &SessionKey, id: &ItemId) {
        let Some(storage) = self.storage.clone() else {
            return;
        };
        let prepared = {
            let Some(view) = self.conversation.view_for(key) else {
                return;
            };
            let Some(message) = view.store.message(id) else {
                return;
            };
            let content_revision = view
                .store
                .message_revision(id)
                .unwrap_or(ConversationRevision::INITIAL);
            if view.persisted_messages.get(id) == Some(&content_revision) {
                return;
            }
            let Some(native_message) = message.message() else {
                return;
            };
            let entry = match serde_json::to_value(message) {
                Ok(entry) => entry,
                Err(error) => {
                    // Like an enqueue failure below, a serialization
                    // failure must not drop the message silently.
                    self.connection.last_error = Some(format!(
                        "could not serialize a message for the local cache: {error}"
                    ));
                    return;
                }
            };
            // Older records hold the server's message object, which has no
            // `format` key. The cache is advisory, so neither is rewritten.
            let payload = serde_json::json!({ "format": CACHED_ENTRY_FORMAT, "entry": entry });
            let now = now_ms();
            let order_ms = message
                .time
                .created
                .filter(|time| time.is_finite())
                .map_or(now, |time| time as i64);
            let stored_revision = view.cache_sequence.saturating_add(1);
            let session = view.key.clone();
            let record = MessageRecord {
                message_id: native_message.native().to_owned(),
                session_id: session.session().as_str().to_owned(),
                order_ms,
                payload,
                revision: stored_revision,
                observed_ms: now,
            };
            (session, record, content_revision, stored_revision)
        };
        let (session, record, content_revision, stored_revision) = prepared;
        match storage.try_cache_message(session.server(), session.session().clone(), record) {
            Ok(()) => {
                if let Some(view) = self.conversation.view_for_mut(key) {
                    view.cache_sequence = stored_revision;
                    view.persisted_messages.insert(id.clone(), content_revision);
                    view.enqueued_messages.insert(id.clone(), stored_revision);
                }
            }
            Err(error) => {
                // A full or closed queue is not durability. Leave the content
                // revision untracked so the next event tries again.
                self.connection.last_error =
                    Some(format!("could not queue message cache: {error}"));
            }
        }
    }

    /// Flushes at the end of a completed turn and records what became durable.
    pub(super) fn flush_persisted(&mut self) {
        let Some(storage) = self.storage.clone() else {
            return;
        };
        let Some(session) = self.conversation.view().map(|view| view.key.clone()) else {
            return;
        };
        let id = self.next_request();
        self.spawn_internal_request(id, async move {
            let result = storage
                .flush()
                .await
                .map(|_stats| ())
                .map_err(|error| error.to_string());
            Completion::FlushCache { session, result }
        });
    }

    /// Applies a completed cache flush.
    pub(super) fn complete_flush_cache(
        &mut self,
        session: &SessionKey,
        result: Result<(), String>,
    ) {
        match result {
            Ok(()) => {
                if let Some(view) = self.conversation.view_for_mut(session) {
                    view.committed_messages = view.enqueued_messages.clone();
                }
            }
            Err(error) => {
                self.connection.last_error = Some(format!("cache flush failed: {error}"));
            }
        }
        self.publish();
    }
}
