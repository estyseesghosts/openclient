//! One atomic batch of cache records.
//!
//! The worker coalesces records by key before constructing a batch. The store
//! applies the whole batch in one redb write transaction, so a crash cannot
//! leave a record and its secondary index disagreeing.

use identity::ServerId;
use identity::SessionId;

use crate::record::CachePut;
use crate::record::MessageRecord;
use crate::record::SessionRecord;

type BatchSessions = Vec<(ServerId, SessionRecord)>;
type BatchMessages = Vec<(ServerId, SessionId, MessageRecord)>;

/// Cache records waiting to be committed together.
#[derive(Clone, Debug, Default)]
pub struct StoreBatch {
    sessions: BatchSessions,
    messages: BatchMessages,
    bytes: u64,
}

impl StoreBatch {
    /// Creates an empty batch.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether the batch contains no records.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.sessions.is_empty() && self.messages.is_empty()
    }

    /// Number of records in the batch.
    #[must_use]
    pub fn len(&self) -> usize {
        self.sessions.len() + self.messages.len()
    }

    /// Approximate encoded size of the batch, used to decide when to flush.
    #[must_use]
    pub const fn estimated_bytes(&self) -> u64 {
        self.bytes
    }

    /// Adds one session record.
    pub fn push_session(&mut self, server: ServerId, record: SessionRecord) {
        self.bytes = self.bytes.saturating_add(encoded_len(&record).unwrap_or(0));
        self.sessions.push((server, record));
    }

    /// Adds one message record.
    pub fn push_message(&mut self, server: ServerId, session: SessionId, record: MessageRecord) {
        self.bytes = self.bytes.saturating_add(encoded_len(&record).unwrap_or(0));
        self.messages.push((server, session, record));
    }

    pub(crate) fn sessions(&self) -> &[(ServerId, SessionRecord)] {
        &self.sessions
    }

    pub(crate) fn messages(&self) -> &[(ServerId, SessionId, MessageRecord)] {
        &self.messages
    }

    /// Returns the records so a failed commit can put them back in the queue.
    pub(crate) fn into_parts(self) -> (BatchSessions, BatchMessages) {
        (self.sessions, self.messages)
    }
}

/// Outcome of applying a batch, in input order.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BatchOutcome {
    sessions: Vec<CachePut>,
    messages: Vec<CachePut>,
}

impl BatchOutcome {
    pub(crate) fn new(sessions: Vec<CachePut>, messages: Vec<CachePut>) -> Self {
        Self { sessions, messages }
    }

    /// Session outcomes.
    #[must_use]
    pub fn sessions(&self) -> &[CachePut] {
        &self.sessions
    }

    /// Message outcomes.
    #[must_use]
    pub fn messages(&self) -> &[CachePut] {
        &self.messages
    }

    /// Records written by the batch.
    #[must_use]
    pub fn written(&self) -> usize {
        self.sessions
            .iter()
            .chain(self.messages.iter())
            .filter(|outcome| **outcome == CachePut::Written)
            .count()
    }

    /// Records rejected as stale.
    #[must_use]
    pub fn stale(&self) -> usize {
        self.sessions
            .iter()
            .chain(self.messages.iter())
            .filter(|outcome| **outcome == CachePut::Stale)
            .count()
    }
}

fn encoded_len<T: serde::Serialize>(value: &T) -> Result<u64, serde_json::Error> {
    serde_json::to_vec(value).map(|bytes| bytes.len() as u64)
}
