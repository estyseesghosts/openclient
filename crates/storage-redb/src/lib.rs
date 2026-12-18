//! Durable local storage on redb.
//!
//! The app runs one worker per process as its writer, while several
//! processes may open the same file concurrently in redb's
//! `ConcurrencyMode::MultiWriter` mode (see the store module). Server identity
//! is the first
//! component of every server-scoped key. Caches carry explicit revisions and
//! are never presented as current server truth; a stale write is rejected
//! instead of applied.
//!
//! The design decision and the table contract are in `docs/redb.md`. Byte
//! accounting is derived from the message records themselves rather than a
//! separate `cache_index` table, so an interrupted write cannot leave a size
//! index that disagrees with the payloads.

mod batch;
mod keys;
mod queue;
mod record;
mod store;
mod worker;

use thiserror::Error;

pub use batch::BatchOutcome;
pub use batch::StoreBatch;
pub use queue::QueueChange;
pub use queue::QueuePause;
pub use queue::QueueRecall;
pub use queue::QueueRecord;
pub use queue::QueueRefusal;
pub use queue::QueueSettlement;
pub use queue::QueuedFile;
pub use queue::QueuedPrompt;
pub use queue::QueuedState;
pub use queue::QUEUE_FILE_LIMIT;
pub use queue::QUEUE_LIMIT;
pub use queue::QUEUE_TEXT_LIMIT;
pub use record::AmarettoLaunchRecord;
pub use record::AttachmentDescriptor;
pub use record::CachePut;
pub use record::CodexLaunchRecord;
pub use record::DraftRecord;
pub use record::LocalSourceRecord;
pub use record::MessageRecord;
pub use record::PendingUnpair;
pub use record::PlanRecord;
pub use record::PlanWrite;
pub use record::ProfileIdentity;
pub use record::ProfileSnapshot;
pub use record::ServerProfile;
pub use record::SessionRecord;
pub use record::SubmissionRecord;
pub use record::UnpairPhase;
pub use record::ViewStateRecord;
pub use store::Store;
pub use worker::StorageConfig;
pub use worker::StorageHandle;
pub use worker::StorageWorker;
pub use worker::WorkerHealth;
pub use worker::WorkerStats;

/// Storage failure. Every variant is explicit; nothing is silently repaired.
#[derive(Debug, Error)]
pub enum StorageError {
    /// A durable removal is pending and must be recovered first.
    #[error("server profile removal is pending recovery")]
    UnpairPending,
    /// The profile-operation lock could not be acquired.
    #[error("could not lock profile operations: {0}")]
    ProfileLock(std::io::Error),
    /// A profile changed since the caller read it.
    #[error("server profile changed concurrently")]
    ProfileChanged,
    /// A server identity cannot be reused with a different harness.
    #[error("server profile harness cannot be changed")]
    HarnessMismatch,
    /// The database file could not be opened or created.
    #[error("could not open the database: {0}")]
    Open(redb::DatabaseError),
    /// A read or write transaction could not be started.
    #[error("storage transaction failed: {0}")]
    Transaction(#[from] redb::TransactionError),
    /// A table could not be opened.
    #[error("storage table failed: {0}")]
    Table(#[from] redb::TableError),
    /// A commit failed; the transaction was not applied.
    #[error("storage commit failed: {0}")]
    Commit(#[from] redb::CommitError),
    /// A value could not be read or written.
    #[error("storage value failed: {0}")]
    Value(#[from] redb::StorageError),
    /// A record could not be serialized.
    #[error("could not encode the record: {0}")]
    Encode(serde_json::Error),
    /// A record could not be deserialized.
    #[error("could not decode the record: {0}")]
    Decode(serde_json::Error),
    /// The record was written by a newer build.
    #[error("{table} record version {found} is newer than supported version {supported}")]
    NewerRecord {
        /// Table name.
        table: &'static str,
        /// Version found in the record.
        found: u16,
        /// Version this build understands.
        supported: u16,
    },
    /// The database was written by a newer build.
    #[error("schema version {found} is newer than supported version {supported}")]
    NewerSchema {
        /// Version found in the database.
        found: u64,
        /// Version this build understands.
        supported: u64,
    },
    /// Stored bytes do not match the encoding contract.
    #[error("{table} is corrupt: {reason}")]
    Corrupt {
        /// Table name.
        table: &'static str,
        /// What failed.
        reason: &'static str,
    },
    /// A required identity or scope was missing.
    #[error("{field} must not be empty")]
    Invalid {
        /// Offending field.
        field: &'static str,
    },
    /// The storage worker stopped or rejected a command.
    #[error("storage worker failed: {0}")]
    Worker(String),
    /// The bounded command queue is at capacity. The write was not accepted,
    /// and retrying it later is safe.
    #[error("storage command queue is full")]
    QueueFull,
    /// The storage worker is no longer running, so no write can be accepted.
    #[error("storage worker is no longer running")]
    QueueClosed,
}

/// Harness family assigned to a persisted server.
pub use harness_api::HarnessKind;
