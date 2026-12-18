use thiserror::Error;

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
