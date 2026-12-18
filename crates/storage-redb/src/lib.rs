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
mod error;
mod keys;
mod queue;
mod record;
mod store;
mod worker;

pub use batch::BatchOutcome;
pub use batch::StoreBatch;
pub use error::StorageError;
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

/// Harness family assigned to a persisted server.
pub use harness_api::HarnessKind;
