//! The single writer for the profile database.
//!
//! All redb calls run on one task in arrival order. Session and message cache
//! records are coalesced by key and committed together; profile, draft, view
//! state and preference writes flush the pending cache batch first and reply
//! only after their own commit. A cache write is therefore allowed to be lost
//! when the process is killed, but a critical write that returned success is
//! durable.
//!
//! The command channel is bounded by count. Pending records are also bounded by
//! estimated encoded bytes, so a burst of large tool output cannot grow the
//! batch without limit.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use crate::batch::StoreBatch;
use crate::queue::QueueChange;
use crate::queue::QueueRecord;
use crate::queue::QueueRefusal;
use crate::record::CachePut;
use crate::record::DraftRecord;
use crate::record::MessageRecord;
use crate::record::PlanRecord;
use crate::record::PlanWrite;
use crate::record::ServerProfile;
use crate::record::SessionRecord;
use crate::record::SubmissionRecord;
use crate::record::ViewStateRecord;
use crate::StorageError;
use crate::Store;

/// Limits and timers for the storage worker.
#[derive(Clone, Debug)]
pub struct StorageConfig {
    /// Maximum commands waiting in the channel.
    pub queue_capacity: usize,
    /// How long a pending cache batch may wait for more records.
    pub flush_interval: Duration,
    /// Flush when this many records are pending.
    pub batch_max_records: usize,
    /// Flush when the estimated pending size reaches this many bytes.
    pub batch_max_bytes: u64,
    /// Retained cache budget in bytes. `0` disables automatic eviction.
    pub max_cache_bytes: u64,
    /// How often the worker checks the cache budget even without new writes.
    pub cache_budget_interval: Duration,
}

/// One initial try plus two bounded retries.
const COMMIT_ATTEMPTS: usize = 3;
/// Backoff after the first and second failed attempt.
const COMMIT_RETRY_DELAYS: [Duration; 2] = [Duration::from_millis(25), Duration::from_millis(100)];

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            queue_capacity: 64,
            flush_interval: Duration::from_millis(50),
            batch_max_records: 128,
            batch_max_bytes: 1024 * 1024,
            max_cache_bytes: 512 * 1024 * 1024,
            cache_budget_interval: Duration::from_secs(30),
        }
    }
}

/// Counters reported by the worker.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WorkerStats {
    /// Completed write transactions.
    pub commits: u64,
    /// Session records written by batches.
    pub sessions_written: u64,
    /// Message records written by batches.
    pub messages_written: u64,
    /// Pending records replaced before they were written.
    pub coalesced: u64,
    /// Pending records dropped because a newer revision was already queued.
    pub stale_dropped: u64,
    /// Critical writes committed.
    pub critical_writes: u64,
    /// Estimated bytes currently pending.
    pub pending_bytes: u64,
    /// Cached payload bytes removed by automatic budget checks.
    pub cache_evicted_bytes: u64,
    /// Pending cache records dropped because they failed validation and
    /// could never commit.
    pub invalid_dropped: u64,
}

/// Health of the single writer.
///
/// `healthy` is false after a commit or critical-write failure and becomes true
/// again only after a successful durable operation. Pending records are kept
/// while unhealthy; they are never reported as committed.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct WorkerHealth {
    /// Whether the last durable operation succeeded.
    pub healthy: bool,
    /// Failures since the last success.
    pub consecutive_failures: u32,
    /// Total failed commit/critical attempts.
    pub failed_operations: u64,
    /// Safe diagnostic from the last failure.
    pub last_error: Option<String>,
    /// Records still waiting for a successful commit.
    pub pending_records: usize,
    /// Estimated pending payload bytes.
    pub pending_bytes: u64,
}

/// A cloneable handle to the storage worker.
#[derive(Clone)]
pub struct StorageHandle {
    commands: mpsc::Sender<Command>,
    draft_revision: Arc<AtomicU64>,
}

impl std::fmt::Debug for StorageHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("StorageHandle")
    }
}

/// Validates every key component at enqueue time. A record that can never
/// commit must be rejected here, not restored into the pending batch where it
/// would wedge every later flush.
fn validate_session_cache(record: &SessionRecord) -> Result<SessionId, StorageError> {
    crate::store::validate_key_component("project_id", &record.project_id)?;
    crate::store::validate_key_component("location", &record.location)?;
    let session =
        SessionId::try_new(record.session_id.clone()).map_err(|_| StorageError::Invalid {
            field: "session_id",
        })?;
    crate::store::validate_key_component("session_id", session.as_str())?;
    Ok(session)
}

impl StorageHandle {
    /// Queues a session cache record.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if a key component is invalid, and [`StorageError::Worker`] if the worker has stopped before it replied.
    pub async fn cache_session(
        &self,
        server: ServerId,
        record: SessionRecord,
    ) -> Result<(), StorageError> {
        let session = validate_session_cache(&record)?;
        self.send(Command::CacheSession {
            server,
            session,
            record,
        })
        .await
    }

    /// Queues a session cache record without waiting for a queue slot.
    ///
    /// A full queue drops the cache write rather than delaying the supervisor;
    /// the next session-list change offers the whole list again.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if a key component is invalid, [`StorageError::QueueFull`] if the queue has no free slot, and [`StorageError::QueueClosed`] if the worker has stopped.
    pub fn try_cache_session(
        &self,
        server: ServerId,
        record: SessionRecord,
    ) -> Result<(), StorageError> {
        let session = validate_session_cache(&record)?;
        self.commands
            .try_send(Command::CacheSession {
                server,
                session,
                record,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => StorageError::QueueFull,
                mpsc::error::TrySendError::Closed(_) => StorageError::QueueClosed,
            })
    }

    /// Queues a message cache record without waiting for a queue slot.
    ///
    /// A full queue drops the cache write rather than delaying a streaming UI.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if an identifier is invalid or the record belongs to another session, [`StorageError::QueueFull`] if the queue has no free slot, and [`StorageError::QueueClosed`] if the worker has stopped.
    pub fn try_cache_message(
        &self,
        server: ServerId,
        session: SessionId,
        record: MessageRecord,
    ) -> Result<(), StorageError> {
        crate::store::validate_key_component("message_id", &record.message_id)?;
        crate::store::validate_key_component("session_id", &record.session_id)?;
        if record.session_id != session.as_str() {
            return Err(StorageError::Invalid {
                field: "session_id",
            });
        }
        self.commands
            .try_send(Command::CacheMessage {
                server,
                session,
                record,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => StorageError::QueueFull,
                mpsc::error::TrySendError::Closed(_) => StorageError::QueueClosed,
            })
    }

    /// Writes a profile and waits for its commit.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::put_profile`].
    pub async fn write_profile(
        &self,
        server: ServerId,
        profile: ServerProfile,
    ) -> Result<(), StorageError> {
        self.request(|reply| Command::WriteProfile {
            server,
            profile: Box::new(profile),
            reply,
        })
        .await
    }

    /// Issues the next draft revision.
    ///
    /// Take it when the content changes, not when the write runs: that is what
    /// lets the store reject a write that was delayed past a newer one.
    /// Revisions stay increasing across restarts without using the clock.
    #[must_use]
    pub fn next_draft_revision(&self) -> u64 {
        self.draft_revision.fetch_add(1, Ordering::Relaxed)
    }

    /// Writes a draft and waits for its commit.
    ///
    /// [`CachePut::Stale`] means a newer revision is already stored.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::put_draft`].
    pub async fn write_draft(
        &self,
        server: ServerId,
        scope: String,
        draft: DraftRecord,
    ) -> Result<CachePut, StorageError> {
        self.request(|reply| Command::WriteDraft {
            server,
            scope,
            draft,
            reply,
        })
        .await
    }

    /// Reads a draft without changing it.
    ///
    /// Reads go through the worker because redb refuses a second database
    /// handle over the same file in one process.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::draft`].
    pub async fn read_draft(
        &self,
        server: ServerId,
        scope: String,
    ) -> Result<Option<DraftRecord>, StorageError> {
        self.request(|reply| Command::ReadDraft {
            server,
            scope,
            reply,
        })
        .await
    }

    /// Removes a draft as of `revision` and waits for its commit.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::remove_draft`].
    pub async fn remove_draft(
        &self,
        server: ServerId,
        scope: String,
        revision: u64,
    ) -> Result<CachePut, StorageError> {
        self.request(|reply| Command::RemoveDraft {
            server,
            scope,
            revision,
            reply,
        })
        .await
    }

    /// Records a sent prompt and retires the unsent draft it came from.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::submit_draft`].
    pub async fn submit_draft(
        &self,
        server: ServerId,
        scope: String,
        submission: SubmissionRecord,
    ) -> Result<(), StorageError> {
        self.request(|reply| Command::SubmitDraft {
            server,
            scope,
            submission: Box::new(submission),
            reply,
        })
        .await
    }

    /// Forgets one submission the server proved it accepted.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::settle_submission`].
    pub async fn settle_submission(
        &self,
        server: ServerId,
        scope: String,
        revision: u64,
        operation: u64,
    ) -> Result<(), StorageError> {
        self.request(|reply| Command::SettleSubmission {
            server,
            scope,
            revision,
            operation,
            reply,
        })
        .await
    }

    /// Turns an unsettled submission back into the unsent draft.
    ///
    /// Returns [`CachePut::Stale`], keeping the submission, when newer unsent
    /// content is stored.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::recover_submission`].
    pub async fn recover_submission(
        &self,
        server: ServerId,
        scope: String,
        revision: u64,
        operation: u64,
        draft: DraftRecord,
    ) -> Result<CachePut, StorageError> {
        self.request(|reply| Command::RecoverSubmission {
            server,
            scope,
            revision,
            operation,
            draft,
            reply,
        })
        .await
    }

    /// Discards everything composed for a deleted session.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::discard_session_drafts`].
    pub async fn discard_session_drafts(
        &self,
        server: ServerId,
        scope: String,
        revision: u64,
    ) -> Result<(), StorageError> {
        self.request(|reply| Command::DiscardSessionDrafts {
            server,
            scope,
            revision,
            reply,
        })
        .await
    }

    /// Accepted prompts of one project, oldest first.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::history`].
    pub async fn read_history(
        &self,
        server: ServerId,
        project: String,
    ) -> Result<Vec<String>, StorageError> {
        self.request(|reply| Command::ReadHistory {
            server,
            project,
            reply,
        })
        .await
    }

    /// Appends an accepted prompt and returns the stored entries.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::append_history`].
    pub async fn append_history(
        &self,
        server: ServerId,
        project: String,
        text: String,
    ) -> Result<Vec<String>, StorageError> {
        self.request(|reply| Command::AppendHistory {
            server,
            project,
            text,
            reply,
        })
        .await
    }

    /// Reads one session's plan document.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::plan`].
    pub async fn read_plan(
        &self,
        server: ServerId,
        session: SessionId,
    ) -> Result<Option<PlanRecord>, StorageError> {
        self.request(|reply| Command::ReadPlan {
            server,
            session,
            reply,
        })
        .await
    }

    /// Compare-and-swap write of a plan document.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::put_plan`].
    pub async fn write_plan(
        &self,
        server: ServerId,
        session: SessionId,
        expected: u64,
        body: String,
    ) -> Result<PlanWrite, StorageError> {
        self.request(|reply| Command::WritePlan {
            server,
            session,
            expected,
            body,
            reply,
        })
        .await
    }

    /// Removes the plan of a deleted session.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::remove_plan`].
    pub async fn remove_plan(
        &self,
        server: ServerId,
        session: SessionId,
    ) -> Result<(), StorageError> {
        self.request(|reply| Command::RemovePlan {
            server,
            session,
            reply,
        })
        .await
    }

    /// Applies a queue transition, or reads the queue when there is none.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::update_queue`].
    pub async fn update_queue(
        &self,
        server: ServerId,
        session: SessionId,
        change: Option<QueueChange>,
    ) -> Result<(QueueRecord, Result<(), QueueRefusal>), StorageError> {
        self.request(|reply| Command::UpdateQueue {
            server,
            session,
            change,
            reply,
        })
        .await
    }

    /// Commits an exact queue recall and its destination draft together.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::recall_queued_prompt`].
    pub async fn recall_queued_prompt(
        &self,
        session: SessionKey,
        scope: String,
        id: u64,
        entry_revision: u64,
    ) -> Result<crate::QueueRecall, StorageError> {
        let draft_revision = self.next_draft_revision();
        self.request(|reply| Command::RecallQueue {
            session,
            scope,
            id,
            entry_revision,
            draft_revision,
            reply,
        })
        .await
    }

    /// Unsettled submissions for one scope, oldest first.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::submissions`].
    pub async fn read_submissions(
        &self,
        server: ServerId,
        scope: String,
    ) -> Result<Vec<SubmissionRecord>, StorageError> {
        self.request(|reply| Command::ReadSubmissions {
            server,
            scope,
            reply,
        })
        .await
    }

    /// Writes per-window reading state and waits for its commit.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::put_view_state`].
    pub async fn write_view_state(
        &self,
        installation: String,
        server: ServerId,
        session: SessionId,
        window: String,
        state: ViewStateRecord,
    ) -> Result<(), StorageError> {
        self.request(|reply| Command::WriteViewState {
            installation,
            server,
            session,
            window,
            state,
            reply,
        })
        .await
    }

    /// Reads a preference string.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::preference`].
    pub async fn read_preference(&self, name: String) -> Result<Option<String>, StorageError> {
        self.request(|reply| Command::ReadPreference { name, reply })
            .await
    }

    /// Writes a preference and waits for its commit.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::put_preference`].
    pub async fn write_preference(&self, name: String, value: String) -> Result<(), StorageError> {
        self.request(|reply| Command::WritePreference { name, value, reply })
            .await
    }

    /// Merges a change into one preference atomically; see
    /// [`Store::update_preference`].
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::update_preference`].
    pub async fn update_preference(
        &self,
        name: String,
        update: impl FnOnce(Option<String>) -> Option<String> + Send + 'static,
    ) -> Result<Option<String>, StorageError> {
        let update: PreferenceUpdate = Box::new(update);
        self.request(|reply| Command::UpdatePreference {
            name,
            update,
            reply,
        })
        .await
    }

    /// Commits pending cache records and returns the counters.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and the commit error that kept the pending batch from being written after every retry.
    pub async fn flush(&self) -> Result<WorkerStats, StorageError> {
        self.request(|reply| Command::Flush { reply }).await
    }

    /// Returns counters without forcing a commit.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied.
    pub async fn stats(&self) -> Result<WorkerStats, StorageError> {
        self.request(|reply| Command::Stats { reply }).await
    }

    /// Reports writer health, including uncommitted records after a failure.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied.
    pub async fn health(&self) -> Result<WorkerHealth, StorageError> {
        self.request(|reply| Command::Health { reply }).await
    }

    /// Highest durable message revision for one session.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::latest_message_revision`].
    pub async fn latest_message_revision(
        &self,
        server: ServerId,
        session: SessionId,
    ) -> Result<u64, StorageError> {
        self.request(|reply| Command::LatestMessageRevision {
            server,
            session,
            reply,
        })
        .await
    }

    /// Injects commit failures for deterministic tests.
    ///
    /// This is a test hook, not product configuration. Every injected failure
    /// follows the same restore-and-record path as a real commit error.
    #[doc(hidden)]
    pub async fn inject_commit_failures(&self, count: u32) -> Result<(), StorageError> {
        self.request(|reply| Command::InjectCommitFailures { count, reply })
            .await
    }

    /// Holds the worker inside its command loop until `resume` is notified.
    ///
    /// This is a test hook, not product configuration. `entered` fires once the
    /// worker has stopped draining its queue, so tests can observe backpressure
    /// without relying on timing.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it accepted the command.
    #[doc(hidden)]
    pub async fn pause_processing_for_test(
        &self,
        entered: oneshot::Sender<()>,
        resume: Arc<tokio::sync::Notify>,
    ) -> Result<(), StorageError> {
        self.send(Command::TestPause { entered, resume }).await
    }

    /// Returns retained cache bytes after committing pending records.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::cache_bytes`].
    pub async fn cache_bytes(&self) -> Result<u64, StorageError> {
        self.request(|reply| Command::CacheBytes { reply }).await
    }

    /// Clears cached messages after committing pending records.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::clear_cache`].
    pub async fn clear_cache(&self) -> Result<(), StorageError> {
        self.request(|reply| Command::ClearCache { reply }).await
    }

    /// Enforces a byte budget after committing pending records.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has stopped before it replied, and otherwise the errors of [`Store::enforce_cache_budget`].
    pub async fn enforce_cache_budget(&self, max_bytes: u64) -> Result<u64, StorageError> {
        self.request(|reply| Command::EnforceCacheBudget { max_bytes, reply })
            .await
    }

    async fn send(&self, command: Command) -> Result<(), StorageError> {
        self.commands
            .send(command)
            .await
            .map_err(|_| StorageError::Worker("worker stopped".into()))
    }

    async fn request<T>(&self, make: impl FnOnce(Reply<T>) -> Command) -> Result<T, StorageError> {
        let (reply, response) = oneshot::channel();
        self.send(make(reply)).await?;
        response
            .await
            .map_err(|_| StorageError::Worker("worker stopped before replying".into()))?
    }
}

/// The worker plus its shutdown handle.
#[derive(Debug)]
pub struct StorageWorker {
    handle: StorageHandle,
    join: Option<tokio::task::JoinHandle<()>>,
}

impl StorageWorker {
    /// Opens the database and starts the writer task.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Store::open`] if the database cannot be opened, and a transaction, table, value, or commit error if the draft epoch cannot be advanced.
    pub fn spawn(path: impl AsRef<Path>, mut config: StorageConfig) -> Result<Self, StorageError> {
        // tokio::time::interval_at panics on a zero period, which would kill
        // the worker task and fail every later request. Clamp at spawn.
        config.flush_interval = config.flush_interval.max(Duration::from_millis(1));
        config.cache_budget_interval = config.cache_budget_interval.max(Duration::from_millis(1));
        let store = Arc::new(Store::open(path.as_ref())?);
        // The high half counts openings of this database, so every revision
        // issued now is above every revision issued by an earlier run.
        let first_revision = store.begin_draft_epoch()? << 32;
        let (commands, receiver) = mpsc::channel(config.queue_capacity.max(1));
        let metrics = Arc::new(Metrics::default());
        let join = tokio::spawn(run(store, receiver, config, Arc::clone(&metrics)));
        Ok(Self {
            handle: StorageHandle {
                commands,
                draft_revision: Arc::new(AtomicU64::new(first_revision)),
            },
            join: Some(join),
        })
    }

    /// A handle for runtime and UI writers.
    #[must_use]
    pub fn handle(&self) -> StorageHandle {
        self.handle.clone()
    }

    /// Commits everything pending, stops the worker and waits for it.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Worker`] if the worker has already stopped or its task failed, and the error from the final flush if that fails. The worker task is joined in every case.
    pub async fn shutdown(mut self) -> Result<WorkerStats, StorageError> {
        let (reply, response) = oneshot::channel();
        let result = async {
            self.handle
                .commands
                .send(Command::Shutdown { reply: Some(reply) })
                .await
                .map_err(|_| StorageError::Worker("worker already stopped".into()))?;
            let stats = response
                .await
                .map_err(|_| StorageError::Worker("worker stopped before shutdown".into()))??;
            Ok::<WorkerStats, StorageError>(stats)
        }
        .await;
        // Always join, including when the flush itself failed: the join
        // is skipped exactly when something went wrong unless the error
        // is captured first. The flush error wins if both fail.
        let join_result = match self.join.take() {
            Some(join) => join
                .await
                .map_err(|error| StorageError::Worker(format!("worker task failed: {error}"))),
            None => Ok(()),
        };
        match (result, join_result) {
            (Ok(stats), Ok(())) => Ok(stats),
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
        }
    }
}

impl Drop for StorageWorker {
    fn drop(&mut self) {
        // Best effort: Drop cannot return an error, so a rejected shutdown request is ignored.
        drop(
            self.handle
                .commands
                .try_send(Command::Shutdown { reply: None }),
        );
    }
}

type Reply<T> = oneshot::Sender<Result<T, StorageError>>;

/// A read-modify-write of one preference, run inside its transaction.
type PreferenceUpdate = Box<dyn FnOnce(Option<String>) -> Option<String> + Send>;

enum Command {
    CacheSession {
        server: ServerId,
        session: SessionId,
        record: SessionRecord,
    },
    CacheMessage {
        server: ServerId,
        session: SessionId,
        record: MessageRecord,
    },
    WriteProfile {
        server: ServerId,
        profile: Box<ServerProfile>,
        reply: Reply<()>,
    },
    WriteDraft {
        server: ServerId,
        scope: String,
        draft: DraftRecord,
        reply: Reply<CachePut>,
    },
    RemoveDraft {
        server: ServerId,
        scope: String,
        revision: u64,
        reply: Reply<CachePut>,
    },
    SubmitDraft {
        server: ServerId,
        scope: String,
        submission: Box<SubmissionRecord>,
        reply: Reply<()>,
    },
    SettleSubmission {
        server: ServerId,
        scope: String,
        revision: u64,
        operation: u64,
        reply: Reply<()>,
    },
    RecoverSubmission {
        server: ServerId,
        scope: String,
        revision: u64,
        operation: u64,
        draft: DraftRecord,
        reply: Reply<CachePut>,
    },
    DiscardSessionDrafts {
        server: ServerId,
        scope: String,
        revision: u64,
        reply: Reply<()>,
    },
    ReadSubmissions {
        server: ServerId,
        scope: String,
        reply: Reply<Vec<SubmissionRecord>>,
    },
    ReadDraft {
        server: ServerId,
        scope: String,
        reply: Reply<Option<DraftRecord>>,
    },
    WriteViewState {
        installation: String,
        server: ServerId,
        session: SessionId,
        window: String,
        state: ViewStateRecord,
        reply: Reply<()>,
    },
    ReadPreference {
        name: String,
        reply: Reply<Option<String>>,
    },
    WritePreference {
        name: String,
        value: String,
        reply: Reply<()>,
    },
    UpdatePreference {
        name: String,
        update: PreferenceUpdate,
        reply: Reply<Option<String>>,
    },
    ReadHistory {
        server: ServerId,
        project: String,
        reply: Reply<Vec<String>>,
    },
    AppendHistory {
        server: ServerId,
        project: String,
        text: String,
        reply: Reply<Vec<String>>,
    },
    UpdateQueue {
        server: ServerId,
        session: SessionId,
        change: Option<QueueChange>,
        reply: Reply<(QueueRecord, Result<(), QueueRefusal>)>,
    },
    RecallQueue {
        session: SessionKey,
        scope: String,
        id: u64,
        entry_revision: u64,
        draft_revision: u64,
        reply: Reply<crate::QueueRecall>,
    },
    ReadPlan {
        server: ServerId,
        session: SessionId,
        reply: Reply<Option<PlanRecord>>,
    },
    WritePlan {
        server: ServerId,
        session: SessionId,
        expected: u64,
        body: String,
        reply: Reply<PlanWrite>,
    },
    RemovePlan {
        server: ServerId,
        session: SessionId,
        reply: Reply<()>,
    },
    Flush {
        reply: Reply<WorkerStats>,
    },
    Stats {
        reply: Reply<WorkerStats>,
    },
    Health {
        reply: Reply<WorkerHealth>,
    },
    LatestMessageRevision {
        server: ServerId,
        session: SessionId,
        reply: Reply<u64>,
    },
    #[doc(hidden)]
    InjectCommitFailures {
        count: u32,
        reply: Reply<()>,
    },
    #[doc(hidden)]
    TestPause {
        entered: oneshot::Sender<()>,
        resume: Arc<tokio::sync::Notify>,
    },
    CacheBytes {
        reply: Reply<u64>,
    },
    ClearCache {
        reply: Reply<()>,
    },
    EnforceCacheBudget {
        max_bytes: u64,
        reply: Reply<u64>,
    },
    Shutdown {
        reply: Option<Reply<WorkerStats>>,
    },
}

#[derive(Default)]
struct Metrics {
    commits: AtomicU64,
    sessions_written: AtomicU64,
    messages_written: AtomicU64,
    coalesced: AtomicU64,
    stale_dropped: AtomicU64,
    critical_writes: AtomicU64,
    pending_bytes: AtomicU64,
    cache_evicted_bytes: AtomicU64,
    invalid_dropped: AtomicU64,
    commit_failures: AtomicU64,
    consecutive_failures: AtomicU32,
    healthy: AtomicBool,
    last_error: Mutex<Option<String>>,
    injected_failures: AtomicU32,
    pending_records: AtomicU64,
}

impl Metrics {
    fn snapshot(&self) -> WorkerStats {
        WorkerStats {
            commits: self.commits.load(Ordering::Relaxed),
            sessions_written: self.sessions_written.load(Ordering::Relaxed),
            messages_written: self.messages_written.load(Ordering::Relaxed),
            coalesced: self.coalesced.load(Ordering::Relaxed),
            stale_dropped: self.stale_dropped.load(Ordering::Relaxed),
            critical_writes: self.critical_writes.load(Ordering::Relaxed),
            pending_bytes: self.pending_bytes.load(Ordering::Relaxed),
            cache_evicted_bytes: self.cache_evicted_bytes.load(Ordering::Relaxed),
            invalid_dropped: self.invalid_dropped.load(Ordering::Relaxed),
        }
    }

    fn health(&self) -> WorkerHealth {
        WorkerHealth {
            healthy: self.healthy.load(Ordering::Relaxed),
            consecutive_failures: self.consecutive_failures.load(Ordering::Relaxed),
            failed_operations: self.commit_failures.load(Ordering::Relaxed),
            last_error: self.last_error.lock().ok().and_then(|error| error.clone()),
            pending_records: usize::try_from(self.pending_records.load(Ordering::Relaxed))
                .unwrap_or(usize::MAX),
            pending_bytes: self.pending_bytes.load(Ordering::Relaxed),
        }
    }

    fn record_success(&self) {
        self.healthy.store(true, Ordering::Relaxed);
        self.consecutive_failures.store(0, Ordering::Relaxed);
        if let Ok(mut error) = self.last_error.lock() {
            *error = None;
        }
    }

    fn record_failure(&self, error: &StorageError) {
        self.healthy.store(false, Ordering::Relaxed);
        self.consecutive_failures.fetch_add(1, Ordering::Relaxed);
        self.commit_failures.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut slot) = self.last_error.lock() {
            *slot = Some(error.to_string());
        }
    }

    /// Consumes one injected failure, if any.
    fn take_injected_failure(&self) -> bool {
        let mut current = self.injected_failures.load(Ordering::Relaxed);
        while current > 0 {
            match self.injected_failures.compare_exchange(
                current,
                current - 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(next) => current = next,
            }
        }
        false
    }
}

/// Identity of one pending record, for arrival-order eviction.
#[derive(Clone)]
enum PendingKey {
    Session(ServerId, SessionId),
    Message(ServerId, SessionId, String),
}

#[derive(Default)]
struct Pending {
    sessions: BTreeMap<(ServerId, SessionId), (SessionRecord, u64, u64)>,
    messages: BTreeMap<(ServerId, SessionId, String), (MessageRecord, u64, u64)>,
    /// Arrival sequence of every push, oldest first. Entries superseded
    /// by a coalescing re-push carry a stale sequence and are skipped.
    order: std::collections::VecDeque<(u64, PendingKey)>,
    next_seq: u64,
    bytes: u64,
    /// Hard cap on retained pending bytes. Flush failures restore the batch
    /// and the ticker retries, so without a cap distinct keys would grow
    /// memory without bound while the disk stays unwritable. Cache loss is
    /// already accepted when a process dies with pending records; dropping
    /// the oldest pending cache records under sustained failure is the same
    /// trade. Zero means uncapped (only for explicitly built pendings).
    cap_bytes: u64,
}

impl Pending {
    fn is_empty(&self) -> bool {
        self.sessions.is_empty() && self.messages.is_empty()
    }

    fn len(&self) -> usize {
        self.sessions.len() + self.messages.len()
    }

    /// Assigns the next arrival sequence and queues the key behind
    /// every record pushed before it.
    fn track_arrival(&mut self, key: PendingKey) -> u64 {
        let seq = self.next_seq;
        self.next_seq = self.next_seq.saturating_add(1);
        self.order.push_back((seq, key));
        seq
    }

    /// Drops oldest pending cache records until the byte cap holds.
    /// "Oldest" is arrival order across sessions and messages alike,
    /// not key order: under sustained failure the victim is the record
    /// that has waited longest, never a just-pushed one.
    fn enforce_cap(&mut self, metrics: &Metrics) {
        if self.cap_bytes == 0 {
            return;
        }
        while self.bytes > self.cap_bytes {
            let Some((seq, key)) = self.order.pop_front() else {
                break;
            };
            let dropped = match key {
                PendingKey::Session(server, session) => {
                    match self.sessions.get(&(server, session.clone())) {
                        Some((_, size, current)) if *current == seq => self
                            .sessions
                            .remove(&(server, session))
                            .map(|(_, size, _)| size),
                        _ => None,
                    }
                }
                PendingKey::Message(server, session, message_id) => {
                    match self
                        .messages
                        .get(&(server, session.clone(), message_id.clone()))
                    {
                        Some((_, size, current)) if *current == seq => self
                            .messages
                            .remove(&(server, session, message_id))
                            .map(|(_, size, _)| size),
                        _ => None,
                    }
                }
            };
            let Some(size) = dropped else {
                continue;
            };
            self.bytes = self.bytes.saturating_sub(size);
            metrics
                .cache_evicted_bytes
                .fetch_add(size, Ordering::Relaxed);
        }
        metrics.pending_bytes.store(self.bytes, Ordering::Relaxed);
        metrics
            .pending_records
            .store(self.len() as u64, Ordering::Relaxed);
    }

    fn push_session(
        &mut self,
        server: ServerId,
        session: SessionId,
        record: SessionRecord,
        metrics: &Metrics,
    ) {
        let size = estimate(&record);
        let key = (server, session);
        if let Some((existing, old_size, _)) = self.sessions.get(&key) {
            if existing.revision > record.revision {
                metrics.stale_dropped.fetch_add(1, Ordering::Relaxed);
                return;
            }
            self.bytes = self.bytes.saturating_sub(*old_size);
            metrics.coalesced.fetch_add(1, Ordering::Relaxed);
        }
        self.bytes = self.bytes.saturating_add(size);
        let seq = self.track_arrival(PendingKey::Session(key.0, key.1.clone()));
        self.sessions.insert(key, (record, size, seq));
        metrics.pending_bytes.store(self.bytes, Ordering::Relaxed);
        metrics
            .pending_records
            .store(self.len() as u64, Ordering::Relaxed);
        self.enforce_cap(metrics);
    }

    fn push_message(
        &mut self,
        server: ServerId,
        session: SessionId,
        record: MessageRecord,
        metrics: &Metrics,
    ) {
        let size = estimate(&record);
        let key = (server, session, record.message_id.clone());
        if let Some((existing, old_size, _)) = self.messages.get(&key) {
            if existing.revision > record.revision {
                metrics.stale_dropped.fetch_add(1, Ordering::Relaxed);
                return;
            }
            self.bytes = self.bytes.saturating_sub(*old_size);
            metrics.coalesced.fetch_add(1, Ordering::Relaxed);
        }
        self.bytes = self.bytes.saturating_add(size);
        let seq = self.track_arrival(PendingKey::Message(key.0, key.1.clone(), key.2.clone()));
        self.messages.insert(key, (record, size, seq));
        metrics.pending_bytes.store(self.bytes, Ordering::Relaxed);
        metrics
            .pending_records
            .store(self.len() as u64, Ordering::Relaxed);
        self.enforce_cap(metrics);
    }

    fn take_batch(&mut self, metrics: &Metrics) -> StoreBatch {
        let mut batch = StoreBatch::new();
        for ((server, _), (record, _, _)) in std::mem::take(&mut self.sessions) {
            batch.push_session(server, record);
        }
        for ((server, session, _), (record, _, _)) in std::mem::take(&mut self.messages) {
            batch.push_message(server, session, record);
        }
        self.order.clear();
        self.bytes = 0;
        metrics.pending_bytes.store(0, Ordering::Relaxed);
        metrics.pending_records.store(0, Ordering::Relaxed);
        batch
    }

    /// Returns a failed batch to the queue without double-counting coalesces.
    fn restore(&mut self, batch: StoreBatch, metrics: &Metrics) {
        let (sessions, messages) = batch.into_parts();
        for (server, record) in sessions {
            let Ok(session) = SessionId::try_new(record.session_id.clone()) else {
                continue;
            };
            let size = estimate(&record);
            self.bytes = self.bytes.saturating_add(size);
            let seq = self.track_arrival(PendingKey::Session(server, session.clone()));
            self.sessions.insert((server, session), (record, size, seq));
        }
        for (server, session, record) in messages {
            let size = estimate(&record);
            self.bytes = self.bytes.saturating_add(size);
            let seq = self.track_arrival(PendingKey::Message(
                server,
                session.clone(),
                record.message_id.clone(),
            ));
            self.messages.insert(
                (server, session, record.message_id.clone()),
                (record, size, seq),
            );
        }
        metrics.pending_bytes.store(self.bytes, Ordering::Relaxed);
        metrics
            .pending_records
            .store(self.len() as u64, Ordering::Relaxed);
        self.enforce_cap(metrics);
    }
}

fn estimate<T: serde::Serialize>(value: &T) -> u64 {
    serde_json::to_vec(value).map_or(0, |bytes| bytes.len() as u64)
}

async fn run(
    store: Arc<Store>,
    mut receiver: mpsc::Receiver<Command>,
    config: StorageConfig,
    metrics: Arc<Metrics>,
) {
    let mut pending = Pending {
        cap_bytes: if config.batch_max_bytes == 0 {
            1024 * 1024
        } else {
            config.batch_max_bytes.saturating_mul(8)
        },
        ..Pending::default()
    };
    // `interval` fires its first tick immediately, which would flush the very
    // first queued record instead of letting it coalesce. Starting one full
    // interval out makes the interval mean "how long a batch may wait".
    let mut ticker = tokio::time::interval_at(
        tokio::time::Instant::now() + config.flush_interval,
        config.flush_interval,
    );
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Budget checks are independent of cache writes; a quiet app must still
    // shed old payloads after the cache grew in an earlier burst.
    let mut budget_ticker = tokio::time::interval_at(
        tokio::time::Instant::now() + config.cache_budget_interval,
        config.cache_budget_interval,
    );
    budget_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            command = receiver.recv() => {
                let Some(command) = command else {
                    if let Err(error) = flush(&store, &mut pending, &metrics).await {
                        tracing::error!(
                            error = %error,
                            pending_records = pending.len(),
                            "storage worker: final cache flush on channel close failed; pending cache records are lost"
                        );
                    }
                    break;
                };
                if handle(command, &store, &mut pending, &config, &metrics).await {
                    break;
                }
            }
            _ = ticker.tick(), if !pending.is_empty() => {
                let wrote = flush(&store, &mut pending, &metrics).await;
                if matches!(wrote, Ok(true)) {
                    enforce_budget_logged(&store, &config, &metrics).await;
                }
            }
            _ = budget_ticker.tick(), if config.max_cache_bytes > 0 => {
                enforce_budget_logged(&store, &config, &metrics).await;
            }
        }
    }
}

async fn handle(
    command: Command,
    store: &Arc<Store>,
    pending: &mut Pending,
    config: &StorageConfig,
    metrics: &Metrics,
) -> bool {
    match command {
        Command::CacheSession {
            server,
            session,
            record,
        } => {
            pending.push_session(server, session, record, metrics);
            maybe_flush(store, pending, config, metrics).await;
        }
        Command::CacheMessage {
            server,
            session,
            record,
        } => {
            pending.push_message(server, session, record, metrics);
            maybe_flush(store, pending, config, metrics).await;
        }
        Command::WriteProfile {
            server,
            profile,
            reply,
        } => {
            let result = critical(store, pending, metrics, move |store| {
                store.put_profile(server, &profile)
            })
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::WriteDraft {
            server,
            scope,
            draft,
            reply,
        } => {
            let result = critical(store, pending, metrics, move |store| {
                store.put_draft(server, &scope, &draft)
            })
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::RemoveDraft {
            server,
            scope,
            revision,
            reply,
        } => {
            let result = critical(store, pending, metrics, move |store| {
                store.remove_draft(server, &scope, revision)
            })
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::SubmitDraft {
            server,
            scope,
            submission,
            reply,
        } => {
            let result = critical(store, pending, metrics, move |store| {
                store.submit_draft(server, &scope, &submission)
            })
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::SettleSubmission {
            server,
            scope,
            revision,
            operation,
            reply,
        } => {
            let result = critical(store, pending, metrics, move |store| {
                store.settle_submission(server, &scope, revision, operation)
            })
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::RecoverSubmission {
            server,
            scope,
            revision,
            operation,
            draft,
            reply,
        } => {
            let result = critical(store, pending, metrics, move |store| {
                store.recover_submission(server, &scope, revision, operation, &draft)
            })
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::DiscardSessionDrafts {
            server,
            scope,
            revision,
            reply,
        } => {
            let result = critical(store, pending, metrics, move |store| {
                store.discard_session_drafts(server, &scope, revision)
            })
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::ReadHistory {
            server,
            project,
            reply,
        } => {
            let result = blocking(store, move |store| store.history(server, &project)).await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::AppendHistory {
            server,
            project,
            text,
            reply,
        } => {
            let result = critical(store, pending, metrics, move |store| {
                store.append_history(server, &project, &text)
            })
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::UpdateQueue {
            server,
            session,
            change,
            reply,
        } => {
            let result = critical(store, pending, metrics, move |store| {
                store.update_queue(server, &session, change)
            })
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::RecallQueue {
            session,
            scope,
            id,
            entry_revision,
            draft_revision,
            reply,
        } => {
            let result = critical(store, pending, metrics, move |store| {
                store.recall_queued_prompt(&session, &scope, id, entry_revision, draft_revision)
            })
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::ReadPlan {
            server,
            session,
            reply,
        } => {
            let result = blocking(store, move |store| store.plan(server, &session)).await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::WritePlan {
            server,
            session,
            expected,
            body,
            reply,
        } => {
            let result = critical(store, pending, metrics, move |store| {
                store.put_plan(server, &session, expected, &body)
            })
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::RemovePlan {
            server,
            session,
            reply,
        } => {
            let result = critical(store, pending, metrics, move |store| {
                store.remove_plan(server, &session)
            })
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::ReadSubmissions {
            server,
            scope,
            reply,
        } => {
            let result = blocking(store, move |store| store.submissions(server, &scope)).await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::ReadDraft {
            server,
            scope,
            reply,
        } => {
            let result = blocking(store, move |store| store.draft(server, &scope)).await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::WriteViewState {
            installation,
            server,
            session,
            window,
            state,
            reply,
        } => {
            let result = critical(store, pending, metrics, move |store| {
                store.put_view_state(&installation, server, &session, &window, &state)
            })
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::ReadPreference { name, reply } => {
            let result = blocking(store, move |store| store.preference(&name)).await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::WritePreference { name, value, reply } => {
            let result = critical(store, pending, metrics, move |store| {
                store.put_preference(&name, &value)
            })
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::UpdatePreference {
            name,
            update,
            reply,
        } => {
            let result = critical(store, pending, metrics, move |store| {
                store.update_preference(&name, update)
            })
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::Flush { reply } => {
            let result = async {
                let wrote = flush(store, pending, metrics).await?;
                if wrote {
                    enforce_budget(store, config, metrics).await?;
                }
                Ok(metrics.snapshot())
            }
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::Stats { reply } => {
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(Ok(metrics.snapshot())));
        }
        Command::Health { reply } => {
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(Ok(metrics.health())));
        }
        Command::LatestMessageRevision {
            server,
            session,
            reply,
        } => {
            let result = blocking(store, move |store| {
                store.latest_message_revision(server, &session)
            })
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::InjectCommitFailures { count, reply } => {
            metrics.injected_failures.store(count, Ordering::Relaxed);
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(Ok(())));
        }
        Command::TestPause { entered, resume } => {
            let _ = entered.send(());
            resume.notified().await;
        }
        Command::CacheBytes { reply } => {
            let result = async {
                flush(store, pending, metrics).await?;
                blocking(store, |store| store.cache_bytes()).await
            }
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::ClearCache { reply } => {
            let result = async {
                flush(store, pending, metrics).await?;
                blocking(store, |store| store.clear_cache()).await
            }
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::EnforceCacheBudget { max_bytes, reply } => {
            let result = async {
                flush(store, pending, metrics).await?;
                blocking(store, move |store| store.enforce_cache_budget(max_bytes)).await
            }
            .await;
            // The caller may have stopped waiting, so a failed send is ignored.
            drop(reply.send(result));
        }
        Command::Shutdown { reply } => {
            let result = flush(store, pending, metrics)
                .await
                .map(|_| metrics.snapshot());
            match reply {
                Some(reply) => {
                    // The caller may have stopped waiting, so a failed send is ignored.
                    drop(reply.send(result));
                }
                None => {
                    // Drop-driven shutdown has nobody to reply to; the error
                    // must not vanish silently with the pending batch.
                    if let Err(error) = &result {
                        tracing::error!(
                            error = %error,
                            pending_records = pending.len(),
                            "storage worker: cache flush during shutdown failed; pending cache records are lost"
                        );
                    }
                }
            }
            return true;
        }
    }
    false
}

async fn maybe_flush(
    store: &Arc<Store>,
    pending: &mut Pending,
    config: &StorageConfig,
    metrics: &Metrics,
) {
    if pending.len() >= config.batch_max_records || pending.bytes >= config.batch_max_bytes {
        let wrote = flush(store, pending, metrics).await;
        if matches!(wrote, Ok(true)) {
            enforce_budget_logged(store, config, metrics).await;
        }
    }
}

/// Trims cached payloads to the configured byte budget.
///
/// Drafts, profiles, view state and preferences live in separate tables and
/// are never candidates. `0` disables the check. The return value is the
/// number of bytes removed, so callers can report it without a second scan.
async fn enforce_budget_logged(store: &Arc<Store>, config: &StorageConfig, metrics: &Metrics) {
    if let Err(error) = enforce_budget(store, config, metrics).await {
        tracing::error!(
            error = %error,
            "storage worker: cache budget enforcement failed"
        );
    }
}

async fn enforce_budget(
    store: &Arc<Store>,
    config: &StorageConfig,
    metrics: &Metrics,
) -> Result<u64, StorageError> {
    if config.max_cache_bytes == 0 {
        return Ok(0);
    }
    let max = config.max_cache_bytes;
    let before = blocking(store, |store| store.cache_bytes()).await?;
    if before <= max {
        return Ok(0);
    }
    let after = blocking(store, move |store| store.enforce_cache_budget(max)).await?;
    let evicted = before.saturating_sub(after);
    metrics
        .cache_evicted_bytes
        .fetch_add(evicted, Ordering::Relaxed);
    Ok(evicted)
}

async fn critical<F, T>(
    store: &Arc<Store>,
    pending: &mut Pending,
    metrics: &Metrics,
    work: F,
) -> Result<T, StorageError>
where
    F: FnOnce(&Store) -> Result<T, StorageError> + Send + 'static,
    T: Send + 'static,
{
    // A pending cache batch touches session/message tables that critical
    // writes never use, so a failed cache flush must not gate them. The
    // batch stays pending (or is quarantined when invalid) and the flush
    // itself already recorded the failure; the critical write below is a
    // durable operation in its own right.
    if let Err(error) = flush(store, pending, metrics).await {
        tracing::error!(
            error = %error,
            pending_records = pending.len(),
            "storage worker: pending cache flush failed; continuing with critical write"
        );
    }
    if metrics.take_injected_failure() {
        let error = StorageError::Worker("injected critical write failure".into());
        metrics.record_failure(&error);
        return Err(error);
    }
    let result = blocking(store, work).await;
    match &result {
        Ok(_) => {
            metrics.critical_writes.fetch_add(1, Ordering::Relaxed);
            metrics.record_success();
        }
        Err(error) => metrics.record_failure(error),
    }
    result
}

async fn flush(
    store: &Arc<Store>,
    pending: &mut Pending,
    metrics: &Metrics,
) -> Result<bool, StorageError> {
    if pending.is_empty() {
        return Ok(false);
    }
    let batch = pending.take_batch(metrics);
    let mut last_error = None;
    for attempt in 0..COMMIT_ATTEMPTS {
        if metrics.take_injected_failure() {
            last_error = Some(StorageError::Worker("injected commit failure".into()));
        } else {
            let attempt_batch = batch.clone();
            match blocking(store, move |store| store.commit_batch(&attempt_batch)).await {
                Ok(outcome) => {
                    let wrote_messages = record_batch_outcome(metrics, &outcome);
                    metrics.record_success();
                    return Ok(wrote_messages);
                }
                Err(error) => last_error = Some(error),
            }
        }
        if let Some(delay) = COMMIT_RETRY_DELAYS.get(attempt) {
            tokio::time::sleep(*delay).await;
        }
    }
    let error = last_error.unwrap_or_else(|| StorageError::Worker("commit failed".into()));
    if matches!(error, StorageError::Invalid { .. }) {
        // A record that fails validation can never commit, and restoring
        // it would wedge every later flush (and, through it, critical
        // writes) behind one poison record. Drop only the invalid
        // records, count them, and commit the rest of the batch.
        let (valid, dropped) = quarantine_invalid(batch);
        metrics
            .invalid_dropped
            .fetch_add(dropped, Ordering::Relaxed);
        if valid.is_empty() {
            metrics.record_success();
            return Ok(false);
        }
        let attempt_batch = valid.clone();
        return match blocking(store, move |store| store.commit_batch(&attempt_batch)).await {
            Ok(outcome) => {
                let wrote_messages = record_batch_outcome(metrics, &outcome);
                metrics.record_success();
                Ok(wrote_messages)
            }
            Err(error) => {
                pending.restore(valid, metrics);
                metrics.record_failure(&error);
                Err(error)
            }
        };
    }
    pending.restore(batch, metrics);
    metrics.record_failure(&error);
    Err(error)
}

fn record_batch_outcome(metrics: &Metrics, outcome: &crate::batch::BatchOutcome) -> bool {
    metrics.commits.fetch_add(1, Ordering::Relaxed);
    let wrote_messages = outcome
        .messages()
        .contains(&crate::record::CachePut::Written);
    metrics.sessions_written.fetch_add(
        outcome
            .sessions()
            .iter()
            .filter(|outcome| **outcome == crate::record::CachePut::Written)
            .count() as u64,
        Ordering::Relaxed,
    );
    metrics.messages_written.fetch_add(
        outcome
            .messages()
            .iter()
            .filter(|outcome| **outcome == crate::record::CachePut::Written)
            .count() as u64,
        Ordering::Relaxed,
    );
    wrote_messages
}

/// Splits a batch into records that can commit and records that can never
/// pass validation, applying the same checks as commit_batch.
fn quarantine_invalid(batch: StoreBatch) -> (StoreBatch, u64) {
    let (sessions, messages) = batch.into_parts();
    let mut valid = StoreBatch::new();
    let mut dropped = 0_u64;
    for (server, record) in sessions {
        let session_ok = SessionId::try_new(record.session_id.clone()).is_ok();
        if session_ok
            && crate::store::validate_key_component("project_id", &record.project_id).is_ok()
            && crate::store::validate_key_component("location", &record.location).is_ok()
        {
            valid.push_session(server, record);
        } else {
            dropped += 1;
        }
    }
    for (server, session, record) in messages {
        if crate::store::validate_key_component("message_id", &record.message_id).is_ok()
            && crate::store::validate_key_component("session_id", &record.session_id).is_ok()
            && record.session_id == session.as_str()
        {
            valid.push_message(server, session, record);
        } else {
            dropped += 1;
        }
    }
    (valid, dropped)
}

async fn blocking<T, F>(store: &Arc<Store>, work: F) -> Result<T, StorageError>
where
    T: Send + 'static,
    F: FnOnce(&Store) -> Result<T, StorageError> + Send + 'static,
{
    let store = Arc::clone(store);
    tokio::task::spawn_blocking(move || work(&store))
        .await
        .map_err(|error| StorageError::Worker(format!("blocking task failed: {error}")))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_full_command_queue_rejects_a_cache_write() {
        let (commands, mut receiver) = mpsc::channel(1);
        let handle = StorageHandle {
            commands: commands.clone(),
            draft_revision: Arc::default(),
        };
        let (reply, _response) = oneshot::channel::<Result<WorkerStats, StorageError>>();
        commands
            .try_send(Command::Stats { reply })
            .expect("queue should accept one command");
        let record = MessageRecord {
            message_id: "msg_1".into(),
            session_id: "ses_1".into(),
            order_ms: 1,
            payload: serde_json::json!({"id": "msg_1"}),
            revision: 1,
            observed_ms: 1,
        };
        let error = handle
            .try_cache_message(
                ServerId::new(),
                SessionId::try_new("ses_1").expect("session id"),
                record,
            )
            .expect_err("a full queue must not be reported as enqueued");
        assert!(matches!(error, StorageError::QueueFull));
        drop(receiver.try_recv());
    }

    #[tokio::test]
    async fn a_closed_command_queue_rejects_a_cache_write_distinctly() {
        let (commands, receiver) = mpsc::channel(1);
        let handle = StorageHandle {
            commands,
            draft_revision: Arc::default(),
        };
        drop(receiver);
        let record = MessageRecord {
            message_id: "msg_1".into(),
            session_id: "ses_1".into(),
            order_ms: 1,
            payload: serde_json::json!({"id": "msg_1"}),
            revision: 1,
            observed_ms: 1,
        };
        let error = handle
            .try_cache_message(
                ServerId::new(),
                SessionId::try_new("ses_1").expect("session id"),
                record,
            )
            .expect_err("a closed queue must not be reported as enqueued");
        assert!(matches!(error, StorageError::QueueClosed));
    }

    #[tokio::test]
    async fn a_full_command_queue_rejects_a_session_cache_write() {
        let (commands, mut receiver) = mpsc::channel(1);
        let handle = StorageHandle {
            commands: commands.clone(),
            draft_revision: Arc::default(),
        };
        let (reply, _response) = oneshot::channel::<Result<WorkerStats, StorageError>>();
        commands
            .try_send(Command::Stats { reply })
            .expect("queue should accept one command");
        let record = SessionRecord {
            session_id: "ses_1".into(),
            project_id: "prj_a".into(),
            location: "/srv/repo".into(),
            title: "Session".into(),
            parent_session_id: None,
            updated_ms: 1,
            archived: false,
            revision: 1,
        };
        let error = handle
            .try_cache_session(ServerId::new(), record)
            .expect_err("a full queue must not be reported as enqueued");
        assert!(matches!(error, StorageError::QueueFull));
        drop(receiver.try_recv());
    }

    #[tokio::test]
    async fn a_closed_command_queue_rejects_a_session_cache_write_distinctly() {
        let (commands, receiver) = mpsc::channel(1);
        let handle = StorageHandle {
            commands,
            draft_revision: Arc::default(),
        };
        drop(receiver);
        let record = SessionRecord {
            session_id: "ses_1".into(),
            project_id: "prj_a".into(),
            location: "/srv/repo".into(),
            title: "Session".into(),
            parent_session_id: None,
            updated_ms: 1,
            archived: false,
            revision: 1,
        };
        let error = handle
            .try_cache_session(ServerId::new(), record)
            .expect_err("a closed queue must not be reported as enqueued");
        assert!(matches!(error, StorageError::QueueClosed));
    }

    #[test]
    fn pending_cap_drops_oldest_records() {
        let metrics = Metrics::default();
        let mut pending = Pending {
            cap_bytes: 512,
            ..Pending::default()
        };
        let server = ServerId::new();
        let session = SessionId::try_new("ses_1").expect("session");
        for index in 0..20_i64 {
            pending.push_message(
                server,
                session.clone(),
                MessageRecord {
                    message_id: format!("msg_{index}"),
                    session_id: "ses_1".into(),
                    order_ms: index,
                    payload: serde_json::json!({"blob": "x".repeat(128)}),
                    revision: (index + 1) as u64,
                    observed_ms: index,
                },
                &metrics,
            );
        }
        assert!(
            pending.bytes <= 512,
            "pending bytes {} exceed cap",
            pending.bytes
        );
        assert!(
            pending.len() < 20,
            "cap must drop records, kept {}",
            pending.len()
        );
        assert!(metrics.cache_evicted_bytes.load(Ordering::Relaxed) > 0);
    }

    #[test]
    fn pending_cap_evicts_by_arrival_not_key_order() {
        let metrics = Metrics::default();
        let server = ServerId::new();
        let session = SessionId::try_new("ses_1").expect("session");
        let record = |message_id: &str, revision: u64| MessageRecord {
            message_id: message_id.into(),
            session_id: "ses_1".into(),
            order_ms: revision as i64,
            payload: serde_json::json!({"blob": "x".repeat(128)}),
            revision,
            observed_ms: 1,
        };
        let one = estimate(&record("msg_z", 1));
        let mut pending = Pending {
            cap_bytes: one + one / 2,
            ..Pending::default()
        };
        let kept = |pending: &Pending, message_id: &str| {
            pending
                .messages
                .contains_key(&(server, session.clone(), message_id.to_owned()))
        };
        // msg_z arrives first, msg_a second. Eviction must drop the
        // oldest arrival (msg_z), not the lexicographically first key.
        pending.push_message(server, session.clone(), record("msg_z", 1), &metrics);
        pending.push_message(server, session.clone(), record("msg_a", 2), &metrics);
        assert!(!kept(&pending, "msg_z"), "oldest arrival must be evicted");
        assert!(kept(&pending, "msg_a"), "just-pushed record must survive");
    }
}
