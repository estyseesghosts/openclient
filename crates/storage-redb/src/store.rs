//! The one app-controlled store.
//!
//! # Ownership
//!
//! Opening a database returns a [`Store`] that owns this process's writer.
//! Callers still funnel every call through one storage worker per process:
//! every method here blocks.
//!
//! Several processes may hold the same file at once. Developers run more than
//! one client against a profile, so the database opens in redb's
//! [`ConcurrencyMode::MultiWriter`], which serializes write transactions across
//! processes with byte-range locks instead of locking the whole file.
//!
//! # Freshness
//!
//! Session and message writes carry a monotonic local revision. A write whose
//! revision is lower than the stored one is rejected as [`CachePut::Stale`] and
//! changes nothing, including secondary indexes. This is the boundary that
//! stops a delayed HTTP page from overwriting newer streamed state.
//!
//! # Privacy
//!
//! Profiles store a sanitized endpoint and no secret. Drafts and cached
//! transcripts are local plaintext; `clear_cache` removes message payloads
//! while keeping profiles, sessions, drafts, view state and preferences.

use std::path::Path;
use std::path::PathBuf;

use identity::ServerId;
use identity::SessionId;
use redb::Builder;
use redb::ConcurrencyMode;
use redb::Database;
use redb::ReadableDatabase;
use redb::ReadableTable;
use redb::TableDefinition;

use crate::batch::BatchOutcome;
use crate::batch::StoreBatch;
use crate::keys;
use crate::queue::QueueChange;
use crate::queue::QueueRecall;
use crate::queue::QueueRecord;
use crate::queue::QueueRefusal;
use crate::record;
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

const SCHEMA_METADATA: TableDefinition<'_, &str, u64> = TableDefinition::new("schema_metadata");
const SERVER_PROFILES: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("server_profiles");
const PENDING_UNPAIR: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("pending_unpair");
const PROFILE_IDENTITIES: TableDefinition<'_, &[u8], &[u8]> =
    TableDefinition::new("profile_identities");
/// Credential references a profile write is about to change. Older builds
/// ignore the table, which only delays cleanup, so the schema version stays.
const CREDENTIAL_JOURNAL: TableDefinition<'_, &str, ()> =
    TableDefinition::new("credential_journal");
const SESSION_RECORDS: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("session_records");
const SESSION_BY_PROJECT: TableDefinition<'_, &[u8], &[u8]> =
    TableDefinition::new("session_by_project");
const MESSAGE_RECORDS: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("message_records");
const MESSAGE_BY_SESSION: TableDefinition<'_, &[u8], &[u8]> =
    TableDefinition::new("message_by_session");
const DRAFT_RECORDS: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("draft_records");
const SUBMISSION_RECORDS: TableDefinition<'_, &[u8], &[u8]> =
    TableDefinition::new("submission_records");
const VIEW_STATE: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("view_state");
const PREFERENCES: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("preferences");

const PLAN_RECORDS: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("plan_records");

const QUEUE_RECORDS: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("queue_records");
const HISTORY_RECORDS: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("history_records");

/// Accepted prompts kept per server and project.
const HISTORY_ENTRIES: usize = 100;
/// A longer prompt is not kept in history.
const HISTORY_ENTRY_BYTES: usize = 32 * 1024;

const PRESENT: &[u8] = &[1];

fn delete_prefix(
    table: &mut redb::Table<'_, &[u8], &[u8]>,
    prefix: &[u8],
) -> Result<(), StorageError> {
    let mut keys = Vec::new();
    for entry in table.range(prefix..)? {
        let (key, _) = entry?;
        if !key.value().starts_with(prefix) {
            break;
        }
        keys.push(key.value().to_vec());
    }
    for key in keys {
        table.remove(key.as_slice())?;
    }
    Ok(())
}

fn view_state_belongs_to(key: &[u8], uuid: &[u8; 16]) -> bool {
    let Some(length) = key.get(0..2) else {
        return false;
    };
    let length = usize::from(u16::from_be_bytes([length[0], length[1]]));
    key.get(2 + length..2 + length + 16) == Some(uuid.as_slice())
}

fn stored_draft(
    table: &impl ReadableTable<&'static [u8], &'static [u8]>,
    key: &[u8],
) -> Result<Option<DraftRecord>, StorageError> {
    let Some(value) = table.get(key)? else {
        return Ok(None);
    };
    record::decode("draft_records", record::DRAFT_VERSION, value.value()).map(Some)
}

/// Writes a draft unless a newer revision is already stored.
fn write_newer_draft(
    table: &mut redb::Table<'_, &[u8], &[u8]>,
    key: &[u8],
    draft: &DraftRecord,
) -> Result<CachePut, StorageError> {
    if stored_draft(table, key)?.is_some_and(|stored| stored.revision > draft.revision) {
        return Ok(CachePut::Stale);
    }
    let bytes = record::encode(record::DRAFT_VERSION, draft)?;
    table.insert(key, bytes.as_slice())?;
    Ok(CachePut::Written)
}

fn removal(revision: u64) -> DraftRecord {
    DraftRecord {
        revision,
        removed: true,
        ..DraftRecord::default()
    }
}

/// State of an existing cache record under a key we are about to write.
enum ExistingRecord<T> {
    Absent,
    Valid(T),
    Undecodable,
    Newer,
}

struct EvictionCandidate {
    observed_ms: i64,
    key: Vec<u8>,
    raw: Vec<u8>,
    record: Option<MessageRecord>,
}

/// Classifies an existing cache record without letting a damaged payload or a
/// record from a newer build abort a whole cache operation.
fn read_cache_record<T: serde::de::DeserializeOwned>(
    table: &'static str,
    supported: u16,
    bytes: &[u8],
) -> Result<ExistingRecord<T>, StorageError> {
    match record::decode(table, supported, bytes) {
        Ok(record) => Ok(ExistingRecord::Valid(record)),
        Err(StorageError::NewerRecord { .. }) => Ok(ExistingRecord::Newer),
        Err(StorageError::Decode(_)) | Err(StorageError::Corrupt { .. }) => {
            Ok(ExistingRecord::Undecodable)
        }
        Err(error) => Err(error),
    }
}

fn remove_message_index_entries(
    index: &mut redb::Table<'_, &[u8], &[u8]>,
    server: ServerId,
    session: &SessionId,
    message_id: &str,
) -> Result<(), StorageError> {
    let prefix = keys::message_prefix(server, session);
    let mut stale = Vec::new();
    for entry in index.range(prefix.as_slice()..)? {
        let (key, _) = entry?;
        if !key.value().starts_with(&prefix) {
            break;
        }
        if keys::message_by_session_message_id(key.value(), prefix.len()) == Some(message_id) {
            stale.push(key.value().to_vec());
        }
    }
    for key in stale {
        index.remove(key.as_slice())?;
    }
    Ok(())
}

fn remove_session_index_entries(
    index: &mut redb::Table<'_, &[u8], &[u8]>,
    server: ServerId,
    session: &SessionId,
) -> Result<(), StorageError> {
    let prefix = keys::server_prefix(server);
    let mut stale = Vec::new();
    for entry in index.range(prefix.as_slice()..)? {
        let (key, _) = entry?;
        if !key.value().starts_with(&prefix) {
            break;
        }
        if keys::session_by_project_session_id(key.value()) == Some(session.as_str()) {
            stale.push(key.value().to_vec());
        }
    }
    for key in stale {
        index.remove(key.as_slice())?;
    }
    Ok(())
}

pub(crate) fn validate_key_component(field: &'static str, value: &str) -> Result<(), StorageError> {
    // Key components are length-prefixed with a u16, so a component over
    // u16::MAX bytes would saturate the prefix while the full text is still
    // written, making shorter keys byte-prefixes of longer ones. Reject
    // over-cap components instead of clamping them.
    if value.is_empty() || value.len() > usize::from(u16::MAX) {
        return Err(StorageError::Invalid { field });
    }
    Ok(())
}

fn session_id(record: &SessionRecord) -> Result<SessionId, StorageError> {
    SessionId::try_new(record.session_id.clone()).map_err(|_| StorageError::Invalid {
        field: "session_id",
    })
}

/// An open profile database.
#[derive(Debug)]
pub struct Store {
    db: Database,
    profile_lock_path: PathBuf,
}

impl Store {
    /// Opens or creates the profile database and checks its schema.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Open`] if the database cannot be created or opened, [`StorageError::ProfileLock`] if its path cannot be canonicalized, and [`StorageError::NewerSchema`] if an existing database was written by a newer build. Other storage failures during schema setup return the transaction, table, or commit variants.
    pub fn open(path: &Path) -> Result<Self, StorageError> {
        let db = Builder::new()
            .set_concurrency_mode(ConcurrencyMode::MultiWriter)
            .create(path)
            .map_err(StorageError::Open)?;
        // Canonicalize after redb creates the file so aliases to one database
        // do not acquire different coordination locks.
        let canonical = std::fs::canonicalize(path).map_err(StorageError::ProfileLock)?;
        let mut lock_path = canonical.as_os_str().to_os_string();
        lock_path.push(".profile-lock");
        let store = Self {
            db,
            profile_lock_path: PathBuf::from(lock_path),
        };
        store.check_schema()?;
        Ok(store)
    }

    /// Serializes credential operations across processes sharing this database.
    /// The returned file releases the lock on drop; do not hold it across await.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::ProfileLock`] if the lock file cannot be opened or the lock cannot be acquired.
    pub fn lock_profile_operations(&self) -> Result<std::fs::File, StorageError> {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&self.profile_lock_path)
            .map_err(StorageError::ProfileLock)?;
        file.lock().map_err(StorageError::ProfileLock)?;
        Ok(file)
    }

    /// Rejects a database written by a newer build and stamps a new one.
    ///
    /// Nothing is destroyed: an unsupported schema returns an error so the
    /// caller can offer read-only export or ask the user to upgrade.
    fn check_schema(&self) -> Result<(), StorageError> {
        let transaction = self.db.begin_write()?;
        {
            let mut table = transaction.open_table(SCHEMA_METADATA)?;
            let found = table.get("schema_version")?.map(|value| value.value());
            match found {
                Some(found) if found > record::SCHEMA_VERSION => {
                    return Err(StorageError::NewerSchema {
                        found,
                        supported: record::SCHEMA_VERSION,
                    });
                }
                Some(found) if found < record::SCHEMA_VERSION => {
                    table.insert("schema_version", record::SCHEMA_VERSION)?;
                }
                Some(_) => {}
                None => {
                    table.insert("schema_version", record::SCHEMA_VERSION)?;
                }
            }
        }
        // redb reports a missing table as an error rather than an empty table,
        // so every table is created here (the only migration point).
        transaction.open_table(SERVER_PROFILES)?;
        transaction.open_table(PENDING_UNPAIR)?;
        transaction.open_table(PROFILE_IDENTITIES)?;
        transaction.open_table(CREDENTIAL_JOURNAL)?;
        transaction.open_table(SESSION_RECORDS)?;
        transaction.open_table(SESSION_BY_PROJECT)?;
        transaction.open_table(MESSAGE_RECORDS)?;
        transaction.open_table(MESSAGE_BY_SESSION)?;
        transaction.open_table(DRAFT_RECORDS)?;
        transaction.open_table(SUBMISSION_RECORDS)?;
        transaction.open_table(VIEW_STATE)?;
        transaction.open_table(PREFERENCES)?;
        transaction.open_table(PLAN_RECORDS)?;
        transaction.open_table(HISTORY_RECORDS)?;
        transaction.open_table(QUEUE_RECORDS)?;
        transaction.commit()?;
        Ok(())
    }

    /// Reported schema version.
    ///
    /// # Errors
    ///
    /// Returns a transaction, table, or value error if the schema version cannot be read.
    pub fn schema_version(&self) -> Result<u64, StorageError> {
        let transaction = self.db.begin_read()?;
        let table = transaction.open_table(SCHEMA_METADATA)?;
        let value = table.get("schema_version")?;
        Ok(value.map_or(record::SCHEMA_VERSION, |value| value.value()))
    }

    /// Records credential references before a profile write stages or displaces
    /// them, so an interrupted write can be cleaned up.
    ///
    /// # Errors
    ///
    /// Returns a transaction, table, or value error if the references cannot be recorded. The write is one transaction, so either every reference is recorded or none is.
    pub fn journal_credentials(&self, references: &[&str]) -> Result<(), StorageError> {
        let transaction = self.db.begin_write()?;
        {
            let mut table = transaction.open_table(CREDENTIAL_JOURNAL)?;
            for reference in references {
                table.insert(*reference, ())?;
            }
        }
        transaction.commit()?;
        Ok(())
    }

    /// Credential references whose outcome has not been settled.
    ///
    /// # Errors
    ///
    /// Returns a transaction, table, or value error if the journal cannot be read.
    pub fn journaled_credentials(&self) -> Result<Vec<String>, StorageError> {
        let transaction = self.db.begin_read()?;
        let table = transaction.open_table(CREDENTIAL_JOURNAL)?;
        let mut result = Vec::new();
        for entry in table.iter()? {
            result.push(entry?.0.value().to_owned());
        }
        Ok(result)
    }

    /// Drops one settled credential reference from the journal.
    ///
    /// # Errors
    ///
    /// Returns a transaction, table, or value error if the removal cannot be committed.
    pub fn forget_credential(&self, reference: &str) -> Result<(), StorageError> {
        let transaction = self.db.begin_write()?;
        transaction
            .open_table(CREDENTIAL_JOURNAL)?
            .remove(reference)?;
        transaction.commit()?;
        Ok(())
    }

    /// Returns all unfinished unpair operations, including detached cleanup.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Corrupt`] if a journal key is not a server UUID, [`StorageError::Decode`] or [`StorageError::NewerRecord`] if an entry cannot be read, and transaction, table, or value errors if the read fails.
    pub fn pending_unpairs(&self) -> Result<Vec<(ServerId, record::PendingUnpair)>, StorageError> {
        let transaction = self.db.begin_read()?;
        let table = transaction.open_table(PENDING_UNPAIR)?;
        let mut result = Vec::new();
        for entry in table.iter()? {
            let (key, value) = entry?;
            let uuid = uuid::Uuid::from_slice(key.value()).map_err(|_| StorageError::Corrupt {
                table: "pending_unpair",
                reason: "journal key is not a server UUID",
            })?;
            result.push((
                ServerId::from_uuid(uuid),
                record::decode("pending_unpair", 1, value.value())?,
            ));
        }
        Ok(result)
    }

    /// Reserves an unchanged profile before modifying its protected credential.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::ProfileChanged`] if the record is not in the preparing phase or the stored profile or identity no longer matches it, and [`StorageError::UnpairPending`] if a removal is already journaled for the server. Encoding, decoding, and storage failures are returned as their own variants.
    pub fn begin_unpair(
        &self,
        server: ServerId,
        pending: &record::PendingUnpair,
    ) -> Result<(), StorageError> {
        if pending.phase != record::UnpairPhase::Preparing {
            return Err(StorageError::ProfileChanged);
        }
        let bytes = record::encode(1, pending)?;
        let transaction = self.db.begin_write()?;
        {
            let key = keys::server_profile(server);
            let profiles = transaction.open_table(SERVER_PROFILES)?;
            let current = profiles
                .get(key.as_slice())?
                .map(|v| record::decode_profile(v.value()))
                .transpose()?;
            if current.as_ref() != Some(&pending.profile) {
                return Err(StorageError::ProfileChanged);
            }
            let identities = transaction.open_table(PROFILE_IDENTITIES)?;
            let identity: Option<record::ProfileIdentity> = identities
                .get(key.as_slice())?
                .map(|v| record::decode("profile_identities", 1, v.value()))
                .transpose()?;
            let identity = identity.unwrap_or(record::ProfileIdentity {
                harness: pending.profile.harness,
                generation: 0,
            });
            if identity != pending.identity {
                return Err(StorageError::ProfileChanged);
            }
            let mut journal = transaction.open_table(PENDING_UNPAIR)?;
            if journal.get(key.as_slice())?.is_some() {
                return Err(StorageError::UnpairPending);
            }
            journal.insert(key.as_slice(), bytes.as_slice())?;
        }
        transaction.commit()?;
        Ok(())
    }

    /// Transitions a journal entry only if its exact previous state matches.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::ProfileChanged`] if the phase change is not allowed or the stored journal entry differs from `expected`, and [`StorageError::UnpairPending`] if a backup-ready entry would be removed. Encoding, decoding, and storage failures are returned as their own variants.
    pub fn replace_pending_unpair(
        &self,
        server: ServerId,
        expected: &record::PendingUnpair,
        next: Option<&record::PendingUnpair>,
    ) -> Result<(), StorageError> {
        if let Some(next) = next {
            let valid = matches!(
                (&expected.phase, &next.phase),
                (
                    record::UnpairPhase::Preparing,
                    record::UnpairPhase::BackupReady
                ) | (
                    record::UnpairPhase::BackupReady,
                    record::UnpairPhase::Restored
                )
            );
            if !valid
                || next.operation != expected.operation
                || next.profile != expected.profile
                || next.backup_ref != expected.backup_ref
            {
                return Err(StorageError::ProfileChanged);
            }
        } else if expected.phase == record::UnpairPhase::BackupReady {
            return Err(StorageError::UnpairPending);
        }
        let bytes = next.map(|entry| record::encode(1, entry)).transpose()?;
        let transaction = self.db.begin_write()?;
        {
            let key = keys::server_profile(server);
            let mut journal = transaction.open_table(PENDING_UNPAIR)?;
            let current: Option<record::PendingUnpair> = journal
                .get(key.as_slice())?
                .map(|v| record::decode("pending_unpair", 1, v.value()))
                .transpose()?;
            if current.as_ref() != Some(expected) {
                return Err(StorageError::ProfileChanged);
            }
            match bytes {
                Some(bytes) => {
                    journal.insert(key.as_slice(), bytes.as_slice())?;
                }
                None => {
                    journal.remove(key.as_slice())?;
                }
            }
        }
        transaction.commit()?;
        Ok(())
    }

    /// Creates a profile for a never-used server identity.
    /// Updates and deliberate re-pairing must use a captured snapshot.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::ProfileChanged`] if a profile or identity already exists for the server and differs from `profile`, and any error from [`Store::compare_and_put_profile`].
    pub fn put_profile(
        &self,
        server: ServerId,
        profile: &ServerProfile,
    ) -> Result<(), StorageError> {
        let snapshot = self.profile_snapshot(server)?;
        if snapshot.profile.as_ref() == Some(profile) {
            return Ok(());
        }
        if snapshot.profile.is_some() || snapshot.identity.is_some() {
            return Err(StorageError::ProfileChanged);
        }
        self.compare_and_put_profile(server, &snapshot, profile)
    }

    /// Atomically writes a profile only if its captured generation still matches.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::UnpairPending`] if a removal is journaled for the server, [`StorageError::ProfileChanged`] if the stored profile or identity no longer matches `expected`, [`StorageError::HarnessMismatch`] if the server was paired with a different harness, and [`StorageError::Invalid`] if the profile generation would overflow.
    pub fn compare_and_put_profile(
        &self,
        server: ServerId,
        expected: &record::ProfileSnapshot,
        profile: &ServerProfile,
    ) -> Result<(), StorageError> {
        let bytes = record::encode(record::PROFILE_VERSION, profile)?;
        let transaction = self.db.begin_write()?;
        {
            let key = keys::server_profile(server);
            if transaction
                .open_table(PENDING_UNPAIR)?
                .get(key.as_slice())?
                .is_some()
            {
                return Err(StorageError::UnpairPending);
            }
            let mut profiles = transaction.open_table(SERVER_PROFILES)?;
            let current: Option<ServerProfile> = profiles
                .get(key.as_slice())?
                .map(|v| record::decode_profile(v.value()))
                .transpose()?;
            let mut identities = transaction.open_table(PROFILE_IDENTITIES)?;
            let identity: Option<record::ProfileIdentity> = identities
                .get(key.as_slice())?
                .map(|v| record::decode("profile_identities", 1, v.value()))
                .transpose()?;
            let identity = identity.or_else(|| {
                current.as_ref().map(|p| record::ProfileIdentity {
                    harness: p.harness,
                    generation: 0,
                })
            });
            if current != expected.profile || identity != expected.identity {
                return Err(StorageError::ProfileChanged);
            }
            if identity
                .as_ref()
                .is_some_and(|id| id.harness != profile.harness)
            {
                return Err(StorageError::HarnessMismatch);
            }
            let generation = identity
                .as_ref()
                .map_or(0, |id| id.generation)
                .checked_add(1)
                .ok_or(StorageError::Invalid {
                    field: "profile generation overflow",
                })?;
            let next = record::ProfileIdentity {
                harness: profile.harness,
                generation,
            };
            let identity_bytes = record::encode(1, &next)?;
            profiles.insert(key.as_slice(), bytes.as_slice())?;
            identities.insert(key.as_slice(), identity_bytes.as_slice())?;
        }
        transaction.commit()?;
        Ok(())
    }

    /// Reads a profile and its persistent generation from one snapshot.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::UnpairPending`] if a removal is journaled for the server, and decoding or storage errors otherwise.
    pub fn profile_snapshot(
        &self,
        server: ServerId,
    ) -> Result<record::ProfileSnapshot, StorageError> {
        let transaction = self.db.begin_read()?;
        let key = keys::server_profile(server);
        if transaction
            .open_table(PENDING_UNPAIR)?
            .get(key.as_slice())?
            .is_some()
        {
            return Err(StorageError::UnpairPending);
        }
        let profiles = transaction.open_table(SERVER_PROFILES)?;
        let profile: Option<ServerProfile> = profiles
            .get(key.as_slice())?
            .map(|v| record::decode_profile(v.value()))
            .transpose()?;
        let identities = transaction.open_table(PROFILE_IDENTITIES)?;
        let identity: Option<record::ProfileIdentity> = identities
            .get(key.as_slice())?
            .map(|v| record::decode("profile_identities", 1, v.value()))
            .transpose()?;
        let identity = identity.or_else(|| {
            profile.as_ref().map(|p| record::ProfileIdentity {
                harness: p.harness,
                generation: 0,
            })
        });
        Ok(record::ProfileSnapshot { profile, identity })
    }

    /// Reads one server profile.
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`Store::profile_snapshot`].
    pub fn profile(&self, server: ServerId) -> Result<Option<ServerProfile>, StorageError> {
        Ok(self.profile_snapshot(server)?.profile)
    }

    /// Lists every paired server and its profile.
    ///
    /// Registration is durable: pairing writes a profile here, and startup may
    /// reconnect through it without asking the person to enter the endpoint
    /// again. Ordering is the table's byte order; callers that present the
    /// list sort it.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::UnpairPending`] if any removal is journaled, [`StorageError::Corrupt`] if a profile key is not a server UUID, and decoding or storage errors otherwise.
    pub fn profiles(&self) -> Result<Vec<(ServerId, ServerProfile)>, StorageError> {
        let transaction = self.db.begin_read()?;
        if transaction
            .open_table(PENDING_UNPAIR)?
            .iter()?
            .next()
            .transpose()?
            .is_some()
        {
            return Err(StorageError::UnpairPending);
        }
        let table = transaction.open_table(SERVER_PROFILES)?;
        let mut profiles = Vec::new();
        for entry in table.iter()? {
            let (key, value) = entry?;
            let key = key.value();
            if key.len() != 16 {
                return Err(StorageError::Corrupt {
                    table: "server_profiles",
                    reason: "profile key is not a server UUID",
                });
            }
            let uuid = uuid::Uuid::from_slice(key).map_err(|_| StorageError::Corrupt {
                table: "server_profiles",
                reason: "profile key is not a server UUID",
            })?;
            let profile = record::decode_profile(value.value())?;
            profiles.push((ServerId::from_uuid(uuid), profile));
        }
        Ok(profiles)
    }

    /// Permanently deletes a server's profile and every record scoped to it.
    ///
    /// This is the *forget* operation. Disconnecting a supervisor leaves the
    /// durable profile intact; only this method removes local data. Session
    /// records, both session indexes, messages, both message indexes, drafts
    /// and view state are deleted in one write transaction. The caller is
    /// responsible for removing any platform credential reference first or
    /// afterwards; credentials are never stored in redb.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::UnpairPending`] if a removal is journaled for the server, and storage or decoding errors otherwise.
    pub fn forget_server(&self, server: ServerId) -> Result<(), StorageError> {
        self.forget_server_if(server, None, None, None)
    }

    /// Atomically forgets a server only while its profile matches the observed record.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::ProfileChanged`] if `expected` has no profile or the stored profile or identity no longer matches it, and the same errors as [`Store::forget_server`] otherwise.
    pub fn compare_and_forget_server(
        &self,
        server: ServerId,
        expected: &record::ProfileSnapshot,
    ) -> Result<(), StorageError> {
        let Some(profile) = expected.profile.as_ref() else {
            return Err(StorageError::ProfileChanged);
        };
        self.forget_server_if(server, Some(profile), Some(expected), None)
    }

    /// Deletes scoped data and durably records pending backup cleanup atomically.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::ProfileChanged`] if the phase is not backup-ready or the stored profile or identity differs from `pending`, [`StorageError::UnpairPending`] if the journal entry no longer matches `pending`, and storage errors otherwise.
    pub fn finish_unpair(
        &self,
        server: ServerId,
        pending: &record::PendingUnpair,
    ) -> Result<(), StorageError> {
        if pending.phase != record::UnpairPhase::BackupReady {
            return Err(StorageError::ProfileChanged);
        }
        let snapshot = record::ProfileSnapshot {
            profile: Some(pending.profile.clone()),
            identity: Some(pending.identity.clone()),
        };
        self.forget_server_if(
            server,
            Some(&pending.profile),
            Some(&snapshot),
            Some(pending),
        )
    }

    fn forget_server_if(
        &self,
        server: ServerId,
        expected: Option<&ServerProfile>,
        expected_snapshot: Option<&record::ProfileSnapshot>,
        pending: Option<&record::PendingUnpair>,
    ) -> Result<(), StorageError> {
        let prefix = server.as_uuid().as_bytes().to_vec();
        let uuid = *server.as_uuid().as_bytes();
        let transaction = self.db.begin_write()?;
        {
            let key = keys::server_profile(server);
            let profiles = transaction.open_table(SERVER_PROFILES)?;
            let current: Option<ServerProfile> = profiles
                .get(key.as_slice())?
                .map(|v| record::decode_profile(v.value()))
                .transpose()?;
            let mut identities = transaction.open_table(PROFILE_IDENTITIES)?;
            let identity: Option<record::ProfileIdentity> = identities
                .get(key.as_slice())?
                .map(|v| record::decode("profile_identities", 1, v.value()))
                .transpose()?;
            let identity = identity.or_else(|| {
                current.as_ref().map(|p| record::ProfileIdentity {
                    harness: p.harness,
                    generation: 0,
                })
            });
            if let Some(expected) = expected_snapshot {
                if current != expected.profile || identity != expected.identity {
                    return Err(StorageError::ProfileChanged);
                }
            }
            if let Some(mut identity) = identity {
                identity.generation =
                    identity
                        .generation
                        .checked_add(1)
                        .ok_or(StorageError::Invalid {
                            field: "profile generation overflow",
                        })?;
                let bytes = record::encode(1, &identity)?;
                identities.insert(key.as_slice(), bytes.as_slice())?;
            }
        }
        {
            let key = keys::server_profile(server);
            let mut journal = transaction.open_table(PENDING_UNPAIR)?;
            let current: Option<record::PendingUnpair> = journal
                .get(key.as_slice())?
                .map(|v| record::decode("pending_unpair", 1, v.value()))
                .transpose()?;
            if current.as_ref() != pending {
                return Err(StorageError::UnpairPending);
            }
            if let Some(pending) = pending {
                let mut detached = pending.clone();
                detached.phase = record::UnpairPhase::Detached;
                let bytes = record::encode(1, &detached)?;
                journal.insert(key.as_slice(), bytes.as_slice())?;
            }
        }
        {
            let mut profiles = transaction.open_table(SERVER_PROFILES)?;
            if let Some(expected) = expected {
                let current = profiles
                    .get(keys::server_profile(server).as_slice())?
                    .map(|value| record::decode_profile(value.value()))
                    .transpose()?;
                if current.as_ref() != Some(expected) {
                    return Err(StorageError::ProfileChanged);
                }
            }
            profiles.remove(keys::server_profile(server).as_slice())?;
        }
        {
            let mut sessions = transaction.open_table(SESSION_RECORDS)?;
            delete_prefix(&mut sessions, &prefix)?;
            let mut index = transaction.open_table(SESSION_BY_PROJECT)?;
            delete_prefix(&mut index, &prefix)?;
        }
        {
            let mut messages = transaction.open_table(MESSAGE_RECORDS)?;
            delete_prefix(&mut messages, &prefix)?;
            let mut index = transaction.open_table(MESSAGE_BY_SESSION)?;
            delete_prefix(&mut index, &prefix)?;
        }
        {
            let mut drafts = transaction.open_table(DRAFT_RECORDS)?;
            delete_prefix(&mut drafts, &prefix)?;
            let mut submissions = transaction.open_table(SUBMISSION_RECORDS)?;
            delete_prefix(&mut submissions, &prefix)?;
            let mut plans = transaction.open_table(PLAN_RECORDS)?;
            delete_prefix(&mut plans, &prefix)?;
            let mut history = transaction.open_table(HISTORY_RECORDS)?;
            delete_prefix(&mut history, &prefix)?;
            let mut queues = transaction.open_table(QUEUE_RECORDS)?;
            delete_prefix(&mut queues, &prefix)?;
        }
        {
            let mut views = transaction.open_table(VIEW_STATE)?;
            let mut keys: Vec<Vec<u8>> = Vec::new();
            for entry in views.iter()? {
                let (key, _) = entry?;
                if view_state_belongs_to(key.value(), &uuid) {
                    keys.push(key.value().to_vec());
                }
            }
            for key in keys {
                views.remove(key.as_slice())?;
            }
        }
        transaction.commit()?;
        Ok(())
    }

    /// Writes a session and moves its project index atomically.
    ///
    /// A lower revision is stale and leaves both the record and the index
    /// untouched, so a delayed page cannot undo a `session.moved`.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if the project or location is not a valid key component, and transaction, table, commit, or value errors if the write fails. A stale revision or a newer-version cached summary that is left in place is not an error; both return [`CachePut::Stale`]. An undecodable cached summary is replaced by this write.
    pub fn upsert_session(
        &self,
        server: ServerId,
        record: &SessionRecord,
    ) -> Result<CachePut, StorageError> {
        validate_key_component("project_id", &record.project_id)?;
        validate_key_component("location", &record.location)?;
        let session = session_id(record)?;

        let transaction = self.db.begin_write()?;
        let outcome = {
            let mut records = transaction.open_table(SESSION_RECORDS)?;
            let mut index = transaction.open_table(SESSION_BY_PROJECT)?;
            // Staleness is checked against the record read inside this same
            // write transaction, so a concurrent writer in another process
            // cannot land a newer revision between the check and the write.
            let key = keys::session_record(server, &session);
            let existing = match records.get(key.as_slice())? {
                Some(value) => read_cache_record::<SessionRecord>(
                    "session_records",
                    record::SESSION_VERSION,
                    value.value(),
                )?,
                None => ExistingRecord::Absent,
            };
            let stale = match &existing {
                ExistingRecord::Newer => true,
                ExistingRecord::Valid(existing) => existing.revision > record.revision,
                ExistingRecord::Absent | ExistingRecord::Undecodable => false,
            };
            if stale {
                CachePut::Stale
            } else {
                match &existing {
                    ExistingRecord::Valid(existing) => {
                        if existing.project_id != record.project_id
                            || existing.location != record.location
                            || existing.updated_ms != record.updated_ms
                        {
                            index.remove(
                                keys::session_by_project(
                                    server,
                                    &existing.project_id,
                                    &existing.location,
                                    existing.updated_ms,
                                    &session,
                                )
                                .as_slice(),
                            )?;
                        }
                    }
                    ExistingRecord::Undecodable => {
                        // The cached summary cannot be read, so its old index
                        // entry cannot be named from the record.
                        remove_session_index_entries(&mut index, server, &session)?;
                    }
                    ExistingRecord::Absent | ExistingRecord::Newer => {}
                }
                index.insert(
                    keys::session_by_project(
                        server,
                        &record.project_id,
                        &record.location,
                        record.updated_ms,
                        &session,
                    )
                    .as_slice(),
                    PRESENT,
                )?;
                let bytes = record::encode(record::SESSION_VERSION, record)?;
                records.insert(key.as_slice(), bytes.as_slice())?;
                CachePut::Written
            }
        };
        transaction.commit()?;
        Ok(outcome)
    }

    /// Applies session and message records in one write transaction.
    ///
    /// Stale records are skipped without touching their index entries. An
    /// undecodable cached record is replaced, and a record from a newer build
    /// is skipped and left untouched. Invalid input rejects the whole batch,
    /// so the transaction is not partially applied.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if a key component is invalid or a message does not belong to its stated session. Any such error rejects the whole batch. Storage errors also reject it, while stale and skipped records are reported as [`CachePut::Stale`] rather than as errors.
    pub fn commit_batch(&self, batch: &StoreBatch) -> Result<BatchOutcome, StorageError> {
        let transaction = self.db.begin_write()?;
        let mut session_outcomes = Vec::with_capacity(batch.sessions().len());
        let mut message_outcomes = Vec::with_capacity(batch.messages().len());
        {
            let mut sessions = transaction.open_table(SESSION_RECORDS)?;
            let mut session_index = transaction.open_table(SESSION_BY_PROJECT)?;
            let mut messages = transaction.open_table(MESSAGE_RECORDS)?;
            let mut message_index = transaction.open_table(MESSAGE_BY_SESSION)?;

            for (server, record) in batch.sessions() {
                validate_key_component("project_id", &record.project_id)?;
                validate_key_component("location", &record.location)?;
                let session = session_id(record)?;
                let key = keys::session_record(*server, &session);
                let existing = match sessions.get(key.as_slice())? {
                    Some(value) => read_cache_record::<SessionRecord>(
                        "session_records",
                        record::SESSION_VERSION,
                        value.value(),
                    )?,
                    None => ExistingRecord::Absent,
                };
                let stale = match &existing {
                    ExistingRecord::Newer => true,
                    ExistingRecord::Valid(existing) => existing.revision > record.revision,
                    ExistingRecord::Absent | ExistingRecord::Undecodable => false,
                };
                if stale {
                    session_outcomes.push(CachePut::Stale);
                    continue;
                }
                match &existing {
                    ExistingRecord::Valid(existing) => {
                        if existing.project_id != record.project_id
                            || existing.location != record.location
                            || existing.updated_ms != record.updated_ms
                        {
                            session_index.remove(
                                keys::session_by_project(
                                    *server,
                                    &existing.project_id,
                                    &existing.location,
                                    existing.updated_ms,
                                    &session,
                                )
                                .as_slice(),
                            )?;
                        }
                    }
                    ExistingRecord::Undecodable => {
                        remove_session_index_entries(&mut session_index, *server, &session)?;
                    }
                    ExistingRecord::Absent | ExistingRecord::Newer => {}
                }
                session_index.insert(
                    keys::session_by_project(
                        *server,
                        &record.project_id,
                        &record.location,
                        record.updated_ms,
                        &session,
                    )
                    .as_slice(),
                    PRESENT,
                )?;
                let bytes = record::encode(record::SESSION_VERSION, record)?;
                sessions.insert(key.as_slice(), bytes.as_slice())?;
                session_outcomes.push(CachePut::Written);
            }

            for (server, session, record) in batch.messages() {
                validate_key_component("message_id", &record.message_id)?;
                validate_key_component("session_id", &record.session_id)?;
                if record.session_id != session.as_str() {
                    return Err(StorageError::Invalid {
                        field: "session_id",
                    });
                }
                let key = keys::message_record(*server, session, &record.message_id);
                let existing = match messages.get(key.as_slice())? {
                    Some(value) => read_cache_record::<MessageRecord>(
                        "message_records",
                        record::MESSAGE_VERSION,
                        value.value(),
                    )?,
                    None => ExistingRecord::Absent,
                };
                let stale = match &existing {
                    ExistingRecord::Newer => true,
                    ExistingRecord::Valid(existing) => existing.revision > record.revision,
                    ExistingRecord::Absent | ExistingRecord::Undecodable => false,
                };
                if stale {
                    message_outcomes.push(CachePut::Stale);
                    continue;
                }
                match &existing {
                    ExistingRecord::Valid(existing) => {
                        if existing.order_ms != record.order_ms {
                            message_index.remove(
                                keys::message_by_session(
                                    *server,
                                    session,
                                    existing.order_ms,
                                    &existing.message_id,
                                )
                                .as_slice(),
                            )?;
                        }
                    }
                    ExistingRecord::Undecodable => {
                        remove_message_index_entries(
                            &mut message_index,
                            *server,
                            session,
                            &record.message_id,
                        )?;
                    }
                    ExistingRecord::Absent | ExistingRecord::Newer => {}
                }
                message_index.insert(
                    keys::message_by_session(*server, session, record.order_ms, &record.message_id)
                        .as_slice(),
                    PRESENT,
                )?;
                let bytes = record::encode(record::MESSAGE_VERSION, record)?;
                messages.insert(key.as_slice(), bytes.as_slice())?;
                message_outcomes.push(CachePut::Written);
            }
        }
        transaction.commit()?;
        Ok(BatchOutcome::new(session_outcomes, message_outcomes))
    }

    /// Reads one session.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Decode`] if the stored record cannot be decoded, and transaction, table, or value errors if the read fails.
    pub fn session(
        &self,
        server: ServerId,
        session: &SessionId,
    ) -> Result<Option<SessionRecord>, StorageError> {
        let transaction = self.db.begin_read()?;
        let table = transaction.open_table(SESSION_RECORDS)?;
        let Some(value) = table.get(keys::session_record(server, session).as_slice())? else {
            return Ok(None);
        };
        record::decode("session_records", record::SESSION_VERSION, value.value()).map(Some)
    }

    /// Lists one project/location binding, newest first.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if the project or location is not a valid key component, and decoding or storage errors if the read fails.
    pub fn sessions_in_project(
        &self,
        server: ServerId,
        project_id: &str,
        location: &str,
    ) -> Result<Vec<SessionRecord>, StorageError> {
        validate_key_component("project_id", project_id)?;
        validate_key_component("location", location)?;
        let prefix = keys::session_by_project_prefix(server, project_id, location);
        let transaction = self.db.begin_read()?;
        let index = transaction.open_table(SESSION_BY_PROJECT)?;
        let records = transaction.open_table(SESSION_RECORDS)?;
        let mut session_ids = Vec::new();
        for entry in index.range(prefix.as_slice()..)? {
            let (key, _) = entry?;
            if !key.value().starts_with(&prefix) {
                break;
            }
            session_ids.push(decode_session_id_suffix(key.value(), prefix.len() + 8)?);
        }
        drop(index);
        let mut sessions = Vec::new();
        for session in &session_ids {
            let key = keys::session_record(server, session);
            if let Some(value) = records.get(key.as_slice())? {
                sessions.push(record::decode(
                    "session_records",
                    record::SESSION_VERSION,
                    value.value(),
                )?);
            }
        }
        sessions.reverse();
        Ok(sessions)
    }

    /// Writes a message payload unless a newer revision is cached.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if an identifier is not a valid key component or the session does not match the record, and encoding, decoding, or storage errors otherwise.
    pub fn put_message(
        &self,
        server: ServerId,
        session: &SessionId,
        record: &MessageRecord,
    ) -> Result<CachePut, StorageError> {
        validate_key_component("message_id", &record.message_id)?;
        validate_key_component("session_id", &record.session_id)?;
        if record.session_id != session.as_str() {
            return Err(StorageError::Invalid {
                field: "session_id",
            });
        }
        let transaction = self.db.begin_write()?;
        let outcome = {
            let mut records = transaction.open_table(MESSAGE_RECORDS)?;
            let mut index = transaction.open_table(MESSAGE_BY_SESSION)?;
            // As in upsert_session, the staleness read happens inside the
            // write transaction rather than before it.
            let key = keys::message_record(server, session, &record.message_id);
            let existing = match records.get(key.as_slice())? {
                Some(value) => read_cache_record::<MessageRecord>(
                    "message_records",
                    record::MESSAGE_VERSION,
                    value.value(),
                )?,
                None => ExistingRecord::Absent,
            };
            let stale = match &existing {
                ExistingRecord::Newer => true,
                ExistingRecord::Valid(existing) => existing.revision > record.revision,
                ExistingRecord::Absent | ExistingRecord::Undecodable => false,
            };
            if stale {
                CachePut::Stale
            } else {
                match &existing {
                    ExistingRecord::Valid(existing) => {
                        if existing.order_ms != record.order_ms {
                            index.remove(
                                keys::message_by_session(
                                    server,
                                    session,
                                    existing.order_ms,
                                    &existing.message_id,
                                )
                                .as_slice(),
                            )?;
                        }
                    }
                    ExistingRecord::Undecodable => {
                        remove_message_index_entries(
                            &mut index,
                            server,
                            session,
                            &record.message_id,
                        )?;
                    }
                    ExistingRecord::Absent | ExistingRecord::Newer => {}
                }
                index.insert(
                    keys::message_by_session(server, session, record.order_ms, &record.message_id)
                        .as_slice(),
                    PRESENT,
                )?;
                let bytes = record::encode(record::MESSAGE_VERSION, record)?;
                records.insert(key.as_slice(), bytes.as_slice())?;
                CachePut::Written
            }
        };
        transaction.commit()?;
        Ok(outcome)
    }

    /// Reads one cached message.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if `message_id` is not a valid key component, and decoding or storage errors if the read fails.
    pub fn message(
        &self,
        server: ServerId,
        session: &SessionId,
        message_id: &str,
    ) -> Result<Option<MessageRecord>, StorageError> {
        validate_key_component("message_id", message_id)?;
        let transaction = self.db.begin_read()?;
        let table = transaction.open_table(MESSAGE_RECORDS)?;
        let Some(value) =
            table.get(keys::message_record(server, session, message_id).as_slice())?
        else {
            return Ok(None);
        };
        record::decode("message_records", record::MESSAGE_VERSION, value.value()).map(Some)
    }

    /// Lists one session's cached messages in server order.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Decode`] if a cached message cannot be decoded, and transaction, table, or value errors if the read fails.
    pub fn messages(
        &self,
        server: ServerId,
        session: &SessionId,
    ) -> Result<Vec<MessageRecord>, StorageError> {
        let prefix = keys::message_prefix(server, session);
        let transaction = self.db.begin_read()?;
        let index = transaction.open_table(MESSAGE_BY_SESSION)?;
        let records = transaction.open_table(MESSAGE_RECORDS)?;
        let mut message_ids = Vec::new();
        for entry in index.range(prefix.as_slice()..)? {
            let (key, _) = entry?;
            if !key.value().starts_with(&prefix) {
                break;
            }
            message_ids.push(decode_message_id_suffix(key.value(), prefix.len() + 8)?);
        }
        drop(index);
        let mut messages = Vec::new();
        for message_id in &message_ids {
            let key = keys::message_record(server, session, message_id);
            if let Some(value) = records.get(key.as_slice())? {
                messages.push(record::decode(
                    "message_records",
                    record::MESSAGE_VERSION,
                    value.value(),
                )?);
            }
        }
        Ok(messages)
    }

    /// Highest stored revision for one session's cached messages.
    ///
    /// The caller seeds its durable sequence from this value so a restarted
    /// process cannot reuse a lower revision after a clock change. Only keys
    /// and revision fields are read; message payloads are not decoded. A
    /// cached record that cannot be read is skipped rather than failing the
    /// whole sequence: it is advisory cache state that the server can replace.
    ///
    /// # Errors
    ///
    /// Returns transaction, table, or value errors if the message table cannot
    /// be read.
    pub fn latest_message_revision(
        &self,
        server: ServerId,
        session: &SessionId,
    ) -> Result<u64, StorageError> {
        let prefix = keys::message_prefix(server, session);
        let transaction = self.db.begin_read()?;
        let table = transaction.open_table(MESSAGE_RECORDS)?;
        let mut latest = 0_u64;
        for entry in table.range(prefix.as_slice()..)? {
            let (key, value) = entry?;
            if !key.value().starts_with(&prefix) {
                break;
            }
            match record::decode_message_revision(value.value()) {
                Ok(revision) => latest = latest.max(revision),
                Err(
                    StorageError::Decode(_)
                    | StorageError::NewerRecord { .. }
                    | StorageError::Corrupt { .. },
                ) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(latest)
    }

    /// Bytes retained by cached message payloads, keys included.
    ///
    /// # Errors
    ///
    /// Returns transaction, table, or value errors if the message table cannot be read.
    pub fn cache_bytes(&self) -> Result<u64, StorageError> {
        let transaction = self.db.begin_read()?;
        let table = transaction.open_table(MESSAGE_RECORDS)?;
        let mut total = 0_u64;
        for entry in table.iter()? {
            let (key, value) = entry?;
            total = total
                .saturating_add(key.value().len() as u64)
                .saturating_add(value.value().len() as u64);
        }
        Ok(total)
    }

    /// Evicts the oldest cached messages until the byte budget holds.
    ///
    /// Payloads and their indexes are removed in one transaction, so a crash
    /// cannot leave an index entry pointing at a missing payload.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Corrupt`] if a cached message has an invalid session ID, and storage errors if the scan or eviction fails. An undecodable cached message is evicted first, and a newer-version record is left in place. Eviction commits in a single transaction, so an error leaves the cache unchanged.
    pub fn enforce_cache_budget(&self, max_bytes: u64) -> Result<u64, StorageError> {
        let total = self.cache_bytes()?;
        if total <= max_bytes {
            return Ok(total);
        }
        let mut candidates = Vec::new();
        {
            let transaction = self.db.begin_read()?;
            let table = transaction.open_table(MESSAGE_RECORDS)?;
            for entry in table.iter()? {
                let (key, value) = entry?;
                let raw = value.value().to_vec();
                match read_cache_record::<MessageRecord>(
                    "message_records",
                    record::MESSAGE_VERSION,
                    &raw,
                )? {
                    // A record from a newer build may hold data this build
                    // cannot understand, and the user may return to it. Leave
                    // it in place; it still counts toward the total.
                    ExistingRecord::Newer => continue,
                    ExistingRecord::Valid(record) => {
                        let observed_ms = record.observed_ms;
                        candidates.push(EvictionCandidate {
                            observed_ms,
                            key: key.value().to_vec(),
                            raw,
                            record: Some(record),
                        });
                    }
                    ExistingRecord::Undecodable => {
                        // Cache payloads can be fetched again, so a record that
                        // cannot be decoded is the first eviction candidate.
                        candidates.push(EvictionCandidate {
                            observed_ms: i64::MIN,
                            key: key.value().to_vec(),
                            raw,
                            record: None,
                        });
                    }
                    ExistingRecord::Absent => {}
                }
            }
        }
        candidates.sort_by_key(|candidate| candidate.observed_ms);

        let transaction = self.db.begin_write()?;
        let total = {
            let mut records = transaction.open_table(MESSAGE_RECORDS)?;
            let mut index = transaction.open_table(MESSAGE_BY_SESSION)?;
            // Recompute the total and re-read each candidate inside the
            // write transaction: a record updated after the scan must not
            // be evicted, and the reported remainder must match the table.
            let mut total = 0_u64;
            for entry in records.iter()? {
                let (key, value) = entry?;
                total = total
                    .saturating_add(key.value().len() as u64)
                    .saturating_add(value.value().len() as u64);
            }
            for candidate in candidates {
                if total <= max_bytes {
                    break;
                }
                let size = {
                    let Some(value) = records.get(candidate.key.as_slice())? else {
                        continue;
                    };
                    if value.value() != candidate.raw.as_slice() {
                        continue;
                    }
                    candidate.key.len() as u64 + value.value().len() as u64
                };
                match candidate.record {
                    Some(record) => {
                        let session =
                            SessionId::try_new(record.session_id.clone()).map_err(|_| {
                                StorageError::Corrupt {
                                    table: "message_records",
                                    reason: "session id is not valid",
                                }
                            })?;
                        index.remove(
                            keys::message_by_session(
                                server_of_key(&candidate.key),
                                &session,
                                record.order_ms,
                                &record.message_id,
                            )
                            .as_slice(),
                        )?;
                    }
                    None => {
                        let (server, session, message_id) = keys::message_record_parts(
                            &candidate.key,
                        )
                        .ok_or(StorageError::Corrupt {
                            table: "message_records",
                            reason: "key is not a valid message key",
                        })?;
                        remove_message_index_entries(
                            &mut index,
                            server,
                            &session,
                            &message_id,
                        )?;
                    }
                }
                records.remove(candidate.key.as_slice())?;
                total = total.saturating_sub(size);
            }
            total
        };
        transaction.commit()?;
        Ok(total)
    }

    /// Removes cached messages while keeping drafts, profiles and view state.
    ///
    /// # Errors
    ///
    /// Returns transaction, table, or commit errors if the cache cannot be cleared; the transaction is then not applied.
    pub fn clear_cache(&self) -> Result<(), StorageError> {
        let transaction = self.db.begin_write()?;
        {
            let mut records = transaction.open_table(MESSAGE_RECORDS)?;
            records.retain(|_, _| false)?;
            let mut index = transaction.open_table(MESSAGE_BY_SESSION)?;
            index.retain(|_, _| false)?;
        }
        transaction.commit()?;
        Ok(())
    }

    /// Counts one more use of this database for draft revisions.
    ///
    /// # Errors
    ///
    /// Returns transaction, table, value, or commit errors if the epoch cannot be advanced.
    pub fn begin_draft_epoch(&self) -> Result<u64, StorageError> {
        let transaction = self.db.begin_write()?;
        let next = {
            let mut table = transaction.open_table(SCHEMA_METADATA)?;
            let next = table.get("draft_epoch")?.map_or(0, |value| value.value()) + 1;
            table.insert("draft_epoch", next)?;
            next
        };
        transaction.commit()?;
        Ok(next)
    }

    /// Stores a draft unless a newer revision is stored.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if `scope` is not a valid key component, and encoding, decoding, or storage errors if the write fails.
    pub fn put_draft(
        &self,
        server: ServerId,
        scope: &str,
        draft: &DraftRecord,
    ) -> Result<CachePut, StorageError> {
        validate_key_component("scope", scope)?;
        let transaction = self.db.begin_write()?;
        let outcome = {
            let mut table = transaction.open_table(DRAFT_RECORDS)?;
            write_newer_draft(&mut table, &keys::draft(server, scope), draft)?
        };
        transaction.commit()?;
        Ok(outcome)
    }

    /// Reads a draft. A removed draft reads as absent.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if `scope` is not a valid key component, and decoding or storage errors if the read fails.
    pub fn draft(
        &self,
        server: ServerId,
        scope: &str,
    ) -> Result<Option<DraftRecord>, StorageError> {
        validate_key_component("scope", scope)?;
        let transaction = self.db.begin_read()?;
        let table = transaction.open_table(DRAFT_RECORDS)?;
        Ok(stored_draft(&table, &keys::draft(server, scope))?.filter(|draft| !draft.removed))
    }

    /// Removes a draft as of `revision`, leaving a marker that rejects older
    /// writes still in flight.
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`Store::put_draft`].
    pub fn remove_draft(
        &self,
        server: ServerId,
        scope: &str,
        revision: u64,
    ) -> Result<CachePut, StorageError> {
        self.put_draft(server, scope, &removal(revision))
    }

    /// Records a sent prompt and, in the same transaction, retires the unsent
    /// draft unless it is newer than the submission.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if `scope` is not a valid key component, and encoding or storage errors if the transaction fails. The submission and the draft retirement commit together or not at all.
    pub fn submit_draft(
        &self,
        server: ServerId,
        scope: &str,
        submission: &SubmissionRecord,
    ) -> Result<(), StorageError> {
        validate_key_component("scope", scope)?;
        let bytes = record::encode(record::SUBMISSION_VERSION, submission)?;
        let key = keys::submission(server, scope, submission.revision, submission.operation);
        let transaction = self.db.begin_write()?;
        {
            let mut submissions = transaction.open_table(SUBMISSION_RECORDS)?;
            submissions.insert(key.as_slice(), bytes.as_slice())?;
            let mut drafts = transaction.open_table(DRAFT_RECORDS)?;
            write_newer_draft(
                &mut drafts,
                &keys::draft(server, scope),
                &removal(submission.revision),
            )?;
        }
        transaction.commit()?;
        Ok(())
    }

    /// Forgets exactly one submission.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if `scope` is not a valid key component, and storage errors if the removal cannot be committed.
    pub fn settle_submission(
        &self,
        server: ServerId,
        scope: &str,
        revision: u64,
        operation: u64,
    ) -> Result<(), StorageError> {
        validate_key_component("scope", scope)?;
        let transaction = self.db.begin_write()?;
        {
            let mut table = transaction.open_table(SUBMISSION_RECORDS)?;
            table.remove(keys::submission(server, scope, revision, operation).as_slice())?;
        }
        transaction.commit()?;
        Ok(())
    }

    /// Moves one submission back into the unsent draft, atomically.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if `scope` is not a valid key component, and encoding, decoding, or storage errors if the write fails. The submission is removed only when the draft write is applied.
    pub fn recover_submission(
        &self,
        server: ServerId,
        scope: &str,
        revision: u64,
        operation: u64,
        draft: &DraftRecord,
    ) -> Result<CachePut, StorageError> {
        validate_key_component("scope", scope)?;
        let transaction = self.db.begin_write()?;
        let outcome = {
            let mut drafts = transaction.open_table(DRAFT_RECORDS)?;
            let outcome = write_newer_draft(&mut drafts, &keys::draft(server, scope), draft)?;
            if outcome == CachePut::Written {
                let mut submissions = transaction.open_table(SUBMISSION_RECORDS)?;
                submissions
                    .remove(keys::submission(server, scope, revision, operation).as_slice())?;
            }
            outcome
        };
        transaction.commit()?;
        Ok(outcome)
    }

    /// Removes the unsent draft and every submission of one scope.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if `scope` is not a valid key component, and decoding or storage errors if the removal fails.
    pub fn discard_session_drafts(
        &self,
        server: ServerId,
        scope: &str,
        revision: u64,
    ) -> Result<(), StorageError> {
        validate_key_component("scope", scope)?;
        let key = keys::draft(server, scope);
        let transaction = self.db.begin_write()?;
        {
            let mut drafts = transaction.open_table(DRAFT_RECORDS)?;
            let outcome = write_newer_draft(&mut drafts, &key, &removal(revision))?;
            // Only delete submissions when the removal was actually written,
            // or the stored draft is already a removal at the same or a
            // newer revision. A stale discard must not wipe the settled
            // history of a draft that is still alive.
            let already_removed = outcome == CachePut::Stale
                && stored_draft(&drafts, &key)?
                    .is_some_and(|stored| stored.removed && stored.revision >= revision);
            if outcome == CachePut::Written || already_removed {
                let mut submissions = transaction.open_table(SUBMISSION_RECORDS)?;
                delete_prefix(&mut submissions, &key)?;
            }
        }
        transaction.commit()?;
        Ok(())
    }

    /// Unsettled submissions for one scope, oldest first.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if `scope` is not a valid key component, [`StorageError::Decode`] if a submission cannot be decoded, and transaction, table, or value errors if the read fails.
    pub fn submissions(
        &self,
        server: ServerId,
        scope: &str,
    ) -> Result<Vec<SubmissionRecord>, StorageError> {
        validate_key_component("scope", scope)?;
        let prefix = keys::draft(server, scope);
        let transaction = self.db.begin_read()?;
        let table = transaction.open_table(SUBMISSION_RECORDS)?;
        let mut found = Vec::new();
        for entry in table.range(prefix.as_slice()..)? {
            let (key, value) = entry?;
            if !key.value().starts_with(&prefix) {
                break;
            }
            found.push(record::decode(
                "submission_records",
                record::SUBMISSION_VERSION,
                value.value(),
            )?);
        }
        Ok(found)
    }

    /// Accepted prompts of one project, oldest first.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if `project` is not a valid key component, and decoding or storage errors if the read fails.
    pub fn history(&self, server: ServerId, project: &str) -> Result<Vec<String>, StorageError> {
        validate_key_component("project", project)?;
        let transaction = self.db.begin_read()?;
        let table = transaction.open_table(HISTORY_RECORDS)?;
        let Some(value) = table.get(keys::draft(server, project).as_slice())? else {
            return Ok(Vec::new());
        };
        record::decode("history_records", record::HISTORY_VERSION, value.value())
    }

    /// Appends an accepted prompt, moving an identical one to the end, and
    /// returns the entries now stored. Blank and oversized text is skipped.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if `project` is not a valid key component, and decoding, encoding, or storage errors if the update fails. Blank or oversized text is not an error; the existing entries are returned unchanged.
    pub fn append_history(
        &self,
        server: ServerId,
        project: &str,
        text: &str,
    ) -> Result<Vec<String>, StorageError> {
        validate_key_component("project", project)?;
        let key = keys::draft(server, project);
        let transaction = self.db.begin_write()?;
        let entries = {
            let mut table = transaction.open_table(HISTORY_RECORDS)?;
            let mut entries: Vec<String> = match table.get(key.as_slice())? {
                Some(value) => {
                    record::decode("history_records", record::HISTORY_VERSION, value.value())?
                }
                None => Vec::new(),
            };
            if !text.trim().is_empty() && text.len() <= HISTORY_ENTRY_BYTES {
                entries.retain(|entry| entry != text);
                entries.push(text.to_owned());
                let excess = entries.len().saturating_sub(HISTORY_ENTRIES);
                entries.drain(..excess);
                let bytes = record::encode(record::HISTORY_VERSION, &entries)?;
                table.insert(key.as_slice(), bytes.as_slice())?;
            }
            entries
        };
        transaction.commit()?;
        Ok(entries)
    }

    /// Reads one session's plan document.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Decode`] or [`StorageError::NewerRecord`] if the stored plan cannot be read, and transaction, table, or value errors if the read fails.
    pub fn plan(
        &self,
        server: ServerId,
        session: &SessionId,
    ) -> Result<Option<PlanRecord>, StorageError> {
        let transaction = self.db.begin_read()?;
        let table = transaction.open_table(PLAN_RECORDS)?;
        let Some(value) = table.get(keys::session_record(server, session).as_slice())? else {
            return Ok(None);
        };
        record::decode("plan_records", record::PLAN_VERSION, value.value()).map(Some)
    }

    /// Writes a plan only if the stored revision is still `expected`; zero
    /// means no document is stored yet.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if the revision cannot be advanced, and decoding, encoding, or storage errors otherwise. A stale `expected` revision is not an error; it returns [`PlanWrite::Conflict`] with the stored plan.
    pub fn put_plan(
        &self,
        server: ServerId,
        session: &SessionId,
        expected: u64,
        body: &str,
    ) -> Result<PlanWrite, StorageError> {
        let key = keys::session_record(server, session);
        let transaction = self.db.begin_write()?;
        let outcome = {
            let mut table = transaction.open_table(PLAN_RECORDS)?;
            let stored: Option<PlanRecord> = match table.get(key.as_slice())? {
                Some(value) => Some(record::decode(
                    "plan_records",
                    record::PLAN_VERSION,
                    value.value(),
                )?),
                None => None,
            };
            if stored.as_ref().map_or(0, |record| record.revision) == expected {
                let Some(next_revision) = expected.checked_add(1) else {
                    return Err(StorageError::Invalid { field: "revision" });
                };
                let next = PlanRecord {
                    revision: next_revision,
                    body: body.to_owned(),
                };
                let bytes = record::encode(record::PLAN_VERSION, &next)?;
                table.insert(key.as_slice(), bytes.as_slice())?;
                PlanWrite::Written(next.revision)
            } else {
                PlanWrite::Conflict(stored)
            }
        };
        transaction.commit()?;
        Ok(outcome)
    }

    /// Removes the plan of a deleted session.
    ///
    /// # Errors
    ///
    /// Returns transaction, table, or commit errors if the plan cannot be removed.
    pub fn remove_plan(&self, server: ServerId, session: &SessionId) -> Result<(), StorageError> {
        let transaction = self.db.begin_write()?;
        {
            let mut table = transaction.open_table(PLAN_RECORDS)?;
            table.remove(keys::session_record(server, session).as_slice())?;
        }
        transaction.commit()?;
        Ok(())
    }

    /// Applies one queue transition atomically and returns the stored queue.
    /// A refused transition writes nothing.
    ///
    /// # Errors
    ///
    /// Returns decoding, encoding, or storage errors if the queue cannot be read or written. A refused transition is not an error; it is reported in the returned outcome and nothing is written.
    pub fn update_queue(
        &self,
        server: ServerId,
        session: &SessionId,
        change: Option<QueueChange>,
    ) -> Result<(QueueRecord, Result<(), QueueRefusal>), StorageError> {
        let key = keys::session_record(server, session);
        let transaction = self.db.begin_write()?;
        let (queue, outcome, changed) = {
            let mut table = transaction.open_table(QUEUE_RECORDS)?;
            let mut queue: QueueRecord = match table.get(key.as_slice())? {
                Some(value) => {
                    record::decode("queue_records", record::QUEUE_VERSION, value.value())?
                }
                None => QueueRecord::default(),
            };
            let before = queue.revision;
            let outcome = change.map_or(Ok(()), |change| queue.apply(change));
            let changed = queue.revision != before;
            if changed {
                let bytes = record::encode(record::QUEUE_VERSION, &queue)?;
                table.insert(key.as_slice(), bytes.as_slice())?;
            }
            (queue, outcome, changed)
        };
        if changed {
            transaction.commit()?;
        }
        Ok((queue, outcome))
    }

    /// Transfers one undispatched entry into an empty draft in one write.
    ///
    /// The caller supplies the saved draft scope for this exact session and a
    /// revision from its draft writer. Existing drafts and newer removals
    /// cause a refusal with both records intact.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if `scope` is neither the session's own scope nor one of its reader scopes, and decoding, encoding, or storage errors otherwise. Refusals, such as an occupied draft or a stale entry, are returned in [`QueueRecall`] rather than as errors.
    pub fn recall_queued_prompt(
        &self,
        session: &identity::SessionKey,
        scope: &str,
        id: u64,
        entry_revision: u64,
        draft_revision: u64,
    ) -> Result<QueueRecall, StorageError> {
        validate_key_component("scope", scope)?;
        let owner = session.session().as_str();
        if scope != owner
            && !scope
                .strip_prefix(owner)
                .and_then(|suffix| suffix.strip_prefix('@'))
                .is_some_and(|reader| !reader.is_empty())
        {
            return Err(StorageError::Invalid { field: "scope" });
        }
        let queue_key = keys::session_record(session.server(), session.session());
        let draft_key = keys::draft(session.server(), scope);
        let transaction = self.db.begin_write()?;
        let (queue, draft) = {
            let mut queues = transaction.open_table(QUEUE_RECORDS)?;
            let mut drafts = transaction.open_table(DRAFT_RECORDS)?;
            if let Some(previous) = stored_draft(&drafts, &draft_key)? {
                if !previous.removed {
                    return Ok(Err(QueueRefusal::DraftOccupied));
                }
                if previous.revision >= draft_revision {
                    return Ok(Err(QueueRefusal::DraftChanged));
                }
            }
            let mut queue: QueueRecord = match queues.get(queue_key.as_slice())? {
                Some(value) => {
                    record::decode("queue_records", record::QUEUE_VERSION, value.value())?
                }
                None => return Ok(Err(QueueRefusal::Stale)),
            };
            let entry = match queue.recall(id, entry_revision) {
                Ok(entry) => entry,
                Err(refusal) => return Ok(Err(refusal)),
            };
            let draft = DraftRecord {
                text: entry.text,
                revision: draft_revision,
                recalled_files: entry.files,
                ..DraftRecord::default()
            };
            let queue_bytes = record::encode(record::QUEUE_VERSION, &queue)?;
            let draft_bytes = record::encode(record::DRAFT_VERSION, &draft)?;
            queues.insert(queue_key.as_slice(), queue_bytes.as_slice())?;
            drafts.insert(draft_key.as_slice(), draft_bytes.as_slice())?;
            (queue, draft)
        };
        transaction.commit()?;
        Ok(Ok((queue, draft)))
    }

    /// Stores per-window reading state.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if `installation` or `window` is not a valid key component, and encoding or storage errors if the write fails.
    pub fn put_view_state(
        &self,
        installation: &str,
        server: ServerId,
        session: &SessionId,
        window: &str,
        state: &ViewStateRecord,
    ) -> Result<(), StorageError> {
        validate_key_component("installation", installation)?;
        validate_key_component("window", window)?;
        let bytes = record::encode(record::VIEW_STATE_VERSION, state)?;
        let transaction = self.db.begin_write()?;
        {
            let mut table = transaction.open_table(VIEW_STATE)?;
            table.insert(
                keys::view_state(installation, server, session, window).as_slice(),
                bytes.as_slice(),
            )?;
        }
        transaction.commit()?;
        Ok(())
    }

    /// Reads per-window reading state.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if `installation` or `window` is not a valid key component, and decoding or storage errors if the read fails.
    pub fn view_state(
        &self,
        installation: &str,
        server: ServerId,
        session: &SessionId,
        window: &str,
    ) -> Result<Option<ViewStateRecord>, StorageError> {
        validate_key_component("installation", installation)?;
        validate_key_component("window", window)?;
        let transaction = self.db.begin_read()?;
        let table = transaction.open_table(VIEW_STATE)?;
        let Some(value) =
            table.get(keys::view_state(installation, server, session, window).as_slice())?
        else {
            return Ok(None);
        };
        record::decode("view_state", record::VIEW_STATE_VERSION, value.value()).map(Some)
    }

    /// Stores a non-secret preference string.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if `name` is not a valid key component, and encoding or storage errors if the write fails.
    pub fn put_preference(&self, name: &str, value: &str) -> Result<(), StorageError> {
        validate_key_component("name", name)?;
        let bytes = record::encode(record::PREFERENCE_VERSION, &value.to_string())?;
        let transaction = self.db.begin_write()?;
        {
            let mut table = transaction.open_table(PREFERENCES)?;
            table.insert(keys::preference(name).as_slice(), bytes.as_slice())?;
        }
        transaction.commit()?;
        Ok(())
    }

    /// Reads, changes and writes one preference in a single write
    /// transaction, so a concurrent writer's change is merged rather than
    /// overwritten. `update` receives the stored value and returns the value
    /// to store, or `None` to leave it as it is. Returns what is stored after.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if `name` is not a valid key component, and decoding, encoding, or storage errors if the read or write fails. When `update` returns `None`, nothing is written.
    pub fn update_preference(
        &self,
        name: &str,
        update: impl FnOnce(Option<String>) -> Option<String>,
    ) -> Result<Option<String>, StorageError> {
        validate_key_component("name", name)?;
        let key = keys::preference(name);
        let transaction = self.db.begin_write()?;
        let stored = {
            let table = transaction.open_table(PREFERENCES)?;
            let value = table.get(key.as_slice())?;
            match value {
                Some(value) => Some(record::decode::<String>(
                    "preferences",
                    record::PREFERENCE_VERSION,
                    value.value(),
                )?),
                None => None,
            }
        };
        let Some(next) = update(stored.clone()) else {
            return Ok(stored);
        };
        let bytes = record::encode(record::PREFERENCE_VERSION, &next)?;
        {
            let mut table = transaction.open_table(PREFERENCES)?;
            table.insert(key.as_slice(), bytes.as_slice())?;
        }
        transaction.commit()?;
        Ok(Some(next))
    }

    /// Reads a preference string.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Invalid`] if `name` is not a valid key component, and decoding or storage errors if the read fails.
    pub fn preference(&self, name: &str) -> Result<Option<String>, StorageError> {
        validate_key_component("name", name)?;
        let transaction = self.db.begin_read()?;
        let table = transaction.open_table(PREFERENCES)?;
        let Some(value) = table.get(keys::preference(name).as_slice())? else {
            return Ok(None);
        };
        record::decode("preferences", record::PREFERENCE_VERSION, value.value()).map(Some)
    }
}

/// The trailing component of an index key, which is always a length-prefixed
/// session ID.
fn decode_session_id_suffix(key: &[u8], offset: usize) -> Result<SessionId, StorageError> {
    decode_suffix(key, offset).and_then(|value| {
        SessionId::try_new(value).map_err(|_| StorageError::Corrupt {
            table: "session_by_project",
            reason: "session id is not valid",
        })
    })
}

fn decode_message_id_suffix(key: &[u8], offset: usize) -> Result<String, StorageError> {
    decode_suffix(key, offset)
}

fn decode_suffix(key: &[u8], offset: usize) -> Result<String, StorageError> {
    let Some(header) = key.get(offset..offset + 2) else {
        return Err(StorageError::Corrupt {
            table: "index",
            reason: "missing length prefix",
        });
    };
    let length = usize::from(u16::from_be_bytes([header[0], header[1]]));
    let Some(bytes) = key.get(offset + 2..offset + 2 + length) else {
        return Err(StorageError::Corrupt {
            table: "index",
            reason: "truncated component",
        });
    };
    String::from_utf8(bytes.to_vec()).map_err(|_| StorageError::Corrupt {
        table: "index",
        reason: "component is not UTF-8",
    })
}

/// Recovers the owning server from a message record key. Keys begin with the
/// 16-byte UUID, so this is a structural read, not a guess.
fn server_of_key(key: &[u8]) -> ServerId {
    let mut bytes = [0_u8; 16];
    let taken = key.get(..16).unwrap_or_default();
    bytes[..taken.len()].copy_from_slice(taken);
    ServerId::from_uuid(uuid::Uuid::from_bytes(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn put_plan_at_u64_max_is_an_error_not_an_overflow() {
        let path = std::env::temp_dir().join(format!("sandcat-plan-{}.redb", uuid::Uuid::new_v4()));
        let store = Store::open(&path).expect("open");
        let server = ServerId::new();
        let session = SessionId::try_new("ses_1").expect("session");
        // Seed a plan already at the maximum revision.
        {
            let transaction = store.db.begin_write().expect("write");
            {
                let mut table = transaction.open_table(PLAN_RECORDS).expect("table");
                let record = PlanRecord {
                    revision: u64::MAX,
                    body: "last".into(),
                };
                let bytes = record::encode(record::PLAN_VERSION, &record).expect("encode");
                table
                    .insert(
                        keys::session_record(server, &session).as_slice(),
                        bytes.as_slice(),
                    )
                    .expect("insert");
            }
            transaction.commit().expect("commit");
        }
        let error = store
            .put_plan(server, &session, u64::MAX, "overflow")
            .expect_err("must not overflow");
        assert!(matches!(error, StorageError::Invalid { field: "revision" }));
        assert_eq!(
            store
                .plan(server, &session)
                .expect("read")
                .expect("present")
                .body,
            "last"
        );
        drop(std::fs::remove_file(&path));
    }

    #[test]
    fn validate_rejects_overlong_components() {
        assert!(validate_key_component("location", &"x".repeat(65_535)).is_ok());
        assert!(matches!(
            validate_key_component("location", &"x".repeat(65_536)),
            Err(StorageError::Invalid { field: "location" })
        ));
    }
}
