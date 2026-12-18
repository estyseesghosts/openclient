//! Opening a copy of a store written before profiles recorded a harness.

use std::path::Path;
use std::path::PathBuf;

use identity::ServerId;
use redb::ReadableDatabase;
use redb::ReadableTable;
use redb::TableDefinition;
use storage_redb::DraftRecord;
use storage_redb::HarnessKind;
use storage_redb::ServerProfile;
use storage_redb::Store;
use uuid::Uuid;

const METADATA: TableDefinition<'_, &str, u64> = TableDefinition::new("schema_metadata");
const PROFILES: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("server_profiles");

struct TempStore(PathBuf);

impl TempStore {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("sandcat-migration-{}.redb", Uuid::new_v4())))
    }
}

impl Drop for TempStore {
    fn drop(&mut self) {
        drop(std::fs::remove_file(&self.0));
        let mut lock = self.0.as_os_str().to_os_string();
        lock.push(".profile-lock");
        drop(std::fs::remove_file(lock));
    }
}

/// Rewrites every profile as the version 2 record, which had no harness, and
/// stamps the first schema.
fn age(path: &Path) {
    let database = redb::Database::create(path).expect("raw open");
    let transaction = database.begin_write().expect("write");
    {
        let mut profiles = transaction.open_table(PROFILES).expect("profiles");
        let rows: Vec<(Vec<u8>, Vec<u8>)> = profiles
            .iter()
            .expect("iterate")
            .map(|row| {
                let (key, value) = row.expect("row");
                (key.value().to_vec(), value.value().to_vec())
            })
            .collect();
        for (key, value) in rows {
            // Records are a big-endian `u16` version followed by JSON.
            let mut body: serde_json::Value =
                serde_json::from_slice(&value[2..]).expect("profile json");
            body.as_object_mut().expect("object").remove("harness");
            let mut old = 2_u16.to_be_bytes().to_vec();
            old.extend(serde_json::to_vec(&body).expect("encode"));
            profiles
                .insert(key.as_slice(), old.as_slice())
                .expect("insert");
        }
        let mut metadata = transaction.open_table(METADATA).expect("metadata");
        metadata.insert("schema_version", 1).expect("schema");
    }
    transaction.commit().expect("commit");
}

fn schema(path: &Path) -> u64 {
    let database = redb::Database::create(path).expect("raw open");
    let transaction = database.begin_read().expect("read");
    let table = transaction.open_table(METADATA).expect("metadata");
    let found = table
        .get("schema_version")
        .expect("get")
        .expect("stamped")
        .value();
    found
}

fn profile() -> ServerProfile {
    ServerProfile {
        codex: None,
        amaretto: None,
        harness: HarnessKind::OpenCode,
        alias: Some("old".into()),
        endpoint: "https://example.test".into(),
        local: false,
        local_installation: None,
        local_source: None,
        auth_ref: Some("credential-ref".into()),
        allow_plaintext: false,
        paired_at_ms: 1,
    }
}

#[test]
fn an_old_store_copy_keeps_profiles_and_drafts_and_the_original_is_untouched() {
    let original = TempStore::new();
    let copy = TempStore::new();
    let server = ServerId::new();
    let draft = DraftRecord {
        text: "unsent".into(),
        updated_ms: 1,
        ..DraftRecord::default()
    };
    {
        let store = Store::open(&original.0).expect("create");
        store.put_profile(server, &profile()).expect("profile");
        store.put_draft(server, "ses_1", &draft).expect("draft");
    }
    age(&original.0);
    std::fs::copy(&original.0, &copy.0).expect("copy");

    for _ in 0..2 {
        let store = Store::open(&copy.0).expect("migrate");
        assert_eq!(store.profile(server).expect("read"), Some(profile()));
        assert_eq!(
            store
                .draft(server, "ses_1")
                .expect("read")
                .expect("kept")
                .text,
            "unsent"
        );
        let snapshot = store.profile_snapshot(server).expect("snapshot");
        let mut other = profile();
        other.harness = HarnessKind::Codex;
        assert!(
            store
                .compare_and_put_profile(server, &snapshot, &other)
                .is_err(),
            "a migrated profile cannot change harness"
        );
    }
    assert_eq!(schema(&copy.0), 3);
    assert_eq!(schema(&original.0), 1);
}

#[test]
fn a_migration_that_never_committed_runs_again() {
    let database_path = TempStore::new();
    let server = ServerId::new();
    {
        let store = Store::open(&database_path.0).expect("create");
        store.put_profile(server, &profile()).expect("profile");
    }
    age(&database_path.0);
    {
        // The state a process leaves behind when it stops before committing.
        let database = redb::Database::create(&database_path.0).expect("raw open");
        let transaction = database.begin_write().expect("write");
        transaction
            .open_table(METADATA)
            .expect("metadata")
            .insert("schema_version", 3)
            .expect("stamp");
        drop(transaction);
    }
    assert_eq!(schema(&database_path.0), 1);

    let store = Store::open(&database_path.0).expect("migrate");
    assert_eq!(store.profile(server).expect("read"), Some(profile()));
}

#[test]
fn a_damaged_profile_is_reported_without_rewriting_the_others() {
    let database_path = TempStore::new();
    let sound = ServerId::new();
    let damaged = ServerId::new();
    {
        let store = Store::open(&database_path.0).expect("create");
        store.put_profile(sound, &profile()).expect("sound");
    }
    age(&database_path.0);
    {
        let store = Store::open(&database_path.0).expect("open");
        store.put_profile(damaged, &profile()).expect("damaged");
    }
    {
        let database = redb::Database::create(&database_path.0).expect("raw open");
        let transaction = database.begin_write().expect("write");
        {
            let mut profiles = transaction.open_table(PROFILES).expect("profiles");
            profiles
                .insert(damaged.as_uuid().as_bytes().as_slice(), &[0_u8][..])
                .expect("damage");
        }
        transaction.commit().expect("commit");
    }

    let store = Store::open(&database_path.0).expect("open");
    assert!(store.profile(damaged).is_err());
    assert_eq!(store.profile(sound).expect("read"), Some(profile()));
}
