//! Store behaviour against real redb files.
//!
//! Each test uses its own file and removes it afterwards. The tests are about
//! invariants that a cache can get wrong: server isolation, index movement,
//! stale-write rejection, bounded retention and reopen behavior.

use std::path::PathBuf;

use identity::ServerId;
use identity::SessionId;
use redb::ReadableDatabase;
use redb::ReadableTable;
use identity::SessionKey;
use serde_json::json;
use storage_redb::CachePut;
use storage_redb::DraftRecord;
use storage_redb::MessageRecord;
use storage_redb::QueueChange;
use storage_redb::QueueRefusal;
use storage_redb::QueueSettlement;
use storage_redb::QueuedFile;
use storage_redb::ServerProfile;
use storage_redb::SessionRecord;
use storage_redb::StorageError;
use storage_redb::Store;
use storage_redb::StoreBatch;
use storage_redb::SubmissionRecord;
use storage_redb::ViewStateRecord;
use uuid::Uuid;

struct TestDb {
    path: PathBuf,
}

impl TestDb {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("sandcat-storage-{}.redb", Uuid::new_v4()));
        Self { path }
    }

    fn open(&self) -> Store {
        Store::open(&self.path).expect("open store")
    }
}

#[test]
fn queue_recall_is_atomic_and_survives_reopen_with_file_references() {
    let db = TestDb::new();
    let server = ServerId::new();
    let session = SessionId::try_new("session-queue").unwrap();
    let key = SessionKey::new(server, session.clone());
    let scope = "session-queue@reader";
    let file = QueuedFile {
        uri: "file:///project/report.txt".into(),
        name: Some("report.txt".into()),
        mention: Some((0, 11, "@report.txt".into())),
    };
    {
        let store = db.open();
        let (_, added) = store
            .update_queue(
                server,
                &session,
                Some(QueueChange::Add {
                    text: "@report.txt review".into(),
                    files: vec![file.clone()],
                }),
            )
            .unwrap();
        added.unwrap();
        let original = unsent("keep my draft", 2);
        store.put_draft(server, scope, &original).unwrap();
        assert_eq!(
            store.recall_queued_prompt(&key, scope, 1, 1, 3).unwrap(),
            Err(QueueRefusal::DraftOccupied)
        );
        assert_eq!(store.draft(server, scope).unwrap(), Some(original));
        store.remove_draft(server, scope, 4).unwrap();
        assert_eq!(
            store.recall_queued_prompt(&key, scope, 1, 1, 3).unwrap(),
            Err(QueueRefusal::DraftChanged)
        );
        let dispatcher = db.open();
        let (claimed, outcome) = dispatcher
            .update_queue(server, &session, Some(QueueChange::Claim))
            .unwrap();
        outcome.unwrap();
        assert_eq!(claimed.claimed().unwrap().id, 1);
        assert_eq!(
            store.recall_queued_prompt(&key, scope, 1, 1, 5).unwrap(),
            Err(QueueRefusal::Stale)
        );
        assert!(store.draft(server, scope).unwrap().is_none());
        dispatcher
            .update_queue(
                server,
                &session,
                Some(QueueChange::Settle {
                    id: 1,
                    settlement: QueueSettlement::Busy,
                }),
            )
            .unwrap()
            .1
            .unwrap();
        let (queue, draft) = store
            .recall_queued_prompt(&key, scope, 1, 1, 5)
            .unwrap()
            .unwrap();
        assert!(queue.entries.is_empty());
        assert_eq!(draft.text, "@report.txt review");
        assert_eq!(draft.recalled_files, std::slice::from_ref(&file));
    }
    let store = db.open();
    let draft = store.draft(server, scope).unwrap().unwrap();
    assert_eq!(draft.recalled_files, [file]);
    assert_eq!(draft.revision, 5);
    assert!(store
        .update_queue(server, &session, None)
        .unwrap()
        .0
        .entries
        .is_empty());
    assert!(store.draft(server, "session-queue").unwrap().is_none());
}

impl Drop for TestDb {
    fn drop(&mut self) {
        drop(std::fs::remove_file(&self.path));
        let mut lock_path = self.path.as_os_str().to_os_string();
        lock_path.push(".profile-lock");
        drop(std::fs::remove_file(lock_path));
    }
}

fn session(value: &str) -> SessionId {
    SessionId::try_new(value).expect("session id")
}

fn session_record(id: &str, project: &str, location: &str, revision: u64) -> SessionRecord {
    SessionRecord {
        session_id: id.into(),
        project_id: project.into(),
        location: location.into(),
        title: "Session".into(),
        parent_session_id: None,
        updated_ms: 10 * revision as i64,
        archived: false,
        revision,
    }
}

fn message(id: &str, session_id: &str, order_ms: i64, revision: u64) -> MessageRecord {
    MessageRecord {
        message_id: id.into(),
        session_id: session_id.into(),
        order_ms,
        payload: json!({"id": id, "text": "hello"}),
        revision,
        observed_ms: order_ms,
    }
}

const RAW_MESSAGE_RECORDS: redb::TableDefinition<'_, &[u8], &[u8]> =
    redb::TableDefinition::new("message_records");
const RAW_SESSION_RECORDS: redb::TableDefinition<'_, &[u8], &[u8]> =
    redb::TableDefinition::new("session_records");
const RAW_DRAFT_RECORDS: redb::TableDefinition<'_, &[u8], &[u8]> =
    redb::TableDefinition::new("draft_records");

fn raw_record_key(server: ServerId, components: &[&str]) -> Vec<u8> {
    let mut key = server.as_uuid().as_bytes().to_vec();
    for component in components {
        let length = u16::try_from(component.len()).expect("component fits");
        key.extend_from_slice(&length.to_be_bytes());
        key.extend_from_slice(component.as_bytes());
    }
    key
}

fn raw_overwrite(
    db: &TestDb,
    table: redb::TableDefinition<'_, &[u8], &[u8]>,
    key: &[u8],
    bytes: &[u8],
) {
    let raw = redb::Database::open(&db.path).expect("raw open");
    let transaction = raw.begin_write().expect("write");
    {
        let mut table = transaction.open_table(table).expect("table");
        table.insert(key, bytes).expect("insert");
    }
    transaction.commit().expect("commit");
}

fn raw_read(
    db: &TestDb,
    table: redb::TableDefinition<'_, &[u8], &[u8]>,
    key: &[u8],
) -> Option<Vec<u8>> {
    let raw = redb::Database::open(&db.path).expect("raw open");
    let transaction = raw.begin_read().expect("read");
    let table = transaction.open_table(table).expect("table");
    table.get(key).expect("get").map(|value| value.value().to_vec())
}

#[test]
fn profile_roundtrip_stores_no_credentials() {
    let db = TestDb::new();
    let store = db.open();
    let server = ServerId::new();

    let profile = ServerProfile {
        codex: None,
        amaretto: None,
        harness: storage_redb::HarnessKind::OpenCode,
        alias: Some("Work · Laboratoire".into()),
        endpoint: "https://example.test:8443/prefix".into(),
        local: false,
        local_installation: None,
        local_source: None,
        auth_ref: None,
        allow_plaintext: false,
        paired_at_ms: 1_700_000_000_000,
    };
    store.put_profile(server, &profile).expect("put");
    assert_eq!(store.profile(server).expect("get"), Some(profile.clone()));
    assert_eq!(store.profile(ServerId::new()).expect("missing"), None);
    assert_eq!(
        store.profiles().expect("list"),
        vec![(server, profile)],
        "a paired server must be discoverable after it is registered"
    );
}

#[test]
fn profiles_lists_every_paired_server_without_credentials() {
    let db = TestDb::new();
    let store = db.open();
    let local = ServerId::new();
    let manual = ServerId::new();
    let profile = |alias: &str, endpoint: &str, local: bool| ServerProfile {
        codex: None,
        amaretto: None,
        harness: storage_redb::HarnessKind::OpenCode,
        alias: Some(alias.into()),
        endpoint: endpoint.into(),
        local,
        local_installation: local.then(|| "svc_1".into()),
        local_source: local.then(|| {
            storage_redb::LocalSourceRecord::new("local", "C:/state/opencode/service-local.json")
        }),
        auth_ref: Some(format!("server-{manual}-auth")),
        allow_plaintext: false,
        paired_at_ms: 1_700_000_000_000,
    };

    store
        .put_profile(
            local,
            &profile("Local OpenCode", "http://127.0.0.1:4096", true),
        )
        .expect("local profile");
    store
        .put_profile(
            manual,
            &profile("Remote", "https://example.test:8443", false),
        )
        .expect("manual profile");

    let mut listed = store.profiles().expect("list");
    listed.sort_by_key(|(server, _)| *server);
    let mut expected = vec![
        (
            local,
            profile("Local OpenCode", "http://127.0.0.1:4096", true),
        ),
        (
            manual,
            profile("Remote", "https://example.test:8443", false),
        ),
    ];
    expected.sort_by_key(|(server, _)| *server);
    assert_eq!(listed, expected);
}

#[test]
fn sessions_with_the_same_upstream_id_stay_isolated() {
    let db = TestDb::new();
    let store = db.open();
    let first = ServerId::new();
    let second = ServerId::new();

    store
        .upsert_session(first, &session_record("ses_shared", "prj_a", "/srv/a", 1))
        .expect("first");
    store
        .upsert_session(second, &session_record("ses_shared", "prj_b", "/srv/b", 1))
        .expect("second");

    let first_session = store
        .session(first, &session("ses_shared"))
        .expect("read")
        .expect("present");
    let second_session = store
        .session(second, &session("ses_shared"))
        .expect("read")
        .expect("present");
    assert_eq!(first_session.project_id, "prj_a");
    assert_eq!(second_session.project_id, "prj_b");
}

#[test]
fn server_locations_keep_their_original_spelling() {
    let db = TestDb::new();
    let store = db.open();
    let server = ServerId::new();
    let windows = "C:\\Users\\Repo\\Sub";
    let unix = "/srv/Repo/Sub";

    store
        .upsert_session(server, &session_record("ses_1", "prj", windows, 1))
        .expect("windows");
    store
        .upsert_session(server, &session_record("ses_2", "prj", unix, 1))
        .expect("unix");

    let listing = store
        .sessions_in_project(server, "prj", windows)
        .expect("windows listing");
    assert_eq!(listing.len(), 1);
    assert_eq!(listing[0].location, windows);
    let listing = store
        .sessions_in_project(server, "prj", unix)
        .expect("unix listing");
    assert_eq!(listing.len(), 1);
    assert_eq!(listing[0].location, unix);
}

#[test]
fn session_move_updates_the_project_index_atomically() {
    let db = TestDb::new();
    let store = db.open();
    let server = ServerId::new();

    store
        .upsert_session(server, &session_record("ses_1", "prj_old", "/a", 1))
        .expect("initial");
    store
        .upsert_session(server, &session_record("ses_1", "prj_new", "/b", 2))
        .expect("move");

    assert!(store
        .sessions_in_project(server, "prj_old", "/a")
        .expect("old listing")
        .is_empty());
    let moved = store
        .sessions_in_project(server, "prj_new", "/b")
        .expect("new listing");
    assert_eq!(moved.len(), 1);
    assert_eq!(moved[0].session_id, "ses_1");
    assert_eq!(
        store
            .session(server, &session("ses_1"))
            .expect("read")
            .expect("present")
            .project_id,
        "prj_new"
    );
}

#[test]
fn delayed_session_page_cannot_undo_a_move() {
    let db = TestDb::new();
    let store = db.open();
    let server = ServerId::new();

    store
        .upsert_session(server, &session_record("ses_1", "prj_old", "/a", 1))
        .expect("initial");
    store
        .upsert_session(server, &session_record("ses_1", "prj_new", "/b", 5))
        .expect("move");

    let outcome = store
        .upsert_session(server, &session_record("ses_1", "prj_old", "/a", 2))
        .expect("stale");
    assert_eq!(outcome, CachePut::Stale);
    assert!(store
        .sessions_in_project(server, "prj_old", "/a")
        .expect("old listing")
        .is_empty());
    assert_eq!(
        store
            .sessions_in_project(server, "prj_new", "/b")
            .expect("new listing")
            .len(),
        1
    );
}

#[test]
fn messages_stream_in_server_order_not_insertion_order() {
    let db = TestDb::new();
    let store = db.open();
    let server = ServerId::new();
    let session = session("ses_1");

    store
        .put_message(server, &session, &message("msg_c", "ses_1", 30, 1))
        .expect("c");
    store
        .put_message(server, &session, &message("msg_a", "ses_1", 10, 1))
        .expect("a");
    store
        .put_message(server, &session, &message("msg_b", "ses_1", 20, 1))
        .expect("b");

    let ids: Vec<String> = store
        .messages(server, &session)
        .expect("list")
        .into_iter()
        .map(|record| record.message_id)
        .collect();
    assert_eq!(ids, ["msg_a", "msg_b", "msg_c"]);
}

#[test]
fn older_message_revision_is_rejected() {
    let db = TestDb::new();
    let store = db.open();
    let server = ServerId::new();
    let session = session("ses_1");

    store
        .put_message(server, &session, &message("msg_1", "ses_1", 10, 4))
        .expect("newer");
    let outcome = store
        .put_message(
            server,
            &session,
            &MessageRecord {
                payload: json!({"id": "msg_1", "text": "older"}),
                ..message("msg_1", "ses_1", 10, 3)
            },
        )
        .expect("stale");
    assert_eq!(outcome, CachePut::Stale);
    assert_eq!(
        store
            .message(server, &session, "msg_1")
            .expect("read")
            .expect("present")
            .revision,
        4
    );
}

#[test]
fn cache_budget_evicts_oldest_payloads_and_indexes_together() {
    let db = TestDb::new();
    let store = db.open();
    let server = ServerId::new();
    let session = session("ses_1");

    for (index, observed) in [1_i64, 2, 3].into_iter().enumerate() {
        let record = MessageRecord {
            payload: json!({"text": "x".repeat(1024)}),
            observed_ms: observed,
            ..message(&format!("msg_{index}"), "ses_1", observed, 1)
        };
        store.put_message(server, &session, &record).expect("put");
    }
    let full = store.cache_bytes().expect("bytes");
    assert!(full > 3_000);

    let remaining = store
        .enforce_cache_budget(full / 2)
        .expect("enforce budget");
    assert!(remaining <= full / 2);
    let ids: Vec<String> = store
        .messages(server, &session)
        .expect("list")
        .into_iter()
        .map(|record| record.message_id)
        .collect();
    assert!(!ids.contains(&"msg_0".to_string()));
    assert!(ids.contains(&"msg_2".to_string()));
}

#[test]
fn clearing_the_cache_keeps_drafts_profiles_and_sessions() {
    let db = TestDb::new();
    let store = db.open();
    let server = ServerId::new();
    let session = session("ses_1");

    store
        .put_profile(
            server,
            &ServerProfile {
                codex: None,
                amaretto: None,
                harness: storage_redb::HarnessKind::OpenCode,
                alias: None,
                endpoint: "https://example.test".into(),
                local: false,
                local_installation: None,
                local_source: None,
                auth_ref: None,
                allow_plaintext: false,
                paired_at_ms: 1,
            },
        )
        .expect("profile");
    store
        .upsert_session(server, &session_record("ses_1", "prj", "/srv", 1))
        .expect("session");
    store
        .put_draft(
            server,
            "ses_1",
            &DraftRecord {
                text: "unfinished thought".into(),
                updated_ms: 5,
                ..DraftRecord::default()
            },
        )
        .expect("draft");
    store
        .put_message(server, &session, &message("msg_1", "ses_1", 10, 1))
        .expect("message");

    store.clear_cache().expect("clear");

    assert!(store.messages(server, &session).expect("list").is_empty());
    assert_eq!(store.cache_bytes().expect("bytes"), 0);
    assert!(store.draft(server, "ses_1").expect("draft").is_some());
    assert!(store.profile(server).expect("profile").is_some());
    assert!(store.session(server, &session).expect("session").is_some());
}

#[test]
fn drafts_roundtrip_unicode_windows_paths_and_empty_text() {
    let db = TestDb::new();
    let store = db.open();
    let server = ServerId::new();

    let draft = DraftRecord {
        text: "C:\\Répo\\文件\\🙂\r\n\tsecond line".into(),
        updated_ms: 7,
        ..DraftRecord::default()
    };
    store.put_draft(server, "ses_1", &draft).expect("put");
    assert_eq!(
        store.draft(server, "ses_1").expect("get"),
        Some(draft.clone())
    );

    let empty = DraftRecord {
        text: String::new(),
        updated_ms: 8,
        ..DraftRecord::default()
    };
    store.put_draft(server, "ses_1", &empty).expect("empty");
    assert_eq!(
        store
            .draft(server, "ses_1")
            .expect("get")
            .expect("present")
            .text,
        ""
    );
}

#[test]
fn view_state_is_scoped_by_installation_server_session_and_window() {
    let db = TestDb::new();
    let store = db.open();
    let server = ServerId::new();
    let state = storage_redb::ViewStateRecord {
        anchor_item: Some("part/1".into()),
        follow_tail: false,
        updated_ms: 3,
    };

    store
        .put_view_state("install-a", server, &session("ses_1"), "main", &state)
        .expect("put");
    assert_eq!(
        store
            .view_state("install-a", server, &session("ses_1"), "main")
            .expect("get"),
        Some(state)
    );
    assert!(store
        .view_state("install-b", server, &session("ses_1"), "main")
        .expect("other installation")
        .is_none());
    assert!(store
        .view_state("install-a", server, &session("ses_1"), "second")
        .expect("other window")
        .is_none());
}

#[test]
fn reopening_preserves_committed_records_and_admits_a_second_handle() {
    let db = TestDb::new();
    let server = ServerId::new();
    {
        let store = db.open();
        store
            .put_draft(
                server,
                "ses_1",
                &DraftRecord {
                    text: "survives".into(),
                    updated_ms: 1,
                    ..DraftRecord::default()
                },
            )
            .expect("draft");
        let second = Store::open(&db.path).expect("a second handle shares the file");
        assert_eq!(
            second
                .draft(server, "ses_1")
                .expect("read")
                .expect("committed by the first handle")
                .text,
            "survives"
        );
    }

    let store = db.open();
    assert_eq!(
        store
            .draft(server, "ses_1")
            .expect("reopen")
            .expect("present")
            .text,
        "survives"
    );
}

#[test]
fn a_newer_schema_is_rejected_without_destroying_it() {
    const METADATA: redb::TableDefinition<'_, &str, u64> =
        redb::TableDefinition::new("schema_metadata");
    let db = TestDb::new();
    {
        let store = db.open();
        store
            .put_draft(
                ServerId::new(),
                "ses_1",
                &DraftRecord {
                    text: "keep me".into(),
                    updated_ms: 1,
                    ..DraftRecord::default()
                },
            )
            .expect("draft");
    }

    let raw = redb::Database::create(&db.path).expect("raw open");
    let transaction = raw.begin_write().expect("write");
    {
        let mut table = transaction.open_table(METADATA).expect("table");
        table.insert("schema_version", 99).expect("bump");
    }
    transaction.commit().expect("commit");
    drop(raw);

    let error = Store::open(&db.path).expect_err("newer schema");
    assert!(matches!(
        error,
        StorageError::NewerSchema {
            found: 99,
            supported: 3
        }
    ));
}

#[test]
fn latest_revision_is_monotonic_across_reopen_and_out_of_order_writes() {
    let db = TestDb::new();
    let server = ServerId::new();
    let session = session("ses_1");
    {
        let store = db.open();
        store
            .put_message(server, &session, &message("msg_1", "ses_1", 10, 5))
            .expect("newer revision");
        // A delayed or clock-rolled-back write must not replace revision 5.
        store
            .put_message(server, &session, &message("msg_1", "ses_1", 10, 3))
            .expect("stale revision is rejected, not an error");
        assert_eq!(
            store
                .latest_message_revision(server, &session)
                .expect("latest"),
            5
        );
        assert_eq!(
            store
                .message(server, &session, "msg_1")
                .expect("read")
                .expect("exists")
                .revision,
            5
        );
    }

    let store = db.open();
    assert_eq!(
        store
            .latest_message_revision(server, &session)
            .expect("latest after reopen"),
        5,
        "the durable sequence survives a restart"
    );
    store
        .put_message(server, &session, &message("msg_1", "ses_1", 10, 6))
        .expect("next revision");
    assert_eq!(
        store
            .latest_message_revision(server, &session)
            .expect("latest"),
        6
    );
}

#[test]
fn latest_revision_reads_only_revisions_and_skips_unreadable_cache_records() {
    let db = TestDb::new();
    let server = ServerId::new();
    let session = session("ses_1");
    {
        let store = db.open();
        store
            .put_message(server, &session, &message("msg_ok", "ses_1", 10, 5))
            .expect("put");
    }

    // A record with only a revision has no decodable message body.
    let key = raw_record_key(server, &[session.as_str(), "msg_revision_only"]);
    let mut bytes = vec![0, 1];
    bytes.extend_from_slice(br#"{"revision":9}"#);
    raw_overwrite(&db, RAW_MESSAGE_RECORDS, &key, &bytes);
    let key = raw_record_key(server, &[session.as_str(), "msg_corrupt"]);
    raw_overwrite(&db, RAW_MESSAGE_RECORDS, &key, &[0_u8, 1, b'{']);

    let store = db.open();
    assert_eq!(
        store
            .latest_message_revision(server, &session)
            .expect("unreadable cache records are skipped, not fatal"),
        9,
        "the revision field is read without decoding the message body"
    );
    assert!(
        store.message(server, &session, "msg_revision_only").is_err(),
        "the body really was not a complete message record"
    );
}

#[test]
fn a_corrupt_cached_message_does_not_block_the_rest_of_a_batch() {
    let db = TestDb::new();
    let server = ServerId::new();
    let session = session("ses_1");
    {
        let store = db.open();
        store
            .put_message(server, &session, &message("msg_bad", "ses_1", 10, 1))
            .expect("put");
    }
    let bad_key = raw_record_key(server, &[session.as_str(), "msg_bad"]);
    raw_overwrite(&db, RAW_MESSAGE_RECORDS, &bad_key, &[0_u8, 1, b'{']);

    let store = db.open();
    let mut batch = StoreBatch::new();
    batch.push_message(server, session.clone(), message("msg_bad", "ses_1", 10, 2));
    batch.push_message(
        server,
        session.clone(),
        message("msg_good_1", "ses_1", 20, 1),
    );
    batch.push_message(
        server,
        session.clone(),
        message("msg_good_2", "ses_1", 30, 1),
    );
    let outcome = store
        .commit_batch(&batch)
        .expect("a corrupt cached record must not fail the batch");
    assert_eq!(outcome.written(), 3);
    assert_eq!(
        store
            .message(server, &session, "msg_good_1")
            .expect("good message reads")
            .expect("good message exists")
            .revision,
        1
    );
    assert_eq!(
        store
            .message(server, &session, "msg_good_2")
            .expect("good message reads")
            .expect("good message exists")
            .revision,
        1
    );
    assert_eq!(
        store
            .message(server, &session, "msg_bad")
            .expect("replacement reads")
            .expect("replacement exists")
            .revision,
        2
    );
    assert_eq!(
        store
            .messages(server, &session)
            .expect("all cached messages are readable again")
            .len(),
        3
    );
}

#[test]
fn a_corrupt_cached_session_does_not_block_the_rest_of_a_batch() {
    let db = TestDb::new();
    let server = ServerId::new();
    let bad = session("ses_bad");
    {
        let store = db.open();
        store
            .upsert_session(
                server,
                &session_record("ses_bad", "prj_a", "/srv/repo", 1),
            )
            .expect("put");
    }
    let bad_key = raw_record_key(server, &[bad.as_str()]);
    raw_overwrite(&db, RAW_SESSION_RECORDS, &bad_key, &[0_u8, 1, b'{']);

    let store = db.open();
    let mut batch = StoreBatch::new();
    batch.push_session(
        server,
        session_record("ses_bad", "prj_a", "/srv/repo", 2),
    );
    batch.push_session(
        server,
        session_record("ses_good", "prj_a", "/srv/repo", 1),
    );
    let outcome = store
        .commit_batch(&batch)
        .expect("a corrupt cached session must not fail the batch");
    assert_eq!(outcome.written(), 2);
    assert_eq!(
        store
            .session(server, &bad)
            .expect("replacement reads")
            .expect("replacement exists")
            .revision,
        2
    );
    assert_eq!(
        store
            .session(server, &session("ses_good"))
            .expect("good session reads")
            .expect("good session exists")
            .revision,
        1
    );
    assert_eq!(
        store
            .sessions_in_project(server, "prj_a", "/srv/repo")
            .expect("index scan")
            .len(),
        2,
        "the corrupt record's old index entry must not duplicate the session"
    );
}

#[test]
fn cache_eviction_still_runs_with_a_corrupt_record_present() {
    let db = TestDb::new();
    let server = ServerId::new();
    let session = session("ses_1");
    {
        let store = db.open();
        for (index, observed) in [1_i64, 2, 3].into_iter().enumerate() {
            let record = MessageRecord {
                payload: json!({"text": "x".repeat(1024)}),
                observed_ms: observed,
                ..message(&format!("msg_{index}"), "ses_1", observed, 1)
            };
            store.put_message(server, &session, &record).expect("put");
        }
    }
    let corrupt_key = raw_record_key(server, &[session.as_str(), "msg_corrupt"]);
    raw_overwrite(&db, RAW_MESSAGE_RECORDS, &corrupt_key, &[0_u8, 1, b'{']);

    let store = db.open();
    let full = store.cache_bytes().expect("bytes");
    let remaining = store
        .enforce_cache_budget(full / 2)
        .expect("eviction must not abort on a corrupt record");
    assert!(remaining <= full / 2);
    let messages = store.messages(server, &session).expect("list");
    assert!(messages.iter().all(|record| record.message_id != "msg_0"));
    assert!(messages.iter().any(|record| record.message_id == "msg_2"));
    drop(store);
    assert!(
        raw_read(&db, RAW_MESSAGE_RECORDS, &corrupt_key).is_none(),
        "the undecodable cache record is removable"
    );
}

#[test]
fn newer_version_cache_records_are_skipped_and_left_in_place() {
    let db = TestDb::new();
    let server = ServerId::new();
    let session = session("ses_1");
    {
        let store = db.open();
        store
            .put_message(server, &session, &message("msg_future", "ses_1", 10, 1))
            .expect("put");
        store
            .upsert_session(
                server,
                &session_record("ses_future", "prj_a", "/srv/repo", 1),
            )
            .expect("put");
    }
    let message_key = raw_record_key(server, &[session.as_str(), "msg_future"]);
    let mut message_bytes = vec![0_u8, 2];
    message_bytes.extend_from_slice(br#"{"revision":999,"payload":"from a newer build"}"#);
    raw_overwrite(&db, RAW_MESSAGE_RECORDS, &message_key, &message_bytes);
    let future_session = SessionId::try_new("ses_future").expect("session id");
    let session_key = raw_record_key(server, &[future_session.as_str()]);
    let mut session_bytes = vec![0_u8, 2];
    session_bytes.extend_from_slice(br#"{"future":"session"}"#);
    raw_overwrite(&db, RAW_SESSION_RECORDS, &session_key, &session_bytes);

    let store = db.open();
    let mut batch = StoreBatch::new();
    batch.push_message(server, session.clone(), message("msg_future", "ses_1", 10, 5));
    batch.push_message(server, session.clone(), message("msg_good", "ses_1", 20, 1));
    batch.push_session(
        server,
        session_record("ses_future", "prj_b", "/srv/other", 5),
    );
    batch.push_session(
        server,
        session_record("ses_good", "prj_a", "/srv/repo", 1),
    );
    let outcome = store
        .commit_batch(&batch)
        .expect("newer records are skipped, not fatal");
    assert_eq!(outcome.stale(), 2);
    assert_eq!(outcome.written(), 2);
    assert_eq!(
        store
            .latest_message_revision(server, &session)
            .expect("latest"),
        1,
        "a newer-version record does not contribute a guessable revision"
    );
    let _ = store.enforce_cache_budget(0).expect("eviction");
    drop(store);
    assert_eq!(
        raw_read(&db, RAW_MESSAGE_RECORDS, &message_key),
        Some(message_bytes),
        "a newer-version message record is left byte for byte"
    );
    assert_eq!(
        raw_read(&db, RAW_SESSION_RECORDS, &session_key),
        Some(session_bytes),
        "a newer-version session record is left byte for byte"
    );
}

#[test]
fn a_corrupt_draft_is_not_deleted_or_overwritten_by_cache_work() {
    let db = TestDb::new();
    let server = ServerId::new();
    {
        let store = db.open();
        store
            .put_draft(server, "ses_1", &unsent("keep me", 1))
            .expect("draft");
    }
    let draft_key = raw_record_key(server, &["ses_1"]);
    let corrupt = vec![0_u8, 2, b'{'];
    raw_overwrite(&db, RAW_DRAFT_RECORDS, &draft_key, &corrupt);

    let store = db.open();
    assert!(
        store.put_draft(server, "ses_1", &unsent("replace", 2)).is_err(),
        "a corrupt draft must not be overwritten as if it were cache"
    );
    assert!(store.draft(server, "ses_1").is_err());
    store.clear_cache().expect("clear cache");
    store.enforce_cache_budget(0).expect("eviction");
    drop(store);
    assert_eq!(
        raw_read(&db, RAW_DRAFT_RECORDS, &draft_key),
        Some(corrupt),
        "the local-only draft is untouched by cache recovery"
    );
}

#[test]
fn latest_revision_covers_updates_in_the_same_millisecond() {
    let db = TestDb::new();
    let store = db.open();
    let server = ServerId::new();
    let session = session("ses_1");

    store
        .put_message(server, &session, &message("msg_1", "ses_1", 10, 10))
        .expect("first");
    store
        .put_message(server, &session, &message("msg_1", "ses_1", 10, 11))
        .expect("second in the same observed millisecond");
    assert_eq!(
        store
            .latest_message_revision(server, &session)
            .expect("latest"),
        11
    );
}

#[test]
fn forgetting_a_server_deletes_only_its_records_transactionally() {
    let db = TestDb::new();
    let store = db.open();
    let forgotten = ServerId::new();
    let kept = ServerId::new();
    let session = session("ses_shared");

    for (server, alias) in [(forgotten, "forgotten"), (kept, "kept")] {
        store
            .put_profile(
                server,
                &ServerProfile {
                    codex: None,
                    amaretto: None,
                    harness: storage_redb::HarnessKind::OpenCode,
                    alias: Some(alias.into()),
                    endpoint: "https://example.test".into(),
                    local: false,
                    local_installation: None,
                    local_source: None,
                    auth_ref: None,
                    allow_plaintext: false,
                    paired_at_ms: 1,
                },
            )
            .expect("profile");
        store
            .upsert_session(server, &session_record("ses_shared", "prj", "/srv", 1))
            .expect("session");
        store
            .put_message(
                server,
                &session,
                &message("msg_shared", "ses_shared", 10, 1),
            )
            .expect("message");
        store
            .put_draft(
                server,
                "ses_shared",
                &DraftRecord {
                    text: format!("draft {alias}"),
                    updated_ms: 1,
                    ..DraftRecord::default()
                },
            )
            .expect("draft");
        store
            .put_view_state(
                "installation",
                server,
                &session,
                "window",
                &ViewStateRecord {
                    anchor_item: Some(format!("anchor {alias}")),
                    follow_tail: false,
                    updated_ms: 1,
                },
            )
            .expect("view state");
    }

    store.forget_server(forgotten).expect("forget");

    assert!(store.profile(forgotten).expect("profile").is_none());
    assert!(store
        .session(forgotten, &session)
        .expect("session")
        .is_none());
    assert!(store
        .messages(forgotten, &session)
        .expect("messages")
        .is_empty());
    assert!(store
        .draft(forgotten, "ses_shared")
        .expect("draft")
        .is_none());
    assert!(store
        .view_state("installation", forgotten, &session, "window")
        .expect("view state")
        .is_none());

    // Identical upstream IDs on the other server are untouched.
    assert!(store.profile(kept).expect("profile").is_some());
    assert!(store.session(kept, &session).expect("session").is_some());
    assert_eq!(store.messages(kept, &session).expect("messages").len(), 1);
    assert_eq!(
        store
            .draft(kept, "ses_shared")
            .expect("draft")
            .expect("present")
            .text,
        "draft kept"
    );
    assert_eq!(
        store
            .view_state("installation", kept, &session, "window")
            .expect("view state")
            .expect("present")
            .anchor_item
            .as_deref(),
        Some("anchor kept")
    );
    drop(store);

    let reopened = db.open();
    assert!(reopened.profile(forgotten).expect("profile").is_none());
    assert!(reopened
        .session(forgotten, &session)
        .expect("session")
        .is_none());
    assert!(reopened
        .draft(forgotten, "ses_shared")
        .expect("draft")
        .is_none());
    assert!(reopened.profile(kept).expect("profile").is_some());
}

#[test]
fn forgetting_then_using_a_new_identity_starts_a_fresh_scope() {
    let db = TestDb::new();
    let store = db.open();
    let old = ServerId::new();
    let session = session("ses_shared");
    store
        .put_message(old, &session, &message("msg_shared", "ses_shared", 10, 1))
        .expect("old message");
    store.forget_server(old).expect("forget");

    let repaired = ServerId::new();
    assert!(store
        .messages(repaired, &session)
        .expect("fresh scope")
        .is_empty());
    store
        .put_message(
            repaired,
            &session,
            &message("msg_shared", "ses_shared", 10, 1),
        )
        .expect("new identity can reuse the upstream ID");
    assert_eq!(store.messages(repaired, &session).expect("new").len(), 1);
    assert!(store.messages(old, &session).expect("old").is_empty());
}

fn unsent(text: &str, revision: u64) -> DraftRecord {
    DraftRecord {
        text: text.into(),
        revision,
        ..DraftRecord::default()
    }
}

fn sent(text: &str, revision: u64, operation: u64) -> SubmissionRecord {
    SubmissionRecord {
        text: text.into(),
        revision,
        operation,
        ..SubmissionRecord::default()
    }
}

#[test]
fn a_delayed_write_cannot_resurrect_removed_or_sent_text() {
    let db = TestDb::new();
    let store = db.open();
    let server = ServerId::new();

    store.remove_draft(server, "ses_1", 5).expect("remove");
    assert_eq!(
        store
            .put_draft(server, "ses_1", &unsent("late", 4))
            .expect("put"),
        CachePut::Stale
    );
    assert_eq!(store.draft(server, "ses_1").expect("read"), None);

    store
        .submit_draft(server, "ses_1", &sent("sent", 7, 1))
        .expect("submit");
    store
        .put_draft(server, "ses_1", &unsent("sent", 6))
        .expect("late save");
    assert_eq!(store.draft(server, "ses_1").expect("read"), None);
}

#[test]
fn accepting_either_of_two_sends_leaves_the_other_and_newer_typing() {
    let db = TestDb::new();
    let store = db.open();
    let server = ServerId::new();

    store
        .submit_draft(server, "ses_1", &sent("a", 1, 1))
        .expect("a");
    store
        .submit_draft(server, "ses_1", &sent("b", 2, 2))
        .expect("b");
    store
        .put_draft(server, "ses_1", &unsent("typing", 3))
        .expect("typing");

    // B is accepted before A.
    store
        .settle_submission(server, "ses_1", 2, 2)
        .expect("settle b");
    assert_eq!(
        store.submissions(server, "ses_1").expect("read"),
        vec![sent("a", 1, 1)]
    );
    // A duplicate completion changes nothing.
    store
        .settle_submission(server, "ses_1", 2, 2)
        .expect("duplicate");
    assert_eq!(store.submissions(server, "ses_1").expect("read").len(), 1);

    // Recovering A must not overwrite the newer typing.
    assert_eq!(
        store
            .recover_submission(server, "ses_1", 1, 1, &unsent("a", 2))
            .expect("recover"),
        CachePut::Stale
    );
    assert_eq!(store.submissions(server, "ses_1").expect("read").len(), 1);
    assert_eq!(
        store.draft(server, "ses_1").expect("read"),
        Some(unsent("typing", 3))
    );
}

#[test]
fn an_unsettled_send_survives_reopening_and_deletion_discards_it() {
    let db = TestDb::new();
    let server = ServerId::new();
    {
        let store = db.open();
        store
            .submit_draft(server, "ses_1", &sent("unknown", 1, 1))
            .expect("submit");
        store
            .submit_draft(server, "ses_10", &sent("neighbour", 2, 2))
            .expect("submit");
    }
    let store = db.open();
    assert_eq!(
        store.submissions(server, "ses_1").expect("read"),
        vec![sent("unknown", 1, 1)]
    );
    store
        .discard_session_drafts(server, "ses_1", 9)
        .expect("discard");
    assert!(store.submissions(server, "ses_1").expect("read").is_empty());
    assert_eq!(store.submissions(server, "ses_10").expect("read").len(), 1);
}

#[test]
fn revisions_issued_after_reopening_exceed_earlier_ones() {
    let db = TestDb::new();
    let first = db.open().begin_draft_epoch().expect("first");
    let second = db.open().begin_draft_epoch().expect("second");
    assert!(second > first);
}

#[test]
fn plan_writes_compare_and_swap_per_server() {
    let db = TestDb::new();
    let store = db.open();
    let first = identity::ServerId::from_uuid(uuid::Uuid::from_u128(1));
    let second = identity::ServerId::from_uuid(uuid::Uuid::from_u128(2));
    let session = identity::SessionId::try_new("ses_1").expect("id");
    let written = store.put_plan(first, &session, 0, "a").expect("write");
    assert_eq!(written, storage_redb::PlanWrite::Written(1));
    // A writer that read before that one loses and sees the winner.
    let conflict = store.put_plan(first, &session, 0, "b").expect("write");
    assert!(matches!(
        conflict,
        storage_redb::PlanWrite::Conflict(Some(record)) if record.body == "a"
    ));
    assert!(store.plan(second, &session).expect("read").is_none());
    store.forget_server(first).expect("forget");
    assert!(store.plan(first, &session).expect("read").is_none());
}

#[test]
fn prompt_history_is_bounded_deduplicated_and_per_server_project() {
    let db = TestDb::new();
    let store = db.open();
    let first = ServerId::new();
    let second = ServerId::new();
    for text in ["a", "b", "  ", "a"] {
        store.append_history(first, "prj", text).expect("append");
    }
    assert_eq!(store.history(first, "prj").expect("read"), ["b", "a"]);
    assert!(store.history(second, "prj").expect("read").is_empty());
    for index in 0..120 {
        store
            .append_history(first, "prj", &format!("prompt {index}"))
            .expect("append");
    }
    let kept = store.history(first, "prj").expect("read");
    assert_eq!(kept.len(), 100);
    assert_eq!(kept.last().map(String::as_str), Some("prompt 119"));
}

#[test]
fn preference_updates_merge_with_the_stored_value() {
    let file = TestDb::new();
    let store = file.open();
    store.put_preference("p", "a").expect("put");
    let after = store
        .update_preference("p", |stored| {
            Some(format!("{}+b", stored.unwrap_or_default()))
        })
        .expect("update");
    assert_eq!(after.as_deref(), Some("a+b"));
    let unchanged = store.update_preference("p", |_| None).expect("no-op");
    assert_eq!(unchanged.as_deref(), Some("a+b"));
    let fresh = store
        .update_preference("q", |stored| {
            assert_eq!(stored, None);
            Some("new".into())
        })
        .expect("insert");
    assert_eq!(fresh.as_deref(), Some("new"));
    assert_eq!(store.preference("p").expect("read").as_deref(), Some("a+b"));
}

/// Names the database a re-executed copy of this test opens as the second
/// process; absent in the parent.
const SHARED_CHILD: &str = "SANDCAT_STORAGE_SHARED_CHILD";

#[test]
fn another_process_shares_an_open_store() {
    let server = ServerId::from_uuid(Uuid::from_u128(7));
    let draft = |text: &str| DraftRecord {
        text: text.into(),
        updated_ms: 1,
        ..DraftRecord::default()
    };
    if let Some(path) = std::env::var_os(SHARED_CHILD) {
        let store = Store::open(std::path::Path::new(&path)).expect("second process opens");
        let seen = store
            .draft(server, "parent")
            .expect("read")
            .expect("present");
        assert_eq!(seen.text, "from parent");
        store
            .put_draft(server, "child", &draft("from child"))
            .expect("second process writes");
        return;
    }

    let db = TestDb::new();
    let store = db.open();
    store
        .put_draft(server, "parent", &draft("from parent"))
        .expect("parent writes");
    let status = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", "another_process_shares_an_open_store"])
        .env(SHARED_CHILD, &db.path)
        .status()
        .expect("run second process");
    assert!(
        status.success(),
        "the second process must open, read and write"
    );
    let seen = store
        .draft(server, "child")
        .expect("read")
        .expect("present");
    assert_eq!(seen.text, "from child");
}

#[test]
fn profile_harness_cannot_change_for_an_existing_server() {
    let db = TestDb::new();
    let store = db.open();
    let server = ServerId::new();
    let mut profile = ServerProfile {
        codex: None,
        amaretto: None,
        harness: storage_redb::HarnessKind::OpenCode,
        alias: Some("original".into()),
        endpoint: "https://example.test".into(),
        local: false,
        local_installation: None,
        local_source: None,
        auth_ref: None,
        allow_plaintext: false,
        paired_at_ms: 1,
    };
    store.put_profile(server, &profile).expect("write profile");
    let snapshot = store.profile_snapshot(server).expect("snapshot");
    profile.harness = storage_redb::HarnessKind::Codex;
    assert!(matches!(
        store.compare_and_put_profile(server, &snapshot, &profile),
        Err(storage_redb::StorageError::HarnessMismatch)
    ));
    let saved = store
        .profile(server)
        .expect("read")
        .expect("profile remains");
    assert_eq!(saved.harness, storage_redb::HarnessKind::OpenCode);
    assert_eq!(saved.alias.as_deref(), Some("original"));
}

#[test]
fn stale_profile_updates_and_unpair_cannot_replace_a_new_binding() {
    let db = TestDb::new();
    let store = db.open();
    let server = ServerId::new();
    let old = ServerProfile {
        codex: None,
        amaretto: None,
        harness: storage_redb::HarnessKind::OpenCode,
        alias: None,
        endpoint: "https://example.test".into(),
        local: false,
        local_installation: None,
        local_source: None,
        auth_ref: Some("old".into()),
        allow_plaintext: false,
        paired_at_ms: 1,
    };
    store
        .compare_and_put_profile(
            server,
            &store.profile_snapshot(server).expect("snapshot"),
            &old,
        )
        .expect("initial binding");
    let old_snapshot = store.profile_snapshot(server).expect("snapshot");
    let mut newer = old.clone();
    newer.auth_ref = Some("new".into());
    store
        .compare_and_put_profile(server, &old_snapshot, &newer)
        .expect("new binding");
    assert!(matches!(
        store.compare_and_put_profile(server, &old_snapshot, &old),
        Err(storage_redb::StorageError::ProfileChanged)
    ));
    assert!(matches!(
        store.compare_and_forget_server(server, &old_snapshot),
        Err(storage_redb::StorageError::ProfileChanged)
    ));
    assert_eq!(store.profile(server).expect("read"), Some(newer));
}

#[test]
fn pending_unpair_blocks_blind_profile_writes_and_forget() {
    let db = TestDb::new();
    let store = db.open();
    let server = ServerId::new();
    let profile = ServerProfile {
        codex: None,
        amaretto: None,
        harness: storage_redb::HarnessKind::OpenCode,
        alias: None,
        endpoint: "https://example.test".into(),
        local: false,
        local_installation: None,
        local_source: None,
        auth_ref: None,
        allow_plaintext: false,
        paired_at_ms: 1,
    };
    store.put_profile(server, &profile).expect("initial");
    let snapshot = store.profile_snapshot(server).expect("snapshot");
    let pending = storage_redb::PendingUnpair {
        identity: snapshot.identity.clone().expect("identity"),
        operation: ServerId::new(),
        profile: profile.clone(),
        backup_ref: None,
        phase: storage_redb::UnpairPhase::Preparing,
    };
    store.begin_unpair(server, &pending).expect("reserve");
    let mut invalid = pending.clone();
    invalid.phase = storage_redb::UnpairPhase::Detached;
    assert!(matches!(
        store.replace_pending_unpair(server, &pending, Some(&invalid)),
        Err(storage_redb::StorageError::ProfileChanged)
    ));
    let mut changed = pending.clone();
    changed.phase = storage_redb::UnpairPhase::BackupReady;
    changed.operation = ServerId::new();
    assert!(matches!(
        store.replace_pending_unpair(server, &pending, Some(&changed)),
        Err(storage_redb::StorageError::ProfileChanged)
    ));
    assert!(matches!(
        store.put_profile(server, &profile),
        Err(storage_redb::StorageError::UnpairPending)
    ));
    assert!(matches!(
        store.compare_and_put_profile(server, &snapshot, &profile),
        Err(storage_redb::StorageError::UnpairPending)
    ));
    assert!(matches!(
        store.forget_server(server),
        Err(storage_redb::StorageError::UnpairPending)
    ));
    assert!(matches!(
        store.profiles(),
        Err(storage_redb::StorageError::UnpairPending)
    ));
    store
        .replace_pending_unpair(server, &pending, None)
        .expect("cancel");
    assert_eq!(store.profile(server).expect("read"), Some(profile));
}

#[test]
fn a_stale_draft_discard_keeps_submissions_and_the_live_draft() {
    let db = TestDb::new();
    let store = db.open();
    let server = ServerId::new();
    store
        .submit_draft(server, "ses_1", &sent("unknown", 5, 1))
        .expect("submit");
    // Newer typing lands after the submission.
    store
        .put_draft(server, "ses_1", &unsent("typing", 9))
        .expect("newer draft");
    // A delayed discard from revision 5 must not wipe the submission
    // history while its draft survives.
    store
        .discard_session_drafts(server, "ses_1", 5)
        .expect("discard");
    assert_eq!(store.submissions(server, "ses_1").expect("read").len(), 1);
    assert_eq!(
        store.draft(server, "ses_1").expect("read"),
        Some(unsent("typing", 9))
    );
    // A discard at a newer revision removes both.
    store
        .discard_session_drafts(server, "ses_1", 10)
        .expect("discard");
    assert!(store.submissions(server, "ses_1").expect("read").is_empty());
    assert!(store.draft(server, "ses_1").expect("read").is_none());
}

#[test]
fn overlong_key_components_are_rejected_not_clamped() {
    let db = TestDb::new();
    let store = db.open();
    let server = ServerId::new();
    let session = session("ses_1");
    let long_location = "x".repeat(70_000);
    let record = session_record("ses_1", "prj_1", &long_location, 1);
    let error = store
        .upsert_session(server, &record)
        .expect_err("over-cap location must be rejected");
    assert!(
        matches!(error, StorageError::Invalid { field: "location" }),
        "unexpected error: {error:?}"
    );
    assert!(store.session(server, &session).expect("read").is_none());
    // A maximal-but-legal component still round-trips.
    let legal = session_record("ses_2", "prj_1", &"y".repeat(65_535), 1);
    store.upsert_session(server, &legal).expect("legal cap");
    assert_eq!(
        store
            .sessions_in_project(server, "prj_1", &"y".repeat(65_535))
            .expect("scan")
            .len(),
        1
    );
    assert!(
        store
            .sessions_in_project(server, "prj_1", &"y".repeat(65_534))
            .expect("scan")
            .is_empty(),
        "a shorter location must not prefix-match the longer one"
    );
}

#[test]
fn concurrent_stale_and_fresh_message_writes_keep_the_fresh_revision() {
    for _ in 0..20 {
        let db = TestDb::new();
        let server = ServerId::new();
        let session = session("ses_1");
        let path = db.path.clone();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let run = |revision: u64, other: std::sync::Arc<std::sync::Barrier>| {
            let store = Store::open(&path).expect("thread opens store");
            other.wait();
            store
                .put_message(server, &session, &message("msg_1", "ses_1", 10, revision))
                .expect("write")
        };
        std::thread::scope(|scope| {
            let first = scope.spawn({
                let barrier = barrier.clone();
                move || run(6, barrier)
            });
            let second = scope.spawn(move || run(9, barrier));
            first.join().expect("first writer");
            second.join().expect("second writer");
        });
        let store = db.open();
        let stored = store
            .message(server, &session, "msg_1")
            .expect("read")
            .expect("present");
        assert_eq!(stored.revision, 9, "stale write overwrote fresh data");
    }
}

#[test]
fn over_cap_reads_return_invalid_instead_of_panicking() {
    let db = TestDb::new();
    let store = db.open();
    let server = ServerId::new();
    let session = SessionId::try_new("ses_1").unwrap();
    let long = "x".repeat(65_536);

    assert!(matches!(
        store.draft(server, &long),
        Err(StorageError::Invalid { field: "scope" })
    ));
    assert!(matches!(
        store.message(server, &session, &long),
        Err(StorageError::Invalid {
            field: "message_id"
        })
    ));
    assert!(matches!(
        store.sessions_in_project(server, &long, "loc"),
        Err(StorageError::Invalid {
            field: "project_id"
        })
    ));
    assert!(matches!(
        store.sessions_in_project(server, "prj", &long),
        Err(StorageError::Invalid { field: "location" })
    ));
    assert!(matches!(
        store.submissions(server, &long),
        Err(StorageError::Invalid { field: "scope" })
    ));
    assert!(matches!(
        store.history(server, &long),
        Err(StorageError::Invalid { field: "project" })
    ));
    assert!(matches!(
        store.preference(&long),
        Err(StorageError::Invalid { field: "name" })
    ));
    assert!(matches!(
        store.view_state(&long, server, &session, "window"),
        Err(StorageError::Invalid {
            field: "installation"
        })
    ));
    assert!(matches!(
        store.settle_submission(server, &long, 1, 1),
        Err(StorageError::Invalid { field: "scope" })
    ));
}
