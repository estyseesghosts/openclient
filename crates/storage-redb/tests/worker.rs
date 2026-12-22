use std::path::PathBuf;

use identity::ServerId;
use identity::SessionId;
use serde_json::json;
use storage_redb::DraftRecord;
use storage_redb::MessageRecord;
use storage_redb::ServerProfile;
use storage_redb::SessionRecord;
use storage_redb::StorageConfig;
use storage_redb::StorageWorker;
use storage_redb::Store;

struct TestDb {
    path: PathBuf,
}

impl TestDb {
    fn new() -> Self {
        Self {
            path: std::env::temp_dir()
                .join(format!("sandcat-worker-{}.redb", identity::ServerId::new())),
        }
    }

    fn path(&self) -> &std::path::Path {
        &self.path
    }
}

impl Drop for TestDb {
    fn drop(&mut self) {
        drop(std::fs::remove_file(&self.path));
    }
}

fn session_id(value: &str) -> SessionId {
    SessionId::try_new(value).expect("session id should be valid")
}

fn session_record(project: &str, updated_ms: i64, revision: u64) -> SessionRecord {
    SessionRecord {
        session_id: "ses_1".into(),
        project_id: project.into(),
        location: "C:/work/project".into(),
        title: "Worker session".into(),
        parent_session_id: None,
        updated_ms,
        archived: false,
        revision,
    }
}

fn message(revision: u64, order_ms: i64) -> MessageRecord {
    MessageRecord {
        message_id: "msg_1".into(),
        session_id: "ses_1".into(),
        order_ms,
        payload: json!({"id": "msg_1", "revision": revision}),
        revision,
        observed_ms: order_ms,
    }
}

fn worker_raw_record_key(server: ServerId, components: &[&str]) -> Vec<u8> {
    let mut key = server.as_uuid().as_bytes().to_vec();
    for component in components {
        let length = u16::try_from(component.len()).expect("component fits");
        key.extend_from_slice(&length.to_be_bytes());
        key.extend_from_slice(component.as_bytes());
    }
    key
}

fn config() -> StorageConfig {
    StorageConfig {
        queue_capacity: 256,
        flush_interval: std::time::Duration::from_secs(3600),
        batch_max_records: 1024,
        batch_max_bytes: 8 * 1024 * 1024,
        max_cache_bytes: 0,
        cache_budget_interval: std::time::Duration::from_secs(3600),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn coalesced_messages_commit_once_with_the_newest_revision() {
    let db = TestDb::new();
    let worker =
        StorageWorker::spawn(db.path(), config()).expect("worker should open the database");
    let handle = worker.handle();
    let server = ServerId::new();
    let session = session_id("ses_1");

    for revision in 1..=50 {
        handle
            .try_cache_message(server, session.clone(), message(revision, 10))
            .expect("cache write should be accepted");
    }
    let stats = handle.flush().await.expect("flush should succeed");
    assert_eq!(stats.messages_written, 1, "one coalesced record is written");
    assert!(
        stats.coalesced >= 49,
        "later revisions replace pending ones"
    );
    assert_eq!(stats.commits, 1);

    worker.shutdown().await.expect("shutdown should flush");

    let store = Store::open(db.path()).expect("database should reopen");
    let stored = store
        .message(server, &session, "msg_1")
        .expect("message should read")
        .expect("message should exist");
    assert_eq!(stored.revision, 50);
    assert_eq!(stored.payload, json!({"id": "msg_1", "revision": 50}));
    assert_eq!(store.messages(server, &session).expect("scan").len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_session_writes_do_not_desynchronize_the_project_index() {
    let db = TestDb::new();
    let worker =
        StorageWorker::spawn(db.path(), config()).expect("worker should open the database");
    let handle = worker.handle();
    let server = ServerId::new();
    let session = session_id("ses_1");

    handle
        .cache_session(server, session_record("prj_a", 100, 10))
        .await
        .expect("new session should be queued");
    handle.flush().await.expect("flush should succeed");

    // A delayed page from before the move must not move the session back.
    handle
        .cache_session(server, session_record("prj_b", 50, 9))
        .await
        .expect("stale session should be queued");
    handle.flush().await.expect("flush should succeed");

    // A newer update of the same project must replace the old index entry
    // rather than leaving two entries for one session.
    handle
        .cache_session(server, session_record("prj_a", 200, 11))
        .await
        .expect("updated session should be queued");
    let stats = handle.flush().await.expect("flush should succeed");
    assert_eq!(stats.sessions_written, 2);

    worker.shutdown().await.expect("shutdown should flush");

    let store = Store::open(db.path()).expect("database should reopen");
    let stored = store
        .session(server, &session)
        .expect("session should read")
        .expect("session should exist");
    assert_eq!(stored.project_id, "prj_a");
    assert_eq!(stored.updated_ms, 200);
    assert_eq!(
        store
            .sessions_in_project(server, "prj_a", "C:/work/project")
            .expect("index should read")
            .len(),
        1,
        "the old sort-time index entry must be removed"
    );
    assert!(
        store
            .sessions_in_project(server, "prj_b", "C:/work/project")
            .expect("index should read")
            .is_empty(),
        "a stale page must not create a project index entry"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_keeps_profiles_drafts_and_cached_messages_consistent() {
    let db = TestDb::new();
    let worker =
        StorageWorker::spawn(db.path(), config()).expect("worker should open the database");
    let handle = worker.handle();
    let server = ServerId::new();
    let session = session_id("ses_1");

    handle
        .write_profile(
            server,
            storage_redb::ServerProfile {
                codex: None,
                amaretto: None,
                harness: storage_redb::HarnessKind::OpenCode,
                alias: Some("Worker profile".into()),
                endpoint: "https://example.test".into(),
                local: false,
                local_installation: None,
                local_source: None,
                auth_ref: Some("server-test-auth".into()),
                allow_plaintext: false,
                paired_at_ms: 1,
            },
        )
        .await
        .expect("profile should commit");
    handle
        .write_draft(
            server,
            "ses_1".into(),
            DraftRecord {
                text: "unfinished thought".into(),
                updated_ms: 2,
                ..DraftRecord::default()
            },
        )
        .await
        .expect("draft should commit");
    handle
        .try_cache_message(server, session.clone(), message(3, 30))
        .expect("message should be queued");

    let stats = worker.shutdown().await.expect("shutdown should flush");
    assert_eq!(stats.critical_writes, 2);
    assert_eq!(stats.messages_written, 1);

    let store = Store::open(db.path()).expect("database should reopen");
    assert_eq!(
        store
            .profile(server)
            .expect("profile should read")
            .expect("profile should exist")
            .alias
            .as_deref(),
        Some("Worker profile")
    );
    assert_eq!(
        store
            .draft(server, "ses_1")
            .expect("draft should read")
            .expect("draft should exist")
            .text,
        "unfinished thought"
    );
    assert_eq!(
        store
            .message(server, &session, "msg_1")
            .expect("message read"),
        Some(message(3, 30))
    );
    assert_eq!(store.messages(server, &session).expect("scan").len(), 1);
    assert!(store.cache_bytes().expect("bytes") > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drafts_are_scoped_by_server_and_survive_a_restart() {
    let db = TestDb::new();
    let first = ServerId::new();
    let second = ServerId::new();
    let worker =
        StorageWorker::spawn(db.path(), config()).expect("worker should open the database");
    let handle = worker.handle();

    handle
        .write_draft(
            first,
            "ses_shared".into(),
            DraftRecord {
                text: "alpha".into(),
                updated_ms: 1,
                ..DraftRecord::default()
            },
        )
        .await
        .expect("first draft should commit");
    handle
        .write_draft(
            second,
            "ses_shared".into(),
            DraftRecord {
                text: "beta".into(),
                updated_ms: 2,
                ..DraftRecord::default()
            },
        )
        .await
        .expect("second server draft should commit");
    handle
        .write_draft(
            first,
            "ses_other".into(),
            DraftRecord {
                text: "gamma".into(),
                updated_ms: 3,
                ..DraftRecord::default()
            },
        )
        .await
        .expect("other session draft should commit");

    let read = handle
        .read_draft(second, "ses_shared".into())
        .await
        .expect("read should succeed")
        .expect("second server draft should exist");
    assert_eq!(read.text, "beta");
    assert!(
        handle
            .read_draft(first, "ses_missing".into())
            .await
            .expect("read should succeed")
            .is_none(),
        "a missing scope is not another session's text"
    );

    // Replacing one scope must not disturb its neighbours.
    handle
        .write_draft(
            first,
            "ses_shared".into(),
            DraftRecord {
                text: "alpha v2".into(),
                updated_ms: 4,
                ..DraftRecord::default()
            },
        )
        .await
        .expect("replacement should commit");
    worker.shutdown().await.expect("shutdown should flush");

    let store = Store::open(db.path()).expect("database should reopen after a restart");
    assert_eq!(
        store
            .draft(first, "ses_shared")
            .expect("first draft should read")
            .expect("first draft should exist")
            .text,
        "alpha v2"
    );
    assert_eq!(
        store
            .draft(second, "ses_shared")
            .expect("second draft should read")
            .expect("second draft should exist")
            .text,
        "beta",
        "the same session id on another server keeps its own draft"
    );
    assert_eq!(
        store
            .draft(first, "ses_other")
            .expect("other draft should read")
            .expect("other draft should exist")
            .text,
        "gamma",
        "another session on the same server keeps its own draft"
    );
    assert!(store
        .draft(first, "ses_missing")
        .expect("missing draft should read")
        .is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_critical_write_flushes_queued_cache_first() {
    let db = TestDb::new();
    let worker =
        StorageWorker::spawn(db.path(), config()).expect("worker should open the database");
    let handle = worker.handle();
    let server = ServerId::new();
    let session = session_id("ses_1");

    handle
        .try_cache_message(server, session.clone(), message(1, 10))
        .expect("message should be queued");
    handle
        .write_draft(
            server,
            "ses_1".into(),
            DraftRecord {
                text: "draft after cache".into(),
                updated_ms: 2,
                ..DraftRecord::default()
            },
        )
        .await
        .expect("draft should commit");
    let stats = handle.stats().await.expect("stats should read");
    assert_eq!(stats.messages_written, 1);
    assert_eq!(stats.critical_writes, 1);

    worker.shutdown().await.expect("shutdown should succeed");
    let store = Store::open(db.path()).expect("database should reopen");
    assert!(store
        .message(server, &session, "msg_1")
        .expect("message should read")
        .is_some());
    assert!(store
        .draft(server, "ses_1")
        .expect("draft should read")
        .is_some());
}

fn large_message(id: &str, order_ms: i64, body_bytes: usize) -> MessageRecord {
    MessageRecord {
        message_id: id.into(),
        session_id: "ses_1".into(),
        order_ms,
        payload: json!({"id": id, "body": "x".repeat(body_bytes)}),
        revision: 1,
        observed_ms: order_ms,
    }
}

fn profile() -> ServerProfile {
    ServerProfile {
        codex: None,
        amaretto: None,
        harness: storage_redb::HarnessKind::OpenCode,
        alias: Some("live".into()),
        endpoint: "https://example.test".into(),
        local: false,
        local_installation: None,
        local_source: None,
        auth_ref: Some("credential-ref".into()),
        allow_plaintext: false,
        paired_at_ms: 7,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn automatic_budget_eviction_keeps_drafts_profiles_and_sessions() {
    let db = TestDb::new();
    let mut settings = config();
    settings.max_cache_bytes = 4_000;
    let worker =
        StorageWorker::spawn(db.path(), settings).expect("worker should open the database");
    let handle = worker.handle();
    let server = ServerId::new();
    let session = session_id("ses_1");
    let expected_profile = profile();

    handle
        .write_profile(server, expected_profile.clone())
        .await
        .expect("profile should commit");
    handle
        .write_draft(
            server,
            "ses_1".into(),
            DraftRecord {
                text: "keep this draft".into(),
                updated_ms: 3,
                ..DraftRecord::default()
            },
        )
        .await
        .expect("draft should commit");
    handle
        .cache_session(server, session_record("prj_a", 100, 1))
        .await
        .expect("session should queue");

    for index in 0..20_i64 {
        handle
            .try_cache_message(
                server,
                session.clone(),
                large_message(&format!("msg_{index}"), index, 900),
            )
            .expect("message should queue");
    }

    let stats = handle.flush().await.expect("flush should succeed");
    assert!(
        stats.cache_evicted_bytes > 0,
        "the automatic budget check should evict payloads"
    );
    let remaining = handle.cache_bytes().await.expect("cache bytes should read");
    assert!(
        remaining <= 4_000,
        "cache should fit the configured budget, got {remaining}"
    );
    assert!(
        remaining > 0,
        "eviction should keep the newest payloads, not wipe the cache"
    );

    worker.shutdown().await.expect("shutdown should succeed");
    let store = Store::open(db.path()).expect("database should reopen");
    assert_eq!(
        store.profile(server).expect("profile should read"),
        Some(expected_profile),
        "eviction must never touch profiles"
    );
    assert_eq!(
        store
            .draft(server, "ses_1")
            .expect("draft should read")
            .expect("draft should exist")
            .text,
        "keep this draft",
        "eviction must never touch drafts"
    );
    assert!(
        store
            .session(server, &session)
            .expect("session should read")
            .is_some(),
        "eviction must never remove session summaries"
    );
    let messages = store
        .messages(server, &session)
        .expect("messages should read");
    assert!(
        messages.len() < 20,
        "some payloads should have been evicted, kept {}",
        messages.len()
    );
    assert!(
        messages
            .iter()
            .any(|message| message.message_id == "msg_19"),
        "the newest payload should survive eviction"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn budget_interval_evicts_without_new_writes() {
    let db = TestDb::new();
    let server = ServerId::new();
    let session = session_id("ses_1");
    {
        // Prefill through the single-writer store, as a previous process would.
        let store = Store::open(db.path()).expect("database should open");
        for index in 0..20_i64 {
            store
                .put_message(
                    server,
                    &session,
                    &large_message(&format!("msg_{index}"), index, 900),
                )
                .expect("payload should prefill");
        }
    }

    let mut settings = config();
    settings.max_cache_bytes = 4_000;
    settings.cache_budget_interval = std::time::Duration::from_millis(20);
    let worker =
        StorageWorker::spawn(db.path(), settings).expect("worker should open the database");
    let handle = worker.handle();

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let stats = handle.stats().await.expect("stats should read");
        if stats.cache_evicted_bytes > 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the interval check never ran"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    let remaining = handle.cache_bytes().await.expect("cache bytes should read");
    assert!(
        remaining <= 4_000,
        "the interval check should enforce the budget, got {remaining}"
    );
    worker.shutdown().await.expect("shutdown should succeed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_commit_keeps_pending_records_and_health_recovers() {
    let db = TestDb::new();
    let worker =
        StorageWorker::spawn(db.path(), config()).expect("worker should open the database");
    let handle = worker.handle();
    let server = ServerId::new();
    let session = session_id("ses_1");

    for index in 0..3_i64 {
        handle
            .try_cache_message(
                server,
                session.clone(),
                large_message(&format!("msg_{index}"), index, 32),
            )
            .expect("message should queue");
    }
    // One initial attempt plus two retries: all injected failures.
    handle
        .inject_commit_failures(3)
        .await
        .expect("inject failures");
    let error = handle.flush().await.expect_err("commit must fail");
    assert!(
        error.to_string().contains("injected commit failure"),
        "unexpected error: {error}"
    );

    let health = handle.health().await.expect("health should read");
    assert!(!health.healthy, "a failed commit is not healthy");
    assert!(health.consecutive_failures >= 1);
    assert!(
        health.pending_records >= 3,
        "failed records must return to the queue, pending={}",
        health.pending_records
    );
    assert!(
        health
            .last_error
            .as_deref()
            .is_some_and(|error| error.contains("injected")),
        "last error: {:?}",
        health.last_error
    );
    let stats = handle.stats().await.expect("stats should read");
    assert_eq!(stats.messages_written, 0, "nothing was acknowledged");

    // The next flush drains the retained batch and clears the failure state.
    let stats = handle.flush().await.expect("retry should succeed");
    assert_eq!(stats.messages_written, 3);
    let health = handle.health().await.expect("health should read");
    assert!(health.healthy);
    assert_eq!(health.consecutive_failures, 0);
    assert_eq!(health.pending_records, 0);

    worker.shutdown().await.expect("shutdown should succeed");
    let store = Store::open(db.path()).expect("database should reopen");
    assert_eq!(store.messages(server, &session).expect("scan").len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_critical_write_fails_clearly_while_storage_is_unhealthy() {
    let db = TestDb::new();
    let worker =
        StorageWorker::spawn(db.path(), config()).expect("worker should open the database");
    let handle = worker.handle();
    let server = ServerId::new();

    handle
        .inject_commit_failures(u32::MAX)
        .await
        .expect("inject failures");
    let error = handle
        .write_draft(
            server,
            "ses_1".into(),
            DraftRecord {
                text: "not durable yet".into(),
                updated_ms: 1,
                ..DraftRecord::default()
            },
        )
        .await
        .expect_err("a critical write must not be acknowledged");
    assert!(
        error
            .to_string()
            .contains("injected critical write failure"),
        "unexpected error: {error}"
    );
    let health = handle.health().await.expect("health should read");
    assert!(!health.healthy);
    assert!(health.failed_operations >= 1);

    // Recovery: disabling injection lets a later critical write commit.
    handle
        .inject_commit_failures(0)
        .await
        .expect("clear injection");
    handle
        .write_draft(
            server,
            "ses_1".into(),
            DraftRecord {
                text: "durable now".into(),
                updated_ms: 2,
                ..DraftRecord::default()
            },
        )
        .await
        .expect("recovered write");
    let health = handle.health().await.expect("health should read");
    assert!(health.healthy);
    assert_eq!(health.consecutive_failures, 0);

    worker.shutdown().await.expect("shutdown should succeed");
    let store = Store::open(db.path()).expect("database should reopen");
    assert_eq!(
        store
            .draft(server, "ses_1")
            .expect("draft should read")
            .expect("draft should exist")
            .text,
        "durable now"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn out_of_order_cache_commands_keep_the_highest_sequence() {
    let db = TestDb::new();
    let worker =
        StorageWorker::spawn(db.path(), config()).expect("worker should open the database");
    let handle = worker.handle();
    let server = ServerId::new();
    let session = session_id("ses_1");

    handle
        .try_cache_message(server, session.clone(), message(5, 10))
        .expect("newer update");
    handle
        .try_cache_message(server, session.clone(), message(3, 10))
        .expect("delayed older update");
    handle.flush().await.expect("flush");
    assert_eq!(
        handle
            .latest_message_revision(server, session.clone())
            .await
            .expect("latest"),
        5,
        "a lower revision must not win after reordering"
    );

    handle
        .try_cache_message(server, session.clone(), message(6, 10))
        .expect("next sequence");
    handle.flush().await.expect("flush");
    assert_eq!(
        handle
            .latest_message_revision(server, session)
            .await
            .expect("latest"),
        6
    );

    worker.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_zero_flush_interval_does_not_kill_the_worker() {
    let db = TestDb::new();
    let mut zero = config();
    zero.flush_interval = std::time::Duration::ZERO;
    zero.cache_budget_interval = std::time::Duration::ZERO;
    let worker = StorageWorker::spawn(db.path(), zero).expect("worker should open");
    let handle = worker.handle();
    let server = ServerId::new();
    let session = session_id("ses_1");
    handle
        .try_cache_message(server, session, message(1, 10))
        .expect("cache write should queue");
    let stats = handle.flush().await.expect("flush should succeed");
    assert_eq!(stats.messages_written, 1);
    worker.shutdown().await.expect("shutdown should succeed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_surfaces_a_failed_final_flush() {
    let db = TestDb::new();
    let worker = StorageWorker::spawn(db.path(), config()).expect("worker should open");
    let handle = worker.handle();
    let server = ServerId::new();
    let session = session_id("ses_1");
    handle
        .try_cache_message(server, session, message(1, 10))
        .expect("cache write should queue");
    handle
        .inject_commit_failures(u32::MAX)
        .await
        .expect("inject");
    let error = worker
        .shutdown()
        .await
        .expect_err("shutdown must surface failure");
    assert!(
        error.to_string().contains("injected commit failure"),
        "unexpected error: {error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_cache_records_are_rejected_at_enqueue_and_do_not_block_critical_writes() {
    let db = TestDb::new();
    let worker =
        StorageWorker::spawn(db.path(), config()).expect("worker should open the database");
    let handle = worker.handle();
    let server = ServerId::new();
    let session = session_id("ses_1");

    let mut bad_session = session_record("prj_a", 100, 1);
    bad_session.location = "x".repeat(70_000);
    let error = handle
        .cache_session(server, bad_session)
        .await
        .expect_err("over-cap location must be rejected at enqueue");
    assert!(matches!(
        error,
        storage_redb::StorageError::Invalid { field: "location" }
    ));

    let mut bad_message = message(1, 1);
    bad_message.message_id = "x".repeat(70_000);
    let error = handle
        .try_cache_message(server, session.clone(), bad_message)
        .expect_err("over-cap message id must be rejected at enqueue");
    assert!(matches!(
        error,
        storage_redb::StorageError::Invalid {
            field: "message_id"
        }
    ));

    let outcome = handle
        .write_draft(
            server,
            "ses_1".into(),
            DraftRecord {
                text: "durable".into(),
                updated_ms: 1,
                ..DraftRecord::default()
            },
        )
        .await
        .expect("critical write still commits behind no poison record");
    assert_eq!(outcome, storage_redb::CachePut::Written);

    worker.shutdown().await.expect("shutdown should succeed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_corrupt_cached_message_does_not_block_a_worker_batch() {
    const MESSAGES: redb::TableDefinition<'_, &[u8], &[u8]> =
        redb::TableDefinition::new("message_records");
    let db = TestDb::new();
    let server = ServerId::new();
    let session = session_id("ses_1");
    {
        let store = Store::open(db.path()).expect("open");
        store
            .put_message(server, &session, &message(1, 10))
            .expect("put");
    }
    let key = worker_raw_record_key(server, &[session.as_str(), "msg_1"]);
    {
        let raw = redb::Database::open(db.path()).expect("raw open");
        let transaction = raw.begin_write().expect("write");
        {
            let mut table = transaction.open_table(MESSAGES).expect("table");
            table
                .insert(key.as_slice(), [0_u8, 1, b'{'].as_slice())
                .expect("corrupt");
        }
        transaction.commit().expect("commit");
    }

    let worker = StorageWorker::spawn(db.path(), config()).expect("worker should open");
    let handle = worker.handle();
    handle
        .try_cache_message(server, session.clone(), message(2, 10))
        .expect("replacement queued");
    let mut good = message(1, 20);
    good.message_id = "msg_2".into();
    handle
        .try_cache_message(server, session.clone(), good)
        .expect("good message queued");
    let stats = handle
        .flush()
        .await
        .expect("a corrupt cached record must not wedge the batch");
    assert_eq!(stats.messages_written, 2);
    worker.shutdown().await.expect("shutdown");

    let store = Store::open(db.path()).expect("reopen");
    assert_eq!(
        store
            .message(server, &session, "msg_1")
            .expect("read")
            .expect("exists")
            .revision,
        2
    );
    assert_eq!(
        store
            .messages(server, &session)
            .expect("scan")
            .len(),
        2
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_do_not_flush_cache_or_clear_failure_health() {
    let db = TestDb::new();
    let worker =
        StorageWorker::spawn(db.path(), config()).expect("worker should open the database");
    let handle = worker.handle();
    let server = ServerId::new();
    let session = session_id("ses_1");
    handle
        .try_cache_message(server, session, message(1, 10))
        .expect("cache write should queue");
    handle
        .inject_commit_failures(3)
        .await
        .expect("inject failures");
    handle.flush().await.expect_err("injected flush must fail");
    let health = handle.health().await.expect("health should read");
    assert!(!health.healthy, "failed flush is unhealthy");
    assert!(health.pending_records >= 1);

    let history = handle
        .read_history(server, "prj_a".into())
        .await
        .expect("a read must not need the cache batch committed first");
    assert!(history.is_empty());
    let health = handle.health().await.expect("health should read");
    assert!(
        !health.healthy,
        "a successful read must not clear failure health while records stay pending"
    );
    assert!(health.pending_records >= 1);

    handle.flush().await.expect("retry flush should succeed");
    worker.shutdown().await.expect("shutdown should succeed");
}
