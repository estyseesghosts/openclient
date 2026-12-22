//! Operations adapter tests over the scriptable fake daemon:
//! diffs, checkpoints and rewind, jobs and shells, and session
//! editing, each happy path plus the error shapes the daemon
//! actually answers.

#![cfg(unix)]

use std::time::Duration;

use amaretto_proto::client::CorePresence;
use amaretto_proto::client::SessionDiffFile;
use amaretto_proto::client::SessionDiffHunk;
use amaretto_proto::client::SessionDiffLine;
use amaretto_proto::client::SessionDiffLineKind;
use amaretto_proto::client::SessionDiffRes;
use amaretto_proto::client::SessionMeta;
use amaretto_proto::client::SessionState;
use amaretto_proto::client::TurnState;
use amaretto_proto::core::DiffStatus;
use backend_amaretto::AmarettoConnector;
use fake_amaretto::assistant_message_event;
use fake_amaretto::checkpoint_info;
use fake_amaretto::finished_shell_job;
use fake_amaretto::job;
use fake_amaretto::running_shell_job;
use fake_amaretto::session_meta;
use fake_amaretto::turn_ended_event;
use fake_amaretto::turn_started_event;
use fake_amaretto::user_message_event;
use fake_amaretto::FakeDaemon;
use fake_amaretto::Scenario;
use fake_amaretto::SessionScenario;
use harness_api::Connection;
use harness_api::Connector;
use harness_api::ErrorKind;
use harness_api::Feature;
use harness_api::FileStatus;
use harness_api::HistoryQuery;
use harness_api::ServerChange;
use harness_api::SessionFilter;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::MessageId;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use serde_json::json;

const SID: &str = "ses_ops";
const OTHER: &str = "ses_other";
const EPOCH: u64 = 7;

fn key(server: ServerId, sid: &str) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(sid).expect("valid sid"))
}

fn target(session: &SessionKey) -> OperationTarget {
    OperationTarget::new(
        session.clone(),
        BindingRevision::new(1),
        ConnectionEpoch::new(EPOCH),
    )
}

async fn connect(daemon: &FakeDaemon) -> (ServerId, std::sync::Arc<dyn Connection>) {
    let server = ServerId::new();
    let connection = AmarettoConnector::new(daemon.socket_path().to_path_buf())
        .connect(server, ConnectionEpoch::new(EPOCH))
        .expect("connect");
    (server, connection)
}

/// Two turns of history: user-2 (t-1), user-6 (t-2).
fn two_turn_events() -> SessionScenario {
    SessionScenario::new(session_meta(SID))
        .event(turn_started_event(1, "t-1"))
        .event(user_message_event(2, "first"))
        .event(assistant_message_event(3, "one"))
        .event(turn_ended_event(4, "t-1", "end_turn"))
        .event(turn_started_event(5, "t-2"))
        .event(user_message_event(6, "second"))
        .event(assistant_message_event(7, "two"))
        .event(turn_ended_event(8, "t-2", "end_turn"))
}

fn scripted_diff() -> SessionDiffRes {
    let line = |kind, text: &str, old, new| SessionDiffLine {
        kind,
        text: text.to_owned(),
        old_lineno: old,
        new_lineno: new,
    };
    SessionDiffRes {
        from_checkpoint: "cp-1".to_owned(),
        to_checkpoint: "working".to_owned(),
        files: vec![
            SessionDiffFile {
                path: "src/main.rs".to_owned(),
                status: DiffStatus::Modified,
                old_path: None,
                binary: false,
                additions: 1,
                deletions: 1,
                hunks: vec![SessionDiffHunk {
                    old_start: 1,
                    old_lines: 3,
                    new_start: 1,
                    new_lines: 3,
                    lines: vec![
                        line(SessionDiffLineKind::Context, "ctx", Some(1), Some(1)),
                        line(SessionDiffLineKind::Deleted, "old", Some(2), None),
                        line(SessionDiffLineKind::Added, "new", None, Some(2)),
                        line(SessionDiffLineKind::Context, "tail", Some(3), Some(3)),
                    ],
                }],
            },
            SessionDiffFile {
                path: "assets/logo.png".to_owned(),
                status: DiffStatus::Added,
                old_path: None,
                binary: true,
                additions: 0,
                deletions: 0,
                hunks: Vec::new(),
            },
            SessionDiffFile {
                path: "src/renamed.rs".to_owned(),
                status: DiffStatus::Renamed,
                old_path: Some("src/old.rs".to_owned()),
                binary: false,
                additions: 0,
                deletions: 0,
                hunks: Vec::new(),
            },
        ],
        file_count: 3,
        additions: 1,
        deletions: 1,
        // Truncated on purpose: the modified file carries only
        // part of its hunks in a real cut like this.
        truncated: true,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn diff_maps_structured_hunks_and_unknown_shapes() {
    let plain = SessionScenario::new(session_meta(OTHER)).event(user_message_event(1, "plain"));
    let daemon = FakeDaemon::start(
        Scenario::default()
            .with_session(two_turn_events().diff(scripted_diff()))
            .with_session(plain),
    )
    .await
    .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);

    let files = connection
        .inspection()
        .diff(&session, None, None, Some(1))
        .await
        .expect("diff");
    assert_eq!(files.len(), 3);
    assert_eq!(files[0].file, "src/main.rs");
    assert_eq!(files[0].status, FileStatus::Modified);
    assert_eq!(files[0].additions, 1);
    assert_eq!(files[0].deletions, 1);
    assert!(
        files[0].more,
        "a truncated diff with partial hunks must not claim completeness"
    );
    assert_eq!(
        files[0].patch, "@@ -1,3 +1,3 @@\n ctx\n-old\n+new\n tail\n",
        "patch rendered from the frame hunks, not scraped text"
    );
    assert_eq!(files[1].status, FileStatus::Added);
    assert_eq!(files[1].patch, "", "binary files carry no hunks");
    assert!(!files[1].more, "binary files have no hunks to truncate");
    assert_eq!(
        files[2].status,
        FileStatus::Unknown,
        "renames have no harness word and must not claim Modified"
    );

    // A from-message resolves to its seq in the request frame.
    let from = MessageId::try_new("user-2").expect("message id");
    connection
        .inspection()
        .diff(&session, Some(&from), None, None)
        .await
        .expect("diff from message");
    let frames = daemon.received_of_type(amaretto_proto::client::SESSION_DIFF);
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[1].body["from_seq"], serde_json::json!(2));
    assert_eq!(frames[0].body["context_lines"], serde_json::json!(1));

    // Unknown boundary message: refused before any diff frame.
    let missing = MessageId::try_new("user-99").expect("message id");
    let error = connection
        .inspection()
        .diff(&session, Some(&missing), None, None)
        .await
        .expect_err("diff from missing message");
    assert_eq!(error.kind, ErrorKind::NotFound);
    assert_eq!(
        daemon
            .received_of_type(amaretto_proto::client::SESSION_DIFF)
            .len(),
        2
    );

    // A session with no scripted diff answers unavailable, which
    // surfaces as a server failure, never an empty success.
    let other = key(server, OTHER);
    let error = connection
        .inspection()
        .diff(&other, None, None, None)
        .await
        .expect_err("unscripted diff");
    assert_eq!(error.kind, ErrorKind::ServerFailure);
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn diff_and_fork_resolve_messages_older_than_the_replay_window() {
    // The attach replay is the last 2000 events; these two messages sit at
    // the start of a longer log, and the turn boundary before user-5 is
    // outside the replay too.
    const TOTAL: i64 = 2105;
    let mut scenario = SessionScenario::new(session_meta(SID))
        .diff(scripted_diff())
        .event(turn_started_event(1, "t-1"))
        .event(user_message_event(2, "first"))
        .event(turn_ended_event(3, "t-1", "end_turn"))
        .event(turn_started_event(4, "t-2"))
        .event(user_message_event(5, "second"));
    for seq in 6..=TOTAL {
        scenario = scenario.event(user_message_event(seq, &format!("filler {seq}")));
    }
    let daemon = FakeDaemon::start(Scenario::default().with_session(scenario))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);

    let from = MessageId::try_new("user-2").expect("from message");
    let to = MessageId::try_new("user-5").expect("to message");
    connection
        .inspection()
        .diff(&session, Some(&from), Some(&to), None)
        .await
        .expect("diff of old messages");
    let frames = daemon.received_of_type(amaretto_proto::client::SESSION_DIFF);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].body["from_seq"], serde_json::json!(2));
    assert_eq!(frames[0].body["to_seq"], serde_json::json!(5));

    let forked = connection
        .management()
        .fork_session(&session, Some(&to))
        .await
        .expect("fork before an old message");
    assert_ne!(forked.id.as_str(), SID);
    let forks = daemon.received_of_type(fake_amaretto::SESSION_FORK);
    assert_eq!(forks.len(), 1);
    assert_eq!(
        forks[0].body["at_seq"],
        serde_json::json!(3),
        "the boundary before user-5 is outside the replay window"
    );
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rewind_stage_commit_forks_and_the_switch_is_visible() {
    let scenario = two_turn_events()
        .checkpoint(checkpoint_info("cp-t2-b", Some("t-2"), Some(7)))
        .checkpoint(checkpoint_info("cp-t2-a", Some("t-2"), Some(6)))
        .checkpoint(checkpoint_info("cp-t1", Some("t-1"), Some(3)));
    let daemon = FakeDaemon::start(Scenario::default().with_session(scenario))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);
    let mut events = connection.events().await.expect("events");

    let boundary = MessageId::try_new("user-6").expect("boundary");
    let staged = connection
        .rewind()
        .stage(&target(&session), &boundary)
        .await
        .expect("stage");
    assert_eq!(staged.message_id, boundary);
    assert_eq!(
        staged.snapshot.as_deref(),
        Some("cp-t2-a"),
        "stage resolves the first checkpoint of the boundary turn"
    );

    // The staged state is what session reads report.
    let record = connection.session(&session).await.expect("session");
    let revert = record.revert.expect("staged revert reported");
    assert_eq!(revert.message_id, boundary);

    connection
        .rewind()
        .commit(&target(&session))
        .await
        .expect("commit forks");

    // The daemon forked a new session; the source still exists.
    let page = connection
        .list_sessions(&SessionFilter::default())
        .await
        .expect("list");
    assert_eq!(page.sessions.len(), 2, "source plus forked session");
    assert!(page.sessions.iter().any(|s| s.id.as_str() == SID));
    assert!(page.sessions.iter().any(|s| s.id.as_str() != SID));

    // The switch notification arrives as SessionCreated, so the
    // fork is never hidden behind the source session.
    let mut saw_created = false;
    for _ in 0..16 {
        let event = tokio::time::timeout(Duration::from_secs(5), events.next())
            .await
            .expect("event timeout")
            .expect("stream open")
            .expect("event ok");
        if matches!(event.change, ServerChange::SessionCreated) {
            saw_created = true;
            break;
        }
    }
    assert!(saw_created, "session.switch surfaced as SessionCreated");

    // The stage is consumed: a second commit conflicts locally
    // and sends no further rewind frame.
    let frames_before = daemon
        .received_of_type(amaretto_proto::client::SESSION_CHECKPOINT_REWIND)
        .len();
    let error = connection
        .rewind()
        .commit(&target(&session))
        .await
        .expect_err("second commit");
    assert_eq!(error.kind, ErrorKind::Conflict);
    assert_eq!(
        daemon
            .received_of_type(amaretto_proto::client::SESSION_CHECKPOINT_REWIND)
            .len(),
        frames_before
    );
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rewind_conflicts_keep_the_stage_until_cleared() {
    let scenario = two_turn_events()
        .checkpoint(checkpoint_info("cp-t2-a", Some("t-2"), Some(6)))
        .rewind_conflicts(vec!["src/main.rs".to_owned()]);
    let daemon = FakeDaemon::start(Scenario::default().with_session(scenario))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);
    let boundary = MessageId::try_new("user-6").expect("boundary");
    connection
        .rewind()
        .stage(&target(&session), &boundary)
        .await
        .expect("stage");

    let error = connection
        .rewind()
        .commit(&target(&session))
        .await
        .expect_err("conflicting commit");
    assert_eq!(error.kind, ErrorKind::Conflict);
    assert!(
        error.message.contains("src/main.rs"),
        "conflict names the blocking file: {}",
        error.message
    );

    // Nothing forked, and the stage survives for clear or retry.
    let page = connection
        .list_sessions(&SessionFilter::default())
        .await
        .expect("list");
    assert_eq!(page.sessions.len(), 1);
    let record = connection.session(&session).await.expect("session");
    assert!(record.revert.is_some(), "stage kept after conflict");

    connection
        .rewind()
        .clear(&target(&session))
        .await
        .expect("clear");
    let record = connection.session(&session).await.expect("session");
    assert!(record.revert.is_none());
    let error = connection
        .rewind()
        .clear(&target(&session))
        .await
        .expect_err("second clear");
    assert_eq!(error.kind, ErrorKind::Conflict);

    // Staging an unknown boundary refuses without touching the
    // checkpoint list outcome.
    let missing = MessageId::try_new("user-99").expect("boundary");
    let error = connection
        .rewind()
        .stage(&target(&session), &missing)
        .await
        .expect_err("stage missing boundary");
    assert_eq!(error.kind, ErrorKind::NotFound);
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rewind_forked_plus_conflicts_names_the_fork_and_consumes_the_stage() {
    // A long untrusted wire path: the typed conflicts payload
    // must stay exact, but the display message must keep the
    // bounding rewind_conflict applies (512 bytes per name).
    let long_path = format!("{}/tail.rs", "a".repeat(600));
    let scenario = two_turn_events()
        .checkpoint(checkpoint_info("cp-t2-a", Some("t-2"), Some(6)))
        .rewind_forked_conflicts(vec![long_path.clone()]);
    let daemon = FakeDaemon::start(Scenario::default().with_session(scenario))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);
    let boundary = MessageId::try_new("user-6").expect("boundary");
    connection
        .rewind()
        .stage(&target(&session), &boundary)
        .await
        .expect("stage");
    let error = connection
        .rewind()
        .commit(&target(&session))
        .await
        .expect_err("forked-plus-conflicts commit");
    assert_eq!(error.kind, ErrorKind::Conflict);
    assert_eq!(
        error.conflicts,
        vec![long_path.clone()],
        "the typed payload keeps the exact path"
    );
    assert!(
        !error.message.contains("tail.rs"),
        "the display message stays bounded: {}",
        error.message
    );
    assert!(
        error.message.contains("a".repeat(512).as_str()),
        "the display message shows the bounded name: {}",
        error.message
    );
    let page = connection
        .list_sessions(&SessionFilter::default())
        .await
        .expect("list");
    assert_eq!(page.sessions.len(), 2, "source plus the forked session");
    let forked = page
        .sessions
        .iter()
        .find(|record| record.id.as_str() != SID)
        .expect("forked session")
        .id
        .clone();
    assert!(
        error.message.contains(forked.as_str()),
        "error names the forked session: {}",
        error.message
    );
    let record = connection.session(&session).await.expect("session");
    assert!(record.revert.is_none(), "stage consumed by the fork");
    connection
        .rewind()
        .commit(&target(&session))
        .await
        .expect_err("second commit after fork");
    assert_eq!(
        daemon
            .received_of_type(amaretto_proto::client::SESSION_CHECKPOINT_REWIND)
            .len(),
        1,
        "exactly one rewind frame was sent"
    );
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stage_refuses_a_later_turns_checkpoint_as_fallback() {
    let scenario = two_turn_events().checkpoint(checkpoint_info("cp-t3", Some("t-3"), Some(9)));
    let daemon = FakeDaemon::start(Scenario::default().with_session(scenario))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);
    let boundary = MessageId::try_new("user-6").expect("boundary");
    let error = connection
        .rewind()
        .stage(&target(&session), &boundary)
        .await
        .expect_err("stage with only a later checkpoint");
    assert_eq!(error.kind, ErrorKind::NotFound, "{}", error.message);
    let record = connection.session(&session).await.expect("session");
    assert!(record.revert.is_none(), "nothing was staged");
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_refuses_a_files_mode_flip_and_keeps_the_stage() {
    let scenario = two_turn_events().checkpoint(checkpoint_info("cp-t2-a", Some("t-2"), Some(6)));
    let daemon = FakeDaemon::start(Scenario::default().with_session(scenario))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);
    let boundary = MessageId::try_new("user-6").expect("boundary");
    connection
        .rewind()
        .stage(&target(&session), &boundary)
        .await
        .expect("stage restoring");
    let error = connection
        .rewind()
        .commit_with_options(
            &target(&session),
            harness_api::RewindOptions::conversation_only(),
        )
        .await
        .expect_err("flipping commit");
    assert_eq!(error.kind, ErrorKind::Conflict);
    assert!(
        error.message.contains("restage"),
        "message names the remedy: {}",
        error.message
    );
    assert_eq!(
        daemon
            .received_of_type(amaretto_proto::client::SESSION_CHECKPOINT_REWIND)
            .len(),
        0,
        "no rewind frame was sent for the flipped commit"
    );
    assert_eq!(
        daemon.received_of_type(fake_amaretto::SESSION_FORK).len(),
        0,
        "no conversation fork was sent either"
    );
    let record = connection.session(&session).await.expect("session");
    assert_eq!(
        record.revert.expect("stage kept").files_mode,
        harness_api::RewindFiles::Restore
    );
    let forked = connection
        .rewind()
        .commit_with_options(
            &target(&session),
            harness_api::RewindOptions::restoring(true),
        )
        .await
        .expect("same-mode forced commit");
    assert!(forked.is_some_and(|id| id.as_str() != SID));
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jobs_shells_background_and_detach_lifecycle() {
    let mut call42 = job("42", amaretto_proto::client::JobKind::Call, "cargo test");
    call42.name = Some("tests".to_owned());
    let scenario = two_turn_events()
        .job(running_shell_job("p1", "sleep 60"))
        .job(finished_shell_job("p2", "echo done"))
        .job(call42)
        .job(job(
            "43",
            amaretto_proto::client::JobKind::Call,
            "cargo build",
        ))
        .job_output("p1", "hello\nworld\n")
        .job_output("p2", "done\n");
    let daemon = FakeDaemon::start(Scenario::default().with_session(scenario))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);
    // Attach, as a viewing client would: finished jobs are
    // pruned from the remembered set, so cancelling one is found
    // by probing the attached session.
    drop(
        connection
            .history(&session, &HistoryQuery::default())
            .await
            .expect("attach"),
    );
    let jobs = connection.jobs();

    let listed = jobs.list(&session).await.expect("list jobs");
    assert_eq!(listed.len(), 4);
    let p1 = listed
        .iter()
        .find(|j| j.id == format!("{SID}#p1"))
        .expect("p1");
    assert_eq!(p1.session_id.as_ref().map(|s| s.as_str()), Some(SID));
    assert_eq!(p1.kind, "shell");
    assert_eq!(p1.status, "running");
    assert_eq!(p1.shell_id.as_deref(), Some("p1"));
    let p2 = listed
        .iter()
        .find(|j| j.id == format!("{SID}#p2"))
        .expect("p2");
    assert_eq!(p2.status, "completed");
    let call = listed
        .iter()
        .find(|j| j.id == format!("{SID}#42"))
        .expect("call 42");
    assert_eq!(call.kind, "call");
    assert_eq!(call.title.as_deref(), Some("tests"));

    // Output paging follows the daemon offsets.
    let page = jobs
        .shell_output(&session, None, "p1", Some(0), None)
        .await
        .expect("output p1");
    assert_eq!(page.text, "hello\nworld\n");
    assert_eq!(page.cursor, 12);
    assert_eq!(page.size, 12);
    let page = jobs
        .shell_output(&session, None, "p1", Some(6), Some(5))
        .await
        .expect("output page");
    assert_eq!(page.text, "world");
    assert_eq!(
        page.size, 0,
        "a limited read that stopped mid-output does not know the retained total"
    );
    let page = jobs
        .shell_output(&session, None, "p1", Some(11), None)
        .await
        .expect("output tail");
    assert_eq!(page.text, "\n");
    assert_eq!(
        page.size, 12,
        "a read at the end reports the retained total"
    );
    let error = jobs
        .shell_output(&session, None, "p99", None, None)
        .await
        .expect_err("output unknown job");
    assert_eq!(error.kind, ErrorKind::NotFound);

    // Listed jobs can be cancelled by id alone; a finished job
    // is a typed success, an unknown id is not found.
    jobs.cancel("p1").await.expect("cancel running shell");
    let listed = jobs.list(&session).await.expect("list after kill");
    assert_eq!(
        listed
            .iter()
            .find(|j| j.id == format!("{SID}#p1"))
            .expect("p1")
            .status,
        "cancelled"
    );
    jobs.cancel("p2")
        .await
        .expect("cancel finished is typed ok");
    let error = jobs.cancel("p99").await.expect_err("cancel unknown");
    assert_eq!(error.kind, ErrorKind::NotFound);

    // Backgrounding promotes every running call, exactly once.
    jobs.background_tools(&target(&session))
        .await
        .expect("background calls");
    assert_eq!(
        daemon
            .received_of_type(amaretto_proto::client::SESSION_JOBS_DETACH)
            .len(),
        2
    );
    jobs.background_tools(&target(&session))
        .await
        .expect("background again is a no-op");
    assert_eq!(
        daemon
            .received_of_type(amaretto_proto::client::SESSION_JOBS_DETACH)
            .len(),
        2,
        "already-detached jobs are not promoted twice"
    );
    let listed = jobs.list(&session).await.expect("list after detach");
    assert!(listed
        .iter()
        .any(|j| j.id == format!("{SID}#p3") && j.kind == "call"));
    assert!(listed
        .iter()
        .any(|j| j.id == format!("{SID}#p4") && j.kind == "call"));

    // User shells run as ordinary session jobs and can be killed.
    let error = jobs
        .run_shell(&target(&session), "   ")
        .await
        .expect_err("empty shell command");
    assert_eq!(error.kind, ErrorKind::InvalidRequest);
    jobs.run_shell(&target(&session), "echo hi")
        .await
        .expect("run shell");
    let listed = jobs.list(&session).await.expect("list after run");
    let shell = listed
        .iter()
        .find(|j| j.command.as_deref() == Some("echo hi"))
        .expect("user shell listed");
    assert_eq!(shell.kind, "shell");
    assert_eq!(shell.status, "running");
    let shell_id = shell.id.clone();
    jobs.remove_shell(&session, None, &shell_id)
        .await
        .expect("kill user shell");
    let listed = jobs.list(&session).await.expect("list after shell kill");
    assert_eq!(
        listed
            .iter()
            .find(|j| j.id == shell_id)
            .expect("shell")
            .status,
        "cancelled",
        "shell.kill leaves a finished row; amaretto has no forget frame"
    );
    let error = jobs
        .remove_shell(&session, None, "p99")
        .await
        .expect_err("kill unknown shell");
    assert_eq!(error.kind, ErrorKind::NotFound);
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_editing_rename_archive_unarchive_delete() {
    let mut child_meta = session_meta("ses_child");
    child_meta.parent_id = Some(SID.to_owned());
    child_meta.kind = "subagent".to_owned();
    let daemon = FakeDaemon::start(
        Scenario::default()
            .with_session(two_turn_events())
            .with_session(SessionScenario::new(child_meta))
            .with_session(SessionScenario::new(session_meta(OTHER))),
    )
    .await
    .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);
    let management = connection.management();

    // Delete refuses while children exist.
    let error = management
        .delete_session(&target(&session))
        .await
        .expect_err("delete with children");
    assert_eq!(error.kind, ErrorKind::InvalidRequest);

    // Rename trims and stores; empty titles refuse before a frame.
    let frames = daemon
        .received_of_type(amaretto_proto::client::SESSION_RENAME)
        .len();
    let error = management
        .update_session(&target(&session), Some("   "), None)
        .await
        .expect_err("empty rename");
    assert_eq!(error.kind, ErrorKind::InvalidRequest);
    assert_eq!(
        daemon
            .received_of_type(amaretto_proto::client::SESSION_RENAME)
            .len(),
        frames,
        "empty rename sent no frame"
    );
    management
        .update_session(&target(&session), Some("  New name  "), None)
        .await
        .expect("rename");
    let record = connection.session(&session).await.expect("session");
    assert_eq!(record.title.as_deref(), Some("New name"));
    assert!(!record.archived);

    // Archive: listed with archived state, readable through the
    // list fallback because attach refuses while archived.
    management
        .update_session(&target(&session), None, Some(true))
        .await
        .expect("archive");
    assert!(
        !daemon
            .received_of_type(amaretto_proto::client::SESSION_DETACH)
            .is_empty(),
        "adapter detached itself before archiving (daemon refuses while attached)"
    );
    let page = connection
        .list_sessions(&SessionFilter::default())
        .await
        .expect("list archived");
    let archived = page
        .sessions
        .iter()
        .find(|s| s.id.as_str() == SID)
        .expect("archived session still listed by the adapter");
    assert!(archived.archived);
    let record = connection.session(&session).await.expect("archived read");
    assert!(record.archived);

    management
        .update_session(&target(&session), None, Some(false))
        .await
        .expect("unarchive");
    let record = connection.session(&session).await.expect("session");
    assert!(!record.archived);

    // Delete removes for good: gone from the list, not found after.
    let other = key(server, OTHER);
    management
        .delete_session(&target(&other))
        .await
        .expect("delete other");
    let page = connection
        .list_sessions(&SessionFilter::default())
        .await
        .expect("list after delete");
    assert!(!page.sessions.iter().any(|s| s.id.as_str() == OTHER));
    let error = connection.session(&other).await.expect_err("deleted read");
    assert_eq!(error.kind, ErrorKind::NotFound);
    let error = management
        .delete_session(&target(&other))
        .await
        .expect_err("second delete");
    assert_eq!(error.kind, ErrorKind::NotFound);

    // With the child gone the parent deletes too.
    let child = key(server, "ses_child");
    management
        .delete_session(&target(&child))
        .await
        .expect("delete child");
    management
        .delete_session(&target(&session))
        .await
        .expect("delete parent");
    let page = connection
        .list_sessions(&SessionFilter::default())
        .await
        .expect("final list");
    assert!(page.sessions.is_empty());
    daemon.shutdown().await;
}

async fn next_event(source: &mut Box<dyn harness_api::EventSource>) -> harness_api::ServerEvent {
    tokio::time::timeout(Duration::from_secs(5), source.next())
        .await
        .expect("event timeout")
        .expect("stream open")
        .expect("event ok")
}

const RUN: &str = "ses_child_running";
const CANCEL: &str = "ses_child_cancel";
const DONE: &str = "ses_child_done";
const FAILED: &str = "ses_child_failed";
const CUT: &str = "ses_child_cut";

/// A child session of `SID`, labelled the way the daemon labels one.
fn child_meta(id: &str, label: &str) -> SessionMeta {
    let mut meta = session_meta(id);
    meta.kind = "subagent".to_owned();
    meta.parent_id = Some(SID.to_owned());
    meta.label = Some(label.to_owned());
    meta
}

/// The parent with one shell, and five children: two still running
/// (one ready to be finished, one to be cancelled), one completed, one
/// failed and one interrupted.
fn subagent_scenario() -> Scenario {
    let running = SessionScenario::new(child_meta(RUN, "index the docs"))
        .state(SessionState {
            core: CorePresence::Ready,
            turn: TurnState::Running,
            compacting: false,
        })
        .active_turn("t-run");
    let cancel = SessionScenario::new(child_meta(CANCEL, "scan the cache"))
        .state(SessionState {
            core: CorePresence::Ready,
            turn: TurnState::Running,
            compacting: false,
        })
        .active_turn("t-cancel");
    let done = SessionScenario::new(child_meta(DONE, "summarize the log"))
        .event(user_message_event(1, "summarize the log"))
        .event(assistant_message_event(2, "The log has three errors."))
        .event(turn_ended_event(3, "t-done", "end_turn"));
    let failed = SessionScenario::new(child_meta(FAILED, "run the migration"))
        .event(user_message_event(1, "run the migration"))
        .event(turn_ended_event(2, "t-failed", "error"));
    let cut = SessionScenario::new(child_meta(CUT, "walk the tree"))
        .event(user_message_event(1, "walk the tree"))
        .event(turn_ended_event(2, "t-cut", "interrupted"));
    Scenario::default()
        .with_session(two_turn_events().job(running_shell_job("p1", "sleep 60")))
        .with_session(running)
        .with_session(cancel)
        .with_session(done)
        .with_session(failed)
        .with_session(cut)
}

/// The listed job with this id, or a panic that names what was listed.
fn listed_job<'a>(listed: &'a [harness_api::JobInfo], id: &str) -> &'a harness_api::JobInfo {
    listed
        .iter()
        .find(|job| job.id == id)
        .unwrap_or_else(|| panic!("no job {id} in {listed:?}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subagent_children_list_as_jobs_with_their_lifecycle_word() {
    let daemon = FakeDaemon::start(subagent_scenario())
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);
    // Attach the parent, as a viewing client does.
    drop(
        connection
            .history(&session, &HistoryQuery::default())
            .await
            .expect("attach parent"),
    );

    let listed = connection.jobs().list(&session).await.expect("list jobs");
    assert_eq!(listed_job(&listed, &format!("{SID}#p1")).kind, "shell");
    for (id, label, status) in [
        (RUN, "index the docs", "running"),
        (CANCEL, "scan the cache", "running"),
        (DONE, "summarize the log", "completed"),
        (FAILED, "run the migration", "error"),
        (CUT, "walk the tree", "cancelled"),
    ] {
        let job = listed_job(&listed, id);
        assert_eq!(job.kind, "subagent", "{id}");
        assert_eq!(job.status, status, "{id}");
        assert_eq!(job.title.as_deref(), Some(label), "{id}");
        assert_eq!(job.child_session_id.as_deref(), Some(id), "{id}");
        assert_eq!(job.shell_id, None, "{id}");
    }

    // Opening the child is the child's own session, qualified to this
    // server and parented to the session that spawned it.
    let child = connection
        .session(&key(server, DONE))
        .await
        .expect("open child");
    assert_eq!(child.parent.as_ref().map(|id| id.as_str()), Some(SID));
    // The child's result is its own final assistant text.
    let page = connection
        .history(&key(server, DONE), &HistoryQuery::default())
        .await
        .expect("child history");
    let answered = page.records.iter().any(|record| {
        matches!(
            record,
            harness_api::HistoryRecord::Entry(entry)
                if matches!(
                    &entry.content,
                    harness_api::EntryContent::Assistant(assistant)
                        if assistant.parts.iter().any(|part| matches!(
                            part,
                            harness_api::ContentPart::Text(text)
                                if text == "The log has three errors."
                        ))
                )
        )
    });
    assert!(answered, "the child's final answer is in its history");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_running_child_that_finishes_is_relisted_as_completed() {
    let daemon = FakeDaemon::start(subagent_scenario())
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);
    drop(
        connection
            .history(&session, &HistoryQuery::default())
            .await
            .expect("attach parent"),
    );
    let jobs = connection.jobs();
    let first = jobs.list(&session).await.expect("list running");
    assert_eq!(listed_job(&first, RUN).status, "running");

    // The child's turn ends and the daemon says so on the child's stream.
    daemon
        .append_event(
            RUN,
            amaretto_proto::events::TURN_ENDED,
            json!({"turn_id": "t-run", "reason": "end_turn"}),
        )
        .expect("append turn end");
    daemon.broadcast_state(
        RUN,
        SessionState {
            core: CorePresence::Ready,
            turn: TurnState::Idle,
            compacting: false,
        },
    );
    let second = jobs.list(&session).await.expect("relist");
    assert_eq!(listed_job(&second, RUN).status, "completed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_a_child_job_interrupts_that_child() {
    let daemon = FakeDaemon::start(subagent_scenario())
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);
    drop(
        connection
            .history(&session, &HistoryQuery::default())
            .await
            .expect("attach parent"),
    );
    let jobs = connection.jobs();
    assert_eq!(
        listed_job(&jobs.list(&session).await.expect("list"), CANCEL).status,
        "running"
    );

    jobs.cancel(CANCEL).await.expect("interrupt the child");
    let listed = jobs.list(&session).await.expect("relist");
    assert_eq!(listed_job(&listed, CANCEL).status, "cancelled");
    // The parent's shell is untouched by a child cancel.
    assert_eq!(listed_job(&listed, &format!("{SID}#p1")).status, "running");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fork_whose_attach_fails_still_consumes_the_stage() {
    // No checkpoints scripted, so the stage is conversation-only.
    // The fork it commits is born archived in the fake, so the
    // attach that follows the fork refuses busy.
    let daemon = FakeDaemon::start(
        Scenario::default().with_session(two_turn_events().fork_attach_refused()),
    )
    .await
    .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);
    let boundary = MessageId::try_new("user-6").expect("boundary");
    connection
        .rewind()
        .stage_with_options(
            &target(&session),
            &boundary,
            harness_api::RewindOptions::conversation_only(),
        )
        .await
        .expect("stage conversation-only");

    let error = connection
        .rewind()
        .commit(&target(&session))
        .await
        .expect_err("the fork attaches refused");
    assert!(
        error.message.contains("attaching it failed"),
        "the error names the forked session and the failed attach: {}",
        error.message
    );
    assert_eq!(
        daemon.received_of_type("session.fork").len(),
        1,
        "exactly one fork happened"
    );

    // The stage was consumed when the fork landed, before the
    // attach: session reads report no revert, and a second
    // commit conflicts locally instead of forking again.
    let record = connection.session(&session).await.expect("session reads");
    assert!(record.revert.is_none(), "no stage survives the fork");
    let error = connection
        .rewind()
        .commit(&target(&session))
        .await
        .expect_err("second commit after the fork");
    assert_eq!(error.kind, ErrorKind::Conflict);
    assert!(
        error.message.contains("no staged rewind"),
        "the stage is gone: {}",
        error.message
    );
    assert_eq!(
        daemon.received_of_type("session.fork").len(),
        1,
        "the retry sent no second fork"
    );
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleting_a_child_prunes_it_from_the_job_memory() {
    let daemon = FakeDaemon::start(subagent_scenario())
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);
    drop(
        connection
            .history(&session, &HistoryQuery::default())
            .await
            .expect("attach parent"),
    );
    let jobs = connection.jobs();
    assert_eq!(
        listed_job(&jobs.list(&session).await.expect("list"), DONE).status,
        "completed",
        "the child is listed (and remembered) first"
    );

    let done = key(server, DONE);
    connection
        .management()
        .delete_session(&target(&done))
        .await
        .expect("delete the child");

    // Pruned locally: an id-only cancel now answers unknown job
    // from this connection's own memory, not a daemon interrupt
    // against a deleted session.
    let error = jobs
        .cancel(DONE)
        .await
        .expect_err("cancel the deleted child");
    assert_eq!(error.kind, ErrorKind::NotFound);
    assert!(
        error.message.contains("unknown job"),
        "the child was forgotten locally: {}",
        error.message
    );
    let listed = jobs.list(&session).await.expect("relist");
    assert!(
        listed.iter().all(|job| job.id != DONE),
        "the deleted child no longer lists"
    );
    daemon.shutdown().await;
}
/// The re-read hints (`ToolCalled`, `ToolFinished`) of one source, up to
/// and including the first `ToolFinished`.
async fn hints_until_finished(source: &mut Box<dyn harness_api::EventSource>) -> Vec<ServerChange> {
    let mut hints = Vec::new();
    for _ in 0..10 {
        let change = next_event(source).await.change;
        let finished = matches!(change, ServerChange::ToolFinished { .. });
        if matches!(
            change,
            ServerChange::ToolCalled { .. } | ServerChange::ToolFinished { .. }
        ) {
            hints.push(change);
        }
        if finished {
            return hints;
        }
    }
    panic!("no ToolFinished hint in {hints:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn child_spawn_and_end_are_the_parents_job_re_read_hints() {
    let daemon = FakeDaemon::start(subagent_scenario())
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);
    drop(
        connection
            .history(&session, &HistoryQuery::default())
            .await
            .expect("attach parent"),
    );
    let mut source = connection.events().await.expect("event source");

    // A process start is not a job change for a child; the child's
    // spawn and end are, as tool calls are for OpenCode.
    daemon
        .append_event(
            SID,
            amaretto_proto::events::RESOURCE_STARTED,
            json!({"kind": "proc", "id": "p2", "name": "build"}),
        )
        .expect("proc start");
    daemon
        .append_event(
            SID,
            amaretto_proto::events::RESOURCE_STARTED,
            json!({"kind": "child", "id": RUN, "name": "index the docs"}),
        )
        .expect("child start");
    daemon
        .append_event(
            SID,
            amaretto_proto::events::RESOURCE_ENDED,
            json!({"kind": "child", "id": RUN, "outcome": "stopped"}),
        )
        .expect("child end");

    let hints = hints_until_finished(&mut source).await;
    assert_eq!(hints.len(), 2, "{hints:?}");
    assert!(
        matches!(&hints[0], ServerChange::ToolCalled { session } if session.as_str() == SID),
        "{hints:?}"
    );
    assert!(
        matches!(&hints[1], ServerChange::ToolFinished { session } if session.as_str() == SID),
        "{hints:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_with_duplicate_job_ids_refuses_instead_of_guessing() {
    let a = two_turn_events()
        .job(running_shell_job("p1", "sleep in a"))
        .job(running_shell_job("p9", "unique to a"));
    let b = SessionScenario::new(session_meta(OTHER)).job(running_shell_job("p1", "sleep in b"));
    let daemon = FakeDaemon::start(Scenario::default().with_session(a).with_session(b))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session_a = key(server, SID);
    let session_b = key(server, OTHER);
    let jobs = connection.jobs();
    drop(jobs.list(&session_a).await.expect("list a"));
    drop(jobs.list(&session_b).await.expect("list b"));
    let error = jobs.cancel("p1").await.expect_err("duplicate p1 cancel");
    assert_eq!(error.kind, ErrorKind::Conflict);
    assert_eq!(
        daemon
            .received_of_type(amaretto_proto::client::SESSION_JOBS_KILL)
            .len(),
        0,
        "ambiguous cancel killed nothing"
    );
    for (session, owner) in [(&session_a, SID), (&session_b, OTHER)] {
        let listed = jobs.list(session).await.expect("relist");
        let job = listed
            .iter()
            .find(|j| j.id == format!("{owner}#p1"))
            .expect("p1");
        assert_eq!(job.status, "running");
        assert_eq!(job.session_id.as_ref().map(|s| s.as_str()), Some(owner));
        assert_eq!(job.shell_id.as_deref(), Some("p1"));
    }
    // The qualified id cancels unambiguously in its own session,
    // even though the other session holds the same bare id.
    jobs.cancel(&format!("{OTHER}#p1"))
        .await
        .expect("qualified cancel");
    let kills = daemon.received_of_type(amaretto_proto::client::SESSION_JOBS_KILL);
    assert_eq!(kills.len(), 1);
    assert_eq!(kills[0].sid.as_deref(), Some(OTHER));
    assert_eq!(kills[0].body["id"], serde_json::json!("p1"));
    let listed_a = jobs.list(&session_a).await.expect("relist a");
    assert_eq!(
        listed_job(&listed_a, &format!("{SID}#p1")).status,
        "running"
    );
    jobs.cancel("p9").await.expect("unique cancel");
    let kills = daemon.received_of_type(amaretto_proto::client::SESSION_JOBS_KILL);
    assert_eq!(kills.len(), 2);
    assert_eq!(kills[1].sid.as_deref(), Some(SID));
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_at_uses_the_target_session_for_a_repeated_bare_job_id() {
    let a = SessionScenario::new(session_meta(SID)).job(running_shell_job("p1", "sleep in a"));
    let b = SessionScenario::new(session_meta(OTHER)).job(running_shell_job("p1", "sleep in b"));
    let daemon = FakeDaemon::start(Scenario::default().with_session(a).with_session(b))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session_a = key(server, SID);
    let session_b = key(server, OTHER);
    let jobs = connection.jobs();
    drop(jobs.list(&session_a).await.expect("list a"));
    drop(jobs.list(&session_b).await.expect("list b"));

    // A qualified id naming the other session is refused against
    // this target instead of killing across sessions.
    let error = jobs
        .cancel_at(&target(&session_a), &format!("{OTHER}#p1"))
        .await
        .expect_err("cross-session qualified cancel");
    assert_eq!(error.kind, ErrorKind::Conflict);
    assert_eq!(
        daemon
            .received_of_type(amaretto_proto::client::SESSION_JOBS_KILL)
            .len(),
        0
    );

    jobs.cancel_at(&target(&session_b), "p1")
        .await
        .expect("targeted cancel");
    let kills = daemon.received_of_type(amaretto_proto::client::SESSION_JOBS_KILL);
    assert_eq!(kills.len(), 1);
    assert_eq!(kills[0].sid.as_deref(), Some(OTHER));
    let listed_a = jobs.list(&session_a).await.expect("relist a");
    assert_eq!(
        listed_job(&listed_a, &format!("{SID}#p1")).status,
        "running"
    );
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archive_and_delete_refused_by_another_client_reattach() {
    let daemon = FakeDaemon::start(Scenario::default().with_session(two_turn_events()))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);
    let (server2, other_connection) = connect(&daemon).await;
    let session2 = key(server2, SID);
    drop(
        connection
            .history(&session, &HistoryQuery::default())
            .await
            .expect("attach first"),
    );
    drop(
        other_connection
            .history(&session2, &HistoryQuery::default())
            .await
            .expect("attach second"),
    );
    let mut events = connection.events().await.expect("events");
    let attaches = |daemon: &FakeDaemon| {
        daemon
            .received_of_type(amaretto_proto::client::SESSION_ATTACH)
            .len()
    };
    assert_eq!(attaches(&daemon), 2);
    let error = connection
        .management()
        .update_session(&target(&session), None, Some(true))
        .await
        .expect_err("archive refused while other client attached");
    assert_eq!(error.kind, ErrorKind::Busy);
    assert_eq!(
        daemon
            .received_of_type(amaretto_proto::client::SESSION_DETACH)
            .len(),
        1,
        "adapter detached itself before asking"
    );
    assert_eq!(
        attaches(&daemon),
        3,
        "adapter re-attached after the archive refusal"
    );
    let error = connection
        .management()
        .delete_session(&target(&session))
        .await
        .expect_err("delete refused while other client attached");
    assert_eq!(error.kind, ErrorKind::Busy);
    assert_eq!(attaches(&daemon), 4, "re-attached after delete refusal");
    daemon.broadcast_notice(SID, amaretto_proto::events::NoticeLevel::Info, "still here");
    drop(next_event(&mut events).await);
    let record = connection.session(&session).await.expect("session intact");
    assert!(!record.archived);
    daemon.shutdown().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn advertised_features_match_the_tested_surfaces() {
    let daemon = FakeDaemon::start(Scenario::default().with_session(two_turn_events()))
        .await
        .expect("bind fake");
    let (_server, connection) = connect(&daemon).await;
    for feature in [
        Feature::SessionEditing,
        Feature::Diff,
        Feature::Rewind,
        Feature::Jobs,
        Feature::BackgroundTools,
        Feature::Shell,
        Feature::ModelSelection,
    ] {
        assert!(connection.supports(feature), "{feature:?} advertised");
    }
    for feature in [
        Feature::SideQuestions,
        Feature::NativeReview,
        Feature::HistoryRevert,
        Feature::UsageLimits,
    ] {
        assert!(!connection.supports(feature), "{feature:?} refused");
    }
    assert_eq!(
        connection.rewind_model(),
        harness_api::RewindModel::ForkCheckpoint
    );
    // History reads still work beside the new surfaces.
    let session = key(_server, SID);
    let page = connection
        .history(&session, &HistoryQuery::default())
        .await
        .expect("history");
    assert!(!page.records.is_empty());
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rewind_conflict_is_typed_and_retry_with_force_forks() {
    let scenario = two_turn_events()
        .checkpoint(checkpoint_info("cp-t2-a", Some("t-2"), Some(6)))
        .rewind_conflicts(vec!["src/main.rs".to_owned(), "src/lib.rs".to_owned()]);
    let daemon = FakeDaemon::start(Scenario::default().with_session(scenario))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);
    let boundary = MessageId::try_new("user-6").expect("boundary");
    connection
        .rewind()
        .stage(&target(&session), &boundary)
        .await
        .expect("stage");

    let error = connection
        .rewind()
        .commit_with_options(
            &target(&session),
            harness_api::RewindOptions::restoring(false),
        )
        .await
        .expect_err("conflicting commit");
    assert_eq!(error.kind, ErrorKind::Conflict);
    assert_eq!(
        error.conflicts,
        vec!["src/main.rs".to_owned(), "src/lib.rs".to_owned()],
        "the blocking files travel on the typed error"
    );
    assert!(error.message.contains("src/main.rs"));

    // Nothing forked, and the stage is kept for the retry.
    let page = connection
        .list_sessions(&SessionFilter::default())
        .await
        .expect("list");
    assert_eq!(page.sessions.len(), 1);
    let record = connection.session(&session).await.expect("session");
    assert!(record.revert.is_some(), "stage kept after conflict");

    let forked = connection
        .rewind()
        .commit_with_options(
            &target(&session),
            harness_api::RewindOptions::restoring(true),
        )
        .await
        .expect("forced commit forks");
    assert!(forked.is_some_and(|id| id.as_str() != SID));

    let frames = daemon.received_of_type(amaretto_proto::client::SESSION_CHECKPOINT_REWIND);
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].body["force"], serde_json::json!(false));
    assert_eq!(frames[1].body["force"], serde_json::json!(true));
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restoring_commit_of_checkpointless_conversation_stage_refuses_before_wire() {
    // No checkpoints scripted: staging conversation-only records
    // an empty checkpoint id. Committing that stage back as a
    // restore used to send the empty id to the daemon.
    let daemon = FakeDaemon::start(Scenario::default().with_session(two_turn_events()))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);
    let boundary = MessageId::try_new("user-6").expect("boundary");
    let staged = connection
        .rewind()
        .stage_with_options(
            &target(&session),
            &boundary,
            harness_api::RewindOptions::conversation_only(),
        )
        .await
        .expect("stage conversation-only without checkpoint");
    assert_eq!(
        staged.snapshot, None,
        "no checkpoint was available to stage"
    );

    let error = connection
        .rewind()
        .commit_with_options(
            &target(&session),
            harness_api::RewindOptions::restoring(false),
        )
        .await
        .expect_err("restoring commit of a checkpointless stage");
    assert_eq!(error.kind, ErrorKind::Conflict);
    assert!(
        error.message.contains("restage"),
        "message names the problem: {}",
        error.message
    );
    assert_eq!(
        daemon
            .received_of_type(amaretto_proto::client::SESSION_CHECKPOINT_REWIND)
            .len(),
        0,
        "no checkpoint rewind frame was sent"
    );
    // The stage is kept: committing it conversation-only still forks.
    let forked = connection
        .rewind()
        .commit(&target(&session))
        .await
        .expect("conversation-only commit still works");
    assert!(forked.is_some_and(|id| id.as_str() != SID));
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rewind_conflict_paths_are_exact_in_the_typed_payload() {
    let conflicts: Vec<String> = (0..20)
        .map(|index| format!("src/{}/{index}.rs", "a".repeat(600)))
        .collect();
    let scenario = two_turn_events()
        .checkpoint(checkpoint_info("cp-t2-a", Some("t-2"), Some(6)))
        .rewind_conflicts(conflicts.clone());
    let daemon = FakeDaemon::start(Scenario::default().with_session(scenario))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);
    let boundary = MessageId::try_new("user-6").expect("boundary");
    connection
        .rewind()
        .stage(&target(&session), &boundary)
        .await
        .expect("stage");
    let error = connection
        .rewind()
        .commit_with_options(
            &target(&session),
            harness_api::RewindOptions::restoring(false),
        )
        .await
        .expect_err("conflicting commit");
    assert_eq!(error.kind, ErrorKind::Conflict);
    assert_eq!(
        error.conflicts, conflicts,
        "the typed payload keeps every path exact for a force retry"
    );
    assert!(
        error.message.len() < conflicts.iter().map(String::len).sum::<usize>(),
        "the display message stays bounded"
    );
    assert!(
        !error.message.contains(&conflicts[0]),
        "no full long path in the display message"
    );
    assert!(
        error.message.contains(&"a".repeat(508)),
        "display keeps a bounded prefix"
    );
    assert!(error.message.contains("\u{2026}"), "truncation is marked");
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conversation_only_rewind_forks_without_restoring_files() {
    // Conflicts are armed: a restoring commit would refuse, a
    // conversation-only one never asks the daemon to restore.
    let scenario = two_turn_events()
        .checkpoint(checkpoint_info("cp-t2-a", Some("t-2"), Some(6)))
        .rewind_conflicts(vec!["src/main.rs".to_owned()]);
    let daemon = FakeDaemon::start(Scenario::default().with_session(scenario))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);
    let boundary = MessageId::try_new("user-6").expect("boundary");
    let staged = connection
        .rewind()
        .stage_with_options(
            &target(&session),
            &boundary,
            harness_api::RewindOptions::conversation_only(),
        )
        .await
        .expect("stage conversation-only");
    assert_eq!(
        staged.files_mode,
        harness_api::RewindFiles::ConversationOnly
    );
    let record = connection.session(&session).await.expect("session");
    assert_eq!(
        record.revert.expect("staged").files_mode,
        harness_api::RewindFiles::ConversationOnly
    );

    let forked = connection
        .rewind()
        .commit(&target(&session))
        .await
        .expect("conversation-only commit forks");
    assert!(forked.is_some_and(|id| id.as_str() != SID));
    assert_eq!(
        daemon
            .received_of_type(amaretto_proto::client::SESSION_CHECKPOINT_REWIND)
            .len(),
        0,
        "no restoring checkpoint frame was sent"
    );
    assert_eq!(
        daemon.received_of_type(fake_amaretto::SESSION_FORK).len(),
        1,
        "the plain fork carried the conversation"
    );
    let page = connection
        .list_sessions(&SessionFilter::default())
        .await
        .expect("list");
    assert_eq!(page.sessions.len(), 2, "source plus forked session");
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staged_rewind_survives_a_reconnect() {
    let scenario = two_turn_events().checkpoint(checkpoint_info("cp-t2-a", Some("t-2"), Some(6)));
    let daemon = FakeDaemon::start(Scenario::default().with_session(scenario))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session = key(server, SID);
    let boundary = MessageId::try_new("user-6").expect("boundary");
    connection
        .rewind()
        .stage(&target(&session), &boundary)
        .await
        .expect("stage");

    daemon.drop_client_connections();
    // Fail if the backend never notices the drop: proceeding over
    // the still-live connection would prove nothing about the
    // stage surviving a reconnect.
    let mut noticed = false;
    for _ in 0..200 {
        if connection.info().await.is_err() {
            noticed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        noticed,
        "backend never noticed the dropped connection within the wait"
    );
    // The reconnect re-reads the session: the stage is still
    // reported from the shared session cache, not lost with the
    // old transport generation.
    connection
        .history(&session, &HistoryQuery::default())
        .await
        .expect("reconnect history");
    let record = connection.session(&session).await.expect("session");
    let revert = record.revert.expect("stage survives the reconnect");
    assert_eq!(revert.message_id, boundary);
    assert_eq!(revert.snapshot.as_deref(), Some("cp-t2-a"));

    // The reconnect advanced the connection epoch once, so the
    // commit is prepared against the new epoch (as the runtime
    // re-prepares its targets after a reconnect).
    let reprepared = OperationTarget::new(
        session.clone(),
        BindingRevision::new(1),
        ConnectionEpoch::new(EPOCH + 1),
    );
    let forked = connection
        .rewind()
        .commit(&reprepared)
        .await
        .expect("commit after reconnect forks");
    assert!(forked.is_some_and(|id| id.as_str() != SID));
    assert_eq!(
        daemon
            .received_of_type(amaretto_proto::client::SESSION_CHECKPOINT_REWIND)
            .len(),
        1
    );
    daemon.shutdown().await;
}

/// The publication contract: every advertised feature names a
/// sub-backend that is actually present, so the coherence check finds
/// nothing to report.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_advertised_feature_is_backed_by_a_sub_backend() {
    let daemon = FakeDaemon::start(
        Scenario::default().with_session(SessionScenario::new(session_meta(SID))),
    )
    .await
    .expect("bind fake");
    let (_server, connection) = connect(&daemon).await;
    assert!(
        connection.supports_coherence_violations().is_empty(),
        "{:?}",
        connection.supports_coherence_violations()
    );
    // Amaretto reports a permission mode and policy, not a ruleset;
    // adding the ruleset feature must not change that report.
    assert!(connection.supports(Feature::PermissionPolicy));
    assert!(!connection.supports(Feature::PermissionRules));
    daemon.shutdown().await;
}
