//! Fidelity tests over the scriptable fake daemon: children,
//! usage, forks, blob attachments, command compaction and live
//! diff views, each through the real harness connection.

#![cfg(unix)]

use std::time::Duration;

use amaretto_proto::client::Status;
use amaretto_proto::client::ViewFrame;
use backend_amaretto::AmarettoConnector;
use fake_amaretto::assistant_message_event;
use fake_amaretto::session_meta;
use fake_amaretto::turn_ended_event;
use fake_amaretto::turn_started_event;
use fake_amaretto::user_message_event;
use fake_amaretto::FakeDaemon;
use fake_amaretto::Scenario;
use fake_amaretto::SessionScenario;
use harness_api::CompactionStatus;
use harness_api::Connection;
use harness_api::Connector;
use harness_api::Delivery;
use harness_api::EntryContent;
use harness_api::ErrorKind;
use harness_api::EventSource;
use harness_api::HistoryQuery;
use harness_api::HistoryRecord;
use harness_api::PromptDraft;
use harness_api::PromptFileAttachment;
use harness_api::PromptFileSource;
use harness_api::ServerChange;
use harness_api::SessionFilter;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::MessageId;
use identity::MessageKey;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;

const PARENT: &str = "ses_parent";
const CHILD: &str = "ses_child";
const EPOCH: u64 = 7;
/// Base64 of the 1x1 PNG fixture.
const PNG_B64: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8Xw8AAwMCAO+ip1sAAAAASUVORK5CYII=";

fn parent_status() -> Status {
    Status {
        provider: "fake".to_owned(),
        model: "test-model".to_owned(),
        permission_mode: "ask".to_owned(),
        // An estimate of the current context. It must never
        // surface as accumulated provider usage below.
        context_tokens: 999_999,
        context_limit: 1_000_000,
        cost_usd: Some(1.25),
        input_tokens_total: 111,
        output_tokens_total: 22,
        background: Default::default(),
        cache: amaretto_proto::client::CacheStats {
            read_tokens_last: 7,
            write_tokens_last: 3,
        },
        autocompact_at: 0,
        settings_provenance: Default::default(),
        agent: String::new(),
        moo: String::new(),
        wait: None,
        checkpoints: String::new(),
        tool_style: String::new(),
        steer_queued: 0,
        variant: None,
        pending_model: None,
        pending_agent: None,
        deferred_queued: 0,
        goal: None,
    }
}

fn parent_scenario() -> SessionScenario {
    SessionScenario::new(session_meta(PARENT))
        .status(parent_status())
        .event(turn_started_event(1, "t-1"))
        .event(user_message_event(2, "first"))
        .event(assistant_message_event(3, "one"))
        .event(turn_ended_event(4, "t-1", "end_turn"))
        .event(user_message_event(5, "second"))
        .event(assistant_message_event(6, "two"))
        .event(turn_ended_event(7, "t-2", "end_turn"))
}

fn scenario() -> Scenario {
    let mut child_meta = session_meta(CHILD);
    child_meta.parent_id = Some(PARENT.to_owned());
    child_meta.kind = "subagent".to_owned();
    child_meta.label = Some("worker".to_owned());
    Scenario::default()
        .with_session(parent_scenario())
        .with_session(SessionScenario::new(child_meta))
}

async fn connect(daemon: &FakeDaemon) -> (ServerId, std::sync::Arc<dyn Connection>) {
    let server = ServerId::new();
    let connection = AmarettoConnector::new(daemon.socket_path().to_path_buf())
        .connect(server, ConnectionEpoch::new(EPOCH))
        .expect("connect");
    (server, connection)
}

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

async fn next_event(source: &mut Box<dyn EventSource>) -> harness_api::ServerEvent {
    tokio::time::timeout(Duration::from_secs(5), source.next())
        .await
        .expect("event timeout")
        .expect("stream open")
        .expect("event ok")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn children_usage_and_fork() {
    let daemon = FakeDaemon::start(scenario()).await.expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let parent = key(server, PARENT);
    let parent_id = SessionId::try_new(PARENT).expect("parent id");

    // Root catalog: the subagent child is not a root.
    let roots = connection
        .list_sessions(&SessionFilter {
            limit: Some(10),
            parent: None,
            cursor: None,
        })
        .await
        .expect("roots");
    assert_eq!(roots.sessions.len(), 1);
    assert_eq!(roots.sessions[0].id, parent_id);
    assert_eq!(roots.sessions[0].parent, None);

    // session() attaches, so its record carries the daemon's
    // cumulative totals and cost, never the context estimate.
    let record = connection.session(&parent).await.expect("session");
    assert_eq!(record.cost, Some(1.25));
    assert_eq!(record.tokens.input, 111.0);
    assert_eq!(record.tokens.output, 22.0);
    assert_eq!(record.tokens.cache_read, 7.0);
    assert_eq!(record.tokens.cache_write, 3.0);

    // The list now enriches from the cached status too.
    let roots = connection
        .list_sessions(&SessionFilter {
            limit: Some(10),
            parent: None,
            cursor: None,
        })
        .await
        .expect("roots again");
    assert_eq!(roots.sessions[0].cost, Some(1.25));
    assert_eq!(roots.sessions[0].tokens.input, 111.0);

    // Children query: the child arrives with its parent named.
    let children = connection
        .list_sessions(&SessionFilter {
            limit: Some(10),
            parent: Some(parent_id.clone()),
            cursor: None,
        })
        .await
        .expect("children");
    assert_eq!(children.sessions.len(), 1);
    assert_eq!(children.sessions[0].parent.as_ref(), Some(&parent_id));

    // Fork before the second user message keeps through the
    // first turn boundary (seq 4).
    let before = MessageId::try_new("user-5").expect("message id");
    let forked = connection
        .management()
        .fork_session(&parent, Some(&before))
        .await
        .expect("fork before second");
    assert_ne!(forked.id, parent_id);
    assert!(forked.title.expect("fork title").starts_with("fork of"));
    let forks = daemon.received_of_type(fake_amaretto::SESSION_FORK);
    assert_eq!(forks.len(), 1);
    assert_eq!(forks[0].body["sid"], serde_json::json!(PARENT));
    assert_eq!(forks[0].body["at_seq"], serde_json::json!(4));

    // Fork before the first turn forks at seq 0.
    let first = MessageId::try_new("user-2").expect("message id");
    connection
        .management()
        .fork_session(&parent, Some(&first))
        .await
        .expect("fork before first");
    let forks = daemon.received_of_type(fake_amaretto::SESSION_FORK);
    assert_eq!(forks[1].body["at_seq"], serde_json::json!(0));

    // A message outside the replay is refused without any fork frame.
    let missing = MessageId::try_new("user-99").expect("message id");
    let error = connection
        .management()
        .fork_session(&parent, Some(&missing))
        .await
        .expect_err("fork of a missing message");
    assert_eq!(error.kind, ErrorKind::NotFound);
    assert_eq!(
        daemon.received_of_type(fake_amaretto::SESSION_FORK).len(),
        2
    );

    // Fork with no point takes the daemon's last boundary.
    connection
        .management()
        .fork_session(&parent, None)
        .await
        .expect("fork at last boundary");
    let forks = daemon.received_of_type(fake_amaretto::SESSION_FORK);
    assert_eq!(forks[2].body["at_seq"], serde_json::json!(null));
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attachment_uploads_then_admits_the_input() {
    let daemon = FakeDaemon::start(Scenario::default().with_session(parent_scenario()))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let parent = key(server, PARENT);

    let draft = PromptDraft {
        text: "look at this".to_owned(),
        delivery: None,
        files: vec![PromptFileAttachment {
            uri: format!("data:image/png;base64,{PNG_B64}"),
            source: Some(PromptFileSource::Inline),
            name: Some("pixel.png".to_owned()),
            description: None,
            mention: None,
        }],
        agents: Vec::new(),
        resume: None,
    };
    let admitted = connection
        .send_prompt(&target(&parent), &draft)
        .await
        .expect("prompt with attachment");
    assert_eq!(admitted.payload.files.len(), 1);
    assert_eq!(admitted.payload.files[0].name.as_deref(), Some("pixel.png"));

    let begins = daemon.received_of_type(fake_amaretto::BLOB_BEGIN);
    assert_eq!(begins.len(), 1);
    assert_eq!(begins[0].body["media_type"], serde_json::json!("image/png"));
    assert_eq!(begins[0].body["name"], serde_json::json!("pixel.png"));
    let appends = daemon.received_of_type(fake_amaretto::BLOB_APPEND);
    assert_eq!(appends.len(), 1);
    assert_eq!(appends[0].body["offset"], serde_json::json!(0));
    let commits = daemon.received_of_type(fake_amaretto::BLOB_COMMIT);
    assert_eq!(commits.len(), 1);
    let inputs = daemon.received_of_type(amaretto_proto::client::SESSION_INPUT);
    assert_eq!(inputs.len(), 1);
    let attachment = &inputs[0].body["attachments"][0];
    assert!(attachment["handle"]
        .as_str()
        .expect("handle")
        .starts_with("b-"));
    assert_eq!(attachment["media_type"], serde_json::json!("image/png"));
    assert_eq!(attachment["name"], serde_json::json!("pixel.png"));

    // A media type outside the daemon allow-list is refused
    // before any further input frame is admitted.
    let text_draft = PromptDraft {
        text: "notes".to_owned(),
        delivery: None,
        files: vec![PromptFileAttachment {
            uri: "data:text/plain;base64,aGVsbG8=".to_owned(),
            source: Some(PromptFileSource::Inline),
            name: Some("notes.txt".to_owned()),
            description: None,
            mention: None,
        }],
        agents: Vec::new(),
        resume: None,
    };
    let error = connection
        .send_prompt(&target(&parent), &text_draft)
        .await
        .expect_err("text attachment");
    assert_eq!(error.kind, ErrorKind::InvalidRequest);
    assert_eq!(
        daemon
            .received_of_type(amaretto_proto::client::SESSION_INPUT)
            .len(),
        1
    );

    // A server-side file reference is not an uploadable attachment.
    let uri_draft = PromptDraft {
        text: "notes".to_owned(),
        delivery: None,
        files: vec![PromptFileAttachment {
            uri: "file:///tmp/notes.png".to_owned(),
            source: None,
            name: Some("notes.png".to_owned()),
            description: None,
            mention: None,
        }],
        agents: Vec::new(),
        resume: None,
    };
    let error = connection
        .send_prompt(&target(&parent), &uri_draft)
        .await
        .expect_err("file reference");
    assert_eq!(error.kind, ErrorKind::Incompatible);
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compact_command_is_observed_as_a_compaction_event() {
    let daemon = FakeDaemon::start(Scenario::default().with_session(parent_scenario()))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let parent = key(server, PARENT);
    // Attach first so the fake counts this client as attached.
    let _ = connection
        .history(&parent, &HistoryQuery::default())
        .await
        .expect("attach");
    let mut source = connection.events().await.expect("events");

    let pending = connection
        .inbox()
        .pending_compactions(&parent)
        .await
        .expect("pending");
    assert!(pending.is_empty());
    let compaction = connection
        .inbox()
        .compact(&target(&parent))
        .await
        .expect("compact");
    assert_eq!(compaction.delivery, Delivery::Queue);
    assert!(compaction.id.as_str().starts_with("amaretto-compact-"));

    let commands = daemon.received_of_type(amaretto_proto::client::SESSION_COMMAND);
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0].sid.as_deref(), Some(PARENT));
    assert_eq!(commands[0].body["text"], serde_json::json!("/compact"));

    let mut saw_compaction = false;
    for _ in 0..10 {
        let event = next_event(&mut source).await;
        if matches!(event.change, ServerChange::CompactionEnded { .. }) {
            saw_compaction = true;
            break;
        }
    }
    assert!(
        saw_compaction,
        "the /compact command produced no compaction event"
    );
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compact_alias_settles_through_the_read_path() {
    let daemon = FakeDaemon::start(Scenario::default().with_session(parent_scenario()))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let parent = key(server, PARENT);
    let _ = connection
        .history(&parent, &HistoryQuery::default())
        .await
        .expect("attach");

    let compaction = connection
        .inbox()
        .compact(&target(&parent))
        .await
        .expect("compact");

    // The fake commits the compaction event with the command,
    // so by read time nothing is pending any more.
    let pending = connection
        .inbox()
        .pending_compactions(&parent)
        .await
        .expect("pending");
    assert!(pending.is_empty(), "the landed compaction is not pending");

    // The alias compact returned names no history entry of its
    // own; the read path resolves it to the compaction entry.
    let record = connection
        .message(&MessageKey::new(parent.clone(), compaction.id.clone()))
        .await
        .expect("the compact alias resolves to its compaction entry");
    match record {
        HistoryRecord::Entry(entry) => match entry.content {
            EntryContent::Compaction(content) => {
                assert_eq!(content.status, CompactionStatus::Completed);
            }
            other => panic!("expected a compaction entry, got {other:?}"),
        },
        other => panic!("expected an entry, got {other:?}"),
    }

    // Resolution consumed the tracking: the alias reads as a
    // plain unknown message now, not a second compaction.
    let again = connection
        .message(&MessageKey::new(parent, compaction.id))
        .await;
    assert!(matches!(&again, Err(error) if error.kind == ErrorKind::NotFound));
    daemon.shutdown().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_diff_view_maps_to_turn_diff_and_unscripted_diff_is_unavailable() {
    let daemon = FakeDaemon::start(Scenario::default().with_session(parent_scenario()))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let parent = key(server, PARENT);
    let _ = connection
        .history(&parent, &HistoryQuery::default())
        .await
        .expect("attach");
    let mut source = connection.events().await.expect("events");

    let view = ViewFrame {
        kind: "diff".to_owned(),
        title: "changes".to_owned(),
        body: "@@ a.rs\n-old\n+new".to_owned(),
        meta: serde_json::Value::Null,
    };
    // No turn is known to this translator yet, so the view is
    // not attributed to an invented turn; it reaches the client
    // as renderable command output instead of being dropped.
    daemon.broadcast_view(PARENT, &view);
    let event = next_event(&mut source).await;
    match event.change {
        ServerChange::CommandOutput {
            turn,
            kind,
            title,
            body,
            ..
        } => {
            assert_eq!(turn, None);
            assert_eq!(kind, harness_api::CommandOutputKind::Diff);
            assert_eq!(title, "changes");
            assert_eq!(body, "@@ a.rs\n-old\n+new");
        }
        other => panic!("expected CommandOutput, got {other:?}"),
    }

    // Once a turn started, the same kind of view names that turn.
    let _ = daemon.append_event(
        PARENT,
        amaretto_proto::events::TURN_STARTED,
        serde_json::json!({"turn_id": "t-live", "trigger": "input"}),
    );
    let _ = next_event(&mut source).await;
    daemon.broadcast_view(PARENT, &view);
    let event = next_event(&mut source).await;
    match event.change {
        ServerChange::TurnDiff { turn, diff, .. } => {
            assert_eq!(turn, "t-live");
            assert_eq!(diff, "@@ a.rs\n-old\n+new");
        }
        other => panic!("expected TurnDiff, got {other:?}"),
    }

    // Live frames broadcast by the fake daemon reach the event consumer
    // as ephemeral live changes under the running turn, in order.
    daemon.broadcast_live(
        PARENT,
        &amaretto_proto::live::LiveFrame::StreamStart { message_id: None },
    );
    let event = next_event(&mut source).await;
    assert_eq!(
        event.change,
        ServerChange::LiveStreamStarted {
            session: SessionId::try_new(PARENT).expect("parent sid"),
            turn: Some("t-live".to_owned()),
        }
    );
    daemon.broadcast_live(
        PARENT,
        &amaretto_proto::live::LiveFrame::StreamDelta {
            block_index: 0,
            block_type: "text".to_owned(),
            text: "Hello".to_owned(),
            tool_name: None,
            tool_call_id: None,
        },
    );
    let event = next_event(&mut source).await;
    // Streamed text is transcript content now: the change is Other and the
    // identified TextDelta rides in the event's content update.
    assert_eq!(event.change, ServerChange::Other);
    assert!(
        event.content.is_some(),
        "streamed text carries a content update"
    );

    // With no scripted diff the daemon answers unavailable, and
    // the inspection query surfaces that typed failure instead
    // of inventing an empty diff. Scripted diffs are covered in
    // tests/operations.rs.
    let error = connection
        .inspection()
        .diff(&parent, None, None, None)
        .await
        .expect_err("inspection diff");
    assert_eq!(error.kind, ErrorKind::ServerFailure);
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_pages_through_the_whole_log_past_the_replay_window() {
    // The replay window is 2000 events; the log here is longer. Paging must
    // deliver every message, oldest first, not stop at the window.
    const MESSAGES: i64 = 2105;
    let mut session = SessionScenario::new(session_meta(PARENT));
    for seq in 1..=MESSAGES {
        session = session.event(user_message_event(seq, &format!("m{seq}")));
    }
    let daemon = FakeDaemon::start(Scenario::default().with_session(session))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let parent = key(server, PARENT);

    let mut records = 0_usize;
    let mut query = HistoryQuery::default();
    // Bound the paging loop: a backend that returns the same cursor
    // forever must fail here with the cursor named, not hang until
    // an outer CI timeout. One message per page plus slack is a
    // generous ceiling for a log of MESSAGES entries.
    let page_ceiling = usize::try_from(MESSAGES).expect("count") + 16;
    let mut pages = 0_usize;
    loop {
        pages += 1;
        assert!(
            pages <= page_ceiling,
            "history paging exceeded {page_ceiling} pages; last cursor: {:?}",
            query.cursor
        );
        let page = connection
            .history(&parent, &query)
            .await
            .expect("history page");
        assert!(page.records.len() <= 200, "a page honours its size bound");
        records += page.records.len();
        match page.next {
            Some(next) => {
                assert!(
                    !page.records.is_empty(),
                    "a page that says more is not empty"
                );
                query.cursor = Some(next);
            }
            None => break,
        }
    }
    assert_eq!(
        usize::try_from(MESSAGES).expect("count"),
        records,
        "every message in the log is paged through"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_daemon_events_map_to_neutral_changes() {
    let daemon = FakeDaemon::start(Scenario::default().with_session(parent_scenario()))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let parent = key(server, PARENT);
    let _ = connection
        .history(&parent, &HistoryQuery::default())
        .await
        .expect("attach");
    let mut source = connection.events().await.expect("events");
    let parent_id = SessionId::try_new(PARENT).expect("parent id");

    // An MCP server dying mid-session is visible as its own change.
    daemon.append_event(
        PARENT,
        amaretto_proto::events::MCP_SERVER_STATE,
        serde_json::json!({"server": "srv", "state": "failed", "detail": "boom"}),
    );
    let event = next_event(&mut source).await;
    match event.change {
        ServerChange::McpServerChanged {
            session,
            server,
            status,
            detail,
            tool_count,
        } => {
            assert_eq!(session, parent_id);
            assert_eq!(server, "srv");
            assert_eq!(
                status,
                harness_api::McpStatus::Failed {
                    error: "boom".to_owned()
                }
            );
            assert_eq!(detail.as_deref(), Some("boom"));
            assert_eq!(tool_count, None);
        }
        other => panic!("expected McpServerChanged, got {other:?}"),
    }
    daemon.append_event(
        PARENT,
        amaretto_proto::events::MCP_SERVER_STATE,
        serde_json::json!({"server": "srv", "state": "ready", "tool_count": 3}),
    );
    let event = next_event(&mut source).await;
    assert!(
        matches!(
            event.change,
            ServerChange::McpServerChanged {
                status: harness_api::McpStatus::Connected,
                tool_count: Some(3),
                ..
            }
        ),
        "{:?}",
        event.change
    );

    daemon.append_event(
        PARENT,
        amaretto_proto::events::RESOURCE_STARTED,
        serde_json::json!({"kind": "proc", "id": "p7", "name": "shell"}),
    );
    let event = next_event(&mut source).await;
    match event.change {
        ServerChange::ResourceChanged {
            kind,
            id,
            name,
            outcome,
            ..
        } => {
            assert_eq!((kind.as_str(), id.as_str()), ("proc", "p7"));
            assert_eq!(name.as_deref(), Some("shell"));
            assert_eq!(outcome, None);
        }
        other => panic!("expected ResourceChanged, got {other:?}"),
    }
    // The unknown kind also leaves a session diagnostic, right after its change.
    let diagnostic = next_event(&mut source).await;
    assert!(
        matches!(&diagnostic.change, ServerChange::SessionDiagnostic { diagnostic, .. }
            if diagnostic.kind() == "resource-kind"),
        "{:?}",
        diagnostic.change
    );
    daemon.append_event(
        PARENT,
        amaretto_proto::events::RESOURCE_ENDED,
        serde_json::json!({"kind": "proc", "id": "p7", "outcome": "failed"}),
    );
    let event = next_event(&mut source).await;
    match event.change {
        ServerChange::ResourceChanged {
            kind,
            id,
            name,
            outcome,
            ..
        } => {
            assert_eq!((kind.as_str(), id.as_str()), ("proc", "p7"));
            assert_eq!(name, None);
            assert_eq!(outcome.as_deref(), Some("failed"));
        }
        other => panic!("expected ResourceChanged end, got {other:?}"),
    }
    let diagnostic = next_event(&mut source).await;
    assert!(
        matches!(&diagnostic.change, ServerChange::SessionDiagnostic { diagnostic, .. }
            if diagnostic.kind() == "resource-kind"),
        "{:?}",
        diagnostic.change
    );

    daemon.append_event(
        PARENT,
        amaretto_proto::events::TURN_NOTE,
        serde_json::json!({"source": "system", "ref": "note-1", "text": "hello note"}),
    );
    let event = next_event(&mut source).await;
    match event.change {
        ServerChange::TurnNote {
            session,
            source: src,
            reference,
            text,
        } => {
            assert_eq!(session, parent_id);
            assert_eq!(src, "system");
            assert_eq!(reference.as_deref(), Some("note-1"));
            assert_eq!(text, "hello note");
        }
        other => panic!("expected TurnNote, got {other:?}"),
    }

    daemon.append_event(
        PARENT,
        amaretto_proto::events::PLAN_PROPOSED,
        serde_json::json!({"plan_id": "pl-1", "text": "do the thing", "tool_call_id": "call-9"}),
    );
    let event = next_event(&mut source).await;
    match event.change {
        ServerChange::PlanProposed {
            plan_id,
            text,
            tool_call_id,
            ..
        } => {
            assert_eq!(plan_id, "pl-1");
            assert_eq!(text, "do the thing");
            assert_eq!(tool_call_id, "call-9");
        }
        other => panic!("expected PlanProposed, got {other:?}"),
    }

    daemon.append_event(
        PARENT,
        amaretto_proto::events::SYS_CORE_EXITED,
        serde_json::json!({"exit_code": 3, "during_turn": true}),
    );
    let event = next_event(&mut source).await;
    match event.change {
        ServerChange::CoreExited {
            session,
            exit_code,
            signal,
            during_turn,
        } => {
            assert_eq!(session, parent_id);
            assert_eq!(exit_code, Some(3));
            assert_eq!(signal, None);
            assert!(during_turn);
        }
        other => panic!("expected CoreExited, got {other:?}"),
    }

    daemon.append_event(
        PARENT,
        amaretto_proto::events::CHECKPOINT,
        serde_json::json!({"checkpoint_id": "ck-1", "tree": "abc", "reason": "turn-start", "turn_id": "t-1", "step": 0, "changed": true, "skipped": 0}),
    );
    let event = next_event(&mut source).await;
    match event.change {
        ServerChange::CheckpointTaken {
            checkpoint_id,
            reason,
            turn_id,
            ..
        } => {
            assert_eq!(checkpoint_id, "ck-1");
            assert_eq!(reason, "turn-start");
            assert_eq!(turn_id.as_deref(), Some("t-1"));
        }
        other => panic!("expected CheckpointTaken, got {other:?}"),
    }

    daemon.append_event(
        PARENT,
        amaretto_proto::events::UNDO,
        serde_json::json!({"from_checkpoint": "ck-0", "to_checkpoint": "ck-1", "restored": [], "conflicts": [], "forced": false, "redo": false}),
    );
    let event = next_event(&mut source).await;
    match event.change {
        ServerChange::CheckpointRestored {
            from_checkpoint,
            to_checkpoint,
            redo,
            ..
        } => {
            assert_eq!(from_checkpoint, "ck-0");
            assert_eq!(to_checkpoint, "ck-1");
            assert!(!redo);
        }
        other => panic!("expected CheckpointRestored, got {other:?}"),
    }

    daemon.append_event(
        PARENT,
        amaretto_proto::events::REWIND,
        serde_json::json!({"to_turn_id": "t-1", "fork_seq": 4, "new_sid": "ses_new", "restored_checkpoint": "ck-1"}),
    );
    let event = next_event(&mut source).await;
    match event.change {
        ServerChange::SessionRewound {
            to_turn_id,
            fork_seq,
            new_sid,
            restored_checkpoint,
            ..
        } => {
            assert_eq!(to_turn_id, "t-1");
            assert_eq!(fork_seq, 4);
            assert_eq!(new_sid.as_deref(), Some("ses_new"));
            assert_eq!(restored_checkpoint.as_deref(), Some("ck-1"));
        }
        other => panic!("expected SessionRewound, got {other:?}"),
    }
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_family_projects_to_history_entries() {
    let scenario = parent_scenario()
        .event(fake_amaretto::event(8, amaretto_proto::events::UNDO, serde_json::json!({"from_checkpoint": "ck-0", "to_checkpoint": "ck-1"})))
        .event(fake_amaretto::event(9, amaretto_proto::events::REWIND, serde_json::json!({"to_turn_id": "t-1", "fork_seq": 4, "new_sid": "ses_new"})))
        .event(fake_amaretto::event(10, amaretto_proto::events::PLAN_PROPOSED, serde_json::json!({"plan_id": "pl-1", "text": "the plan", "tool_call_id": "call-9"})))
        .event(fake_amaretto::event(11, amaretto_proto::events::SYS_CORE_EXITED, serde_json::json!({"exit_code": 3, "during_turn": false})))
        .event(fake_amaretto::event(12, amaretto_proto::events::CHECKPOINT, serde_json::json!({"checkpoint_id": "ck-9", "tree": "abc", "reason": "turn-start", "changed": true, "skipped": 0})))
        .event(fake_amaretto::event(13, amaretto_proto::events::MCP_SERVER_STATE, serde_json::json!({"server": "srv", "state": "failed", "detail": "boom"})))
        .event(fake_amaretto::event(14, amaretto_proto::events::RESOURCE_STARTED, serde_json::json!({"kind": "proc", "id": "p7", "name": "shell"})))
        .event(fake_amaretto::event(15, amaretto_proto::events::TURN_NOTE, serde_json::json!({"source": "system", "text": "a note"})));
    let daemon = FakeDaemon::start(Scenario::default().with_session(scenario))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let parent = key(server, PARENT);
    let page = connection
        .history(&parent, &HistoryQuery::default())
        .await
        .expect("history");
    let systems: Vec<String> = page
        .records
        .iter()
        .filter_map(|record| match record {
            harness_api::HistoryRecord::Entry(entry) => match &entry.content {
                harness_api::EntryContent::System { description, .. } => description.clone(),
                _ => None,
            },
            harness_api::HistoryRecord::Diagnostic(_) => None,
        })
        .collect();
    assert_eq!(
        systems,
        ["undo", "rewind", "plan-proposed", "sys.core-exited"]
    );
    daemon.shutdown().await;
}
