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
use harness_api::Connection;
use harness_api::Connector;
use harness_api::Delivery;
use harness_api::ErrorKind;
use harness_api::EventSource;
use harness_api::HistoryQuery;
use harness_api::PromptDraft;
use harness_api::PromptFileAttachment;
use harness_api::PromptFileSource;
use harness_api::ServerChange;
use harness_api::SessionFilter;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::MessageId;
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
    assert_eq!(record.cost, 1.25);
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
    assert_eq!(roots.sessions[0].cost, 1.25);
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
    daemon.broadcast_live(PARENT, &amaretto_proto::live::LiveFrame::StreamStart);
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
        },
    );
    let event = next_event(&mut source).await;
    assert_eq!(
        event.change,
        ServerChange::LiveTextDelta {
            session: SessionId::try_new(PARENT).expect("parent sid"),
            turn: Some("t-live".to_owned()),
            block_index: 0,
            kind: harness_api::TextKind::Answer,
            delta: "Hello".to_owned(),
        }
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
    loop {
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
