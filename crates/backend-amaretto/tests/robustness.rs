//! Robustness integration tests: a real backend connection over
//! the tools fake daemon, plus a raw socket for daemon error
//! taxonomy. Settlement timing lives in the transport unit tests.

#![cfg(unix)]

use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Duration;

use amaretto_proto::codec::Envelope;
use amaretto_proto::errors::ALL_ERROR_CODES;
use amaretto_proto::events::AssistantMessagePayload;
use amaretto_proto::events::IrBlock;
use amaretto_proto::events::Usage as ProtoUsage;
use amaretto_proto::events::UserMessagePayload;
use backend_amaretto::AmarettoConnector;
use fake_amaretto::assistant_message_event;
use fake_amaretto::event as fake_event;
use fake_amaretto::session_meta;
use fake_amaretto::turn_ended_event;
use fake_amaretto::turn_started_event;
use fake_amaretto::user_message_event;
use fake_amaretto::FakeDaemon;
use fake_amaretto::Scenario;
use fake_amaretto::SessionScenario;
use harness_api::Connection;
use harness_api::Connector;
use harness_api::ContentPart;
use harness_api::EntryContent;
use harness_api::ErrorKind;
use harness_api::EventSource;
use harness_api::HistoryQuery;
use harness_api::HistoryRecord;
use harness_api::PromptDraft;
use harness_api::ServerChange;
use harness_api::ToolState;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use tokio::net::UnixListener;

const SID: &str = "ses_test";

fn session_key(server: ServerId, sid: &str) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(sid).expect("valid sid"))
}

fn target(key: &SessionKey, epoch: u64) -> OperationTarget {
    OperationTarget::new(
        key.clone(),
        BindingRevision::new(1),
        ConnectionEpoch::new(epoch),
    )
}

async fn next_event(source: &mut Box<dyn EventSource>) -> harness_api::ServerEvent {
    tokio::time::timeout(Duration::from_secs(5), source.next())
        .await
        .expect("event timeout")
        .expect("stream open")
        .expect("event ok")
}

fn user_payload(text: &str) -> serde_json::Value {
    serde_json::to_value(UserMessagePayload {
        content: vec![IrBlock::Text {
            text: text.to_owned(),
        }],
        steer: false,
        from_session: None,
        hop: None,
    })
    .expect("user payload")
}

fn history_texts(page: &harness_api::HistoryPage) -> Vec<String> {
    let mut texts = Vec::new();
    for record in &page.records {
        if let HistoryRecord::Entry(entry) = record {
            match &entry.content {
                EntryContent::User { text, .. } => texts.push(text.clone()),
                EntryContent::Assistant(assistant) => {
                    for part in &assistant.parts {
                        texts.push(format!("assistant:{:?}", part));
                    }
                }
                _ => {}
            }
        }
    }
    texts
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconnect_bumps_epoch_reattaches_and_replays_missed_events() {
    let session = SessionScenario::new(session_meta(SID))
        .event(user_message_event(1, "before drop"))
        .event(turn_started_event(2, "t-1"))
        .event(assistant_message_event(3, "first answer"))
        .event(turn_ended_event(4, "t-1", "end_turn"));
    let daemon = FakeDaemon::start(Scenario::default().with_session(session))
        .await
        .expect("bind fake");
    let server = ServerId::new();
    let connection = AmarettoConnector::new(daemon.socket_path().to_path_buf())
        .connect(server, ConnectionEpoch::new(7))
        .expect("connect");
    let key = session_key(server, SID);
    let page = connection
        .history(&key, &HistoryQuery::default())
        .await
        .expect("history");
    assert!(
        history_texts(&page).iter().any(|t| t == "before drop"),
        "{:?}",
        page.records
    );

    daemon.broadcast_live(
        SID,
        &amaretto_proto::live::LiveFrame::StreamDelta {
            block_index: 0,
            block_type: "text".to_owned(),
            text: "partial".to_owned(),
            tool_name: None,
            tool_call_id: None,
        },
    );
    daemon.drop_client_connections();
    // Wait until the backend notices the drop, and fail if it
    // never does: proceeding over the still-live connection would
    // let assertions meant to prove reattach pass on the wrong path.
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
    daemon.append_event(
        SID,
        amaretto_proto::events::USER_MESSAGE,
        user_payload("while gone"),
    );

    let page = connection
        .history(&key, &HistoryQuery::default())
        .await
        .expect("reconnected history");
    assert!(
        history_texts(&page).iter().any(|t| t == "while gone"),
        "{:?}",
        page.records
    );
    // The snapshot the reconnect re-attached carries the live
    // delta broadcast before the drop: the daemon folded it
    // before dropping us, and attach serves that folded state.
    // The backend-side half of this equality (its cache equals
    // this snapshot) is pinned in the connection unit tests.
    let snapshot = daemon.live_state(SID).expect("daemon live state");
    let texts: Vec<&str> = snapshot
        .blocks
        .iter()
        .map(|block| block.text.as_str())
        .collect();
    assert_eq!(texts, vec!["partial"], "snapshot live: {snapshot:?}");

    let stale = target(&key, 7);
    let draft = PromptDraft {
        text: "still here".to_owned(),
        ..PromptDraft::default()
    };
    let rejected = connection.send_prompt(&stale, &draft).await;
    assert!(
        matches!(&rejected, Err(error) if error.kind == ErrorKind::Conflict),
        "old epoch target must conflict: {rejected:?}"
    );
    let fresh = target(&key, 8);
    connection
        .send_prompt(&fresh, &draft)
        .await
        .expect("new epoch prompt");
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn several_session_keys_over_one_socket_stay_separate() {
    let scenario = Scenario::default()
        .with_session(SessionScenario::new(session_meta("ses_one")))
        .with_session(SessionScenario::new(session_meta("ses_two")));
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let server = ServerId::new();
    let connection = AmarettoConnector::new(daemon.socket_path().to_path_buf())
        .connect(server, ConnectionEpoch::new(3))
        .expect("connect");
    let one = session_key(server, "ses_one");
    let two = session_key(server, "ses_two");
    let mut source = connection.events().await.expect("events");
    connection
        .history(&one, &HistoryQuery::default())
        .await
        .expect("history one");
    connection
        .history(&two, &HistoryQuery::default())
        .await
        .expect("history two");
    daemon.append_event(
        "ses_one",
        amaretto_proto::events::USER_MESSAGE,
        user_payload("for one"),
    );
    daemon.append_event(
        "ses_two",
        amaretto_proto::events::USER_MESSAGE,
        user_payload("for two"),
    );
    let first = next_event(&mut source).await;
    let second = next_event(&mut source).await;
    let sessions: Vec<String> = [first, second]
        .iter()
        .map(|event| {
            event
                .content
                .as_ref()
                .expect("content update")
                .session
                .as_str()
                .to_owned()
        })
        .collect();
    assert_eq!(sessions, vec!["ses_one".to_owned(), "ses_two".to_owned()]);
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_events_become_diagnostics_never_a_crash() {
    let session = SessionScenario::new(session_meta(SID))
        .event(user_message_event(1, "hi"))
        .event(fake_event(2, "future.thing", serde_json::json!({"x": 1})))
        .event(user_message_event(3, "again"));
    let daemon = FakeDaemon::start(Scenario::default().with_session(session))
        .await
        .expect("bind fake");
    let server = ServerId::new();
    let connection = AmarettoConnector::new(daemon.socket_path().to_path_buf())
        .connect(server, ConnectionEpoch::new(5))
        .expect("connect");
    let key = session_key(server, SID);
    let page = connection
        .history(&key, &HistoryQuery::default())
        .await
        .expect("history");
    let diagnostic = page.records.iter().find_map(|record| match record {
        HistoryRecord::Diagnostic(diag) => Some(diag.clone()),
        HistoryRecord::Entry(_) => None,
    });
    let diagnostic = diagnostic.expect("unknown event diagnostic");
    assert_eq!(diagnostic.kind(), "future.thing");

    let mut source = connection.events().await.expect("events");
    daemon.append_event(SID, "future.other", serde_json::json!({"y": 2}));
    let event = next_event(&mut source).await;
    assert!(
        matches!(&event.change, ServerChange::Unknown(kind) if kind == "future.other"),
        "live unknown event must surface: {:?}",
        event.change
    );
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duplicate_and_out_of_order_script_results_settle_first_wins() {
    let assistant = fake_event(
        3,
        amaretto_proto::events::ASSISTANT_MESSAGE,
        AssistantMessagePayload {
            provider: "fake".to_owned(),
            model: "test-model".to_owned(),
            message_id: None,
            content: vec![IrBlock::ToolCall {
                id: "call_1".to_owned(),
                name: "execute".to_owned(),
                input: serde_json::json!({"code": "run()"}),
                input_raw: None,
            }],
            stop_reason: "tool_use".to_owned(),
            usage: ProtoUsage::default(),
            interrupted: false,
            usage_raw: None,
            request_sha256: None,
            tail_sha256: None,
            request_blob: None,
        },
    );
    let session = SessionScenario::new(session_meta(SID))
        .event(user_message_event(1, "run it"))
        .event(turn_started_event(2, "t-1"))
        .event(assistant)
        .event(fake_amaretto::script_call_started_event(
            4, "call_1", "scr-1", "sc-a", "read_a", "a",
        ))
        .event(fake_amaretto::script_call_started_event(
            5, "call_1", "scr-1", "sc-b", "read_b", "b",
        ))
        .event(fake_amaretto::script_call_result_event(
            6, "call_1", "scr-1", "sc-b", "read_b", "b done",
        ))
        .event(fake_amaretto::script_call_result_event(
            7, "call_1", "scr-1", "sc-a", "read_a", "a done",
        ))
        .event(fake_amaretto::script_call_result_event(
            8,
            "call_1",
            "scr-1",
            "sc-a",
            "read_a",
            "a done again",
        ))
        .event(fake_amaretto::tool_result_event(
            9,
            "call_1",
            "execute",
            "both done",
        ))
        .event(turn_ended_event(10, "t-1", "end_turn"));
    let daemon = FakeDaemon::start(Scenario::default().with_session(session))
        .await
        .expect("bind fake");
    let server = ServerId::new();
    let connection = AmarettoConnector::new(daemon.socket_path().to_path_buf())
        .connect(server, ConnectionEpoch::new(9))
        .expect("connect");
    let key = session_key(server, SID);
    let page = connection
        .history(&key, &HistoryQuery::default())
        .await
        .expect("history");
    let mut tools: Vec<(String, String)> = Vec::new();
    for record in &page.records {
        if let HistoryRecord::Entry(entry) = record {
            if let EntryContent::Assistant(assistant) = &entry.content {
                for part in &assistant.parts {
                    if let ContentPart::Tool(tool) = part {
                        // The execute part carries its script calls as
                        // children; flatten one level so the settled
                        // contents below can be checked by child id.
                        let mut all: Vec<&harness_api::ToolCall> = vec![tool];
                        all.extend(tool.children.iter());
                        for tool in all {
                            let content = match &tool.state {
                                ToolState::Completed { content, .. } => content
                                    .iter()
                                    .map(|piece| match piece {
                                        harness_api::ToolContent::Text(text) => text.clone(),
                                        other => format!("{other:?}"),
                                    })
                                    .collect::<Vec<_>>()
                                    .join("|"),
                                other => format!("{other:?}"),
                            };
                            tools.push((tool.id.clone(), content));
                        }
                    }
                }
            }
        }
    }
    let a_tool = tools
        .iter()
        .find(|(id, _)| id == "call_1/scr-1/sc-a")
        .expect("sc-a tool");
    assert_eq!(
        a_tool.1, "a done",
        "first result wins over the duplicate: {tools:?}"
    );
    assert!(
        tools.iter().any(|(id, _)| id == "call_1/scr-1/sc-b"),
        "{tools:?}"
    );
    assert_eq!(
        tools.len(),
        3,
        "execute plus two nested tools, no duplicate row: {tools:?}"
    );
    daemon.shutdown().await;
}

fn expected_error_kind(code: &str) -> ErrorKind {
    match code {
        "bad_frame" => ErrorKind::Decode,
        "bad_request" => ErrorKind::InvalidRequest,
        "unknown_type" | "protocol_mismatch" | "is_directory" | "binary" => ErrorKind::Incompatible,
        "not_found" | "provider_not_found" => ErrorKind::NotFound,
        "busy" => ErrorKind::Busy,
        "outside_roots" | "conflict" => ErrorKind::Conflict,
        "too_large" => ErrorKind::Unknown,
        "timeout" => ErrorKind::Timeout,
        "cancelled" => ErrorKind::Cancelled,
        "auth_missing" | "forbidden_header" | "forbidden_destination" => ErrorKind::Forbidden,
        "io" | "http" | "core_unavailable" | "unavailable" | "internal" => ErrorKind::ServerFailure,
        _ => ErrorKind::Unknown,
    }
}

static ERROR_COUNTER: AtomicU64 = AtomicU64::new(0);

fn start_error_daemon(code: String) -> PathBuf {
    let n = ERROR_COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let socket = std::env::temp_dir().join(format!(
        "openclient-robust-errors-{}-{n}.sock",
        std::process::id()
    ));
    // Best-effort cleanup; the file may already be gone.
    drop(std::fs::remove_file(&socket));
    let listener = UnixListener::bind(&socket).expect("bind error daemon");
    tokio::spawn(async move {
        let Ok((mut stream, _)) = listener.accept().await else {
            return;
        };
        let Ok(Some(hello)) = amaretto_proto::codec::read_frame(&mut stream).await else {
            return;
        };
        let reply = Envelope::reply_ok(
            hello.id.unwrap_or(1),
            serde_json::json!({"protocol": amaretto_proto::PROTOCOL_VERSION, "daemon": "amaretto-daemon/test"}),
        );
        // The peer may already have hung up; a failed write is not an error here.
        drop(amaretto_proto::codec::write_frame(&mut stream, &reply).await);
        loop {
            let Ok(Some(frame)) = amaretto_proto::codec::read_frame(&mut stream).await else {
                break;
            };
            let error = Envelope::reply_err(frame.id.unwrap_or(0), &code, "refused for a reason");
            if amaretto_proto::codec::write_frame(&mut stream, &error)
                .await
                .is_err()
            {
                break;
            }
        }
    });
    socket
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_daemon_error_code_maps_over_the_socket() {
    let mut codes: Vec<String> = ALL_ERROR_CODES
        .iter()
        .map(|code| code.as_str().to_owned())
        .collect();
    codes.push("some_future_code".to_owned());
    for code in codes {
        let socket = start_error_daemon(code.clone());
        let connection = AmarettoConnector::new(socket.clone())
            .connect(ServerId::new(), ConnectionEpoch::new(1))
            .expect("connect");
        let error = connection
            .catalogs()
            .models("/work")
            .await
            .expect_err("daemon error");
        assert_eq!(
            error.kind,
            expected_error_kind(&code),
            "code {code}: {error:?}"
        );
        assert_eq!(error.too_large, code == "too_large", "code {code}");
        drop(connection);
        // Best-effort cleanup; the file may already be gone.
        drop(std::fs::remove_file(&socket));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_reset_and_oversized_live_do_not_break_the_connection() {
    let daemon = FakeDaemon::start(
        Scenario::default().with_session(SessionScenario::new(session_meta(SID))),
    )
    .await
    .expect("bind fake");
    let server = ServerId::new();
    let connection: Arc<dyn Connection> =
        AmarettoConnector::new(daemon.socket_path().to_path_buf())
            .connect(server, ConnectionEpoch::new(4))
            .expect("connect");
    let key = session_key(server, SID);
    connection
        .history(&key, &HistoryQuery::default())
        .await
        .expect("attach");
    daemon.broadcast_live(
        SID,
        &amaretto_proto::live::LiveFrame::StreamDelta {
            block_index: 0,
            block_type: "text".to_owned(),
            text: "attempt one".to_owned(),
            tool_name: None,
            tool_call_id: None,
        },
    );
    daemon.broadcast_live(SID, &amaretto_proto::live::LiveFrame::StreamReset);
    daemon.broadcast_live(
        SID,
        &amaretto_proto::live::LiveFrame::StreamDelta {
            block_index: 0,
            block_type: "text".to_owned(),
            text: "x".repeat(300 * 1024),
            tool_name: None,
            tool_call_id: None,
        },
    );
    // The reset replaced the folded state: the pre-reset block
    // is gone and only the oversized post-reset delta remains,
    // capped by the fold. broadcast_live folds synchronously, so
    // this needs no sleep to be deterministic. The backend
    // reader folding the same reset is pinned in the transport
    // unit tests.
    let live = daemon.live_state(SID).expect("daemon live state");
    assert_eq!(live.blocks.len(), 1, "live after reset: {live:?}");
    let text = &live.blocks[0].text;
    assert!(
        !text.contains("attempt one"),
        "reset must replace state, not append: {text:.40}..."
    );
    assert!(
        text.len() <= amaretto_proto::live::MAX_BLOCK_TEXT_BYTES + 3,
        "oversized delta capped by the fold, was {} bytes",
        text.len()
    );
    assert!(
        text.starts_with('\u{2026}') && text[3..].chars().all(|c| c == 'x'),
        "only the post-reset oversized tail remains"
    );
    let page = connection
        .history(&key, &HistoryQuery::default())
        .await
        .expect("history after live pressure");
    assert!(page.records.is_empty());
    daemon.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn connect_does_not_starve_a_current_thread_runtime() {
    // Regression: the hello exchange used to run as blocking std
    // socket I/O inside connect. Called inline from an async actor
    // on a current-thread runtime with an in-process daemon, the
    // blocking read starved the only thread that could answer the
    // hello, and the connection never became ready. Connect now
    // dials and spawns the async exchange; first use awaits it.
    let daemon = FakeDaemon::start(Scenario::default().with_session(
        SessionScenario::new(session_meta(SID)).event(user_message_event(1, "hello")),
    ))
    .await
    .expect("bind fake");
    let server = ServerId::new();
    let connection = AmarettoConnector::new(daemon.socket_path().to_path_buf())
        .connect(server, ConnectionEpoch::new(1))
        .expect("connect returns without completing the hello inline");
    let info = tokio::time::timeout(Duration::from_secs(10), connection.info())
        .await
        .expect("info settles")
        .expect("info reports the daemon");
    assert_eq!(
        info.version,
        format!("amaretto-daemon/{}", amaretto_proto::VERSION)
    );
    let key = session_key(server, SID);
    let page = tokio::time::timeout(
        Duration::from_secs(10),
        connection.history(&key, &HistoryQuery::default()),
    )
    .await
    .expect("history settles")
    .expect("history after async hello");
    assert!(
        history_texts(&page).iter().any(|t| t == "hello"),
        "{:?}",
        page.records
    );
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_hello_settles_first_call_and_second_call_retries() {
    // A refused hello surfaces on the first async call with its
    // stored incompatible error, and forgets the failure: the next
    // live call redials instead of re-reading the stored error
    // forever, and info() agrees once the redial lands.
    let n = ERROR_COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let socket = std::env::temp_dir().join(format!(
        "openclient-robust-hello-{}-{n}.sock",
        std::process::id()
    ));
    // Best-effort cleanup; the file may already be gone.
    drop(std::fs::remove_file(&socket));
    let listener = UnixListener::bind(&socket).expect("bind refusing listener");
    tokio::spawn(async move {
        let Ok((mut stream, _)) = listener.accept().await else {
            return;
        };
        let Ok(Some(hello)) = amaretto_proto::codec::read_frame(&mut stream).await else {
            return;
        };
        let refused = Envelope::reply_err(hello.id.unwrap_or(1), "refused", "no hello for you");
        // The peer may already have hung up; a failed write is not an error here.
        drop(amaretto_proto::codec::write_frame(&mut stream, &refused).await);
    });
    let server = ServerId::new();
    let connection = AmarettoConnector::new(socket.clone())
        .connect(server, ConnectionEpoch::new(1))
        .expect("connect dials; the hello runs async");
    let first = connection.info().await.expect_err("refused hello fails");
    assert_eq!(
        first.kind,
        ErrorKind::Incompatible,
        "first error: {first:?}"
    );
    assert!(
        first.message.contains(&socket.display().to_string()),
        "first error must name the dialled socket: {first:?}"
    );

    let daemon = FakeDaemon::bind(
        &socket,
        Scenario::default().with_session(
            SessionScenario::new(session_meta(SID)).event(user_message_event(1, "hello again")),
        ),
    )
    .await
    .expect("bind good daemon on the same socket");
    let key = session_key(server, SID);
    let page = connection
        .history(&key, &HistoryQuery::default())
        .await
        .expect("second call redials and handshakes cleanly");
    assert!(
        history_texts(&page).iter().any(|t| t == "hello again"),
        "{:?}",
        page.records
    );
    let info = connection.info().await.expect("info after redial");
    assert!(
        info.version.starts_with("amaretto-daemon/"),
        "info version: {}",
        info.version
    );
    daemon.shutdown().await;
    // Best-effort cleanup; the file may already be gone.
    drop(std::fs::remove_file(&socket));
}
