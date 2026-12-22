//! Fake-daemon integration tests: a tokio UnixListener speaking the
//! canonical proto codec, answering hello, attach, list, create,
//! status and session requests with typed proto bodies.

#![cfg(unix)]

use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use amaretto_proto::client::CommandInfo as ProtoCommand;
use amaretto_proto::client::CorePresence;
use amaretto_proto::client::DaemonStatusRes;
use amaretto_proto::client::EmptyBody;
use amaretto_proto::client::HelloRes;
use amaretto_proto::client::HistoryDirection;
use amaretto_proto::client::ModelStatus;
use amaretto_proto::client::Prompt;
use amaretto_proto::client::PromptKind;
use amaretto_proto::client::PromptNotif;
use amaretto_proto::client::ProviderStatus;
use amaretto_proto::client::SessionAttachRes;
use amaretto_proto::client::SessionCreateRes;
use amaretto_proto::client::SessionDeleteRes;
use amaretto_proto::client::SessionHistoryReq;
use amaretto_proto::client::SessionHistoryRes;
use amaretto_proto::client::SessionInputReq;
use amaretto_proto::client::SessionListRes;
use amaretto_proto::client::SessionMeta;
use amaretto_proto::client::SessionRespondReq;
use amaretto_proto::client::SessionRespondRes;
use amaretto_proto::client::SessionState;
use amaretto_proto::client::SessionSteerRes;
use amaretto_proto::client::SteerDeliveredAs;
use amaretto_proto::client::TurnState;
use amaretto_proto::codec::Envelope;
use amaretto_proto::events::AssistantMessagePayload;
use amaretto_proto::events::Event;
use amaretto_proto::events::IrBlock;
use amaretto_proto::events::PromptChoice;
use amaretto_proto::events::ScriptCallResultPayload;
use amaretto_proto::events::ScriptCallStartedPayload;
use amaretto_proto::events::ToolResultContent;
use amaretto_proto::events::ToolResultPayload;
use amaretto_proto::events::ToolResultUi;
use amaretto_proto::events::ToolStartedUi;
use amaretto_proto::events::TurnEndedPayload;
use amaretto_proto::events::TurnNotePayload;
use amaretto_proto::events::Usage as ProtoUsage;
use amaretto_proto::events::UserMessagePayload;
use amaretto_proto::live::LiveState;
use backend_amaretto::AmarettoConnector;
use harness_api::AnswerValue;
use harness_api::BackendError;
use harness_api::Connection;
use harness_api::Connector;
use harness_api::ContentPart;
use harness_api::Delivery;
use harness_api::EntryContent;
use harness_api::ErrorKind;
use harness_api::EventSource;
use harness_api::Feature;
use harness_api::HistoryQuery;
use harness_api::InboxUser;
use harness_api::PermissionReply;
use harness_api::PromptDraft;
use harness_api::ServerChange;
use harness_api::SessionFilter;
use harness_api::ToolState;
use harness_api::TurnOutcome;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::FormId;
use identity::MessageKey;
use identity::OperationTarget;
use identity::PermissionId;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use tokio::net::UnixListener;

const SID: &str = "ses_test";
const EPOCH: u64 = 7;

/// One scripted daemon step: frames to send, then optionally close.
struct Step {
    frames: Vec<Envelope>,
    close: bool,
}

impl Step {
    fn send(frames: Vec<Envelope>) -> Self {
        Self {
            frames,
            close: false,
        }
    }

    fn close() -> Self {
        Self {
            frames: Vec::new(),
            close: true,
        }
    }
}

/// A one-connection fake daemon.
struct FakeDaemon {
    socket: PathBuf,
    requests: Arc<Mutex<Vec<Envelope>>>,
}

fn reply(frame: &Envelope, result: impl serde::Serialize) -> Envelope {
    Envelope::reply_ok(
        frame.id.expect("request id"),
        serde_json::to_value(result).expect("result serialises"),
    )
}

fn notify(t: &str, sid: Option<&str>, body: impl serde::Serialize) -> Envelope {
    Envelope::notify(
        t,
        sid.map(str::to_owned),
        serde_json::to_value(body).expect("body serialises"),
    )
}

impl FakeDaemon {
    fn start<F>(handler: F) -> Self
    where
        F: FnMut(&Envelope) -> Step + Send + 'static,
    {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let socket = std::env::temp_dir().join(format!(
            "openclient-amaretto-fake-{}-{n}.sock",
            std::process::id()
        ));
        // Best-effort cleanup; the file may already be gone.
        drop(std::fs::remove_file(&socket));
        let listener = UnixListener::bind(&socket).expect("bind fake daemon");
        let requests: Arc<Mutex<Vec<Envelope>>> = Arc::new(Mutex::new(Vec::new()));
        // One handler behind a mutex, one task per accepted
        // connection: a test can reconnect through the same
        // connector and drive a second connection against the
        // same script, which is how a supervisor reconnect looks
        // from the daemon's side.
        let handler = Arc::new(Mutex::new(handler));
        let logged = Arc::clone(&requests);
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let handler = Arc::clone(&handler);
                let logged = Arc::clone(&logged);
                tokio::spawn(async move {
                    let Ok(Some(hello)) = amaretto_proto::codec::read_frame(&mut stream).await
                    else {
                        return;
                    };
                    assert_eq!(hello.t, amaretto_proto::client::HELLO);
                    // The peer may already have hung up; a failed write is not an error here.
                    drop(
                        amaretto_proto::codec::write_frame(
                            &mut stream,
                            &reply(
                                &hello,
                                HelloRes {
                                    protocol: amaretto_proto::PROTOCOL_VERSION,
                                    daemon: "amaretto-daemon/test".to_owned(),
                                },
                            ),
                        )
                        .await,
                    );
                    loop {
                        let Ok(Some(frame)) = amaretto_proto::codec::read_frame(&mut stream).await
                        else {
                            break;
                        };
                        logged.lock().expect("log lock").push(frame.clone());
                        let step = handler.lock().expect("handler lock")(&frame);
                        for outgoing in step.frames {
                            if amaretto_proto::codec::write_frame(&mut stream, &outgoing)
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                        if step.close {
                            break;
                        }
                    }
                });
            }
        });
        Self { socket, requests }
    }

    fn received(&self) -> Vec<Envelope> {
        self.requests.lock().expect("log lock").clone()
    }

    fn connect(&self) -> (ServerId, Arc<dyn Connection>) {
        let server = ServerId::new();
        let connection = AmarettoConnector::new(self.socket.clone())
            .connect(server, ConnectionEpoch::new(EPOCH))
            .expect("connect");
        (server, connection)
    }
}

impl Drop for FakeDaemon {
    fn drop(&mut self) {
        // Best-effort cleanup; the file may already be gone.
        drop(std::fs::remove_file(&self.socket));
    }
}

fn meta(id: &str) -> SessionMeta {
    SessionMeta {
        id: id.to_owned(),
        cwd: "/work/repo".to_owned(),
        title: Some("Test session".to_owned()),
        created_at: "2026-01-01T00:00:00.000Z".to_owned(),
        updated_at: "2026-01-01T00:01:00.000Z".to_owned(),
        model: "opencode-go/test-model-a".to_owned(),
        profile: "default".to_owned(),
        last_seq: 9,
        parent_id: None,
        kind: "main".to_owned(),
        label: None,
        forked_from: None,
        agent: None,
        worktree: None,
        wait: None,
        archived_at: None,
    }
}

fn attach_res(
    events: Vec<Event>,
    prompt: Option<Prompt>,
    turn: TurnState,
    commands: Vec<ProtoCommand>,
) -> SessionAttachRes {
    SessionAttachRes {
        session: meta(SID),
        events,
        live: LiveState::default(),
        prompt,
        state: SessionState {
            core: CorePresence::Ready,
            turn,
            compacting: false,
        },
        status: None,
        commands,
    }
}

fn event(seq: i64, kind: &str, payload: impl serde::Serialize) -> Event {
    Event {
        seq,
        ts: "2026-01-01T00:00:00.000Z".to_owned(),
        kind: kind.to_owned(),
        payload: serde_json::to_value(payload).expect("payload serialises"),
    }
}

fn user_event(seq: i64, text: &str) -> Event {
    event(
        seq,
        amaretto_proto::events::USER_MESSAGE,
        UserMessagePayload {
            content: vec![IrBlock::Text {
                text: text.to_owned(),
            }],
            steer: false,
            from_session: None,
            hop: None,
        },
    )
}

fn turn_note_event(seq: i64, source: &str, text: &str) -> Event {
    event(
        seq,
        amaretto_proto::events::TURN_NOTE,
        TurnNotePayload {
            source: source.to_owned(),
            reference: None,
            text: text.to_owned(),
            agent: None,
            sid: None,
            outcome: None,
        },
    )
}

/// Serves a history page with the daemon's cursor rules: `Older` reads
/// below the cursor newest-first, `Newer` above it, and the page comes back
/// ascending with `has_more` when more lies beyond it.
fn history_reply(frame: &Envelope, events: &[Event]) -> Envelope {
    let req: SessionHistoryReq = serde_json::from_value(frame.body.clone()).expect("history body");
    let limit = usize::try_from(req.limit).unwrap_or(usize::MAX);
    let mut matching: Vec<Event> = match req.direction {
        HistoryDirection::Older => events
            .iter()
            .rev()
            .filter(|e| req.cursor.is_none_or(|c| e.seq < c))
            .take(limit.saturating_add(1))
            .cloned()
            .collect(),
        HistoryDirection::Newer => events
            .iter()
            .filter(|e| req.cursor.is_none_or(|c| e.seq > c))
            .take(limit.saturating_add(1))
            .cloned()
            .collect(),
    };
    let has_more = matching.len() > limit;
    matching.truncate(limit);
    if req.direction == HistoryDirection::Older {
        matching.reverse();
    }
    reply(
        frame,
        SessionHistoryRes {
            events: matching,
            has_more,
        },
    )
}

fn turn_note_events() -> Vec<Event> {
    vec![
        turn_note_event(
            1,
            "agent",
            "<agent-instructions>be nice</agent-instructions>",
        ),
        turn_note_event(2, "permissions", "Permission mode changed to ask."),
        turn_note_event(
            3,
            "context",
            "<context-file path=\"/a\">rules</context-file>",
        ),
        turn_note_event(
            4,
            "subagent",
            "Background agent scout (child-1) finished (done). \
             Read its answer with agent_result id child-1.",
        ),
        user_event(5, "hi"),
    ]
}

fn history_events() -> Vec<Event> {
    vec![
        user_event(1, "run it"),
        event(
            2,
            amaretto_proto::events::TURN_STARTED,
            amaretto_proto::events::TurnStartedPayload {
                turn_id: "t-1".to_owned(),
                trigger: "input".to_owned(),
                wait_id: None,
            },
        ),
        event(
            3,
            amaretto_proto::events::ASSISTANT_MESSAGE,
            AssistantMessagePayload {
                provider: "opencode-go".to_owned(),
                model: "test-model-a".to_owned(),
                message_id: Some("msg_1".to_owned()),
                content: vec![IrBlock::ToolCall {
                    id: "call_1".to_owned(),
                    name: "execute".to_owned(),
                    input: serde_json::json!({"code": "tools.read_file({path: 'a.rs'})"}),
                    input_raw: None,
                }],
                stop_reason: "tool_use".to_owned(),
                usage: ProtoUsage {
                    input_tokens: 10,
                    output_tokens: 5,
                    cache_read_input_tokens: 0,
                    cache_creation_input_tokens: 0,
                },
                interrupted: false,
                usage_raw: None,
                request_sha256: None,
                tail_sha256: None,
                request_blob: None,
            },
        ),
        event(
            4,
            amaretto_proto::events::SCRIPT_CALL_STARTED,
            ScriptCallStartedPayload {
                parent_call_id: "call_1".to_owned(),
                script_id: "s-1".to_owned(),
                call_id: "sc-1".to_owned(),
                name: "read_file".to_owned(),
                ui: ToolStartedUi {
                    subject: None,
                    description: None,
                    title: "Read".to_owned(),
                    summary: "src/main.rs".to_owned(),
                },
            },
        ),
        event(
            5,
            amaretto_proto::events::SCRIPT_CALL_STARTED,
            ScriptCallStartedPayload {
                parent_call_id: "call_1".to_owned(),
                script_id: "s-1".to_owned(),
                call_id: "sc-2".to_owned(),
                name: "edit_file".to_owned(),
                ui: ToolStartedUi {
                    subject: None,
                    description: None,
                    title: "Edit".to_owned(),
                    summary: "src/lib.rs".to_owned(),
                },
            },
        ),
        event(
            6,
            amaretto_proto::events::SCRIPT_CALL_RESULT,
            ScriptCallResultPayload {
                parent_call_id: "call_1".to_owned(),
                script_id: "s-1".to_owned(),
                call_id: "sc-1".to_owned(),
                name: "read_file".to_owned(),
                is_error: false,
                content: "file body".to_owned(),
                synthetic: false,
                duration_ms: 3,
                ui: ToolResultUi {
                    summary: "1 lines".to_owned(),
                    body_kind: "none".to_owned(),
                    body: String::new(),
                    diff: Vec::new(),
                    child_session: None,
                    background: false,
                },
            },
        ),
        event(
            7,
            amaretto_proto::events::SCRIPT_CALL_RESULT,
            ScriptCallResultPayload {
                parent_call_id: "call_1".to_owned(),
                script_id: "s-1".to_owned(),
                call_id: "sc-2".to_owned(),
                name: "edit_file".to_owned(),
                is_error: false,
                content: "edited".to_owned(),
                synthetic: false,
                duration_ms: 4,
                ui: ToolResultUi {
                    summary: "edited src/lib.rs (+1 -1)".to_owned(),
                    body_kind: "diff".to_owned(),
                    body: "@@ src/lib.rs\n- old line\n+ new line\n".to_owned(),
                    diff: Vec::new(),
                    child_session: None,
                    background: false,
                },
            },
        ),
        event(
            8,
            amaretto_proto::events::TOOL_RESULT,
            ToolResultPayload {
                tool_call_id: "call_1".to_owned(),
                name: "execute".to_owned(),
                content: ToolResultContent::Text("script done".to_owned()),
                is_error: false,
                blob: None,
                synthetic: false,
                duration_ms: 42,
                ui: ToolResultUi {
                    summary: "1 calls, ok".to_owned(),
                    body_kind: "code".to_owned(),
                    body: String::new(),
                    diff: Vec::new(),
                    child_session: None,
                    background: false,
                },
            },
        ),
        event(
            9,
            amaretto_proto::events::TURN_ENDED,
            TurnEndedPayload {
                turn_id: "t-1".to_owned(),
                reason: "end_turn".to_owned(),
                detail: None,
                wait: None,
            },
        ),
    ]
}

fn approval_prompt() -> Prompt {
    Prompt {
        prompt_id: "p-0123456789abcdef".to_owned(),
        tool_call_id: "call_1".to_owned(),
        title: "Run shell command?".to_owned(),
        detail: "cargo test".to_owned(),
        choices: vec![
            PromptChoice {
                id: "approve_once".to_owned(),
                key: "y".to_owned(),
                label: "Allow once".to_owned(),
            },
            PromptChoice {
                id: "deny".to_owned(),
                key: "n".to_owned(),
                label: "Deny".to_owned(),
            },
        ],
        kind: PromptKind::Approval,
        allow_text: false,
        text_placeholder: None,
        timeout_s: None,
        via_child: None,
        questions: Vec::new(),
    }
}

fn question_prompt() -> Prompt {
    Prompt {
        prompt_id: "p-fedcba9876543210".to_owned(),
        tool_call_id: "call_2".to_owned(),
        title: "Which one?".to_owned(),
        detail: String::new(),
        choices: vec![PromptChoice {
            id: "c1".to_owned(),
            key: "1".to_owned(),
            label: "Yes".to_owned(),
        }],
        kind: PromptKind::Question,
        allow_text: true,
        text_placeholder: Some("type an answer".to_owned()),
        timeout_s: None,
        via_child: None,
        questions: Vec::new(),
    }
}

fn session_key(server: ServerId) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(SID).expect("valid sid"))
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
async fn hello_catalog_sessions_and_commands() {
    let daemon = FakeDaemon::start(|frame| match frame.t.as_str() {
        amaretto_proto::client::DAEMON_STATUS => Step::send(vec![reply(
            frame,
            DaemonStatusRes {
                pid: 1,
                version: "test".to_owned(),
                uptime_s: 3,
                clients: 1,
                active_cores: 0,
                config_error: None,
                providers: vec![ProviderStatus {
                    name: "opencode-go".to_owned(),
                    auth_configured: true,
                }],
                uploads_in_flight: 0,
                session_procs_running: 0,
                children_running: 0,
                models: vec![
                    ModelStatus {
                        model_ref: "opencode-go/test-model-a".to_owned(),
                        autocompact_at_tokens: Some(400_000),
                        prompt_caching: true,
                        vision: true,
                        pdf: false,
                        variants: vec!["cheap".to_owned(), "deep".to_owned()],
                    },
                    ModelStatus {
                        model_ref: "local/plain".to_owned(),
                        autocompact_at_tokens: None,
                        prompt_caching: false,
                        vision: false,
                        pdf: false,
                        variants: Vec::new(),
                    },
                ],
            },
        )]),
        amaretto_proto::client::SESSION_LIST => Step::send(vec![reply(
            frame,
            SessionListRes {
                sessions: vec![meta(SID)],
            },
        )]),
        amaretto_proto::client::SESSION_CREATE => {
            Step::send(vec![reply(frame, SessionCreateRes { session: meta(SID) })])
        }
        amaretto_proto::client::SESSION_HISTORY => {
            Step::send(vec![history_reply(frame, &[user_event(1, "hi")])])
        }
        amaretto_proto::client::SESSION_ATTACH => Step::send(vec![reply(
            frame,
            attach_res(
                vec![user_event(1, "hi")],
                None,
                TurnState::Idle,
                vec![ProtoCommand {
                    name: "compact".to_owned(),
                    args: String::new(),
                    description: "Compact context".to_owned(),
                    hidden: false,
                }],
            ),
        )]),
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let (server, connection) = daemon.connect();
    assert_eq!(
        connection.info().await.expect("info").version,
        "amaretto-daemon/test"
    );
    assert!(connection.supports(Feature::Models));
    assert!(connection.supports(Feature::Commands));
    assert!(connection.supports(Feature::Interactions));
    assert!(connection.supports(Feature::Agents));
    assert!(connection.supports(Feature::AgentSelection));
    assert!(connection.supports(Feature::Mcp));
    assert!(connection.supports(Feature::Inbox));
    assert!(connection.supports(Feature::Goals));
    assert!(connection.supports(Feature::FileSearch));
    assert!(!connection.supports(Feature::UsageLimits));
    assert!(connection.supports(Feature::ModelSelection));
    assert!(connection.supports(Feature::Fork));
    assert!(connection.supports(Feature::Compaction));

    let models = connection
        .catalogs()
        .models("/work/repo")
        .await
        .expect("models");
    assert_eq!(models.len(), 2);
    assert_eq!(models[0].provider_id, "opencode-go");
    assert_eq!(models[0].id, "test-model-a");
    assert!(models[0].enabled);
    assert_eq!(
        models[0]
            .variants
            .iter()
            .map(|variant| variant.id.as_str())
            .collect::<Vec<_>>(),
        ["cheap", "deep"]
    );
    assert_eq!(models[1].provider_id, "local");
    assert!(models[1].variants.is_empty(), "a plain model stays plain");

    // Commands are only known once the daemon pushes them (attach).
    let early = connection.catalogs().commands("/work/repo").await;
    assert!(matches!(early, Err(error) if error.kind == ErrorKind::Incompatible));

    let key = session_key(server);
    let listed = connection
        .list_sessions(&SessionFilter::default())
        .await
        .expect("list");
    assert_eq!(listed.sessions.len(), 1);
    assert_eq!(listed.sessions[0].id.as_str(), SID);
    assert_eq!(listed.sessions[0].directory, "/work/repo");
    assert_eq!(listed.sessions[0].title.as_deref(), Some("Test session"));

    let record = connection.session(&key).await.expect("session");
    assert_eq!(record.id.as_str(), SID);
    assert_eq!(record.model.expect("model").id, "test-model-a");

    let new = harness_api::NewSession {
        directory: identity::LocationKey::try_new("/work/repo").expect("location"),
        policy: None,
        model: None,
        agent: None,
        title: None,
    };
    let created = connection.create_session(&new).await.expect("create");
    assert_eq!(created.id.as_str(), SID);
    let refused = connection
        .create_session(&harness_api::NewSession {
            policy: Some(harness_api::PermissionPolicy::new(
                harness_api::ApprovalPolicy::OnRequest,
                harness_api::SandboxPolicy::ReadOnly,
            )),
            ..new.clone()
        })
        .await
        .expect_err("a requested policy is refused, not dropped");
    assert_eq!(refused.kind, ErrorKind::Incompatible);
    assert!(
        refused.message.contains("permission policy"),
        "{}",
        refused.message
    );

    let history = connection
        .history(&key, &HistoryQuery::default())
        .await
        .expect("history");
    assert_eq!(history.records.len(), 1);

    let commands = connection
        .catalogs()
        .commands("/work/repo")
        .await
        .expect("commands after attach");
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0].name, "compact");
    assert_eq!(commands[0].description.as_deref(), Some("Compact context"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_nests_scripts_and_prompts_flow() {
    let daemon = FakeDaemon::start(|frame| match frame.t.as_str() {
        amaretto_proto::client::SESSION_HISTORY => {
            Step::send(vec![history_reply(frame, &history_events())])
        }
        amaretto_proto::client::SESSION_ATTACH => Step::send(vec![reply(
            frame,
            attach_res(history_events(), None, TurnState::Running, Vec::new()),
        )]),
        amaretto_proto::client::SESSION_INPUT => Step::send(vec![reply(frame, EmptyBody {})]),
        amaretto_proto::client::SESSION_STEER => Step::send(vec![reply(
            frame,
            SessionSteerRes {
                delivered_as: SteerDeliveredAs::Input,
            },
        )]),
        amaretto_proto::client::SESSION_INTERRUPT => Step::send(vec![reply(frame, EmptyBody {})]),
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let (server, connection) = daemon.connect();
    let key = session_key(server);
    let page = connection
        .history(&key, &HistoryQuery::default())
        .await
        .expect("history");
    let mut saw_user = false;
    let mut saw_idle = false;
    let mut tool_names: Vec<String> = Vec::new();
    let mut nested: Vec<(String, String, String, harness_api::DataValue, String)> = Vec::new();
    for record in &page.records {
        if let harness_api::HistoryRecord::Entry(entry) = record {
            match &entry.content {
                EntryContent::User { text, .. } => {
                    assert_eq!(text, "run it");
                    saw_user = true;
                }
                EntryContent::Idle { outcome, .. } => {
                    assert_eq!(*outcome, TurnOutcome::Succeeded);
                    saw_idle = true;
                }
                EntryContent::Assistant(assistant) => {
                    assert_eq!(assistant.usage.expect("usage").input, 10.0);
                    for part in &assistant.parts {
                        if let ContentPart::Tool(tool) = part {
                            tool_names.push(tool.name.clone());
                            // Script calls nest under the execute call:
                            // the execute part is the only top-level tool.
                            for child in &tool.children {
                                let (status, input, body) = match &child.state {
                                    ToolState::Completed { input, content, .. } => {
                                        let body = match content.first() {
                                            Some(harness_api::ToolContent::Text(text)) => {
                                                text.clone()
                                            }
                                            _ => String::new(),
                                        };
                                        ("completed", input.clone(), body)
                                    }
                                    ToolState::Error { input, content, .. } => {
                                        let body = match content.first() {
                                            Some(harness_api::ToolContent::Text(text)) => {
                                                text.clone()
                                            }
                                            _ => String::new(),
                                        };
                                        ("error", input.clone(), body)
                                    }
                                    _ => ("other", harness_api::DataValue::Null, String::new()),
                                };
                                nested.push((
                                    child.id.clone(),
                                    child.name.clone(),
                                    status.to_owned(),
                                    input,
                                    body,
                                ));
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }
    assert!(saw_user && saw_idle);
    assert_eq!(tool_names, vec!["execute"]);
    assert_eq!(nested.len(), 2, "two children nested under execute");
    assert_eq!(nested[0].0, "call_1/s-1/sc-1");
    assert_eq!(nested[0].1, "read");
    assert_eq!(nested[0].2, "completed");
    assert_eq!(
        nested[0].3,
        harness_api::DataValue::Object(
            [(
                "path".to_owned(),
                harness_api::DataValue::Text("src/main.rs".to_owned())
            )]
            .into_iter()
            .collect()
        )
    );
    assert_eq!(nested[0].4, "file body");
    assert_eq!(nested[1].0, "call_1/s-1/sc-2");
    assert_eq!(nested[1].1, "edit");
    assert_eq!(nested[1].2, "completed");
    assert_eq!(
        nested[1].3,
        harness_api::DataValue::Object(
            [(
                "path".to_owned(),
                harness_api::DataValue::Text("src/lib.rs".to_owned())
            ),]
            .into_iter()
            .collect()
        ),
        "edit child input is the summary path only; the diff is typed changes"
    );

    // One message by its provider id.
    let message = MessageKey::new(
        key.clone(),
        identity::MessageId::try_new("msg_1").expect("message id"),
    );
    let one = connection.message(&message).await.expect("one message");
    assert!(matches!(one, harness_api::HistoryRecord::Entry(_)));

    // Paging: first page holds the user record, cursor walks on.
    let first = connection
        .history(
            &key,
            &HistoryQuery {
                limit: Some(1),
                order: None,
                cursor: None,
            },
        )
        .await
        .expect("first page");
    assert_eq!(first.records.len(), 1);
    let cursor = first.next.expect("cursor");
    let second = connection
        .history(
            &key,
            &HistoryQuery {
                limit: Some(1),
                order: None,
                cursor: Some(cursor),
            },
        )
        .await
        .expect("second page");
    assert_eq!(second.records.len(), 1);

    let draft = PromptDraft {
        text: "hello there".to_owned(),
        ..PromptDraft::default()
    };
    let queued: InboxUser = connection
        .send_prompt(&target(&key), &draft)
        .await
        .expect("queue prompt");
    assert_eq!(queued.delivery, Delivery::Queue);
    assert_eq!(queued.payload.text, "hello there");
    assert!(queued.id.as_str().starts_with("amaretto-input-"));

    let steer_draft = PromptDraft {
        text: "steer this".to_owned(),
        delivery: Some(Delivery::Steer),
        ..PromptDraft::default()
    };
    let steered = connection
        .send_prompt(&target(&key), &steer_draft)
        .await
        .expect("steer prompt");
    // The daemon degraded the steer to ordinary input; say so.
    assert_eq!(steered.delivery, Delivery::Queue);

    assert!(connection.interrupt(&key).await.expect("interrupt"));

    let sent: Vec<String> = daemon
        .received()
        .iter()
        .map(|frame| frame.t.clone())
        .collect();
    assert!(sent.contains(&amaretto_proto::client::SESSION_INPUT.to_owned()));
    assert!(sent.contains(&amaretto_proto::client::SESSION_STEER.to_owned()));
    assert!(sent.contains(&amaretto_proto::client::SESSION_INTERRUPT.to_owned()));
    let input = daemon
        .received()
        .into_iter()
        .find(|frame| frame.t == amaretto_proto::client::SESSION_INPUT)
        .expect("input frame");
    let body: SessionInputReq = serde_json::from_value(input.body).expect("input body");
    assert_eq!(body.text, "hello there");
    assert_eq!(input.sid.as_deref(), Some(SID));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn completion_notes_become_synthetic_and_other_notes_stay_out() {
    let daemon = FakeDaemon::start(|frame| match frame.t.as_str() {
        amaretto_proto::client::SESSION_HISTORY => {
            Step::send(vec![history_reply(frame, &turn_note_events())])
        }
        amaretto_proto::client::SESSION_ATTACH => Step::send(vec![reply(
            frame,
            attach_res(turn_note_events(), None, TurnState::Idle, Vec::new()),
        )]),
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let (server, connection) = daemon.connect();
    let key = session_key(server);
    let page = connection
        .history(&key, &HistoryQuery::default())
        .await
        .expect("history");
    // The subagent completion note is harness input retained as a
    // synthetic entry, verbatim; the other turn notes (instructions,
    // permission and context changes) stay out of the transcript,
    // and the user message remains ordinary user text.
    assert_eq!(page.records.len(), 2);
    let harness_api::HistoryRecord::Entry(entry) = &page.records[0] else {
        panic!("expected entry, got {:?}", page.records[0]);
    };
    assert!(matches!(
        &entry.content,
        EntryContent::Synthetic { text, description, .. }
            if text == "Background agent scout (child-1) finished (done). \
                          Read its answer with agent_result id child-1."
            && description.as_deref() == Some("background result")
    ));
    let harness_api::HistoryRecord::Entry(entry) = &page.records[1] else {
        panic!("expected entry, got {:?}", page.records[1]);
    };
    assert!(matches!(
        &entry.content,
        EntryContent::User { text, .. } if text == "hi"
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_prompt_is_admission_unknown_not_a_rejection() {
    let daemon = FakeDaemon::start(|frame| match frame.t.as_str() {
        amaretto_proto::client::SESSION_INPUT => Step::close(),
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let (server, connection) = daemon.connect();
    let key = session_key(server);
    let draft = PromptDraft {
        text: "hello".to_owned(),
        ..PromptDraft::default()
    };
    let error: BackendError = tokio::time::timeout(
        Duration::from_secs(10),
        connection.send_prompt(&target(&key), &draft),
    )
    .await
    .expect("prompt settles")
    .expect_err("prompt fails");
    assert_eq!(error.kind, ErrorKind::Transport);
    assert!(error.kind.admission_unknown());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn permission_prompt_live_and_reply_first_wins() {
    let prompt = approval_prompt();
    let accepted_once = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&accepted_once);
    let prompt_for_handler = prompt.clone();
    let daemon = FakeDaemon::start(move |frame| match frame.t.as_str() {
        amaretto_proto::client::SESSION_ATTACH => Step::send(vec![
            reply(
                frame,
                attach_res(
                    Vec::new(),
                    Some(prompt_for_handler.clone()),
                    TurnState::AwaitingApproval,
                    Vec::new(),
                ),
            ),
            notify(
                amaretto_proto::client::PROMPT,
                Some(SID),
                PromptNotif {
                    prompt: prompt_for_handler.clone(),
                    sid: None,
                    via_parent: None,
                },
            ),
        ]),
        amaretto_proto::client::SESSION_RESPOND => {
            let first = !seen.swap(true, Ordering::SeqCst);
            Step::send(vec![reply(frame, SessionRespondRes { accepted: first })])
        }
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let (server, connection) = daemon.connect();
    let key = session_key(server);
    let mut source = connection.events().await.expect("events");
    let pending = connection
        .interactions()
        .permissions(&key)
        .await
        .expect("permissions");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id.as_str(), prompt.prompt_id);
    assert_eq!(
        pending[0].decisions,
        vec![PermissionReply::Once, PermissionReply::Reject]
    );
    assert_eq!(pending[0].action, "Run shell command?");
    assert_eq!(pending[0].resources, vec!["cargo test".to_owned()]);

    let event = next_event(&mut source).await;
    match event.change {
        ServerChange::PermissionAsked(request) => {
            assert_eq!(request.id.as_str(), prompt.prompt_id);
        }
        other => panic!("expected PermissionAsked, got {other:?}"),
    }

    let request_id = PermissionId::try_new(&prompt.prompt_id).expect("permission id");
    connection
        .interactions()
        .reply_permission(&target(&key), &request_id, PermissionReply::Once)
        .await
        .expect("first reply");
    let second = connection
        .interactions()
        .reply_permission(&target(&key), &request_id, PermissionReply::Once)
        .await;
    assert!(
        matches!(&second, Err(error) if error.kind == ErrorKind::Conflict),
        "second response must conflict: {second:?}"
    );
    let responds: Vec<SessionRespondReq> = daemon
        .received()
        .into_iter()
        .filter(|frame| frame.t == amaretto_proto::client::SESSION_RESPOND)
        .map(|frame| serde_json::from_value(frame.body).expect("respond body"))
        .collect();
    assert_eq!(responds.len(), 2);
    assert_eq!(responds[0].choice, "approve_once");
    assert_eq!(responds[0].prompt_id, prompt.prompt_id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn question_form_live_and_text_reply() {
    let prompt = question_prompt();
    let prompt_for_handler = prompt.clone();
    let daemon = FakeDaemon::start(move |frame| match frame.t.as_str() {
        amaretto_proto::client::SESSION_ATTACH => Step::send(vec![
            reply(
                frame,
                attach_res(
                    Vec::new(),
                    Some(prompt_for_handler.clone()),
                    TurnState::AwaitingAnswer,
                    Vec::new(),
                ),
            ),
            notify(
                amaretto_proto::client::PROMPT,
                Some(SID),
                PromptNotif {
                    prompt: prompt_for_handler.clone(),
                    sid: None,
                    via_parent: None,
                },
            ),
        ]),
        amaretto_proto::client::SESSION_RESPOND => {
            Step::send(vec![reply(frame, SessionRespondRes { accepted: true })])
        }
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let (server, connection) = daemon.connect();
    let key = session_key(server);
    let mut source = connection.events().await.expect("events");
    let forms = connection.interactions().forms(&key).await.expect("forms");
    assert_eq!(forms.len(), 1);
    assert_eq!(forms[0].id.as_str(), prompt.prompt_id);
    assert_eq!(forms[0].fields.len(), 1);
    assert_eq!(forms[0].fields[0].kind, "string");
    assert_eq!(forms[0].fields[0].options.len(), 1);
    assert_eq!(forms[0].fields[0].options[0].value, "c1");
    assert!(forms[0].fields[0].custom);

    let event = next_event(&mut source).await;
    assert!(matches!(event.change, ServerChange::FormCreated(_)));

    let form_id = FormId::try_new(&prompt.prompt_id).expect("form id");
    let mut answer = harness_api::FormAnswer::new();
    answer.insert(
        "answer".to_owned(),
        AnswerValue::Text("free words".to_owned()),
    );
    connection
        .interactions()
        .reply_form(&target(&key), &form_id, &answer)
        .await
        .expect("reply form");
    let respond = daemon
        .received()
        .into_iter()
        .find(|frame| frame.t == amaretto_proto::client::SESSION_RESPOND)
        .expect("respond frame");
    let body: SessionRespondReq = serde_json::from_value(respond.body).expect("respond body");
    assert_eq!(body.choice, "__text");
    assert_eq!(body.text.as_deref(), Some("free words"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_a_form_without_a_cancel_choice_interrupts_the_session() {
    let prompt = question_prompt();
    let prompt_for_handler = prompt.clone();
    let daemon = FakeDaemon::start(move |frame| match frame.t.as_str() {
        amaretto_proto::client::SESSION_ATTACH => Step::send(vec![reply(
            frame,
            attach_res(
                Vec::new(),
                Some(prompt_for_handler.clone()),
                TurnState::AwaitingAnswer,
                Vec::new(),
            ),
        )]),
        amaretto_proto::client::SESSION_RESPOND => {
            Step::send(vec![reply(frame, SessionRespondRes { accepted: true })])
        }
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let (server, connection) = daemon.connect();
    let key = session_key(server);
    let forms = connection.interactions().forms(&key).await.expect("forms");
    assert_eq!(forms.len(), 1);

    let form_id = FormId::try_new(&prompt.prompt_id).expect("form id");
    connection
        .interactions()
        .cancel_form(&target(&key), &form_id, None)
        .await
        .expect("cancel resolves by interrupting, like the real client");

    let received = daemon.received();
    assert!(
        received
            .iter()
            .any(|frame| frame.t == amaretto_proto::client::SESSION_INTERRUPT),
        "a cancel with no listed cancel choice interrupts the session"
    );
    assert!(
        !received
            .iter()
            .any(|frame| frame.t == amaretto_proto::client::SESSION_RESPOND),
        "no respond frame is sent for a cancel the daemon would refuse"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_a_form_with_a_cancel_choice_answers_that_choice() {
    let mut prompt = question_prompt();
    prompt.choices.push(PromptChoice {
        id: "cancel".to_owned(),
        key: "esc".to_owned(),
        label: "Cancel".to_owned(),
    });
    let prompt_for_handler = prompt.clone();
    let daemon = FakeDaemon::start(move |frame| match frame.t.as_str() {
        amaretto_proto::client::SESSION_ATTACH => Step::send(vec![reply(
            frame,
            attach_res(
                Vec::new(),
                Some(prompt_for_handler.clone()),
                TurnState::AwaitingAnswer,
                Vec::new(),
            ),
        )]),
        amaretto_proto::client::SESSION_RESPOND => {
            Step::send(vec![reply(frame, SessionRespondRes { accepted: true })])
        }
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let (server, connection) = daemon.connect();
    let key = session_key(server);
    drop(connection.interactions().forms(&key).await.expect("forms"));

    let form_id = FormId::try_new(&prompt.prompt_id).expect("form id");
    connection
        .interactions()
        .cancel_form(&target(&key), &form_id, None)
        .await
        .expect("the offered cancel choice answers the form");

    let received = daemon.received();
    let respond = received
        .iter()
        .find(|frame| frame.t == amaretto_proto::client::SESSION_RESPOND)
        .expect("respond frame");
    let body: SessionRespondReq =
        serde_json::from_value(respond.body.clone()).expect("respond body");
    assert_eq!(body.choice, "cancel");
    assert!(
        !received
            .iter()
            .any(|frame| frame.t == amaretto_proto::client::SESSION_INTERRUPT),
        "no interrupt is needed when the prompt offers cancel"
    );
}

fn fake_status(permission_mode: &str) -> amaretto_proto::client::Status {
    amaretto_proto::client::Status {
        provider: "fake".to_owned(),
        model: "test-model".to_owned(),
        permission_mode: permission_mode.to_owned(),
        context_tokens: 0,
        context_limit: 1000,
        cost_usd: None,
        input_tokens_total: 0,
        output_tokens_total: 0,
        background: Default::default(),
        cache: Default::default(),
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chosen_agent_is_deferred_from_creation_to_the_first_message() {
    let daemon = FakeDaemon::start(|frame| match frame.t.as_str() {
        amaretto_proto::client::SESSION_CREATE => {
            Step::send(vec![reply(frame, SessionCreateRes { session: meta(SID) })])
        }
        amaretto_proto::client::SESSION_AGENT_SET => {
            let req: amaretto_proto::client::SessionAgentSetReq =
                serde_json::from_value(frame.body.clone()).expect("agent set body");
            // The daemon records the switch as pending; the
            // agent in effect stays the default until the next
            // user message.
            Step::send(vec![reply(
                frame,
                amaretto_proto::client::SessionAgentSetRes {
                    agent: "build".to_owned(),
                    moo: "plan".to_owned(),
                    pending_agent: Some(req.name),
                },
            )])
        }
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let (server, connection) = daemon.connect();
    let record = connection
        .create_session(&harness_api::NewSession {
            directory: identity::LocationKey::try_new("/srv/repo").expect("location"),
            policy: None,
            model: None,
            agent: Some("plan".to_owned()),
            title: None,
        })
        .await
        .expect("create with an agent succeeds without booting a core");
    assert_eq!(record.pending_agent.as_deref(), Some("plan"));
    assert_eq!(
        record.agent.as_deref(),
        None,
        "no agent is in effect until the deferred switch applies"
    );
    assert!(
        daemon
            .received()
            .iter()
            .all(|frame| frame.t != amaretto_proto::client::SESSION_AGENT_SET),
        "creation sends no agent.set frame"
    );

    // The first user message applies the deferred switch ahead
    // of its own input frame.
    let key = session_key(server);
    let draft = PromptDraft {
        text: "hello".to_owned(),
        ..PromptDraft::default()
    };
    connection
        .send_prompt(&target(&key), &draft)
        .await
        .expect("first message");
    let frames = daemon.received();
    let agent_set = frames
        .iter()
        .position(|frame| frame.t == amaretto_proto::client::SESSION_AGENT_SET)
        .expect("agent set frame");
    let input = frames
        .iter()
        .position(|frame| frame.t == amaretto_proto::client::SESSION_INPUT)
        .expect("input frame");
    assert!(agent_set < input, "the switch is recorded before the input");
    assert_eq!(frames[agent_set].sid.as_deref(), Some(SID));
    assert_eq!(frames[agent_set].body["name"], "plan");
    assert!(
        frames[input].t == amaretto_proto::client::SESSION_INPUT,
        "the message itself was admitted"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleting_a_session_forgets_its_deferred_agent() {
    // The scripted daemon hands the same session id to both
    // creations, so a leaked deferred entry would visibly apply
    // "plan" to the second session's first message.
    let daemon = FakeDaemon::start(|frame| match frame.t.as_str() {
        amaretto_proto::client::SESSION_CREATE => {
            Step::send(vec![reply(frame, SessionCreateRes { session: meta(SID) })])
        }
        amaretto_proto::client::SESSION_DELETE => Step::send(vec![reply(
            frame,
            SessionDeleteRes {
                sid: SID.to_owned(),
                deleted: true,
                warnings: Vec::new(),
            },
        )]),
        amaretto_proto::client::SESSION_AGENT_SET => {
            let req: amaretto_proto::client::SessionAgentSetReq =
                serde_json::from_value(frame.body.clone()).expect("agent set body");
            Step::send(vec![reply(
                frame,
                amaretto_proto::client::SessionAgentSetRes {
                    agent: "build".to_owned(),
                    moo: "plan".to_owned(),
                    pending_agent: Some(req.name),
                },
            )])
        }
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let (server, connection) = daemon.connect();
    let key = session_key(server);
    connection
        .create_session(&harness_api::NewSession {
            directory: identity::LocationKey::try_new("/srv/repo").expect("location"),
            policy: None,
            model: None,
            agent: Some("plan".to_owned()),
            title: None,
        })
        .await
        .expect("create with deferred agent");
    connection
        .management()
        .delete_session(&target(&key))
        .await
        .expect("delete");
    // A new session reusing the id, created without an agent.
    connection
        .create_session(&harness_api::NewSession {
            directory: identity::LocationKey::try_new("/srv/repo").expect("location"),
            policy: None,
            model: None,
            agent: None,
            title: None,
        })
        .await
        .expect("recreate without agent");
    connection
        .send_prompt(
            &target(&key),
            &PromptDraft {
                text: "hello".to_owned(),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("first message of recreated session");
    assert!(
        daemon
            .received()
            .iter()
            .all(|frame| frame.t != amaretto_proto::client::SESSION_AGENT_SET),
        "the deleted session's deferred agent must not apply to a later session"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_deferred_agent_fails_the_first_message_not_creation() {
    let daemon = FakeDaemon::start(|frame| match frame.t.as_str() {
        amaretto_proto::client::SESSION_CREATE => {
            Step::send(vec![reply(frame, SessionCreateRes { session: meta(SID) })])
        }
        amaretto_proto::client::SESSION_AGENT_SET => Step::send(vec![Envelope::reply_err(
            frame.id.unwrap_or(0),
            "bad_request",
            "unknown agent \"ghost\"",
        )]),
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let (server, connection) = daemon.connect();
    let record = connection
        .create_session(&harness_api::NewSession {
            directory: identity::LocationKey::try_new("/srv/repo").expect("location"),
            policy: None,
            model: None,
            agent: Some("ghost".to_owned()),
            title: None,
        })
        .await
        .expect("creation succeeds although the agent will be refused");
    assert_eq!(record.pending_agent.as_deref(), Some("ghost"));

    let key = session_key(server);
    let draft = PromptDraft {
        text: "hello".to_owned(),
        ..PromptDraft::default()
    };
    let error = connection
        .send_prompt(&target(&key), &draft)
        .await
        .expect_err("the first message surfaces the refused agent");
    assert!(
        error.message.contains(SID) && error.message.contains("ghost"),
        "the error names the session and the agent: {}",
        error.message
    );
    assert!(
        daemon
            .received()
            .iter()
            .all(|frame| frame.t != amaretto_proto::client::SESSION_INPUT),
        "a refused switch admits no input"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deferred_creation_agent_survives_a_reconnect_through_the_same_connector() {
    // The supervisor builds a fresh connection on reconnect, but
    // from the same connector. The deferred choice is owned by
    // that connector, so it is still there on the new connection:
    // the record still reports it pending, and the first message
    // on the new connection is the one that applies it. (A fresh
    // connector, as after a process restart, starts empty; the
    // daemon holds no copy because recording it there would boot
    // a core at creation.)
    let daemon = FakeDaemon::start(|frame| match frame.t.as_str() {
        amaretto_proto::client::SESSION_CREATE => {
            Step::send(vec![reply(frame, SessionCreateRes { session: meta(SID) })])
        }
        amaretto_proto::client::SESSION_AGENT_SET => {
            let req: amaretto_proto::client::SessionAgentSetReq =
                serde_json::from_value(frame.body.clone()).expect("agent set body");
            Step::send(vec![reply(
                frame,
                amaretto_proto::client::SessionAgentSetRes {
                    agent: "build".to_owned(),
                    moo: "plan".to_owned(),
                    pending_agent: Some(req.name),
                },
            )])
        }
        amaretto_proto::client::SESSION_ATTACH => Step::send(vec![reply(
            frame,
            attach_res(Vec::new(), None, TurnState::Idle, Vec::new()),
        )]),
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let server = ServerId::new();
    let connector = AmarettoConnector::new(daemon.socket.clone());
    let first = connector
        .connect(server, ConnectionEpoch::new(EPOCH))
        .expect("first connect");
    let created = first
        .create_session(&harness_api::NewSession {
            directory: identity::LocationKey::try_new("/srv/repo").expect("location"),
            policy: None,
            model: None,
            agent: Some("plan".to_owned()),
            title: None,
        })
        .await
        .expect("create with an agent");
    assert_eq!(created.pending_agent.as_deref(), Some("plan"));
    drop(first);

    // Reconnect: a new connection, same connector, new epoch is
    // not needed to prove ownership; the deferred choice rides
    // the connector, not the dropped connection.
    let second = connector
        .connect(server, ConnectionEpoch::new(EPOCH))
        .expect("reconnect");
    let key = session_key(server);
    let record = second.session(&key).await.expect("session after reconnect");
    assert_eq!(
        record.pending_agent.as_deref(),
        Some("plan"),
        "the deferred choice survives the reconnect"
    );
    let draft = PromptDraft {
        text: "hello after reconnect".to_owned(),
        ..PromptDraft::default()
    };
    second
        .send_prompt(&target(&key), &draft)
        .await
        .expect("first message after reconnect");
    let frames = daemon.received();
    let agent_set = frames
        .iter()
        .find(|frame| frame.t == amaretto_proto::client::SESSION_AGENT_SET)
        .expect("the deferred switch is applied after reconnect");
    assert_eq!(agent_set.body["name"], "plan");
    assert!(
        frames
            .iter()
            .any(|frame| frame.t == amaretto_proto::client::SESSION_INPUT),
        "the message itself was admitted"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_explicit_switch_supersedes_a_deferred_creation_agent() {
    let daemon = FakeDaemon::start(|frame| match frame.t.as_str() {
        amaretto_proto::client::SESSION_CREATE => {
            Step::send(vec![reply(frame, SessionCreateRes { session: meta(SID) })])
        }
        amaretto_proto::client::SESSION_AGENT_SET => {
            let req: amaretto_proto::client::SessionAgentSetReq =
                serde_json::from_value(frame.body.clone()).expect("agent set body");
            Step::send(vec![reply(
                frame,
                amaretto_proto::client::SessionAgentSetRes {
                    agent: req.name,
                    moo: "build".to_owned(),
                    pending_agent: None,
                },
            )])
        }
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let (server, connection) = daemon.connect();
    let created = connection
        .create_session(&harness_api::NewSession {
            directory: identity::LocationKey::try_new("/srv/repo").expect("location"),
            policy: None,
            model: None,
            agent: Some("plan".to_owned()),
            title: None,
        })
        .await
        .expect("create with an agent");
    assert_eq!(created.pending_agent.as_deref(), Some("plan"));

    let key = session_key(server);
    connection
        .management()
        .switch_agent(&target(&key), "explore")
        .await
        .expect("explicit switch");
    let draft = PromptDraft {
        text: "hello".to_owned(),
        ..PromptDraft::default()
    };
    connection
        .send_prompt(&target(&key), &draft)
        .await
        .expect("first message");

    let received = daemon.received();
    let sets: Vec<&Envelope> = received
        .iter()
        .filter(|frame| frame.t == amaretto_proto::client::SESSION_AGENT_SET)
        .collect();
    assert_eq!(sets.len(), 1, "only the explicit switch is recorded");
    assert_eq!(sets[0].body["name"], "explore");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_racing_explicit_switch_wins_over_the_deferred_creation_agent() {
    // The deferred application and an explicit switch race for
    // the same session. Recorded switches are serialised, so
    // whichever order they are admitted in, the explicit choice
    // is the last one recorded: the deferred application either
    // records first and is overwritten, or finds its entry
    // already superseded and sends nothing.
    let daemon = FakeDaemon::start(|frame| match frame.t.as_str() {
        amaretto_proto::client::SESSION_CREATE => {
            Step::send(vec![reply(frame, SessionCreateRes { session: meta(SID) })])
        }
        amaretto_proto::client::SESSION_AGENT_SET => {
            let req: amaretto_proto::client::SessionAgentSetReq =
                serde_json::from_value(frame.body.clone()).expect("agent set body");
            Step::send(vec![reply(
                frame,
                amaretto_proto::client::SessionAgentSetRes {
                    agent: "build".to_owned(),
                    moo: "build".to_owned(),
                    pending_agent: Some(req.name),
                },
            )])
        }
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let (server, connection) = daemon.connect();
    connection
        .create_session(&harness_api::NewSession {
            directory: identity::LocationKey::try_new("/srv/repo").expect("location"),
            policy: None,
            model: None,
            agent: Some("plan".to_owned()),
            title: None,
        })
        .await
        .expect("create with an agent");

    let key = session_key(server);
    let draft = PromptDraft {
        text: "hello".to_owned(),
        ..PromptDraft::default()
    };
    let prompt_target = target(&key);
    let switch_target = target(&key);
    let (prompt_result, switch_result) = tokio::join!(
        connection.send_prompt(&prompt_target, &draft),
        connection
            .management()
            .switch_agent(&switch_target, "explore"),
    );
    prompt_result.expect("first message");
    switch_result.expect("explicit switch");

    let received = daemon.received();
    let sets: Vec<&Envelope> = received
        .iter()
        .filter(|frame| frame.t == amaretto_proto::client::SESSION_AGENT_SET)
        .collect();
    assert!(
        sets.iter()
            .all(|frame| frame.body["name"] == "plan" || frame.body["name"] == "explore"),
        "only the deferred and explicit choices are recorded: {sets:?}"
    );
    assert_eq!(
        sets.last().expect("a recorded switch").body["name"],
        "explore",
        "the explicit choice is recorded last"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalogs_answer_without_a_session_in_the_directory() {
    let daemon = FakeDaemon::start(|frame| match frame.t.as_str() {
        amaretto_proto::client::SESSION_LIST => Step::send(vec![reply(
            frame,
            SessionListRes {
                sessions: Vec::new(),
            },
        )]),
        amaretto_proto::client::CATALOG_AGENTS_LIST => Step::send(vec![reply(
            frame,
            amaretto_proto::client::SessionAgentsListRes {
                agents: vec![amaretto_proto::client::AgentInfo {
                    name: "plan".to_owned(),
                    description: "the plan agent".to_owned(),
                    kind: amaretto_proto::client::AgentKind::Primary,
                    mode: "plan".to_owned(),
                    permission: "ask".to_owned(),
                    model: None,
                    tool_restrictions: None,
                }],
            },
        )]),
        amaretto_proto::client::CATALOG_MCP_LIST => Step::send(vec![reply(
            frame,
            amaretto_proto::client::SessionMcpListRes {
                servers: vec![amaretto_proto::client::McpServerInfo {
                    name: "fs".to_owned(),
                    state: "ready".to_owned(),
                    tools: Vec::new(),
                }],
            },
        )]),
        amaretto_proto::client::CATALOG_COMMANDS_LIST => Step::send(vec![reply(
            frame,
            amaretto_proto::client::CommandsNotif {
                commands: vec![ProtoCommand {
                    name: "plan".to_owned(),
                    args: "[prompt]".to_owned(),
                    description: "Draft a plan".to_owned(),
                    hidden: false,
                }],
            },
        )]),
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let (_server, connection) = daemon.connect();

    let agents = connection
        .catalogs()
        .agents("/srv/empty")
        .await
        .expect("agents without a session");
    assert_eq!(agents.len(), 1);
    assert_eq!(agents[0].id, "plan");
    let servers = connection
        .catalogs()
        .mcp_servers("/srv/empty")
        .await
        .expect("mcp servers without a session");
    assert_eq!(servers.len(), 1);
    assert_eq!(servers[0].name, "fs");
    assert_eq!(servers[0].status, harness_api::McpStatus::Connected);
    let commands = connection
        .catalogs()
        .commands("/srv/empty")
        .await
        .expect("commands without a session");
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0].name, "plan");
    assert_eq!(commands[0].description.as_deref(), Some("Draft a plan"));

    for frame_type in [
        amaretto_proto::client::CATALOG_AGENTS_LIST,
        amaretto_proto::client::CATALOG_MCP_LIST,
        amaretto_proto::client::CATALOG_COMMANDS_LIST,
    ] {
        let frame = daemon
            .received()
            .into_iter()
            .find(|frame| frame.t == frame_type)
            .unwrap_or_else(|| panic!("catalog frame {frame_type} was sent"));
        assert_eq!(frame.sid, None, "catalog frames are session-less");
        assert_eq!(frame.body["directory"], "/srv/empty");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_switches_ride_the_session_record() {
    let mut status = fake_status("ask");
    status.pending_agent = Some("plan".to_owned());
    status.pending_model = Some("fake/test-model#cheap".to_owned());
    let daemon = FakeDaemon::start(move |frame| match frame.t.as_str() {
        amaretto_proto::client::SESSION_ATTACH => Step::send(vec![reply(
            frame,
            SessionAttachRes {
                status: Some(status.clone()),
                ..attach_res(Vec::new(), None, TurnState::Idle, Vec::new())
            },
        )]),
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let (server, connection) = daemon.connect();
    let record = connection
        .session(&session_key(server))
        .await
        .expect("session");
    assert_eq!(record.pending_agent.as_deref(), Some("plan"));
    let pending = record.pending_model.expect("pending model");
    assert_eq!(pending.provider_id, "fake");
    assert_eq!(pending.id, "test-model");
    assert_eq!(pending.variant.as_deref(), Some("cheap"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_commands_become_one_slash_line_on_the_session() {
    let daemon = FakeDaemon::start(|frame| match frame.t.as_str() {
        amaretto_proto::client::SESSION_ATTACH => Step::send(vec![reply(
            frame,
            attach_res(vec![user_event(1, "hi")], None, TurnState::Idle, Vec::new()),
        )]),
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let (server, connection) = daemon.connect();
    let key = session_key(server);
    let commands = connection.management();

    commands
        .run_command(&target(&key), "permissions", "auto", &[], &[], None)
        .await
        .expect("a command with arguments");
    commands
        .run_command(&target(&key), "mcp", "", &[], &[], Some(Delivery::Queue))
        .await
        .expect("a bare command, queued");
    commands
        .run_command(&target(&key), "mcp", "", &[], &[], Some(Delivery::Steer))
        .await
        .expect("a bare command, steered into the running turn");

    // Refusals never reach the wire.
    let refused = [
        commands
            .run_command(&target(&key), "/mcp", "", &[], &[], None)
            .await,
        commands
            .run_command(&target(&key), "two words", "", &[], &[], None)
            .await,
        commands
            .run_command(&target(&key), "", "", &[], &[], None)
            .await,
    ];
    for result in refused {
        let error = result.expect_err("the command is refused");
        assert!(
            matches!(
                error.kind,
                ErrorKind::InvalidRequest | ErrorKind::Incompatible
            ),
            "{error:?}"
        );
    }
    let attachment = [harness_api::PromptAgentAttachment {
        name: "explore".to_owned(),
        mention: None,
    }];
    let error = commands
        .run_command(&target(&key), "review", "", &[], &attachment, None)
        .await
        .expect_err("attachments on a command are refused");
    assert_eq!(error.kind, ErrorKind::Incompatible);

    let texts: Vec<String> = daemon
        .received()
        .iter()
        .filter(|frame| frame.t == amaretto_proto::client::SESSION_COMMAND)
        .map(|frame| frame.body["text"].as_str().expect("text").to_owned())
        .collect();
    assert_eq!(texts, ["/permissions auto", "/mcp", "/mcp"]);
    let deliveries: Vec<Option<String>> = daemon
        .received()
        .iter()
        .filter(|frame| frame.t == amaretto_proto::client::SESSION_COMMAND)
        .map(|frame| frame.body["delivery"].as_str().map(str::to_owned))
        .collect();
    assert_eq!(
        deliveries,
        [None, Some("queue".to_owned()), Some("steer".to_owned())]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_undo_redo_and_permission_mode_are_typed_session_commands() {
    use harness_api::PermissionMode;

    let daemon = FakeDaemon::start(|frame| match frame.t.as_str() {
        amaretto_proto::client::SESSION_ATTACH => Step::send(vec![reply(
            frame,
            attach_res(vec![user_event(1, "hi")], None, TurnState::Idle, Vec::new()),
        )]),
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let (server, connection) = daemon.connect();
    let key = session_key(server);
    let management = connection.management();

    assert!(connection.supports(harness_api::Feature::FileUndo));
    assert!(connection.supports(harness_api::Feature::PermissionMode));

    management
        .undo_file_changes(&target(&key), 2)
        .await
        .expect("undo the last two turns");
    management
        .redo_file_changes(&target(&key))
        .await
        .expect("redo the last undo");
    management
        .set_permission_mode(&target(&key), PermissionMode::Readonly)
        .await
        .expect("set the permission mode");

    // Zero turns is refused locally and never reaches the wire.
    let error = management
        .undo_file_changes(&target(&key), 0)
        .await
        .expect_err("undo needs at least one turn");
    assert_eq!(error.kind, ErrorKind::InvalidRequest);

    let texts: Vec<String> = daemon
        .received()
        .iter()
        .filter(|frame| frame.t == amaretto_proto::client::SESSION_COMMAND)
        .map(|frame| frame.body["text"].as_str().expect("text").to_owned())
        .collect();
    assert_eq!(texts, ["/undo 2", "/redo", "/permissions readonly"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn permission_policy_reads_the_session_mode_in_its_directory() {
    use harness_api::ApprovalPolicy;
    use harness_api::PermissionPolicy;
    use harness_api::SandboxPolicy;

    let cases: [(Option<&str>, Result<PermissionPolicy, ErrorKind>); 6] = [
        (
            Some("ask"),
            Ok(PermissionPolicy::new(
                ApprovalPolicy::OnRequest,
                SandboxPolicy::DangerFullAccess,
            )),
        ),
        (
            Some("auto"),
            Ok(PermissionPolicy::new(
                ApprovalPolicy::OnRequest,
                SandboxPolicy::DangerFullAccess,
            )),
        ),
        (
            Some("always"),
            Ok(PermissionPolicy::new(
                ApprovalPolicy::Never,
                SandboxPolicy::DangerFullAccess,
            )),
        ),
        (
            Some("full-access"),
            Ok(PermissionPolicy::new(
                ApprovalPolicy::Never,
                SandboxPolicy::DangerFullAccess,
            )),
        ),
        (
            Some("readonly"),
            Ok(PermissionPolicy::new(
                ApprovalPolicy::Never,
                SandboxPolicy::ReadOnly,
            )),
        ),
        (
            Some("future-mode"),
            Ok(PermissionPolicy::new(
                ApprovalPolicy::Unknown,
                SandboxPolicy::Unknown,
            )),
        ),
    ];
    for (mode, expected) in cases {
        let mode = mode.expect("every case names a mode");
        let status = fake_status(mode);
        let daemon = FakeDaemon::start(move |frame| match frame.t.as_str() {
            amaretto_proto::client::SESSION_LIST => Step::send(vec![reply(
                frame,
                SessionListRes {
                    sessions: vec![meta(SID)],
                },
            )]),
            amaretto_proto::client::SESSION_ATTACH => {
                let mut attach = attach_res(Vec::new(), None, TurnState::Idle, Vec::new());
                attach.status = Some(status.clone());
                Step::send(vec![reply(frame, attach)])
            }
            _ => Step::send(vec![reply(frame, EmptyBody {})]),
        });
        let (_server, connection) = daemon.connect();
        let policy = connection
            .inspection()
            .permission_policy("/srv/repo")
            .await
            .expect("permission policy");
        assert_eq!(Ok(policy), expected, "mode {mode}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn permission_policy_without_a_reported_mode_is_not_a_guess() {
    let daemon = FakeDaemon::start(|frame| match frame.t.as_str() {
        amaretto_proto::client::SESSION_LIST => Step::send(vec![reply(
            frame,
            SessionListRes {
                sessions: vec![meta(SID)],
            },
        )]),
        amaretto_proto::client::SESSION_ATTACH => Step::send(vec![reply(
            frame,
            attach_res(Vec::new(), None, TurnState::Idle, Vec::new()),
        )]),
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let (_server, connection) = daemon.connect();
    let error = connection
        .inspection()
        .permission_policy("/srv/repo")
        .await
        .expect_err("no status means no policy");
    assert_eq!(error.kind, ErrorKind::NotFound);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_sessions_prompts_are_answered_against_their_own_session() {
    fn prompt_for(sid: &str) -> Prompt {
        let mut prompt = approval_prompt();
        prompt.prompt_id = if sid == "ses_a" {
            "p-aaaaaaaaaaaaaaaa".to_owned()
        } else {
            "p-bbbbbbbbbbbbbbbb".to_owned()
        };
        prompt.choices = vec![
            PromptChoice {
                id: "approve_once".to_owned(),
                key: "y".to_owned(),
                label: "Allow once".to_owned(),
            },
            PromptChoice {
                id: "approve_session".to_owned(),
                key: "a".to_owned(),
                label: "Allow for this session".to_owned(),
            },
            PromptChoice {
                id: "deny".to_owned(),
                key: "n".to_owned(),
                label: "Deny".to_owned(),
            },
        ];
        prompt
    }
    let daemon = FakeDaemon::start(|frame| match frame.t.as_str() {
        amaretto_proto::client::SESSION_ATTACH => {
            let sid = frame.sid.clone().expect("attach names a session");
            let prompt = prompt_for(&sid);
            Step::send(vec![
                reply(
                    frame,
                    attach_res(
                        Vec::new(),
                        Some(prompt.clone()),
                        TurnState::AwaitingApproval,
                        Vec::new(),
                    ),
                ),
                notify(
                    amaretto_proto::client::PROMPT,
                    Some(&sid),
                    PromptNotif {
                        prompt,
                        sid: None,
                        via_parent: None,
                    },
                ),
            ])
        }
        amaretto_proto::client::SESSION_RESPOND => {
            Step::send(vec![reply(frame, SessionRespondRes { accepted: true })])
        }
        _ => Step::send(vec![reply(frame, EmptyBody {})]),
    });
    let (server, connection) = daemon.connect();
    let key_a = SessionKey::new(server, SessionId::try_new("ses_a").expect("valid sid"));
    let key_b = SessionKey::new(server, SessionId::try_new("ses_b").expect("valid sid"));

    // Both prompts are pending at once, each under its own session.
    let pending_a = connection
        .interactions()
        .permissions(&key_a)
        .await
        .expect("permissions a");
    let pending_b = connection
        .interactions()
        .permissions(&key_b)
        .await
        .expect("permissions b");
    assert_eq!(pending_a.len(), 1);
    assert_eq!(pending_b.len(), 1);
    assert_eq!(pending_a[0].id.as_str(), "p-aaaaaaaaaaaaaaaa");
    assert_eq!(pending_b[0].id.as_str(), "p-bbbbbbbbbbbbbbbb");
    assert_eq!(
        pending_b[0].remember_scope,
        Some(harness_api::PermissionScope::Session)
    );

    let request_a = PermissionId::try_new("p-aaaaaaaaaaaaaaaa").expect("permission id");
    let request_b = PermissionId::try_new("p-bbbbbbbbbbbbbbbb").expect("permission id");
    connection
        .interactions()
        .reply_permission(&target(&key_a), &request_a, PermissionReply::Once)
        .await
        .expect("answer a once");
    connection
        .interactions()
        .reply_permission(&target(&key_b), &request_b, PermissionReply::Always)
        .await
        .expect("answer b for its session");

    let responds: Vec<(Option<String>, SessionRespondReq)> = daemon
        .received()
        .into_iter()
        .filter(|frame| frame.t == amaretto_proto::client::SESSION_RESPOND)
        .map(|frame| {
            (
                frame.sid.clone(),
                serde_json::from_value(frame.body).expect("respond body"),
            )
        })
        .collect();
    assert_eq!(responds.len(), 2);
    assert_eq!(responds[0].0.as_deref(), Some("ses_a"));
    assert_eq!(responds[0].1.prompt_id, "p-aaaaaaaaaaaaaaaa");
    assert_eq!(responds[0].1.choice, "approve_once");
    assert_eq!(responds[1].0.as_deref(), Some("ses_b"));
    assert_eq!(responds[1].1.prompt_id, "p-bbbbbbbbbbbbbbbb");
    assert_eq!(responds[1].1.choice, "approve_session");
}
