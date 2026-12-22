//! Integration tests for the fake daemon itself, over a real
//! Unix socket with the typed proto codec.

use std::time::Duration;

use amaretto_proto::client::CommandInfo;
use amaretto_proto::client::DaemonStatusRes;
use amaretto_proto::client::EventNotif;
use amaretto_proto::client::HelloReq;
use amaretto_proto::client::HelloRes;
use amaretto_proto::client::HistoryDirection;
use amaretto_proto::client::ModelStatus;
use amaretto_proto::client::Prompt;
use amaretto_proto::client::PromptKind;
use amaretto_proto::client::ProviderStatus;
use amaretto_proto::client::SessionAttachReq;
use amaretto_proto::client::SessionAttachRes;
use amaretto_proto::client::SessionCreateReq;
use amaretto_proto::client::SessionCreateRes;
use amaretto_proto::client::SessionForkReq;
use amaretto_proto::client::SessionForkRes;
use amaretto_proto::client::SessionHistoryReq;
use amaretto_proto::client::SessionHistoryRes;
use amaretto_proto::client::SessionInputReq;
use amaretto_proto::client::SessionListReq;
use amaretto_proto::client::SessionListRes;
use amaretto_proto::client::SessionRespondReq;
use amaretto_proto::client::SessionRespondRes;
use amaretto_proto::client::Status;
use amaretto_proto::codec::read_frame;
use amaretto_proto::codec::write_frame;
use amaretto_proto::codec::Envelope;
use amaretto_proto::events::AssistantMessagePayload;
use amaretto_proto::events::NoticeLevel;
use amaretto_proto::events::PromptChoice;
use amaretto_proto::live::LiveFrame;
use fake_amaretto::assistant_message_event;
use fake_amaretto::session_meta;
use fake_amaretto::user_message_event;
use fake_amaretto::FakeDaemon;
use fake_amaretto::Scenario;
use fake_amaretto::SessionScenario;
use tokio::io::split;
use tokio::io::WriteHalf;
use tokio::net::UnixStream;
use tokio::sync::mpsc;

struct TestClient {
    write_half: WriteHalf<UnixStream>,
    frames: mpsc::Receiver<Envelope>,
    reader: tokio::task::JoinHandle<()>,
}

impl TestClient {
    async fn connect(socket: &std::path::Path) -> Self {
        let stream = UnixStream::connect(socket).await.expect("connect");
        let (mut read_half, write_half) = split(stream);
        let (tx, rx) = mpsc::channel(128);
        let reader = tokio::spawn(async move {
            while let Ok(Some(frame)) = read_frame(&mut read_half).await {
                if tx.send(frame).await.is_err() {
                    break;
                }
            }
        });
        Self {
            write_half,
            frames: rx,
            reader,
        }
    }

    async fn send(&mut self, frame: Envelope) {
        write_frame(&mut self.write_half, &frame)
            .await
            .expect("client write");
    }

    async fn next(&mut self, what: &str) -> Envelope {
        tokio::time::timeout(Duration::from_secs(5), self.frames.recv())
            .await
            .expect("timeout waiting for frame")
            .unwrap_or_else(|| panic!("connection closed waiting for {what}"))
    }

    async fn hello(&mut self) -> HelloRes {
        self.send(Envelope::request(
            amaretto_proto::client::HELLO,
            1,
            None,
            serde_json::to_value(HelloReq {
                protocol: amaretto_proto::PROTOCOL_VERSION,
                client: "fake-amaretto-test".to_owned(),
            })
            .expect("hello body"),
        ))
        .await;
        let reply = self.next("hello reply").await;
        assert_eq!(reply.t, "reply");
        assert_eq!(reply.id, Some(1));
        assert_eq!(reply.body["ok"], serde_json::json!(true));
        serde_json::from_value(reply.body["result"].clone()).expect("hello result")
    }

    async fn request(
        &mut self,
        id: u64,
        wire_type: &str,
        sid: Option<&str>,
        body: serde_json::Value,
    ) -> Envelope {
        self.send(Envelope::request(
            wire_type,
            id,
            sid.map(ToOwned::to_owned),
            body,
        ))
        .await;
        loop {
            let frame = self.next("reply").await;
            if frame.t == "reply" && frame.id == Some(id) {
                return frame;
            }
        }
    }

    async fn attach(&mut self, sid: &str, replay_limit: u64) -> SessionAttachRes {
        let reply = self
            .request(
                10,
                amaretto_proto::client::SESSION_ATTACH,
                Some(sid),
                serde_json::to_value(SessionAttachReq {
                    replay_limit,
                    env: std::collections::HashMap::new(),
                })
                .expect("attach body"),
            )
            .await;
        assert_eq!(reply.body["ok"], serde_json::json!(true), "{reply:?}");
        serde_json::from_value(reply.body["result"].clone()).expect("attach result")
    }
}

impl Drop for TestClient {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

fn approval_prompt() -> Prompt {
    Prompt {
        prompt_id: "p-0000000000000001".to_owned(),
        tool_call_id: "toolu_1".to_owned(),
        title: "Run shell command?".to_owned(),
        detail: "rm -r build".to_owned(),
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

fn test_status() -> Status {
    Status {
        provider: "fake".to_owned(),
        model: "test-model".to_owned(),
        permission_mode: "ask".to_owned(),
        context_tokens: 10,
        context_limit: 1000,
        cost_usd: None,
        input_tokens_total: 10,
        output_tokens_total: 5,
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

async fn daemon_with(session: SessionScenario) -> (FakeDaemon, TestClient) {
    let scenario = Scenario::default().with_session(session);
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let mut client = TestClient::connect(daemon.socket_path()).await;
    let hello = client.hello().await;
    assert_eq!(hello.protocol, amaretto_proto::PROTOCOL_VERSION);
    (daemon, client)
}

#[tokio::test]
async fn hello_handshake_reports_the_scenario_daemon() {
    let scenario = Scenario::default().with_daemon("amaretto-daemon/fake-1");
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let mut client = TestClient::connect(daemon.socket_path()).await;
    let hello = client.hello().await;
    assert_eq!(hello.daemon, "amaretto-daemon/fake-1");
    daemon.shutdown().await;
}

#[tokio::test]
async fn wrong_protocol_is_refused() {
    let daemon = FakeDaemon::start_default().await.expect("bind fake");
    let mut client = TestClient::connect(daemon.socket_path()).await;
    client
        .send(Envelope::request(
            amaretto_proto::client::HELLO,
            1,
            None,
            serde_json::to_value(HelloReq {
                protocol: 99,
                client: "fake-amaretto-test".to_owned(),
            })
            .expect("hello body"),
        ))
        .await;
    let reply = client.next("protocol mismatch reply").await;
    assert_eq!(reply.body["ok"], serde_json::json!(false));
    assert_eq!(reply.body["error"]["code"], "protocol_mismatch");
    daemon.shutdown().await;
}

#[tokio::test]
async fn attach_reply_carries_snapshot_in_seq_order() {
    let session = SessionScenario::new(session_meta("s-1"))
        .event(user_message_event(1, "hello"))
        .event(assistant_message_event(2, "hi there"))
        .prompt(approval_prompt())
        .status(test_status())
        .commands(vec![CommandInfo {
            name: "status".to_owned(),
            args: String::new(),
            description: "Show status".to_owned(),
            hidden: false,
        }]);
    let (daemon, mut client) = daemon_with(session).await;
    let attach = client.attach("s-1", 10).await;
    assert_eq!(attach.session.id, "s-1");
    assert_eq!(attach.session.last_seq, 2);
    let seqs: Vec<i64> = attach.events.iter().map(|e| e.seq).collect();
    assert_eq!(seqs, vec![1, 2]);
    assert_eq!(
        attach.prompt.expect("prompt").prompt_id,
        "p-0000000000000001"
    );
    assert_eq!(attach.status.expect("status").model, "test-model");
    assert_eq!(attach.commands.len(), 1);
    assert_eq!(attach.commands[0].name, "status");

    let limited = client.attach("s-1", 1).await;
    assert_eq!(limited.events.len(), 1);
    assert_eq!(limited.events[0].seq, 2);
    daemon.shutdown().await;
}

#[tokio::test]
async fn input_round_trip_replies_then_streams_the_turn() {
    let session = SessionScenario::new(session_meta("s-1"));
    let (daemon, mut client) = daemon_with(session).await;
    drop(client.attach("s-1", 0).await);

    client
        .send(Envelope::request(
            amaretto_proto::client::SESSION_INPUT,
            20,
            Some("s-1".to_owned()),
            serde_json::to_value(SessionInputReq {
                text: "hello fake".to_owned(),
                attachments: Vec::new(),
            })
            .expect("input body"),
        ))
        .await;

    let reply = client.next("input reply").await;
    assert_eq!(reply.t, "reply");
    assert_eq!(reply.id, Some(20));
    assert_eq!(reply.body["ok"], serde_json::json!(true));

    let running = client.next("running state").await;
    assert_eq!(running.t, amaretto_proto::client::STATE);

    let mut kinds = Vec::new();
    let mut assistant_text = String::new();
    for _ in 0..4 {
        let frame = client.next("turn events").await;
        assert_eq!(frame.t, amaretto_proto::client::EVENT);
        let notif: EventNotif = serde_json::from_value(frame.body).expect("event body");
        kinds.push(notif.event.kind.clone());
        if notif.event.kind == amaretto_proto::events::ASSISTANT_MESSAGE {
            let payload: AssistantMessagePayload =
                serde_json::from_value(notif.event.payload).expect("assistant payload");
            for block in payload.content {
                if let amaretto_proto::events::IrBlock::Text { text } = block {
                    assistant_text = text;
                }
            }
        }
    }
    assert_eq!(
        kinds,
        vec![
            amaretto_proto::events::USER_MESSAGE,
            amaretto_proto::events::TURN_STARTED,
            amaretto_proto::events::ASSISTANT_MESSAGE,
            amaretto_proto::events::TURN_ENDED,
        ]
    );
    assert_eq!(assistant_text, "echo: hello fake");

    let idle = client.next("idle state").await;
    assert_eq!(idle.t, amaretto_proto::client::STATE);

    let received = daemon.received_of_type(amaretto_proto::client::SESSION_INPUT);
    assert_eq!(received.len(), 1);
    daemon.shutdown().await;
}

#[tokio::test]
async fn first_respond_wins_across_two_clients() {
    let session = SessionScenario::new(session_meta("s-1")).prompt(approval_prompt());
    let (daemon, mut first) = daemon_with(session).await;
    drop(first.attach("s-1", 0).await);
    let mut second = TestClient::connect(daemon.socket_path()).await;
    drop(second.hello().await);
    drop(second.attach("s-1", 0).await);

    let respond_body = |choice: &str| {
        serde_json::to_value(SessionRespondReq {
            prompt_id: "p-0000000000000001".to_owned(),
            choice: choice.to_owned(),
            text: None,
            answers: Vec::new(),
        })
        .expect("respond body")
    };

    let reply1 = first
        .request(
            30,
            amaretto_proto::client::SESSION_RESPOND,
            Some("s-1"),
            respond_body("approve_once"),
        )
        .await;
    let res1: SessionRespondRes =
        serde_json::from_value(reply1.body["result"].clone()).expect("respond result");
    assert!(res1.accepted, "first response must win");

    let reply2 = second
        .request(
            31,
            amaretto_proto::client::SESSION_RESPOND,
            Some("s-1"),
            respond_body("deny"),
        )
        .await;
    let res2: SessionRespondRes =
        serde_json::from_value(reply2.body["result"].clone()).expect("respond result");
    assert!(!res2.accepted, "second response must lose");

    // The first client drains the resolution broadcast. (The
    // second client's request helper already consumed and dropped
    // frames ahead of its reply, which is fine: the broadcast is
    // not asserted on that side.)
    let mut seen = Vec::new();
    for _ in 0..8 {
        let frame = first.next("prompt.resolved").await;
        seen.push(frame.t.clone());
        if frame.t == amaretto_proto::client::PROMPT_RESOLVED {
            break;
        }
    }
    assert!(
        seen.contains(&amaretto_proto::client::PROMPT_RESOLVED.to_owned()),
        "first client should see prompt.resolved, saw {seen:?}"
    );
    daemon.shutdown().await;
}

#[tokio::test]
async fn scripted_notifications_arrive_in_order() {
    let session = SessionScenario::new(session_meta("s-1"));
    let (daemon, mut client) = daemon_with(session).await;
    drop(client.attach("s-1", 0).await);

    daemon.broadcast_notice("s-1", NoticeLevel::Info, "first");
    daemon.broadcast_status("s-1", test_status());
    daemon.broadcast_live(
        "s-1",
        &LiveFrame::Activity {
            text: Some("working".to_owned()),
        },
    );
    daemon.broadcast_prompt_resolved("s-1", "p-0000000000000001", "deny");

    let mut order = Vec::new();
    for _ in 0..4 {
        order.push(client.next("scripted notification").await.t);
    }
    assert_eq!(
        order,
        vec![
            amaretto_proto::client::NOTICE,
            amaretto_proto::client::STATUS,
            amaretto_proto::client::LIVE,
            amaretto_proto::client::PROMPT_RESOLVED,
        ]
    );
    daemon.shutdown().await;
}

#[tokio::test]
async fn silent_input_stays_open_until_interrupt() {
    let scenario = Scenario::default()
        .with_session(SessionScenario::new(session_meta("s-1")))
        .with_input_reply(fake_amaretto::InputReply::Silent);
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let mut client = TestClient::connect(daemon.socket_path()).await;
    drop(client.hello().await);
    drop(client.attach("s-1", 0).await);

    let reply = client
        .request(
            40,
            amaretto_proto::client::SESSION_INPUT,
            Some("s-1"),
            serde_json::to_value(SessionInputReq {
                text: "hang around".to_owned(),
                attachments: Vec::new(),
            })
            .expect("input body"),
        )
        .await;
    assert_eq!(reply.body["ok"], serde_json::json!(true));

    // Drain state + user-message + turn-started, then interrupt.
    for _ in 0..3 {
        let _frame = client.next("open turn frames").await;
    }
    let reply = client
        .request(
            41,
            amaretto_proto::client::SESSION_INTERRUPT,
            Some("s-1"),
            serde_json::json!({}),
        )
        .await;
    assert_eq!(reply.body["ok"], serde_json::json!(true));

    let ended = client.next("interrupted turn-ended").await;
    assert_eq!(ended.t, amaretto_proto::client::EVENT);
    let notif: EventNotif = serde_json::from_value(ended.body).expect("event body");
    assert_eq!(notif.event.kind, amaretto_proto::events::TURN_ENDED);
    assert_eq!(notif.event.payload["reason"], "interrupted");
    daemon.shutdown().await;
}

#[tokio::test]
async fn create_list_fork_and_status() {
    let scenario = Scenario::default()
        .with_session(
            SessionScenario::new(session_meta("s-1"))
                .event(user_message_event(1, "hello"))
                .event(fake_amaretto::turn_started_event(2, "t-1"))
                .event(assistant_message_event(3, "hi"))
                .event(fake_amaretto::turn_ended_event(4, "t-1", "end_turn")),
        )
        .with_model(ModelStatus {
            model_ref: "fake/test-model".to_owned(),
            autocompact_at_tokens: Some(400_000),
            prompt_caching: true,
            vision: true,
            pdf: false,
            variants: Vec::new(),
        })
        .with_provider(ProviderStatus {
            name: "fake".to_owned(),
            auth_configured: true,
        });
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let mut client = TestClient::connect(daemon.socket_path()).await;
    drop(client.hello().await);

    let created = client
        .request(
            50,
            amaretto_proto::client::SESSION_CREATE,
            None,
            serde_json::to_value(SessionCreateReq {
                cwd: "/tmp/fake-amaretto".to_owned(),
                model: None,
                profile: None,
                env: std::collections::HashMap::new(),
            })
            .expect("create body"),
        )
        .await;
    let created: SessionCreateRes =
        serde_json::from_value(created.body["result"].clone()).expect("create result");
    assert_ne!(created.session.id, "s-1");

    let listed = client
        .request(
            51,
            amaretto_proto::client::SESSION_LIST,
            None,
            serde_json::to_value(SessionListReq {
                cwd: None,
                limit: 100,
                parent: None,
                include_children: false,
                include_archived: false,
            })
            .expect("list body"),
        )
        .await;
    let listed: SessionListRes =
        serde_json::from_value(listed.body["result"].clone()).expect("list result");
    assert_eq!(listed.sessions.len(), 2);

    let forked = client
        .request(
            52,
            fake_amaretto::SESSION_FORK,
            None,
            serde_json::to_value(SessionForkReq {
                sid: "s-1".to_owned(),
                at_seq: None,
            })
            .expect("fork body"),
        )
        .await;
    let forked: SessionForkRes =
        serde_json::from_value(forked.body["result"].clone()).expect("fork result");
    assert_eq!(forked.session.forked_from.expect("forked_from").sid, "s-1");
    assert_eq!(forked.session.last_seq, 4);

    let status = client
        .request(
            53,
            amaretto_proto::client::DAEMON_STATUS,
            None,
            serde_json::json!({}),
        )
        .await;
    let status: DaemonStatusRes =
        serde_json::from_value(status.body["result"].clone()).expect("status result");
    assert_eq!(status.models.len(), 1);
    assert_eq!(status.models[0].model_ref, "fake/test-model");
    assert_eq!(status.providers.len(), 1);
    assert!(status.providers[0].auth_configured);
    daemon.shutdown().await;
}

/// A 1x1 PNG, the fixture the real daemon's media tests use.
const PNG_1X1: &[u8] = &[
    0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, b'I', b'H', b'D', b'R',
    0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00, 0x00, 0x1f, 0x15, 0xc4,
    0x89,
];

fn b64(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::prelude::BASE64_STANDARD.encode(bytes)
}

#[tokio::test]
async fn blob_upload_round_trip_sniffs_and_reports_image() {
    let daemon = FakeDaemon::start_default().await.expect("bind fake");
    let mut client = TestClient::connect(daemon.socket_path()).await;
    drop(client.hello().await);

    // Oversize declarations are refused with too_large.
    let too_big = client
        .request(
            60,
            fake_amaretto::BLOB_BEGIN,
            None,
            serde_json::json!({"size": fake_amaretto::UPLOAD_MAX_BYTES + 1, "media_type": "image/png", "name": "x.png"}),
        )
        .await;
    assert_eq!(
        too_big.body["error"]["code"],
        serde_json::json!("too_large"),
        "{too_big:?}"
    );

    let begin = client
        .request(
            61,
            fake_amaretto::BLOB_BEGIN,
            None,
            serde_json::json!({"size": PNG_1X1.len(), "media_type": "application/octet-stream", "name": "pixel.png"}),
        )
        .await;
    let begin: amaretto_proto::client::BlobBeginRes =
        serde_json::from_value(begin.body["result"].clone()).expect("begin result");

    // Out-of-order chunks are bad requests.
    let bad_offset = client
        .request(
            62,
            fake_amaretto::BLOB_APPEND,
            None,
            serde_json::json!({"upload_id": begin.upload_id, "offset": 5, "data": b64(PNG_1X1)}),
        )
        .await;
    assert_eq!(
        bad_offset.body["error"]["code"],
        serde_json::json!("bad_request"),
        "{bad_offset:?}"
    );

    // Committing early is incomplete.
    let early = client
        .request(
            63,
            fake_amaretto::BLOB_COMMIT,
            None,
            serde_json::json!({"upload_id": begin.upload_id}),
        )
        .await;
    assert_eq!(
        early.body["error"]["code"],
        serde_json::json!("bad_request"),
        "{early:?}"
    );

    let appended = client
        .request(
            64,
            fake_amaretto::BLOB_APPEND,
            None,
            serde_json::json!({"upload_id": begin.upload_id, "offset": 0, "data": b64(PNG_1X1)}),
        )
        .await;
    let appended: amaretto_proto::client::BlobAppendRes =
        serde_json::from_value(appended.body["result"].clone()).expect("append result");
    assert_eq!(appended.received, PNG_1X1.len() as u64);

    let committed = client
        .request(
            65,
            fake_amaretto::BLOB_COMMIT,
            None,
            serde_json::json!({"upload_id": begin.upload_id}),
        )
        .await;
    let committed: amaretto_proto::client::BlobCommitRes =
        serde_json::from_value(committed.body["result"].clone()).expect("commit result");
    assert!(committed.handle.starts_with("b-"), "{}", committed.handle);
    assert_eq!(committed.size, PNG_1X1.len() as i64);
    assert_eq!(committed.media_type, "image/png");
    let image = committed.image.expect("image dimensions");
    assert_eq!((image.width, image.height), (1, 1));

    // Abort drops an upload; later appends then miss it.
    let begin2 = client
        .request(
            66,
            fake_amaretto::BLOB_BEGIN,
            None,
            serde_json::json!({"size": 1, "media_type": "image/png", "name": "y.png"}),
        )
        .await;
    let begin2: amaretto_proto::client::BlobBeginRes =
        serde_json::from_value(begin2.body["result"].clone()).expect("begin2 result");
    let aborted = client
        .request(
            67,
            fake_amaretto::BLOB_ABORT,
            None,
            serde_json::json!({"upload_id": begin2.upload_id}),
        )
        .await;
    assert_eq!(aborted.body["ok"], serde_json::json!(true), "{aborted:?}");
    let gone = client
        .request(
            68,
            fake_amaretto::BLOB_APPEND,
            None,
            serde_json::json!({"upload_id": begin2.upload_id, "offset": 0, "data": b64(&[1])}),
        )
        .await;
    assert_eq!(
        gone.body["error"]["code"],
        serde_json::json!("not_found"),
        "{gone:?}"
    );
    daemon.shutdown().await;
}

#[tokio::test]
async fn compact_command_commits_a_compaction_event() {
    let scenario = Scenario::default().with_session(SessionScenario::new(session_meta("s-1")));
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let mut client = TestClient::connect(daemon.socket_path()).await;
    drop(client.hello().await);
    drop(client.attach("s-1", 0).await);

    let reply = client
        .request(
            70,
            amaretto_proto::client::SESSION_COMMAND,
            Some("s-1"),
            serde_json::json!({"text": "/compact"}),
        )
        .await;
    assert_eq!(reply.body["ok"], serde_json::json!(true), "{reply:?}");
    let frame = client.next("compaction event").await;
    assert_eq!(frame.t, amaretto_proto::client::EVENT);
    let notif: EventNotif = serde_json::from_value(frame.body).expect("event notif");
    assert_eq!(notif.event.kind, amaretto_proto::events::COMPACTION);

    let attached = client.attach("s-1", 10).await;
    assert_eq!(attached.events.len(), 1);
    assert_eq!(attached.events[0].kind, amaretto_proto::events::COMPACTION);
    daemon.shutdown().await;
}

#[tokio::test]
async fn list_filters_children_by_parent_and_kind() {
    let mut child = session_meta("s-child");
    child.parent_id = Some("s-1".to_owned());
    child.kind = "subagent".to_owned();
    let scenario = Scenario::default()
        .with_session(SessionScenario::new(session_meta("s-1")))
        .with_session(SessionScenario::new(child));
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let mut client = TestClient::connect(daemon.socket_path()).await;
    drop(client.hello().await);

    let roots = client
        .request(
            80,
            amaretto_proto::client::SESSION_LIST,
            None,
            serde_json::to_value(SessionListReq {
                cwd: None,
                limit: 100,
                parent: None,
                include_children: false,
                include_archived: false,
            })
            .expect("list body"),
        )
        .await;
    let roots: SessionListRes =
        serde_json::from_value(roots.body["result"].clone()).expect("roots");
    assert_eq!(roots.sessions.len(), 1);
    assert_eq!(roots.sessions[0].id, "s-1");

    let children = client
        .request(
            81,
            amaretto_proto::client::SESSION_LIST,
            None,
            serde_json::to_value(SessionListReq {
                cwd: None,
                limit: 100,
                parent: Some("s-1".to_owned()),
                include_children: true,
                include_archived: false,
            })
            .expect("list body"),
        )
        .await;
    let children: SessionListRes =
        serde_json::from_value(children.body["result"].clone()).expect("children");
    assert_eq!(children.sessions.len(), 1);
    assert_eq!(children.sessions[0].id, "s-child");
    assert_eq!(children.sessions[0].parent_id.as_deref(), Some("s-1"));
    daemon.shutdown().await;
}

#[tokio::test]
async fn multi_session_attach_over_one_socket_receives_both_sessions() {
    let scenario = Scenario::default()
        .with_session(SessionScenario::new(session_meta("s-1")))
        .with_session(SessionScenario::new(session_meta("s-2")));
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let mut client = TestClient::connect(daemon.socket_path()).await;
    drop(client.hello().await);
    drop(client.attach("s-1", 0).await);
    drop(client.attach("s-2", 0).await);

    let _first = daemon
        .append_event(
            "s-1",
            amaretto_proto::events::USER_MESSAGE,
            serde_json::json!({"content": [{"type": "text", "text": "one"}], "steer": false}),
        )
        .expect("append one");
    let _second = daemon
        .append_event(
            "s-2",
            amaretto_proto::events::USER_MESSAGE,
            serde_json::json!({"content": [{"type": "text", "text": "two"}], "steer": false}),
        )
        .expect("append two");

    let mut seen = Vec::new();
    for _ in 0..2 {
        let frame = client.next("multi-session event").await;
        assert_eq!(frame.t, amaretto_proto::client::EVENT);
        seen.push(frame.sid.clone());
    }
    assert_eq!(seen, vec![Some("s-1".to_owned()), Some("s-2".to_owned())]);
    daemon.shutdown().await;
}

#[tokio::test]
async fn attach_mid_stream_then_stream_reset_replaces_the_snapshot() {
    let session = SessionScenario::new(session_meta("s-1"));
    let (daemon, mut client) = daemon_with(session).await;
    drop(client.attach("s-1", 0).await);
    daemon.broadcast_live(
        "s-1",
        &LiveFrame::StreamDelta {
            block_index: 0,
            block_type: "text".to_owned(),
            text: "first attempt".to_owned(),
            tool_name: None,
            tool_call_id: None,
        },
    );

    let mut second_client = TestClient::connect(daemon.socket_path()).await;
    drop(second_client.hello().await);
    let mid = second_client.attach("s-1", 0).await;
    assert_eq!(mid.live.blocks.len(), 1);
    assert_eq!(mid.live.blocks[0].text, "first attempt");

    daemon.broadcast_live("s-1", &LiveFrame::StreamReset);
    daemon.broadcast_live(
        "s-1",
        &LiveFrame::StreamDelta {
            block_index: 0,
            block_type: "text".to_owned(),
            text: "second".to_owned(),
            tool_name: None,
            tool_call_id: None,
        },
    );
    for _ in 0..3 {
        let frame = client.next("reset live frames").await;
        assert_eq!(frame.t, amaretto_proto::client::LIVE);
    }
    let after = second_client.attach("s-1", 0).await;
    assert_eq!(after.live.blocks.len(), 1);
    assert_eq!(after.live.blocks[0].text, "second");
    daemon.shutdown().await;
}

#[tokio::test]
async fn duplicate_and_out_of_order_script_results_replay_in_seq_order() {
    let session = SessionScenario::new(session_meta("s-1"))
        .event(user_message_event(1, "run"))
        .event(fake_amaretto::script_call_started_event(
            2, "call_1", "scr-1", "sc-a", "read_a", "a",
        ))
        .event(fake_amaretto::script_call_started_event(
            3, "call_1", "scr-1", "sc-b", "read_b", "b",
        ))
        .event(fake_amaretto::script_call_result_event(
            4, "call_1", "scr-1", "sc-b", "read_b", "b done",
        ))
        .event(fake_amaretto::script_call_result_event(
            5, "call_1", "scr-1", "sc-a", "read_a", "a done",
        ))
        .event(fake_amaretto::script_call_result_event(
            6,
            "call_1",
            "scr-1",
            "sc-a",
            "read_a",
            "a done again",
        ));
    let (daemon, mut client) = daemon_with(session).await;
    let attach = client.attach("s-1", 10).await;
    let calls: Vec<String> = attach
        .events
        .iter()
        .filter(|e| e.kind == amaretto_proto::events::SCRIPT_CALL_RESULT)
        .map(|e| e.payload["call_id"].as_str().expect("call id").to_owned())
        .collect();
    assert_eq!(
        calls,
        vec!["sc-b".to_owned(), "sc-a".to_owned(), "sc-a".to_owned()]
    );
    let seqs: Vec<i64> = attach.events.iter().map(|e| e.seq).collect();
    assert_eq!(seqs, vec![1, 2, 3, 4, 5, 6]);
    daemon.shutdown().await;
}

#[tokio::test]
async fn unknown_event_oversized_live_and_error_frame() {
    let session = SessionScenario::new(session_meta("s-1"));
    let (daemon, mut client) = daemon_with(session).await;
    drop(client.attach("s-1", 0).await);

    daemon.append_event("s-1", "future.kind", serde_json::json!({"x": 1}));
    let frame = client.next("unknown event").await;
    let notif: EventNotif = serde_json::from_value(frame.body).expect("event body");
    assert_eq!(notif.event.kind, "future.kind");

    daemon.broadcast_live(
        "s-1",
        &LiveFrame::StreamDelta {
            block_index: 0,
            block_type: "text".to_owned(),
            text: "a".repeat(300 * 1024),
            tool_name: None,
            tool_call_id: None,
        },
    );
    let live_frame = client.next("oversized live").await;
    assert_eq!(live_frame.t, amaretto_proto::client::LIVE);
    let attach = client.attach("s-1", 10).await;
    let text = &attach.live.blocks[0].text;
    assert!(text.starts_with("\u{2026}"));
    assert!(text.len() <= amaretto_proto::live::MAX_BLOCK_TEXT_BYTES + 3);
    assert_eq!(attach.events.len(), 1);
    assert_eq!(attach.events[0].kind, "future.kind");

    daemon.send_error_reply(
        "s-1",
        99,
        amaretto_proto::errors::ErrorCode::Busy,
        "busy now",
    );
    let reply = client.next("error reply").await;
    assert_eq!(reply.id, Some(99));
    assert_eq!(reply.body["error"]["code"], serde_json::json!("busy"));
    daemon.shutdown().await;
}

#[tokio::test]
async fn replay_plus_live_interleaving_then_disconnect_reconnect_replay_window() {
    let session = SessionScenario::new(session_meta("s-1")).event(user_message_event(1, "one"));
    let (daemon, mut client) = daemon_with(session).await;
    let attach = client.attach("s-1", 10).await;
    assert_eq!(attach.events.len(), 1);

    daemon.append_event(
        "s-1",
        amaretto_proto::events::USER_MESSAGE,
        serde_json::json!({"content": [{"type": "text", "text": "two"}], "steer": false}),
    );
    daemon.broadcast_live(
        "s-1",
        &LiveFrame::Activity {
            text: Some("working".to_owned()),
        },
    );
    daemon.append_event("s-1", amaretto_proto::events::ASSISTANT_MESSAGE, serde_json::json!({"provider": "fake", "model": "test-model", "content": [{"type": "text", "text": "three"}], "stop_reason": "end_turn", "usage": {}, "interrupted": false}));
    let mut order = Vec::new();
    for _ in 0..3 {
        order.push(client.next("interleaved frame").await.t);
    }
    assert_eq!(
        order,
        vec![
            amaretto_proto::client::EVENT,
            amaretto_proto::client::LIVE,
            amaretto_proto::client::EVENT
        ]
    );

    daemon.drop_client_connections();
    let closed = tokio::time::timeout(Duration::from_secs(5), client.frames.recv())
        .await
        .expect("closed watch");
    assert!(
        closed.is_none(),
        "server-side drop must close the client socket"
    );

    daemon.append_event(
        "s-1",
        amaretto_proto::events::USER_MESSAGE,
        serde_json::json!({"content": [{"type": "text", "text": "four"}], "steer": false}),
    );
    daemon.broadcast_live(
        "s-1",
        &LiveFrame::StreamDelta {
            block_index: 0,
            block_type: "text".to_owned(),
            text: "while gone".to_owned(),
            tool_name: None,
            tool_call_id: None,
        },
    );

    let mut reconnected = TestClient::connect(daemon.socket_path()).await;
    drop(reconnected.hello().await);
    let reply = reconnected
        .request(
            10,
            amaretto_proto::client::SESSION_ATTACH,
            Some("s-1"),
            serde_json::json!({"replay_limit": 10, "from_seq": 3, "env": {}}),
        )
        .await;
    let attach: SessionAttachRes =
        serde_json::from_value(reply.body["result"].clone()).expect("attach result");
    // The daemon ignores a from_seq on attach (it is not in
    // the typed request): replay is the whole recent window,
    // so the reconnect replays everything replay_limit admits.
    let seqs: Vec<i64> = attach.events.iter().map(|e| e.seq).collect();
    assert_eq!(seqs, vec![1, 2, 3, 4]);
    assert_eq!(attach.live.blocks.len(), 1);
    assert_eq!(attach.live.blocks[0].text, "while gone");
    daemon.shutdown().await;
}

#[tokio::test]
async fn history_and_attach_pages_cut_at_the_byte_budget() {
    let session = SessionScenario::new(session_meta("s-1"));
    let (daemon, mut client) = daemon_with(session).await;
    // Eight ~1 MiB events: count paging alone would return all
    // eight in one page, the real daemon's 6 MiB budget does not.
    for _ in 0..8 {
        daemon.append_event(
            "s-1",
            amaretto_proto::events::USER_MESSAGE,
            serde_json::json!({"content": [{"type": "text", "text": "x".repeat(1024 * 1024)}], "steer": false}),
        );
    }
    let reply = client
        .request(
            20,
            amaretto_proto::client::SESSION_HISTORY,
            Some("s-1"),
            serde_json::to_value(SessionHistoryReq {
                direction: HistoryDirection::Newer,
                cursor: None,
                limit: 500,
            })
            .expect("history body"),
        )
        .await;
    assert_eq!(reply.body["ok"], serde_json::json!(true), "{reply:?}");
    let page: SessionHistoryRes =
        serde_json::from_value(reply.body["result"].clone()).expect("history result");
    assert!(page.has_more, "a page cut for size must say more remain");
    assert!(
        page.events.len() < 8,
        "the byte budget cuts before the count limit: {} events",
        page.events.len()
    );
    assert!(
        serde_json::to_string(&page.events)
            .expect("page serializes")
            .len()
            <= 6 * 1024 * 1024,
        "the page fits the 6 MiB budget"
    );
    assert_eq!(page.events.first().expect("first event").seq, 1);

    let attach = client.attach("s-1", 2000).await;
    assert!(
        attach.events.len() < 8,
        "attach drops the oldest replay past the budget: {} events",
        attach.events.len()
    );
    assert!(
        attach.events.first().expect("first kept event").seq > 1,
        "the dropped events are the oldest ones"
    );
    let notice = client.next("attach drop notice").await;
    assert_eq!(notice.t, amaretto_proto::client::NOTICE);
    assert!(
        notice.body["text"]
            .as_str()
            .expect("notice text")
            .contains("older history not shown"),
        "{notice:?}"
    );
    daemon.shutdown().await;
}

#[tokio::test]
async fn older_history_byte_budget_keeps_page_adjacent_to_cursor() {
    let session = SessionScenario::new(session_meta("s-1"));
    let (daemon, mut client) = daemon_with(session).await;
    for _ in 0..8 {
        daemon.append_event(
            "s-1",
            amaretto_proto::events::USER_MESSAGE,
            serde_json::json!({"content": [{"type": "text", "text": "x".repeat(1024 * 1024)}], "steer": false}),
        );
    }
    // Older below cursor 9 (past the end): page must end at seq 8,
    // contiguous with the cursor, not skip the newest events.
    let reply = client
        .request(
            21,
            amaretto_proto::client::SESSION_HISTORY,
            Some("s-1"),
            serde_json::to_value(SessionHistoryReq {
                direction: HistoryDirection::Older,
                cursor: Some(9),
                limit: 500,
            })
            .expect("history body"),
        )
        .await;
    let page: SessionHistoryRes =
        serde_json::from_value(reply.body["result"].clone()).expect("history result");
    assert!(page.has_more);
    assert!(page.events.len() < 8);
    assert_eq!(
        page.events.last().expect("last event").seq,
        8,
        "page stays adjacent to cursor"
    );
    daemon.shutdown().await;
}

#[tokio::test]
async fn wait_shutdown_resolves_after_request_and_stops_established_clients() {
    let session = SessionScenario::new(session_meta("s-1"));
    let (daemon, mut client) = daemon_with(session).await;
    drop(client.attach("s-1", 0).await);
    daemon.request_shutdown();
    tokio::time::timeout(Duration::from_secs(5), daemon.wait_shutdown())
        .await
        .expect("wait_shutdown after request_shutdown resolves");
    // Established connection is closed by shutdown.
    let closed = tokio::time::timeout(Duration::from_secs(5), client.frames.recv()).await;
    assert!(
        matches!(closed, Ok(None)),
        "established client connection closed: {closed:?}"
    );
    daemon.shutdown().await;
}

#[tokio::test]
async fn jobs_output_huge_limit_and_tail_and_detach_output() {
    let session = SessionScenario::new(session_meta("s-1"))
        .job(fake_amaretto::running_shell_job("7", "echo hi"))
        .job_output("7", "x".repeat(100) + "tail-end");
    let (daemon, mut client) = daemon_with(session).await;
    // Huge limit must not panic.
    let reply = client
        .request(
            30,
            amaretto_proto::client::SESSION_JOBS_OUTPUT,
            Some("s-1"),
            serde_json::json!({"id": "7", "offset": 0, "limit": u64::MAX}),
        )
        .await;
    assert_eq!(reply.body["ok"], serde_json::json!(true), "{reply:?}");
    let data = reply.body["result"]["data"].as_str().expect("data");
    assert_eq!(data.len(), 108);
    // Tail: omitted offset with tail_bytes 8 returns last 8 bytes.
    let reply = client
        .request(
            31,
            amaretto_proto::client::SESSION_JOBS_OUTPUT,
            Some("s-1"),
            serde_json::json!({"id": "7", "tail_bytes": 8}),
        )
        .await;
    assert_eq!(reply.body["result"]["data"], serde_json::json!("tail-end"));
    assert_eq!(
        reply.body["result"]["dropped_before"],
        serde_json::json!(100)
    );
    // Detach renames id; output must follow.
    let reply = client
        .request(
            32,
            amaretto_proto::client::SESSION_JOBS_DETACH,
            Some("s-1"),
            serde_json::json!({"id": "7"}),
        )
        .await;
    assert_eq!(reply.body["ok"], serde_json::json!(true), "{reply:?}");
    let new_id = reply.body["result"]["id"]
        .as_str()
        .expect("new id")
        .to_owned();
    assert!(new_id.starts_with('p'));
    let reply = client
        .request(
            33,
            amaretto_proto::client::SESSION_JOBS_OUTPUT,
            Some("s-1"),
            serde_json::json!({"id": new_id, "offset": 0}),
        )
        .await;
    assert_eq!(
        reply.body["result"]["data"].as_str().expect("data").len(),
        108
    );
    daemon.shutdown().await;
}
