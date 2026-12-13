//! Integration tests for the fake daemon itself, over a real
//! Unix socket with the typed proto codec.

use std::time::Duration;

use amaretto_proto::client::CommandInfo;
use amaretto_proto::client::DaemonStatusRes;
use amaretto_proto::client::EventNotif;
use amaretto_proto::client::HelloReq;
use amaretto_proto::client::HelloRes;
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
    let _ = client.attach("s-1", 0).await;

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
    let _ = first.attach("s-1", 0).await;
    let mut second = TestClient::connect(daemon.socket_path()).await;
    let _ = second.hello().await;
    let _ = second.attach("s-1", 0).await;

    let respond_body = |choice: &str| {
        serde_json::to_value(SessionRespondReq {
            prompt_id: "p-0000000000000001".to_owned(),
            choice: choice.to_owned(),
            text: None,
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
    let _ = client.attach("s-1", 0).await;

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
    let _ = client.hello().await;
    let _ = client.attach("s-1", 0).await;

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
        })
        .with_provider(ProviderStatus {
            name: "fake".to_owned(),
            auth_configured: true,
        });
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let mut client = TestClient::connect(daemon.socket_path()).await;
    let _ = client.hello().await;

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
    let _ = client.hello().await;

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
    let _ = client.hello().await;
    let _ = client.attach("s-1", 0).await;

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
    let _ = client.hello().await;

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
