//! Streamed amaretto content and live status through the fake Amaretto
//! daemon: streamed parts land in the transcript as identified rows, a
//! committed message replaces its streamed entry without duplicating it,
//! activity and task activity ride the live snapshot, and a turn ending
//! clears the live state.

#![cfg(unix)]

use std::sync::Arc;
use std::time::Duration;

use amaretto_proto::client::ViewFrame;
use amaretto_proto::live::LiveFrame;
use backend_amaretto::AmarettoConnector;
use fake_amaretto::assistant_message_event;
use fake_amaretto::session_meta;
use fake_amaretto::turn_ended_event;
use fake_amaretto::turn_started_event;
use fake_amaretto::user_message_event;
use fake_amaretto::FakeDaemon;
use fake_amaretto::Scenario;
use fake_amaretto::SessionScenario;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use projection::ItemKind;
use runtime::ConnectionStatus;
use runtime::ServerCommand;
use runtime::ServerSnapshot;
use runtime::SupervisorConfig;
use tokio::sync::watch;

const PARENT: &str = "ses_live_parent";

#[path = "support/wait.rs"]
mod wait;

fn key(server: ServerId) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(PARENT).expect("session id"))
}

async fn wait_snapshot(
    updates: &mut watch::Receiver<Arc<ServerSnapshot>>,
    ready: impl Fn(&ServerSnapshot) -> bool,
) -> Arc<ServerSnapshot> {
    wait::wait_watch(
        updates,
        Duration::from_secs(15),
        |value| ready(value),
        |snapshot| {
            format!(
                "timed out waiting for snapshot: live={:?} error={:?}",
                snapshot.live, snapshot.last_error
            )
        },
    )
    .await
}

/// Counts transcript rows of one kind whose inline body equals `body`.
fn count_rows(items: &projection::TranscriptRows, kind: ItemKind, body: &str) -> usize {
    items
        .iter()
        .filter(|item| item.kind == kind && item.body == body)
        .count()
}

/// Counts running-tool output bodies equal to `body`, whether the tool is a
/// standalone row or a child folded into a tool group.
fn count_tool_output(items: &projection::TranscriptRows, body: &str) -> usize {
    items
        .iter()
        .map(|item| {
            let standalone =
                usize::from(item.kind == ItemKind::Tool && item.body.trim_end() == body.trim_end());
            standalone
                + item
                    .children
                    .iter()
                    .filter(|child| child.body.trim_end() == body.trim_end())
                    .count()
        })
        .sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streamed_amaretto_content_lands_in_transcript_and_live_status_clears_at_turn_end() {
    let scenario = Scenario::default().with_session(
        SessionScenario::new(session_meta(PARENT))
            .event(turn_started_event(1, "t-1"))
            .event(user_message_event(2, "hello"))
            .event(assistant_message_event(3, "answer"))
            .event(turn_ended_event(4, "t-1", "end_turn")),
    );
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let server = ServerId::new();
    let session = key(server);
    let handle = runtime::spawn(SupervisorConfig {
        server,
        connection: runtime::ConnectionSpec {
            connector: Arc::new(AmarettoConnector::new(daemon.socket_path().to_path_buf()))
                as Arc<dyn harness_api::Connector>,
        },
        initial_session: Some(session.clone()),
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    });
    let mut updates = handle.subscribe();
    wait_snapshot(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;
    let mut view = handle
        .subscribe_session(session.clone())
        .await
        .expect("session view");

    // Teach the adapter a running turn, then broadcast every live frame
    // kind plus a text command view, in order.
    daemon.broadcast_event(PARENT, &turn_started_event(80, "t-live"));
    daemon.broadcast_live(
        PARENT,
        &LiveFrame::Activity {
            text: Some("thinking".to_owned()),
        },
    );
    daemon.broadcast_live(
        PARENT,
        &LiveFrame::StreamStart {
            message_id: Some("msg_live".to_owned()),
        },
    );
    daemon.broadcast_live(
        PARENT,
        &LiveFrame::StreamDelta {
            block_index: 0,
            block_type: "text".to_owned(),
            text: "Hel".to_owned(),
            tool_name: None,
            tool_call_id: None,
        },
    );
    daemon.broadcast_live(
        PARENT,
        &LiveFrame::StreamDelta {
            block_index: 1,
            block_type: "thinking".to_owned(),
            text: "rea".to_owned(),
            tool_name: None,
            tool_call_id: None,
        },
    );
    daemon.broadcast_live(
        PARENT,
        &LiveFrame::StreamDelta {
            block_index: 2,
            block_type: "tool_use".to_owned(),
            text: "{\"pa".to_owned(),
            tool_name: Some("read_file".to_owned()),
            tool_call_id: Some("toolu_1".to_owned()),
        },
    );
    daemon.broadcast_live(
        PARENT,
        &LiveFrame::StreamDelta {
            block_index: 0,
            block_type: "text".to_owned(),
            text: "lo".to_owned(),
            tool_name: None,
            tool_call_id: None,
        },
    );
    daemon.broadcast_live(
        PARENT,
        &LiveFrame::TaskActivity {
            task: "bg1".to_owned(),
            text: Some("running".to_owned()),
        },
    );
    daemon.broadcast_view(
        PARENT,
        &ViewFrame {
            kind: "text".to_owned(),
            title: "Command output".to_owned(),
            body: "hello-out".to_owned(),
            meta: serde_json::json!({"exit": 0}),
        },
    );

    // (a) While streaming, the streamed text is one assistant entry in the
    // published transcript and the reasoning is its own entry. Tool output
    // follows the committed call, as the daemon orders it, so it is not
    // expected here.
    let streaming = |snapshot: &ServerSnapshot| -> bool {
        snapshot.active.as_ref().is_some_and(|active| {
            count_rows(&active.items, ItemKind::AssistantText, "Hello") == 1
                && count_rows(&active.items, ItemKind::Reasoning, "rea") == 1
        }) && snapshot.live.as_ref().is_some_and(|live| {
            live.turn.as_deref() == Some("t-live")
                && live.command_outputs.len() == 1
                && live.task_activities.len() == 1
        })
    };
    let snapshot = wait::wait_watch(
        &mut updates,
        Duration::from_secs(15),
        |snapshot| streaming(snapshot),
        |snapshot| {
            let rows: Vec<(ItemKind, String)> = snapshot
                .active
                .as_ref()
                .map(|active| {
                    active
                        .items
                        .iter()
                        .map(|item| (item.kind, item.body.clone()))
                        .collect()
                })
                .unwrap_or_default();
            format!(
                "streaming not visible: rows={rows:?} live={:?}",
                snapshot.live
            )
        },
    )
    .await;
    let live = snapshot.live.clone().expect("live state");
    assert_eq!(live.activity.as_deref(), Some("thinking"));
    assert_eq!(live.task_activities[0].task, "bg1");
    assert_eq!(live.task_activities[0].text, "running");
    let output = &live.command_outputs[0];
    assert_eq!(output.kind, harness_api::CommandOutputKind::Text);
    assert_eq!(output.title, "Command output");
    assert_eq!(output.body, "hello-out");
    assert!(matches!(output.meta, harness_api::DataValue::Object(_)));
    assert!(snapshot.live_revision > 0);
    let items = &snapshot.active.clone().expect("active").items;
    assert_eq!(
        count_rows(items, ItemKind::AssistantText, "Hello"),
        1,
        "streamed text must be one transcript entry while streaming"
    );

    // The subscribed session view carries the same live status.
    wait::wait_watch(
        &mut view,
        Duration::from_secs(15),
        |current| {
            current.live.as_ref().is_some_and(|live| {
                live.activity.as_deref() == Some("thinking") && live.command_outputs.len() == 1
            })
        },
        |current| format!("session view never saw live state: {:?}", current.live),
    )
    .await;

    // (b) The committed assistant message replaces the streamed entry in
    // place: the text is still exactly one transcript entry afterwards.
    // Committed events and live frames reach the runtime separately, so no
    // live frame is a barrier for committed events: the wait below is on
    // the asserted state itself (activity cleared and the output applied).
    // The committed call and its tool-started come first, then the running
    // output for that call, as the daemon orders them.
    let committed = fake_amaretto::event(
        81,
        amaretto_proto::events::ASSISTANT_MESSAGE,
        amaretto_proto::events::AssistantMessagePayload {
            provider: "fake".to_owned(),
            model: "test-model".to_owned(),
            message_id: Some("msg_live".to_owned()),
            content: vec![
                amaretto_proto::events::IrBlock::Text {
                    text: "Hello".to_owned(),
                },
                amaretto_proto::events::IrBlock::ToolCall {
                    id: "toolu_1".to_owned(),
                    name: "read_file".to_owned(),
                    input: serde_json::json!({"path": "a.rs"}),
                    input_raw: None,
                },
            ],
            stop_reason: "end_turn".to_owned(),
            usage: amaretto_proto::events::Usage::default(),
            interrupted: false,
            usage_raw: None,
            request_sha256: None,
            tail_sha256: None,
            request_blob: None,
        },
    );
    daemon.broadcast_event(PARENT, &committed);
    daemon.broadcast_event(
        PARENT,
        &fake_amaretto::event(
            82,
            amaretto_proto::events::TOOL_STARTED,
            amaretto_proto::events::ToolStartedPayload {
                tool_call_id: "toolu_1".to_owned(),
                name: "read_file".to_owned(),
                ui: amaretto_proto::events::ToolStartedUi {
                    subject: None,
                    description: None,
                    title: "Read".to_owned(),
                    summary: "a.rs".to_owned(),
                },
            },
        ),
    );
    daemon.broadcast_live(
        PARENT,
        &LiveFrame::ToolOutput {
            tool_call_id: "toolu_1".to_owned(),
            data: "line1\n".to_owned(),
        },
    );
    daemon.broadcast_live(PARENT, &LiveFrame::Activity { text: None });
    let snapshot = wait_snapshot(&mut updates, |snapshot| {
        snapshot
            .live
            .as_ref()
            .is_some_and(|live| live.activity.is_none())
            && snapshot
                .active
                .as_ref()
                .is_some_and(|a| count_tool_output(&a.items, "line1\n") == 1)
    })
    .await;
    let items = &snapshot.active.clone().expect("active").items;
    assert_eq!(
        count_rows(items, ItemKind::AssistantText, "Hello"),
        1,
        "the committed message must replace the streamed entry, not duplicate it"
    );
    // (c) Running output is the tool's typed output, after its committed call.
    assert_eq!(
        count_tool_output(items, "line1\n"),
        1,
        "rows={:?} live={:?}",
        items
            .iter()
            .map(|i| (
                i.kind,
                i.body.clone(),
                i.children
                    .iter()
                    .map(|c| (c.kind, c.body.clone()))
                    .collect::<Vec<_>>()
            ))
            .collect::<Vec<_>>(),
        snapshot.live
    );
    // (d) Task activity stays on the live snapshot until the turn ends.
    let live = snapshot.live.clone().expect("live state");
    assert_eq!(live.task_activities.len(), 1);
    assert_eq!(live.command_outputs.len(), 1);

    // (d) The turn ending clears the whole live state on both surfaces.
    daemon.broadcast_event(PARENT, &turn_ended_event(90, "t-live", "end_turn"));
    let snapshot = wait_snapshot(&mut updates, |snapshot| snapshot.live.is_none()).await;
    wait::wait_watch(
        &mut view,
        Duration::from_secs(15),
        |current| current.live.is_none(),
        |_| "session view kept live state after turn end".to_owned(),
    )
    .await;
    let items = &snapshot.active.clone().expect("active").items;
    assert_eq!(count_rows(items, ItemKind::AssistantText, "Hello"), 1);
    assert!(items.iter().any(|item| item.body == "answer"));

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    daemon.shutdown().await;
}
