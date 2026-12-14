//! Live and command-output events through the fake Amaretto daemon:
//! each broadcast frame lands, in order, on the snapshots a client
//! reads, never on transcript rows, and a turn ending clears it.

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
use runtime::ConnectionStatus;
use runtime::LiveBlockKind;
use runtime::ServerCommand;
use runtime::ServerSnapshot;
use runtime::SupervisorConfig;
use tokio::sync::watch;

const PARENT: &str = "ses_live_parent";

fn key(server: ServerId) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(PARENT).expect("session id"))
}

async fn wait_snapshot(
    updates: &mut watch::Receiver<Arc<ServerSnapshot>>,
    mut ready: impl FnMut(&ServerSnapshot) -> bool,
) -> Arc<ServerSnapshot> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let snapshot = updates.borrow_and_update().clone();
        if ready(&snapshot) {
            return snapshot;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for snapshot: live={:?} error={:?}",
            snapshot.live,
            snapshot.last_error,
        );
        if updates.changed().await.is_err() {
            panic!("supervisor stopped");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_frames_reach_both_snapshots_in_order_and_clear_at_turn_end() {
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
    daemon.broadcast_live(PARENT, &LiveFrame::StreamStart);
    daemon.broadcast_live(
        PARENT,
        &LiveFrame::StreamDelta {
            block_index: 0,
            block_type: "text".to_owned(),
            text: "Hel".to_owned(),
            tool_name: None,
        },
    );
    daemon.broadcast_live(
        PARENT,
        &LiveFrame::StreamDelta {
            block_index: 1,
            block_type: "thinking".to_owned(),
            text: "rea".to_owned(),
            tool_name: None,
        },
    );
    daemon.broadcast_live(
        PARENT,
        &LiveFrame::StreamDelta {
            block_index: 2,
            block_type: "tool_use".to_owned(),
            text: "{\"pa".to_owned(),
            tool_name: Some("read_file".to_owned()),
        },
    );
    daemon.broadcast_live(
        PARENT,
        &LiveFrame::StreamDelta {
            block_index: 0,
            block_type: "text".to_owned(),
            text: "lo".to_owned(),
            tool_name: None,
        },
    );
    daemon.broadcast_live(
        PARENT,
        &LiveFrame::ToolOutput {
            tool_call_id: "toolu_1".to_owned(),
            data: "line1\n".to_owned(),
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

    let ready = |live: &runtime::LiveState| -> bool {
        live.turn.as_deref() == Some("t-live")
            && live.blocks.len() == 3
            && live.blocks[0].text == "Hello"
            && live.command_outputs.len() == 1
    };
    let snapshot = wait_snapshot(&mut updates, |snapshot| {
        snapshot.live.as_ref().is_some_and(|live| ready(live))
    })
    .await;
    let live = snapshot.live.clone().expect("live state");
    assert_eq!(live.activity.as_deref(), Some("thinking"));
    assert_eq!(
        live.blocks[0].kind,
        LiveBlockKind::Text(harness_api::TextKind::Answer)
    );
    assert_eq!(
        live.blocks[1].kind,
        LiveBlockKind::Text(harness_api::TextKind::Reasoning)
    );
    assert_eq!(live.blocks[1].text, "rea");
    assert_eq!(live.blocks[2].kind, LiveBlockKind::ToolInput);
    assert_eq!(live.blocks[2].tool_name.as_deref(), Some("read_file"));
    assert_eq!(live.blocks[2].text, "{\"pa");
    assert_eq!(live.tool_tails.len(), 1);
    assert_eq!(live.tool_tails[0].tool_call_id, "toolu_1");
    assert_eq!(live.tool_tails[0].tail, "line1\n");
    assert_eq!(live.task_activities.len(), 1);
    assert_eq!(live.task_activities[0].task, "bg1");
    assert_eq!(live.task_activities[0].text, "running");
    let output = &live.command_outputs[0];
    assert_eq!(output.kind, harness_api::CommandOutputKind::Text);
    assert_eq!(output.title, "Command output");
    assert_eq!(output.body, "hello-out");
    assert!(matches!(output.meta, harness_api::DataValue::Object(_)));
    assert!(snapshot.live_revision > 0);
    // Streamed text is not transcript content: committed rows carry the
    // committed answer and never the live fragments.
    let items = &snapshot.active.clone().expect("active").items;
    assert!(items.iter().any(|item| item.body == "answer"));
    assert!(items.iter().all(|item| item.body != "Hello"));

    // The subscribed session view carries the same live state.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let current = view.borrow_and_update().clone();
        if current.live.as_ref().is_some_and(|live| ready(live)) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "session view never saw live state: {:?}",
            current.live
        );
        if view.changed().await.is_err() {
            panic!("session view closed");
        }
    }

    // A stream reset discards the blocks but keeps tool tails, task
    // lines and command output; later deltas rebuild the blocks.
    daemon.broadcast_live(PARENT, &LiveFrame::StreamReset);
    daemon.broadcast_live(
        PARENT,
        &LiveFrame::StreamDelta {
            block_index: 0,
            block_type: "text".to_owned(),
            text: "retry".to_owned(),
            tool_name: None,
        },
    );
    let snapshot = wait_snapshot(&mut updates, |snapshot| {
        snapshot.live.as_ref().is_some_and(|live| {
            live.blocks.len() == 1 && live.blocks[0].text == "retry" && !live.tool_tails.is_empty()
        })
    })
    .await;
    let live = snapshot.live.clone().expect("live state");
    assert_eq!(live.command_outputs.len(), 1);
    assert_eq!(live.task_activities.len(), 1);

    // Clearing the activity line removes only the line.
    daemon.broadcast_live(PARENT, &LiveFrame::Activity { text: None });
    wait_snapshot(&mut updates, |snapshot| {
        snapshot
            .live
            .as_ref()
            .is_some_and(|live| live.activity.is_none() && !live.blocks.is_empty())
    })
    .await;

    // The turn ending clears the whole live state on both surfaces.
    daemon.broadcast_event(PARENT, &turn_ended_event(90, "t-live", "end_turn"));
    wait_snapshot(&mut updates, |snapshot| snapshot.live.is_none()).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        if view.borrow_and_update().live.is_none() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "session view kept live state after turn end"
        );
        if view.changed().await.is_err() {
            panic!("session view closed");
        }
    }

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    daemon.shutdown().await;
}
