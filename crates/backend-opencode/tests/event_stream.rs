//! Malformed event frames stay on the stream instead of forcing a reconnect.

use std::time::Duration;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use harness_api::ServerChange;
use identity::ConnectionEpoch;
use identity::ServerId;
use serde_json::json;
use transport::ClientLimits;
use transport::ServerEndpoint;
use transport::TransportSecurity;

async fn stream() -> (
    FakeServer,
    Box<dyn harness_api::EventSource>,
) {
    let server = FakeServer::start(FakeConfig::default())
        .await
        .expect("fake server");
    let endpoint = ServerEndpoint::parse(&server.base_url(), TransportSecurity::AllowPlaintext)
        .expect("plain test endpoint");
    let connector =
        backend_opencode::OpenCodeConnector::shared(endpoint, None, ClientLimits::default());
    let connection = connector
        .connect(ServerId::new(), ConnectionEpoch::new(1))
        .expect("connection");
    let mut events = connection.events().await.expect("the event stream opens");
    // The fake server announces the subscription before any scripted frame.
    let connected = next_event(&mut events).await;
    assert_eq!(connected.change, ServerChange::Other);
    (server, events)
}

fn renamed(title: &str) -> serde_json::Value {
    json!({
        "id": format!("evt_{title}"),
        "type": "session.renamed",
        "data": {"sessionID": "ses_shared", "title": title}
    })
}

async fn next_event(events: &mut Box<dyn harness_api::EventSource>) -> harness_api::ServerEvent {
    tokio::time::timeout(Duration::from_secs(2), events.next())
        .await
        .expect("an event in time")
        .expect("an open stream")
        .expect("a healthy stream")
}

#[tokio::test]
async fn a_malformed_frame_between_two_good_ones_keeps_the_stream_open() {
    let (server, mut events) = stream().await;
    server
        .state()
        .emit(renamed("first"))
        .await
        .expect("first event");
    server.state().emit_malformed().await;
    server
        .state()
        .emit(renamed("second"))
        .await
        .expect("second event");

    let first = next_event(&mut events).await;
    assert_eq!(
        first.change,
        ServerChange::SessionRenamed {
            session: identity::SessionId::try_new("ses_shared").expect("session id"),
            title: "first".into(),
        }
    );
    let malformed = next_event(&mut events).await;
    assert!(
        matches!(malformed.change, ServerChange::Undecodable(_)),
        "the malformed frame becomes Undecodable, got {:?}",
        malformed.change
    );
    let second = next_event(&mut events).await;
    assert_eq!(
        second.change,
        ServerChange::SessionRenamed {
            session: identity::SessionId::try_new("ses_shared").expect("session id"),
            title: "second".into(),
        }
    );
    server.shutdown();
}

#[tokio::test]
async fn a_thousand_malformed_frames_in_a_row_stay_bounded() {
    let (server, mut events) = stream().await;
    let frame = "id: evt_bad\nevent: message.part.updated\ndata: {not-json\n\n".to_owned();
    for _ in 0..1_000 {
        server.state().send_frame(frame.clone()).await;
    }
    server
        .state()
        .emit(renamed("after"))
        .await
        .expect("good event after the burst");

    let first = next_event(&mut events).await;
    assert!(
        matches!(first.change, ServerChange::Undecodable(_)),
        "the burst reports one decode failure, got {:?}",
        first.change
    );
    let after = next_event(&mut events).await;
    assert_eq!(
        after.change,
        ServerChange::SessionRenamed {
            session: identity::SessionId::try_new("ses_shared").expect("session id"),
            title: "after".into(),
        }
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), events.next())
            .await
            .is_err(),
        "the remaining malformed frames do not each emit an event"
    );
    server.shutdown();
}
