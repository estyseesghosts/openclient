//! Service reload reaches the documented route; restart is refused.

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use harness_api::ErrorKind;
use harness_api::Feature;
use identity::ConnectionEpoch;
use identity::ServerId;
use transport::ClientLimits;
use transport::ServerEndpoint;
use transport::TransportSecurity;

#[tokio::test]
async fn reload_reaches_the_documented_route_and_restart_is_refused() {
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

    assert!(connection.supports(Feature::ServiceReload));
    assert!(
        !connection.supports(Feature::ServiceRestart),
        "an external server has no client-initiated restart"
    );
    assert!(
        !connection.service().owns_service(),
        "the OpenCode server runs outside this client"
    );

    connection
        .service()
        .reload_service()
        .await
        .expect("the documented reload route answers");
    assert_eq!(server.state().lock().await.location_reloads, 1);

    let refused = connection
        .service()
        .restart_service()
        .await
        .expect_err("restart is refused");
    assert_eq!(refused.kind, ErrorKind::Incompatible);
    assert!(
        refused.message.contains("external server"),
        "the refusal names the ownership: {}",
        refused.message
    );
    assert!(
        refused.message.contains("restart it where it was started"),
        "the refusal says what to do instead: {}",
        refused.message
    );
    assert_eq!(
        server.state().lock().await.location_reloads,
        1,
        "a refused restart never reloads"
    );
    server.shutdown();
}
