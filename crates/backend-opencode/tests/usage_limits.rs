//! Usage limits reach the neutral report from a fake server.

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use harness_api::Feature;
use identity::ConnectionEpoch;
use identity::ServerId;
use transport::ClientLimits;
use transport::ServerEndpoint;
use transport::TransportSecurity;

#[tokio::test]
async fn a_go_meter_and_a_console_budget_reach_the_neutral_report() {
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
    assert!(connection.supports(Feature::UsageLimits));

    let report = connection
        .inspection()
        .usage_limits("/srv/repo")
        .await
        .expect("usage limits")
        .expect("present limits");
    assert_eq!(report.location.as_deref(), Some("/srv/repo"));
    let account = &report.accounts[0];
    assert_eq!(account.id.as_deref(), Some("ws_1"));
    assert_eq!(account.name.as_deref(), Some("Example"));
    assert_eq!(account.extra["futureWorkspaceField"], true);
    assert_eq!(report.extra["futureTopLevel"]["kept"], true);

    let rolling = account
        .meters
        .iter()
        .find(|meter| meter.kind == "rolling")
        .expect("rolling meter");
    assert_eq!(rolling.used_percent, Some(10.0));
    assert_eq!(rolling.limited, Some(false));

    let budget = account
        .meters
        .iter()
        .find(|meter| meter.kind == "budget")
        .expect("budget meter");
    assert_eq!(budget.label.as_deref(), Some("budget_1"));
    assert_eq!(
        budget.used_percent, None,
        "a budget reports amounts, not a percentage; absent is not zero"
    );
    assert_eq!(budget.extra["limit"].as_f64(), Some(100.0));
    assert_eq!(budget.extra["futureBudgetField"], "kept");

    server.shutdown();
}
