//! Shell inventory reaches the neutral contract from a fake server.

use std::sync::Arc;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use harness_api::ErrorKind;
use harness_api::Feature;
use harness_api::JobBackend;
use harness_api::ShellStatus;
use identity::ConnectionEpoch;
use identity::ServerId;
use transport::ClientLimits;
use transport::ServerEndpoint;
use transport::TransportSecurity;

async fn connection() -> (FakeServer, Arc<dyn harness_api::Connection>) {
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
    (server, connection)
}

#[tokio::test]
async fn listed_and_fetched_shells_keep_final_status_and_exit() {
    let (server, connection) = connection().await;
    assert!(connection.supports(Feature::Shell));
    assert!(connection.supports(Feature::ShellInventory));

    let shells = connection
        .jobs()
        .list_shells("/work")
        .await
        .expect("shell list");
    assert_eq!(shells.len(), 1);
    assert_eq!(shells[0].id, "sh_1");
    assert_eq!(shells[0].status, ShellStatus::Exited);
    assert_eq!(shells[0].command, "echo disposable");
    assert_eq!(shells[0].cwd.as_deref(), Some("/work"));
    assert_eq!(
        shells[0].exit,
        Some(7.0),
        "the final exit survives the read"
    );

    let shell = connection
        .jobs()
        .shell("/work", "sh_1")
        .await
        .expect("shell get");
    assert_eq!(shell, shells[0], "get and list agree on the final record");

    server.shutdown();
}

#[tokio::test]
async fn inventory_reads_do_not_emulate_a_terminal() {
    let (server, connection) = connection().await;

    let shells = connection
        .jobs()
        .list_shells("/work")
        .await
        .expect("shell list");
    let shell = connection
        .jobs()
        .shell("/work", "sh_1")
        .await
        .expect("shell get");
    // The record is metadata only: no screen buffer, cursor or output text.
    // Output stays behind the separate bounded shell-output read, so the
    // inventory must not touch that route at all.
    assert_eq!(shell, shells[0]);
    assert_eq!(
        server.state().lock().await.shell_output_reads,
        0,
        "inventory must not read or emulate shell output"
    );

    server.shutdown();
}

#[tokio::test]
async fn inventory_without_a_job_backend_is_unsupported_not_empty() {
    let unsupported = harness_api::Unsupported;

    let list_error = unsupported
        .list_shells("/work")
        .await
        .expect_err("no shell inventory");
    assert_eq!(list_error.kind, ErrorKind::Incompatible);
    assert!(
        list_error.message.contains("shell inventory"),
        "{list_error}"
    );

    let get_error = unsupported
        .shell("/work", "sh_1")
        .await
        .expect_err("no shell inventory");
    assert_eq!(get_error.kind, ErrorKind::Incompatible);
    assert!(get_error.message.contains("shell inventory"), "{get_error}");
}
