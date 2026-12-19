//! VCS reads reach the neutral contract from a fake server.

use std::sync::Arc;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use harness_api::ErrorKind;
use harness_api::Feature;
use harness_api::InspectionBackend;
use harness_api::VcsFileStatus;
use harness_api::VcsMode;
use harness_api::VcsUntracked;
use identity::ConnectionEpoch;
use identity::ServerId;
use serde_json::json;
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
async fn vcs_reads_reach_the_neutral_contract_and_keep_unknown_fields() {
    let (server, connection) = connection().await;
    assert!(connection.supports(Feature::VcsRead));

    let info = connection
        .inspection()
        .vcs_info("/work")
        .await
        .expect("VCS info");
    assert_eq!(info.provider.as_deref(), Some("git"));
    assert_eq!(info.branch.current.as_deref(), Some("main"));
    assert_eq!(info.branch.default.as_deref(), Some("main"));
    assert_eq!(
        info.branch.extra["futureBranchField"],
        json!({"kept": true}),
        "an unknown branch field must survive the neutral mapping"
    );
    assert_eq!(info.extra["futureInfoField"], json!("kept"));

    let status = connection
        .inspection()
        .vcs_status("/work")
        .await
        .expect("VCS status");
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].file, "src/main.rs");
    assert_eq!(status[0].status, VcsFileStatus::Modified);
    assert_eq!(status[0].extra["futureStatusField"], json!(true));

    let base = connection
        .inspection()
        .vcs_base("/work")
        .await
        .expect("VCS base")
        .expect("the fake server reports a base");
    assert_eq!(base.name, "main");
    assert_eq!(base.reference, "abc123");
    assert_eq!(base.source, harness_api::VcsBaseSource::Default);

    let branches = connection
        .inspection()
        .vcs_branches("/work", Some("feat"), Some(1))
        .await
        .expect("VCS branches");
    assert_eq!(branches, vec!["feature".to_owned()]);

    let diffs = connection
        .inspection()
        .vcs_diff(
            "/work",
            VcsMode::Working,
            None,
            Some(2),
            Some(VcsUntracked::Files),
        )
        .await
        .expect("VCS diff");
    assert_eq!(diffs.len(), 1);
    assert_eq!(diffs[0].file, "src/main.rs");
    assert_eq!(diffs[0].additions, 1);

    server.shutdown();
}

#[tokio::test]
async fn a_harness_without_a_vcs_refuses_instead_of_answering_empty() {
    let unsupported = harness_api::Unsupported;
    let error = unsupported
        .vcs_info("/work")
        .await
        .expect_err("no VCS capability");
    assert_eq!(error.kind, ErrorKind::Incompatible);
    assert!(error.message.contains("VCS info"), "{error}");
}
