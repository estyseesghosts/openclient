//! File list and read reach the neutral contract from a fake server.

use std::sync::Arc;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use harness_api::ErrorKind;
use harness_api::Feature;
use harness_api::InspectionBackend;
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
async fn listed_and_read_files_reach_the_neutral_contract() {
    let (server, connection) = connection().await;
    assert!(connection.supports(Feature::FileList));
    assert!(connection.supports(Feature::FileRead));

    let entries = connection
        .inspection()
        .list_files("/work", "src")
        .await
        .expect("file list");
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].path, "src/main.rs");
    assert_eq!(entries[0].kind, "file");
    assert_eq!(entries[1].kind, "directory");

    let file = connection
        .inspection()
        .read_file("/work", "src/main.rs", 1024)
        .await
        .expect("bounded read");
    assert_eq!(file.bytes, b"bytes of src/main.rs");
    assert_eq!(file.len(), file.bytes.len());
    assert_eq!(
        file.content_type.as_deref(),
        Some("application/octet-stream"),
        "the reported content type survives the neutral mapping"
    );

    server.shutdown();
}

#[tokio::test]
async fn an_empty_listing_is_not_the_unsupported_sentinel() {
    let (server, connection) = connection().await;

    let empty = connection
        .inspection()
        .list_files("/work", "empty")
        .await
        .expect("an empty list is a real answer");
    assert!(empty.is_empty());

    let unsupported = harness_api::Unsupported;
    let list_error = unsupported
        .list_files("/work", "src")
        .await
        .expect_err("no file list");
    assert_eq!(list_error.kind, ErrorKind::Incompatible);
    assert!(list_error.message.contains("file list"), "{list_error}");
    let read_error = unsupported
        .read_file("/work", "src/main.rs", 1024)
        .await
        .expect_err("no file read");
    assert_eq!(read_error.kind, ErrorKind::Incompatible);
    assert!(read_error.message.contains("file read"), "{read_error}");

    server.shutdown();
}

#[tokio::test]
async fn traversal_and_oversize_reads_are_refused() {
    let (server, connection) = connection().await;

    for path in ["/etc/passwd", "../secret", "src/../secret"] {
        let refused = connection
            .inspection()
            .read_file("/work", path, 1024)
            .await
            .expect_err("remote paths stay relative and inside the root");
        assert_eq!(refused.kind, ErrorKind::InvalidRequest, "{path}");
    }

    let oversize = connection
        .inspection()
        .read_file("/work", "src/main.rs", 4)
        .await
        .expect_err("an oversize file is refused, not truncated");
    assert!(oversize.too_large, "{oversize}");

    server.shutdown();
}
