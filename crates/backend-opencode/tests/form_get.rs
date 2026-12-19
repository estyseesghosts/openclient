//! One session form reaches the neutral contract by identity.

use std::sync::Arc;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use harness_api::ErrorKind;
use harness_api::Feature;
use harness_api::InteractionBackend;
use identity::ConnectionEpoch;
use identity::FormId;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use serde_json::json;
use transport::ClientLimits;
use transport::ServerEndpoint;
use transport::TransportSecurity;

async fn connection(
    config: FakeConfig,
) -> (FakeServer, ServerId, Arc<dyn harness_api::Connection>) {
    let server = FakeServer::start(config).await.expect("fake server");
    let endpoint = ServerEndpoint::parse(&server.base_url(), TransportSecurity::AllowPlaintext)
        .expect("plain test endpoint");
    let connector =
        backend_opencode::OpenCodeConnector::shared(endpoint, None, ClientLimits::default());
    let server_id = ServerId::new();
    let connection = connector
        .connect(server_id, ConnectionEpoch::new(1))
        .expect("connection");
    (server, server_id, connection)
}

fn with_one_form() -> FakeConfig {
    let mut forms = std::collections::HashMap::new();
    forms.insert(
        "ses_shared".to_owned(),
        vec![json!({
            "id": "frm_shared",
            "sessionID": "ses_shared",
            "title": "Pick one",
            "fields": [{"key": "choice", "type": "string", "required": true}],
            "state": {"status": "pending"}
        })],
    );
    FakeConfig {
        forms,
        ..FakeConfig::default()
    }
}

fn key(server: ServerId) -> SessionKey {
    SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    )
}

#[tokio::test]
async fn one_form_is_read_by_identity() {
    let (server, server_id, connection) = connection(with_one_form()).await;
    assert!(connection.supports(Feature::FormGet));

    let form = connection
        .interactions()
        .form(
            &key(server_id),
            &FormId::try_new("frm_shared").expect("form id"),
        )
        .await
        .expect("form detail");
    assert_eq!(form.title, "Pick one");
    assert_eq!(form.fields.len(), 1);
    assert_eq!(form.fields[0].key, "choice");

    let error = connection
        .interactions()
        .form(
            &key(server_id),
            &FormId::try_new("frm_absent").expect("form id"),
        )
        .await
        .expect_err("unknown form");
    assert_eq!(error.kind, ErrorKind::NotFound);

    server.shutdown();
}

#[tokio::test]
async fn an_absent_form_capability_is_unsupported() {
    let unsupported = harness_api::Unsupported;
    let server = ServerId::new();
    let error = unsupported
        .form(
            &key(server),
            &FormId::try_new("frm_shared").expect("form id"),
        )
        .await
        .expect_err("no form detail");
    assert_eq!(error.kind, ErrorKind::Incompatible);
    assert!(error.message.contains("one form"), "{error}");
}
