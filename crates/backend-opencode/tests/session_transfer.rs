//! Server transfer, log and statistics reach the neutral contract, and a
//! harness without server export still gets a labelled client-side one.

use std::collections::HashMap;
use std::sync::Arc;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use harness_api::Connection;
use harness_api::ExportPayload;
use harness_api::ExportRecord;
use harness_api::ExportRedaction;
use harness_api::ExportSource;
use harness_api::Feature;
use harness_api::InspectionBackend;
use harness_api::SessionLogMode;
use harness_api::StatsQuery;
use harness_api::StatsToolDetail;
use harness_api::StatsTools;
use identity::ConnectionEpoch;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use serde_json::json;
use transport::ClientLimits;
use transport::ServerEndpoint;
use transport::TransportSecurity;

fn session_payload() -> serde_json::Value {
    json!({
        "id": "ses_shared",
        "projectID": "prj_shared",
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "cost": 0.25,
        "tokens": {
            "input": 10, "output": 5, "reasoning": 2,
            "cache": {"read": 1, "write": 3}
        },
        "time": {"created": 1.0, "updated": 2.0},
        "title": "Shared session",
        "location": {"directory": "/srv/repo"},
        "outcome": "succeeded"
    })
}

fn message_rows() -> Vec<serde_json::Value> {
    vec![
        json!({
            "id": "msg_user",
            "type": "user",
            "time": {"created": 1.0},
            "text": "hello"
        }),
        json!({
            "id": "msg_assistant",
            "type": "assistant",
            "time": {"created": 2.0, "completed": 3.0},
            "agent": "build",
            "model": {"id": "model", "providerID": "provider"},
            "content": [{"type": "text", "text": "answer"}]
        }),
    ]
}

fn stats_payload() -> serde_json::Value {
    json!({
        "range": {"from": 10.0, "to": 20.0},
        "sessions": 1, "subagents": 0, "prompts": 2, "steps": 3,
        "tokens": {"input": 1, "output": 2, "reasoning": 0,
            "cache": {"read": 4, "write": 5}},
        "cost": 0.5,
        "tools": {"mode": "detail",
            "totals": {"calls": 2, "succeeded": 1, "failed": 0, "unfinished": 1},
            "usage": [{"name": "bash", "calls": 2, "succeeded": 1,
                "failed": 0, "unfinished": 1}]},
        "activeDays": 1, "streak": 1,
        "activity": [{"date": "2026-12-19", "steps": 3}],
        "models": [{"model": {"id": "model", "providerID": "provider"}, "steps": 3,
            "tokens": {"input": 1, "output": 2, "reasoning": 0,
                "cache": {"read": 0, "write": 0}},
            "cost": 0.5}],
        "futureStatsField": true
    })
}

fn config() -> FakeConfig {
    let mut messages = HashMap::new();
    messages.insert("ses_shared".to_owned(), message_rows());
    let mut session_exports = HashMap::new();
    let mut info = session_payload();
    info["futureInfoField"] = json!(1);
    session_exports.insert(
        "ses_shared".to_owned(),
        json!({
            "info": info,
            "messages": message_rows(),
            "futureTransferField": "kept"
        }),
    );
    FakeConfig {
        sessions: vec![session_payload()],
        messages,
        session_exports,
        session_stats: Some(stats_payload()),
        ..FakeConfig::default()
    }
}

async fn connection(config: FakeConfig) -> (FakeServer, ServerId, Arc<dyn Connection>) {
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

fn key(server: ServerId) -> SessionKey {
    SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    )
}

#[tokio::test]
async fn server_export_keeps_its_document_and_imports_back_unchanged() {
    let (server, server_id, connection) = connection(config()).await;
    assert!(connection.supports(Feature::SessionExport));
    assert!(connection.supports(Feature::SessionImport));
    let key = key(server_id);

    let export = connection
        .management()
        .export_session(&key, ExportRedaction::Complete)
        .await
        .expect("server export");
    assert_eq!(export.source(), ExportSource::Server);
    assert_eq!(export.session.title.as_deref(), Some("Shared session"));
    let ExportPayload::Server {
        info,
        messages,
        extra,
    } = &export.payload
    else {
        panic!("a server export carries its server document");
    };
    assert_eq!(info["futureInfoField"], json!(1));
    assert_eq!(messages[0]["id"], json!("msg_user"));
    assert_eq!(extra["futureTransferField"], json!("kept"));

    let imported = connection
        .management()
        .import_session(&export, None)
        .await
        .expect("import");
    assert_eq!(imported.id.as_str(), "ses_shared");
    let state = server.state();
    let locked = state.lock().await;
    assert_eq!(locked.session_imports.len(), 1);
    assert!(locked.session_imports[0].get("location").is_none());
    assert_eq!(
        locked.session_imports[0]["messages"][1]["id"],
        json!("msg_assistant"),
        "message rows are sent back unchanged"
    );
    drop(locked);

    server.shutdown();
}

#[tokio::test]
async fn stats_translate_every_figure_and_keep_an_absent_median_absent() {
    let (server, _server_id, connection) = connection(config()).await;
    assert!(connection.supports(Feature::SessionStats));

    let stats = connection
        .inspection()
        .session_stats(&StatsQuery {
            from_ms: Some(10.0),
            to_ms: Some(20.0),
            tools: Some(StatsToolDetail::Detail),
            ..StatsQuery::default()
        })
        .await
        .expect("stats");
    assert_eq!(stats.range.from_ms, 10.0);
    assert_eq!(stats.range.to_ms, 20.0);
    assert_eq!(stats.sessions, 1);
    assert_eq!(stats.tokens.cache_read, 4.0);
    assert_eq!(stats.cost, 0.5);
    assert_eq!(stats.active_days, 1);
    assert_eq!(stats.activity[0].date, "2026-12-19");
    assert_eq!(stats.models[0].model.id, "model");
    assert_eq!(stats.extra["futureStatsField"], json!(true));
    let StatsTools::Detail { totals, usage } = stats.tools else {
        panic!("detail mode");
    };
    assert_eq!(totals.unfinished, 1);
    assert_eq!(usage[0].name, "bash");
    assert_eq!(
        usage[0].duration_p50, None,
        "the server omitted the median; it is not zero"
    );

    server.shutdown();
}

#[tokio::test]
async fn log_items_keep_kind_sequence_and_unnamed_fields() {
    let (server, server_id, connection) = connection(config()).await;
    assert!(connection.supports(Feature::SessionLog));

    let mut log = connection
        .inspection()
        .session_log(&key(server_id), Some(0), SessionLogMode::Snapshot)
        .await
        .expect("log");
    let first = log.next().await.expect("first").expect("item");
    assert_eq!(first.kind, "session.created");
    assert_eq!(first.sequence, Some(1));
    assert_eq!(first.aggregate.as_deref(), Some("ses_shared"));
    assert_eq!(first.extra["futureLogField"], json!({"kept": true}));
    let second = log.next().await.expect("second").expect("item");
    assert_eq!(second.kind, "log.synced");
    assert!(log.next().await.is_none(), "the stored log ends");

    server.shutdown();
}

#[tokio::test]
async fn fallback_export_reads_neutral_history_and_cannot_be_imported() {
    let (server, server_id, connection) = connection(config()).await;
    let key = key(server_id);

    let export = harness_api::export_from_conversation(connection.as_ref(), &key)
        .await
        .expect("client-side export");
    assert_eq!(export.source(), ExportSource::ClientConversation);
    let ExportPayload::ClientConversation { records } = &export.payload else {
        panic!("the fallback labels itself as a client export");
    };
    assert!(!records.is_empty());
    assert!(records
        .iter()
        .any(|record| matches!(record, ExportRecord::Entry(_))));

    // The records round-trip through their own encoding.
    let encoded = serde_json::to_value(records).expect("encode");
    let decoded: Vec<ExportRecord> = serde_json::from_value(encoded).expect("decode");
    assert_eq!(&decoded, records);

    let refused = connection
        .management()
        .import_session(&export, None)
        .await
        .expect_err("a client-side export is not a server document");
    assert_eq!(refused.kind, harness_api::ErrorKind::InvalidRequest);
    assert!(refused.message.contains("client-side"), "{refused}");

    server.shutdown();
}

#[tokio::test]
async fn an_empty_stats_answer_is_not_the_unsupported_sentinel() {
    let (server, _server_id, connection) = connection(FakeConfig {
        session_stats: Some(json!({
            "range": {"from": 0.0, "to": 0.0},
            "sessions": 0, "subagents": 0, "prompts": 0, "steps": 0,
            "tokens": {"input": 0, "output": 0, "reasoning": 0,
                "cache": {"read": 0, "write": 0}},
            "cost": 0.0, "tools": {"mode": "none"},
            "activeDays": 0, "streak": 0, "activity": [], "models": []
        })),
        ..config()
    })
    .await;

    let stats = connection
        .inspection()
        .session_stats(&StatsQuery::default())
        .await
        .expect("an all-zero range is a real answer");
    assert_eq!(stats.sessions, 0);
    assert!(stats.activity.is_empty());
    assert_eq!(stats.tools, StatsTools::None);

    let unsupported = harness_api::Unsupported
        .session_stats(&StatsQuery::default())
        .await
        .expect_err("no stats route");
    assert_eq!(unsupported.kind, harness_api::ErrorKind::Incompatible);

    server.shutdown();
}
