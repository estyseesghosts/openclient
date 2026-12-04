//! Diff, inspection and export of a session that is not displayed.
//!
//! These operations follow their own qualified target. Which session the
//! server's compatibility selection shows never decides whether they run.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use projection::copy::SourceCompleteness;
use projection::ItemKind;
use runtime::export::ExportFormat;
use runtime::export::ExportOutcome;
use runtime::DiffOutcome;
use runtime::InspectionOutcome;
use runtime::ServerCommand;
use runtime::ServerSnapshot;
use runtime::SessionViewSnapshot;
use runtime::SupervisorConfig;
use serde_json::json;
use serde_json::Value;
use tokio::sync::watch;
use transport::ClientLimits;
use transport::Credential;
use transport::SecretString;
use transport::ServerEndpoint;
use transport::TransportSecurity;

const PASSWORD: &str = "inspection-password";

fn key(server: ServerId, id: &str) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(id).expect("session id"))
}

fn session(id: &str) -> Value {
    json!({
        "id": id,
        "projectID": "prj_inspect",
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "cost": 0.0,
        "tokens": {"input": 0, "output": 0, "reasoning": 0,
                   "cache": {"read": 0, "write": 0}},
        "time": {"created": 1.0, "updated": 2.0, "idle": 2.0},
        "title": id,
        "location": {"directory": "/srv/inspect"},
        "outcome": "succeeded"
    })
}

/// The same tool call identity in both sessions, with different output.
fn tool_message(output: &str) -> Value {
    json!({
        "id": "msg_tool",
        "type": "assistant",
        "time": {"created": 1.0},
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "content": [{
            "type": "tool",
            "id": "call_shared",
            "name": "bash",
            "executed": true,
            "time": {"created": 1.0, "completed": 2.0},
            "state": {
                "status": "completed",
                "input": {"command": "cat out"},
                "content": [{"type": "text", "text": output}]
            }
        }]
    })
}

fn supervisor(server: &FakeServer, id: ServerId, initial: &SessionKey) -> SupervisorConfig {
    SupervisorConfig {
        server: id,
        connection: runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                ServerEndpoint::parse(&server.base_url(), TransportSecurity::AllowPlaintext)
                    .expect("test endpoint"),
                Some(Credential::Basic {
                    username: "opencode".into(),
                    password: SecretString::new(PASSWORD),
                }),
                ClientLimits::default(),
            ),
        },
        initial_session: Some(initial.clone()),
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    }
}

async fn wait<T: Clone>(receiver: &mut watch::Receiver<T>, predicate: impl Fn(&T) -> bool) -> T {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        {
            let value = receiver.borrow_and_update().clone();
            if predicate(&value) {
                return value;
            }
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!remaining.is_zero(), "timed out waiting");
        match tokio::time::timeout(remaining, receiver.changed()).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => panic!("supervisor stopped"),
            Err(_) => panic!("timed out waiting"),
        }
    }
}

#[tokio::test]
async fn an_undisplayed_session_can_be_diffed_inspected_and_exported() {
    let a_output = "A".repeat(10_000);
    let b_output = format!("{}é", "B".repeat(9_999));
    let mut messages = HashMap::new();
    messages.insert("ses_a".to_owned(), vec![tool_message(&a_output)]);
    messages.insert("ses_b".to_owned(), vec![tool_message(&b_output)]);
    let mut diffs = HashMap::new();
    diffs.insert(
        "ses_b".to_owned(),
        vec![json!({"file": "b.rs", "additions": 1, "deletions": 0,
                    "patch": "--- a/b.rs\n+++ b/b.rs\n@@ -0,0 +1 @@\n+b\n"})],
    );
    let fake = FakeServer::start(FakeConfig {
        password: Some(PASSWORD.into()),
        sessions: vec![session("ses_a"), session("ses_b")],
        messages,
        diffs,
        ..FakeConfig::default()
    })
    .await
    .expect("fake server");
    let server = ServerId::new();
    let a = key(server, "ses_a");
    let b = key(server, "ses_b");
    let handle = runtime::spawn(supervisor(&fake, server, &a));
    let mut updates = handle.subscribe();
    let snapshot = wait(&mut updates, |snapshot: &Arc<ServerSnapshot>| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.key == a && !active.items.is_empty())
    })
    .await;
    let a_target = snapshot.active.as_ref().expect("A").target.clone();

    let mut b_view = handle.subscribe_session(b.clone()).await.expect("lease B");
    let view: Arc<SessionViewSnapshot> = wait(&mut b_view, |view: &Arc<SessionViewSnapshot>| {
        view.target.is_some()
            && view
                .items
                .iter()
                .any(|item| item.kind == ItemKind::ToolGroup && !item.children.is_empty())
    })
    .await;
    let b_target = view.target.clone().expect("B target");
    let child = view
        .items
        .iter()
        .find(|item| item.kind == ItemKind::ToolGroup)
        .and_then(|item| item.children.first())
        .expect("B tool child")
        .clone();

    // Inspection reads B's own bytes, not A's row with the same call ID.
    let outcome = handle
        .inspect_item(b_target.clone(), child.id.clone())
        .await
        .expect("inspect");
    let InspectionOutcome::Content { text, source, .. } = outcome else {
        panic!("expected B's content, got {outcome:?}");
    };
    assert_eq!(text, b_output, "payload bytes must be exact");
    assert_eq!(source, SourceCompleteness::Complete);

    // The diff belongs to B.
    let diff = handle
        .session_diff(b_target.clone(), None, None, None)
        .await
        .expect("diff");
    let DiffOutcome::Loaded { files } = diff else {
        panic!("expected B's diff, got {diff:?}");
    };
    assert_eq!(files.len(), 1);

    // Export writes B while A stays displayed.
    let destination =
        std::env::temp_dir().join(format!("sandcat-inspection-{}.json", std::process::id()));
    let export = handle
        .export_session(
            b_target,
            destination.clone(),
            ExportFormat::CanonicalJson,
            false,
        )
        .await
        .expect("export");
    assert!(
        matches!(export, ExportOutcome::Exported { .. }),
        "{export:?}"
    );
    let written = std::fs::read_to_string(&destination).expect("export file");
    let _ = std::fs::remove_file(&destination);
    assert!(written.contains("BBBB"), "export must hold B's transcript");
    assert!(
        !written.contains("AAAA"),
        "export must not hold A's transcript"
    );

    // None of this changed which session is displayed.
    let after = handle.subscribe().borrow().clone();
    assert_eq!(after.active.as_ref().map(|active| &active.key), Some(&a));
    assert_eq!(
        after.active.as_ref().map(|active| active.target.clone()),
        Some(a_target.clone())
    );

    // B's row identity under A's target never reads B's bytes: row
    // identities are qualified by session, so it is simply not found.
    let crossed = handle
        .inspect_item(a_target, child.id.clone())
        .await
        .expect("inspect");
    assert!(
        !matches!(&crossed, InspectionOutcome::Content { text, .. } if *text == b_output),
        "A's target read B's output"
    );

    // A target from before a reconnect is refused rather than retargeted.
    let replaced = supervisor(&fake, server, &a).connection;
    handle
        .replace_connection(replaced)
        .await
        .expect("reconnect");
    wait(&mut updates, |snapshot: &Arc<ServerSnapshot>| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.target.expected_connection() != b_target_epoch(&view))
    })
    .await;
    assert!(matches!(
        handle
            .inspect_item(view.target.clone().expect("B target"), child.id.clone())
            .await
            .expect("inspect"),
        InspectionOutcome::Unavailable { .. }
    ));
    drop(b_view);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_failed_diff_keeps_the_loaded_transcript_and_a_stale_target_is_refused() {
    let mut messages = HashMap::new();
    messages.insert("ses_a".to_owned(), vec![tool_message("kept")]);
    let mut diffs = HashMap::new();
    diffs.insert(
        "ses_a".to_owned(),
        vec![json!({"file": "a.rs", "additions": 1, "deletions": 0,
                    "patch": "--- a/a.rs\n+++ b/a.rs\n@@ -0,0 +1 @@\n+a\n"})],
    );
    let fake = FakeServer::start(FakeConfig {
        password: Some(PASSWORD.into()),
        sessions: vec![session("ses_a")],
        messages,
        diffs,
        ..FakeConfig::default()
    })
    .await
    .expect("fake server");
    let server = ServerId::new();
    let a = key(server, "ses_a");
    let handle = runtime::spawn(supervisor(&fake, server, &a));
    let mut updates = handle.subscribe();
    let snapshot = wait(&mut updates, |snapshot: &Arc<ServerSnapshot>| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.key == a && !active.items.is_empty())
    })
    .await;
    let target = snapshot.active.as_ref().expect("A").target.clone();

    assert!(matches!(
        handle
            .session_diff(target.clone(), None, None, None)
            .await
            .expect("diff"),
        DiffOutcome::Loaded { .. }
    ));

    fake.state().lock().await.config.diffs_failure = Some(500);
    let failed = handle
        .session_diff(target.clone(), None, None, None)
        .await
        .expect("diff");
    let DiffOutcome::Unavailable { reason } = failed else {
        panic!("a failed diff must not be reported as an empty change");
    };
    assert!(!reason.is_empty());

    // The failure is an inspection result, not a transcript mutation.
    let after = handle.snapshot();
    assert_eq!(
        after
            .active
            .as_ref()
            .map(|active| active.items.len())
            .unwrap_or_default(),
        snapshot
            .active
            .as_ref()
            .map(|active| active.items.len())
            .unwrap_or_default()
    );

    // A target captured before a reconnect cannot retarget the new one.
    fake.state().lock().await.config.diffs_failure = None;
    let replaced = supervisor(&fake, server, &a).connection;
    handle
        .replace_connection(replaced)
        .await
        .expect("reconnect");
    wait(&mut updates, |snapshot: &Arc<ServerSnapshot>| {
        snapshot.active.as_ref().is_some_and(|active| {
            active.target.expected_connection() != target.expected_connection()
        })
    })
    .await;
    assert!(matches!(
        handle
            .session_diff(target, None, None, None)
            .await
            .expect("diff"),
        DiffOutcome::Unavailable { .. }
    ));

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

fn b_target_epoch(view: &SessionViewSnapshot) -> identity::ConnectionEpoch {
    view.target
        .as_ref()
        .expect("B target")
        .expected_connection()
}
