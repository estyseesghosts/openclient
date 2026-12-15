//! End-to-end print-mode checks against the deterministic fake server.
//!
//! These run the real binary: argument grammar, connection, admission, turn
//! observation, stdout bytes and the process exit status are all exercised.

use std::collections::HashMap;
use std::process::Child;
use std::process::Command;
use std::process::Output;
use std::time::Duration;
use std::time::Instant;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use serde_json::json;
use serde_json::Value;
use tempfile::TempDir;

const SESSION: &str = "ses_cli";
const WAIT: Duration = Duration::from_secs(15);

fn session(busy: bool, outcome: &str) -> Value {
    let mut time = json!({"created": 1.0, "updated": 2.0});
    if busy {
        time["busy"] = json!(2.0);
    } else {
        // Without both timestamps the client correctly treats activity as
        // unknown, and a print turn then refuses to call the run finished.
        time["idle"] = json!(2.0);
    }
    json!({
        "id": SESSION,
        "projectID": "prj_cli",
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "cost": 0.0,
        "tokens": {"input": 0, "output": 0, "reasoning": 0,
                   "cache": {"read": 0, "write": 0}},
        "time": time,
        "title": "CLI fixture",
        "location": {"directory": "/srv/cli"},
        "outcome": outcome
    })
}

fn assistant(id: &str, text: &str) -> Value {
    json!({
        "id": id,
        "type": "assistant",
        "time": {"created": 2.0},
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "content": [{"type": "text", "text": text}]
    })
}

fn idle(outcome: &str) -> Value {
    json!({"id": "msg_idle", "type": "idle", "time": {"created": 3.0}, "outcome": outcome})
}

fn config(busy: bool, outcome: &str, answers: &[&str]) -> FakeConfig {
    let mut messages = vec![json!({
        "id": "msg_inbox_1",
        "type": "user",
        "time": {"created": 1.0},
        "text": "the admitted prompt"
    })];
    for (index, text) in answers.iter().enumerate() {
        messages.push(assistant(&format!("msg_step_{index}"), text));
    }
    // A settled v2 execution ends with its own `idle` record; a busy one has
    // none yet.
    if !busy {
        messages.push(idle(outcome));
    }
    FakeConfig {
        version: "2.3.0".into(),
        sessions: vec![session(busy, outcome)],
        messages: HashMap::from([(SESSION.to_owned(), messages)]),
        models: vec![json!({
            "id": "model", "modelID": "model", "providerID": "provider",
            "name": "Model", "type": "chat", "enabled": true,
            "variants": [{"id": "fast"}],
            "limit": {"context": 100000, "output": 8192}
        })],
        agents: vec![json!({
            "id": "build", "name": "Build", "mode": "primary",
            "hidden": false, "request": {"settings": {}}, "permissions": []
        })],
        ..FakeConfig::default()
    }
}

fn cli(fake: &FakeServer, data: &TempDir, args: &[&str]) -> Child {
    Command::new(env!("CARGO_BIN_EXE_sandcat-cli"))
        .args(args)
        .env("SANDCAT_SERVER_URL", fake.base_url())
        .env("SANDCAT_DATA_DIR", data.path())
        .env_remove("SANDCAT_SERVER_PASSWORD")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("sandcat-cli starts")
}

async fn wait_for_admission(fake: &FakeServer) -> Vec<Value> {
    let deadline = Instant::now() + WAIT;
    loop {
        let admitted = fake.state().lock().await.admitted_prompts.clone();
        if !admitted.is_empty() {
            return admitted;
        }
        assert!(Instant::now() < deadline, "the CLI never sent the prompt");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn finish(mut child: Child) -> Output {
    let deadline = Instant::now() + WAIT;
    loop {
        if child.try_wait().expect("wait").is_some() {
            return child.wait_with_output().expect("output");
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let output = child.wait_with_output().expect("output");
            let (stdout, stderr) = text(&output);
            panic!("the CLI did not exit\nstdout: {stdout}\nstderr: {stderr}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn text(output: &Output) -> (String, String) {
    (
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

#[tokio::test]
async fn print_joins_every_step_of_the_admitted_turn() {
    let fake = FakeServer::start(config(false, "succeeded", &["first", "second"]))
        .await
        .expect("fake server");
    let data = TempDir::new().expect("temporary directory");
    let child = cli(&fake, &data, &["--resume", SESSION, "--print", "say", "hi"]);
    let output = finish(child).await;
    let (stdout, stderr) = text(&output);
    assert!(output.status.success(), "stderr: {stderr}");
    // Steps join with the shared paragraph contract, byte for byte.
    assert_eq!(stdout, "first\n\nsecond");
    let admitted = fake.state().lock().await.admitted_prompts.clone();
    assert_eq!(admitted.len(), 1);
    assert_eq!(admitted[0]["payload"]["text"], "say hi");
}

#[tokio::test]
async fn a_lost_acknowledgement_is_unknown_and_is_never_resent() {
    let mut fake_config = config(false, "succeeded", &["answer"]);
    fake_config.drop_prompt_response = true;
    let fake = FakeServer::start(fake_config).await.expect("fake server");
    let data = TempDir::new().expect("temporary directory");
    let child = cli(&fake, &data, &["--resume", SESSION, "say", "hi"]);
    let output = finish(child).await;
    let (stdout, stderr) = text(&output);
    assert!(
        !output.status.success(),
        "stdout: {stdout} stderr: {stderr}"
    );
    assert!(
        stderr.contains("may or may not"),
        "the uncertainty must be explicit, got: {stderr}"
    );
    assert_eq!(
        fake.state().lock().await.admitted_prompts.len(),
        1,
        "an uncertain prompt was sent twice"
    );
}

#[tokio::test]
async fn a_queued_turn_waits_until_its_execution_finishes() {
    let fake_config = config(true, "", &["the answer"]);
    let fake = FakeServer::start(fake_config).await.expect("fake server");
    let data = TempDir::new().expect("temporary directory");
    let child = cli(&fake, &data, &["--resume", SESSION, "--print", "say", "hi"]);
    let admitted = wait_for_admission(&fake).await;
    assert_eq!(admitted.len(), 1);
    // The answer is already present, but the session is still busy. A client
    // that treated mere presence or idleness as completion would exit here.
    let state = fake.state();
    state
        .lock()
        .await
        .config
        .messages
        .get_mut(SESSION)
        .expect("history")
        .push(idle("succeeded"));
    // Delivery removes the prompt from the durable inbox, as the server does.
    state.lock().await.config.inbox.remove(SESSION);
    state
        .emit(json!({
            "id": "evt_delivered", "type": "session.inbox.delivered",
            "data": {"sessionID": SESSION, "inboxID": "msg_inbox_1"}
        }))
        .await
        .expect("event");
    state
        .emit(json!({
            "id": "evt_execution", "type": "session.execution.succeeded",
            "data": {"sessionID": SESSION}
        }))
        .await
        .expect("event");
    state
        .emit(json!({
            "id": "evt_idle", "type": "session.idle",
            "data": {"sessionID": SESSION}
        }))
        .await
        .expect("event");
    let output = finish(child).await;
    let (stdout, stderr) = text(&output);
    assert!(output.status.success(), "stderr: {stderr}");
    assert_eq!(stdout, "the answer");
}

#[tokio::test]
async fn a_failed_turn_exits_nonzero() {
    let fake = FakeServer::start(config(false, "failed", &["partial"]))
        .await
        .expect("fake server");
    let data = TempDir::new().expect("temporary directory");
    let child = cli(&fake, &data, &["--resume", SESSION, "--print", "say", "hi"]);
    let output = finish(child).await;
    let (stdout, stderr) = text(&output);
    assert!(!output.status.success(), "stdout: {stdout}");
    assert!(stderr.contains("turn failed"), "stderr: {stderr}");
}

#[tokio::test]
async fn environment_url_excludes_explicit_server_flags() {
    let fake = FakeServer::start(config(false, "succeeded", &["answer"]))
        .await
        .expect("fake server");
    let data = TempDir::new().expect("temporary directory");
    for flags in [
        vec!["--remote", "named"],
        vec!["--local"],
        vec!["--start-server"],
    ] {
        let mut args = flags;
        args.extend(["hi"]);
        let child = cli(&fake, &data, &args);
        let output = finish(child).await;
        let (_, stderr) = text(&output);
        assert!(!output.status.success(), "stderr: {stderr}");
        assert!(
            stderr.contains("SANDCAT_SERVER_URL") && stderr.contains("exclude each other"),
            "stderr: {stderr}"
        );
    }
    assert!(
        fake.state().lock().await.admitted_prompts.is_empty(),
        "a conflicting invocation must never reach the server"
    );
}

#[tokio::test]
async fn invalid_arguments_never_reach_the_network() {
    // An unroutable URL proves the grammar is decided before any request.
    let data = TempDir::new().expect("temporary directory");
    let output = Command::new(env!("CARGO_BIN_EXE_sandcat-cli"))
        .args(["--json", "hi"])
        .env("SANDCAT_SERVER_URL", "http://127.0.0.1:1")
        .env("SANDCAT_DATA_DIR", data.path())
        .output()
        .expect("sandcat-cli runs");
    let (_, stderr) = text(&output);
    assert_eq!(output.status.code(), Some(2));
    assert!(stderr.contains("--json needs --print"), "stderr: {stderr}");
}

#[tokio::test]
async fn data_directory_falls_back_to_xdg_without_sandcat_data_dir() {
    // Regression (audit #236): on Unix with neither SANDCAT_DATA_DIR nor the
    // Windows variables, the CLI used to fail with "set SANDCAT_DATA_DIR"
    // before it ever looked for a profile database.
    let state = TempDir::new().expect("temporary directory");
    let output = Command::new(env!("CARGO_BIN_EXE_sandcat-cli"))
        .args(["--remote", "named", "hi"])
        .env("XDG_STATE_HOME", state.path())
        .env_remove("SANDCAT_DATA_DIR")
        .env_remove("SANDCAT_SERVER_URL")
        .env_remove("LOCALAPPDATA")
        .env_remove("APPDATA")
        .output()
        .expect("sandcat-cli runs");
    let (_, stderr) = text(&output);
    assert!(!output.status.success());
    assert!(
        stderr.contains("no paired server"),
        "expected the profile lookup under the XDG state home, got: {stderr}"
    );
}
