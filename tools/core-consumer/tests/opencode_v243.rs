//! Opt-in integration against a disposable OpenCode v2.4.3 binary.
//!
//! This suite is deliberately separate from `opencode_v23.rs`. It is skipped
//! unless `SANDCAT_OPENCODE_BIN_V243` names a v2.4.3 executable **and**
//! `SANDCAT_OPENCODE_V243_SHA256` names its expected SHA-256. Both the exact
//! version string and the binary hash are verified before a service is started;
//! a missing opt-in is a skip, and a wrong hash is a failure, never a pass.
//!
//! Everything it writes lives under one temporary directory: OpenCode's config,
//! data, cache and state roots are redirected with XDG variables and the
//! Sandcat database uses a temporary path. A local OpenAI-compatible mock
//! answers the model call, so no paid provider or credential endpoint is used.
//!
//! `opencode service start` writes its own isolated registration; teardown
//! stops exactly that process. The person's installed service and profiles are
//! never read or changed.

use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;
use std::time::Instant;

use client_core::ClientCoordinator;
use client_core::ComposerAction;
use client_core::TurnObserver;
use client_core::TurnState;
use harness_api::PromptDraft;
use identity::LocationKey;
use identity::SessionKey;
use runtime::ConnectionStatus;
use runtime::CreateSessionOutcome;
use runtime::ServerCommand;
use runtime::SessionMutationOutcome;
use runtime::SubmissionOutcome;
use serde_json::json;
use serde_json::Value;
use sha2::Digest;
use tempfile::TempDir;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;

const MOCK_MODEL: &str = "mock-model";

fn binary() -> Option<PathBuf> {
    let value = std::env::var_os("SANDCAT_OPENCODE_BIN_V243")?;
    let path = PathBuf::from(value);
    path.is_file().then_some(path)
}

fn expected_hash() -> Option<String> {
    std::env::var("SANDCAT_OPENCODE_V243_SHA256")
        .ok()
        .map(|value| value.trim().to_ascii_lowercase())
}

fn verify_binary(binary: &Path) -> String {
    let expected = expected_hash().unwrap_or_else(|| {
        panic!(
            "set SANDCAT_OPENCODE_V243_SHA256 to the exact hash of {} before running the v2.4.3 suite",
            binary.display()
        )
    });
    let bytes = std::fs::read(binary).unwrap_or_else(|error| panic!("read binary: {error}"));
    let digest = sha2::Sha256::digest(&bytes);
    let actual: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    assert_eq!(actual, expected, "the disposable binary hash did not match");
    actual
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .map(|address| address.port())
        .expect("a free loopback port")
}

fn command(binary: &Path, root: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(binary);
    command.args(args);
    for (key, path) in [
        ("XDG_CONFIG_HOME", root.join("config")),
        ("XDG_DATA_HOME", root.join("data")),
        ("XDG_CACHE_HOME", root.join("cache")),
        ("XDG_STATE_HOME", root.join("state")),
    ] {
        command.env(key, path);
    }
    command.env("SANDCAT_DATA_DIR", root.join("sandcat"));
    command
}

fn output(binary: &Path, root: &Path, args: &[&str]) -> (bool, String) {
    // A detached daemon can inherit stdio. Pipes would then stay open after the
    // launcher exits, so every read goes through a file handle instead.
    let file = tempfile::NamedTempFile::new_in(root).expect("command output file");
    let mut command = command(binary, root, args);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::from(file.reopen().expect("stdout file")))
        .stderr(Stdio::from(file.reopen().expect("stderr file")));
    let ok = command.status().is_ok_and(|status| status.success());
    let text = std::fs::read_to_string(file.path()).unwrap_or_default();
    (ok, text)
}

/// Runs a command without inspecting its output.
fn quiet(binary: &Path, root: &Path, args: &[&str]) -> bool {
    output(binary, root, args).0
}

/// Stops exactly the disposable service this test started.
struct Service {
    binary: PathBuf,
    root: PathBuf,
    pid: Option<u32>,
    url: String,
    password: String,
}

impl Drop for Service {
    fn drop(&mut self) {
        let _ = quiet(&self.binary, &self.root, &["service", "stop"]);
        // `service stop` is the supported path. A defensive kill is scoped to
        // the PID recorded in this test's own isolated status record.
        if let Some(pid) = self.pid {
            #[cfg(windows)]
            {
                let _ = Command::new("taskkill")
                    .args(["/PID", &pid.to_string(), "/F"])
                    .output();
            }
            #[cfg(unix)]
            {
                let _ = Command::new("kill").args(["-9", &pid.to_string()]).output();
            }
        }
    }
}

fn start_service(binary: &Path, root: &Path, port: u16) -> Service {
    let (ok, text) = output(binary, root, &["service", "set", "port", &port.to_string()]);
    assert!(ok, "service set port failed: {text}");
    let (ok, started) = output(binary, root, &["service", "start"]);
    assert!(ok, "service start failed: {started}");
    let started_url = started
        .lines()
        .rev()
        .map(str::trim)
        .find(|line| line.starts_with("http://"))
        .map(str::to_owned);
    // The guard exists before any parsing so a malformed status can never leak
    // a daemon past the panicking test.
    let mut service = Service {
        binary: binary.to_owned(),
        root: root.to_owned(),
        pid: None,
        url: started_url.unwrap_or_default(),
        password: String::new(),
    };
    let status_path = root.join("state").join("opencode").join("service.json");
    let mut status = None;
    for _ in 0..50 {
        if let Ok(text) = std::fs::read_to_string(&status_path) {
            if let Ok(parsed) = serde_json::from_str::<Value>(text.trim()) {
                status = Some(parsed);
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let status = status.unwrap_or_else(|| {
        panic!(
            "service status was not written at {}",
            status_path.display()
        )
    });
    service.url = status["url"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| service.url.clone());
    service.password = status["password"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_default();
    service.pid = status["pid"]
        .as_u64()
        .and_then(|pid| u32::try_from(pid).ok());
    assert!(
        service.url.contains(&port.to_string()),
        "unexpected service URL {}",
        service.url
    );
    assert!(
        !service.password.is_empty(),
        "service password was not written"
    );
    service
}

/// Minimal OpenAI-compatible server: model list plus one text completion.
async fn mock_model() -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("mock bind");
    let port = listener.local_addr().expect("mock address").port();
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut buffer = Vec::new();
                let mut chunk = [0_u8; 4096];
                let (headers_end, content_length) = loop {
                    let read = match socket.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(read) => read,
                    };
                    buffer.extend_from_slice(&chunk[..read]);
                    if let Some(position) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
                        let end = position + 4;
                        let headers = String::from_utf8_lossy(&buffer[..end]).to_ascii_lowercase();
                        let length = headers
                            .lines()
                            .find_map(|line| line.strip_prefix("content-length:"))
                            .and_then(|value| value.trim().parse::<usize>().ok())
                            .unwrap_or(0);
                        break (end, length);
                    }
                };
                while buffer.len() < headers_end + content_length {
                    let read = match socket.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(read) => read,
                    };
                    buffer.extend_from_slice(&chunk[..read]);
                }
                let request = String::from_utf8_lossy(&buffer).to_ascii_lowercase();
                let body_text = String::from_utf8_lossy(&buffer[headers_end..]).into_owned();
                let parsed: Value = serde_json::from_str(&body_text).unwrap_or(Value::Null);
                let messages = parsed["messages"].as_array().cloned().unwrap_or_default();
                let wants_job = messages.last().is_some_and(|last| {
                    last["role"] == "user" && last["content"].to_string().contains(RUN_JOB)
                });
                let response = if wants_job && parsed["tools"].is_array() {
                    background_shell_call(&parsed["tools"])
                } else if request.starts_with("get /v1/models") {
                    let body = json!({
                        "object": "list",
                        "data": [{"id": MOCK_MODEL, "object": "model", "owned_by": "mock"}]
                    })
                    .to_string();
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    )
                } else if request.contains("\"stream\":true")
                    || request.contains("\"stream\": true")
                {
                    let chunks = [
                        json!({
                            "id": "chatcmpl-mock", "object": "chat.completion.chunk",
                            "created": 0, "model": MOCK_MODEL,
                            "choices": [{"index": 0, "delta": {"role": "assistant", "content": "pong from the disposable mock"}, "finish_reason": null}]
                        }),
                        json!({
                            "id": "chatcmpl-mock", "object": "chat.completion.chunk",
                            "created": 0, "model": MOCK_MODEL,
                            "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
                        }),
                    ];
                    let mut body = String::new();
                    for chunk in chunks {
                        body.push_str("data: ");
                        body.push_str(&chunk.to_string());
                        body.push_str("\n\n");
                    }
                    body.push_str("data: [DONE]\n\n");
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncache-control: no-cache\r\nconnection: close\r\n\r\n{body}"
                    )
                } else {
                    let body = json!({
                        "id": "chatcmpl-mock", "object": "chat.completion",
                        "created": 0, "model": MOCK_MODEL,
                        "choices": [{"index": 0, "message": {"role": "assistant", "content": "pong from the disposable mock"}, "finish_reason": "stop"}],
                        "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
                    })
                    .to_string();
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    )
                };
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    (format!("http://127.0.0.1:{port}/v1"), task)
}

const RUN_JOB: &str = "run-a-background-job";

/// A streamed tool call that starts a long-running background shell command.
fn background_shell_call(tools: &Value) -> String {
    let tool = tools
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| tool["function"]["name"].as_str())
        .find(|name| *name == "shell" || *name == "bash")
        .unwrap_or("shell");
    let command = if cfg!(windows) {
        "ping -n 120 127.0.0.1"
    } else {
        "sleep 120"
    };
    let arguments =
        json!({"command": command, "description": "wait", "background": true}).to_string();
    let chunks = [
        json!({
            "id": "chatcmpl-job", "object": "chat.completion.chunk", "created": 0,
            "model": MOCK_MODEL,
            "choices": [{"index": 0, "delta": {"role": "assistant", "tool_calls": [{
                "index": 0, "id": "call_job", "type": "function",
                "function": {"name": tool, "arguments": arguments}
            }]}, "finish_reason": null}]
        }),
        json!({
            "id": "chatcmpl-job", "object": "chat.completion.chunk", "created": 0,
            "model": MOCK_MODEL,
            "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]
        }),
    ];
    let mut body = String::new();
    for chunk in chunks {
        body.push_str("data: ");
        body.push_str(&chunk.to_string());
        body.push_str(
            "

",
        );
    }
    body.push_str(
        "data: [DONE]

",
    );
    format!(
        "HTTP/1.1 200 OK
content-type: text/event-stream
connection: close

{body}"
    )
}

fn write_config(root: &Path, base_url: &str) {
    let config = root.join("config").join("opencode");
    std::fs::create_dir_all(&config).expect("config dir");
    let document = json!({
        "$schema": "https://opencode.ai/config.json",
        "model": format!("mock/{MOCK_MODEL}"),
        "share": "disabled",
        "permissions": [{"action": "shell", "resource": "*", "effect": "ask"}],
        "providers": {
            "mock": {
                "name": "Disposable mock",
                "package": "@opencode/ai/providers/openai-compatible",
                "settings": { "baseURL": base_url },
                "models": {
                    MOCK_MODEL: {
                        "modelID": MOCK_MODEL,
                        "name": "Mock model",
                        "capabilities": {
                            "tools": true,
                            "input": ["text"],
                            "output": ["text"]
                        },
                        "limit": { "context": 100000, "output": 8192 }
                    }
                }
            }
        }
    });
    std::fs::write(
        config.join("opencode.json"),
        serde_json::to_vec_pretty(&document).expect("config JSON"),
    )
    .expect("write config");
}

async fn wait_ready(
    updates: &mut tokio::sync::watch::Receiver<std::sync::Arc<runtime::ServerSnapshot>>,
) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        {
            let snapshot = updates.borrow_and_update();
            if snapshot.status == ConnectionStatus::Ready {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the disposable OpenCode service did not become ready: {:?}",
                snapshot.last_error
            );
        }
        tokio::time::timeout(Duration::from_secs(1), updates.changed())
            .await
            .expect("snapshot timeout")
            .expect("supervisor stopped");
    }
}

async fn wait_active(
    updates: &mut tokio::sync::watch::Receiver<std::sync::Arc<runtime::ServerSnapshot>>,
    key: &SessionKey,
) -> std::sync::Arc<runtime::ServerSnapshot> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        {
            let snapshot = updates.borrow_and_update();
            if let Some(active) = snapshot.active.as_ref() {
                if &active.key == key && !active.requires_reconciliation {
                    return snapshot.clone();
                }
            }
            assert!(Instant::now() < deadline, "the session never opened");
        }
        tokio::time::timeout(Duration::from_secs(1), updates.changed())
            .await
            .expect("snapshot timeout")
            .expect("supervisor stopped");
    }
}

fn connection(service: &Service) -> runtime::ConnectionSpec {
    runtime::ConnectionSpec {
        connector: backend_opencode::OpenCodeConnector::shared(
            transport::ServerEndpoint::parse(
                &service.url,
                transport::TransportSecurity::AllowPlaintext,
            )
            .expect("endpoint"),
            Some(transport::Credential::Basic {
                username: "opencode".into(),
                password: transport::SecretString::new(service.password.clone()),
            }),
            transport::ClientLimits::default(),
        ),
    }
}

/// Waits for the session's job to reach `status`, allowing any permission
/// request once on the way.
async fn wait_for_job(
    handle: &runtime::ServerHandle,
    key: &SessionKey,
    status: &str,
) -> harness_api::JobInfo {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut answered = Vec::new();
    loop {
        let snapshot = handle.snapshot();
        for view in snapshot.permissions.iter().filter(|view| !view.stale) {
            if !answered.contains(&view.request.id) {
                answered.push(view.request.id.clone());
                let (completion, replied) = tokio::sync::oneshot::channel();
                handle
                    .send(ServerCommand::ReplyPermission {
                        key: interactions::PermissionKey::new(
                            view.target.session().clone(),
                            view.request.id.clone(),
                        ),
                        target: view.target.clone(),
                        reply: harness_api::PermissionReply::Once,
                        completion,
                    })
                    .await
                    .expect("permission reply");
                eprintln!(
                    "opencode-v243: permission answered: {:?}",
                    replied.await.expect("reply completion")
                );
            }
        }
        if let runtime::JobsState::Confirmed(jobs) = &snapshot.jobs {
            if let Some(job) = jobs.iter().find(|job| job.status == status) {
                return job.clone();
            }
        }
        assert!(
            Instant::now() < deadline,
            "no {status} job: {:?} {:?} {:?}",
            snapshot.jobs,
            snapshot.permissions,
            snapshot
                .active
                .as_ref()
                .filter(|a| &a.key == key)
                .map(|a| &a.responses)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mutating_routes_work_on_a_disposable_v243_server() {
    let Some(binary) = binary() else {
        eprintln!(
            "opencode-v243: skipped; set SANDCAT_OPENCODE_BIN_V243 and SANDCAT_OPENCODE_V243_SHA256"
        );
        return;
    };
    let (ok, version) = output(&binary, &std::env::temp_dir(), &["--version"]);
    assert!(ok, "could not read the OpenCode version: {version}");
    assert!(
        version.contains("v2.4.3"),
        "this suite requires OpenCode v2.4.3, got {version:?}"
    );
    let hash = verify_binary(&binary);
    eprintln!("opencode-v243: binary SHA-256 {hash} verified");

    let root = TempDir::new().expect("temporary root");
    let project = root.path().join("project");
    std::fs::create_dir_all(&project).expect("project dir");
    let (base_url, mock) = mock_model().await;
    write_config(root.path(), &base_url);

    let port = free_port();
    let service = start_service(&binary, root.path(), port);
    eprintln!("opencode-v243: disposable service at {}", service.url);

    let database = root.path().join("sandcat").join("sandcat.redb");
    std::fs::create_dir_all(database.parent().expect("database parent")).expect("sandcat data dir");
    let config = runtime::SupervisorConfig {
        server: identity::ServerId::new(),
        connection: runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                transport::ServerEndpoint::parse(
                    &service.url,
                    transport::TransportSecurity::AllowPlaintext,
                )
                .expect("endpoint"),
                Some(transport::Credential::Basic {
                    username: "opencode".into(),
                    password: transport::SecretString::new(service.password.clone()),
                }),
                transport::ClientLimits::default(),
            ),
        },
        initial_session: None,
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    };
    let worker =
        storage_redb::StorageWorker::spawn(&database, storage_redb::StorageConfig::default())
            .expect("storage worker");
    let storage = worker.handle();
    let mut config = config;
    config.storage = Some(storage.clone());
    let handle = runtime::spawn(config);
    let mut updates = handle.subscribe();
    wait_ready(&mut updates).await;
    eprintln!("opencode-v243: connected");

    let info = handle.snapshot();
    assert_eq!(info.version.as_deref(), Some("2.4.3"));

    let location = LocationKey::try_new(project.to_string_lossy()).expect("location");
    let created = handle
        .create_session_at(handle.snapshot().epoch, location, (None, None), None)
        .await
        .expect("create session");
    let key = match created {
        CreateSessionOutcome::Created { session } => session,
        other => panic!("session was not created: {other:?}"),
    };
    handle
        .send(ServerCommand::OpenSession(key.clone()))
        .await
        .expect("open session");
    let mut updates = handle.subscribe();
    let snapshot = wait_active(&mut updates, &key).await;
    eprintln!("opencode-v243: session opened");
    let target = snapshot
        .active
        .as_ref()
        .expect("active session")
        .target
        .clone();

    let mut client: ClientCoordinator<()> = ClientCoordinator::new();
    client.attach(handle.clone());
    client.select_server(key.server()).expect("select server");
    let outcome = client
        .prepare_prompt(
            &key,
            ComposerAction::Send,
            (),
            PromptDraft {
                text: "Reply with a short greeting.".into(),
                ..PromptDraft::default()
            },
        )
        .expect("prepare prompt")
        .dispatch()
        .await;
    let message = match outcome.result {
        Ok(SubmissionOutcome::Accepted { inbox, .. }) => inbox.id,
        other => panic!("prompt was not admitted: {other:?}"),
    };
    eprintln!("opencode-v243: prompt admitted");

    let observer = TurnObserver::new(message);
    let deadline = Instant::now() + Duration::from_secs(60);
    let answer = loop {
        let snapshot = handle.snapshot();
        if let Some(active) = snapshot.active.as_ref().filter(|active| active.key == key) {
            match observer.observe(&active.responses) {
                TurnState::Done(answer) => break answer,
                TurnState::Failed(reason) => panic!("the real turn failed: {reason}"),
                TurnState::Waiting => {}
            }
        }
        assert!(Instant::now() < deadline, "the real turn never finished");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert!(
        answer.contains("pong from the disposable mock"),
        "the mock answer was not observed: {answer:?}"
    );
    eprintln!("opencode-v243: turn completed");

    let (completion, renamed) = tokio::sync::oneshot::channel();
    handle
        .send(ServerCommand::RenameSession {
            target: target.clone(),
            title: "Renamed by the integration suite".into(),
            completion,
        })
        .await
        .expect("rename");
    let renamed = renamed.await.expect("rename completion");
    assert!(
        matches!(renamed, SessionMutationOutcome::Succeeded),
        "rename outcome: {renamed:?}"
    );
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let snapshot = handle.snapshot();
        let renamed = snapshot.sessions.iter().any(|summary| {
            summary.key == key && summary.title == "Renamed by the integration suite"
        });
        if renamed {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the renamed title was never published"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let (completion, shell) = tokio::sync::oneshot::channel();
    handle
        .send(ServerCommand::Shell {
            target: target.clone(),
            command: "echo disposable-shell".into(),
            completion,
        })
        .await
        .expect("shell");
    assert!(matches!(
        shell.await.expect("shell completion"),
        runtime::CommandOutcome::Succeeded
    ));
    eprintln!("opencode-v243: shell completed");

    // A background command asked for by the model, any permission it raises,
    // and a cancel against the server's own job semantics.
    let outcome = client
        .prepare_prompt(
            &key,
            ComposerAction::Send,
            (),
            PromptDraft {
                text: RUN_JOB.into(),
                ..PromptDraft::default()
            },
        )
        .expect("prepare job prompt")
        .dispatch()
        .await;
    assert!(
        matches!(outcome.result, Ok(SubmissionOutcome::Accepted { .. })),
        "the job prompt was not admitted"
    );
    let job = wait_for_job(&handle, &key, "running").await;
    eprintln!("opencode-v243: background {} job running", job.kind);

    // The job outlives a replaced connection.
    let before = handle.snapshot().epoch;
    handle
        .replace_connection(connection(&service))
        .await
        .expect("replace connection");
    handle
        .send(ServerCommand::OpenSession(key.clone()))
        .await
        .expect("reopen session");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let snapshot = handle.snapshot();
        if snapshot.epoch != before
            && snapshot.status == ConnectionStatus::Ready
            && snapshot
                .active
                .as_ref()
                .is_some_and(|active| active.key == key && !active.requires_reconciliation)
        {
            break;
        }
        assert!(Instant::now() < deadline, "the replacement never settled");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let again = wait_for_job(&handle, &key, "running").await;
    assert_eq!(
        again.id, job.id,
        "the same job is listed after reconnecting"
    );
    eprintln!("opencode-v243: job still running after reconnect");

    let target = handle.action_target(&key).expect("current target");
    let cancelled = handle
        .cancel_job(target.clone(), job.id.clone())
        .await
        .expect("cancel job");
    assert!(
        matches!(cancelled, runtime::JobCancelOutcome::Accepted),
        "{cancelled:?}"
    );
    // The server drops a cancelled job from its list. Ask it directly: the
    // supervisor does not re-read jobs after a cancel (nor did it before the
    // harness extraction), so the snapshot can keep showing the job.
    let direct = transport::OpenCodeClient::new(
        key.server(),
        handle.snapshot().epoch,
        transport::ServerEndpoint::parse(
            &service.url,
            transport::TransportSecurity::AllowPlaintext,
        )
        .expect("endpoint"),
        Some(transport::Credential::Basic {
            username: "opencode".into(),
            password: transport::SecretString::new(service.password.clone()),
        }),
        transport::ClientLimits::default(),
    )
    .expect("client");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let listed = direct.list_jobs(&key).await.expect("job list");
        if !listed
            .iter()
            .any(|other| other.id == job.id && format!("{:?}", other.status) == "Running")
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the job kept running: {listed:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eprintln!("opencode-v243: job cancelled by the server");

    let (completion, deleted) = tokio::sync::oneshot::channel();
    handle
        .send(ServerCommand::DeleteSession { target, completion })
        .await
        .expect("delete");
    assert!(matches!(
        deleted.await.expect("delete completion"),
        SessionMutationOutcome::Succeeded
    ));

    let _ = handle.send(ServerCommand::Shutdown).await;
    let _ = worker.shutdown().await;
    mock.abort();
    drop(service);
}
