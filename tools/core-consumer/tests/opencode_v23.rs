//! Opt-in integration against a disposable OpenCode v2.3.x binary.
//!
//! The test is skipped unless `SANDCAT_OPENCODE_BIN` names a 2.3.x executable.
//! Everything it writes lives under one temporary directory: OpenCode's config,
//! data, cache and state roots are redirected with XDG variables and the
//! Sandcat database uses a temporary path. A local OpenAI-compatible mock
//! answers the model call, so no paid provider is contacted.
//!
//! `opencode service start` writes its own isolated registration; teardown
//! stops exactly that process. The person's installed service and profiles are
//! never read or changed.

use std::path::Path;
use std::path::PathBuf;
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
use tempfile::TempDir;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;

mod support;

use support::free_port;
use support::output;
use support::start_service;

const MOCK_MODEL: &str = "mock-model";

fn binary() -> Option<PathBuf> {
    support::binary_from_env("SANDCAT_OPENCODE_BIN")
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
                let response = if request.starts_with("get /v1/models") {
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
                drop(socket.write_all(response.as_bytes()).await);
                drop(socket.shutdown().await);
            });
        }
    });
    (format!("http://127.0.0.1:{port}/v1"), task)
}

fn write_config(root: &Path, base_url: &str) {
    let config = root.join("config").join("opencode");
    std::fs::create_dir_all(&config).expect("config dir");
    let document = json!({
        "$schema": "https://opencode.ai/config.json",
        "model": format!("mock/{MOCK_MODEL}"),
        "share": "disabled",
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
                            "tools": false,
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mutating_routes_work_on_a_disposable_v23_server() {
    let Some(binary) = binary() else {
        eprintln!("opencode-v23: skipped; set SANDCAT_OPENCODE_BIN to a disposable v2.3.x binary");
        return;
    };
    let root = TempDir::new().expect("temporary root");
    let (ok, version) = output(&binary, root.path(), &["--version"]);
    assert!(ok, "could not read the OpenCode version: {version}");
    assert!(
        version_token_starts_with(&version, "2.3."),
        "this suite requires OpenCode v2.3.x, got {version:?}"
    );

    let project = root.path().join("project");
    std::fs::create_dir_all(&project).expect("project dir");
    let (base_url, mock) = mock_model().await;
    write_config(root.path(), &base_url);

    let port = free_port();
    let service = start_service(&binary, root.path(), port);
    eprintln!("opencode-v23: disposable service at {}", service.url);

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
    eprintln!("opencode-v23: connected");

    let info = handle.snapshot();
    assert_eq!(info.version.as_deref(), Some("2.3.0"));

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
    eprintln!("opencode-v23: session opened");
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
    eprintln!("opencode-v23: prompt admitted");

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
    eprintln!("opencode-v23: turn completed");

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
    eprintln!("opencode-v23: shell completed");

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
    drop(worker.shutdown().await);
    mock.abort();
    drop(service);
}

/// True when some version token in the output starts with the prefix,
/// for suites that accept any patch release (2.3.x).
pub(crate) fn version_token_starts_with(output: &str, prefix: &str) -> bool {
    output.split_whitespace().any(|token| {
        let token = token.trim_matches(|c: char| !c.is_ascii_digit() && c != '.');
        token.starts_with(prefix)
    })
}
