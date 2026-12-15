//! Opt-in round trip against a live OpenCode v2 service.
//!
//! This test never runs in the normal suite. It is enabled explicitly with
//! `SANDCAT_LIVE=1` and exists so the real wire path can be exercised without
//! letting a developer's service, worktree or model budget be touched by
//! accident.
//!
//! Two rules are hard-coded on purpose:
//!
//! - the only model this probe may use is `opencode/deepseek-v4.1-flash-free`,
//!   the zero-cost endpoint;
//! - the only location it may create a session in is `%USERPROFILE%\Documents`.
//!
//! Both are asserted after creation. If the server substitutes anything else,
//! the probe fails instead of continuing with an unapproved model or path.

use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;
use std::time::SystemTime;

use harness_api::PromptDraft;
use identity::ConnectionEpoch;
use identity::LocationKey;
use identity::ServerId;
use identity::SessionKey;
use runtime::ConnectionStatus;
use runtime::ServerCommand;
use runtime::SupervisorConfig;
use transport::ClientLimits;
use transport::Credential;
use transport::NewSession;
use transport::OpenCodeClient;
use transport::SecretString;
use transport::ServerEndpoint;
use transport::TransportSecurity;

const PROVIDER: &str = "opencode";
const MODEL: &str = "deepseek-v4.1-flash-free";

fn service_path() -> PathBuf {
    if let Ok(path) = std::env::var("SANDCAT_LIVE_SERVICE") {
        return PathBuf::from(path);
    }
    let profile = std::env::var("USERPROFILE").unwrap_or_default();
    PathBuf::from(profile)
        .join(".local")
        .join("state")
        .join("opencode")
        .join("service.json")
}

fn documents() -> PathBuf {
    let profile = std::env::var("USERPROFILE").expect("USERPROFILE is required");
    PathBuf::from(profile).join("Documents")
}

fn enabled() -> bool {
    std::env::var("SANDCAT_LIVE").is_ok_and(|value| value == "1")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live probe: run explicitly with --ignored and SANDCAT_LIVE=1"]
async fn live_service_round_trip_on_the_free_model() {
    assert!(
        enabled(),
        "SANDCAT_LIVE=1 is required to run the live probe; refusing to pass without probing"
    );

    let registration: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(service_path()).expect("service.json"))
            .expect("service.json is JSON");
    let url = registration["url"].as_str().expect("service url");
    let port = url.rsplit(':').next().expect("service port");
    // The registration advertises a wildcard bind; the probe dials loopback.
    let endpoint = ServerEndpoint::parse(
        &format!("http://127.0.0.1:{port}"),
        TransportSecurity::AllowPlaintext,
    )
    .expect("loopback endpoint");
    let credential = Credential::Basic {
        username: "opencode".into(),
        password: SecretString::new(registration["password"].as_str().expect("service password")),
    };

    let server = ServerId::new();
    let client = OpenCodeClient::new(
        server,
        ConnectionEpoch::INITIAL,
        endpoint.clone(),
        Some(credential.clone()),
        ClientLimits::default(),
    )
    .expect("client");

    let info = client.info().await.expect("live /api/info");
    eprintln!("live version: {}", info.version);
    assert!(!info.version.is_empty());

    let documents = documents();
    assert!(
        documents.is_dir(),
        "the probe location is fixed to an existing Documents directory"
    );
    let directory = LocationKey::try_new(documents.to_string_lossy()).expect("directory key");

    let created = client
        .create_session(&NewSession {
            agent: None,
            directory: directory.clone(),
            model: Some(protocol_v2::ModelRef {
                id: MODEL.into(),
                provider_id: PROVIDER.into(),
                variant: None,
            }),
            title: Some(format!(
                "sandcat live probe {}",
                SystemTime::now()
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .map_or(0, |elapsed| elapsed.as_secs())
            )),
        })
        .await
        .expect("live session creation");

    let model = created.model.as_ref().expect("created session model");
    assert_eq!(model.provider_id, PROVIDER, "unapproved provider");
    assert_eq!(model.id, MODEL, "unapproved model id");
    assert_eq!(
        created.location.directory.as_str(),
        directory.as_str(),
        "session was created outside Documents"
    );
    assert_eq!(
        Path::new(created.location.directory.as_str()),
        documents.as_path()
    );

    let key = SessionKey::new(server, created.id.clone());
    let target = client
        .get_session(&key)
        .await
        .expect("authoritative session summary");
    assert_eq!(
        target.model.as_ref().map(|model| model.id.as_str()),
        Some(MODEL)
    );

    let handle = runtime::spawn(SupervisorConfig {
        server,
        connection: runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                endpoint,
                Some(credential.clone()),
                ClientLimits::default(),
            ),
        },
        initial_session: Some(key.clone()),
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    });

    // Wait until the supervisor has listed sessions and opened the new one.
    let mut updates = handle.subscribe();
    let opened = tokio::time::timeout(Duration::from_secs(60), async {
        let mut last = String::new();
        loop {
            let snapshot = updates.borrow_and_update().clone();
            let state = format!(
                "{:?} active={:?} error={:?}",
                snapshot.status,
                snapshot.active.as_ref().map(|active| active.key.clone()),
                snapshot.last_error
            );
            if state != last {
                eprintln!("live supervisor: {state}");
                last = state;
            }
            if snapshot.status == ConnectionStatus::Ready {
                if let Some(active) = &snapshot.active {
                    if active.key == key {
                        return active.target.clone();
                    }
                }
            }
            if updates.changed().await.is_err() {
                panic!("supervisor stopped before opening the session");
            }
        }
    })
    .await
    .expect("supervisor did not open the live session");

    let outcome = handle
        .submit_prompt(
            opened.clone(),
            PromptDraft {
                text: "Answer with exactly the word pong and nothing else. Do not use tools."
                    .into(),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("prompt admission");
    assert!(outcome.is_accepted(), "live prompt admission: {outcome:?}");

    // SSE is lossy; the assertion is deliberately made against the
    // authoritative message page after the stream shows the answer.
    let mut answered = false;
    let mut skipped = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(180);
    while tokio::time::Instant::now() < deadline {
        let snapshot = handle.snapshot();
        if snapshot.active.as_ref().is_some_and(|active| {
            active.items.iter().any(|item| {
                item.kind == projection::ItemKind::AssistantText && item.body.trim() == "pong"
            })
        }) {
            answered = true;
            break;
        }
        let page = client
            .list_messages(&key, &transport::MessageQuery::default())
            .await
            .expect("authoritative message poll");
        let idle = page.data.iter().find_map(|message| match message {
            protocol_v2::Message::Idle(idle) => Some(idle),
            _ => None,
        });
        if let Some(idle) = idle {
            if idle.outcome == protocol_v2::session::SessionOutcome::Failed {
                let message = idle
                    .error
                    .as_ref()
                    .map_or("", |error| error.message.as_str());
                // The only acceptable non-answer is the approved model being
                // unrouted by this service; anything else must fail loudly.
                assert!(
                    message.contains("Model unavailable") && message.contains(MODEL),
                    "live turn failed for an unrelated reason: {message}"
                );
                skipped = Some(message.to_owned());
                break;
            }
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }

    if let Some(reason) = skipped {
        client
            .delete_session(&opened)
            .await
            .expect("live probe session cleanup");
        handle
            .send(ServerCommand::Shutdown)
            .await
            .expect("shutdown");
        panic!(
            "live probe reached the wire but the model did not answer: {reason}. \
             This service does not route {PROVIDER}/{MODEL}."
        );
    }
    assert!(answered, "no exact pong reply arrived within 180 seconds");

    let page = client
        .list_messages(&key, &transport::MessageQuery::default())
        .await
        .expect("authoritative message page");
    let assistant_text = page.data.iter().any(|message| {
        let protocol_v2::Message::Assistant(assistant) = message else {
            return false;
        };
        assistant.content.iter().any(|part| match part {
            protocol_v2::AssistantPart::Text(text) => text.text.trim() == "pong",
            _ => false,
        })
    });
    assert!(assistant_text, "reconciled page has no exact pong reply");

    eprintln!(
        "live round trip ok: {} at {} on {}/{}; {} messages",
        key.session().as_str(),
        created.location.directory.as_str(),
        PROVIDER,
        MODEL,
        page.data.len()
    );

    client
        .delete_session(&opened)
        .await
        .expect("live probe session cleanup");
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
}
