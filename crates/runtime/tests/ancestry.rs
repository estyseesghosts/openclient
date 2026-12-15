//! Authoritative ancestry verification against the fake server.
//!
//! The session catalog deliberately omits intermediate ancestors, so every
//! descendant proof here needs server reads. Each test states which reads the
//! verifier may make and checks the fake's request log.

use std::collections::HashMap;
use std::time::Duration;

use fake_opencode::server::FakeConfig;
use fake_opencode::server::MessageGate;
use fake_opencode::FakeServer;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use runtime::ancestry::AncestryVerdict;
use runtime::ancestry::AncestryVerifier;
use runtime::ancestry::UnrelatedReason;
use runtime::ancestry::UnresolvedReason;
use runtime::ancestry::VerifierLimits;
use runtime::ConnectionStatus;
use runtime::ServerCommand;
use runtime::ServerHandle;
use runtime::SupervisorConfig;
use serde_json::json;
use serde_json::Value;
use transport::ClientLimits;
use transport::Credential;
use transport::SecretString;
use transport::ServerEndpoint;
use transport::TransportSecurity;

const PASSWORD: &str = "ancestry-password";

#[path = "support/wait.rs"]
mod wait;

fn key(server: ServerId, id: &str) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(id).expect("session id"))
}

fn session(id: &str, parent: Option<&str>) -> Value {
    let mut value = json!({
        "id": id,
        "projectID": "prj_shared",
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "cost": 0.0,
        "tokens": {
            "input": 0, "output": 0, "reasoning": 0,
            "cache": {"read": 0, "write": 0}
        },
        "time": {"created": 1.0, "updated": 2.0},
        "title": id,
        "location": {"directory": "/srv/repo"},
        "outcome": "succeeded"
    });
    if let Some(parent) = parent {
        value["parentID"] = json!(parent);
    }
    value
}

/// Lists only the displayed parent and an unrelated root; every descendant
/// and broken chain is reachable only through `GET /api/session/{id}`.
fn fake_config() -> FakeConfig {
    let listed = vec![session("ses_parent", None), session("ses_other", None)];
    let mut messages = HashMap::new();
    for item in &listed {
        messages.insert(item["id"].as_str().expect("id").to_owned(), Vec::new());
    }
    FakeConfig {
        password: Some(PASSWORD.into()),
        sessions: listed,
        messages,
        unlisted_sessions: vec![
            session("ses_mid", Some("ses_parent")),
            session("ses_child", Some("ses_mid")),
            session("ses_orphan", Some("ses_gone")),
            session("ses_cycle_a", Some("ses_cycle_b")),
            session("ses_cycle_b", Some("ses_cycle_a")),
            session("ses_stray", Some("ses_other")),
        ],
        ..FakeConfig::default()
    }
}

fn config(server: &FakeServer, id: ServerId) -> SupervisorConfig {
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
        initial_session: None,
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    }
}

async fn ready(fake: &FakeServer, server: ServerId) -> ServerHandle {
    let handle = runtime::spawn(config(fake, server));
    let mut updates = handle.subscribe();
    wait::wait_watch(
        &mut updates,
        Duration::from_secs(5),
        |snapshot| snapshot.status == ConnectionStatus::Ready && snapshot.sessions.len() == 2,
        |snapshot| {
            format!(
                "supervisor not ready: status={:?} sessions={} error={:?}",
                snapshot.status,
                snapshot.sessions.len(),
                snapshot.last_error
            )
        },
    )
    .await;
    handle
}

async fn reads(fake: &FakeServer, id: &str) -> usize {
    fake.state()
        .lock()
        .await
        .session_reads
        .iter()
        .filter(|read| read.as_str() == id)
        .count()
}

async fn shutdown(handle: ServerHandle, fake: FakeServer) {
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn an_uncatalogued_descendant_is_verified_through_server_reads() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let handle = ready(&fake, server).await;
    let verifier = AncestryVerifier::new(handle.clone(), VerifierLimits::default());
    let parent = key(server, "ses_parent");

    assert_eq!(
        verifier.verify(&parent, &key(server, "ses_child")).await,
        AncestryVerdict::Verified { depth: 2 }
    );
    assert_eq!(reads(&fake, "ses_child").await, 1);
    assert_eq!(reads(&fake, "ses_mid").await, 1);
    assert_eq!(
        reads(&fake, "ses_parent").await,
        0,
        "the catalogued parent is not read"
    );

    // Verified evidence is reused on the same connection.
    assert!(verifier
        .verify(&parent, &key(server, "ses_child"))
        .await
        .is_owned());
    assert_eq!(reads(&fake, "ses_child").await, 1);
    assert_eq!(
        verifier.verify(&parent, &parent).await,
        AncestryVerdict::Verified { depth: 0 }
    );
    shutdown(handle, fake).await;
}

#[tokio::test]
async fn broken_chains_are_unrelated_or_unresolved_never_owned() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let handle = ready(&fake, server).await;
    let verifier = AncestryVerifier::new(handle.clone(), VerifierLimits::default());
    let parent = key(server, "ses_parent");

    let orphan = verifier.verify(&parent, &key(server, "ses_orphan")).await;
    assert_eq!(
        orphan,
        AncestryVerdict::Unrelated(UnrelatedReason::MissingSession(
            SessionId::try_new("ses_gone").expect("id")
        ))
    );
    let cycle = verifier.verify(&parent, &key(server, "ses_cycle_a")).await;
    assert!(
        matches!(
            cycle,
            AncestryVerdict::Unresolved(UnresolvedReason::Cycle(_))
        ),
        "{cycle:?}"
    );
    assert_eq!(
        verifier.verify(&parent, &key(server, "ses_stray")).await,
        AncestryVerdict::Unrelated(UnrelatedReason::ReachedRoot),
        "a child of another root is not the displayed parent's"
    );
    for verdict in [orphan, cycle] {
        assert!(!verdict.is_owned());
    }

    let shallow = AncestryVerifier::new(
        handle.clone(),
        VerifierLimits {
            max_depth: 1,
            ..VerifierLimits::default()
        },
    );
    assert_eq!(
        shallow.verify(&parent, &key(server, "ses_child")).await,
        AncestryVerdict::Unresolved(UnresolvedReason::DepthLimit)
    );
    shutdown(handle, fake).await;
}

#[tokio::test]
async fn identical_ids_on_another_server_are_foreign() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let handle = ready(&fake, server).await;
    let verifier = AncestryVerifier::new(handle.clone(), VerifierLimits::default());
    let elsewhere = ServerId::new();

    assert_eq!(
        verifier
            .verify(&key(server, "ses_parent"), &key(elsewhere, "ses_child"))
            .await,
        AncestryVerdict::Unrelated(UnrelatedReason::ForeignServer)
    );
    assert_eq!(
        verifier
            .verify(&key(elsewhere, "ses_parent"), &key(elsewhere, "ses_child"))
            .await,
        AncestryVerdict::Unrelated(UnrelatedReason::ForeignServer),
        "a verifier never answers for a server it does not supervise"
    );
    assert!(fake.state().lock().await.session_reads.is_empty());
    shutdown(handle, fake).await;
}

#[tokio::test]
async fn concurrent_checks_share_one_read_and_a_stalled_read_times_out() {
    let mut settings = fake_config();
    let gate = MessageGate::default();
    settings.session_get_gate = Some(gate.clone());
    let fake = FakeServer::start(settings).await.expect("fake server");
    let server = ServerId::new();
    let handle = ready(&fake, server).await;
    let verifier = AncestryVerifier::new(
        handle.clone(),
        VerifierLimits {
            read_timeout: Duration::from_millis(200),
            max_outstanding: 1,
            ..VerifierLimits::default()
        },
    );
    let parent = key(server, "ses_parent");
    // Register before the read starts: the fake wakes only current waiters.
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();

    let first = tokio::spawn({
        let verifier = verifier.clone();
        let parent = parent.clone();
        async move { verifier.verify(&parent, &key(server, "ses_mid")).await }
    });
    let second = tokio::spawn({
        let verifier = verifier.clone();
        let parent = parent.clone();
        async move { verifier.verify(&parent, &key(server, "ses_mid")).await }
    });
    // A third session's lookup cannot start while the cap is in use.
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("the shared read reaches the server");
    assert_eq!(
        verifier.verify(&parent, &key(server, "ses_orphan")).await,
        AncestryVerdict::Unresolved(UnresolvedReason::Saturated)
    );

    let stalled = AncestryVerdict::Unresolved(UnresolvedReason::Timeout(
        SessionId::try_new("ses_mid").expect("id"),
    ));
    assert_eq!(first.await.expect("first"), stalled);
    assert_eq!(second.await.expect("second"), stalled);
    assert_eq!(reads(&fake, "ses_mid").await, 1, "one read served both");

    // A timeout is not evidence: once the server answers, a retry proves it.
    gate.release.add_permits(16);
    assert_eq!(
        verifier.verify(&parent, &key(server, "ses_mid")).await,
        AncestryVerdict::Verified { depth: 1 }
    );
    shutdown(handle, fake).await;
}

#[tokio::test]
async fn evidence_is_discarded_after_the_connection_is_replaced() {
    let fake = FakeServer::start(fake_config()).await.expect("fake server");
    let server = ServerId::new();
    let handle = ready(&fake, server).await;
    let verifier = AncestryVerifier::new(handle.clone(), VerifierLimits::default());
    let parent = key(server, "ses_parent");
    assert!(verifier
        .verify(&parent, &key(server, "ses_mid"))
        .await
        .is_owned());
    let before = handle.snapshot().epoch;

    handle
        .replace_connection(config(&fake, server).connection)
        .await
        .expect("replace");
    let mut updates = handle.subscribe();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            {
                let snapshot = updates.borrow_and_update();
                if snapshot.epoch != before && snapshot.status == ConnectionStatus::Ready {
                    return;
                }
            }
            updates.changed().await.expect("supervisor running");
        }
    })
    .await
    .expect("reconnected");

    assert!(verifier
        .verify(&parent, &key(server, "ses_mid"))
        .await
        .is_owned());
    assert_eq!(
        reads(&fake, "ses_mid").await,
        2,
        "the new connection re-proves the link"
    );

    verifier.invalidate(&key(server, "ses_mid"));
    assert!(verifier
        .verify(&parent, &key(server, "ses_mid"))
        .await
        .is_owned());
    assert_eq!(
        reads(&fake, "ses_mid").await,
        3,
        "invalidated evidence is re-read"
    );
    shutdown(handle, fake).await;
}
