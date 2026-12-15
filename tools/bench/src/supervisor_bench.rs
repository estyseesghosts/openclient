//! Measures the network event and supervisor publication path.
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use runtime::ConnectionStatus;
use runtime::ServerCommand;
use runtime::ServerSnapshot;
use runtime::SupervisorConfig;
use serde_json::json;
use tokio::sync::watch;
use transport::ClientLimits;
use transport::ServerEndpoint;
use transport::TransportSecurity;

use crate::Iterations;
use crate::Stats;

async fn wait_for(
    updates: &mut watch::Receiver<Arc<ServerSnapshot>>,
    predicate: impl Fn(&ServerSnapshot) -> bool,
) -> Arc<ServerSnapshot> {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let snapshot = updates.borrow_and_update().clone();
            if predicate(&snapshot) {
                return snapshot;
            }
            updates.changed().await.expect("supervisor stays alive");
        }
    })
    .await
    .expect("supervisor publishes the expected transcript")
}

pub(super) fn measure_burst(iterations: Iterations) -> Stats {
    let executor = tokio::runtime::Runtime::new().expect("benchmark runtime");
    let (fake, handle, mut updates) = executor.block_on(async {
        let mut messages = Vec::new();
        for index in 0..199 {
            messages.push(json!({
                "id": format!("msg_{index}"),
                "type": "user",
                "time": {"created": index},
                "text": "A historical message for the publication benchmark."
            }));
        }
        messages.push(json!({
            "id": "msg_assistant",
            "type": "assistant",
            "time": {"created": 200},
            "agent": "build",
            "model": {"id": "model", "providerID": "provider"},
            "content": [{"type": "text", "text": "answer"}]
        }));
        let mut history = HashMap::new();
        history.insert("ses_bench".to_owned(), messages.clone());
        history.insert("ses_inactive".to_owned(), messages);
        let fake = FakeServer::start(FakeConfig {
            sessions: ["ses_bench", "ses_inactive"].into_iter().map(|id| json!({
                "id": id,
                "projectID": "prj_bench",
                "agent": "build",
                "model": {"id": "model", "providerID": "provider"},
                "cost": 0.0,
                "tokens": {"input": 0, "output": 0, "reasoning": 0, "cache": {"read": 0, "write": 0}},
                "time": {"created": 1.0, "updated": 2.0},
                "title": "Benchmark",
                "location": {"directory": "/srv/bench"},
                "outcome": "succeeded"
            })).collect(),
            messages: history,
            ..FakeConfig::default()
        })
        .await
        .expect("fake server starts");
        let server = ServerId::new();
        let session = SessionKey::new(server, SessionId::try_new("ses_bench").expect("session id"));
        let endpoint = ServerEndpoint::parse(&fake.base_url(), TransportSecurity::AllowPlaintext)
            .expect("fake server endpoint");
        let handle = runtime::spawn(SupervisorConfig {
            server,
            connection: runtime::ConnectionSpec {
                connector: backend_opencode::OpenCodeConnector::shared(
                    endpoint,
                    None,
                    ClientLimits::default(),
                ),
            },
            initial_session: Some(session),
            storage: None,
            residency: runtime::ResidencyBudget {
                max_unleased_views: 0,
                max_unleased_bytes: 0,
            },
        });
        let mut updates = handle.subscribe();
        let snapshot = wait_for(&mut updates, |snapshot| {
            snapshot.status == ConnectionStatus::Ready
                && snapshot.sessions.len() == 2
                && snapshot.active.as_ref().is_some_and(|active| {
                    active.items.iter().any(|item| item.body == "answer")
                })
        })
        .await;
        assert!(snapshot.active.as_ref().expect("active session").items.len() > 100);
        drop(snapshot);
        let inactive = SessionKey::new(
            server,
            SessionId::try_new("ses_inactive").expect("inactive session id"),
        );
        #[cfg(feature = "heap")]
        let before = dhat::HeapStats::get().curr_bytes;
        let mut view = handle
            .subscribe_session(inactive.clone())
            .await
            .expect("subscribe to inactive session");
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let loaded = {
                    let snapshot = view.borrow_and_update();
                    snapshot.history_loaded && snapshot.items.len() > 100
                };
                if loaded {
                    break;
                }
                view.changed().await.expect("session view stays alive");
            }
        })
        .await
        .expect("inactive history loads");
        #[cfg(feature = "heap")]
        let loaded = dhat::HeapStats::get().curr_bytes;
        drop(view);
        let released = wait_for(&mut updates, |snapshot| {
            snapshot.resources.iter().any(|resource| {
                resource.key == inactive && resource.transcript == runtime::TranscriptState::Released
            })
        })
        .await;
        drop(released);
        #[cfg(feature = "heap")]
        {
            // These are process-wide snapshots, including the fake server and
            // other asynchronous work. They are not per-session byte counts.
            let after = dhat::HeapStats::get().curr_bytes;
            eprintln!(
                "heap supervisor_inactive_release process_live_bytes_before={before} loaded={loaded} released={after}"
            );
        }
        (fake, handle, updates)
    });

    let mut iteration = 0_usize;
    let mut previous_revision = updates.borrow().transcript_revision;
    let stats = crate::measure("supervisor_sse_burst_100", iterations, || {
        executor.block_on(async {
            // OC-08#16: a fresh assistant message per iteration keeps
            // every sample a fixed 100-delta burst onto a fresh body,
            // instead of growing the same body without bound.
            iteration += 1;
            let message_id = format!("msg_assistant_{iteration}");
            // A distinct delta body per iteration: the wait below can
            // then only match this iteration's message, never a prior
            // iteration's identical 100-x body (OC-08#16 review).
            let delta = format!("{iteration:04}");
            let mut emitted = 0_usize;
            for _ in 0..100 {
                emitted += 1;
                fake.state()
                    .emit(json!({
                        "id": format!("evt_{iteration}_{emitted}"),
                        "created": 3.0,
                        "type": "session.text.delta",
                        "data": {
                            "sessionID": "ses_bench",
                            "assistantMessageID": message_id,
                            "ordinal": 0,
                            "delta": delta
                        }
                    }))
                    .await
                    .expect("emit benchmark delta");
            }
            let expected = delta.repeat(emitted);
            let snapshot = wait_for(&mut updates, |snapshot| {
                snapshot
                    .active
                    .as_ref()
                    .is_some_and(|active| active.items.iter().any(|item| item.body == expected))
            })
            .await;
            assert!(snapshot.transcript_revision > previous_revision);
            previous_revision = snapshot.transcript_revision;
        });
    });
    executor.block_on(async {
        handle
            .send(ServerCommand::Shutdown)
            .await
            .expect("shutdown");
    });
    fake.shutdown();
    stats
}
