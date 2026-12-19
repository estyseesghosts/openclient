//! Background job lifecycle per session against the fake server.
//!
//! Jobs are read for every session a reader observes, and for every catalog
//! root, so the overview can say which idle roots still have background work.
//! The state never invents zero jobs for a server without the list.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use fake_opencode::server::FakeConfig;
use fake_opencode::server::MessageGate;
use fake_opencode::FakeServer;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use runtime::supervisor::ChildWatching;
use runtime::JobsState;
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

const PASSWORD: &str = "jobs-password";

#[path = "support/wait.rs"]
mod wait;

fn key(server: ServerId, id: &str) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(id).expect("session id"))
}

fn session(id: &str, project: &str, location: &str, title: &str) -> Value {
    json!({
        "id": id,
        "projectID": project,
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "cost": 0.0,
        "tokens": {
            "input": 0, "output": 0, "reasoning": 0,
            "cache": {"read": 0, "write": 0}
        },
        "time": {"created": 1.0, "updated": 2.0},
        "title": title,
        "location": {"directory": location},
        "outcome": "succeeded"
    })
}

fn config_for(sessions: Vec<Value>, title: &str) -> FakeConfig {
    let mut messages = HashMap::new();
    for item in &sessions {
        let id = item["id"].as_str().expect("session id").to_owned();
        messages.insert(
            id,
            vec![json!({
                "id": format!("msg_{title}"),
                "type": "assistant",
                "time": {"created": 2.0},
                "agent": "build",
                "model": {"id": "model", "providerID": "provider"},
                "content": [{"type": "text", "text": format!("{title} answer")}]
            })],
        );
    }
    FakeConfig {
        password: Some(PASSWORD.into()),
        sessions,
        messages,
        models: vec![json!({
            "id": "model",
            "modelID": "model",
            "providerID": "provider",
            "name": "Model",
            "type": "chat",
            "enabled": true
        })],
        agents: vec![json!({
            "id": "build",
            "name": "Build",
            "mode": "primary",
            "hidden": false,
            "request": {"settings": {}},
            "permissions": []
        })],
        ..FakeConfig::default()
    }
}

fn config(server: &FakeServer, id: ServerId, initial: &SessionKey) -> SupervisorConfig {
    config_with_storage(server, id, initial, None)
}

fn config_with_storage(
    server: &FakeServer,
    id: ServerId,
    initial: &SessionKey,
    storage: Option<storage_redb::StorageHandle>,
) -> SupervisorConfig {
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
        storage,
        residency: runtime::ResidencyBudget::default(),
    }
}

async fn wait_for(
    receiver: &mut watch::Receiver<Arc<ServerSnapshot>>,
    predicate: impl Fn(&ServerSnapshot) -> bool,
) -> Arc<ServerSnapshot> {
    wait::wait_watch(
        receiver,
        Duration::from_secs(10),
        |value| predicate(value),
        |snapshot| {
            format!(
                "timed out waiting for a snapshot: status={:?} error={:?}",
                snapshot.status, snapshot.last_error
            )
        },
    )
    .await
}

async fn wait_for_stage(
    receiver: &mut watch::Receiver<Arc<ServerSnapshot>>,
    stage: &str,
    predicate: impl Fn(&ServerSnapshot) -> bool,
) -> Arc<ServerSnapshot> {
    // The stage diagnostic rides along as the closure, not a third copy
    // of the wait loop.
    wait::wait_watch(
        receiver,
        Duration::from_secs(10),
        |value| predicate(value),
        |snapshot| {
            format!(
                "timed out waiting for {stage}: child_activity={:?} last_error={:?}",
                snapshot
                    .child_activity
                    .keys()
                    .map(|key| key.session().as_str().to_owned())
                    .collect::<Vec<_>>(),
                snapshot.last_error
            )
        },
    )
    .await
}

async fn emit(fake: &FakeServer, id: &str, kind: &str, data: Value) {
    fake.state()
        .emit(json!({
            "id": id,
            "created": 4_000_000_000_000.0,
            "type": kind,
            "data": data
        }))
        .await
        .expect("emit event");
}

fn job(id: &str, kind: &str, status: &str) -> Value {
    json!({"id": id, "kind": kind, "status": status, "title": id})
}

fn three_sessions() -> FakeConfig {
    config_for(
        vec![
            session("ses_a", "prj", "/srv/repo", "A"),
            session("ses_b", "prj", "/srv/repo", "B"),
            session("ses_c", "prj", "/srv/repo", "C"),
        ],
        "jobs",
    )
}

async fn wait_view(
    receiver: &mut watch::Receiver<Arc<SessionViewSnapshot>>,
    predicate: impl Fn(&SessionViewSnapshot) -> bool,
) -> Arc<SessionViewSnapshot> {
    wait::wait_watch(
        receiver,
        Duration::from_secs(10),
        |value| predicate(value),
        |_| "timed out waiting for a session view".to_owned(),
    )
    .await
}

fn job_ids(state: &JobsState) -> Option<Vec<(String, String)>> {
    match state {
        JobsState::Confirmed(jobs) => Some(
            jobs.iter()
                .map(|job| (job.id.clone(), job.status.clone()))
                .collect(),
        ),
        _ => None,
    }
}

async fn set_jobs(fake: &FakeServer, session: &str, jobs: Vec<Value>) {
    fake.state()
        .lock()
        .await
        .config
        .session_jobs
        .insert(session.into(), jobs);
}

async fn idle(fake: &FakeServer, event: &str, session: &str) {
    emit(fake, event, "session.idle", json!({"sessionID": session})).await;
}

async fn ready(handle: &runtime::ServerHandle) {
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot: &ServerSnapshot| {
        snapshot.status == runtime::ConnectionStatus::Ready
    })
    .await;
}

/// Waits until the fake has received a session-list request beyond
/// `after`, the observable that a refresh reached the server.
async fn wait_for_list(fake: &FakeServer, after: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let reads = fake.state().lock().await.session_list_reads;
        if reads > after {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no session-list read arrived after {after}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn job_reads(fake: &FakeServer) -> HashMap<String, usize> {
    fake.state()
        .lock()
        .await
        .job_reads
        .iter()
        .fold(HashMap::new(), |mut counts, session| {
            *counts.entry(session.clone()).or_default() += 1;
            counts
        })
}

#[tokio::test]
async fn a_background_sessions_jobs_update_while_another_is_displayed() {
    let mut settings = three_sessions();
    settings.session_jobs.insert(
        "ses_b".into(),
        vec![
            job("job_shell", "shell", "running"),
            job("job_agent", "subagent", "running"),
        ],
    );
    let fake = FakeServer::start(settings).await.expect("fake");
    let server = ServerId::new();
    let (a, b) = (key(server, "ses_a"), key(server, "ses_b"));
    let handle = runtime::spawn(config(&fake, server, &a));
    ready(&handle).await;
    let mut view = handle.subscribe_session(b.clone()).await.expect("B view");
    wait_view(&mut view, |snapshot| {
        job_ids(&snapshot.jobs).is_some_and(|jobs| jobs.len() == 2)
    })
    .await;

    // The subagent finishes while A stays displayed; B's idle event re-reads.
    set_jobs(
        &fake,
        "ses_b",
        vec![
            job("job_shell", "shell", "running"),
            job("job_agent", "subagent", "completed"),
        ],
    )
    .await;
    idle(&fake, "evt_b_idle", "ses_b").await;
    let snapshot = wait_view(&mut view, |snapshot| {
        job_ids(&snapshot.jobs).is_some_and(|jobs| {
            jobs.iter()
                .any(|(id, status)| id == "job_agent" && status == "completed")
        })
    })
    .await;
    assert_eq!(
        job_ids(&snapshot.jobs).expect("confirmed"),
        vec![
            ("job_shell".to_owned(), "running".to_owned()),
            ("job_agent".to_owned(), "completed".to_owned())
        ]
    );
    let displayed = handle
        .subscribe()
        .borrow()
        .active
        .as_ref()
        .map(|view| view.key.clone());
    assert_eq!(displayed, Some(a), "the displayed session never changed");

    // A stale job disappears when the server stops listing it.
    set_jobs(&fake, "ses_b", vec![job("job_shell", "shell", "running")]).await;
    idle(&fake, "evt_b_idle_2", "ses_b").await;
    wait_view(&mut view, |snapshot| {
        job_ids(&snapshot.jobs).is_some_and(|jobs| jobs.len() == 1)
    })
    .await;
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_job_registered_just_after_its_tool_call_is_found_by_a_deferred_probe() {
    let fake = FakeServer::start(three_sessions()).await.expect("fake");
    let server = ServerId::new();
    let (a, b) = (key(server, "ses_a"), key(server, "ses_b"));
    let handle = runtime::spawn(config(&fake, server, &a));
    ready(&handle).await;
    let mut view = handle.subscribe_session(b.clone()).await.expect("B view");
    wait_view(&mut view, |snapshot| job_ids(&snapshot.jobs).is_some()).await;

    emit(
        &fake,
        "evt_call",
        "session.tool.called",
        json!({
            "sessionID": "ses_b",
            "assistantMessageID": "msg_jobs",
            "id": "call_task",
            "input": {"description": "explore"},
            "executed": false
        }),
    )
    .await;
    // The server registers the job only after the call event was sent.
    set_jobs(&fake, "ses_b", vec![job("job_late", "subagent", "running")]).await;
    let snapshot = wait_view(&mut view, |snapshot| {
        job_ids(&snapshot.jobs).is_some_and(|jobs| !jobs.is_empty())
    })
    .await;
    assert_eq!(
        job_ids(&snapshot.jobs).expect("confirmed"),
        vec![("job_late".to_owned(), "running".to_owned())]
    );
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_burst_of_job_events_coalesces_into_one_follow_up_read() {
    let mut settings = three_sessions();
    let gate = MessageGate::default();
    settings
        .session_job_gates
        .insert("ses_b".into(), gate.clone());
    let fake = FakeServer::start(settings).await.expect("fake");
    let server = ServerId::new();
    let (a, b) = (key(server, "ses_a"), key(server, "ses_b"));
    let handle = runtime::spawn(config(&fake, server, &a));
    ready(&handle).await;
    let mut view = handle.subscribe_session(b.clone()).await.expect("B view");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !job_reads(&fake).await.contains_key("ses_b") {
        assert!(tokio::time::Instant::now() < deadline, "no job read for B");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut updates = handle.subscribe();
    for index in 0..20 {
        idle(&fake, &format!("evt_burst_{index}"), "ses_b").await;
    }
    // Sentinel: the event pump is FIFO, so when A's status lands the
    // actor has absorbed every burst event queued ahead of it. That is
    // the observable the old 200 ms sleep hoped for.
    emit(
        &fake,
        "evt_burst_sentinel",
        "session.status",
        json!({"sessionID": "ses_a", "status": {"type": "busy"}}),
    )
    .await;
    wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_a"
                && summary.activity == runtime::SessionActivity::Busy
        })
    })
    .await;
    gate.release.add_permits(8);
    wait_view(&mut view, |snapshot| job_ids(&snapshot.jobs).is_some()).await;
    // Wait for the follow-up read itself, then let the actor settle and
    // answer a second sentinel before counting: a third read could only
    // be spawned by applying the follow-up, which both waits cover.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let reads = job_reads(&fake).await;
        if reads.get("ses_b").copied() == Some(2) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "follow-up read never arrived: {reads:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    wait::wait_settled(&handle, Duration::from_secs(10)).await;
    emit(
        &fake,
        "evt_burst_drain",
        "session.status",
        json!({"sessionID": "ses_a", "status": {"type": "idle"}}),
    )
    .await;
    wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_a"
                && summary.activity == runtime::SessionActivity::Idle
        })
    })
    .await;
    wait::wait_settled(&handle, Duration::from_secs(10)).await;
    assert_eq!(
        job_reads(&fake).await.get("ses_b").copied(),
        Some(2),
        "one read in flight plus exactly one follow-up"
    );
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn unobserved_roots_are_read_and_unsupported_is_not_zero_jobs() {
    let mut settings = three_sessions();
    settings.jobs_unsupported = true;
    let fake = FakeServer::start(settings).await.expect("fake");
    let server = ServerId::new();
    let a = key(server, "ses_a");
    let handle = runtime::spawn(config(&fake, server, &a));
    ready(&handle).await;
    let mut view = handle
        .subscribe_session(key(server, "ses_b"))
        .await
        .expect("B view");
    let snapshot = wait_view(&mut view, |snapshot| {
        snapshot.jobs == JobsState::Unsupported
    })
    .await;
    assert_ne!(snapshot.jobs, JobsState::Confirmed(Vec::new()));

    let mut updates = handle.subscribe();
    idle(&fake, "evt_c_idle", "ses_c").await;
    idle(&fake, "evt_b_idle", "ses_b").await;
    // Sentinel behind both idles on the FIFO pump: once A answers, the
    // actor has handled C's idle too, so the absence assert below is
    // about C never being read, not about work still in flight.
    emit(
        &fake,
        "evt_unobserved_sentinel",
        "session.status",
        json!({"sessionID": "ses_a", "status": {"type": "busy"}}),
    )
    .await;
    wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_a"
                && summary.activity == runtime::SessionActivity::Busy
        })
    })
    .await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let reads = job_reads(&fake).await;
        if reads.get("ses_b").copied().unwrap_or_default() >= 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "B's idle never produced its read: {reads:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Every catalog root is read, observed or not: an idle root's background
    // job must reach the overview. C was never opened, yet its list was read.
    let reads = job_reads(&fake).await;
    assert!(
        reads.get("ses_c").copied().unwrap_or_default() >= 1,
        "an unobserved root is read for background state: {reads:?}"
    );
    assert!(reads.get("ses_b").copied().unwrap_or_default() >= 2);
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn an_unopened_root_publishes_its_running_job_count_in_the_catalog_resource() {
    // Regression: running jobs were read only for the open conversation, so an
    // idle root that was never opened showed no background work at all.
    let fake = FakeServer::start(three_sessions()).await.expect("fake");
    set_jobs(&fake, "ses_c", vec![job("job_c", "shell", "running")]).await;
    let server = ServerId::new();
    let a = key(server, "ses_a");
    let handle = runtime::spawn(config(&fake, server, &a));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot: &ServerSnapshot| {
        snapshot.resources.iter().any(|resource| {
            resource.key == key(server, "ses_c") && resource.running_jobs == Some(1)
        })
    })
    .await;
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

fn activity_of(snapshot: &ServerSnapshot, name: &str) -> Option<runtime::SessionActivity> {
    snapshot
        .sessions
        .iter()
        .find(|summary| summary.key.session().as_str() == name)
        .map(|summary| summary.activity.clone())
}

#[tokio::test]
async fn one_running_list_seeds_activity_for_sessions_nobody_opened() {
    // Regression: a session that was busy before this client connected stayed
    // Unknown until its next event, so it never showed as working.
    let mut settings = three_sessions();
    settings.running_sessions = Some(vec!["ses_c".into()]);
    let fake = FakeServer::start(settings).await.expect("fake");
    let server = ServerId::new();
    let a = key(server, "ses_a");
    let handle = runtime::spawn(config(&fake, server, &a));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        activity_of(snapshot, "ses_c") == Some(runtime::SessionActivity::Busy)
            && activity_of(snapshot, "ses_b") == Some(runtime::SessionActivity::Idle)
            && activity_of(snapshot, "ses_a") == Some(runtime::SessionActivity::Idle)
    })
    .await;
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn every_root_gets_its_job_count_from_one_server_wide_read() {
    // Cost: the job list is read once for the whole server, not once per root.
    let mut settings = three_sessions();
    settings
        .session_jobs
        .insert("ses_c".into(), vec![job("job_c", "shell", "running")]);
    let fake = FakeServer::start(settings).await.expect("fake");
    let server = ServerId::new();
    let a = key(server, "ses_a");
    let handle = runtime::spawn(config(&fake, server, &a));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.resources.iter().any(|resource| {
            resource.key == key(server, "ses_c") && resource.running_jobs == Some(1)
        }) && snapshot.resources.iter().any(|resource| {
            resource.key == key(server, "ses_b") && resource.running_jobs == Some(0)
        })
    })
    .await;
    let reads = job_reads(&fake).await;
    assert_eq!(
        reads.get("ses_c"),
        None,
        "no per-root read for an unopened root: {reads:?}"
    );
    assert!(
        reads.get("").copied().unwrap_or_default() >= 1,
        "the server-wide read ran: {reads:?}"
    );
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

fn child(id: &str, parent: &str, title: &str) -> Value {
    let mut value = session(id, "prj", "/srv/repo", title);
    value["parentID"] = json!(parent);
    value
}

#[tokio::test]
async fn a_headless_consumer_navigates_and_interrupts_children_of_an_unfocused_parent() {
    let mut settings = config_for(
        vec![
            session("ses_a", "prj", "/srv/repo", "A"),
            session("ses_b", "prj", "/srv/repo", "B"),
            // Two subagents with the same display title.
            child("ses_c1", "ses_b", "explore"),
            child("ses_c2", "ses_b", "explore"),
        ],
        "children",
    );
    settings
        .session_jobs
        .insert("ses_c1".into(), vec![job("job_c1", "subagent", "running")]);
    let fake = FakeServer::start(settings).await.expect("fake");
    let server = ServerId::new();
    let (a, b) = (key(server, "ses_a"), key(server, "ses_b"));
    let (c1, c2) = (key(server, "ses_c1"), key(server, "ses_c2"));
    let handle = runtime::spawn(config(&fake, server, &a));
    ready(&handle).await;

    let runtime::ChildrenOutcome::Loaded { children } = handle
        .list_children(b.clone(), harness_api::SessionFilter::default())
        .await
        .expect("children")
    else {
        panic!("children were not listed");
    };
    let mut keys: Vec<SessionKey> = children.iter().map(|child| child.key.clone()).collect();
    keys.sort_by(|left, right| left.session().as_str().cmp(right.session().as_str()));
    assert_eq!(
        keys,
        vec![c1.clone(), c2.clone()],
        "server order is not identity"
    );

    // A child turns busy while A stays displayed and B is not open at all.
    let mut updates = handle.subscribe();
    emit(
        &fake,
        "evt_c1_busy",
        "session.status",
        json!({"sessionID": "ses_c1", "status": {"type": "busy"}}),
    )
    .await;
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .children_of(&b)
            .iter()
            .any(|thread| thread.key == c1 && thread.activity == runtime::SessionActivity::Busy)
    })
    .await;
    let threads = snapshot.children_of(&b);
    assert_eq!(threads.len(), 2, "same titles stay distinct children");
    assert!(threads
        .iter()
        .any(|thread| thread.key == c2 && thread.activity != runtime::SessionActivity::Busy));
    assert!(snapshot.children_of(&a).is_empty());

    // Navigation into the child is a lease on its own key, with its own jobs.
    let mut view = handle.subscribe_session(c1.clone()).await.expect("C1 view");
    wait_view(&mut view, |snapshot| {
        job_ids(&snapshot.jobs).is_some_and(|jobs| jobs.len() == 1)
    })
    .await;
    assert_eq!(
        handle
            .subscribe()
            .borrow()
            .active
            .as_ref()
            .map(|view| view.key.clone()),
        Some(a.clone()),
        "opening a child never steals the displayed session"
    );

    // Interrupt goes to the child's own key through the shared handle.
    let target = handle.action_target(&c1).expect("C1 target");
    drop(
        handle
            .interrupt_child(target)
            .await
            .expect("interrupt reply"),
    );
    assert_eq!(
        fake.state().lock().await.interrupted_sessions,
        vec!["ses_c1".to_owned()]
    );

    // A reconnect replaces live badges with the server's list; the busy state
    // from the old connection's event is not resurrected.
    handle
        .replace_connection(config(&fake, server, &a).connection)
        .await
        .expect("replace");
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.status == runtime::ConnectionStatus::Ready
            && snapshot
                .children_of(&b)
                .iter()
                .any(|thread| thread.key == c1 && thread.activity != runtime::SessionActivity::Busy)
    })
    .await;
    assert_eq!(snapshot.children_of(&b).len(), 2);
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

fn running_shell(message: &str, shell_id: &str) -> Value {
    json!({
        "id": message,
        "type": "shell",
        "time": {"created": 3.0},
        "shellID": shell_id,
        "command": "cargo test",
        "status": "running",
        "output": {"output": "", "cursor": 0, "size": 0, "truncated": false}
    })
}

fn shell_tail(snapshot: &ServerSnapshot, session: &SessionKey) -> Option<String> {
    snapshot
        .shell_outputs
        .iter()
        .find(|view| &view.session == session)
        .map(|view| view.tail.clone())
}

#[tokio::test]
async fn shells_of_a_displayed_and_a_leased_session_are_watched_independently() {
    let mut settings = three_sessions();
    settings
        .messages
        .insert("ses_a".into(), vec![running_shell("msg_sh_a", "sh_a")]);
    settings
        .messages
        .insert("ses_b".into(), vec![running_shell("msg_sh_b", "sh_b")]);
    settings
        .shell_outputs
        .insert("sh_a".into(), "alpha line\n".into());
    settings
        .shell_outputs
        .insert("sh_b".into(), "beta line\n".into());
    let fake = FakeServer::start(settings).await.expect("fake");
    let server = ServerId::new();
    let (a, b) = (key(server, "ses_a"), key(server, "ses_b"));
    let handle = runtime::spawn(config(&fake, server, &a));
    ready(&handle).await;
    let view = handle.subscribe_session(b.clone()).await.expect("B view");
    let mut updates = handle.subscribe();
    let snapshot = wait_for(&mut updates, |snapshot| {
        shell_tail(snapshot, &a).is_some_and(|tail| tail.contains("alpha"))
            && shell_tail(snapshot, &b).is_some_and(|tail| tail.contains("beta"))
    })
    .await;
    assert_eq!(
        snapshot.shell_outputs.len(),
        2,
        "one tail per qualified shell"
    );

    // Dropping B's only reader retires B's watch, never A's.
    drop(view);
    let snapshot = wait_for(&mut updates, |snapshot| shell_tail(snapshot, &b).is_none()).await;
    assert!(shell_tail(&snapshot, &a).is_some_and(|tail| tail.contains("alpha")));
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[test]
fn a_timed_out_shell_is_unknown_until_the_job_list_confirms_it() {
    let shell_job = |status: &str| harness_api::JobInfo {
        id: "job_1".into(),
        session_id: None,
        kind: "shell".into(),
        status: status.into(),
        title: None,
        command: Some("cargo test".into()),
        description: None,
        shell_id: Some("sh_1".into()),
        child_session_id: None,
    };
    assert_eq!(
        JobsState::Unavailable.timed_out_shell("sh_1"),
        runtime::TimedOutShell::Unknown
    );
    assert_eq!(
        JobsState::Unsupported.timed_out_shell("sh_1"),
        runtime::TimedOutShell::Unknown
    );
    assert_eq!(
        JobsState::Stale(vec![shell_job("running")]).timed_out_shell("sh_1"),
        runtime::TimedOutShell::Unknown,
        "an old answer never claims the shell still runs"
    );
    assert_eq!(
        JobsState::Confirmed(vec![shell_job("running")]).timed_out_shell("sh_1"),
        runtime::TimedOutShell::RunningInBackground
    );
    assert_eq!(
        JobsState::Confirmed(vec![shell_job("completed")]).timed_out_shell("sh_1"),
        runtime::TimedOutShell::Stopped
    );
    assert_eq!(
        JobsState::Confirmed(vec![shell_job("running")]).timed_out_shell("sh_other"),
        runtime::TimedOutShell::Stopped,
        "another shell's job is not this shell's"
    );
}

// ---------------------------------------------------------------------------
// A8: bounded opt-in watch on running child sessions (`watch_children`).
// ---------------------------------------------------------------------------

fn child_job(id: &str, child_session: &str, status: &str) -> Value {
    json!({
        "id": id,
        "kind": "subagent",
        "status": status,
        "title": id,
        "childSessionID": child_session,
    })
}

/// A child session whose newest page holds one running `read` tool call.
fn child_with_running_read(id: &str, parent: &str, title: &str) -> Value {
    let mut value = child(id, parent, title);
    value["outcome"] = json!("running");
    value
}

fn running_read_messages(session_id: &str) -> Vec<Value> {
    vec![json!({
        "id": format!("msg_{session_id}"),
        "type": "assistant",
        "time": {"created": 2.0},
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "content": [
            {
                "type": "tool",
                "id": "call_read",
                "name": "read",
                "executed": false,
                "state": {
                    "status": "running",
                    "input": {"filePath": "src/lib.rs"},
                    "metadata": {}
                },
                "time": {"created": 3.0}
            },
            {"type": "text", "text": "working"}
        ]
    })]
}

async fn message_reads(fake: &FakeServer) -> Vec<String> {
    fake.state().lock().await.message_reads.clone()
}

/// Parent B with two children (C1, C2), both running subagent jobs on B.
fn two_running_children() -> FakeConfig {
    let mut settings = config_for(
        vec![
            session("ses_a", "prj", "/srv/repo", "A"),
            session("ses_b", "prj", "/srv/repo", "B"),
            child_with_running_read("ses_c1", "ses_b", "explore"),
            child_with_running_read("ses_c2", "ses_b", "explore"),
        ],
        "watch",
    );
    settings
        .messages
        .insert("ses_c1".into(), running_read_messages("ses_c1"));
    settings
        .messages
        .insert("ses_c2".into(), running_read_messages("ses_c2"));
    settings.session_jobs.insert(
        "ses_b".into(),
        vec![
            child_job("job_c1", "ses_c1", "running"),
            child_job("job_c2", "ses_c2", "running"),
        ],
    );
    settings
}

#[tokio::test]
async fn watching_a_parent_publishes_both_running_children_then_unsubscribes() {
    let settings = two_running_children();
    let fake = FakeServer::start(settings).await.expect("fake");
    let server = ServerId::new();
    let (a, b) = (key(server, "ses_a"), key(server, "ses_b"));
    let (c1, c2) = (key(server, "ses_c1"), key(server, "ses_c2"));
    let handle = runtime::spawn(config(&fake, server, &a));
    ready(&handle).await;
    let mut updates = handle.subscribe();
    assert!(
        handle.subscribe().borrow().child_activity.is_empty(),
        "nothing is watched before opting in"
    );

    handle
        .watch_children(b.clone(), ChildWatching::Watch)
        .await
        .expect("watch");

    // Parent B is not displayed, so its jobs are read for the watch alone.
    // Entries appear as soon as the jobs confirm; labels arrive once each
    // child's newest page has loaded.
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.child_activity.len() == 2
            && snapshot
                .child_activity
                .values()
                .all(|activity| activity.label.is_some())
    })
    .await;
    for child_key in [&c1, &c2] {
        let activity = &snapshot.child_activity[child_key];
        assert_eq!(&activity.session, child_key);
        assert_eq!(
            activity.label.as_deref(),
            Some("Read src/lib.rs"),
            "label of the newest running tool"
        );
        assert_eq!(
            activity.category,
            Some(projection::ToolCategory::Read),
            "category of the running tool"
        );
        assert_eq!(activity.tool_calls, 1, "tool calls from the loaded page");
    }

    // Observe B directly, as a foreground consumer would, so its job list
    // is re-read on lifecycle events (the pre-A8 mechanism); the watch
    // subscribes on top of the same read.
    let mut b_view = handle.subscribe_session(b.clone()).await.expect("B view");
    wait_view(&mut b_view, |snapshot| {
        job_ids(&snapshot.jobs).is_some_and(|jobs| jobs.len() == 2)
    })
    .await;
    // Finishing C1's job removes exactly C1; C2 stays watched. A bare idle
    // for a non-displayed parent still re-reads jobs once the parent itself
    // is the watched session.
    set_jobs(
        &fake,
        "ses_b",
        vec![
            child_job("job_c1", "ses_c1", "completed"),
            child_job("job_c2", "ses_c2", "running"),
        ],
    )
    .await;
    // Lifecycle events land on the child session; the watch re-reads the
    // parent's jobs in response (see `note_job_event`).
    emit(
        &fake,
        "evt_c1_tool_finished",
        "session.tool.success",
        json!({
            "sessionID": "ses_c1",
            "assistantMessageID": "msg_ses_c1",
            "id": "call_read",
            "content": [{"type": "text", "text": "ok"}],
            "executed": true
        }),
    )
    .await;
    idle(&fake, "evt_c1_idle_watch", "ses_c1").await;
    idle(&fake, "evt_b_idle_watch2", "ses_b").await;
    let snapshot = wait_for_stage(&mut updates, "c1-finished", |snapshot| {
        !snapshot.child_activity.contains_key(&c1)
    })
    .await;
    assert_eq!(snapshot.child_activity.len(), 1);

    // Disabling the watch removes every entry.
    handle
        .watch_children(b.clone(), ChildWatching::Unwatch)
        .await
        .expect("unwatch");
    let snapshot = wait_for(&mut updates, |snapshot| snapshot.child_activity.is_empty()).await;
    assert!(snapshot.child_activity.is_empty());
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn opening_a_watched_child_reuses_its_subscription() {
    let settings = two_running_children();
    let fake = FakeServer::start(settings).await.expect("fake");
    let server = ServerId::new();
    let (a, b) = (key(server, "ses_a"), key(server, "ses_b"));
    let c1 = key(server, "ses_c1");
    let handle = runtime::spawn(config(&fake, server, &a));
    ready(&handle).await;
    let mut updates = handle.subscribe();

    handle
        .watch_children(b.clone(), ChildWatching::Watch)
        .await
        .expect("watch");
    wait_for(&mut updates, |snapshot| {
        snapshot
            .child_activity
            .get(&c1)
            .is_some_and(|activity| activity.label.is_some())
    })
    .await;
    let reads_before = message_reads(&fake)
        .await
        .iter()
        .filter(|id| *id == "ses_c1")
        .count();
    assert!(
        reads_before >= 1,
        "the watch read C1's newest page once: {reads_before}"
    );

    // Open the child as the active session. The resident view the watch
    // created is reused: the open issues no fresh tail read for C1, and the
    // activity entry survives the route change.
    handle
        .send(ServerCommand::OpenSession(c1.clone()))
        .await
        .expect("open child");
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.active.as_ref().is_some_and(|view| view.key == c1)
            && snapshot.child_activity.contains_key(&c1)
    })
    .await;
    assert_eq!(snapshot.child_activity.len(), 2);
    let reads_after = message_reads(&fake)
        .await
        .iter()
        .filter(|id| *id == "ses_c1")
        .count();
    assert_eq!(
        reads_after, reads_before,
        "opening the child must not create a second subscription/read"
    );

    // Disabling the watch while the child is open keeps the child's own
    // subscription: it stays the active session with loaded history.
    handle
        .watch_children(b.clone(), ChildWatching::Unwatch)
        .await
        .expect("unwatch");
    let snapshot = wait_for(&mut updates, |snapshot| snapshot.child_activity.is_empty()).await;
    assert!(
        snapshot
            .active
            .as_ref()
            .is_some_and(|view| view.key == c1 && !view.items.is_empty()),
        "the opened child keeps its own subscription after the watch ends"
    );
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn changing_the_watched_parent_replaces_the_subscription() {
    let settings = two_running_children();
    let fake = FakeServer::start(settings).await.expect("fake");
    let server = ServerId::new();
    let (a, b) = (key(server, "ses_a"), key(server, "ses_b"));
    let c1 = key(server, "ses_c1");
    let handle = runtime::spawn(config(&fake, server, &a));
    ready(&handle).await;
    let mut updates = handle.subscribe();

    handle
        .watch_children(b.clone(), ChildWatching::Watch)
        .await
        .expect("watch B");
    wait_for(&mut updates, |snapshot| {
        snapshot.child_activity.contains_key(&c1)
    })
    .await;

    // A has no running child jobs: switching parents empties the map.
    handle
        .watch_children(a.clone(), ChildWatching::Watch)
        .await
        .expect("watch A");
    let snapshot = wait_for(&mut updates, |snapshot| snapshot.child_activity.is_empty()).await;
    assert!(snapshot.child_activity.is_empty());
    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[test]
fn ten_child_job_cycles_leave_no_subscription_behind() {
    // Runtime coverage of the full cycle lives in the test above; this
    // repeats it ten times through the same public handle so a leak
    // shows up as a still-published entry after every job ends. Ten
    // cycles run in the default suite; fifty belong in a scheduled soak.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let settings = two_running_children();
        let fake = FakeServer::start(settings).await.expect("fake");
        let server = ServerId::new();
        let (a, b) = (key(server, "ses_a"), key(server, "ses_b"));
        let c1 = key(server, "ses_c1");
        let handle = runtime::spawn(config(&fake, server, &a));
        ready(&handle).await;
        let mut updates = handle.subscribe();
        handle
            .watch_children(b.clone(), ChildWatching::Watch)
            .await
            .expect("watch");
        for cycle in 0..10 {
            set_jobs(
                &fake,
                "ses_b",
                vec![
                    child_job("job_c1", "ses_c1", "running"),
                    child_job("job_c2", "ses_c2", "running"),
                ],
            )
            .await;
            idle(&fake, &format!("evt_soak_{cycle}"), "ses_b").await;
            wait_for(&mut updates, |snapshot| {
                snapshot.child_activity.contains_key(&c1)
            })
            .await;
            set_jobs(
                &fake,
                "ses_b",
                vec![
                    child_job("job_c1", "ses_c1", "completed"),
                    child_job("job_c2", "ses_c2", "completed"),
                ],
            )
            .await;
            idle(&fake, &format!("evt_soak_end_{cycle}"), "ses_b").await;
            wait_for(&mut updates, |snapshot| snapshot.child_activity.is_empty()).await;
        }
        handle
            .watch_children(b, ChildWatching::Unwatch)
            .await
            .expect("unwatch");
        handle
            .send(ServerCommand::Shutdown)
            .await
            .expect("shutdown");
        fake.shutdown();
    });
}

#[tokio::test]
async fn children_admitted_from_a_child_listing_survive_a_root_refresh() {
    // The catalog pages the top-level list at most 10 x 200 sessions, and the
    // fake lists newest-first from the end of its vector. Fillers push the two
    // children past that window, so the root refresh omits them while the
    // child listing still returns them.
    let mut sessions = vec![
        child("ses_c1", "ses_b", "explore"),
        child("ses_c2", "ses_b", "explore"),
    ];
    sessions.extend(
        (0..2000).map(|index| session(&format!("ses_f{index:04}"), "prj", "/srv/repo", "filler")),
    );
    sessions.push(session("ses_a", "prj", "/srv/repo", "A"));
    sessions.push(session("ses_b", "prj", "/srv/repo", "B"));
    let fake = FakeServer::start(config_for(sessions, "children"))
        .await
        .expect("fake");
    let server = ServerId::new();
    let (a, b) = (key(server, "ses_a"), key(server, "ses_b"));
    let (c1, c2) = (key(server, "ses_c1"), key(server, "ses_c2"));
    let handle = runtime::spawn(config(&fake, server, &a));
    ready(&handle).await;

    let runtime::ChildrenOutcome::Loaded { .. } = handle
        .list_children(b.clone(), harness_api::SessionFilter::default())
        .await
        .expect("children")
    else {
        panic!("children were not listed");
    };
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| snapshot.children_of(&b).len() == 2).await;

    let lists_before = fake.state().lock().await.session_list_reads;
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh requested");
    // Driven by observables: the fake saw the list request, and the
    // supervisor settled after applying it. A sleep would pass while
    // the refresh was still in flight.
    wait_for_list(&fake, lists_before).await;
    wait::wait_settled(&handle, Duration::from_secs(10)).await;
    // Settled proves the actor received the refresh completion, not
    // that it applied it. This sentinel queues behind that dispatch on
    // the actor, so its publication proves the refresh was applied
    // before the absence assertions below.
    emit(
        &fake,
        "evt_root_refresh_sentinel",
        "session.status",
        json!({"sessionID": "ses_b", "status": {"type": "busy"}}),
    )
    .await;
    wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_b"
                && summary.activity == runtime::SessionActivity::Busy
        })
    })
    .await;
    let snapshot = updates.borrow().clone();
    let mut children: Vec<SessionKey> = snapshot
        .children_of(&b)
        .into_iter()
        .map(|thread| thread.key)
        .collect();
    children.sort_by(|left, right| left.session().as_str().cmp(right.session().as_str()));
    assert_eq!(
        children,
        vec![c1, c2],
        "children listed before a root refresh must survive it"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_complete_child_listing_that_omits_a_child_removes_it() {
    let sessions = vec![
        child("ses_c1", "ses_b", "explore"),
        child("ses_c2", "ses_b", "explore"),
        session("ses_a", "prj", "/srv/repo", "A"),
        session("ses_b", "prj", "/srv/repo", "B"),
    ];
    let fake = FakeServer::start(config_for(sessions, "children"))
        .await
        .expect("fake");
    let server = ServerId::new();
    let (a, b) = (key(server, "ses_a"), key(server, "ses_b"));
    let (c1, c2) = (key(server, "ses_c1"), key(server, "ses_c2"));
    let handle = runtime::spawn(config(&fake, server, &a));
    ready(&handle).await;

    let runtime::ChildrenOutcome::Loaded { .. } = handle
        .list_children(b.clone(), harness_api::SessionFilter::default())
        .await
        .expect("children")
    else {
        panic!("children were not listed");
    };
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| snapshot.children_of(&b).len() == 2).await;

    // The server drops C1 without a deletion event reaching this client.
    fake.state()
        .lock()
        .await
        .config
        .sessions
        .retain(|session| session["id"] != "ses_c1");
    let runtime::ChildrenOutcome::Loaded { children } = handle
        .list_children(b.clone(), harness_api::SessionFilter::default())
        .await
        .expect("children")
    else {
        panic!("children were not listed");
    };
    assert_eq!(
        children
            .iter()
            .map(|child| child.key.clone())
            .collect::<Vec<_>>(),
        vec![c2.clone()],
        "the listing names only the surviving child"
    );
    wait_for(&mut updates, |snapshot| {
        snapshot.children_of(&b).len() == 1 && snapshot.children_of(&b)[0].key == c2
    })
    .await;
    assert!(
        handle
            .snapshot()
            .sessions
            .iter()
            .all(|summary| summary.key != c1),
        "a complete child listing removes the child it omits"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn a_deleted_child_stays_gone_after_a_root_refresh() {
    let sessions = vec![
        child("ses_c1", "ses_b", "explore"),
        child("ses_c2", "ses_b", "explore"),
        session("ses_a", "prj", "/srv/repo", "A"),
        session("ses_b", "prj", "/srv/repo", "B"),
    ];
    let fake = FakeServer::start(config_for(sessions, "children"))
        .await
        .expect("fake");
    let server = ServerId::new();
    let (a, b) = (key(server, "ses_a"), key(server, "ses_b"));
    let (c1, c2) = (key(server, "ses_c1"), key(server, "ses_c2"));
    let handle = runtime::spawn(config(&fake, server, &a));
    ready(&handle).await;

    let runtime::ChildrenOutcome::Loaded { .. } = handle
        .list_children(b.clone(), harness_api::SessionFilter::default())
        .await
        .expect("children")
    else {
        panic!("children were not listed");
    };
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| snapshot.children_of(&b).len() == 2).await;

    let target = OperationTarget::new(
        c1.clone(),
        handle
            .snapshot()
            .sessions
            .iter()
            .find(|summary| summary.key == c1)
            .expect("child summary")
            .binding,
        handle.snapshot().epoch,
    );
    let outcome = handle.delete_session(target).await.expect("delete");
    assert_eq!(outcome, runtime::SessionMutationOutcome::Succeeded);
    wait_for(&mut updates, |snapshot| snapshot.children_of(&b).len() == 1).await;

    let lists_before = fake.state().lock().await.session_list_reads;
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh requested");
    // Driven by observables: the fake saw the list request, and the
    // supervisor settled after applying it. A sleep would pass while
    // the refresh was still in flight.
    wait_for_list(&fake, lists_before).await;
    wait::wait_settled(&handle, Duration::from_secs(10)).await;
    // Settled proves the actor received the refresh completion, not
    // that it applied it. This sentinel queues behind that dispatch on
    // the actor, so its publication proves the refresh was applied
    // before the absence assertions below.
    emit(
        &fake,
        "evt_root_refresh_sentinel",
        "session.status",
        json!({"sessionID": "ses_b", "status": {"type": "busy"}}),
    )
    .await;
    wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|summary| {
            summary.key.session().as_str() == "ses_b"
                && summary.activity == runtime::SessionActivity::Busy
        })
    })
    .await;
    let snapshot = updates.borrow().clone();
    let keys: Vec<SessionKey> = snapshot
        .children_of(&b)
        .into_iter()
        .map(|thread| thread.key)
        .collect();
    assert_eq!(keys, vec![c2], "a deleted child must not return");

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}
