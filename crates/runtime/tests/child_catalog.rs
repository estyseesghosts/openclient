//! Child sessions through the fake Amaretto daemon. Its root listing sends
//! `include_children: false`, so a root refresh never returns a child and
//! must not be read as proof that a listed child is gone.
#![cfg(unix)]

use std::sync::Arc;
use std::time::Duration;

use backend_amaretto::AmarettoConnector;
use fake_amaretto::session_meta;
use fake_amaretto::FakeDaemon;
use fake_amaretto::Scenario;
use fake_amaretto::SessionScenario;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use runtime::ChildrenOutcome;
use runtime::ConnectionStatus;
use runtime::ServerCommand;
use runtime::ServerSnapshot;
use runtime::SupervisorConfig;
use tokio::sync::watch;

#[path = "support/wait.rs"]
mod wait;

const ROOT: &str = "ses_root";
const PARENT: &str = "ses_parent";
const CHILD_ONE: &str = "ses_child_one";
const CHILD_TWO: &str = "ses_child_two";

fn key(server: ServerId, id: &str) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(id).expect("session id"))
}

fn child_meta(id: &str, parent: &str) -> amaretto_proto::client::SessionMeta {
    let mut meta = session_meta(id);
    meta.parent_id = Some(parent.to_owned());
    meta.kind = "subagent".to_owned();
    meta
}

async fn wait_snapshot(
    updates: &mut watch::Receiver<Arc<ServerSnapshot>>,
    ready: impl Fn(&ServerSnapshot) -> bool,
) {
    wait::wait_watch(
        updates,
        Duration::from_secs(15),
        |value| ready(value),
        |snapshot| {
            format!(
                "timed out waiting for snapshot: error={:?}",
                snapshot.last_error
            )
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_root_refresh_that_omits_listed_children_keeps_them() {
    let scenario = Scenario::default()
        .with_session(SessionScenario::new(session_meta(ROOT)))
        .with_session(SessionScenario::new(session_meta(PARENT)))
        .with_session(SessionScenario::new(child_meta(CHILD_ONE, PARENT)))
        .with_session(SessionScenario::new(child_meta(CHILD_TWO, PARENT)));
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let server = ServerId::new();
    let (root, parent) = (key(server, ROOT), key(server, PARENT));
    let (one, two) = (key(server, CHILD_ONE), key(server, CHILD_TWO));
    let handle = runtime::spawn(SupervisorConfig {
        server,
        connection: runtime::ConnectionSpec {
            connector: Arc::new(AmarettoConnector::new(daemon.socket_path().to_path_buf()))
                as Arc<dyn harness_api::Connector>,
        },
        initial_session: Some(root.clone()),
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    });
    let mut updates = handle.subscribe();
    wait_snapshot(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
    })
    .await;

    let ChildrenOutcome::Loaded { .. } = handle
        .list_children(parent.clone(), harness_api::SessionFilter::default())
        .await
        .expect("children")
    else {
        panic!("children were not listed");
    };
    wait_snapshot(&mut updates, |snapshot| {
        snapshot.children_of(&parent).len() == 2
    })
    .await;

    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh requested");
    // Settled proves receipt, not application. A following refresh
    // closes that gap: the actor enters its retirement only after
    // finishing the first refresh dispatch, so observing it proves the
    // first refresh was applied before absence is asserted.
    wait::wait_settled(&handle, Duration::from_secs(15)).await;
    let retired_through_refresh = handle.request_stats().retired;
    handle
        .send(ServerCommand::refresh())
        .await
        .expect("refresh requested");
    wait::wait_retired(&handle, retired_through_refresh, Duration::from_secs(15)).await;

    let snapshot = updates.borrow().clone();
    let mut children: Vec<SessionKey> = snapshot
        .children_of(&parent)
        .into_iter()
        .map(|thread| thread.key)
        .collect();
    children.sort_by(|left, right| left.session().as_str().cmp(right.session().as_str()));
    assert_eq!(
        children,
        vec![one, two],
        "a root refresh never lists children, so it must not drop them"
    );

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    daemon.shutdown().await;
}
