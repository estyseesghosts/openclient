//! Shared lifecycle for every conformance scenario.
//!
//! A harness owns one storage worker, one registry, its fake servers, the
//! broadcast receiver and the shared coordinator. Scenarios obtain authoritative
//! targets and snapshots from the registry, but perform application decisions
//! through `client_core::ClientCoordinator`.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use client_core::ClientCoordinator;
use client_core::SessionSelection;
use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use fake_opencode::FakeServerState;
use harness_api::PromptDraft;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use runtime::ServerHandle;
use runtime::ServerRegistry;
use runtime::ServerSnapshot;
use runtime::SessionActivity;
use runtime::SupervisorConfig;
use serde_json::json;
use serde_json::Value;
use storage_redb::StorageConfig;
use tokio::sync::broadcast;
use transport::ClientLimits;
use transport::Credential;
use transport::SecretString;
use transport::ServerEndpoint;
use transport::TransportSecurity;

use crate::fixtures::PASSWORD;

/// Positive waits are bounded; a timeout is a failed guarantee, never a skip.
pub(crate) const WAIT: Duration = Duration::from_secs(10);

/// One fake server and the session its supervisor should open first.
pub(crate) struct ServerConfig {
    pub(crate) fake: FakeConfig,
    pub(crate) initial_session: &'static str,
}

impl ServerConfig {
    pub(crate) fn new(fake: FakeConfig, initial_session: &'static str) -> Self {
        Self {
            fake,
            initial_session,
        }
    }
}

/// What one server's first hydration must publish before a scenario starts.
struct Hydration {
    models: usize,
    agents: usize,
    commands: usize,
    forms: usize,
    permissions: usize,
}

impl Hydration {
    fn expected(spec: &ServerConfig) -> Self {
        let pending = |items: &std::collections::HashMap<String, Vec<Value>>| {
            items.get(spec.initial_session).map_or(0, Vec::len)
        };
        Self {
            models: spec.fake.models.len(),
            agents: spec.fake.agents.len(),
            commands: spec.fake.commands.len(),
            forms: pending(&spec.fake.forms),
            permissions: pending(&spec.fake.permissions),
        }
    }

    fn is_published(&self, snapshot: &ServerSnapshot) -> bool {
        snapshot.models.len() >= self.models
            && snapshot.agents.len() >= self.agents
            && snapshot.commands.len() >= self.commands
            && snapshot.forms.len() >= self.forms
            && snapshot.permissions.len() >= self.permissions
    }
}

/// A running conformance environment.
pub(crate) struct Harness {
    database: PathBuf,
    registry: Option<ServerRegistry>,
    updates: broadcast::Receiver<Arc<ServerSnapshot>>,
    fakes: Vec<Option<FakeServer>>,
    ids: Vec<ServerId>,
    initial_sessions: Vec<&'static str>,
    sequence: u64,
    pub(crate) client: ClientCoordinator<String>,
}

impl Harness {
    /// Starts every fake server, registers a supervisor for each and waits for
    /// the initial conversation to become ready. The first server is selected.
    pub(crate) async fn start(specs: Vec<ServerConfig>) -> Self {
        assert!(!specs.is_empty(), "a harness needs at least one server");
        let database = temp_database();
        let mut registry = ServerRegistry::new(
            &database,
            StorageConfig::default(),
            tokio::runtime::Handle::current(),
        )
        .expect("registry");
        let updates = registry.subscribe();
        let mut fakes = Vec::with_capacity(specs.len());
        let mut ids = Vec::with_capacity(specs.len());
        let mut initial_sessions = Vec::with_capacity(specs.len());

        let mut hydrations = Vec::with_capacity(specs.len());
        for spec in specs {
            hydrations.push(Hydration::expected(&spec));
            let fake = FakeServer::start(spec.fake).await.expect("fake server");
            let id = ServerId::new();
            registry
                .register(supervisor_config(&fake, id, spec.initial_session))
                .expect("register server");
            fakes.push(Some(fake));
            ids.push(id);
            initial_sessions.push(spec.initial_session);
        }

        let mut harness = Self {
            database,
            registry: Some(registry),
            updates,
            fakes,
            ids,
            initial_sessions,
            sequence: 0,
            client: ClientCoordinator::new(),
        };
        // `Ready` precedes the catalog and pending-input reads. A scenario that
        // started then would race them, so wait until they are published too.
        for (index, hydration) in hydrations.iter().enumerate() {
            harness
                .wait(index, |snapshot| {
                    snapshot.status == runtime::ConnectionStatus::Ready
                        && snapshot.active.is_some()
                        && hydration.is_published(snapshot)
                })
                .await;
        }
        // A published ready snapshot does not by itself prove that the SSE
        // reader has subscribed. Wait for the fake server to see the reader so
        // an early scripted event cannot be dropped.
        for index in 0..harness.fakes.len() {
            wait_for_subscriber(&harness.state(index)).await;
        }
        for index in 0..harness.ids.len() {
            let id = harness.ids[index];
            let handle = harness
                .registry()
                .handle(id)
                .expect("registered server handle");
            harness.client.attach(handle);
        }
        harness
            .client
            .select_server(harness.ids[0])
            .expect("select first");
        let first = harness.key(0, harness.initial_sessions[0]);
        harness
            .client
            .select(selection(&first))
            .expect("select first session");
        harness
    }

    pub(crate) fn id(&self, index: usize) -> ServerId {
        self.ids[index]
    }

    pub(crate) fn key(&self, index: usize, session: &str) -> SessionKey {
        key(self.ids[index], session)
    }

    pub(crate) fn registry(&self) -> &ServerRegistry {
        self.registry.as_ref().expect("registry is still running")
    }

    pub(crate) fn handle(&self, index: usize) -> ServerHandle {
        self.registry()
            .handle(self.ids[index])
            .expect("registered handle")
    }

    pub(crate) fn snapshot(&self, index: usize) -> Arc<ServerSnapshot> {
        self.registry()
            .snapshot(self.ids[index])
            .expect("server snapshot")
    }

    pub(crate) fn fake(&self, index: usize) -> &FakeServer {
        self.fakes[index]
            .as_ref()
            .expect("fake server is still running")
    }

    pub(crate) fn state(&self, index: usize) -> FakeServerState {
        self.fake(index).state()
    }

    /// Selects one conversation in the coordinator without changing any server.
    pub(crate) fn select(&mut self, index: usize, session: &str) -> SessionKey {
        let key = self.key(index, session);
        self.client
            .select(selection(&key))
            .expect("selecting a catalog session");
        key
    }

    pub(crate) fn select_key(&mut self, key: &SessionKey) {
        self.client
            .select(selection(key))
            .expect("selecting a catalog session");
    }

    /// Displays a conversation through the runtime's low-level display command.
    /// Application decisions still go through the coordinator.
    pub(crate) async fn open(&mut self, index: usize, session: &SessionKey) {
        self.handle(index)
            .send(runtime::ServerCommand::OpenSession(session.clone()))
            .await
            .expect("open session command");
        self.wait(index, |snapshot| {
            snapshot
                .active
                .as_ref()
                .is_some_and(|active| &active.key == session)
        })
        .await;
    }

    /// Waits for one server's published snapshot to satisfy a predicate.
    pub(crate) async fn wait(
        &mut self,
        index: usize,
        predicate: impl FnMut(&ServerSnapshot) -> bool,
    ) -> Arc<ServerSnapshot> {
        let Self {
            updates,
            registry,
            ids,
            ..
        } = self;
        wait_for(
            updates,
            registry.as_ref().expect("registry is still running"),
            ids[index],
            predicate,
        )
        .await
    }

    /// Emits one SSE event on a fake server with a monotonic envelope.
    pub(crate) async fn emit(&mut self, index: usize, kind: &str, data: Value) {
        self.sequence = self.sequence.wrapping_add(1);
        let id = format!("evt_consumer_{}", self.sequence);
        let created = 1000.0 + self.sequence as f64;
        self.state(index)
            .emit(json!({
                "id": id,
                "created": created,
                "type": kind,
                "data": data
            }))
            .await
            .expect("emit event");
    }

    /// Raises a permission the way a real server does: it is listed by the
    /// authoritative route as well as announced, so an initial hydration that
    /// is still in flight cannot legitimately drop it.
    pub(crate) async fn ask_permission(&mut self, index: usize, request: Value) {
        let session = request["sessionID"]
            .as_str()
            .expect("permission names its session")
            .to_owned();
        self.state(index)
            .lock()
            .await
            .config
            .permissions
            .entry(session)
            .or_default()
            .push(request.clone());
        self.emit(index, "permission.asked", request).await;
    }

    /// Stops the client side and returns after every supervisor mailbox closed.
    pub(crate) async fn shutdown_registry(&mut self) -> Vec<ServerHandle> {
        let handles: Vec<ServerHandle> = self
            .ids
            .iter()
            .map(|id| self.registry().handle(*id).expect("registered handle"))
            .collect();
        let registry = self.registry.take().expect("registry is still running");
        registry.shutdown().await.expect("shutdown registry");
        for handle in &handles {
            wait_handle_closed(handle).await;
        }
        handles
    }

    /// Removes the storage file after the registry has shut down. Returns
    /// whether the writer released it.
    pub(crate) async fn remove_database(&self) -> bool {
        for _ in 0..50 {
            match std::fs::remove_file(&self.database) {
                Ok(()) => return true,
                Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
        false
    }

    /// Stops every fake server that is still running.
    pub(crate) async fn shutdown_fakes(&mut self) {
        for fake in self.fakes.drain(..) {
            let Some(fake) = fake else {
                continue;
            };
            wait_no_subscribers(&fake.state()).await;
            fake.shutdown();
        }
    }

    /// Shuts down both sides and removes the storage file. Returns whether the
    /// file was released.
    pub(crate) async fn shutdown(&mut self) -> bool {
        let _handles = self.shutdown_registry().await;
        self.shutdown_fakes().await;
        self.remove_database().await
    }

    /// Stops one fake server without touching its supervisor. Used to simulate
    /// a host that disappeared.
    pub(crate) async fn stop_fake(&mut self, index: usize) {
        if let Some(fake) = self.fakes[index].take() {
            wait_no_subscribers(&fake.state()).await;
            fake.shutdown();
        }
    }

    /// Rejects the credential and reconnects, so the supervisor reports the
    /// typed unauthorized state while its cached catalog stays published.
    pub(crate) async fn revoke_auth(&self, index: usize) {
        let fake = self.fake(index);
        fake.state().revoke_auth().await;
        let spec = connection_spec(fake);
        let _ = self.handle(index).replace_connection(spec).await;
    }
}

pub(crate) fn selection(key: &SessionKey) -> SessionSelection {
    SessionSelection::new(key.server(), key.clone()).expect("selection server matches session")
}

pub(crate) fn key(server: ServerId, session: &str) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(session).expect("session id"))
}

pub(crate) fn draft(text: &str) -> PromptDraft {
    PromptDraft {
        text: text.to_owned(),
        ..PromptDraft::default()
    }
}

pub(crate) fn connection_spec(server: &FakeServer) -> runtime::ConnectionSpec {
    runtime::ConnectionSpec {
        connector: backend_opencode::OpenCodeConnector::shared(
            ServerEndpoint::parse(&server.base_url(), TransportSecurity::AllowPlaintext)
                .expect("test endpoint"),
            Some(Credential::Basic {
                username: "opencode".into(),
                password: SecretString::new(PASSWORD),
            }),
            ClientLimits::default(),
        ),
    }
}

/// A loopback endpoint that refuses every connection for as long as the
/// returned socket is held. The socket is bound but never listens, so nothing
/// else can be given its port in the meantime.
pub(crate) fn dead_endpoint() -> (ServerEndpoint, tokio::net::TcpSocket) {
    let refusing = tokio::net::TcpSocket::new_v4().expect("a TCP socket");
    refusing
        .bind(std::net::SocketAddr::from(([127, 0, 0, 1], 0)))
        .expect("reserve a port");
    let address = refusing.local_addr().expect("reserved address");
    let endpoint = ServerEndpoint::parse(
        &format!("http://{address}"),
        TransportSecurity::AllowPlaintext,
    )
    .expect("dead test endpoint");
    (endpoint, refusing)
}

pub(crate) fn supervisor_config(
    server: &FakeServer,
    id: ServerId,
    session: &str,
) -> SupervisorConfig {
    SupervisorConfig {
        server: id,
        connection: connection_spec(server),
        initial_session: Some(key(id, session)),
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    }
}

pub(crate) async fn wait_for(
    updates: &mut broadcast::Receiver<Arc<ServerSnapshot>>,
    registry: &ServerRegistry,
    server: ServerId,
    mut predicate: impl FnMut(&ServerSnapshot) -> bool,
) -> Arc<ServerSnapshot> {
    if let Some(snapshot) = registry.snapshot(server) {
        if predicate(&snapshot) {
            return snapshot;
        }
    }
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!remaining.is_zero(), "timed out waiting for a snapshot");
        match tokio::time::timeout(remaining, updates.recv()).await {
            Ok(Ok(snapshot)) => {
                if snapshot.server == server && predicate(&snapshot) {
                    return snapshot;
                }
            }
            Ok(Err(broadcast::error::RecvError::Lagged(_))) => {
                if let Some(snapshot) = registry.snapshot(server) {
                    if predicate(&snapshot) {
                        return snapshot;
                    }
                }
            }
            Ok(Err(broadcast::error::RecvError::Closed)) => {
                panic!("registry updates closed")
            }
            Err(_) => panic!("timed out waiting for a snapshot"),
        }
    }
}

pub(crate) fn is_busy(snapshot: &ServerSnapshot, key: &SessionKey) -> bool {
    snapshot
        .sessions
        .iter()
        .any(|summary| &summary.key == key && summary.activity == SessionActivity::Busy)
}

pub(crate) async fn wait_for_inbox(
    harness: &mut Harness,
    index: usize,
    text: &str,
) -> harness_api::InboxUser {
    let snapshot = harness
        .wait(index, |snapshot| {
            snapshot.inbox.iter().any(|item| item.payload.text == text)
        })
        .await;
    snapshot
        .inbox
        .iter()
        .find(|item| item.payload.text == text)
        .cloned()
        .expect("admitted inbox item")
}

pub(crate) async fn wait_for_permission(
    harness: &mut Harness,
    index: usize,
    request: &str,
) -> runtime::PermissionView {
    let snapshot = harness
        .wait(index, |snapshot| {
            snapshot
                .permissions
                .iter()
                .any(|permission| permission.request.id.as_str() == request)
        })
        .await;
    snapshot
        .permissions
        .iter()
        .find(|permission| permission.request.id.as_str() == request)
        .cloned()
        .expect("permission view")
}

pub(crate) async fn wait_for_form(
    harness: &mut Harness,
    index: usize,
    request: &str,
) -> runtime::FormView {
    let snapshot = harness
        .wait(index, |snapshot| {
            snapshot
                .forms
                .iter()
                .any(|form| form.form.id.as_str() == request)
        })
        .await;
    snapshot
        .forms
        .iter()
        .find(|form| form.form.id.as_str() == request)
        .cloned()
        .expect("form view")
}

pub(crate) async fn wait_handle_closed(handle: &ServerHandle) {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if handle.is_closed() {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "supervisor mailbox stayed open after shutdown"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_for_subscriber(state: &FakeServerState) {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if state.lock().await.event_bus.receiver_count() > 0 {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the supervisor never subscribed to the fake server's events"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

pub(crate) async fn wait_no_subscribers(state: &FakeServerState) {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if state.lock().await.event_bus.receiver_count() == 0 {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "an SSE reader outlived registry shutdown"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn temp_database() -> PathBuf {
    std::env::temp_dir().join(format!("sandcat-core-conformance-{}.redb", ServerId::new()))
}
