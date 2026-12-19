//! Multi-server coordination.
//!
//! One runtime and one storage writer serve several independent supervisors.
//! Registration is explicit, every supervisor keeps its own snapshot stream,
//! and commands are routed by the server captured in their `OperationTarget`;
//! there is no global "current server". Window selection is presentation state
//! held here separately from connection lifetime: selecting a server never
//! creates, replaces or drops a connection.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use identity::OperationTarget;
use identity::ServerId;
use identity::SessionKey;
use storage_redb::StorageConfig;
use storage_redb::StorageError;
use storage_redb::StorageHandle;
use storage_redb::StorageWorker;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;

use crate::RuntimeError;
use crate::ServerCommand;
use crate::ServerHandle;
use crate::ServerSnapshot;
use crate::SupervisorConfig;

/// Why a registry operation was refused.
#[derive(Debug, thiserror::Error)]
pub enum RegistryError {
    /// The server identity is already present.
    #[error("server {0} is already registered")]
    Duplicate(ServerId),
    /// No supervisor is registered for this identity.
    #[error("server {0} is not registered")]
    Unknown(ServerId),
    /// The target was issued under a replaced connection.
    #[error("target for server {server} belongs to an older connection")]
    StaleTarget {
        /// Owning server.
        server: ServerId,
    },
    /// The supplied target and the command name different servers.
    #[error("target for server {target} cannot route a command for server {command}")]
    TargetMismatch {
        /// Server named by the routing target.
        target: ServerId,
        /// Server named by the command payload.
        command: ServerId,
    },
    /// The supplied target and the command name different sessions.
    #[error("target for session {target} cannot route a command for session {command}")]
    SessionMismatch {
        /// Session named by the routing target.
        target: SessionKey,
        /// Session named by the command payload.
        command: SessionKey,
    },
    /// The target's session binding is no longer the authoritative binding.
    #[error("target for session {session} on server {server} has a stale binding")]
    StaleBinding {
        /// Owning server.
        server: ServerId,
        /// Session whose binding moved.
        session: SessionKey,
    },
    /// The supervisor already stopped.
    #[error(transparent)]
    Runtime(#[from] RuntimeError),
    /// The storage writer failed.
    #[error(transparent)]
    Storage(#[from] StorageError),
}

struct Entry {
    handle: ServerHandle,
    forwarder: JoinHandle<()>,
}

impl Drop for Entry {
    fn drop(&mut self) {
        self.forwarder.abort();
    }
}

/// Owns several supervisors and their shared storage writer.
///
/// Navigation selection is deliberately **not** a registry field. A client
/// keeps its qualified selection in `client-core`; this type only coordinates
/// server lifetimes, snapshots and routing.
pub struct ServerRegistry {
    runtime: tokio::runtime::Handle,
    // Optional only so the consuming shutdown can take and join the worker
    // while this type implements Drop for the plain-drop path.
    worker: Option<StorageWorker>,
    storage: StorageHandle,
    servers: BTreeMap<ServerId, Entry>,
    updates: broadcast::Sender<Arc<ServerSnapshot>>,
}

impl std::fmt::Debug for ServerRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerRegistry")
            .field("servers", &self.servers.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

impl Drop for ServerRegistry {
    /// Dropping the registry kicks off supervisor shutdown instead of
    /// detaching the actors. Each handle gets its joined shutdown on the
    /// registry's runtime; the snapshot forwarders abort with their
    /// entries. An explicit [`ServerRegistry::shutdown`] empties the map
    /// first, so this never runs twice. The storage worker stops itself
    /// on drop.
    fn drop(&mut self) {
        for entry in std::mem::take(&mut self.servers).into_values() {
            let handle = entry.handle.clone();
            self.runtime.spawn(async move {
                handle.shutdown().await;
            });
        }
    }
}

impl ServerRegistry {
    /// Opens the shared database and prepares an empty registry on the
    /// caller's runtime.
    ///
    /// The registry never owns or drops the runtime, so shutting it down is
    /// safe inside an async task.
    ///
    /// # Errors
    ///
    /// Returns [`RegistryError::Storage`] if the storage worker cannot open the database at `database`.
    pub fn new(
        database: impl AsRef<Path>,
        storage: StorageConfig,
        runtime: tokio::runtime::Handle,
    ) -> Result<Self, RegistryError> {
        let (worker, storage) = {
            let _guard = runtime.enter();
            let worker = StorageWorker::spawn(database, storage)?;
            let storage = worker.handle();
            (worker, storage)
        };
        let (updates, _) = broadcast::channel(256);
        Ok(Self {
            runtime,
            worker: Some(worker),
            storage,
            servers: BTreeMap::new(),
            updates,
        })
    }

    /// Shared storage handle for drafts, profiles and cache reads.
    #[must_use]
    pub fn storage(&self) -> StorageHandle {
        self.storage.clone()
    }

    /// A stream of every registered server's snapshots.
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<Arc<ServerSnapshot>> {
        self.updates.subscribe()
    }

    /// Registers one server, begins its connection and returns its identity.
    ///
    /// Registering does not select the server for any window; navigation is
    /// renderer state in `client-core`.
    ///
    /// # Errors
    ///
    /// Returns [`RegistryError::Duplicate`] if a server with the same identity is already registered.
    pub fn register(&mut self, mut config: SupervisorConfig) -> Result<ServerId, RegistryError> {
        let server = config.server;
        if self.servers.contains_key(&server) {
            return Err(RegistryError::Duplicate(server));
        }
        config.storage = Some(self.storage.clone());
        let (handle, mut snapshots) = {
            let _guard = self.runtime.enter();
            let handle = crate::spawn(config);
            let snapshots = handle.subscribe();
            (handle, snapshots)
        };
        let updates = self.updates.clone();
        let forwarder = {
            let _guard = self.runtime.enter();
            tokio::spawn(async move {
                // A `watch::Receiver` reports changes from the point it was
                // created. Forward the current snapshot first, so a supervisor
                // that finished connecting before this task ran is still
                // delivered, then follow later revisions.
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(updates.send(snapshots.borrow_and_update().clone()));
                while snapshots.changed().await.is_ok() {
                    let snapshot = snapshots.borrow_and_update().clone();
                    if updates.send(snapshot).is_err() {
                        // The window stopped listening; keep the supervisor
                        // alive for any later subscriber.
                        continue;
                    }
                }
            })
        };
        self.servers.insert(server, Entry { handle, forwarder });
        Ok(server)
    }

    /// Registered server identities in `ServerId` order (the map's key
    /// order), not registration order.
    pub fn servers(&self) -> impl Iterator<Item = ServerId> + '_ {
        self.servers.keys().copied()
    }

    /// The most recent snapshot for one server.
    ///
    /// This reads the supervisor's own watch channel, so it is authoritative
    /// even when the caller has never consumed a broadcast update.
    #[must_use]
    pub fn snapshot(&self, server: ServerId) -> Option<Arc<ServerSnapshot>> {
        self.servers
            .get(&server)
            .map(|entry| entry.handle.snapshot())
    }

    /// A cloneable command handle for one registered server.
    ///
    /// The registry still owns the supervisor and storage writer; this handle
    /// only lets a headless consumer issue the same typed commands a renderer
    /// would.
    #[must_use]
    pub fn handle(&self, server: ServerId) -> Option<ServerHandle> {
        self.servers.get(&server).map(|entry| entry.handle.clone())
    }

    /// Every registered server's latest snapshot, without changing selection
    /// or touching any connection.
    ///
    /// A lagged broadcast subscriber recovers by re-reading these values; it
    /// must not try to reconstruct missing publications.
    pub fn snapshots(&self) -> impl Iterator<Item = Arc<ServerSnapshot>> + '_ {
        self.servers.values().map(|entry| entry.handle.snapshot())
    }

    /// Routes a command by the server captured in the target.
    ///
    /// The target must describe the command's own session and connection
    /// generation. A target for an older connection or a moved binding is
    /// refused, so a late UI action cannot reach a replacement supervisor or
    /// act on a stale directory. If the command names a different server or
    /// session than the target, routing fails instead of guessing.
    ///
    /// # Errors
    ///
    /// Returns [`RegistryError::Unknown`] if no supervisor is registered for the target's server, [`RegistryError::TargetMismatch`] or [`RegistryError::SessionMismatch`] if the target names a different server or session than the command, and [`RegistryError::Runtime`] if the supervisor has stopped.
    pub async fn send(
        &self,
        target: &OperationTarget,
        command: ServerCommand,
    ) -> Result<(), RegistryError> {
        let server = target.session().server();
        let entry = self
            .servers
            .get(&server)
            .ok_or(RegistryError::Unknown(server))?;
        validate_target(target, &command, entry.handle.snapshot().as_ref())?;
        entry.handle.send(command).await?;
        Ok(())
    }

    /// Stops every supervisor, joins storage and releases the runtime.
    ///
    /// # Errors
    ///
    /// Returns [`RegistryError::Storage`] if the storage worker fails to stop cleanly. Supervisors are stopped before storage, so their shutdown does not return an error.
    pub async fn shutdown(mut self) -> Result<(), RegistryError> {
        let servers: Vec<ServerId> = self.servers.keys().copied().collect();
        for server in servers {
            if let Some(entry) = self.servers.remove(&server) {
                entry.handle.shutdown().await;
            }
        }
        if let Some(worker) = self.worker.take() {
            worker.shutdown().await?;
        }
        Ok(())
    }
}

/// Validates one routing target against the command and the latest snapshot.
///
/// This is the single authority for command routing. It checks the complete
/// session identity when the command carries its own target, the connection
/// generation, and the session's current binding revision.
fn validate_target(
    target: &OperationTarget,
    command: &ServerCommand,
    snapshot: &ServerSnapshot,
) -> Result<(), RegistryError> {
    let server = target.session().server();
    if let Some(carried) = command_target(command) {
        if carried.session().server() != server {
            return Err(RegistryError::TargetMismatch {
                target: server,
                command: carried.session().server(),
            });
        }
        if carried.session() != target.session() {
            return Err(RegistryError::SessionMismatch {
                target: target.session().clone(),
                command: carried.session().clone(),
            });
        }
        if carried.expected_connection() != target.expected_connection()
            || carried.expected_binding() != target.expected_binding()
        {
            return Err(RegistryError::StaleTarget { server });
        }
    } else if let Some(session) = command_session(command) {
        if session.server() != server {
            return Err(RegistryError::TargetMismatch {
                target: server,
                command: session.server(),
            });
        }
    }
    if target.expected_connection() != snapshot.epoch {
        return Err(RegistryError::StaleTarget { server });
    }
    // Fail closed: a target whose session is absent from the catalog has
    // no authoritative binding to validate against, so it must not route.
    match snapshot
        .sessions
        .iter()
        .find(|summary| summary.key == *target.session())
    {
        Some(summary) if summary.binding == target.expected_binding() => Ok(()),
        _ => Err(RegistryError::StaleBinding {
            server,
            session: target.session().clone(),
        }),
    }
}

/// The target a session-scoped command carries, when it carries one.
fn command_target(command: &ServerCommand) -> Option<&OperationTarget> {
    match command {
        ServerCommand::SendPrompt { target, .. }
        | ServerCommand::MarkViewed { target, .. }
        | ServerCommand::CancelJob { target, .. }
        | ServerCommand::SideQuestion { target, .. }
        | ServerCommand::Interrupt { target }
        | ServerCommand::Queue { target, .. }
        | ServerCommand::RecallLocalQueue { target, .. }
        | ServerCommand::RevertHistory { target, .. }
        | ServerCommand::Compact { target, .. }
        | ServerCommand::ChangeNativeGoal { target, .. }
        | ServerCommand::StartNativeReview { target, .. }
        | ServerCommand::Revert { target, .. }
        | ServerCommand::Shell { target, .. }
        | ServerCommand::LoadOlderHistory { target, .. }
        | ServerCommand::RefreshSessionHistory { target, .. }
        | ServerCommand::InspectItem { target, .. }
        | ServerCommand::ReplyPermission { target, .. }
        | ServerCommand::ReplyForm { target, .. }
        | ServerCommand::CancelForm { target, .. }
        | ServerCommand::LoadInbox { target, .. }
        | ServerCommand::UpdateInboxDelivery { target, .. }
        | ServerCommand::CancelInbox { target, .. }
        | ServerCommand::SwitchAgent { target, .. }
        | ServerCommand::SwitchModel { target, .. }
        | ServerCommand::SessionAction { target, .. }
        | ServerCommand::SessionDiff { target, .. }
        | ServerCommand::ReadShellOutput { target, .. }
        | ServerCommand::RemoveShell { target, .. }
        | ServerCommand::ExportSession { target, .. }
        | ServerCommand::ListChildrenAt { target, .. }
        | ServerCommand::InterruptChild { target, .. }
        | ServerCommand::RenameSession { target, .. }
        | ServerCommand::ArchiveSession { target, .. }
        | ServerCommand::DeleteSession { target, .. }
        | ServerCommand::ForkSession { target, .. }
        | ServerCommand::MoveSession { target, .. }
        | ServerCommand::BackgroundTools { target, .. }
        | ServerCommand::RunCommand { target, .. }
        | ServerCommand::ActivateSkill { target, .. } => Some(target),
        ServerCommand::OpenSession(_)
        | ServerCommand::WatchChildren { .. }
        | ServerCommand::SubscribeSession { .. }
        | ServerCommand::CreateSession { .. }
        | ServerCommand::ListChildren { .. }
        | ServerCommand::SessionParent { .. }
        | ServerCommand::LoadCatalogs { .. }
        | ServerCommand::McpResources { .. }
        | ServerCommand::AddMcpServer { .. }
        | ServerCommand::RemoveMcpServer { .. }
        | ServerCommand::ConnectMcpServer { .. }
        | ServerCommand::DisconnectMcpServer { .. }
        | ServerCommand::SkillFile { .. }
        | ServerCommand::SetSkillEnabled { .. }
        | ServerCommand::SetSkillExtraRoots { .. }
        | ServerCommand::ReplaceConnection { .. }
        | ServerCommand::ReloadService { .. }
        | ServerCommand::RestartService { .. }
        | ServerCommand::FindFiles { .. }
        | ServerCommand::ListFiles { .. }
        | ServerCommand::ReadFile { .. }
        | ServerCommand::FormGet { .. }
        | ServerCommand::ImportSessionDocument { .. }
        | ServerCommand::DefaultModel { .. }
        | ServerCommand::UsageLimits { .. }
        | ServerCommand::PermissionPolicy { .. }
        | ServerCommand::SessionStats { .. }
        | ServerCommand::SessionLog { .. }
        | ServerCommand::ImportSession { .. }
        | ServerCommand::ListShells { .. }
        | ServerCommand::ReadShell { .. }
        | ServerCommand::VcsRead { .. }
        | ServerCommand::PermissionRules { .. }
        | ServerCommand::ReplyLocationForm { .. }
        | ServerCommand::CancelLocationForm { .. }
        | ServerCommand::Refresh { .. }
        | ServerCommand::Shutdown => None,
    }
}

/// The session a command names without carrying a full target.
fn command_session(command: &ServerCommand) -> Option<&SessionKey> {
    match command {
        ServerCommand::OpenSession(key) => Some(key),
        ServerCommand::SubscribeSession { session, .. } => Some(session),
        ServerCommand::ListChildren { parent, .. } => Some(parent),
        ServerCommand::WatchChildren { parent, .. } => Some(parent),
        ServerCommand::SessionParent { session, .. } => Some(session),
        ServerCommand::SessionLog { session, .. } => Some(session),
        ServerCommand::FormGet { key, .. } => Some(key.session()),
        ServerCommand::LoadCatalogs { .. } => None,
        ServerCommand::McpResources { .. }
        | ServerCommand::AddMcpServer { .. }
        | ServerCommand::RemoveMcpServer { .. }
        | ServerCommand::ConnectMcpServer { .. }
        | ServerCommand::DisconnectMcpServer { .. }
        | ServerCommand::SkillFile { .. }
        | ServerCommand::SetSkillEnabled { .. }
        | ServerCommand::SetSkillExtraRoots { .. }
        | ServerCommand::SendPrompt { .. }
        | ServerCommand::MarkViewed { .. }
        | ServerCommand::CancelJob { .. }
        | ServerCommand::SideQuestion { .. }
        | ServerCommand::Interrupt { .. }
        | ServerCommand::Queue { .. }
        | ServerCommand::RecallLocalQueue { .. }
        | ServerCommand::RevertHistory { .. }
        | ServerCommand::UsageLimits { .. }
        | ServerCommand::PermissionPolicy { .. }
        | ServerCommand::SessionStats { .. }
        | ServerCommand::ImportSession { .. }
        | ServerCommand::ListShells { .. }
        | ServerCommand::ReadShell { .. }
        | ServerCommand::VcsRead { .. }
        | ServerCommand::PermissionRules { .. }
        | ServerCommand::Compact { .. }
        | ServerCommand::ChangeNativeGoal { .. }
        | ServerCommand::StartNativeReview { .. }
        | ServerCommand::Revert { .. }
        | ServerCommand::Shell { .. }
        | ServerCommand::LoadOlderHistory { .. }
        | ServerCommand::RefreshSessionHistory { .. }
        | ServerCommand::InspectItem { .. }
        | ServerCommand::ReplyPermission { .. }
        | ServerCommand::ReplyForm { .. }
        | ServerCommand::CancelForm { .. }
        | ServerCommand::LoadInbox { .. }
        | ServerCommand::UpdateInboxDelivery { .. }
        | ServerCommand::CancelInbox { .. }
        | ServerCommand::SwitchAgent { .. }
        | ServerCommand::SwitchModel { .. }
        | ServerCommand::SessionAction { .. }
        | ServerCommand::SessionDiff { .. }
        | ServerCommand::ReadShellOutput { .. }
        | ServerCommand::RemoveShell { .. }
        | ServerCommand::ExportSession { .. }
        | ServerCommand::ListChildrenAt { .. }
        | ServerCommand::InterruptChild { .. }
        | ServerCommand::RenameSession { .. }
        | ServerCommand::ArchiveSession { .. }
        | ServerCommand::DeleteSession { .. }
        | ServerCommand::ForkSession { .. }
        | ServerCommand::MoveSession { .. }
        | ServerCommand::BackgroundTools { .. }
        | ServerCommand::RunCommand { .. }
        | ServerCommand::ActivateSkill { .. }
        | ServerCommand::CreateSession { .. }
        | ServerCommand::ReplaceConnection { .. }
        | ServerCommand::ReloadService { .. }
        | ServerCommand::RestartService { .. }
        | ServerCommand::FindFiles { .. }
        | ServerCommand::ListFiles { .. }
        | ServerCommand::ReadFile { .. }
        | ServerCommand::ImportSessionDocument { .. }
        | ServerCommand::DefaultModel { .. }
        | ServerCommand::ReplyLocationForm { .. }
        | ServerCommand::CancelLocationForm { .. }
        | ServerCommand::Refresh { .. }
        | ServerCommand::Shutdown => None,
    }
}

#[cfg(test)]
mod tests {
    use super::ServerRegistry;

    fn assert_send<T: Send>() {}

    #[test]
    fn the_registry_is_send_for_background_bootstrap() {
        assert_send::<ServerRegistry>();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_the_registry_shuts_down_its_supervisors() {
        use std::sync::Arc;
        use std::time::Duration;

        use harness_api::BackendError;
        use harness_api::Connection;
        use harness_api::Connector;
        use identity::ServerId;
        use storage_redb::StorageConfig;

        use super::ServerRegistry;
        use crate::snapshot::ConnectionStatus;
        use crate::ConnectionSpec;
        use crate::SupervisorConfig;

        #[derive(Debug)]
        struct FailingConnector;

        impl Connector for FailingConnector {
            fn connect(
                &self,
                _server: ServerId,
                _epoch: identity::ConnectionEpoch,
            ) -> Result<Arc<dyn Connection>, BackendError> {
                Err(BackendError::decode("no server in tests"))
            }
        }

        let server = ServerId::new();
        let database = std::env::temp_dir().join(format!("sandcat-registry-drop-{server}.redb"));
        let mut registry = ServerRegistry::new(
            &database,
            StorageConfig::default(),
            tokio::runtime::Handle::current(),
        )
        .expect("registry");
        registry
            .register(SupervisorConfig {
                server,
                connection: ConnectionSpec {
                    connector: Arc::new(FailingConnector),
                },
                initial_session: None,
                storage: None,
                residency: crate::ResidencyBudget::default(),
            })
            .expect("register");
        let handle = registry.handle(server).expect("handle");
        drop(registry);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if handle.snapshot().status == ConnectionStatus::Stopped {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "dropping the registry must stop the supervisor"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[test]
    fn a_target_whose_session_is_absent_from_the_snapshot_fails_closed() {
        use identity::BindingRevision;
        use identity::ConnectionEpoch;
        use identity::OperationTarget;
        use identity::ServerId;
        use identity::SessionId;
        use identity::SessionKey;

        use super::validate_target;
        use super::RegistryError;
        use crate::ServerCommand;

        let server = ServerId::new();
        let session = SessionKey::new(
            server,
            SessionId::try_new("ses_missing").expect("session id"),
        );
        let target = OperationTarget::new(
            session.clone(),
            BindingRevision::INITIAL,
            ConnectionEpoch::INITIAL,
        );
        let snapshot = crate::ServerSnapshot {
            server,
            epoch: identity::ConnectionEpoch::INITIAL,
            status: crate::ConnectionStatus::Connecting,
            version: None,
            server_now_ms: 0,
            sessions: std::sync::Arc::from(Vec::new()),
            resources: std::sync::Arc::from(Vec::new()),
            models: std::sync::Arc::from(Vec::new()),
            agents: std::sync::Arc::from(Vec::new()),
            commands: std::sync::Arc::from(Vec::new()),
            mcp_servers: std::sync::Arc::from(Vec::new()),
            location_catalogs: std::sync::Arc::from(Vec::new()),
            capabilities: crate::Capabilities::default(),
            prompt_policy: harness_api::PromptPolicy::default(),
            inbox: std::sync::Arc::from(Vec::new()),
            active: None,
            compaction: None,
            goal: Default::default(),
            jobs: Default::default(),
            queue: None,
            turn_work: None,
            live: None,
            live_revision: 0,
            revert_phase: None,
            permissions: std::sync::Arc::from(Vec::new()),
            location_forms: std::sync::Arc::from(Vec::new()),
            forms: std::sync::Arc::from(Vec::new()),
            shell_outputs: std::sync::Arc::from(Vec::new()),
            last_error: None,
            diagnostics: std::sync::Arc::from(Vec::new()),
            child_activity: std::collections::BTreeMap::new(),
            transcript_revision: 0,
            sessions_revision: 0,
            resources_revision: 0,
            interactions_revision: 0,
            inbox_revision: 0,
            catalog_revision: 0,
            shell_output_revision: 0,
            connection_revision: 0,
            publication_revision: 0,
        };

        let error = validate_target(&target, &ServerCommand::refresh(), &snapshot)
            .expect_err("an absent session has no binding to validate");
        assert!(matches!(
            error,
            RegistryError::StaleBinding {
                session: ref failed,
                ..
            } if *failed == session
        ));
    }
}
