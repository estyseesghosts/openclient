//! Service reload and restart against an adapter, with reconnect kept apart.

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use harness_api::BackendError;
use harness_api::BackendInfo;
use harness_api::Connection;
use harness_api::Connector;
use harness_api::EventSource;
use harness_api::Feature;
use harness_api::HistoryPage;
use harness_api::HistoryQuery;
use harness_api::HistoryRecord;
use harness_api::NewSession;
use harness_api::NextEvent;
use harness_api::Pending;
use harness_api::PromptDraft;
use harness_api::ServiceBackend;
use harness_api::SessionBackend;
use harness_api::SessionFilter;
use harness_api::SessionPage;
use harness_api::SessionRecord;
use identity::ConnectionEpoch;
use identity::MessageKey;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use runtime::CommandOutcome;
use runtime::ConnectionSpec;
use runtime::ConnectionStatus;
use runtime::ServerHandle;
use runtime::SupervisorConfig;

/// Observable state of one fake service.
#[derive(Debug, Default)]
struct ServiceRecord {
    /// Connections the connector built, including reconnects.
    connects: usize,
    /// Whether this service's process belongs to the client.
    owns: bool,
    /// Whether the adapter publishes a reload.
    reload_supported: bool,
    /// Whether the adapter publishes a restart.
    restart_supported: bool,
    /// Reload calls that reached the adapter.
    reloads: usize,
    /// Restart calls that reached the adapter.
    restarts: usize,
    /// Configuration generation; a reload re-reads it.
    config_generation: usize,
    /// Process generation; a restart respawns it.
    process_generation: usize,
    /// Session-list reads, which a post-reload reconciliation causes.
    session_reads: usize,
    /// Event streams still to end; each open consumes one.
    streams_to_end: usize,
}

#[derive(Debug)]
struct ServiceConnector {
    record: Arc<Mutex<ServiceRecord>>,
}

impl Connector for ServiceConnector {
    fn connect(
        &self,
        _server: ServerId,
        _epoch: ConnectionEpoch,
    ) -> Result<Arc<dyn Connection>, BackendError> {
        self.record.lock().expect("service record").connects += 1;
        Ok(Arc::new(ServiceConnection {
            record: Arc::clone(&self.record),
        }))
    }
}

struct ServiceConnection {
    record: Arc<Mutex<ServiceRecord>>,
}

fn ready<'a, T: Send + 'a>(value: Result<T, BackendError>) -> Pending<'a, T> {
    Box::pin(async move { value })
}

fn record() -> SessionRecord {
    SessionRecord {
        id: SessionId::try_new("ses_shared").expect("session id"),
        parent: None,
        project: identity::ProjectId::try_new("prj_service").expect("project id"),
        agent: None,
        model: None,
        permission_policy: None,
        pending_agent: None,
        pending_model: None,
        cost: None,
        tokens: harness_api::Usage::default(),
        outcome: None,
        title: Some("service".into()),
        directory: "/work".into(),
        revert: None,
        busy_ms: None,
        idle_ms: Some(1.0),
        updated_ms: 1.0,
        viewed: false,
        archived: false,
        status_detail: None,
    }
}

/// Ends the stream on the first connection, so the supervisor reconnects
/// through its existing path; later connections stay open.
struct EndedOnce {
    ended: bool,
}

impl EventSource for EndedOnce {
    fn next(&mut self) -> NextEvent<'_> {
        if self.ended {
            return Box::pin(std::future::pending());
        }
        self.ended = true;
        Box::pin(std::future::ready(None))
    }
}

impl SessionBackend for ServiceConnection {
    fn info(&self) -> Pending<'_, BackendInfo> {
        ready(Ok(BackendInfo {
            version: "service-1".into(),
        }))
    }
    fn events(&self) -> Pending<'_, Box<dyn EventSource>> {
        // A stream ends only when a test asked for it, so a reconnect test
        // observes exactly one redial and other tests stay connected.
        let mut record = self.record.lock().expect("service record");
        let ends = record.streams_to_end > 0;
        if ends {
            record.streams_to_end -= 1;
        }
        ready(Ok(
            Box::new(EndedOnce { ended: !ends }) as Box<dyn EventSource>
        ))
    }
    fn list_sessions<'a>(&'a self, _filter: &'a SessionFilter) -> Pending<'a, SessionPage> {
        self.record.lock().expect("service record").session_reads += 1;
        ready(Ok(SessionPage {
            sessions: vec![record()],
            next: None,
        }))
    }
    fn session<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, SessionRecord> {
        ready(Ok(record()))
    }
    fn create_session<'a>(&'a self, _new: &'a NewSession) -> Pending<'a, SessionRecord> {
        ready(Err(BackendError::unsupported("creating sessions")))
    }
    fn history<'a>(
        &'a self,
        _session: &'a SessionKey,
        _query: &'a HistoryQuery,
    ) -> Pending<'a, HistoryPage> {
        ready(Ok(HistoryPage {
            records: Vec::new(),
            next: None,
        }))
    }
    fn message<'a>(&'a self, _message: &'a MessageKey) -> Pending<'a, HistoryRecord> {
        ready(Err(BackendError::unsupported("reading one message")))
    }
    fn send_prompt<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _draft: &'a PromptDraft,
    ) -> Pending<'a, harness_api::InboxUser> {
        ready(Err(BackendError::unsupported("prompts")))
    }
    fn interrupt<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, bool> {
        ready(Ok(false))
    }
}

impl ServiceBackend for ServiceConnection {
    fn owns_service(&self) -> bool {
        self.record.lock().expect("service record").owns
    }

    fn reload_service(&self) -> Pending<'_, ()> {
        Box::pin(async move {
            let mut record = self.record.lock().expect("service record");
            record.reloads += 1;
            // A reload re-reads configuration; it keeps the process.
            record.config_generation += 1;
            Ok(())
        })
    }

    fn restart_service(&self) -> Pending<'_, ()> {
        Box::pin(async move {
            let mut record = self.record.lock().expect("service record");
            record.restarts += 1;
            // A restart respawns the process with the same configuration.
            record.process_generation += 1;
            Ok(())
        })
    }
}

impl Connection for ServiceConnection {
    fn supports(&self, feature: Feature) -> bool {
        let record = self.record.lock().expect("service record");
        match feature {
            Feature::ServiceReload => record.reload_supported,
            Feature::ServiceRestart => record.restart_supported,
            _ => false,
        }
    }

    fn service(&self) -> &dyn ServiceBackend {
        self
    }
}

fn config(server: ServerId, record: Arc<Mutex<ServiceRecord>>) -> SupervisorConfig {
    SupervisorConfig {
        server,
        connection: ConnectionSpec {
            connector: Arc::new(ServiceConnector { record }),
        },
        initial_session: None,
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    }
}

async fn wait_ready(handle: &ServerHandle) {
    let mut updates = handle.subscribe();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let snapshot = (*updates.borrow()).clone();
        if snapshot.status == ConnectionStatus::Ready {
            return;
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!remaining.is_zero(), "supervisor never became ready");
        drop(tokio::time::timeout(remaining, updates.changed()).await);
    }
}

fn service_record(shared: &Arc<Mutex<ServiceRecord>>) -> std::sync::MutexGuard<'_, ServiceRecord> {
    shared.lock().expect("service record")
}

#[tokio::test(flavor = "current_thread")]
async fn an_owned_restart_respawns_the_process_with_the_same_configuration() {
    let shared = Arc::new(Mutex::new(ServiceRecord {
        owns: true,
        restart_supported: true,
        ..ServiceRecord::default()
    }));
    let handle = runtime::spawn(config(ServerId::new(), Arc::clone(&shared)));
    wait_ready(&handle).await;

    let outcome = handle.restart_service().await.expect("supervisor answered");
    assert_eq!(outcome, CommandOutcome::Succeeded, "{outcome:?}");

    {
        let record = service_record(&shared);
        assert_eq!(record.restarts, 1, "the adapter performed the restart");
        assert_eq!(record.process_generation, 1, "the process was respawned");
        assert_eq!(
            record.config_generation, 0,
            "a restart keeps the configuration; it never re-reads it"
        );
        assert_eq!(record.reloads, 0, "a restart is not a reload");
        assert_eq!(record.connects, 1, "a restart is not a reconnect");
    }
    handle.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn an_external_reload_refuses_with_the_reason_instead_of_reconnecting() {
    let shared = Arc::new(Mutex::new(ServiceRecord::default()));
    let handle = runtime::spawn(config(ServerId::new(), Arc::clone(&shared)));
    wait_ready(&handle).await;

    let outcome = handle.reload_service().await.expect("supervisor answered");
    let CommandOutcome::Rejected { reason } = outcome else {
        panic!("an unpublished reload must be rejected, got {outcome:?}");
    };
    assert!(
        reason.contains("does not offer a configuration reload"),
        "the refusal names the missing route: {reason}"
    );

    {
        let record = service_record(&shared);
        assert_eq!(record.reloads, 0, "nothing reached the adapter");
        assert_eq!(record.connects, 1, "a refused reload never reconnects");
    }
    handle.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_supported_reload_re_reads_configuration_and_reconciles() {
    let shared = Arc::new(Mutex::new(ServiceRecord {
        reload_supported: true,
        ..ServiceRecord::default()
    }));
    let handle = runtime::spawn(config(ServerId::new(), Arc::clone(&shared)));
    wait_ready(&handle).await;
    let reads_before = service_record(&shared).session_reads;

    let outcome = handle.reload_service().await.expect("supervisor answered");
    assert_eq!(outcome, CommandOutcome::Succeeded, "{outcome:?}");

    // The reconciliation runs after the reply; wait for its session read.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if service_record(&shared).session_reads > reads_before {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "a successful reload must reconcile the catalog"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    {
        let record = service_record(&shared);
        assert_eq!(record.reloads, 1);
        assert_eq!(
            record.config_generation, 1,
            "the service re-read its configuration"
        );
        assert_eq!(record.restarts, 0, "a reload never restarts");
        assert_eq!(record.connects, 1, "a reload never reconnects");
    }
    handle.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_restart_of_a_service_the_client_does_not_own_is_refused() {
    let shared = Arc::new(Mutex::new(ServiceRecord {
        owns: false,
        restart_supported: true,
        ..ServiceRecord::default()
    }));
    let handle = runtime::spawn(config(ServerId::new(), Arc::clone(&shared)));
    wait_ready(&handle).await;

    let outcome = handle.restart_service().await.expect("supervisor answered");
    let CommandOutcome::Rejected { reason } = outcome else {
        panic!("an unowned restart must be rejected, got {outcome:?}");
    };
    assert!(
        reason.contains("restart it where it was started"),
        "the refusal names the owner: {reason}"
    );
    {
        let record = service_record(&shared);
        assert_eq!(record.restarts, 0);
        assert_eq!(record.connects, 1, "a refused restart never reconnects");
    }
    handle.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_dropped_stream_still_reconnects_without_reloading_or_restarting() {
    let shared = Arc::new(Mutex::new(ServiceRecord {
        streams_to_end: 1,
        ..ServiceRecord::default()
    }));
    let handle = runtime::spawn(config(ServerId::new(), Arc::clone(&shared)));
    wait_ready(&handle).await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if service_record(&shared).connects >= 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the ended stream must reconnect through the existing path"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    wait_ready(&handle).await;
    {
        let record = service_record(&shared);
        assert_eq!(record.reloads, 0, "reconnect is not a reload");
        assert_eq!(record.restarts, 0, "reconnect is not a restart");
    }
    handle.shutdown().await;
}
