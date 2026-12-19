//! An archived listing requested through the runtime reaches the overview.
//!
//! The overview consumes published snapshots, so this drives the real
//! supervisor and asks for archived rows with an explicit filter. The adapter
//! only returns an archived row when that filter arrives.

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use client_core::OverviewFilter;
use client_core::OverviewInput;
use client_core::ServerLocality;
use client_core::SessionOverview;
use client_core::SessionState;
use harness_api::BackendError;
use harness_api::BackendInfo;
use harness_api::Connection;
use harness_api::Connector;
use harness_api::EventSource;
use harness_api::HistoryPage;
use harness_api::HistoryQuery;
use harness_api::HistoryRecord;
use harness_api::NewSession;
use harness_api::NextEvent;
use harness_api::Pending;
use harness_api::PromptDraft;
use harness_api::PromptPolicy;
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
use runtime::ConnectionStatus;
use runtime::ServerCommand;
use runtime::ServerSnapshot;
use runtime::SupervisorConfig;
use tokio::sync::watch;

type Seen = Arc<Mutex<Vec<SessionFilter>>>;

#[derive(Debug)]
struct ArchiveOnly {
    seen: Seen,
}

struct ArchiveOnlyConnection {
    seen: Seen,
}

struct Silent;

impl EventSource for Silent {
    fn next(&mut self) -> NextEvent<'_> {
        Box::pin(std::future::pending())
    }
}

fn ready<'a, T: Send + 'a>(value: Result<T, BackendError>) -> Pending<'a, T> {
    Box::pin(async move { value })
}

fn record(archived: bool) -> SessionRecord {
    SessionRecord {
        id: SessionId::try_new("ses_overview").expect("session id"),
        parent: None,
        project: identity::ProjectId::try_new("prj_overview").expect("project id"),
        agent: None,
        model: None,
        permission_policy: None,
        pending_agent: None,
        pending_model: None,
        cost: None,
        tokens: harness_api::Usage::default(),
        outcome: None,
        title: Some(if archived { "archived" } else { "root" }.into()),
        directory: "/srv/overview".into(),
        revert: None,
        busy_ms: None,
        idle_ms: Some(1.0),
        updated_ms: 1.0,
        viewed: false,
        archived,
        status_detail: None,
    }
}

impl Connector for ArchiveOnly {
    fn connect(
        &self,
        _server: ServerId,
        _epoch: ConnectionEpoch,
    ) -> Result<Arc<dyn Connection>, BackendError> {
        Ok(Arc::new(ArchiveOnlyConnection {
            seen: Arc::clone(&self.seen),
        }))
    }
}

impl SessionBackend for ArchiveOnlyConnection {
    fn info(&self) -> Pending<'_, BackendInfo> {
        ready(Ok(BackendInfo {
            version: "archive-only-1".into(),
        }))
    }
    fn events(&self) -> Pending<'_, Box<dyn EventSource>> {
        ready(Ok(Box::new(Silent) as Box<dyn EventSource>))
    }
    fn list_sessions<'a>(&'a self, filter: &'a SessionFilter) -> Pending<'a, SessionPage> {
        self.seen.lock().expect("seen").push(filter.clone());
        let archived = filter.archived.unwrap_or(false);
        ready(Ok(SessionPage {
            sessions: vec![record(archived)],
            next: None,
        }))
    }
    fn session<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, SessionRecord> {
        ready(Ok(record(false)))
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

impl Connection for ArchiveOnlyConnection {
    fn prompt_policy(&self) -> PromptPolicy {
        PromptPolicy::default()
    }
}

fn config(connector: Arc<dyn Connector>) -> SupervisorConfig {
    SupervisorConfig {
        server: ServerId::new(),
        connection: runtime::ConnectionSpec { connector },
        initial_session: None,
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    }
}

async fn wait_for(
    updates: &mut watch::Receiver<Arc<ServerSnapshot>>,
    predicate: impl Fn(&ServerSnapshot) -> bool,
) -> Arc<ServerSnapshot> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let snapshot = updates.borrow_and_update().clone();
        if predicate(&snapshot) {
            return snapshot;
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!remaining.is_zero(), "timed out waiting for a snapshot");
        tokio::time::timeout(remaining, updates.changed())
            .await
            .expect("snapshot arrived before the deadline")
            .expect("supervisor still running");
    }
}

#[tokio::test]
async fn an_archived_listing_requested_through_the_runtime_appears_in_the_overview() {
    let seen: Seen = Arc::default();
    let handle = runtime::spawn(config(Arc::new(ArchiveOnly {
        seen: Arc::clone(&seen),
    })));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && !snapshot.sessions.is_empty()
    })
    .await;

    handle
        .send(ServerCommand::Refresh {
            filter: SessionFilter {
                archived: Some(true),
                search: Some("archived".into()),
                ..SessionFilter::default()
            },
        })
        .await
        .expect("refresh");
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot.sessions.iter().any(|session| session.archived)
    })
    .await;

    {
        let seen = seen.lock().expect("seen");
        let last = seen.last().expect("the adapter was asked for a page");
        assert_eq!(last.archived, Some(true));
        assert_eq!(last.search.as_deref(), Some("archived"));
    }

    let mut overview = SessionOverview::new();
    assert!(overview.refresh(&[OverviewInput {
        snapshot: &snapshot,
        locality: ServerLocality::Local,
    }]));
    let row = overview.sessions().next().expect("archived row");
    assert!(row.archived);
    assert_eq!(row.state(), SessionState::Idle);
    assert!(row.freshness.is_live());
    assert_eq!(overview.filtered(OverviewFilter::All).count(), 1);
    assert_eq!(overview.filtered(OverviewFilter::Active).count(), 0);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
}
