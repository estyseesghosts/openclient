//! Session filters carried from the supervisor command into the adapter.
//!
//! These use a recording adapter, not the fake server: the point is which
//! filter the runtime hands to `list_sessions`, and whether a refusal
//! reaches the published catalog error instead of being dropped.

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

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
use harness_api::SessionFilterSupport;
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

/// Filters the adapter was asked to list with, in order.
type Seen = Arc<Mutex<Vec<SessionFilter>>>;

/// An adapter that records every filter and honors the declared subset.
#[derive(Debug)]
struct Recorder {
    seen: Seen,
    support: SessionFilterSupport,
}

struct RecorderConnection {
    seen: Seen,
    support: SessionFilterSupport,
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

fn record() -> SessionRecord {
    SessionRecord {
        id: SessionId::try_new("ses_filtered").expect("session id"),
        parent: None,
        project: identity::ProjectId::try_new("prj_filtered").expect("project id"),
        agent: None,
        model: None,
        permission_policy: None,
        pending_agent: None,
        pending_model: None,
        cost: None,
        tokens: harness_api::Usage::default(),
        outcome: None,
        title: Some("root".into()),
        directory: "/srv/repo".into(),
        revert: None,
        busy_ms: None,
        idle_ms: Some(1.0),
        updated_ms: 1.0,
        viewed: false,
        archived: false,
        status_detail: None,
    }
}

impl Connector for Recorder {
    fn connect(
        &self,
        _server: ServerId,
        _epoch: ConnectionEpoch,
    ) -> Result<Arc<dyn Connection>, BackendError> {
        Ok(Arc::new(RecorderConnection {
            seen: Arc::clone(&self.seen),
            support: self.support,
        }))
    }
}

impl SessionBackend for RecorderConnection {
    fn info(&self) -> Pending<'_, BackendInfo> {
        ready(Ok(BackendInfo {
            version: "recorder-1".into(),
        }))
    }
    fn events(&self) -> Pending<'_, Box<dyn EventSource>> {
        ready(Ok(Box::new(Silent) as Box<dyn EventSource>))
    }
    fn list_sessions<'a>(&'a self, filter: &'a SessionFilter) -> Pending<'a, SessionPage> {
        self.seen.lock().expect("seen").push(filter.clone());
        let checked = filter.check_supported(self.support);
        Box::pin(async move {
            checked?;
            let mut session = record();
            session.archived = filter.archived.unwrap_or(false);
            if let Some(search) = &filter.search {
                session.title = Some(format!("{search} session"));
            }
            Ok(SessionPage {
                sessions: vec![session],
                next: None,
            })
        })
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

impl Connection for RecorderConnection {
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

fn full_support() -> SessionFilterSupport {
    SessionFilterSupport {
        search: true,
        archived: true,
        directory: true,
        project: true,
        ascending_order: true,
    }
}

#[tokio::test]
async fn a_filtered_refresh_reaches_the_adapter() {
    let seen: Seen = Arc::default();
    let handle = runtime::spawn(config(Arc::new(Recorder {
        seen: Arc::clone(&seen),
        support: full_support(),
    })));
    let mut updates = handle.subscribe();
    wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && !snapshot.sessions.is_empty()
    })
    .await;

    let filter = SessionFilter {
        archived: Some(true),
        search: Some("needle".into()),
        ..SessionFilter::default()
    };
    handle
        .send(ServerCommand::Refresh {
            filter: filter.clone(),
        })
        .await
        .expect("refresh");
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|session| session.archived && session.title == "needle session")
    })
    .await;

    {
        let seen = seen.lock().expect("seen");
        let last = seen.last().expect("the adapter was asked for a page");
        assert_eq!(last.archived, Some(true));
        assert_eq!(last.search.as_deref(), Some("needle"));
    }
    assert_eq!(snapshot.sessions.len(), 1);
    assert!(snapshot.sessions[0].archived);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn an_unsupported_filter_is_refused_and_reported() {
    let seen: Seen = Arc::default();
    let handle = runtime::spawn(config(Arc::new(Recorder {
        seen: Arc::clone(&seen),
        support: SessionFilterSupport {
            archived: true,
            ..SessionFilterSupport::default()
        },
    })));
    let mut updates = handle.subscribe();
    let ready = wait_for(&mut updates, |snapshot| {
        snapshot.status == ConnectionStatus::Ready && !snapshot.sessions.is_empty()
    })
    .await;
    assert_eq!(ready.last_error, None);

    handle
        .send(ServerCommand::Refresh {
            filter: SessionFilter {
                search: Some("needle".into()),
                ..SessionFilter::default()
            },
        })
        .await
        .expect("refresh");
    let snapshot = wait_for(&mut updates, |snapshot| {
        snapshot
            .last_error
            .as_deref()
            .is_some_and(|error| error.contains("session search"))
    })
    .await;

    {
        let seen = seen.lock().expect("seen");
        let last = seen.last().expect("the adapter was asked for a page");
        assert_eq!(
            last.search.as_deref(),
            Some("needle"),
            "the unsupported field must reach the adapter to be refused, not be dropped"
        );
    }
    assert_eq!(
        snapshot.sessions.len(),
        1,
        "a refused listing leaves the previous catalog in place"
    );
    assert!(!snapshot.sessions[0].archived);

    handle
        .send(ServerCommand::Shutdown)
        .await
        .expect("shutdown");
}
