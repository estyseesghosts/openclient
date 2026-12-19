//! Skill configuration writes through the runtime front door.
//!
//! A write is sent at most once. On success the skills catalog is re-read,
//! so the effective state the server reports is what the surface shows.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use harness_api::BackendError;
use harness_api::BackendInfo;
use harness_api::CatalogBackend;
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
use harness_api::SkillConfigOutcome;
use harness_api::SkillSelector;
use harness_api::SkillSummary;
use identity::ConnectionEpoch;
use identity::LocationKey;
use identity::MessageKey;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use runtime::ConnectionStatus;
use runtime::ServerHandle;
use runtime::ServerSnapshot;
use runtime::SkillWriteOutcome;
use runtime::SupervisorConfig;

#[path = "support/wait.rs"]
mod wait;

const LOCATION: &str = "/work";

fn key(server: ServerId) -> SessionKey {
    SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    )
}

fn location() -> LocationKey {
    LocationKey::try_new(LOCATION).expect("location")
}

async fn ready(handle: &ServerHandle) -> tokio::sync::watch::Receiver<Arc<ServerSnapshot>> {
    let mut updates = handle.subscribe();
    wait::wait_watch(
        &mut updates,
        Duration::from_secs(10),
        |snapshot: &Arc<ServerSnapshot>| {
            snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
        },
        |snapshot| format!("the supervisor never opened the session: {snapshot:?}"),
    )
    .await;
    updates
}

/// What the fake adapter observed, shared with the test.
#[derive(Debug, Default)]
struct Writes {
    /// Every enable write, in order.
    enabled: Vec<(SkillSelector, bool)>,
    /// Every extra-roots write, in order. An empty list is a real entry.
    roots: Vec<Vec<String>>,
    /// The state the catalog reports, as a policy might override it.
    effective_enabled: bool,
}

#[derive(Debug)]
struct Skills {
    writes: Arc<Mutex<Writes>>,
    /// Whether the adapter advertises the skill features.
    supports: bool,
    /// Whether an enable write fails after it was sent.
    fail_enabled: bool,
}

impl Connector for Skills {
    fn connect(
        &self,
        _server: ServerId,
        _epoch: ConnectionEpoch,
    ) -> Result<Arc<dyn Connection>, BackendError> {
        Ok(Arc::new(SkillsConnection {
            writes: Arc::clone(&self.writes),
            supports: self.supports,
            fail_enabled: self.fail_enabled,
        }))
    }
}

struct SkillsConnection {
    writes: Arc<Mutex<Writes>>,
    supports: bool,
    fail_enabled: bool,
}

/// Replays no events and stays open and silent.
struct Idle;

impl EventSource for Idle {
    fn next(&mut self) -> NextEvent<'_> {
        Box::pin(std::future::pending())
    }
}

fn ready_items<'a, T: Send + 'a>(value: Result<T, BackendError>) -> Pending<'a, T> {
    Box::pin(async move { value })
}

fn record() -> SessionRecord {
    SessionRecord {
        id: SessionId::try_new("ses_shared").expect("session id"),
        parent: None,
        project: identity::ProjectId::try_new("prj_skills").expect("project id"),
        agent: None,
        model: None,
        permission_policy: None,
        pending_agent: None,
        pending_model: None,
        cost: None,
        tokens: harness_api::Usage::default(),
        outcome: None,
        title: Some("skills".into()),
        directory: LOCATION.into(),
        revert: None,
        busy_ms: None,
        idle_ms: Some(1.0),
        updated_ms: 1.0,
        viewed: false,
        archived: false,
        status_detail: None,
    }
}

impl SessionBackend for SkillsConnection {
    fn info(&self) -> Pending<'_, BackendInfo> {
        ready_items(Ok(BackendInfo {
            version: "skills-1".into(),
        }))
    }

    fn events(&self) -> Pending<'_, Box<dyn EventSource>> {
        ready_items(Ok(Box::new(Idle) as Box<dyn EventSource>))
    }

    fn list_sessions<'a>(&'a self, _filter: &'a SessionFilter) -> Pending<'a, SessionPage> {
        ready_items(Ok(SessionPage {
            sessions: vec![record()],
            next: None,
        }))
    }

    fn session<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, SessionRecord> {
        ready_items(Ok(record()))
    }

    fn create_session<'a>(&'a self, _new: &'a NewSession) -> Pending<'a, SessionRecord> {
        ready_items(Err(BackendError::unsupported("creating sessions")))
    }

    fn history<'a>(
        &'a self,
        _session: &'a SessionKey,
        _query: &'a HistoryQuery,
    ) -> Pending<'a, HistoryPage> {
        ready_items(Ok(HistoryPage {
            records: Vec::new(),
            next: None,
        }))
    }

    fn message<'a>(&'a self, _message: &'a MessageKey) -> Pending<'a, HistoryRecord> {
        ready_items(Err(BackendError::unsupported("reading one message")))
    }

    fn send_prompt<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _draft: &'a PromptDraft,
    ) -> Pending<'a, harness_api::InboxUser> {
        ready_items(Err(BackendError::unsupported("sending prompts")))
    }

    fn interrupt<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, bool> {
        ready_items(Ok(false))
    }
}

impl Connection for SkillsConnection {
    fn supports(&self, feature: harness_api::Feature) -> bool {
        self.supports
            && matches!(
                feature,
                harness_api::Feature::Skills
                    | harness_api::Feature::SkillConfigWrite
                    | harness_api::Feature::SkillExtraRoots
            )
    }

    fn prompt_policy(&self) -> PromptPolicy {
        PromptPolicy::default()
    }

    fn catalogs(&self) -> &dyn CatalogBackend {
        self
    }
}

impl CatalogBackend for SkillsConnection {
    fn skills<'a>(&'a self, _directory: &'a str) -> Pending<'a, Vec<SkillSummary>> {
        let enabled = self.writes.lock().expect("writes").effective_enabled;
        ready_items(Ok(vec![SkillSummary {
            id: "deploy".into(),
            name: "deploy".into(),
            description: None,
            autoinvoke: false,
            enabled: Some(enabled),
            scope: None,
            extra: BTreeMap::new(),
        }]))
    }

    fn set_skill_enabled<'a>(
        &'a self,
        _directory: &'a str,
        selector: &'a SkillSelector,
        enabled: bool,
    ) -> Pending<'a, SkillConfigOutcome> {
        let mut writes = self.writes.lock().expect("writes");
        writes.enabled.push((selector.clone(), enabled));
        if self.fail_enabled {
            return ready_items(Err(BackendError::decode("the reply was lost")));
        }
        // A policy overrides the request, so the effective state differs.
        writes.effective_enabled = false;
        ready_items(Ok(SkillConfigOutcome {
            effective_enabled: false,
            extra: BTreeMap::new(),
        }))
    }

    fn set_skill_extra_roots<'a>(
        &'a self,
        _directory: &'a str,
        roots: &'a [String],
    ) -> Pending<'a, ()> {
        self.writes
            .lock()
            .expect("writes")
            .roots
            .push(roots.to_vec());
        ready_items(Ok(()))
    }
}

fn supervisor(server: ServerId, connector: Skills) -> SupervisorConfig {
    SupervisorConfig {
        server,
        connection: runtime::ConnectionSpec {
            connector: Arc::new(connector),
        },
        initial_session: Some(key(server)),
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    }
}

fn writes() -> Arc<Mutex<Writes>> {
    Arc::new(Mutex::new(Writes {
        effective_enabled: true,
        ..Writes::default()
    }))
}

#[tokio::test]
async fn skill_writes_reach_the_adapter_and_the_catalog_reports_the_result() {
    let writes = writes();
    let server = ServerId::new();
    let handle = runtime::spawn(supervisor(
        server,
        Skills {
            writes: Arc::clone(&writes),
            supports: true,
            fail_enabled: false,
        },
    ));
    let mut updates = ready(&handle).await;

    let outcome = handle
        .set_skill_enabled(LOCATION.into(), SkillSelector::Name("deploy".into()), true)
        .await
        .expect("enable write");
    let SkillWriteOutcome::Applied { config } = &outcome else {
        panic!("expected an applied enable write, got {outcome:?}");
    };
    let config = config.as_ref().expect("an enable write reports its state");
    assert!(
        !config.effective_enabled,
        "the server's effective state wins over the request"
    );

    // The write invalidates and re-reads the catalog, so the override is what
    // the surface sees, not the requested value.
    wait::wait_watch(
        &mut updates,
        Duration::from_secs(10),
        |snapshot: &Arc<ServerSnapshot>| {
            snapshot
                .catalog_for_location(&location())
                .and_then(|catalog| catalog.skills.loaded())
                .is_some_and(|skills| {
                    skills
                        .iter()
                        .any(|skill| skill.name == "deploy" && skill.enabled == Some(false))
                })
        },
        |snapshot| format!("the refreshed catalog never carried the effective state: {snapshot:?}"),
    )
    .await;

    let outcome = handle
        .set_skill_extra_roots(LOCATION.into(), vec!["/opt/skills".into()])
        .await
        .expect("roots write");
    assert_eq!(outcome, SkillWriteOutcome::Applied { config: None });

    let outcome = handle
        .set_skill_extra_roots(LOCATION.into(), Vec::new())
        .await
        .expect("clear roots");
    assert_eq!(outcome, SkillWriteOutcome::Applied { config: None });

    {
        let observed = writes.lock().expect("writes");
        assert_eq!(
            observed.enabled,
            vec![(SkillSelector::Name("deploy".into()), true)]
        );
        assert_eq!(
            observed.roots,
            vec![vec!["/opt/skills".to_owned()], Vec::new()],
            "an empty list clears the roots instead of being skipped"
        );
    }

    handle
        .send(runtime::ServerCommand::Shutdown)
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn unsupported_skill_writes_refuse_with_a_reason() {
    let writes = writes();
    let server = ServerId::new();
    let handle = runtime::spawn(supervisor(
        server,
        Skills {
            writes: Arc::clone(&writes),
            supports: false,
            fail_enabled: false,
        },
    ));
    ready(&handle).await;

    for outcome in [
        handle
            .set_skill_enabled(
                LOCATION.into(),
                SkillSelector::Path("/work/skills/deploy".into()),
                true,
            )
            .await
            .expect("enable reply"),
        handle
            .set_skill_extra_roots(LOCATION.into(), vec!["/opt/skills".into()])
            .await
            .expect("roots reply"),
    ] {
        let SkillWriteOutcome::NotAdmitted { reason } = outcome else {
            panic!("expected an honest refusal, got {outcome:?}");
        };
        assert!(
            reason.contains("does not support"),
            "the refusal names the missing capability: {reason}"
        );
    }

    {
        let observed = writes.lock().expect("writes");
        assert!(observed.enabled.is_empty(), "nothing reached the adapter");
        assert!(observed.roots.is_empty(), "nothing reached the adapter");
    }

    handle
        .send(runtime::ServerCommand::Shutdown)
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn a_failed_skill_write_is_never_resent() {
    let writes = writes();
    let server = ServerId::new();
    let handle = runtime::spawn(supervisor(
        server,
        Skills {
            writes: Arc::clone(&writes),
            supports: true,
            fail_enabled: true,
        },
    ));
    ready(&handle).await;

    let outcome = handle
        .set_skill_enabled(LOCATION.into(), SkillSelector::Name("deploy".into()), false)
        .await
        .expect("enable reply");
    let SkillWriteOutcome::Rejected { reason } = outcome else {
        panic!("expected the adapter's rejection, got {outcome:?}");
    };
    assert!(
        reason.contains("the reply was lost"),
        "the adapter's real message survives: {reason}"
    );

    wait::wait_settled(&handle, Duration::from_secs(10)).await;
    {
        let observed = writes.lock().expect("writes");
        assert_eq!(
            observed.enabled.len(),
            1,
            "a failed mutation is sent once, never retried"
        );
    }

    handle
        .send(runtime::ServerCommand::Shutdown)
        .await
        .expect("shutdown");
}
