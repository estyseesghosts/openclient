//! Runtime front door for the remaining read surfaces.
//!
//! Each command is backed by the adapter and gated on its `supports()`
//! answer. Empty answers stay distinct from unsupported ones.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use harness_api::Connector;
use harness_api::ExportPayload;
use harness_api::SessionExport;
use harness_api::SessionRecord;
use harness_api::StatsQuery;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use runtime::ConnectionStatus;
use runtime::ServerHandle;
use runtime::ServerSnapshot;
use runtime::SessionMutationOutcome;
use runtime::SupervisorConfig;
use runtime::VcsReadOutcome;
use runtime::VcsReadRequest;
use serde_json::json;
use serde_json::Value;

const PASSWORD: &str = "surfaces-password";
const LOCATION: &str = "/srv/surfaces";

#[path = "support/minimal.rs"]
mod minimal;
#[path = "support/wait.rs"]
mod wait;

fn key(server: ServerId, id: &str) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(id).expect("session id"))
}

fn session(id: &str) -> Value {
    json!({
        "id": id,
        "projectID": "prj_surfaces",
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "cost": 0.0,
        "tokens": {"input": 0, "output": 0, "reasoning": 0,
                   "cache": {"read": 0, "write": 0}},
        "time": {"created": 1.0, "updated": 2.0, "idle": 2.0},
        "title": id,
        "location": {"directory": LOCATION},
        "outcome": "succeeded"
    })
}

fn supervisor(server: &FakeServer, id: ServerId, initial: &SessionKey) -> SupervisorConfig {
    SupervisorConfig {
        server: id,
        connection: runtime::ConnectionSpec {
            connector: backend_opencode::OpenCodeConnector::shared(
                transport::ServerEndpoint::parse(
                    &server.base_url(),
                    transport::TransportSecurity::AllowPlaintext,
                )
                .expect("test endpoint"),
                Some(transport::Credential::Basic {
                    username: "opencode".into(),
                    password: transport::SecretString::new(PASSWORD),
                }),
                transport::ClientLimits::default(),
            ),
        },
        initial_session: Some(initial.clone()),
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    }
}

async fn ready(handle: &ServerHandle) -> Arc<ServerSnapshot> {
    let mut updates = handle.subscribe();
    wait::wait_watch(
        &mut updates,
        Duration::from_secs(10),
        |snapshot: &Arc<ServerSnapshot>| {
            snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some()
        },
        |snapshot| format!("the supervisor never opened the session: {snapshot:?}"),
    )
    .await
}

fn export() -> SessionExport {
    SessionExport {
        session: record("ses_source"),
        payload: ExportPayload::Server {
            info: json!({
                "id": "ses_imported",
                "projectID": "prj_surfaces",
                "agent": "build",
                "model": {"id": "model", "providerID": "provider"},
                "cost": 0.0,
                "tokens": {"input": 0, "output": 0, "reasoning": 0,
                           "cache": {"read": 0, "write": 0}},
                "time": {"created": 1.0, "updated": 2.0, "idle": 2.0},
                "title": "imported",
                "location": {"directory": LOCATION},
                "outcome": "succeeded"
            }),
            messages: Vec::new(),
            extra: BTreeMap::new(),
        },
    }
}

fn record(id: &str) -> SessionRecord {
    SessionRecord {
        id: SessionId::try_new(id).expect("session id"),
        parent: None,
        project: identity::ProjectId::try_new("prj_surfaces").expect("project id"),
        agent: None,
        model: None,
        permission_policy: None,
        pending_agent: None,
        pending_model: None,
        cost: None,
        tokens: harness_api::Usage::default(),
        outcome: None,
        title: Some("source".into()),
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

#[tokio::test]
async fn every_read_surface_answers_from_the_adapter() {
    let fake = FakeServer::start(FakeConfig {
        password: Some(PASSWORD.into()),
        sessions: vec![session("ses_a")],
        saved_permissions: vec![json!({
            "id": "per_1", "projectID": "prj_shared",
            "action": "bash", "resource": "ls",
            "time": {"created": 1.0, "updated": 2.0}
        })],
        session_stats: Some(json!({
            "range": {"from": 10.0, "to": 20.0},
            "sessions": 3, "subagents": 1, "prompts": 4, "steps": 5,
            "tokens": {"input": 6, "output": 7, "reasoning": 8,
                       "cache": {"read": 9, "write": 10}},
            "cost": 0.5,
            "tools": {"mode": "none"},
            "activeDays": 2, "streak": 1,
            "activity": [], "models": []
        })),
        session_log_items: vec![
            json!({"type": "session.created", "data": {"sessionID": "ses_a"}}).to_string(),
        ],
        vcs_status: vec![json!({
            "file": "src/main.rs", "additions": 2, "deletions": 1,
            "status": "modified"
        })],
        vcs_base: Some(json!({"name": "main", "ref": "main", "source": "default"})),
        vcs_branches: vec!["main".into(), "feature".into()],
        vcs_diff: vec![json!({
            "file": "src/main.rs", "additions": 1, "deletions": 0,
            "patch": "--- a/src/main.rs\n+++ b/src/main.rs\n@@ -0,0 +1 @@\n+x\n"
        })],
        ..FakeConfig::default()
    })
    .await
    .expect("fake server");
    let server = ServerId::new();
    let a = key(server, "ses_a");
    let handle = runtime::spawn(supervisor(&fake, server, &a));
    ready(&handle).await;

    let stats = handle
        .session_stats(StatsQuery::default())
        .await
        .expect("stats")
        .expect("stats supported");
    assert_eq!(stats.sessions, 3);
    assert_eq!(stats.prompts, 4);
    assert_eq!(stats.range.from_ms, 10.0);

    let mut log = handle
        .session_log(a.clone(), None, false)
        .await
        .expect("log")
        .expect("log supported");
    let item = log.next().await.expect("one item").expect("item decoded");
    assert_eq!(item.kind, "session.created");
    assert!(log.next().await.is_none(), "the stored log ends cleanly");

    let rules = handle
        .permission_rules(LOCATION.into())
        .await
        .expect("rules")
        .expect("rules supported");
    assert_eq!(rules.len(), 1);
    assert_eq!(rules.rules()[0].action, "bash");

    let info = handle
        .vcs_read(LOCATION.into(), VcsReadRequest::Info)
        .await
        .expect("vcs info")
        .expect("vcs supported");
    let VcsReadOutcome::Info(info) = info else {
        panic!("expected repository info, got {info:?}");
    };
    assert_eq!(info.branch.current.as_deref(), Some("main"));

    let status = handle
        .vcs_read(LOCATION.into(), VcsReadRequest::Status)
        .await
        .expect("vcs status")
        .expect("vcs supported");
    let VcsReadOutcome::Status(status) = status else {
        panic!("expected status entries, got {status:?}");
    };
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].file, "src/main.rs");

    let branches = handle
        .vcs_read(
            LOCATION.into(),
            VcsReadRequest::Branches {
                search: None,
                limit: None,
            },
        )
        .await
        .expect("vcs branches")
        .expect("vcs supported");
    let VcsReadOutcome::Branches(branches) = branches else {
        panic!("expected branches, got {branches:?}");
    };
    assert_eq!(branches, ["main", "feature"]);

    let base = handle
        .vcs_read(LOCATION.into(), VcsReadRequest::Base)
        .await
        .expect("vcs base")
        .expect("vcs supported");
    assert!(matches!(base, VcsReadOutcome::Base(Some(_))));

    let diff = handle
        .vcs_read(
            LOCATION.into(),
            VcsReadRequest::Diff {
                mode: harness_api::VcsMode::Working,
                base: None,
                context: None,
                untracked: None,
            },
        )
        .await
        .expect("vcs diff")
        .expect("vcs supported");
    let VcsReadOutcome::Diff(diff) = diff else {
        panic!("expected a diff, got {diff:?}");
    };
    assert_eq!(diff.len(), 1);

    let shells = handle
        .list_shells(LOCATION.into())
        .await
        .expect("shells")
        .expect("shell inventory supported");
    assert_eq!(shells.len(), 1);
    assert_eq!(shells[0].id, "sh_1");

    let shell = handle
        .read_shell(LOCATION.into(), "sh_1".into())
        .await
        .expect("shell")
        .expect("shell inventory supported");
    assert_eq!(shell.id, "sh_1");
    assert_eq!(shell.exit, Some(7.0));

    let imported = handle.import_session(export(), None).await.expect("import");
    assert_eq!(
        imported,
        SessionMutationOutcome::Imported {
            session: key(server, "ses_imported")
        }
    );

    handle
        .send(runtime::ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

#[tokio::test]
async fn empty_answers_are_real_and_not_refusals() {
    let fake = FakeServer::start(FakeConfig {
        password: Some(PASSWORD.into()),
        sessions: vec![session("ses_a")],
        session_stats: None,
        session_log_items: Vec::new(),
        vcs_status: Vec::new(),
        vcs_branches: Vec::new(),
        vcs_diff: Vec::new(),
        vcs_base: None,
        shell_records: Some(Vec::new()),
        ..FakeConfig::default()
    })
    .await
    .expect("fake server");
    let server = ServerId::new();
    let a = key(server, "ses_a");
    let handle = runtime::spawn(supervisor(&fake, server, &a));
    ready(&handle).await;

    let stats = handle
        .session_stats(StatsQuery::default())
        .await
        .expect("stats")
        .expect("an all-zero range is a real answer");
    assert_eq!(stats.sessions, 0);
    assert_eq!(stats.prompts, 0);

    let mut log = handle
        .session_log(a.clone(), None, false)
        .await
        .expect("log")
        .expect("log supported");
    assert!(
        log.next().await.is_none(),
        "the empty stored log ends cleanly"
    );

    let rules = handle
        .permission_rules(LOCATION.into())
        .await
        .expect("rules")
        .expect("an empty ruleset is a real answer");
    assert!(rules.is_empty());

    for request in [
        VcsReadRequest::Status,
        VcsReadRequest::Branches {
            search: None,
            limit: None,
        },
        VcsReadRequest::Diff {
            mode: harness_api::VcsMode::Working,
            base: None,
            context: None,
            untracked: None,
        },
    ] {
        let outcome = handle
            .vcs_read(LOCATION.into(), request)
            .await
            .expect("vcs read")
            .expect("vcs supported");
        let empty = match &outcome {
            VcsReadOutcome::Status(values) => values.is_empty(),
            VcsReadOutcome::Branches(values) => values.is_empty(),
            VcsReadOutcome::Diff(values) => values.is_empty(),
            VcsReadOutcome::Info(_) | VcsReadOutcome::Base(_) => false,
        };
        assert!(empty, "an empty read stays empty, got {outcome:?}");
    }
    let base = handle
        .vcs_read(LOCATION.into(), VcsReadRequest::Base)
        .await
        .expect("vcs base")
        .expect("vcs supported");
    assert_eq!(
        base,
        VcsReadOutcome::Base(None),
        "absent is not an empty base"
    );

    let shells = handle
        .list_shells(LOCATION.into())
        .await
        .expect("shells")
        .expect("shell inventory supported");
    assert!(
        shells.is_empty(),
        "a location with no shells is a real answer"
    );

    handle
        .send(runtime::ServerCommand::Shutdown)
        .await
        .expect("shutdown");
    fake.shutdown();
}

fn minimal(server: ServerId) -> SupervisorConfig {
    SupervisorConfig {
        server,
        connection: runtime::ConnectionSpec {
            connector: Arc::new(minimal::Minimal {
                sent: Arc::default(),
                policy: harness_api::PromptPolicy::default(),
                supports_fork: false,
                forked: Arc::default(),
                rewind_model: None,
                notices: Vec::new(),
                fork_on_commit: None,
                rewind_stage_options: Arc::default(),
                rewind_commit_options: Arc::default(),
                commit_conflicts: Vec::new(),
            }) as Arc<dyn Connector>,
        },
        initial_session: Some(key(server, "ses_shared")),
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    }
}

async fn unsupported(handle: &ServerHandle) {
    let mut updates = handle.subscribe();
    wait::wait_watch(
        &mut updates,
        Duration::from_secs(10),
        |snapshot: &Arc<ServerSnapshot>| snapshot.status == ConnectionStatus::Ready,
        |snapshot| format!("the supervisor never became ready: {snapshot:?}"),
    )
    .await;
    let shared = key(handle.server(), "ses_shared");

    let stats = handle
        .session_stats(StatsQuery::default())
        .await
        .expect("stats");
    assert!(stats.is_err(), "a harness without stats refuses: {stats:?}");

    let log = handle.session_log(shared, None, false).await.expect("log");
    assert!(log.is_err(), "a harness without a log refuses: {log:?}");

    let rules = handle
        .permission_rules("/work".into())
        .await
        .expect("rules");
    assert!(rules.is_err(), "a harness without rules refuses: {rules:?}");

    let vcs = handle
        .vcs_read("/work".into(), VcsReadRequest::Status)
        .await
        .expect("vcs");
    assert!(vcs.is_err(), "a harness without VCS refuses: {vcs:?}");

    let shells = handle.list_shells("/work".into()).await.expect("shells");
    assert!(
        shells.is_err(),
        "a harness without shell inventory refuses: {shells:?}"
    );

    let shell = handle
        .read_shell("/work".into(), "sh_1".into())
        .await
        .expect("shell");
    assert!(
        shell.is_err(),
        "a harness without shell inventory refuses: {shell:?}"
    );

    let imported = handle.import_session(export(), None).await.expect("import");
    assert!(
        matches!(imported, SessionMutationOutcome::Failed { .. }),
        "a harness without import refuses with a reason: {imported:?}"
    );
}

#[tokio::test]
async fn unsupported_surfaces_refuse_with_a_reason() {
    let server = ServerId::new();
    let handle = runtime::spawn(minimal(server));
    unsupported(&handle).await;
    handle
        .send(runtime::ServerCommand::Shutdown)
        .await
        .expect("shutdown");
}
