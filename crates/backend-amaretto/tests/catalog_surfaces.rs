//! Catalog-surface tests over the scriptable fake daemon:
//! model variants, agents, MCP, goals, the queue inbox and
//! file search, each through the real harness connection and
//! each against the typed frames the real daemon serves.

#![cfg(unix)]

use amaretto_proto::client::AgentInfo as ProtoAgentInfo;
use amaretto_proto::client::AgentKind;
use amaretto_proto::client::CommandInfo as ProtoCommand;
use amaretto_proto::client::GoalState as ProtoGoalState;
use amaretto_proto::client::McpServerInfo as ProtoMcpServerInfo;
use amaretto_proto::client::ModelStatus;
use amaretto_proto::client::ProviderStatus;
use amaretto_proto::client::QueueEntry;
use amaretto_proto::client::QueueKind;
use amaretto_proto::client::SessionGoalRes;
use backend_amaretto::AmarettoConnector;
use fake_amaretto::session_meta;
use fake_amaretto::FakeDaemon;
use fake_amaretto::Scenario;
use fake_amaretto::SessionScenario;
use harness_api::AgentMode;
use harness_api::Connection;
use harness_api::Connector;
use harness_api::Delivery;
use harness_api::ErrorKind;
use harness_api::Feature;
use harness_api::GoalModel;
use harness_api::GoalStatus;
use harness_api::McpStatus;
use harness_api::NativeGoal;
use harness_api::NativeGoalAction;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::MessageId;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;

const SID: &str = "ses_catalog";
const EPOCH: u64 = 7;
/// The directory `session_meta` puts every scripted session in.
const DIR: &str = "/tmp/fake-amaretto";

async fn connect(daemon: &FakeDaemon) -> (ServerId, std::sync::Arc<dyn Connection>) {
    let server = ServerId::new();
    let connection = AmarettoConnector::new(daemon.socket_path().to_path_buf())
        .connect(server, ConnectionEpoch::new(EPOCH))
        .expect("connect");
    (server, connection)
}

fn key(server: ServerId) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(SID).expect("valid sid"))
}

fn target(session: &SessionKey) -> OperationTarget {
    OperationTarget::new(
        session.clone(),
        BindingRevision::new(1),
        ConnectionEpoch::new(EPOCH),
    )
}

fn model_status(model_ref: &str, variants: &[&str]) -> ModelStatus {
    ModelStatus {
        model_ref: model_ref.to_owned(),
        autocompact_at_tokens: None,
        prompt_caching: false,
        vision: false,
        pdf: false,
        variants: variants
            .iter()
            .map(|variant| (*variant).to_owned())
            .collect(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn model_variants_ride_the_catalog_and_the_session_record() {
    let mut meta = session_meta(SID);
    meta.model = "fake/test-model#cheap".to_owned();
    let scenario = Scenario::default()
        .with_session(SessionScenario::new(meta))
        // Deliberately unsorted: the assertion below must prove
        // the adapter preserves the daemon's order, which a
        // sorted input could not distinguish from sorting.
        .with_model(model_status("fake/test-model", &["deep", "cheap"]))
        .with_model(model_status("fake/plain", &[]))
        .with_model(model_status("locked/secret-model", &["only"]))
        .with_provider(ProviderStatus {
            name: "fake".to_owned(),
            auth_configured: true,
        })
        .with_provider(ProviderStatus {
            name: "locked".to_owned(),
            auth_configured: false,
        });
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let (server, connection) = connect(&daemon).await;

    let models = connection.catalogs().models(DIR).await.expect("models");
    assert_eq!(models.len(), 3);
    let variant_ids: Vec<&str> = models[0]
        .variants
        .iter()
        .map(|variant| variant.id.as_str())
        .collect();
    assert_eq!(variant_ids, ["deep", "cheap"]);
    assert!(models[0].enabled);
    assert_eq!(models[1].id, "plain");
    assert!(
        models[1].variants.is_empty(),
        "a model without variants stays plain"
    );
    // The daemon status frame carries no display name, kind or
    // context limit for a model, so none is invented from the
    // id segment or the autocompact trigger.
    assert_eq!(models[0].name, None);
    assert_eq!(models[0].kind, None);
    assert_eq!(models[0].limit, None);
    assert!(
        !models[2].enabled,
        "an unauthenticated provider disables its model"
    );
    assert_eq!(models[2].variants.len(), 1);

    // The persisted `#variant` suffix is the session's variant.
    let record = connection.session(&key(server)).await.expect("session");
    let model = record.model.expect("model");
    assert_eq!(model.provider_id, "fake");
    assert_eq!(model.id, "test-model");
    assert_eq!(model.variant.as_deref(), Some("cheap"));
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn status_variant_fills_a_session_record_without_a_suffix() {
    let mut status = fake_status();
    status.variant = Some("deep".to_owned());
    let scenario =
        Scenario::default().with_session(SessionScenario::new(session_meta(SID)).status(status));
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let (server, connection) = connect(&daemon).await;

    let record = connection.session(&key(server)).await.expect("session");
    assert_eq!(
        record.model.expect("model").variant.as_deref(),
        Some("deep"),
        "the status frame names the active variant"
    );
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_status_detail_rides_the_record() {
    let mut status = fake_status();
    status.wait = Some(amaretto_proto::client::StatusWait {
        wait_id: "w-0123456789abcdef".to_owned(),
        deadline_ms: Some(1_900_000_000_000),
        summary: "2 agents".to_owned(),
    });
    status.goal = Some("goal (active, strikes 1/3): ship it".to_owned());
    status.background = amaretto_proto::client::BackgroundCounts {
        shells: 1,
        repls: 2,
        agents: 3,
        mcp_ready: 4,
        mcp_failed: 5,
    };
    status.cache = amaretto_proto::client::CacheStats {
        read_tokens_last: 70,
        write_tokens_last: 7,
    };
    status.checkpoints = "unavailable".to_owned();
    status.context_tokens = 1234;
    status.context_limit = 200_000;
    let scenario =
        Scenario::default().with_session(SessionScenario::new(session_meta(SID)).status(status));
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let (server, connection) = connect(&daemon).await;

    let record = connection.session(&key(server)).await.expect("session");
    let detail = record.status_detail.expect("status detail");
    let wait = detail.wait.expect("wait");
    assert_eq!(wait.id, "w-0123456789abcdef");
    assert_eq!(wait.summary, "2 agents");
    assert_eq!(wait.deadline_ms, Some(1_900_000_000_000));
    assert_eq!(
        detail.goal_line.as_deref(),
        Some("goal (active, strikes 1/3): ship it")
    );
    assert_eq!(detail.background.shells, 1);
    assert_eq!(detail.background.repls, 2);
    assert_eq!(detail.background.agents, 3);
    assert_eq!(detail.background.mcp_ready, 4);
    assert_eq!(detail.background.mcp_failed, 5);
    assert_eq!(detail.cache_read_last, 70);
    assert_eq!(detail.cache_write_last, 7);
    assert_eq!(
        detail.checkpoints,
        harness_api::CheckpointAvailability::Unavailable
    );
    assert_eq!(detail.context_tokens, Some(1234));
    assert_eq!(detail.context_limit, Some(200_000));
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_without_a_status_has_no_detail_not_zero_counts() {
    let scenario = Scenario::default().with_session(SessionScenario::new(session_meta(SID)));
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let record = connection.session(&key(server)).await.expect("session");
    assert_eq!(record.status_detail, None);
    daemon.shutdown().await;
}

fn fake_status() -> amaretto_proto::client::Status {
    amaretto_proto::client::Status {
        provider: "fake".to_owned(),
        model: "test-model".to_owned(),
        permission_mode: "ask".to_owned(),
        context_tokens: 0,
        context_limit: 1000,
        cost_usd: None,
        input_tokens_total: 0,
        output_tokens_total: 0,
        background: Default::default(),
        cache: Default::default(),
        autocompact_at: 0,
        settings_provenance: Default::default(),
        agent: String::new(),
        moo: String::new(),
        wait: None,
        checkpoints: String::new(),
        tool_style: String::new(),
        steer_queued: 0,
        variant: None,
        pending_model: None,
        pending_agent: None,
        deferred_queued: 0,
        goal: None,
    }
}

fn proto_agent(name: &str, kind: AgentKind, model: Option<&str>) -> ProtoAgentInfo {
    ProtoAgentInfo {
        name: name.to_owned(),
        description: format!("the {name} agent"),
        kind,
        mode: match kind {
            AgentKind::Primary => "plan".to_owned(),
            AgentKind::Subagent => "build".to_owned(),
        },
        permission: "readonly".to_owned(),
        model: model.map(str::to_owned),
        tool_restrictions: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agents_catalog_maps_definitions_and_switching_is_exact() {
    let session = SessionScenario::new(session_meta(SID)).agents(vec![
        proto_agent("build", AgentKind::Primary, None),
        proto_agent("plan", AgentKind::Primary, Some("fake/test-model#cheap")),
        proto_agent("explore", AgentKind::Subagent, None),
    ]);
    let daemon = FakeDaemon::start(Scenario::default().with_session(session))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session_key = key(server);
    let op_target = target(&session_key);

    let agents = connection.catalogs().agents(DIR).await.expect("agents");
    assert_eq!(agents.len(), 3);
    let build = agents
        .iter()
        .find(|agent| agent.id == "build")
        .expect("build");
    assert_eq!(build.mode, AgentMode::Primary);
    assert!(build.mode.selectable());
    assert_eq!(build.description.as_deref(), Some("the build agent"));
    assert!(!build.hidden);
    let plan = agents
        .iter()
        .find(|agent| agent.id == "plan")
        .expect("plan");
    let pinned = plan.model.as_ref().expect("plan pins a model");
    assert_eq!(pinned.provider_id, "fake");
    assert_eq!(pinned.id, "test-model");
    assert_eq!(pinned.variant.as_deref(), Some("cheap"));
    let explore = agents
        .iter()
        .find(|agent| agent.id == "explore")
        .expect("explore");
    assert_eq!(explore.mode, AgentMode::Subagent);
    assert!(!explore.mode.selectable());
    assert!(explore.mode.mentionable());

    connection
        .management()
        .switch_agent(&op_target, "plan")
        .await
        .expect("switch to plan");
    // The switch is recorded: the session keeps its agent until the
    // next user message applies the selection.
    let record = connection.session(&session_key).await.expect("session");
    assert_ne!(
        record.agent.as_deref(),
        Some("plan"),
        "switch applied at once"
    );

    // A subagent-only definition and an unknown name are the
    // daemon's bad_request, surfaced as InvalidRequest, and an
    // empty name never reaches the wire.
    for refused in ["explore", "nope"] {
        let error = connection
            .management()
            .switch_agent(&op_target, refused)
            .await
            .expect_err("refused switch");
        assert_eq!(error.kind, ErrorKind::InvalidRequest, "{refused}");
    }
    let error = connection
        .management()
        .switch_agent(&op_target, "  ")
        .await
        .expect_err("blank agent");
    assert_eq!(error.kind, ErrorKind::InvalidRequest);
    let record = connection.session(&session_key).await.expect("session");
    assert_ne!(
        record.agent.as_deref(),
        Some("plan"),
        "refusals must not apply a switch"
    );
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directory_catalogs_without_a_session_there_are_not_found() {
    let daemon = FakeDaemon::start(
        Scenario::default().with_session(SessionScenario::new(session_meta(SID))),
    )
    .await
    .expect("bind fake");
    let (_server, connection) = connect(&daemon).await;

    let error = connection
        .catalogs()
        .agents("/no/such/place")
        .await
        .expect_err("no session to ask");
    assert_eq!(error.kind, ErrorKind::NotFound);
    let error = connection
        .catalogs()
        .mcp_servers("/no/such/place")
        .await
        .expect_err("no session to ask");
    assert_eq!(error.kind, ErrorKind::NotFound);
    let error = connection
        .inspection()
        .find_files("/no/such/place", "x", 20)
        .await
        .expect_err("no session to ask");
    assert_eq!(error.kind, ErrorKind::NotFound);
    daemon.shutdown().await;
}

fn proto_mcp(name: &str, state: &str) -> ProtoMcpServerInfo {
    ProtoMcpServerInfo {
        name: name.to_owned(),
        state: state.to_owned(),
        tools: Vec::new(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_catalog_maps_each_state_word_honestly() {
    let session = SessionScenario::new(session_meta(SID)).mcp_servers(vec![
        proto_mcp("ready-one", "ready"),
        proto_mcp("starting-one", "starting"),
        proto_mcp("stopped-one", "stopped"),
        proto_mcp("failed-one", "failed"),
        proto_mcp("future-one", "restarting"),
    ]);
    let daemon = FakeDaemon::start(Scenario::default().with_session(session))
        .await
        .expect("bind fake");
    let (_server, connection) = connect(&daemon).await;

    let servers = connection
        .catalogs()
        .mcp_servers(DIR)
        .await
        .expect("mcp servers");
    let by_name: std::collections::HashMap<&str, &McpStatus> = servers
        .iter()
        .map(|server| (server.name.as_str(), &server.status))
        .collect();
    assert_eq!(by_name["ready-one"], &McpStatus::Connected);
    assert!(by_name["ready-one"].is_connected());
    assert_eq!(by_name["starting-one"], &McpStatus::Pending);
    assert_eq!(
        by_name["stopped-one"],
        &McpStatus::Unknown,
        "stopped means not started yet, not disabled"
    );
    assert!(matches!(by_name["failed-one"], McpStatus::Failed { .. }));
    assert_eq!(
        by_name["future-one"],
        &McpStatus::Unknown,
        "a state this build does not know is never connected"
    );
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_plugin_unmounted_is_an_error_not_an_empty_catalog() {
    let session = SessionScenario::new(session_meta(SID)).without_mcp_plugin();
    let daemon = FakeDaemon::start(Scenario::default().with_session(session))
        .await
        .expect("bind fake");
    let (_server, connection) = connect(&daemon).await;

    let error = connection
        .catalogs()
        .mcp_servers(DIR)
        .await
        .expect_err("unmounted plugin");
    assert_eq!(error.kind, ErrorKind::Incompatible);
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commands_are_answered_for_the_directory_session_not_the_last_push() {
    let mut meta_a = session_meta("ses_cmd_a");
    meta_a.cwd = "/tmp/cmd-a".to_owned();
    let mut meta_b = session_meta("ses_cmd_b");
    meta_b.cwd = "/tmp/cmd-b".to_owned();
    let command = |name: &str| ProtoCommand {
        name: name.to_owned(),
        args: String::new(),
        description: format!("run {name}"),
        hidden: false,
    };
    let scenario = Scenario::default()
        .with_session(SessionScenario::new(meta_a).commands(vec![command("alpha")]));
    let scenario =
        scenario.with_session(SessionScenario::new(meta_b).commands(vec![command("beta")]));
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    for sid in ["ses_cmd_a", "ses_cmd_b"] {
        let key = SessionKey::new(server, SessionId::try_new(sid).expect("valid sid"));
        connection.session(&key).await.expect("attach");
    }
    let a = connection
        .catalogs()
        .commands("/tmp/cmd-a")
        .await
        .expect("commands for a");
    assert_eq!(
        a.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
        ["alpha"],
        "directory a gets its own session commands, not the last push"
    );
    let b = connection
        .catalogs()
        .commands("/tmp/cmd-b")
        .await
        .expect("commands for b");
    assert_eq!(
        b.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
        ["beta"]
    );
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agents_and_mcp_fall_back_to_the_directory_catalog_on_session_not_found() {
    let session = SessionScenario::new(session_meta(SID))
        .agents(vec![proto_agent("build", AgentKind::Primary, None)])
        .mcp_servers(vec![proto_mcp("ready-one", "ready")])
        .session_agents_not_found()
        .session_mcp_not_found();
    let daemon = FakeDaemon::start(Scenario::default().with_session(session))
        .await
        .expect("bind fake");
    let (_server, connection) = connect(&daemon).await;
    let agents = connection
        .catalogs()
        .agents(DIR)
        .await
        .expect("agents via catalog");
    assert_eq!(agents.len(), 1);
    assert_eq!(agents[0].id, "build");
    assert_eq!(
        daemon
            .received_of_type(amaretto_proto::client::CATALOG_AGENTS_LIST)
            .len(),
        1,
        "the directory catalog frame carried the agents read"
    );
    let servers = connection
        .catalogs()
        .mcp_servers(DIR)
        .await
        .expect("mcp via catalog");
    assert_eq!(servers.len(), 1);
    assert_eq!(servers[0].name, "ready-one");
    assert_eq!(
        daemon
            .received_of_type(amaretto_proto::client::CATALOG_MCP_LIST)
            .len(),
        1,
        "the directory catalog frame carried the mcp read"
    );
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn goal_lifecycle_round_trips_through_the_structured_frames() {
    let daemon = FakeDaemon::start(
        Scenario::default().with_session(SessionScenario::new(session_meta(SID))),
    )
    .await
    .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session_key = key(server);
    let op_target = target(&session_key);
    assert_eq!(connection.goal_model(), GoalModel::Rounds);

    // No goal stands yet.
    assert_eq!(
        connection
            .inspection()
            .goal(&session_key, DIR)
            .await
            .expect("goal"),
        None
    );
    assert_eq!(
        connection
            .inspection()
            .native_goal(&session_key, DIR)
            .await
            .expect("native goal"),
        None
    );

    let set = connection
        .inspection()
        .change_native_goal(
            &op_target,
            &NativeGoalAction::Set {
                objective: "ship it".to_owned(),
                token_budget: None,
            },
        )
        .await
        .expect("set goal");
    let Some(NativeGoal::Rounds(goal)) = set else {
        panic!("expected a rounds goal, got {set:?}");
    };
    assert_eq!(goal.objective, "ship it");
    assert_eq!(goal.status, GoalStatus::Active);
    assert_eq!(goal.rounds, 0);
    assert_eq!(goal.max_rounds, 3);
    assert_eq!(goal.id, format!("amaretto-goal:{SID}"));

    let paused = connection
        .inspection()
        .change_native_goal(&op_target, &NativeGoalAction::Pause)
        .await
        .expect("pause goal");
    let Some(NativeGoal::Rounds(goal)) = paused else {
        panic!("expected a rounds goal, got {paused:?}");
    };
    assert_eq!(goal.status, GoalStatus::Paused);
    assert_eq!(goal.objective, "ship it");

    let resumed = connection
        .inspection()
        .change_native_goal(&op_target, &NativeGoalAction::Resume)
        .await
        .expect("resume goal");
    let Some(NativeGoal::Rounds(goal)) = resumed else {
        panic!("expected a rounds goal, got {resumed:?}");
    };
    assert_eq!(goal.status, GoalStatus::Active);

    // The structured set takes its text literally, unlike the
    // slash command where these words are subcommands.
    let literal = connection
        .inspection()
        .change_native_goal(
            &op_target,
            &NativeGoalAction::Set {
                objective: "pause".to_owned(),
                token_budget: None,
            },
        )
        .await
        .expect("set a goal whose text is a slash subcommand word");
    let Some(NativeGoal::Rounds(goal)) = literal else {
        panic!("expected a rounds goal, got {literal:?}");
    };
    assert_eq!(goal.objective, "pause");

    // Surrounding whitespace is the caller's text, not ours to
    // trim: the daemon checks emptiness on a trimmed view and
    // forwards the original, and the adapter passes it through.
    let padded = connection
        .inspection()
        .change_native_goal(
            &op_target,
            &NativeGoalAction::Set {
                objective: "  ship it  ".to_owned(),
                token_budget: None,
            },
        )
        .await
        .expect("set a padded objective");
    let Some(NativeGoal::Rounds(goal)) = padded else {
        panic!("expected a rounds goal, got {padded:?}");
    };
    assert_eq!(goal.objective, "  ship it  ");

    // A token budget has nowhere to go in amaretto's goal
    // frames, so it is refused rather than dropped.
    let error = connection
        .inspection()
        .change_native_goal(
            &op_target,
            &NativeGoalAction::Set {
                objective: "ship it".to_owned(),
                token_budget: Some(1000),
            },
        )
        .await
        .expect_err("token budget");
    assert_eq!(error.kind, ErrorKind::Incompatible);

    let error = connection
        .inspection()
        .change_native_goal(
            &op_target,
            &NativeGoalAction::Set {
                objective: "  ".to_owned(),
                token_budget: None,
            },
        )
        .await
        .expect_err("blank objective");
    assert_eq!(error.kind, ErrorKind::InvalidRequest);

    let cleared = connection
        .inspection()
        .change_native_goal(&op_target, &NativeGoalAction::Clear)
        .await
        .expect("clear goal");
    assert_eq!(cleared, None);
    assert_eq!(
        connection
            .inspection()
            .goal(&session_key, DIR)
            .await
            .expect("goal after clear"),
        None
    );
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_achieved_goal_reads_as_no_standing_goal() {
    let goal = SessionGoalRes {
        text: None,
        state: ProtoGoalState::Achieved,
        strikes: 0,
        max_strikes: 3,
    };
    let session = SessionScenario::new(session_meta(SID)).goal(goal);
    let daemon = FakeDaemon::start(Scenario::default().with_session(session))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;

    assert_eq!(
        connection
            .inspection()
            .goal(&key(server), DIR)
            .await
            .expect("goal"),
        None,
        "a met goal was cleared by its check; no objective stands to report"
    );
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn goal_plugin_unmounted_is_an_error_not_a_none_goal() {
    let session = SessionScenario::new(session_meta(SID)).without_goal_plugin();
    let daemon = FakeDaemon::start(Scenario::default().with_session(session))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;

    let error = connection
        .inspection()
        .goal(&key(server), DIR)
        .await
        .expect_err("unmounted goal plugin");
    assert_eq!(error.kind, ErrorKind::Incompatible);
    daemon.shutdown().await;
}

fn queue_entry(
    id: &str,
    kind: QueueKind,
    text: &str,
    attachments: Vec<serde_json::Value>,
) -> QueueEntry {
    QueueEntry {
        id: id.to_owned(),
        kind,
        position: 0,
        text_preview: text.to_owned(),
        text: text.to_owned(),
        command: text.starts_with('/'),
        attachments,
        turn_seq: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbox_lists_both_queues_and_cancel_is_a_no_op_for_unknown_ids() {
    let session = SessionScenario::new(session_meta(SID)).queue(vec![
        queue_entry(
            "q-0000000000000001",
            QueueKind::Steer,
            "hold on",
            vec![
                serde_json::json!({"handle": "b-1", "media_type": "image/png", "name": "a.png"}),
                serde_json::json!({"handle": "b-2", "media_type": "application/pdf"}),
            ],
        ),
        queue_entry(
            "q-0000000000000002",
            QueueKind::Deferred,
            "/model fake/x",
            vec![],
        ),
    ]);
    let daemon = FakeDaemon::start(Scenario::default().with_session(session))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session_key = key(server);
    let op_target = target(&session_key);

    let inbox = connection.inbox().list(&session_key).await.expect("inbox");
    assert_eq!(inbox.len(), 2);
    assert_eq!(inbox[0].id.as_str(), "q-0000000000000001");
    assert_eq!(inbox[0].delivery, Delivery::Steer);
    assert_eq!(inbox[0].payload.text, "hold on");
    assert_eq!(inbox[0].payload.files.len(), 2);
    assert_eq!(inbox[0].payload.files[0].name.as_deref(), Some("a.png"));
    assert_eq!(inbox[0].payload.files[1].name, None);
    assert_eq!(inbox[1].id.as_str(), "q-0000000000000002");
    assert_eq!(inbox[1].delivery, Delivery::Queue);
    assert_eq!(inbox[1].payload.text, "/model fake/x");
    assert_eq!(inbox[1].session_id.as_str(), SID);
    assert!(inbox[0].time.created > 0.0, "listing time is stamped");

    let first = MessageId::try_new("q-0000000000000001").expect("queue id");
    connection
        .inbox()
        .cancel(&op_target, &first)
        .await
        .expect("cancel steer");
    let inbox = connection.inbox().list(&session_key).await.expect("inbox");
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0].id.as_str(), "q-0000000000000002");

    // Already delivered or never known: a no-op, not an error.
    connection
        .inbox()
        .cancel(&op_target, &first)
        .await
        .expect("cancel again is a no-op");
    let unknown = MessageId::try_new("q-0000000000000999").expect("queue id");
    connection
        .inbox()
        .cancel(&op_target, &unknown)
        .await
        .expect("cancel unknown is a no-op");

    // A target captured on another connection generation is
    // refused before anything is sent.
    let stale = OperationTarget::new(
        session_key.clone(),
        BindingRevision::new(1),
        ConnectionEpoch::new(EPOCH + 1),
    );
    let error = connection
        .inbox()
        .cancel(&stale, &unknown)
        .await
        .expect_err("stale target");
    assert_eq!(error.kind, ErrorKind::Conflict);
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_search_returns_daemon_paths_as_files() {
    // Scripted in neither alphabetical nor ranked order: neither
    // the fake nor the adapter ranks, so the expected order
    // below is the daemon's reply order with the non-matching
    // path filtered out, derived here rather than read off the
    // scenario list. An adapter that sorted would answer
    // ["src/state.rs", "src/status.rs"] instead.
    let session = SessionScenario::new(session_meta(SID)).files(vec![
        "src/status.rs".to_owned(),
        "README.md".to_owned(),
        "src/state.rs".to_owned(),
    ]);
    let daemon = FakeDaemon::start(Scenario::default().with_session(session))
        .await
        .expect("bind fake");
    let (_server, connection) = connect(&daemon).await;

    let found = connection
        .inspection()
        .find_files(DIR, "st", 20)
        .await
        .expect("search");
    let paths: Vec<&str> = found.iter().map(|entry| entry.path.as_str()).collect();
    assert_eq!(paths, ["src/status.rs", "src/state.rs"]);
    let mut alphabetical = paths.clone();
    alphabetical.sort_unstable();
    assert_ne!(
        paths, alphabetical,
        "the adapter preserves the daemon's order, it does not sort"
    );
    assert!(found.iter().all(|entry| entry.kind == "file"));

    let one = connection
        .inspection()
        .find_files(DIR, "st", 1)
        .await
        .expect("limited search");
    assert_eq!(one.len(), 1);

    let none = connection
        .inspection()
        .find_files(DIR, "zzzz", 20)
        .await
        .expect("no matches is empty, not an error");
    assert!(none.is_empty());

    let zero = connection
        .inspection()
        .find_files(DIR, "st", 0)
        .await
        .expect("zero limit");
    assert!(zero.is_empty(), "a zero limit asks for nothing");

    let long_query = "x".repeat(513);
    let error = connection
        .inspection()
        .find_files(DIR, &long_query, 20)
        .await
        .expect_err("overlong query");
    assert_eq!(error.kind, ErrorKind::InvalidRequest);
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_timeout_from_the_daemon_maps_to_a_timeout_error() {
    let session = SessionScenario::new(session_meta(SID))
        .queue(vec![queue_entry(
            "q-0000000000000001",
            QueueKind::Steer,
            "hold on",
            vec![],
        )])
        .with_queue_timeout();
    let daemon = FakeDaemon::start(Scenario::default().with_session(session))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session_key = key(server);

    // The daemon's own `timeout` error reply, not a local
    // request-budget expiry, settles the inbox read.
    let error = connection
        .inbox()
        .list(&session_key)
        .await
        .expect_err("timed out queue list");
    assert_eq!(error.kind, ErrorKind::Timeout);

    let op_target = target(&session_key);
    let input = MessageId::try_new("q-0000000000000001").expect("queue id");
    let error = connection
        .inbox()
        .cancel(&op_target, &input)
        .await
        .expect_err("timed out queue cancel");
    assert_eq!(error.kind, ErrorKind::Timeout);
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn usage_limits_stay_unadvertised_because_amaretto_tracks_no_windows() {
    let daemon = FakeDaemon::start(
        Scenario::default()
            .with_session(SessionScenario::new(session_meta(SID)).status(fake_status())),
    )
    .await
    .expect("bind fake");
    let (_server, connection) = connect(&daemon).await;

    assert!(!connection.supports(Feature::UsageLimits));
    let error = connection
        .inspection()
        .usage_limits("/work")
        .await
        .expect_err("usage limits");
    assert_eq!(error.kind, ErrorKind::Incompatible);
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbox_update_delivery_moves_a_queued_input_between_queues() {
    let session = SessionScenario::new(session_meta(SID)).queue(vec![
        queue_entry("q-0000000000000001", QueueKind::Steer, "hold on", vec![]),
        queue_entry("q-0000000000000002", QueueKind::Deferred, "later", vec![]),
    ]);
    let daemon = FakeDaemon::start(Scenario::default().with_session(session))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session_key = key(server);
    let op_target = target(&session_key);
    let later = MessageId::try_new("q-0000000000000002").expect("queue id");
    let hold = MessageId::try_new("q-0000000000000001").expect("queue id");

    // A queued input promoted to a steer keeps its id, and the
    // re-read inbox shows the new delivery.
    connection
        .inbox()
        .update_delivery(&op_target, &later, Delivery::Steer)
        .await
        .expect("promote queued input");
    let inbox = connection.inbox().list(&session_key).await.expect("inbox");
    let promoted = inbox
        .iter()
        .find(|item| item.id.as_str() == "q-0000000000000002")
        .expect("promoted entry keeps its id");
    assert_eq!(promoted.delivery, Delivery::Steer);
    assert_eq!(promoted.payload.text, "later");

    // A steer demoted to a queued input leaves the steer queue.
    connection
        .inbox()
        .update_delivery(&op_target, &hold, Delivery::Queue)
        .await
        .expect("demote steer");
    let inbox = connection.inbox().list(&session_key).await.expect("inbox");
    let demoted = inbox
        .iter()
        .find(|item| item.id.as_str() == "q-0000000000000001")
        .expect("demoted entry keeps its id");
    assert_eq!(demoted.delivery, Delivery::Queue);

    // An unknown id, or one already in that queue, is a no-op.
    let unknown = MessageId::try_new("q-0000000000000999").expect("queue id");
    connection
        .inbox()
        .update_delivery(&op_target, &unknown, Delivery::Steer)
        .await
        .expect("update unknown is a no-op");
    connection
        .inbox()
        .update_delivery(&op_target, &hold, Delivery::Queue)
        .await
        .expect("update to the same queue is a no-op");
    let inbox = connection.inbox().list(&session_key).await.expect("inbox");
    assert_eq!(inbox.len(), 2);
    assert_eq!(
        inbox
            .iter()
            .filter(|item| item.delivery == Delivery::Steer)
            .count(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbox_steer_and_cancel_act_on_queued_command_entries() {
    let session = SessionScenario::new(session_meta(SID)).queue(vec![queue_entry(
        "q-0000000000000004",
        QueueKind::Deferred,
        "/model fake/x",
        vec![],
    )]);
    let daemon = FakeDaemon::start(Scenario::default().with_session(session))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session_key = key(server);
    let op_target = target(&session_key);
    let command = MessageId::try_new("q-0000000000000004").expect("queue id");

    // `s` on a queued command steers it: the same id, now a steer,
    // still the command line.
    connection
        .inbox()
        .update_delivery(&op_target, &command, Delivery::Steer)
        .await
        .expect("steer a queued command");
    let inbox = connection.inbox().list(&session_key).await.expect("inbox");
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0].id.as_str(), "q-0000000000000004");
    assert_eq!(inbox[0].delivery, Delivery::Steer);
    assert_eq!(inbox[0].payload.text, "/model fake/x");

    // `x` cancels it.
    connection
        .inbox()
        .cancel(&op_target, &command)
        .await
        .expect("cancel a steered command");
    let inbox = connection.inbox().list(&session_key).await.expect("inbox");
    assert!(inbox.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn model_switch_is_recorded_with_its_variant_and_never_applied_at_once() {
    let session = SessionScenario::new(session_meta(SID));
    let daemon = FakeDaemon::start(Scenario::default().with_session(session))
        .await
        .expect("bind fake");
    let (server, connection) = connect(&daemon).await;
    let session_key = key(server);
    let op_target = target(&session_key);
    assert!(connection.supports(Feature::ModelSelection));

    // The variant rides the wire as provider/model#variant, the form
    // the daemon validates. The recorded switch leaves the session's
    // model as it was until the next user message.
    let before = connection.session(&session_key).await.expect("session");
    let requested = harness_api::ModelRef {
        id: "test-model".to_owned(),
        provider_id: "fake".to_owned(),
        variant: Some("cheap".to_owned()),
    };
    connection
        .management()
        .switch_model(&op_target, &requested)
        .await
        .expect("model switch recorded");
    let after = connection.session(&session_key).await.expect("session");
    assert_eq!(after.model, before.model, "the switch applied at once");

    // Selecting the active model is a no-op the adapter accepts.
    let active = before.model.clone().expect("session model");
    connection
        .management()
        .switch_model(&op_target, &active)
        .await
        .expect("active model accepted");
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_model_whose_provider_the_daemon_never_reported_is_disabled() {
    let scenario = Scenario::default()
        .with_model(model_status("ghost/model", &[]))
        .with_model(model_status("fake/plain", &[]))
        .with_provider(ProviderStatus {
            name: "fake".to_owned(),
            auth_configured: true,
        });
    let daemon = FakeDaemon::start(scenario).await.expect("bind fake");
    let (_server, connection) = connect(&daemon).await;

    let models = connection.catalogs().models(DIR).await.expect("models");
    let ghost = models
        .iter()
        .find(|model| model.id == "model")
        .expect("ghost model is listed");
    assert!(
        !ghost.enabled,
        "a provider with no auth entry is not known to be configured"
    );
    let plain = models
        .iter()
        .find(|model| model.id == "plain")
        .expect("plain model is listed");
    assert!(
        plain.enabled,
        "a reported, authenticated provider stays enabled"
    );
}
