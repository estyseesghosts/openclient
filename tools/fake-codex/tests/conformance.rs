//! One contract run through the supervisor against every kind of harness: the
//! OpenCode fake service, the Codex fake child and a sessions-only adapter.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use backend_codex::CodexConnector;
use backend_codex::CodexSettings;
use harness_api::Connector;
use harness_api::GoalStatus;
use harness_api::NativeGoalAction;
use harness_api::NativeReviewTarget;
use harness_api::PromptDraft;
use identity::LocationKey;
use identity::ServerId;
use identity::SessionKey;
use minimal::Minimal;
use minimal::Sent;
use runtime::Capability;
use runtime::CommandOutcome;
use runtime::ConnectionSpec;
use runtime::ConnectionStatus;
use runtime::CreateSessionOutcome;
use runtime::Feature;
use runtime::NativeGoalState;
use runtime::ServerCommand;
use runtime::ServerHandle;
use runtime::ServerSnapshot;
use runtime::SessionAction;
use runtime::SupervisorConfig;

#[path = "../../../crates/runtime/tests/support/minimal.rs"]
mod minimal;

#[derive(Clone, Copy, Debug)]
enum Kind {
    OpenCode,
    Codex,
    Minimal,
}

struct Server {
    id: ServerId,
    handle: ServerHandle,
    _fake: Option<fake_opencode::FakeServer>,
}

async fn start(kind: Kind) -> Server {
    let connector: Arc<dyn Connector> = match kind {
        Kind::Codex => {
            let program = PathBuf::from(env!("CARGO_BIN_EXE_fake-codex"));
            let mut settings = CodexSettings::new(program);
            settings.environment = vec![("FAKE_CODEX_RUN".into(), "same".into())];
            Arc::new(CodexConnector(settings))
        }
        Kind::Minimal => Arc::new(Minimal {
            sent: Sent::default(),
            policy: harness_api::PromptPolicy::default(),
            supports_fork: false,
            forked: std::sync::Arc::default(),
            rewind_model: None,
            notices: Vec::new(),
            fork_on_commit: None,
            rewind_stage_options: Arc::default(),
            rewind_commit_options: Arc::default(),
            commit_conflicts: Vec::new(),
            released: Arc::default(),
        }),
        Kind::OpenCode => {
            let config = fake_opencode::server::FakeConfig::default();
            return opencode(
                fake_opencode::FakeServer::start(config)
                    .await
                    .expect("the fake opencode server starts"),
            );
        }
    };
    spawn(connector, None)
}

fn opencode(service: fake_opencode::FakeServer) -> Server {
    let endpoint = transport::ServerEndpoint::parse(
        &service.base_url(),
        transport::TransportSecurity::AllowPlaintext,
    )
    .expect("the test endpoint parses");
    let connector = backend_opencode::OpenCodeConnector::shared(
        endpoint,
        None,
        transport::ClientLimits::default(),
    );
    spawn(connector, Some(service))
}

fn spawn(connector: Arc<dyn Connector>, fake: Option<fake_opencode::FakeServer>) -> Server {
    let id = ServerId::new();
    let handle = runtime::spawn(SupervisorConfig {
        server: id,
        connection: ConnectionSpec { connector },
        initial_session: None,
        storage: None,
        residency: Default::default(),
    });
    Server {
        id,
        handle,
        _fake: fake,
    }
}

async fn until(server: &Server, done: impl Fn(&ServerSnapshot) -> bool) -> Arc<ServerSnapshot> {
    let mut updates = server.handle.subscribe();
    let snapshot = tokio::time::timeout(Duration::from_secs(10), updates.wait_for(|s| done(s)))
        .await
        .expect("the state in time")
        .expect("a running supervisor");
    Arc::clone(&snapshot)
}

/// Opens the harness's own session, creating one where the harness can.
async fn open(kind: Kind, server: &Server) -> SessionKey {
    until(server, |s| s.status == ConnectionStatus::Ready).await;
    let session = if matches!(kind, Kind::Minimal) {
        until(server, |s| !s.sessions.is_empty()).await.sessions[0]
            .key
            .clone()
    } else {
        let location = LocationKey::try_new("/work").expect("/work is a valid location key");
        let created = server
            .handle
            .create_session(location, None, None)
            .await
            .expect("the session is created");
        let CreateSessionOutcome::Created { session } = created else {
            panic!("{kind:?}: {created:?}");
        };
        session
    };
    server
        .handle
        .send(ServerCommand::OpenSession(session.clone()))
        .await
        .expect("the open-session command is accepted");
    until(server, |s| {
        s.active.as_ref().is_some_and(|a| a.key == session)
    })
    .await;
    session
}

#[tokio::test]
async fn opencode_goal_actions_require_the_location_command_and_confirm_readback() {
    // A server without the goal plugin answers NotFoundError for /goal. The
    // catalog refresh no longer refuses it up front, so dispatch reaches the
    // server and the NotFoundError maps to the unsupported outcome.
    let without_plugin = opencode(
        fake_opencode::FakeServer::start(fake_opencode::server::FakeConfig {
            goal_command_not_found: true,
            ..fake_opencode::server::FakeConfig::default()
        })
        .await
        .expect("fixture starts"),
    );
    let session = open(Kind::OpenCode, &without_plugin).await;
    let target = without_plugin
        .handle
        .action_target(&session)
        .expect("goal target");
    let outcome = without_plugin
        .handle
        .change_native_goal(target, NativeGoalAction::Clear)
        .await
        .expect("goal command answered");
    assert!(matches!(outcome, CommandOutcome::Rejected { .. }));

    let config = fake_opencode::server::FakeConfig {
        commands: vec![serde_json::json!({ "name": "goal" })],
        goal_commands: true,
        ..fake_opencode::server::FakeConfig::default()
    };
    let server = opencode(
        fake_opencode::FakeServer::start(config)
            .await
            .expect("fixture starts"),
    );
    let session = open(Kind::OpenCode, &server).await;
    let target = server.handle.action_target(&session).expect("goal target");
    let objective = "Check the changes\n日本語".to_owned();
    for (action, status) in [
        (
            NativeGoalAction::Set {
                objective: objective.clone(),
                token_budget: None,
            },
            Some(GoalStatus::Active),
        ),
        (NativeGoalAction::Pause, Some(GoalStatus::Paused)),
        (NativeGoalAction::Resume, Some(GoalStatus::Active)),
        (NativeGoalAction::Clear, None),
    ] {
        let outcome = server
            .handle
            .change_native_goal(target.clone(), action)
            .await
            .expect("goal command answered");
        assert!(matches!(outcome, CommandOutcome::Succeeded), "{outcome:?}");
        until(&server, |snapshot| match (&snapshot.goal, status) {
            (NativeGoalState::Verified(goal), Some(status)) => {
                goal.status == status && goal.objective == objective
            }
            (NativeGoalState::None, None) => true,
            _ => false,
        })
        .await;
    }
}

#[tokio::test]
async fn confirmed_review_keeps_its_target_after_navigation() {
    let server = start(Kind::Codex).await;
    let reviewing = open(Kind::Codex, &server).await;
    let target = server
        .handle
        .action_target(&reviewing)
        .expect("review target");
    let displayed = open(Kind::Codex, &server).await;
    assert_eq!(
        server
            .handle
            .snapshot()
            .capabilities
            .state(Feature::NativeReview),
        Capability::Unproven,
    );
    let outcome = server
        .handle
        .start_confirmed_review(target, NativeReviewTarget::UncommittedChanges)
        .await
        .expect("review command answered");
    assert!(matches!(outcome, CommandOutcome::Succeeded));
    until(&server, |snapshot| {
        snapshot.capabilities.state(Feature::NativeReview) == Capability::Ready
            && snapshot
                .sessions
                .iter()
                .any(|session| session.key == reviewing && session.last_execution.is_some())
            && snapshot
                .active
                .as_ref()
                .is_some_and(|view| view.key == displayed)
    })
    .await;
}

#[tokio::test]
async fn permission_policy_is_reported_only_where_the_harness_has_one() {
    let codex = start(Kind::Codex).await;
    open(Kind::Codex, &codex).await;
    let policy = codex
        .handle
        .permission_policy("/work".into())
        .await
        .unwrap()
        .expect("a Codex policy");
    assert_eq!(policy.approval, harness_api::ApprovalPolicy::OnRequest);
    assert_eq!(policy.sandbox, harness_api::SandboxPolicy::WorkspaceWrite);

    let opened = start(Kind::OpenCode).await;
    open(Kind::OpenCode, &opened).await;
    assert!(
        opened
            .handle
            .permission_policy("/work".into())
            .await
            .unwrap()
            .is_err(),
        "OpenCode reports no approval policy"
    );
}

#[tokio::test]
async fn a_codex_session_policy_is_set_for_the_next_turn_and_reads_back() {
    let codex = start(Kind::Codex).await;
    let session = open(Kind::Codex, &codex).await;
    assert_ne!(
        codex
            .handle
            .snapshot()
            .capabilities
            .state(Feature::PermissionPolicySet),
        Capability::Unsupported
    );
    let target = codex
        .handle
        .action_target(&session)
        .expect("the policy target");
    let policy = harness_api::PermissionPolicy::new(
        harness_api::ApprovalPolicy::Never,
        harness_api::SandboxPolicy::DangerFullAccess,
    );
    let outcome = codex
        .handle
        .session_action(target.clone(), SessionAction::SetPermissionPolicy(policy))
        .await
        .expect("the policy command is answered");
    assert_eq!(outcome, Ok(()));
    codex
        .handle
        .submit_prompt(
            target,
            PromptDraft {
                text: "policy".into(),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("the prompt is accepted");
    until(&codex, |snapshot| {
        snapshot
            .sessions
            .iter()
            .any(|summary| summary.key == session && summary.permission_policy == Some(policy))
            && snapshot.active.as_ref().is_some_and(|view| {
                view.items.iter().any(|item| {
                    item.body
                        .contains("[approval=never sandbox=dangerFullAccess]")
                })
            })
    })
    .await;

    // OpenCode has no such control, and refuses instead of dropping it.
    let opened = start(Kind::OpenCode).await;
    let open_session = open(Kind::OpenCode, &opened).await;
    let target = opened
        .handle
        .action_target(&open_session)
        .expect("the target");
    assert_eq!(
        opened
            .handle
            .snapshot()
            .capabilities
            .state(Feature::PermissionPolicySet),
        Capability::Unsupported
    );
    let outcome = opened
        .handle
        .session_action(target, SessionAction::SetPermissionPolicy(policy))
        .await
        .expect("the command is answered");
    assert!(outcome.is_err(), "{outcome:?}");
}

#[tokio::test]
async fn every_harness_keeps_the_same_contract() {
    for kind in [Kind::OpenCode, Kind::Codex, Kind::Minimal] {
        let first = start(kind).await;
        let second = start(kind).await;
        let first_key = open(kind, &first).await;
        let second_key = open(kind, &second).await;

        // Equal native identities stay on their own server.
        assert_eq!(first_key.session(), second_key.session(), "{kind:?}");
        assert_ne!(first_key, second_key, "{kind:?}");
        for server in [&first, &second] {
            let snapshot = server.handle.snapshot();
            assert!(
                snapshot
                    .sessions
                    .iter()
                    .all(|session| session.key.server() == server.id),
                "{kind:?}"
            );
        }

        // A target belongs to the server that issued it.
        let target = first
            .handle
            .snapshot()
            .active
            .as_ref()
            .unwrap()
            .target
            .clone();
        let draft = || PromptDraft {
            text: "hello".into(),
            ..PromptDraft::default()
        };
        let foreign = second
            .handle
            .submit_prompt(target.clone(), draft())
            .await
            .unwrap();
        assert!(
            format!("{foreign:?}").contains("another server"),
            "{kind:?}: {foreign:?}"
        );

        // Codex reports its permission policy through inspection, so
        // the feature backing that operation is advertised there;
        // harnesses without a policy keep it unsupported.
        let capabilities = first.handle.snapshot().capabilities;
        if matches!(kind, Kind::Codex) {
            assert_ne!(
                capabilities.state(Feature::PermissionPolicy),
                Capability::Unsupported,
                "{kind:?}"
            );
        } else {
            assert_eq!(
                capabilities.state(Feature::PermissionPolicy),
                Capability::Unsupported,
                "{kind:?}"
            );
        }

        // An unsupported action is refused, never reported as done.
        if capabilities.state(Feature::Shell) == Capability::Unsupported {
            let outcome = first
                .handle
                .run_shell(target.clone(), "echo".into())
                .await
                .unwrap();
            assert!(!matches!(outcome, CommandOutcome::Succeeded), "{kind:?}");
        }

        // Its own prompt is admitted.
        let own = first.handle.submit_prompt(target, draft()).await.unwrap();
        let own = format!("{own:?}");
        assert!(
            own.starts_with("Admitted") || own.starts_with("Accepted"),
            "{kind:?}: {own}"
        );
    }
}

#[tokio::test]
async fn equal_ids_on_different_harnesses_stay_apart() {
    let codex = start(Kind::Codex).await;
    let codex_key = open(Kind::Codex, &codex).await;
    let native = codex_key.session().to_string();
    let service = fake_opencode::FakeServer::start(fake_opencode::server::FakeConfig {
        sessions: vec![serde_json::json!({
            "id": native, "projectID": "prj", "title": "opencode twin", "cost": 0,
            "tokens": {"input": 0, "output": 0, "reasoning": 0,
                "cache": {"read": 0, "write": 0}},
            "time": {"created": 1, "updated": 1},
            "location": {"directory": "/work"}
        })],
        ..fake_opencode::server::FakeConfig::default()
    })
    .await
    .unwrap();
    let opencode = opencode(service);
    let twin = SessionKey::new(opencode.id, codex_key.session().clone());
    until(&opencode, |s| s.sessions.iter().any(|x| x.key == twin)).await;

    // Renaming one leaves the other alone.
    let target = codex
        .handle
        .snapshot()
        .active
        .as_ref()
        .unwrap()
        .target
        .clone();
    codex
        .handle
        .rename_session(target, "renamed on codex".into())
        .await
        .unwrap();
    until(&codex, |s| {
        s.sessions.iter().any(|x| x.title == "renamed on codex")
    })
    .await;
    let other = opencode.handle.snapshot();
    assert_eq!(other.sessions.len(), 1);
    assert_eq!(other.sessions[0].title, "opencode twin");
}

#[tokio::test]
async fn a_crashed_codex_is_replaced_by_a_new_connection() {
    let codex = start(Kind::Codex).await;
    open(Kind::Codex, &codex).await;
    let first = codex
        .handle
        .snapshot()
        .active
        .as_ref()
        .unwrap()
        .target
        .clone();
    let draft = PromptDraft {
        text: "CRASH".into(),
        ..PromptDraft::default()
    };
    codex
        .handle
        .submit_prompt(first.clone(), draft)
        .await
        .unwrap();
    until(&codex, |s| {
        s.status == ConnectionStatus::Ready
            && s.active
                .as_ref()
                .is_none_or(|a| a.target.expected_connection() != first.expected_connection())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn both_harnesses_work_at_once_without_crossing() {
    let (codex, opencode) = tokio::join!(start(Kind::Codex), start(Kind::OpenCode));
    let (codex_key, opencode_key) =
        tokio::join!(open(Kind::Codex, &codex), open(Kind::OpenCode, &opencode));
    let send = |server: &Server, text: &str| {
        let handle = server.handle.clone();
        let target = server
            .handle
            .snapshot()
            .active
            .as_ref()
            .unwrap()
            .target
            .clone();
        let draft = PromptDraft {
            text: text.into(),
            ..PromptDraft::default()
        };
        async move { handle.submit_prompt(target, draft).await.unwrap() }
    };
    let (from_codex, from_opencode) =
        tokio::join!(send(&codex, "for codex"), send(&opencode, "for opencode"));
    for outcome in [from_codex, from_opencode] {
        let outcome = format!("{outcome:?}");
        assert!(
            outcome.starts_with("Admitted") || outcome.starts_with("Accepted"),
            "{outcome}"
        );
    }
    for (server, key, foreign) in [
        (&codex, &codex_key, "for opencode"),
        (&opencode, &opencode_key, "for codex"),
    ] {
        let snapshot = server.handle.snapshot();
        assert_eq!(snapshot.status, ConnectionStatus::Ready);
        let active = snapshot.active.as_ref().unwrap();
        assert_eq!(&active.key, key);
        assert!(active.items.iter().all(|item| !item.body.contains(foreign)));
    }
}
