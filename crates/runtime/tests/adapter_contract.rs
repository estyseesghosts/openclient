//! The supervisor against its adapter contract: an adapter that offers only
//! sessions and turns, running beside two OpenCode servers.

use std::sync::Arc;
use std::time::Duration;

use harness_api::Connector;
use harness_api::PromptDraft;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use minimal::Minimal;
use minimal::Sent;
use runtime::Capability;
use runtime::CommandOutcome;
use runtime::ConnectionSpec;
use runtime::ConnectionStatus;
use runtime::Feature;
use runtime::ServerHandle;
use runtime::ServerSnapshot;
use runtime::SupervisorConfig;

#[path = "support/minimal.rs"]
mod minimal;
#[path = "support/wait.rs"]
mod wait;

fn config(server: ServerId, connector: Arc<dyn Connector>) -> SupervisorConfig {
    SupervisorConfig {
        server,
        connection: ConnectionSpec { connector },
        initial_session: Some(key(server)),
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    }
}

fn key(server: ServerId) -> SessionKey {
    SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    )
}

async fn ready_snapshot(handle: &ServerHandle) -> Arc<ServerSnapshot> {
    let mut updates = handle.subscribe();
    wait::wait_watch(
        &mut updates,
        Duration::from_secs(10),
        |snapshot| snapshot.status == ConnectionStatus::Ready && snapshot.active.is_some(),
        |snapshot| {
            format!(
                "no ready snapshot: status={:?} error={:?}",
                snapshot.status, snapshot.last_error
            )
        },
    )
    .await
}

async fn wait_for_last_error(handle: &ServerHandle) -> Arc<ServerSnapshot> {
    let mut updates = handle.subscribe();
    wait::wait_watch(
        &mut updates,
        Duration::from_secs(10),
        |snapshot| snapshot.last_error.is_some(),
        |_| "no last error arrived".to_owned(),
    )
    .await
}

#[tokio::test]
async fn the_harness_hears_when_the_last_reader_leaves_a_session() {
    let server = ServerId::new();
    let released = Arc::new(std::sync::Mutex::new(Vec::new()));
    let handle = runtime::spawn(SupervisorConfig {
        initial_session: None,
        ..config(
            server,
            Arc::new(Minimal {
                sent: Sent::default(),
                policy: harness_api::PromptPolicy::default(),
                supports_fork: false,
                forked: Arc::default(),
                rewind_model: None,
                notices: Vec::new(),
                fork_on_commit: None,
                rewind_stage_options: Arc::default(),
                rewind_commit_options: Arc::default(),
                commit_conflicts: Vec::new(),
                released: Arc::clone(&released),
            }),
        )
    });
    let mut updates = handle.subscribe();
    wait::wait_watch(
        &mut updates,
        Duration::from_secs(10),
        |snapshot| snapshot.status == ConnectionStatus::Ready,
        |_| "never ready".to_owned(),
    )
    .await;
    let first = handle.subscribe_session(key(server)).await.expect("first");
    let second = handle.subscribe_session(key(server)).await.expect("second");

    drop(first);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert!(
        released.lock().expect("released").is_empty(),
        "another reader still shows it"
    );
    drop(second);
    tokio::time::timeout(Duration::from_secs(5), async {
        while released.lock().expect("released").is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the harness is told");
    assert_eq!(
        *released.lock().expect("released"),
        [key(server).session().clone()]
    );
}

#[tokio::test]
async fn a_daemon_error_notice_is_the_last_error_and_a_lesser_one_a_diagnostic() {
    let server = ServerId::new();
    let handle = runtime::spawn(config(
        server,
        Arc::new(Minimal {
            sent: Sent::default(),
            policy: harness_api::PromptPolicy::default(),
            supports_fork: false,
            forked: Arc::default(),
            rewind_model: None,
            notices: vec![
                (
                    harness_api::NoticeSeverity::Info,
                    "older history not shown".to_owned(),
                ),
                (harness_api::NoticeSeverity::Error, "core exited".to_owned()),
            ],
            fork_on_commit: None,
            rewind_stage_options: Arc::default(),
            rewind_commit_options: Arc::default(),
            commit_conflicts: Vec::new(),
            released: Arc::default(),
        }),
    ));

    let snapshot = wait_for_last_error(&handle).await;
    assert_eq!(
        snapshot.last_error.as_deref(),
        Some("core exited"),
        "an error notice must become the connection's last error"
    );
    assert!(
        snapshot.diagnostics.iter().any(|diagnostic| {
            diagnostic.kind == runtime::DiagnosticKind::DaemonNotice
                && diagnostic.text == "older history not shown"
        }),
        "an info notice must stay a benign diagnostic, not an error: {:?}",
        snapshot.diagnostics
    );
}

async fn opencode(title: &str) -> (fake_opencode::FakeServer, ServerHandle, ServerId) {
    let fake = fake_opencode::FakeServer::start(fake_opencode::server::FakeConfig {
        password: Some("test-password".into()),
        sessions: vec![serde_json::json!({
            "id": "ses_shared",
            "projectID": "prj_shared",
            "title": title,
            "cost": 0,
            "tokens": {"input": 0, "output": 0, "reasoning": 0, "cache": {"read": 0, "write": 0}},
            "time": {"created": 1, "updated": 1},
            "location": {"directory": "/work"}
        })],
        ..fake_opencode::server::FakeConfig::default()
    })
    .await
    .expect("fake server");
    let server = ServerId::new();
    let connector = backend_opencode::OpenCodeConnector::shared(
        transport::ServerEndpoint::parse(
            &fake.base_url(),
            transport::TransportSecurity::AllowPlaintext,
        )
        .expect("endpoint"),
        Some(transport::Credential::Basic {
            username: "opencode".into(),
            password: transport::SecretString::new("test-password"),
        }),
        transport::ClientLimits::default(),
    );
    let handle = runtime::spawn(config(server, connector));
    (fake, handle, server)
}

#[tokio::test]
async fn a_minimal_adapter_runs_beside_two_opencode_servers() {
    let (_first_fake, first, first_server) = opencode("first").await;
    let (_second_fake, second, second_server) = opencode("second").await;
    let sent = Sent::default();
    let minimal_server = ServerId::new();
    let minimal = runtime::spawn(config(
        minimal_server,
        Arc::new(Minimal {
            sent: Arc::clone(&sent),
            policy: harness_api::PromptPolicy::default()
                .with_rewind_model(harness_api::RewindModel::ForkCheckpoint),
            supports_fork: false,
            forked: Arc::default(),
            // Deliberately diverges from the policy's ForkCheckpoint:
            // the accessor value is the one the snapshot must publish.
            rewind_model: Some(harness_api::RewindModel::StagedFiles),
            notices: Vec::new(),
            fork_on_commit: None,
            rewind_stage_options: Arc::default(),
            rewind_commit_options: Arc::default(),
            commit_conflicts: Vec::new(),
            released: Arc::default(),
        }),
    ));

    let first_ready = ready_snapshot(&first).await;
    let second_ready = ready_snapshot(&second).await;
    let minimal_ready = ready_snapshot(&minimal).await;

    // Identical native IDs stay on their own server.
    for (snapshot, server, title) in [
        (&first_ready, first_server, "first"),
        (&second_ready, second_server, "second"),
        (&minimal_ready, minimal_server, "minimal"),
    ] {
        assert_eq!(snapshot.sessions.len(), 1);
        assert_eq!(snapshot.sessions[0].key, key(server));
        assert_eq!(snapshot.sessions[0].title, title);
    }
    assert_ne!(
        first_ready.capabilities.state(Feature::Compaction),
        Capability::Unsupported
    );
    assert_ne!(
        first_ready.capabilities.state(Feature::Projects),
        Capability::Unsupported,
        "OpenCode's project inventory is advertised through the capability mask"
    );
    // Each server publishes the prompt policy its own harness reported:
    // OpenCode's URI dialect and staged rewind for the fake OpenCode
    // servers, and the minimal fake's fail-closed default below.
    assert_eq!(
        first_ready.prompt_policy,
        backend_opencode::open_code_prompt_policy()
    );
    assert_eq!(
        first_ready.rewind_model(),
        harness_api::RewindModel::StagedFiles
    );
    assert_eq!(
        first_ready.mention_dialect(),
        harness_api::MentionDialect::OpenCodeUri
    );
    assert_eq!(
        minimal_ready.prompt_policy.mention_dialect,
        harness_api::MentionDialect::PlainText
    );
    // The minimal fake's `rewind_model()` accessor deliberately
    // diverges from its policy's ForkCheckpoint field, and the accessor
    // wins in the published snapshot while the rest of the policy
    // (plain-text dialect) is published as reported.
    assert_eq!(
        minimal_ready.rewind_model(),
        harness_api::RewindModel::StagedFiles
    );
    assert_eq!(
        minimal_ready.prompt_policy,
        harness_api::PromptPolicy::default()
            .with_rewind_model(harness_api::RewindModel::StagedFiles)
    );
    assert_eq!(
        minimal.rewind_model(),
        harness_api::RewindModel::StagedFiles
    );
    for feature in harness_api::FEATURES {
        assert_eq!(
            minimal_ready.capabilities.state(feature),
            Capability::Unsupported,
            "{feature:?}"
        );
    }

    // A target belongs to the server that issued it.
    let target = minimal.action_target(&key(minimal_server)).expect("target");
    assert!(matches!(
        first.compact(target.clone()).await.expect("outcome"),
        CommandOutcome::Stale { .. }
    ));

    // An absent feature is refused with its reason, never reported as success.
    for outcome in [
        minimal.compact(target.clone()).await.expect("outcome"),
        minimal
            .run_shell(target.clone(), "echo".into())
            .await
            .expect("outcome"),
    ] {
        let text = format!("{outcome:?}");
        assert!(!matches!(outcome, CommandOutcome::Succeeded), "{text}");
        assert!(text.contains("does not support"), "{text}");
    }

    // The turn contract still works, and only reaches its own adapter.
    let outcome = minimal
        .submit_prompt(
            target,
            PromptDraft {
                text: "hello".into(),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("submission");
    assert_eq!(*sent.lock().expect("sent"), ["hello"], "{outcome:?}");
}

/// A committed fork-checkpoint rewind names the session it forked, so the
/// caller can land in the fork instead of staying in the source.
#[tokio::test]
async fn a_committed_fork_checkpoint_rewind_names_the_session_it_forked() {
    let server = ServerId::new();
    let forked = SessionId::try_new("ses_rewound").expect("session id");
    let handle = runtime::spawn(config(
        server,
        Arc::new(Minimal {
            sent: Sent::default(),
            policy: harness_api::PromptPolicy::default()
                .with_rewind_model(harness_api::RewindModel::ForkCheckpoint),
            supports_fork: false,
            forked: Arc::default(),
            rewind_model: None,
            notices: Vec::new(),
            fork_on_commit: Some(forked.clone()),
            rewind_stage_options: Arc::default(),
            rewind_commit_options: Arc::default(),
            commit_conflicts: Vec::new(),
            released: Arc::default(),
        }),
    ));
    let ready = ready_snapshot(&handle).await;
    let target = ready
        .active
        .as_ref()
        .expect("active session")
        .target
        .clone();
    let boundary = identity::MessageId::try_new("msg_boundary").expect("message id");

    let staged = handle
        .revert(
            target.clone(),
            runtime::RevertAction::Stage {
                boundary: boundary.clone(),
                options: harness_api::RewindOptions::default(),
            },
        )
        .await
        .expect("stage");
    assert_eq!(staged.command, CommandOutcome::Succeeded);
    assert_eq!(staged.forked, None, "staging never forks");
    assert!(
        staged.conflicts.is_empty(),
        "staging is blocked by no files"
    );

    let committed = handle
        .revert(
            target,
            runtime::RevertAction::Commit {
                boundary,
                options: None,
            },
        )
        .await
        .expect("commit");
    assert_eq!(committed.command, CommandOutcome::Succeeded);
    assert_eq!(
        committed.forked,
        Some(SessionKey::new(server, forked)),
        "the commit must report the fork so the caller can land in it"
    );

    handle
        .send(runtime::ServerCommand::Shutdown)
        .await
        .expect("shutdown");
}

/// A conversation-only rewind reaches the backend as one: the stage
/// records the files mode, and the commit carries it, so the harness
/// forks without restoring files even when conflicts are armed.
#[tokio::test]
async fn a_conversation_only_rewind_reaches_the_backend_as_one() {
    let server = ServerId::new();
    let forked = SessionId::try_new("ses_rewound").expect("session id");
    let stage_options = Arc::default();
    let commit_options = Arc::default();
    let handle = runtime::spawn(config(
        server,
        Arc::new(Minimal {
            sent: Sent::default(),
            policy: harness_api::PromptPolicy::default()
                .with_rewind_model(harness_api::RewindModel::ForkCheckpoint),
            supports_fork: false,
            forked: Arc::default(),
            rewind_model: None,
            notices: Vec::new(),
            fork_on_commit: Some(forked.clone()),
            rewind_stage_options: Arc::clone(&stage_options),
            rewind_commit_options: Arc::clone(&commit_options),
            commit_conflicts: vec!["src/main.rs".to_owned()],
            released: Arc::default(),
        }),
    ));
    let ready = ready_snapshot(&handle).await;
    let target = ready
        .active
        .as_ref()
        .expect("active session")
        .target
        .clone();
    let boundary = identity::MessageId::try_new("msg_boundary").expect("message id");

    let staged = handle
        .revert(
            target.clone(),
            runtime::RevertAction::Stage {
                boundary: boundary.clone(),
                options: harness_api::RewindOptions::conversation_only(),
            },
        )
        .await
        .expect("stage");
    assert_eq!(staged.command, CommandOutcome::Succeeded);

    let committed = handle
        .revert(
            target,
            runtime::RevertAction::Commit {
                boundary,
                options: Some(harness_api::RewindOptions::conversation_only()),
            },
        )
        .await
        .expect("commit");
    assert_eq!(committed.command, CommandOutcome::Succeeded);
    assert_eq!(committed.forked, Some(SessionKey::new(server, forked)));
    assert!(committed.conflicts.is_empty());

    assert_eq!(
        *stage_options.lock().expect("stage options"),
        [harness_api::RewindOptions::conversation_only()],
        "the conversation-only stage reached the backend"
    );
    assert_eq!(
        *commit_options.lock().expect("commit options"),
        [Some(harness_api::RewindOptions::conversation_only())],
        "the conversation-only commit reached the backend"
    );

    handle
        .send(runtime::ServerCommand::Shutdown)
        .await
        .expect("shutdown");
}

/// A commit that stops on changed files reports the blocking files
/// typed on the outcome (the reason stays for display), forks
/// nothing, keeps the stage, and a forced retry then forks.
#[tokio::test]
async fn a_conflicting_commit_reports_typed_files_and_force_retry_forks() {
    let server = ServerId::new();
    let forked = SessionId::try_new("ses_rewound").expect("session id");
    let blocking = vec!["src/main.rs".to_owned(), "src/lib.rs".to_owned()];
    let handle = runtime::spawn(config(
        server,
        Arc::new(Minimal {
            sent: Sent::default(),
            policy: harness_api::PromptPolicy::default()
                .with_rewind_model(harness_api::RewindModel::ForkCheckpoint),
            supports_fork: false,
            forked: Arc::default(),
            rewind_model: None,
            notices: Vec::new(),
            fork_on_commit: Some(forked.clone()),
            rewind_stage_options: Arc::default(),
            rewind_commit_options: Arc::default(),
            commit_conflicts: blocking.clone(),
            released: Arc::default(),
        }),
    ));
    let ready = ready_snapshot(&handle).await;
    let target = ready
        .active
        .as_ref()
        .expect("active session")
        .target
        .clone();
    let boundary = identity::MessageId::try_new("msg_boundary").expect("message id");

    let staged = handle
        .revert(
            target.clone(),
            runtime::RevertAction::Stage {
                boundary: boundary.clone(),
                options: harness_api::RewindOptions::restoring(false),
            },
        )
        .await
        .expect("stage");
    assert_eq!(staged.command, CommandOutcome::Succeeded);

    let refused = handle
        .revert(
            target.clone(),
            runtime::RevertAction::Commit {
                boundary: boundary.clone(),
                options: Some(harness_api::RewindOptions::restoring(false)),
            },
        )
        .await
        .expect("commit");
    assert_eq!(refused.forked, None, "a conflicting commit forks nothing");
    assert_eq!(
        refused.conflicts, blocking,
        "the blocking files travel typed, not only in the reason"
    );
    match &refused.command {
        CommandOutcome::Rejected { reason } => {
            assert!(
                reason.contains("src/main.rs"),
                "the display reason is kept: {reason}"
            );
        }
        other => panic!("expected a rejected conflicting commit, got {other:?}"),
    }

    let forced = handle
        .revert(
            target,
            runtime::RevertAction::Commit {
                boundary,
                options: Some(harness_api::RewindOptions::restoring(true)),
            },
        )
        .await
        .expect("forced commit");
    assert_eq!(forced.command, CommandOutcome::Succeeded);
    assert_eq!(
        forced.forked,
        Some(SessionKey::new(server, forked)),
        "the forced retry forks, from the kept stage"
    );
    assert!(forced.conflicts.is_empty());

    handle
        .send(runtime::ServerCommand::Shutdown)
        .await
        .expect("shutdown");
}

/// With `Feature::Fork` offered, a fork reaches the backend and the
/// requested boundary is the one recorded.
#[tokio::test]
async fn a_fork_with_the_feature_offered_records_the_boundary() {
    let server = ServerId::new();
    let forked = Arc::new(std::sync::Mutex::new(Vec::new()));
    let handle = runtime::spawn(config(
        server,
        Arc::new(Minimal {
            sent: Sent::default(),
            policy: harness_api::PromptPolicy::default(),
            supports_fork: true,
            forked: Arc::clone(&forked),
            rewind_model: None,
            notices: Vec::new(),
            fork_on_commit: None,
            rewind_stage_options: Arc::default(),
            rewind_commit_options: Arc::default(),
            commit_conflicts: Vec::new(),
            released: Arc::default(),
        }),
    ));
    let ready = ready_snapshot(&handle).await;
    let target = ready
        .active
        .as_ref()
        .expect("active session")
        .target
        .clone();
    let boundary = identity::MessageId::try_new("msg_boundary").expect("message id");

    let outcome = handle
        .fork_session(target.clone(), Some(boundary.clone()))
        .await
        .expect("fork");
    assert_eq!(
        outcome,
        runtime::SessionMutationOutcome::Forked {
            session: SessionKey::new(
                server,
                SessionId::try_new("ses_forked").expect("session id")
            )
        }
    );
    assert_eq!(
        *forked.lock().expect("forks"),
        vec![Some(boundary)],
        "the backend recorded the requested boundary"
    );

    let outcome = handle
        .fork_session(target, None)
        .await
        .expect("full-history fork");
    assert!(matches!(
        outcome,
        runtime::SessionMutationOutcome::Forked { .. }
    ));
    assert_eq!(
        *forked.lock().expect("forks"),
        vec![
            Some(identity::MessageId::try_new("msg_boundary").expect("message id")),
            None
        ],
        "a missing boundary forks the full history"
    );

    handle
        .send(runtime::ServerCommand::Shutdown)
        .await
        .expect("shutdown");
}
