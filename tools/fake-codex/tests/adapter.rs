//! The Codex adapter against a real child process speaking the pinned contract.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use backend_codex::CodexConnector;
use backend_codex::CodexSettings;
use harness_api::Connection;
use harness_api::Connector;
use harness_api::ConversationChange;
use harness_api::ConversationEntry;
use harness_api::EntryContent;
use harness_api::ErrorKind;
use harness_api::EventSource;
use harness_api::HistoryQuery;
use harness_api::HistoryRecord;
use harness_api::NativeGoal;
use harness_api::NativeGoalAction;
use harness_api::NativeGoalStatus;
use harness_api::NativeReviewTarget;
use harness_api::NewSession;
use harness_api::PageOrder;
use harness_api::PermissionReply;
use harness_api::PromptDraft;
use harness_api::ServerChange;
use harness_api::ServerEvent;
use harness_api::SessionFilter;
use harness_api::SkillScope;
use harness_api::SkillSelector;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::LocationKey;
use identity::OperationTarget;
use identity::ProjectId;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;

fn connect(environment: &[(&str, &str)]) -> (ServerId, Arc<dyn Connection>) {
    let mut settings = CodexSettings::new(PathBuf::from(env!("CARGO_BIN_EXE_fake-codex")));
    settings.environment = environment
        .iter()
        .map(|(key, value)| (key.into(), value.into()))
        .collect();
    let server = ServerId::new();
    let connection = CodexConnector(settings)
        .connect(server, ConnectionEpoch::new(1))
        .expect("the fake codex connection is accepted");
    (server, connection)
}

struct Fixture {
    connection: Arc<dyn Connection>,
    events: Box<dyn EventSource>,
    key: SessionKey,
    target: OperationTarget,
}

async fn session() -> Fixture {
    session_with_environment(&[]).await
}

async fn session_with_environment(environment: &[(&str, &str)]) -> Fixture {
    let (server, connection) = connect(environment);
    connection
        .info()
        .await
        .expect("info is available from a live connection");
    let events = connection.events().await.expect("the event stream opens");
    let new = NewSession {
        directory: LocationKey::try_new("/work").expect("/work is a valid location key"),
        model: None,
        agent: None,
        policy: None,
        title: Some("title".into()),
    };
    let record = connection
        .create_session(&new)
        .await
        .expect("the session is created");
    let key = SessionKey::new(server, record.id);
    let target = OperationTarget::new(
        key.clone(),
        BindingRevision::new(1),
        ConnectionEpoch::new(1),
    );
    Fixture {
        connection,
        events,
        key,
        target,
    }
}

fn draft(text: &str) -> PromptDraft {
    PromptDraft {
        text: text.into(),
        delivery: None,
        files: Vec::new(),
        agents: Vec::new(),
        resume: None,
    }
}

impl Fixture {
    async fn send(&self, text: &str) {
        self.connection
            .send_prompt(&self.target, &draft(text))
            .await
            .expect("the prompt is accepted");
    }

    async fn until(&mut self, done: impl Fn(&ServerChange) -> bool) -> Vec<ServerEvent> {
        let mut seen = Vec::new();
        loop {
            let event = tokio::time::timeout(Duration::from_secs(10), self.events.next())
                .await
                .expect("an event in time")
                .expect("an open stream")
                .expect("a healthy stream");
            let last = done(&event.change);
            seen.push(event);
            if last {
                return seen;
            }
        }
    }

    async fn idle(&mut self) -> Vec<ServerEvent> {
        self.until(|change| matches!(change, ServerChange::SessionIdle { .. }))
            .await
    }

    /// Stored entries, oldest first.
    async fn history(&self) -> Vec<ConversationEntry> {
        let page = self
            .connection
            .history(&self.key, &HistoryQuery::default())
            .await
            .expect("history is readable");
        let mut entries: Vec<_> = page
            .records
            .into_iter()
            .filter_map(|record| match record {
                HistoryRecord::Entry(entry) => Some(*entry),
                HistoryRecord::Diagnostic(_) => None,
            })
            .collect();
        entries.reverse();
        entries
    }
}

/// The entries a transcript ends up with after the live changes.
fn streamed(events: &[ServerEvent]) -> Vec<ConversationEntry> {
    let mut entries: Vec<ConversationEntry> = Vec::new();
    for event in events {
        let Some(update) = &event.content else {
            continue;
        };
        let Ok(Some(event)) = &update.event else {
            panic!("a translated change");
        };
        let (ConversationChange::EntryStarted(entry) | ConversationChange::EntryReplaced(entry)) =
            event.change()
        else {
            continue;
        };
        match entries.iter_mut().find(|old| old.item() == entry.item()) {
            Some(old) => *old = entry.clone(),
            None => entries.push(entry.clone()),
        }
    }
    entries
}

fn answers(entries: &[ConversationEntry]) -> String {
    format!(
        "{:?}",
        entries.iter().map(|e| &e.content).collect::<Vec<_>>()
    )
}

#[tokio::test]
async fn a_streamed_turn_equals_its_history() {
    let mut fixture = session().await;
    assert!(fixture.history().await.is_empty());
    let unused = fixture
        .connection
        .list_sessions(&SessionFilter::default())
        .await
        .unwrap();
    assert_eq!(unused.sessions.len(), 1, "an unused session stays listed");

    fixture.send("hello there").await;
    let events = fixture.idle().await;
    let deltas = events
        .iter()
        .filter(|event| event.content.as_ref().is_some_and(|c| c.streamed))
        .count();
    assert_eq!(deltas, 3);
    let stored = fixture.history().await;
    assert_eq!(streamed(&events), stored);
    assert!(matches!(
        stored.last().unwrap().content,
        EntryContent::Idle { .. }
    ));
    assert!(answers(&stored).contains("echo: hello there"));
}

#[tokio::test]
async fn an_approval_waits_for_the_person_and_carries_their_decision() {
    let mut fixture = session().await;
    fixture.send("ASK").await;
    let events = fixture
        .until(|change| matches!(change, ServerChange::PermissionAsked(_)))
        .await;
    let Some(ServerChange::PermissionAsked(request)) = events.last().map(|e| &e.change) else {
        panic!("expected a permission request");
    };
    assert_eq!(
        request.decisions,
        [PermissionReply::Once, PermissionReply::Reject]
    );
    let connection = Arc::clone(&fixture.connection);
    let interactions = connection.interactions();
    assert!(interactions
        .reply_permission(&fixture.target, &request.id, PermissionReply::Always)
        .await
        .is_err());
    assert_eq!(
        interactions.permissions(&fixture.key).await.unwrap().len(),
        1
    );
    interactions
        .reply_permission(&fixture.target, &request.id, PermissionReply::Reject)
        .await
        .unwrap();
    fixture.idle().await;
    assert!(answers(&fixture.history().await).contains("cancel"));
    assert!(interactions
        .permissions(&fixture.key)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn disconnect_after_reply_without_owning_thread_confirmation_is_unknown() {
    let mut fixture = session_with_environment(&[("FAKE_CODEX_DROP_AFTER_REPLY", "1")]).await;
    fixture.send("ASK").await;
    let events = fixture
        .until(|change| matches!(change, ServerChange::PermissionAsked(_)))
        .await;
    let Some(ServerChange::PermissionAsked(request)) = events.last().map(|event| &event.change)
    else {
        panic!("expected a permission request");
    };
    let reply = fixture.connection.interactions().reply_permission(
        &fixture.target,
        &request.id,
        PermissionReply::Reject,
    );
    let error = tokio::time::timeout(Duration::from_secs(5), reply)
        .await
        .expect("disconnect resolves the local wait")
        .unwrap_err();
    assert_eq!(error.kind, ErrorKind::Unknown);
}

#[tokio::test]
async fn an_unsupported_server_request_is_refused() {
    let mut fixture = session().await;
    fixture.send("STRANGE").await;
    fixture.idle().await;
    assert!(answers(&fixture.history().await).contains("refused -32601"));
}

#[tokio::test]
async fn a_running_turn_is_steered_then_interrupted() {
    let mut fixture = session().await;
    assert!(!fixture.connection.interrupt(&fixture.key).await.unwrap());
    fixture.send("SLOW").await;
    let queued = PromptDraft {
        delivery: Some(harness_api::Delivery::Queue),
        ..draft("later")
    };
    let error = fixture
        .connection
        .send_prompt(&fixture.target, &queued)
        .await
        .unwrap_err();
    assert_eq!(error.kind, ErrorKind::Busy);
    fixture.send("also this").await;
    assert!(fixture.connection.interrupt(&fixture.key).await.unwrap());
    fixture.idle().await;
    let stored = fixture.history().await;
    assert!(answers(&stored).contains("also this"));
    assert!(answers(&stored).contains("Interrupted"));
}

#[tokio::test]
async fn an_existing_thread_recovers_its_turn_before_a_mutation() {
    let (server, connection) = connect(&[("FAKE_CODEX_EXISTING_TURN", "1")]);
    let key = SessionKey::new(server, SessionId::try_new("existing-thread").unwrap());
    let target = OperationTarget::new(
        key.clone(),
        BindingRevision::new(1),
        ConnectionEpoch::new(1),
    );
    let steer = PromptDraft {
        delivery: Some(harness_api::Delivery::Steer),
        ..draft("continue the existing turn")
    };
    connection.send_prompt(&target, &steer).await.unwrap();
    assert!(connection.interrupt(&key).await.unwrap());
}

#[tokio::test]
async fn a_busy_thread_without_a_turn_id_refuses_prompt_and_interrupt() {
    let (server, connection) = connect(&[
        ("FAKE_CODEX_EXISTING_TURN", "1"),
        ("FAKE_CODEX_HIDE_TURNS", "1"),
    ]);
    let key = SessionKey::new(server, SessionId::try_new("existing-thread").unwrap());
    let target = OperationTarget::new(
        key.clone(),
        BindingRevision::new(1),
        ConnectionEpoch::new(1),
    );
    let error = connection
        .send_prompt(&target, &draft("wait"))
        .await
        .unwrap_err();
    assert_eq!(error.kind, ErrorKind::Busy);
    assert_eq!(
        connection.interrupt(&key).await.unwrap_err().kind,
        ErrorKind::Busy
    );
}

#[tokio::test]
async fn a_stale_target_is_not_sent() {
    let fixture = session().await;
    let stale = OperationTarget::new(
        fixture.key.clone(),
        BindingRevision::new(1),
        ConnectionEpoch::new(0),
    );
    let error = fixture
        .connection
        .send_prompt(&stale, &draft("no"))
        .await
        .unwrap_err();
    assert_eq!(error.kind, ErrorKind::Conflict);
}

#[tokio::test]
async fn codex_reviews_explicit_changes_without_admitting_a_prompt() {
    let mut fixture = session().await;
    let result = fixture
        .connection
        .management()
        .start_review(
            &fixture.target,
            &NativeReviewTarget::BaseBranch("missing".into()),
        )
        .await;
    assert_eq!(result.unwrap_err().kind, ErrorKind::InvalidRequest);

    fixture
        .connection
        .management()
        .start_review(&fixture.target, &NativeReviewTarget::UncommittedChanges)
        .await
        .expect("explicit review is admitted");
    fixture.idle().await;
    assert!(fixture
        .history()
        .await
        .iter()
        .all(|entry| !matches!(entry.content, EntryContent::User { .. })));
}

#[tokio::test]
async fn codex_child_catalog_preserves_exact_parent_across_empty_pages() {
    let fixture = session_with_environment(&[("FAKE_CODEX_CHILD_CATALOG", "1")]).await;
    let mut filter = SessionFilter {
        parent: Some(fixture.key.session().clone()),
        ..SessionFilter::default()
    };
    let first = fixture.connection.list_sessions(&filter).await.unwrap();
    assert!(first.sessions.is_empty());
    assert!(first.next.is_some());
    filter.cursor = first.next;
    let second = fixture.connection.list_sessions(&filter).await.unwrap();
    let [child] = second.sessions.as_slice() else {
        panic!("expected one child");
    };
    assert_eq!(child.id.as_str(), "fixture-child");
    assert_eq!(child.parent.as_ref(), Some(fixture.key.session()));
}

#[tokio::test]
async fn codex_native_goal_actions_return_authoritative_token_progress() {
    let mut fixture = session().await;
    let inspection = fixture.connection.inspection();
    assert_eq!(
        inspection.native_goal(&fixture.key, "/work").await.unwrap(),
        None
    );
    let action = NativeGoalAction::Set {
        objective: "Check the test suite".into(),
        token_budget: Some(500),
    };
    let goal = inspection
        .change_native_goal(&fixture.target, &action)
        .await
        .unwrap();
    assert!(matches!(
        goal,
        Some(NativeGoal::Tokens {
            status: NativeGoalStatus::Active,
            token_budget: Some(500),
            tokens_used: 24,
            time_used_seconds: 3,
            ..
        })
    ));
    for (action, status) in [
        (NativeGoalAction::Pause, NativeGoalStatus::Paused),
        (NativeGoalAction::Resume, NativeGoalStatus::Active),
    ] {
        let changed = inspection
            .change_native_goal(&fixture.target, &action)
            .await
            .unwrap();
        assert!(
            matches!(changed, Some(NativeGoal::Tokens { status: actual, .. }) if actual == status)
        );
        assert_eq!(
            inspection.native_goal(&fixture.key, "/work").await.unwrap(),
            changed
        );
    }
    assert_eq!(
        inspection
            .change_native_goal(&fixture.target, &NativeGoalAction::Clear)
            .await
            .unwrap(),
        None
    );
    let statuses = tokio::time::timeout(Duration::from_secs(10), async {
        let mut statuses = Vec::new();
        while let Some(event) = fixture.events.next().await {
            let event = event.expect("goal stream stays connected");
            if let ServerChange::NativeGoalChanged { session, goal } = event.change {
                assert_eq!(&session, fixture.key.session());
                match goal {
                    Some(NativeGoal::Tokens { status, .. }) => statuses.push(status),
                    Some(other) => panic!("unexpected goal: {other:?}"),
                    None => return statuses,
                }
            }
        }
        panic!("goal stream ended before goal was cleared");
    })
    .await
    .expect("server notifies goal changes");
    assert_eq!(
        statuses,
        [
            NativeGoalStatus::Active,
            NativeGoalStatus::Paused,
            NativeGoalStatus::Active,
        ]
    );
}

#[tokio::test]
async fn a_dead_process_ends_the_stream() {
    let mut fixture = session().await;
    drop(
        fixture
            .connection
            .send_prompt(&fixture.target, &draft("CRASH"))
            .await,
    );
    let ended = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(event) = fixture.events.next().await {
            if let Err(error) = event {
                return Some(error.kind);
            }
        }
        None
    })
    .await
    .expect("the stream ends");
    assert_eq!(ended, Some(ErrorKind::Transport));
}

#[tokio::test]
async fn readiness_failures_are_typed() {
    let (_, signed_out) = connect(&[("FAKE_CODEX_SIGNED_OUT", "1")]);
    let error = signed_out.info().await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Unauthorized);
    assert!(error
        .message
        .starts_with(backend_codex::NEEDS_EXTERNAL_SETUP));
}

#[tokio::test]
async fn two_profiles_never_share_a_session() {
    let first = session().await;
    let second = session().await;
    assert_ne!(first.key.server(), second.key.server());
    assert!(second.connection.session(&first.key).await.is_err());
}

#[tokio::test]
async fn a_new_thread_keeps_the_requested_working_directory_and_one_initial_prompt() {
    let (server, connection) = connect(&[]);
    connection.info().await.unwrap();
    let new = NewSession {
        directory: LocationKey::try_new("D:\\work\\nested").unwrap(),
        model: None,
        agent: None,
        policy: None,
        title: None,
    };
    let record = connection.create_session(&new).await.unwrap();
    assert_eq!(record.directory, "D:\\work\\nested");
    let key = SessionKey::new(server, record.id.clone());

    // Creating a thread does not by itself send a turn.
    assert!(connection
        .history(&key, &HistoryQuery::default())
        .await
        .unwrap()
        .records
        .is_empty());
}

#[tokio::test]
async fn a_0173_release_keeps_the_tested_request_and_event_surface() {
    let mut fixture = session_with_environment(&[("FAKE_CODEX_VERSION", "0.173.0")]).await;
    assert_eq!(fixture.connection.info().await.unwrap().version, "0.173.0");
    assert!(fixture.connection.supports(harness_api::Feature::Goals));
    assert!(fixture
        .connection
        .supports(harness_api::Feature::NativeReview));

    fixture.send("hello 0.173").await;
    let events = fixture.idle().await;
    assert!(answers(&streamed(&events)).contains("hello 0.173"));

    let action = NativeGoalAction::Set {
        objective: "ship the release".into(),
        token_budget: Some(100),
    };
    let goal = fixture
        .connection
        .inspection()
        .change_native_goal(&fixture.target, &action)
        .await
        .unwrap();
    assert!(matches!(goal, Some(NativeGoal::Tokens { .. })));
}

#[tokio::test]
async fn a_named_preview_is_accepted_and_an_unnamed_one_is_probed() {
    let fixture = session_with_environment(&[("FAKE_CODEX_VERSION", "0.173.0-alpha.4.1")]).await;
    assert_eq!(
        fixture.connection.info().await.unwrap().version,
        "0.173.0-alpha.4.1"
    );
    // Not in the profile table, so it attaches only after the live checks.
    let (_, unverified) = connect(&[("FAKE_CODEX_VERSION", "0.173.0-alpha.1")]);
    assert_eq!(unverified.info().await.unwrap().version, "0.173.0-alpha.1");
}

#[tokio::test]
async fn a_0179_release_is_accepted_with_its_profile_flags() {
    let mut fixture = session_with_environment(&[("FAKE_CODEX_VERSION", "0.179.0")]).await;
    assert_eq!(fixture.connection.info().await.unwrap().version, "0.179.0");
    assert!(fixture.connection.supports(harness_api::Feature::Goals));
    assert!(fixture
        .connection
        .supports(harness_api::Feature::NativeReview));

    fixture.send("hello 0.179").await;
    let events = fixture.idle().await;
    assert!(answers(&streamed(&events)).contains("hello 0.179"));
}

#[tokio::test]
async fn an_unverified_release_attaches_after_essentials_with_probed_capabilities() {
    let mut fixture = session_with_environment(&[("FAKE_CODEX_VERSION", "0.180.0")]).await;
    assert_eq!(fixture.connection.info().await.unwrap().version, "0.180.0");
    assert!(fixture.connection.supports(harness_api::Feature::Goals));
    assert!(
        !fixture
            .connection
            .supports(harness_api::Feature::NativeReview),
        "an unknown release cannot prove a review probe is free of effects"
    );

    fixture.send("hello 0.180").await;
    let events = fixture.idle().await;
    assert!(answers(&streamed(&events)).contains("hello 0.180"));
}

#[tokio::test]
async fn an_unverified_release_without_the_optional_contracts_keeps_them_off() {
    let fixture = session_with_environment(&[
        ("FAKE_CODEX_VERSION", "0.180.0"),
        ("FAKE_CODEX_GOALS_UNSUPPORTED", "1"),
        ("FAKE_CODEX_REVIEW_UNSUPPORTED", "1"),
    ])
    .await;
    assert!(!fixture.connection.supports(harness_api::Feature::Goals));
    assert!(!fixture
        .connection
        .supports(harness_api::Feature::NativeReview));

    // A goal answer that exists but does not decode also leaves goals off.
    let malformed = session_with_environment(&[
        ("FAKE_CODEX_VERSION", "0.180.0"),
        ("FAKE_CODEX_EXISTING_TURN", "1"),
        ("FAKE_CODEX_GOAL_MALFORMED", "1"),
    ])
    .await;
    assert!(!malformed.connection.supports(harness_api::Feature::Goals));
    assert!(!malformed
        .connection
        .supports(harness_api::Feature::NativeReview));
}

#[tokio::test]
async fn connecting_to_an_unknown_release_sends_no_effectful_method() {
    let directory = tempfile::tempdir().expect("temp dir");
    let log = directory.path().join("methods.jsonl");
    let (_, connection) = connect(&[
        ("FAKE_CODEX_VERSION", "0.180.0"),
        ("FAKE_CODEX_EXISTING_TURN", "1"),
        ("FAKE_CODEX_METHOD_LOG", log.to_str().expect("utf-8 path")),
    ]);
    assert_eq!(connection.info().await.unwrap().version, "0.180.0");
    assert!(!connection.supports(harness_api::Feature::NativeReview));

    let contents = std::fs::read_to_string(&log).expect("the fake recorded its methods");
    let received: Vec<serde_json::Value> = contents
        .lines()
        .map(|line| serde_json::from_str(line).expect("one recorded message"))
        .collect();
    let methods: Vec<&str> = received
        .iter()
        .filter_map(|message| message["method"].as_str())
        .collect();
    for method in &methods {
        assert!(
            matches!(
                *method,
                "initialize"
                    | "initialized"
                    | "account/read"
                    | "thread/list"
                    | "thread/goal/get"
                    | "skills/list"
            ),
            "connecting sent an effectful method {method}: {contents}"
        );
    }
    assert!(
        !methods.contains(&"review/start"),
        "connecting must not probe review/start: {contents}"
    );
    for required in ["initialize", "account/read", "thread/list", "skills/list"] {
        assert!(
            methods.contains(&required),
            "the fake did not receive {required}: {contents}"
        );
    }
}

#[tokio::test]
async fn broken_essentials_name_the_release_and_the_expectation() {
    for (knob, expected) in [
        ("FAKE_CODEX_INIT_MALFORMED", "malformed initialize response"),
        (
            "FAKE_CODEX_ACCOUNT_FAILS",
            "0.180.0 did not answer a usable account read",
        ),
        (
            "FAKE_CODEX_THREAD_LIST_FAILS",
            "0.180.0 did not answer a usable thread list",
        ),
        (
            "FAKE_CODEX_THREAD_LIST_MALFORMED",
            "0.180.0 did not answer a usable thread list",
        ),
    ] {
        let (_, connection) = connect(&[("FAKE_CODEX_VERSION", "0.180.0"), (knob, "1")]);
        let error = connection.info().await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::Incompatible, "{knob}");
        assert!(
            error.message.contains(expected),
            "{knob}: {}",
            error.message
        );
    }
}

#[tokio::test]
async fn a_provider_without_authentication_is_ready() {
    let (_, custom) = connect(&[("FAKE_CODEX_CUSTOM_PROVIDER", "1")]);
    assert_eq!(custom.info().await.unwrap().version, "0.168.0");
}

#[tokio::test]
async fn a_missing_executable_is_not_reported_as_offline() {
    let missing = std::env::temp_dir().join("sandcat-no-such-codex");
    let connection = CodexConnector(CodexSettings::new(missing))
        .connect(ServerId::new(), ConnectionEpoch::new(1))
        .unwrap();
    assert_eq!(
        connection.info().await.unwrap_err().kind,
        ErrorKind::Incompatible
    );
}

#[tokio::test]
async fn an_archived_session_reads_as_archived() {
    let fixture = session().await;
    fixture
        .connection
        .management()
        .update_session(&fixture.target, None, Some(true))
        .await
        .unwrap();
    let record = fixture.connection.session(&fixture.key).await.unwrap();
    assert!(record.archived);
}

#[tokio::test]
async fn the_archived_filter_chooses_the_bucket_and_cursors_stay_opaque() {
    let (server, connection) = connect(&[("FAKE_CODEX_EXISTING_TURN", "1")]);
    let key = SessionKey::new(server, SessionId::try_new("existing-thread").unwrap());
    let target = OperationTarget::new(key, BindingRevision::new(1), ConnectionEpoch::new(1));

    let active = connection
        .list_sessions(&SessionFilter::default())
        .await
        .unwrap();
    assert_eq!(active.sessions.len(), 1);
    assert_eq!(active.next, None);

    connection
        .management()
        .update_session(&target, None, Some(true))
        .await
        .unwrap();

    let active = connection
        .list_sessions(&SessionFilter::default())
        .await
        .unwrap();
    assert!(
        active.sessions.is_empty(),
        "archived rows stay hidden by default"
    );
    assert_eq!(active.next, None, "no synthetic archived bucket cursor");

    let archived = connection
        .list_sessions(&SessionFilter {
            archived: Some(true),
            ..SessionFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(archived.sessions.len(), 1);
    assert!(archived.sessions[0].archived);
    assert_eq!(archived.next, None, "the server cursor is passed through");
}

#[tokio::test]
async fn codex_refuses_session_filters_it_does_not_map() {
    let fixture = session().await;
    let refused = [
        SessionFilter {
            search: Some("needle".into()),
            ..SessionFilter::default()
        },
        SessionFilter {
            directory: Some("/work".into()),
            ..SessionFilter::default()
        },
        SessionFilter {
            project: Some(ProjectId::try_new("prj_one").expect("project id")),
            ..SessionFilter::default()
        },
        SessionFilter {
            order: Some(PageOrder::Ascending),
            ..SessionFilter::default()
        },
    ];
    for filter in refused {
        let error = fixture
            .connection
            .list_sessions(&filter)
            .await
            .expect_err("this adapter does not send the filter");
        assert_eq!(error.kind, ErrorKind::Incompatible);
    }
}

#[tokio::test]
async fn a_plan_and_diff_carry_their_turn() {
    let mut fixture = session().await;
    fixture.send("PLAN").await;
    let events = fixture.idle().await;
    let plan = events.iter().find_map(|event| match &event.change {
        ServerChange::TurnPlan { turn, steps, .. } => Some((turn.clone(), steps.len())),
        _ => None,
    });
    let diff = events.iter().find_map(|event| match &event.change {
        ServerChange::TurnDiff { turn, diff, .. } => Some((turn.clone(), diff.clone())),
        _ => None,
    });
    let (planned, steps) = plan.expect("a plan");
    let (changed, text) = diff.expect("a diff");
    assert_eq!((steps, text.as_str()), (1, "+one"));
    assert_eq!(planned, changed);
}

/// Message identities of the user rows, oldest first.
fn user_messages(entries: &[ConversationEntry]) -> Vec<identity::MessageId> {
    entries
        .iter()
        .filter(|entry| matches!(entry.content, EntryContent::User { .. }))
        .filter_map(ConversationEntry::message)
        .map(|message| identity::MessageId::try_new(message.native()).expect("a message id"))
        .collect()
}

#[tokio::test]
async fn the_session_diff_aggregates_every_turn_in_its_range() {
    let mut fixture = session().await;
    fixture.send("EDIT one").await;
    fixture.idle().await;
    fixture.send("EDIT two").await;
    fixture.idle().await;
    let users = user_messages(&fixture.history().await);
    assert_eq!(users.len(), 2);

    let both = fixture
        .connection
        .inspection()
        .diff(&fixture.key, Some(&users[0]), None, None)
        .await
        .expect("both turns");
    assert_eq!(both.len(), 2, "one file per turn: {both:?}");

    let second = fixture
        .connection
        .inspection()
        .diff(&fixture.key, Some(&users[1]), None, None)
        .await
        .expect("the second turn only");
    assert_eq!(second.len(), 1);
    assert_ne!(second[0].file, both[0].file);

    let first = fixture
        .connection
        .inspection()
        .diff(&fixture.key, Some(&users[0]), Some(&users[0]), None)
        .await
        .expect("the first turn only");
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].file, both[0].file);
    // The started item and its completion are one report, not two.
    assert_eq!(first[0].additions, 1);
    assert_eq!(first[0].deletions, 1);
}

#[tokio::test]
async fn a_live_turn_diff_replaces_its_item_report() {
    let mut fixture = session().await;
    fixture.send("EDIT LIVEDIFF").await;
    fixture.idle().await;
    let users = user_messages(&fixture.history().await);
    let files = fixture
        .connection
        .inspection()
        .diff(&fixture.key, Some(&users[0]), None, None)
        .await
        .expect("the live aggregate");
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].file, "src/live.rs");
    assert_eq!(files[0].additions, 1);
    assert_eq!(files[0].deletions, 1);
}

#[tokio::test]
async fn an_empty_turn_diff_is_an_answer_not_a_missing_one() {
    let mut fixture = session().await;
    fixture.send("EMPTYDIFF").await;
    fixture.idle().await;
    fixture.send("nothing to change").await;
    fixture.idle().await;
    let users = user_messages(&fixture.history().await);
    for user in &users {
        let files = fixture
            .connection
            .inspection()
            .diff(&fixture.key, Some(user), Some(user), None)
            .await
            .expect("an empty diff is still an answer");
        assert!(files.is_empty());
    }
}

#[tokio::test]
async fn a_turn_with_no_report_is_refused() {
    let mut fixture = session().await;
    fixture.send("SLOW").await;
    fixture
        .until(|change| matches!(change, ServerChange::Other))
        .await;
    let users = user_messages(&fixture.history().await);
    let error = fixture
        .connection
        .inspection()
        .diff(&fixture.key, Some(&users[0]), None, None)
        .await
        .expect_err("a running turn with nothing yet has no diff");
    assert_eq!(error.kind, ErrorKind::Incompatible);
    assert!(error.message.contains("no diff was reported"), "{error}");
}

#[tokio::test]
async fn a_context_request_is_refused_rather_than_ignored() {
    let fixture = session().await;
    let error = fixture
        .connection
        .inspection()
        .diff(&fixture.key, None, None, Some(3))
        .await
        .expect_err("Codex cannot re-cut a patch");
    assert_eq!(error.kind, ErrorKind::Incompatible);
    assert!(error.message.contains("context"), "{error}");
}

#[tokio::test]
async fn a_0166_profile_refuses_absent_goals_and_keeps_the_diff() {
    let fixture = session_with_environment(&[("FAKE_CODEX_VERSION", "0.166.0")]).await;
    assert!(!fixture.connection.supports(harness_api::Feature::Goals));
    assert!(!fixture
        .connection
        .supports(harness_api::Feature::NativeReview));
    // The diff reads core turn items, which the profile does not mark absent.
    assert!(fixture.connection.supports(harness_api::Feature::Diff));
}

#[tokio::test]
async fn reverting_drops_the_named_turn_and_later_ones() {
    let mut fixture = session().await;
    fixture.send("one").await;
    fixture.idle().await;
    let first = fixture.history().await.len();
    fixture.send("two").await;
    fixture.idle().await;
    let entries = fixture.history().await;
    let second = identity::MessageId::try_new(entries[first].message().unwrap().native()).unwrap();
    fixture
        .connection
        .management()
        .revert_history(&fixture.target, &second)
        .await
        .unwrap();
    assert_eq!(fixture.history().await.len(), first);
}

#[tokio::test]
async fn reverting_a_turn_leaves_the_working_tree_untouched() {
    let directory = tempfile::tempdir().expect("temp directory");
    let marker = directory.path().join("marker.txt");
    std::fs::write(&marker, "before").expect("marker is written");

    let (server, connection) = connect(&[]);
    connection.info().await.expect("info is available");
    let events = connection.events().await.expect("the event stream opens");
    let directory_key =
        LocationKey::try_new(directory.path().to_str().expect("utf-8 path")).expect("location");
    let record = connection
        .create_session(&NewSession {
            directory: directory_key,
            model: None,
            agent: None,
            policy: None,
            title: Some("files".into()),
        })
        .await
        .expect("the session is created");
    let key = SessionKey::new(server, record.id);
    let target = OperationTarget::new(
        key.clone(),
        BindingRevision::new(1),
        ConnectionEpoch::new(1),
    );
    let mut fixture = Fixture {
        connection,
        events,
        key,
        target,
    };
    fixture.send("one").await;
    fixture.idle().await;
    let first = fixture.history().await.len();
    fixture.send("two").await;
    fixture.idle().await;
    let entries = fixture.history().await;
    let second = identity::MessageId::try_new(entries[first].message().unwrap().native()).unwrap();
    fixture
        .connection
        .management()
        .revert_history(&fixture.target, &second)
        .await
        .unwrap();
    assert_eq!(fixture.history().await.len(), first);
    assert_eq!(
        std::fs::read_to_string(&marker).expect("marker still reads"),
        "before",
        "a conversation revert never rewrites a file"
    );
    let names: Vec<String> = std::fs::read_dir(directory.path())
        .expect("directory reads")
        .map(|entry| {
            entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    assert_eq!(names, ["marker.txt"], "the revert created no file");
}

#[tokio::test]
async fn only_reported_usage_windows_are_returned() {
    let fixture = session().await;
    let limits = fixture
        .connection
        .inspection()
        .usage_limits("/work")
        .await
        .unwrap()
        .expect("a report, even without a location");
    // The regression: the mapped values are the ones Codex reported before the
    // report grew a location and generic meters.
    assert_eq!(limits.location, None);
    assert_eq!(limits.accounts.len(), 1);
    assert_eq!(limits.accounts[0].meters.len(), 1);
    assert_eq!(limits.accounts[0].meters[0].kind, "primary");
    assert_eq!(limits.accounts[0].meters[0].used_percent, Some(42.0));
    assert_eq!(limits.accounts[0].meters[0].window_minutes, Some(300));
}

#[tokio::test]
async fn the_permission_policy_is_read_without_guessing_or_changing_it() {
    let fixture = session_with_environment(&[
        ("FAKE_CODEX_APPROVAL_POLICY", "untrusted"),
        ("FAKE_CODEX_SANDBOX_MODE", "read-only"),
    ])
    .await;
    let policy = fixture
        .connection
        .inspection()
        .permission_policy("/work")
        .await
        .unwrap();
    assert_eq!(policy.approval, harness_api::ApprovalPolicy::Untrusted);
    assert_eq!(policy.sandbox, harness_api::SandboxPolicy::ReadOnly);

    let future = session_with_environment(&[
        ("FAKE_CODEX_APPROVAL_POLICY", "when-asked"),
        ("FAKE_CODEX_SANDBOX_MODE", "container"),
    ])
    .await;
    let unknown = future
        .connection
        .inspection()
        .permission_policy("/work")
        .await
        .unwrap();
    assert_eq!(unknown.approval, harness_api::ApprovalPolicy::Unknown);
    assert_eq!(unknown.sandbox, harness_api::SandboxPolicy::Unknown);

    let malformed = session_with_environment(&[("FAKE_CODEX_CONFIG_MALFORMED", "1")]).await;
    assert_eq!(
        malformed
            .connection
            .inspection()
            .permission_policy("/work")
            .await
            .unwrap_err()
            .kind,
        ErrorKind::Decode
    );
}

#[tokio::test]
async fn an_account_change_is_reported() {
    let mut fixture = session().await;
    fixture.send("ACCOUNT").await;
    fixture
        .until(|change| matches!(change, ServerChange::AccountChanged))
        .await;
}

#[tokio::test]
async fn an_empty_thread_history_survives_the_legacy_turns_refusal() {
    // With the knob set the fake refuses turns/list for an empty thread and
    // the backend falls back to reading the whole thread, as it did before.
    let fixture = session_with_environment(&[("FAKE_CODEX_TURNS_LIST_UNSUPPORTED", "1")]).await;
    assert!(fixture.history().await.is_empty());
}

#[tokio::test]
async fn every_verified_profile_declares_the_same_skills_surface() {
    for version in [
        "0.166.0",
        "0.168.0",
        "0.173.0",
        "0.173.0-alpha.4.1",
        "0.179.0",
    ] {
        let fixture = session_with_environment(&[("FAKE_CODEX_VERSION", version)]).await;
        assert!(
            fixture.connection.supports(harness_api::Feature::Skills),
            "{version}"
        );
        assert!(
            fixture
                .connection
                .supports(harness_api::Feature::SkillConfigWrite),
            "{version}"
        );
        assert!(
            fixture
                .connection
                .supports(harness_api::Feature::SkillExtraRoots),
            "{version}"
        );
        // The only read route is a remote-plugin lookup the catalog cannot
        // identify, so no profile advertises it.
        assert!(
            !fixture
                .connection
                .supports(harness_api::Feature::SkillFiles),
            "{version}"
        );
    }
}

#[tokio::test]
async fn an_unverified_release_probes_the_skills_contract() {
    let probed = session_with_environment(&[("FAKE_CODEX_VERSION", "0.180.0")]).await;
    assert!(probed.connection.supports(harness_api::Feature::Skills));

    let refused = session_with_environment(&[
        ("FAKE_CODEX_VERSION", "0.180.0"),
        ("FAKE_CODEX_SKILLS_UNSUPPORTED", "1"),
    ])
    .await;
    assert!(!refused.connection.supports(harness_api::Feature::Skills));
    assert!(!refused
        .connection
        .supports(harness_api::Feature::SkillConfigWrite));
    assert!(!refused
        .connection
        .supports(harness_api::Feature::SkillExtraRoots));
}

#[tokio::test]
async fn a_skill_listing_keeps_reported_state_and_unknown_fields() {
    let fixture = session().await;
    let skills = fixture
        .connection
        .catalogs()
        .skills("/work")
        .await
        .expect("skills are listed");
    assert_eq!(skills.len(), 2, "{skills:?}");

    let review = &skills[0];
    assert_eq!(review.id, "review");
    assert_eq!(review.name, "review");
    assert_eq!(review.description.as_deref(), Some("Review the diff"));
    assert_eq!(review.enabled, Some(true));
    assert_eq!(review.scope, Some(SkillScope::Repo));
    assert!(!review.autoinvoke);
    assert_eq!(
        review.extra.get("futureSkillField"),
        Some(&serde_json::json!({ "nested": true })),
        "an unnamed field must survive as reported"
    );
    assert_eq!(
        review
            .extra
            .get("shortDescription")
            .and_then(|v| v.as_str()),
        Some("Review")
    );

    let deploy = &skills[1];
    assert_eq!(
        deploy.enabled,
        Some(false),
        "a reported false is not absent"
    );
    assert_eq!(deploy.scope, Some(SkillScope::User));
}

#[tokio::test]
async fn a_skill_file_read_is_refused_rather_than_guessed() {
    let fixture = session().await;
    let error = fixture
        .connection
        .catalogs()
        .skill_file("/work", "review", "SKILL.md", 4096)
        .await
        .expect_err("the read route is not mapped");
    assert_eq!(error.kind, ErrorKind::Incompatible, "{error}");
}

#[tokio::test]
async fn a_skill_config_write_sends_one_selector_and_keeps_the_answer() {
    let fixture = session().await;
    let outcome = fixture
        .connection
        .catalogs()
        .set_skill_enabled("/work", &SkillSelector::Name("deploy".into()), true)
        .await
        .expect("a name write");
    assert!(outcome.effective_enabled);
    assert_eq!(
        outcome.extra.get("futureField"),
        Some(&serde_json::json!({ "nested": true })),
        "the answer's unnamed fields are preserved"
    );

    let skills = fixture
        .connection
        .catalogs()
        .skills("/work")
        .await
        .expect("skills are listed");
    let deploy = skills
        .iter()
        .find(|skill| skill.name == "deploy")
        .expect("deploy");
    assert_eq!(deploy.enabled, Some(true));

    // A path selector is a different identity, sent alone.
    fixture
        .connection
        .catalogs()
        .set_skill_enabled(
            "/work",
            &SkillSelector::Path("/work/.codex/skills/review/SKILL.md".into()),
            false,
        )
        .await
        .expect("a path write");
}

#[tokio::test]
async fn a_skills_changed_notification_forces_the_next_listing_to_reload() {
    let mut fixture = session().await;
    let before = fixture
        .connection
        .catalogs()
        .skills("/work")
        .await
        .expect("skills are listed");
    assert!(
        before
            .iter()
            .all(|skill| !skill.name.starts_with("reload-marker")),
        "the first listing did not ask for a reload"
    );

    fixture
        .connection
        .catalogs()
        .set_skill_extra_roots("/work", &["/opt/skills".to_owned()])
        .await
        .expect("extra roots are set");

    fixture
        .until(|change| {
            matches!(
                change,
                ServerChange::CatalogChanged {
                    kind: harness_api::CatalogChangeKind::Skills,
                    ..
                }
            )
        })
        .await;

    let after = fixture
        .connection
        .catalogs()
        .skills("/work")
        .await
        .expect("skills are listed");
    assert!(
        after.iter().any(|skill| skill.name == "reload-marker-1"),
        "skills/changed must make the next listing bypass the cache: {after:?}"
    );
    assert!(
        after.iter().any(|skill| skill.name == "root:/opt/skills"),
        "the extra root reached the wire: {after:?}"
    );
}

#[tokio::test]
async fn an_unmaterialized_empty_thread_reads_as_empty_history_and_still_takes_a_prompt() {
    // Codex 0.179 refuses turns/list (-32600) before a thread's first user
    // message. The first read must still succeed as empty history, and the
    // same connection must accept a prompt afterwards instead of wedging.
    let mut fixture =
        session_with_environment(&[("FAKE_CODEX_TURNS_LIST_UNMATERIALIZED", "1")]).await;
    assert!(fixture.history().await.is_empty());

    fixture.send("hello unmaterialized").await;
    fixture.idle().await;
    assert!(
        answers(&fixture.history().await).contains("echo: hello unmaterialized"),
        "the prompted turn is readable after the empty-thread fallback"
    );
}

#[tokio::test]
async fn a_redacted_export_is_refused_instead_of_exported_unredacted() {
    let fixture = session().await;
    let export = fixture
        .connection
        .management()
        .export_session(&fixture.key, harness_api::ExportRedaction::Complete)
        .await
        .expect("a complete export is built client-side");
    assert_eq!(
        export.source(),
        harness_api::ExportSource::ClientConversation
    );
    let error = fixture
        .connection
        .management()
        .export_session(&fixture.key, harness_api::ExportRedaction::Redacted)
        .await
        .expect_err("redaction is not silently dropped");
    assert_eq!(error.kind, ErrorKind::Incompatible);
    assert!(error.message.contains("redacted"), "{}", error.message);
}

#[tokio::test]
async fn session_editing_names_the_thread_operations_codex_backs() {
    let fixture = session().await;
    assert!(fixture
        .connection
        .supports(harness_api::Feature::SessionEditing));
    let destination = LocationKey::try_new("/elsewhere").expect("location");
    let error = fixture
        .connection
        .management()
        .move_session(&fixture.target, &destination, None)
        .await
        .expect_err("Codex has no move route");
    assert_eq!(error.kind, ErrorKind::Incompatible);
    assert!(
        error.message.contains("moving sessions"),
        "{}",
        error.message
    );
}

#[tokio::test]
async fn the_prompt_policy_admits_the_inline_images_the_input_sends() {
    let fixture = session().await;
    let policy = fixture.connection.prompt_policy();
    for kind in [
        harness_api::AttachmentKind::Png,
        harness_api::AttachmentKind::Jpeg,
        harness_api::AttachmentKind::Gif,
        harness_api::AttachmentKind::WebP,
        harness_api::AttachmentKind::Bmp,
    ] {
        assert!(policy.admits(kind), "{kind:?} is sent as an image");
    }
    assert!(!policy.admits(harness_api::AttachmentKind::Pdf));
    assert!(!policy.admits(harness_api::AttachmentKind::Text));
    assert!(policy.max_attachment_bytes > 0);
}
