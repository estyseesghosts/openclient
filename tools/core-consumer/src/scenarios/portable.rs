//! State machines that need no server: plans, prompt history, saved defaults
//! and turn observation, exercised through the same crates a renderer uses.

use client_core::resolve_session_choice;
use client_core::ChoiceSource;
use client_core::ComposerContent;
use client_core::GoalPlan;
use client_core::PlanEdit;
use client_core::PromptHistory;
use client_core::RevertStaging;
use client_core::SessionPreference;
use client_core::TurnObserver;
use client_core::TurnState;
use identity::MessageId;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use storage_redb::PlanWrite;
use storage_redb::Store;

fn temp_database() -> std::path::PathBuf {
    std::env::temp_dir().join(format!("sandcat-portable-{}.redb", ServerId::new()))
}

/// A plan survives reopening, a second writer is told rather than overwritten,
/// and the same session id on another server has nothing.
pub(crate) fn a_plan_persists_and_conflicts_are_reported() {
    let path = temp_database();
    let server = ServerId::new();
    let session = SessionId::try_new("ses_plan").expect("session");
    let key = SessionKey::new(server, session.clone());
    let mut plan = GoalPlan::new(&key, "project");
    plan.apply(&PlanEdit::SetPlan(vec!["first".into()]))
        .expect("edit");
    let body = plan.encode().expect("encode");
    {
        let store = Store::open(&path).expect("open");
        let written = store.put_plan(server, &session, 0, &body).expect("write");
        assert_eq!(written, PlanWrite::Written(1));
    }
    let store = Store::open(&path).expect("reopen");
    let stored = store.plan(server, &session).expect("read").expect("stored");
    assert!(GoalPlan::decode(&key, &stored.body).is_ok());
    assert!(matches!(
        store.put_plan(server, &session, 0, "stale").expect("write"),
        PlanWrite::Conflict(Some(_))
    ));
    assert!(store
        .plan(ServerId::new(), &session)
        .expect("read")
        .is_none());
    drop(store);
    let _ = std::fs::remove_file(path);
}

/// History is per server and project, survives reopening and gives the draft
/// back.
pub(crate) fn prompt_history_never_crosses_hosts() {
    let path = temp_database();
    let server = ServerId::new();
    {
        let store = Store::open(&path).expect("open");
        store
            .append_history(server, "project", "older")
            .expect("append");
        store
            .append_history(server, "project", "newer")
            .expect("append");
    }
    let store = Store::open(&path).expect("reopen");
    assert!(store
        .history(ServerId::new(), "project")
        .expect("read")
        .is_empty());
    let mut history = PromptHistory::new(store.history(server, "project").expect("read"));
    assert_eq!(history.back("draft").as_deref(), Some("newer"));
    assert_eq!(history.back("newer").as_deref(), Some("older"));
    assert_eq!(history.forward().as_deref(), Some("newer"));
    assert_eq!(history.forward().as_deref(), Some("draft"));
    drop(store);
    let _ = std::fs::remove_file(path);
}

/// A saved effort the server lacks is skipped and named, never reduced.
pub(crate) fn a_default_never_changes_effort_silently() {
    let saved =
        SessionPreference::decode(r#"{"model":{"providerID":"p","id":"m","variant":"max"}}"#)
            .expect("preference");
    let wire: Vec<protocol_v2::ModelInfo> = serde_json::from_value(serde_json::json!([
        {"providerID": "p", "modelID": "m", "variants": [{"id": "low"}]}
    ]))
    .expect("models");
    let models: Vec<_> = wire.iter().map(backend_opencode::model_info).collect();
    let resolved = resolve_session_choice(
        &SessionPreference::default(),
        Some(&saved),
        None,
        Some(&models),
        Some(&[]),
    );
    assert_eq!(resolved.model, None);
    assert_eq!(resolved.model_source, ChoiceSource::ServerDefault);
    assert_eq!(resolved.skipped.len(), 1);
}

/// A queued prompt is not finished just because the session is idle.
pub(crate) fn an_idle_session_does_not_finish_a_queued_prompt() {
    let message = MessageId::try_new("msg_queued").expect("id");
    // An idle session with a settled earlier execution, and no delivery of
    // this prompt yet: the prompt is still queued.
    let rows = [
        serde_json::json!({"id": "msg_other", "type": "user", "time": {"created": 1.0}, "text": "other"}),
        serde_json::json!({"id": "msg_idle", "type": "idle", "time": {"created": 2.0}, "outcome": "succeeded"}),
    ];
    let session = SessionKey::new(
        ServerId::new(),
        SessionId::try_new("ses_queued").expect("session"),
    );
    let history = backend_opencode::decode_history(&session, &rows).expect("history");
    let index =
        client_core::ResponseIndex::build(&history.entries, client_core::HistoryWindow::Complete);
    let state = TurnObserver::new(message).observe(&index);
    assert_eq!(state, TurnState::Waiting);
}

/// A headless client builds a draft's references from the server's own
/// directory: a Windows server gets drive-letter URIs, whatever runs here,
/// and an invalid range or traversal refuses the draft instead of being
/// dropped.
pub(crate) fn references_follow_the_servers_paths() {
    use client_core::file_reference::draft_references_with_policy;
    use client_core::file_reference::ReferenceError;
    let policy = backend_opencode::open_code_prompt_policy();
    let draft_references =
        |text: &str, directory: &str, agents: &std::collections::HashSet<String>| {
            draft_references_with_policy(text, directory, agents, policy)
        };
    let agents = std::collections::HashSet::new();
    let text = "compare @src/lib.rs#1-20 with @\"docs/read me.md\"";
    let windows = draft_references(text, "D:\\repos\\app", &agents).expect("windows server");
    let uris: Vec<&str> = windows.files.iter().map(|file| file.uri.as_str()).collect();
    assert_eq!(
        uris,
        [
            "file:///D:/repos/app/src/lib.rs?start=1&end=20",
            "file:///D:/repos/app/docs/read%20me.md",
        ]
    );
    let posix = draft_references(text, "/home/dev/app", &agents).expect("posix server");
    assert_eq!(
        posix.files[0].uri,
        "file:///home/dev/app/src/lib.rs?start=1&end=20"
    );
    for (bad, expected) in [("see @a.rs#9-3", "range"), ("see @../secret", "traversal")] {
        let refused = draft_references(bad, "/home/dev/app", &agents);
        let matched = matches!(
            (refused.as_ref().map_err(|refused| &refused.error), expected),
            (Err(ReferenceError::InvalidRange(_)), "range")
                | (Err(ReferenceError::Traversal), "traversal")
        );
        assert!(matched, "{bad}: {refused:?}");
    }
}

/// A headless reader stores its drafts under its own origin and restores
/// them with the desktop's policy: after a restart its unsent draft comes
/// back, the desktop's draft of the same session is untouched, and a prompt
/// whose admission was never acknowledged is offered for review, never sent.
pub(crate) fn a_headless_reader_recovers_drafts_like_the_desktop() {
    use client_core::draft_recovery::decide_recovery;
    use client_core::draft_recovery::ComposerCapture;
    use client_core::draft_recovery::DraftOrigin;
    use client_core::draft_recovery::DraftScope;
    use client_core::draft_recovery::Recovery;
    use client_core::draft_recovery::StoredComposer;
    use storage_redb::DraftRecord;
    use storage_redb::Store;
    use storage_redb::SubmissionRecord;

    let server = identity::ServerId::new();
    let path = std::env::temp_dir().join(format!("core-consumer-drafts-{server}.redb"));
    let session = identity::SessionKey::new(
        server,
        identity::SessionId::try_new("ses_shared").expect("session"),
    );
    let headless = DraftScope::new(
        session.clone(),
        DraftOrigin::reader("core-consumer").expect("core-consumer is a valid reader name"),
    );
    let desktop = DraftScope::new(session.clone(), DraftOrigin::Desktop);
    let server = session.server();
    {
        let store = Store::open(&path).expect("open");
        let text = |text: &str, revision| DraftRecord {
            text: text.into(),
            revision,
            ..DraftRecord::default()
        };
        store
            .put_draft(server, &desktop.key(), &text("desktop typing", 1))
            .expect("desktop");
        store
            .put_draft(server, &headless.key(), &text("headless typing", 2))
            .expect("headless");
        store
            .submit_draft(
                server,
                &headless.key(),
                &SubmissionRecord {
                    revision: 3,
                    operation: 3,
                    text: "headless typing".into(),
                    ..SubmissionRecord::default()
                },
            )
            .expect("crash before acknowledgement");
    }
    let store = Store::open(&path).expect("restart");
    let read = |scope: &DraftScope| StoredComposer {
        draft: store.draft(server, &scope.key()).expect("draft"),
        submissions: store.submissions(server, &scope.key()).expect("sent"),
    };
    let idle = ComposerCapture::new(session.clone(), 0, &"");
    let decide = |scope| {
        decide_recovery(
            read(scope),
            &idle,
            &idle,
            ComposerContent::Empty,
            &[],
            |_| false,
        )
    };
    assert!(
        matches!(decide(&headless), Recovery::RequiresReview(sent) if sent.text == "headless typing")
    );
    assert!(matches!(decide(&desktop), Recovery::Restore(draft) if draft.text == "desktop typing"));
    drop(store);
    let _ = std::fs::remove_file(&path);
}

/// `/btw` is parsed locally and never becomes an ordinary prompt or a queue
/// item. This needs no renderer and no server.
pub(crate) fn a_btw_question_stays_local() {
    use client_core::parse_side_question;
    use client_core::SideQuestionInput;

    assert_eq!(
        parse_side_question("/btw Why is the sky blue?"),
        SideQuestionInput::Ask("Why is the sky blue?".into())
    );
    assert_eq!(
        parse_side_question("/btw   "),
        SideQuestionInput::NeedsQuestion
    );
    assert_eq!(
        parse_side_question("Please explain the diff."),
        SideQuestionInput::Ordinary
    );
    assert_eq!(parse_side_question("/btwfoo"), SideQuestionInput::Ordinary);
}

/// Fork boundaries and undo plans are decided from canonical facts without a
/// renderer or a server round trip.
pub(crate) fn a_history_boundary_is_exact() {
    use client_core::fork_choice;
    use client_core::redo_clears;
    use client_core::select_boundary;
    use client_core::undo_plan;
    use client_core::CandidateBoundary;
    use client_core::ForkMode;
    use client_core::UndoPlan;
    use harness_api::RewindModel;
    use identity::MessageId;

    let first = MessageId::try_new("msg_1").expect("message id");
    let boundary = MessageId::try_new("msg_2").expect("message id");
    let session = identity::SessionKey::new(
        identity::ServerId::new(),
        identity::SessionId::try_new("ses_history").expect("session id"),
    );
    let candidates = vec![
        CandidateBoundary {
            session: session.clone(),
            message: first.clone(),
            text: "first".into(),
            synthetic: false,
        },
        CandidateBoundary {
            session: session.clone(),
            message: boundary.clone(),
            text: "second".into(),
            synthetic: false,
        },
    ];
    assert_eq!(
        select_boundary(&candidates, &session, 1),
        Some(boundary.clone())
    );
    assert_eq!(
        fork_choice(ForkMode::Before, select_boundary(&candidates, &session, 1)),
        Some(client_core::ForkChoice {
            before: Some(boundary.clone())
        })
    );
    assert_eq!(
        fork_choice(ForkMode::Full, None),
        Some(client_core::ForkChoice { before: None })
    );
    assert_eq!(fork_choice(ForkMode::Before, None), None);
    assert_eq!(undo_plan(false), UndoPlan::LocalTakeBack);
    assert_eq!(undo_plan(true), UndoPlan::InterruptThenStage);
    assert!(redo_clears(RevertStaging::Staged, RewindModel::StagedFiles));
    assert!(!redo_clears(
        RevertStaging::NotStaged,
        RewindModel::StagedFiles
    ));
}
