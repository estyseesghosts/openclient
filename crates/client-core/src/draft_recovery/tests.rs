use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use storage_redb::AttachmentDescriptor;
use storage_redb::CachePut;
use storage_redb::DraftRecord;
use storage_redb::Store;
use storage_redb::SubmissionRecord;

use super::decide_recovery;
use super::editor_result_applies;
use super::ComposerCapture;
use super::DraftOrigin;
use super::DraftScope;
use super::Recovery;
use super::StoredComposer;
use crate::admission::ComposerContent;

fn reader_origin(name: &str) -> DraftOrigin {
    DraftOrigin::reader(name).expect("valid reader name")
}

fn session(server: ServerId, id: &str) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(id).expect("session id"))
}

fn draft(text: &str, revision: u64) -> DraftRecord {
    DraftRecord {
        text: text.into(),
        revision,
        ..DraftRecord::default()
    }
}

fn sent(text: &str, revision: u64) -> SubmissionRecord {
    SubmissionRecord {
        revision,
        operation: revision,
        text: text.into(),
        ..SubmissionRecord::default()
    }
}

fn read(store: &Store, scope: &DraftScope) -> StoredComposer {
    StoredComposer {
        draft: store.draft(scope.server(), &scope.key()).expect("draft"),
        submissions: store
            .submissions(scope.server(), &scope.key())
            .expect("submissions"),
    }
}

fn idle(session: &SessionKey) -> ComposerCapture {
    ComposerCapture::new(session.clone(), 0, &"")
}

fn decide(stored: StoredComposer, session: &SessionKey) -> Recovery {
    decide_recovery(
        stored,
        &idle(session),
        &idle(session),
        ComposerContent::Empty,
        &[],
        |_| false,
    )
}

#[test]
fn desktop_keeps_its_earlier_scope_and_readers_get_their_own() {
    let server = ServerId::new();
    let a = session(server, "ses_a");
    let desktop = DraftScope::new(a.clone(), DraftOrigin::Desktop);
    let terminal = DraftScope::new(a.clone(), reader_origin("margarita"));
    assert_eq!(desktop.key(), "ses_a");
    assert_eq!(terminal.key(), "\u{1f}9:margarita:ses_a");
    let impostor = DraftScope::new(session(server, "ses_1@margarita"), DraftOrigin::Desktop);
    let reader = DraftScope::new(session(server, "ses_1"), reader_origin("margarita"));
    assert_ne!(impostor.key(), reader.key());
    let split_a = DraftScope::new(session(server, "c"), reader_origin("a:b"));
    let split_b = DraftScope::new(session(server, "b:c"), reader_origin("a"));
    assert_ne!(split_a.key(), split_b.key());
    assert_eq!(DraftOrigin::reader(""), None);
    assert_eq!(DraftOrigin::reader("bad\u{7f}"), None);
    // A reused session ID on another server is a different key.
    let elsewhere = DraftScope::new(session(ServerId::new(), "ses_a"), DraftOrigin::Desktop);
    assert_eq!(elsewhere.key(), desktop.key());
    assert_ne!(elsewhere.server(), desktop.server());
}

#[test]
fn two_readers_drafting_a_and_b_never_clear_each_other() {
    let directory = tempfile::tempdir().expect("directory");
    let store = Store::open(&directory.path().join("drafts.redb")).expect("open");
    let server = ServerId::new();
    let (a, b) = (session(server, "ses_a"), session(server, "ses_b"));
    let desktop_a = DraftScope::new(a.clone(), DraftOrigin::Desktop);
    let terminal_a = DraftScope::new(a.clone(), reader_origin("margarita"));
    let terminal_b = DraftScope::new(b.clone(), reader_origin("margarita"));
    for (scope, text, revision) in [
        (&desktop_a, "desktop A", 1),
        (&terminal_a, "terminal A", 2),
        (&terminal_b, "terminal B", 3),
    ] {
        store
            .put_draft(scope.server(), &scope.key(), &draft(text, revision))
            .expect("put");
    }
    // The desktop sends A; only its own draft is retired.
    store
        .submit_draft(server, &desktop_a.key(), &sent("desktop A", 4))
        .expect("submit");
    assert_eq!(store.draft(server, &desktop_a.key()).expect("read"), None);
    assert!(matches!(
        decide(read(&store, &terminal_a), &a),
        Recovery::Restore(found) if found.text == "terminal A"
    ));
    assert!(matches!(
        decide(read(&store, &terminal_b), &b),
        Recovery::Restore(found) if found.text == "terminal B"
    ));
}

#[test]
fn conflicting_edits_of_one_draft_keep_the_newest() {
    let directory = tempfile::tempdir().expect("directory");
    let store = Store::open(&directory.path().join("drafts.redb")).expect("open");
    let scope = DraftScope::new(session(ServerId::new(), "ses_a"), DraftOrigin::Desktop);
    let put = |text: &str, revision| {
        store
            .put_draft(scope.server(), &scope.key(), &draft(text, revision))
            .expect("put")
    };
    assert_eq!(put("newer", 5), CachePut::Written);
    assert_eq!(put("delayed older", 4), CachePut::Stale);
    store
        .remove_draft(scope.server(), &scope.key(), 6)
        .expect("remove");
    assert_eq!(put("late write after clear", 5), CachePut::Stale);
    assert_eq!(
        store.draft(scope.server(), &scope.key()).expect("read"),
        None
    );
}

#[test]
fn a_crash_between_admission_and_acknowledgement_is_reviewed_not_resent() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("drafts.redb");
    let a = session(ServerId::new(), "ses_a");
    let scope = DraftScope::new(a.clone(), DraftOrigin::Desktop);
    {
        let store = Store::open(&path).expect("open");
        let mut record = sent("ship it", 1);
        record.attachments = vec![AttachmentDescriptor {
            name: "plan.png".into(),
            mime: "image/png".into(),
            bytes: 10,
        }];
        store
            .submit_draft(scope.server(), &scope.key(), &record)
            .expect("submit");
        store
            .submit_draft(scope.server(), &scope.key(), &sent("still running", 2))
            .expect("submit");
    }
    let store = Store::open(&path).expect("reopen");
    let recovery = decide_recovery(
        read(&store, &scope),
        &idle(&a),
        &idle(&a),
        ComposerContent::Empty,
        &[2],
        |_| false,
    );
    assert!(matches!(&recovery, Recovery::RequiresReview(found) if found.text == "ship it"));
    assert_eq!(recovery.reattach(), ["plan.png"]);
    let confirmed = decide_recovery(
        read(&store, &scope),
        &idle(&a),
        &idle(&a),
        ComposerContent::Empty,
        &[2],
        |s| s.text == "ship it",
    );
    assert!(matches!(confirmed, Recovery::AlreadyConfirmed(found) if found.revision == 1));
}

#[test]
fn a_draft_comes_back_after_restart_but_not_over_new_typing() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("drafts.redb");
    let a = session(ServerId::new(), "ses_a");
    let scope = DraftScope::new(a.clone(), reader_origin("cli"));
    {
        let store = Store::open(&path).expect("open");
        store
            .put_draft(scope.server(), &scope.key(), &draft("half written", 1))
            .expect("put");
        store
            .submit_draft(scope.server(), &scope.key(), &sent("older send", 0))
            .expect("submit");
    }
    let store = Store::open(&path).expect("reopen");
    assert!(matches!(
        decide(read(&store, &scope), &a),
        Recovery::Restore(found) if found.text == "half written"
    ));
    // Typing or switching while the read ran keeps the composer.
    let typed = ComposerCapture::new(a.clone(), 1, &"h");
    let elsewhere = idle(&session(a.server(), "ses_b"));
    for now in [&typed, &elsewhere] {
        assert_eq!(
            decide_recovery(
                read(&store, &scope),
                &idle(&a),
                now,
                ComposerContent::Empty,
                &[],
                |_| false
            ),
            Recovery::KeepCurrent
        );
    }
    assert_eq!(
        decide_recovery(
            read(&store, &scope),
            &idle(&a),
            &idle(&a),
            ComposerContent::HasText,
            &[],
            |_| false
        ),
        Recovery::KeepCurrent
    );
    assert_eq!(decide(StoredComposer::default(), &a), Recovery::Nothing);
}

#[test]
fn a_late_editor_result_never_lands_in_another_conversation() {
    let server = ServerId::new();
    let a = session(server, "ses_a");
    let handed_out = ComposerCapture::new(a.clone(), 3, &"draft");
    assert!(editor_result_applies(&handed_out, &handed_out.clone()));
    for now in [
        ComposerCapture::new(session(server, "ses_b"), 3, &"draft"),
        ComposerCapture::new(a.clone(), 4, &"draft"),
        ComposerCapture::new(a.clone(), 3, &"edited"),
        ComposerCapture::new(session(ServerId::new(), "ses_a"), 3, &"draft"),
    ] {
        assert!(!editor_result_applies(&handed_out, &now), "{now:?}");
    }
}

#[test]
fn only_a_matching_prompt_sent_after_the_record_confirms_it() {
    use std::sync::Arc;

    use projection::ItemKind;
    use projection::ItemStatus;
    use projection::TranscriptItem;
    use projection::TranscriptItemId;

    let server = ServerId::new();
    let a = session(server, "ses_a");
    let row = |session: &SessionKey, kind, body: &str, created: Option<i64>| {
        Arc::new(TranscriptItem {
            level: None,
            background: None,
            id: TranscriptItemId::from_encoded("row"),
            session: session.clone(),
            message: None,
            item: harness_api::ItemId::try_new(session.clone(), None, "row").expect("item"),
            kind,
            content_rev: 0,
            heading: String::new(),
            body: body.into(),
            status: ItemStatus::None,
            has_full_content: false,
            truncated: false,
            shell_id: None,
            model: None,
            children: Vec::new(),
            diffs: Vec::new(),
            created_ms: created,
            duration_ms: None,
            exit_code: None,
            shell_end: None,
            marker: None,
        })
    };
    let mut record = sent("ship it", 1);
    record.updated_ms = 1_000_000;
    let shown = |items: Vec<Arc<TranscriptItem>>| super::shown_in_transcript(&a, &record, &items);
    assert!(shown(vec![row(
        &a,
        ItemKind::UserText,
        "ship it\n",
        Some(1_000_000)
    )]));
    // A repeated identical prompt from before this send, inside any
    // plausible clock-skew window, must not settle it.
    assert!(!shown(vec![row(
        &a,
        ItemKind::UserText,
        "ship it",
        Some(990_000)
    )]));
    // An older identical prompt, an untimed one, the answer, or B's prompt.
    assert!(!shown(vec![row(
        &a,
        ItemKind::UserText,
        "ship it",
        Some(1)
    )]));
    assert!(!shown(vec![row(&a, ItemKind::UserText, "ship it", None)]));
    assert!(!shown(vec![row(
        &a,
        ItemKind::AssistantText,
        "ship it",
        Some(2_000_000)
    )]));
    let b = session(server, "ses_b");
    assert!(!shown(vec![row(
        &b,
        ItemKind::UserText,
        "ship it",
        Some(2_000_000)
    )]));
}
