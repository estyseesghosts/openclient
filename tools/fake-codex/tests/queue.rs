//! The client-owned queue: a runtime, real storage and a Codex child process.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use backend_codex::CodexConnector;
use backend_codex::CodexSettings;
use harness_api::PromptDraft;
use identity::LocationKey;
use identity::OperationTarget;
use identity::ServerId;
use runtime::prompt_queue::PromptQueueRead;
use runtime::prompt_queue::QueueActionKind;
use runtime::prompt_queue::QueueActionOutcome;
use runtime::prompt_queue::QueueAuthority;
use runtime::prompt_queue::QueueEntryAction;
use runtime::ClientQueue;
use runtime::ConnectionSpec;
use runtime::ConnectionStatus;
use runtime::CreateSessionOutcome;
use runtime::QueuePause;
use runtime::QueueRecallOutcome;
use runtime::QueueRequest;
use runtime::QueuedState;
use runtime::ServerCommand;
use runtime::ServerHandle;
use runtime::ServerSnapshot;
use runtime::SupervisorConfig;
use storage_redb::StorageConfig;
use storage_redb::StorageWorker;

fn start(server: ServerId, database: &Path) -> (ServerHandle, StorageWorker) {
    let storage =
        StorageWorker::spawn(database, StorageConfig::default()).expect("the storage worker opens");
    let settings = CodexSettings::new(PathBuf::from(env!("CARGO_BIN_EXE_fake-codex")));
    let handle = runtime::spawn(SupervisorConfig {
        server,
        connection: ConnectionSpec {
            connector: Arc::new(CodexConnector(settings)),
        },
        initial_session: None,
        storage: Some(storage.handle()),
        residency: Default::default(),
    });
    (handle, storage)
}

async fn until(handle: &ServerHandle, done: impl Fn(&ServerSnapshot) -> bool) {
    let mut updates = handle.subscribe();
    tokio::time::timeout(Duration::from_secs(10), updates.wait_for(|s| done(s)))
        .await
        .expect("the state in time")
        .expect("a running supervisor");
}

async fn open(handle: &ServerHandle) -> OperationTarget {
    until(handle, |s| s.status == ConnectionStatus::Ready).await;
    let created = handle
        .create_session(
            LocationKey::try_new("/work").expect("the session is created"),
            None,
            None,
        )
        .await
        .expect("/work is a valid location key");
    let CreateSessionOutcome::Created { session } = created else {
        panic!("a session: {created:?}");
    };
    handle
        .send(ServerCommand::OpenSession(session.clone()))
        .await
        .expect("the open-session command is accepted");
    until(handle, |s| {
        s.active.as_ref().is_some_and(|a| a.key == session)
    })
    .await;
    handle
        .snapshot()
        .active
        .as_ref()
        .expect("an active target exists")
        .target
        .clone()
}

async fn queue(
    handle: &ServerHandle,
    target: &OperationTarget,
    request: QueueRequest,
) -> ClientQueue {
    handle
        .queue(target.clone(), request)
        .await
        .expect("the queue request is answered")
        .expect("the queue command succeeds")
}

fn prompt(text: &str) -> QueueRequest {
    QueueRequest::Enqueue(PromptDraft {
        text: text.into(),
        ..PromptDraft::default()
    })
}

fn delivered(snapshot: &ServerSnapshot) -> usize {
    snapshot.queue.as_ref().map_or(0, |queue| {
        queue
            .record
            .entries
            .iter()
            .filter(|entry| matches!(entry.state, QueuedState::Delivered(_)))
            .count()
    })
}

#[tokio::test]
async fn shared_queue_actions_keep_local_authority_and_reject_a_stale_order() {
    let directory = tempfile::tempdir().unwrap();
    let (handle, storage) = start(ServerId::new(), &directory.path().join("shared-queue.redb"));
    let target = open(&handle).await;
    handle
        .submit_prompt(
            target.clone(),
            PromptDraft {
                text: "SLOW".into(),
                ..PromptDraft::default()
            },
        )
        .await
        .unwrap();
    until(&handle, |snapshot| {
        snapshot.sessions.iter().any(|row| row.busy)
    })
    .await;
    queue(&handle, &target, prompt("first")).await;
    queue(&handle, &target, prompt("second")).await;

    let read = handle.read_prompt_queue(target.clone()).await.unwrap();
    let PromptQueueRead::Loaded {
        authority: QueueAuthority::DurableLocal,
        entries,
        ..
    } = read
    else {
        panic!("expected a local queue");
    };
    let second = &entries[1];
    assert_eq!(second.target.owner(), target.session());
    assert!(second
        .allowed_actions
        .contains(&QueueActionKind::MoveEarlier));
    assert!(!second.allowed_actions.contains(&QueueActionKind::Steer));
    assert!(matches!(
        handle
            .act_on_prompt_queue(
                second.target.clone(),
                QueueEntryAction::Edit("changed".into())
            )
            .await
            .unwrap(),
        QueueActionOutcome::Local(Ok(())),
    ));
    assert!(matches!(
        handle
            .act_on_prompt_queue(second.target.clone(), QueueEntryAction::MoveEarlier)
            .await
            .unwrap(),
        QueueActionOutcome::Local(Err(_)),
    ));
    handle.send(ServerCommand::Shutdown).await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn recalling_after_navigation_updates_the_original_queue_and_draft() {
    let directory = tempfile::tempdir().unwrap();
    let (handle, storage) = start(ServerId::new(), &directory.path().join("recall.redb"));
    let original = open(&handle).await;
    handle
        .submit_prompt(
            original.clone(),
            PromptDraft {
                text: "SLOW".into(),
                ..PromptDraft::default()
            },
        )
        .await
        .unwrap();
    until(&handle, |snapshot| {
        snapshot.sessions.iter().any(|row| row.busy)
    })
    .await;
    let queued = queue(&handle, &original, prompt("recall this")).await;
    let entry = queued.record.pending().next().unwrap();
    let other = open(&handle).await;
    let other_scope = format!("{}@test", other.session().session());
    let wrong_scope = handle
        .recall_local_queue(original.clone(), other_scope, entry.id, entry.revision)
        .await
        .unwrap();
    assert!(matches!(wrong_scope, QueueRecallOutcome::Unavailable(_)));
    let scope = format!("{}@test", original.session().session());
    let result = handle
        .recall_local_queue(original.clone(), scope.clone(), entry.id, entry.revision)
        .await
        .unwrap();
    let QueueRecallOutcome::Recalled(draft) = result else {
        panic!("original entry should be recalled: {result:?}");
    };
    assert_eq!(draft.text, "recall this");
    assert_eq!(
        storage
            .handle()
            .read_draft(original.session().server(), scope)
            .await
            .unwrap(),
        Some(draft)
    );
    assert_eq!(
        handle.snapshot().active.as_ref().unwrap().key,
        *other.session()
    );
    handle
        .send(ServerCommand::OpenSession(original.session().clone()))
        .await
        .unwrap();
    until(&handle, |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| &active.key == original.session())
            && snapshot
                .queue
                .as_ref()
                .is_some_and(|queue| queue.record.pending().next().is_none())
    })
    .await;
}

#[tokio::test]
async fn a_queue_waits_for_the_turn_and_stops_on_interrupt() {
    let directory = tempfile::tempdir().unwrap();
    let (handle, _storage) = start(ServerId::new(), &directory.path().join("q.redb"));
    let target = open(&handle).await;

    handle
        .submit_prompt(
            target.clone(),
            PromptDraft {
                text: "SLOW".into(),
                ..PromptDraft::default()
            },
        )
        .await
        .unwrap();
    until(&handle, |s| s.sessions.iter().any(|row| row.busy)).await;
    queue(&handle, &target, prompt("after")).await;
    queue(&handle, &target, prompt("after")).await;
    assert_eq!(delivered(&handle.snapshot()), 0, "a turn is running");

    handle
        .send(ServerCommand::Interrupt {
            target: target.clone(),
        })
        .await
        .unwrap();
    until(&handle, |s| {
        s.queue
            .as_ref()
            .is_some_and(|q| q.paused == Some(QueuePause::Interrupted))
    })
    .await;
    assert_eq!(delivered(&handle.snapshot()), 0);

    until(&handle, |s| s.sessions.iter().all(|row| !row.busy)).await;
    queue(&handle, &target, QueueRequest::Resume).await;
    // Two identical prompts are each sent once, one turn at a time.
    until(&handle, |s| delivered(s) == 2).await;
}

#[tokio::test]
async fn a_restart_never_sends_on_its_own() {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("q.redb");
    let server = ServerId::new();
    let (handle, storage) = start(server, &database);
    let target = open(&handle).await;
    handle
        .submit_prompt(
            target.clone(),
            PromptDraft {
                text: "SLOW".into(),
                ..PromptDraft::default()
            },
        )
        .await
        .unwrap();
    until(&handle, |s| s.sessions.iter().any(|row| row.busy)).await;
    queue(&handle, &target, prompt("later")).await;
    handle.send(ServerCommand::Shutdown).await.unwrap();
    drop(handle);
    storage.shutdown().await.unwrap();

    let storage = StorageWorker::spawn(&database, StorageConfig::default()).unwrap();
    let (record, _) = storage
        .handle()
        .update_queue(server, target.session().session().clone(), None)
        .await
        .unwrap();
    assert_eq!(record.pending().count(), 1);
    assert!(record
        .pending()
        .all(|entry| entry.state == QueuedState::Queued));
}

#[tokio::test]
async fn revert_and_usage_work_through_the_runtime() {
    let directory = tempfile::tempdir().unwrap();
    let (handle, _storage) = start(ServerId::new(), &directory.path().join("r.redb"));
    let target = open(&handle).await;
    let draft = PromptDraft {
        text: "one".into(),
        ..PromptDraft::default()
    };
    handle.submit_prompt(target.clone(), draft).await.unwrap();
    until(&handle, |s| {
        s.active.as_ref().is_some_and(|a| !a.items.is_empty())
    })
    .await;
    until(&handle, |s| {
        s.sessions
            .iter()
            .all(|a| a.activity == runtime::SessionActivity::Idle)
    })
    .await;

    let limits = handle
        .usage_limits("/work".into())
        .await
        .unwrap()
        .unwrap()
        .expect("a report");
    assert_eq!(limits.accounts[0].meters.len(), 1);

    let before = handle.snapshot().active.as_ref().unwrap().items[0]
        .message
        .clone()
        .unwrap();
    let before = identity::MessageId::try_new(before.native()).unwrap();
    let target = handle.snapshot().active.as_ref().unwrap().target.clone();
    let outcome = handle.revert_history(target, before).await.unwrap();
    assert!(
        matches!(outcome, runtime::SessionMutationOutcome::Succeeded),
        "{outcome:?}"
    );
    // The removed turn leaves the resident transcript.
    until(&handle, |s| {
        s.active.as_ref().is_some_and(|a| a.items.is_empty())
    })
    .await;
}
