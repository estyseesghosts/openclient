use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;

use super::prompts::prompt_block;
use super::prompts::PromptBlock;
use super::prompts::{Connectivity, Knowledge, Reconciliation};

fn session(server: ServerId, name: &str) -> SessionKey {
    SessionKey::new(server, SessionId::try_new(name).expect("session id"))
}

#[test]
fn reply_outcomes_classify_stale_and_validation_errors() {
    use crate::commands::InteractionReplyOutcome;
    use crate::commands::InteractionReplyStale;

    use super::interactions::reply_outcome_from_interaction_error;

    assert_eq!(
        reply_outcome_from_interaction_error(&::interactions::InteractionError::NotFound),
        InteractionReplyOutcome::Stale {
            reason: InteractionReplyStale::NotFound
        }
    );
    assert_eq!(
        reply_outcome_from_interaction_error(&::interactions::InteractionError::StaleTarget),
        InteractionReplyOutcome::Stale {
            reason: InteractionReplyStale::StaleTarget
        }
    );
    assert_eq!(
        reply_outcome_from_interaction_error(&::interactions::InteractionError::WrongSession),
        InteractionReplyOutcome::Stale {
            reason: InteractionReplyStale::WrongSession
        }
    );
    assert!(matches!(
        reply_outcome_from_interaction_error(&::interactions::InteractionError::MissingField {
            key: "answer".into()
        }),
        InteractionReplyOutcome::Rejected { .. }
    ));
}

#[test]
fn transport_failures_are_unavailable_but_server_rejections_are_rejected() {
    use crate::commands::InteractionReplyOutcome;

    use super::interactions::classify_reply_transport_error;

    let offline =
        harness_api::BackendError::new(harness_api::ErrorKind::Transport, "connection reset");
    assert!(matches!(
        classify_reply_transport_error(&offline),
        InteractionReplyOutcome::Unavailable { .. }
    ));
    let timeout = harness_api::BackendError {
        kind: harness_api::ErrorKind::Timeout,
        status: None,
        message: "timed out".into(),
        too_large: false,
        conflicts: Vec::new(),
    };
    assert!(matches!(
        classify_reply_transport_error(&timeout),
        InteractionReplyOutcome::Unavailable { .. }
    ));
    let rejected = harness_api::BackendError {
        kind: harness_api::ErrorKind::InvalidRequest,
        status: Some(422),
        message: "bad field".into(),
        too_large: false,
        conflicts: Vec::new(),
    };
    assert!(matches!(
        classify_reply_transport_error(&rejected),
        InteractionReplyOutcome::Rejected { .. }
    ));
    let unconfirmed = harness_api::BackendError::new(
        harness_api::ErrorKind::Unknown,
        "reply may have reached the server",
    );
    assert!(matches!(
        classify_reply_transport_error(&unconfirmed),
        InteractionReplyOutcome::Unknown { .. }
    ));
}

#[test]
fn replaced_instance_detects_a_newer_generation() {
    use super::interactions::replaced_instance;

    assert!(!replaced_instance(None, 3));
    assert!(!replaced_instance(Some(3), 3));
    assert!(replaced_instance(Some(4), 3));
}

#[test]
fn foreign_targets_are_refused_before_other_checks() {
    let server = ServerId::new();
    let foreign = session(ServerId::new(), "ses_foreign");
    let target = OperationTarget::new(foreign, BindingRevision::new(1), ConnectionEpoch::new(1));

    assert_eq!(
        prompt_block(
            server,
            Knowledge::Known,
            &target,
            ConnectionEpoch::new(1),
            BindingRevision::new(1),
            Reconciliation::NotRequired,
            Connectivity::Online
        ),
        Some(PromptBlock::ForeignServer)
    );
}

#[test]
fn a_deleted_session_is_refused_without_referring_to_the_open_conversation() {
    let server = ServerId::new();
    let target = OperationTarget::new(
        session(server, "ses_deleted"),
        BindingRevision::new(1),
        ConnectionEpoch::new(1),
    );
    assert_eq!(
        prompt_block(
            server,
            Knowledge::Unknown,
            &target,
            ConnectionEpoch::new(1),
            BindingRevision::new(1),
            Reconciliation::NotRequired,
            Connectivity::Online
        ),
        Some(PromptBlock::UnknownSession)
    );
}

#[test]
fn stale_targets_and_reconciliation_are_distinct() {
    let server = ServerId::new();
    let active = session(server, "ses_a");
    let stale = OperationTarget::new(
        active.clone(),
        BindingRevision::new(1),
        ConnectionEpoch::new(9),
    );
    assert_eq!(
        prompt_block(
            server,
            Knowledge::Known,
            &stale,
            ConnectionEpoch::new(1),
            BindingRevision::new(1),
            Reconciliation::NotRequired,
            Connectivity::Online
        ),
        Some(PromptBlock::StaleTarget)
    );

    let current = OperationTarget::new(
        active.clone(),
        BindingRevision::new(1),
        ConnectionEpoch::new(1),
    );
    assert_eq!(
        prompt_block(
            server,
            Knowledge::Known,
            &current,
            ConnectionEpoch::new(1),
            BindingRevision::new(1),
            Reconciliation::Required,
            Connectivity::Online
        ),
        Some(PromptBlock::NeedsReconciliation)
    );
    assert_eq!(
        prompt_block(
            server,
            Knowledge::Known,
            &current,
            ConnectionEpoch::new(1),
            BindingRevision::new(1),
            Reconciliation::NotRequired,
            Connectivity::Offline
        ),
        Some(PromptBlock::Offline)
    );
    assert_eq!(
        prompt_block(
            server,
            Knowledge::Known,
            &current,
            ConnectionEpoch::new(1),
            BindingRevision::new(1),
            Reconciliation::NotRequired,
            Connectivity::Online
        ),
        None
    );
}

#[tokio::test(flavor = "current_thread")]
async fn shutdown_joins_the_actor_and_publishes_stopped() {
    use harness_api::BackendError;
    use harness_api::Connection;
    use harness_api::Connector;
    use std::sync::Arc;

    #[derive(Debug)]
    struct FailingConnector;

    impl Connector for FailingConnector {
        fn connect(
            &self,
            _server: ServerId,
            _epoch: ConnectionEpoch,
        ) -> Result<Arc<dyn Connection>, BackendError> {
            Err(BackendError::decode("no server in tests"))
        }
    }

    let handle = super::spawn(super::SupervisorConfig {
        server: ServerId::new(),
        connection: super::ConnectionSpec {
            connector: Arc::new(FailingConnector),
        },
        initial_session: None,
        storage: None,
        residency: super::ResidencyBudget::default(),
    });
    handle.shutdown().await;
    assert_eq!(
        handle.snapshot().status,
        crate::snapshot::ConnectionStatus::Stopped,
        "a joined shutdown publishes Stopped rather than leaving Connecting"
    );
    // A second shutdown is a no-op, not a hang.
    handle.shutdown().await;
}
#[tokio::test(flavor = "current_thread")]
async fn the_drain_waits_only_for_settled_workers() {
    use harness_api::BackendError;
    use harness_api::Connection;
    use harness_api::Connector;
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;

    use super::requests::RequestCounters;
    use super::requests::RequestId;
    use super::TrackedHandle;

    #[derive(Debug)]
    struct FailingConnector;

    impl Connector for FailingConnector {
        fn connect(
            &self,
            _server: ServerId,
            _epoch: ConnectionEpoch,
        ) -> Result<Arc<dyn Connection>, BackendError> {
            Err(BackendError::decode("no server in tests"))
        }
    }

    let config = || super::SupervisorConfig {
        server: ServerId::new(),
        connection: super::ConnectionSpec {
            connector: Arc::new(FailingConnector),
        },
        initial_session: None,
        storage: None,
        residency: super::ResidencyBudget::default(),
    };
    // Borrow an initial snapshot from a real spawn, then stop it.
    let probe = super::spawn(config());
    let initial = probe.snapshot();
    probe.shutdown().await;

    let (updates, _rx) = tokio::sync::watch::channel(initial);
    let (inputs, _inputs_rx) = tokio::sync::mpsc::channel(1);
    let (completions, _completions_rx) = tokio::sync::mpsc::channel(1);
    let (advisories, _advisories_rx) = tokio::sync::mpsc::channel(1);
    let mut actor = super::Actor::new(
        config(),
        updates,
        inputs,
        completions,
        advisories,
        Arc::new(RequestCounters::default()),
    );
    assert!(!actor.has_blocked_completion(), "nothing settled yet");
    let settled = Arc::new(AtomicBool::new(false));
    actor.requests.in_flight.insert(
        RequestId(1),
        TrackedHandle {
            handle: tokio::spawn(async {}),
            settled: settled.clone(),
            durable: false,
        },
    );
    assert!(
        !actor.has_blocked_completion(),
        "a running worker is not blocked"
    );
    settled.store(true, std::sync::atomic::Ordering::Release);
    assert!(
        actor.has_blocked_completion(),
        "a settled worker blocked on a full channel must hold the drain"
    );
}

mod steer_background {
    use std::collections::BTreeSet;

    use super::super::ShellTransitionWatch;
    fn running(ids: &[&str]) -> BTreeSet<String> {
        ids.iter().map(|id| (*id).to_owned()).collect()
    }

    #[test]
    fn a_shell_that_starts_after_arming_fires_once() {
        let mut watch = ShellTransitionWatch::default();
        watch.arm(running(&[]));
        assert!(!watch.observe(&running(&[])));
        assert!(watch.observe(&running(&["sh_1"])));
        assert!(
            !watch.observe(&running(&["sh_1"])),
            "the same running shell must not fire twice"
        );
        assert!(
            !watch.observe(&running(&["sh_1", "sh_2"])),
            "a later shell is not backgrounded without another steer"
        );
    }

    #[test]
    fn a_shell_already_seen_does_not_fire_when_the_watch_arms() {
        let mut watch = ShellTransitionWatch::default();
        // after_steer_admitted only arms when nothing was blocking, but a
        // stale projection must not turn an old shell into a new one.
        watch.arm(running(&["sh_1"]));
        assert!(!watch.observe(&running(&["sh_1"])));
    }

    #[test]
    fn arming_replaces_a_baseline_observed_for_another_session() {
        let mut watch = ShellTransitionWatch::default();
        // Shell ids are only unique per session: A's `sh_1` is not B's.
        watch.observe(&running(&["sh_1"]));
        watch.arm(running(&[]));
        assert!(
            watch.observe(&running(&["sh_1"])),
            "B's first shell fires even though A once ran a shell with that id"
        );
    }

    #[test]
    fn two_steers_share_one_one_shot_intent() {
        let mut watch = ShellTransitionWatch::default();
        watch.arm(running(&[]));
        watch.arm(running(&[]));
        assert!(watch.observe(&running(&["sh_1"])));
        assert!(!watch.observe(&running(&["sh_2"])));
    }

    #[test]
    fn pending_read_claim_coalesces_until_the_running_read_settles() {
        use super::super::requests::RequestId;
        use super::super::SessionPendingReads;

        let mut reads = SessionPendingReads::default();
        assert!(reads.claim(RequestId(1)));
        assert!(!reads.claim(RequestId(2)), "second read coalesces");
        assert!(!reads.settle(RequestId(2)), "a stale id releases nothing");
        assert!(
            reads.settle(RequestId(1)),
            "the running read owes a follow-up"
        );
        assert!(
            !reads.settle(RequestId(1)),
            "the follow-up is owed only once"
        );
        assert!(reads.claim(RequestId(3)));
    }

    #[test]
    fn disarming_on_idle_or_reconnect_clears_the_intent() {
        let mut watch = ShellTransitionWatch::default();
        watch.arm(running(&[]));
        watch.disarm();
        assert!(!watch.observe(&running(&["sh_late"])));
    }
}
