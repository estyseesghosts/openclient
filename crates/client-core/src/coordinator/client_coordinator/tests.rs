use crate::admission::ComposerContent;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use runtime::RuntimeError;
use runtime::SubmissionId;
use runtime::SubmissionOutcome;

use super::ClientCoordinator;
use super::PromptSettlement;
use crate::admission::DraftDisposition;
use crate::operation::OperationId;
use crate::operation::OperationKind;
use crate::operation::OperationOutcome;

#[test]
fn stopped_submission_preserves_its_draft_and_other_servers_pending_work() {
    let first = SessionKey::new(
        ServerId::new(),
        SessionId::try_new("ses_first").expect("session id"),
    );
    let second = SessionKey::new(
        ServerId::new(),
        SessionId::try_new("ses_second").expect("session id"),
    );
    let mut client = ClientCoordinator::new();
    client.drafts_mut().begin_submission(
        OperationId::new(1),
        first.clone(),
        "first draft".to_owned(),
    );
    client.drafts_mut().begin_submission(
        OperationId::new(2),
        second.clone(),
        "second draft".to_owned(),
    );

    let stopped = OperationOutcome::new(
        OperationId::new(1),
        OperationKind::Prompt,
        Some(first.clone()),
        Err(RuntimeError::SupervisorStopped),
    );
    let PromptSettlement::Finished(finished) =
        client.settle_prompt(stopped, None, ComposerContent::Empty)
    else {
        panic!("stopped submission must return its draft");
    };
    assert_eq!(finished.pending.session, first);
    assert_eq!(finished.pending.draft, "first draft");
    assert_eq!(finished.disposition, DraftDisposition::Keep);
    assert_eq!(client.drafts().pending_len(), 1);

    let other = OperationOutcome::new(
        OperationId::new(2),
        OperationKind::Prompt,
        Some(second.clone()),
        Ok(SubmissionOutcome::Unknown {
            submission: SubmissionId::new(2),
            reason: "connection lost".to_owned(),
        }),
    );
    let PromptSettlement::Finished(finished) =
        client.settle_prompt(other, None, ComposerContent::Empty)
    else {
        panic!("the other submission must remain pending");
    };
    assert_eq!(finished.pending.session, second);
    assert_eq!(finished.pending.draft, "second draft");
    assert_eq!(finished.disposition, DraftDisposition::Keep);
    assert_eq!(client.drafts().pending_len(), 0);
}

#[test]
fn shutdown_forgets_ancestry_proofs() {
    use identity::ConnectionEpoch;

    let server = ServerId::new();
    let displayed = SessionKey::new(server, SessionId::try_new("ses_shown").expect("session id"));
    let request = SessionKey::new(server, SessionId::try_new("ses_child").expect("session id"));
    let mut client = ClientCoordinator::<String>::new();
    client.verified_ancestry.insert(
        (displayed, request),
        super::AncestryProof {
            epoch: ConnectionEpoch::new(1),
            supervisor_token: 1,
        },
    );
    client.shutdown();
    assert!(
        client.verified_ancestry.is_empty(),
        "a proof from the dead connection must not authorize a reused coordinator"
    );
}

#[test]
fn a_stale_ancestry_check_does_not_evict_a_newer_proof() {
    use identity::ConnectionEpoch;

    use super::AncestryCheck;
    use runtime::ancestry::AncestryVerdict;

    let server = ServerId::new();
    let displayed = SessionKey::new(server, SessionId::try_new("ses_shown").expect("session id"));
    let request = SessionKey::new(server, SessionId::try_new("ses_child").expect("session id"));
    let key = (displayed.clone(), request.clone());
    let mut client = ClientCoordinator::<String>::new();
    client.supervisor_tokens.insert(server, 7);
    client.verified_ancestry.insert(
        key.clone(),
        super::AncestryProof {
            epoch: ConnectionEpoch::new(2),
            supervisor_token: 7,
        },
    );

    // An older check (epoch 1) finishing after the newer proof lands.
    let stale = AncestryCheck {
        displayed: displayed.clone(),
        request: request.clone(),
        epoch: ConnectionEpoch::new(1),
        supervisor_token: 7,
        verdict: AncestryVerdict::Verified { depth: 0 },
    };
    client.record_ancestry(&stale);
    assert_eq!(
        client.verified_ancestry.get(&key).map(|proof| proof.epoch),
        Some(ConnectionEpoch::new(2)),
        "the stale check must not evict the newer proof"
    );

    // A check on the proof's own epoch still refutes and evicts it.
    let current = AncestryCheck {
        displayed,
        request,
        epoch: ConnectionEpoch::new(2),
        supervisor_token: 7,
        verdict: AncestryVerdict::Unrelated(runtime::ancestry::UnrelatedReason::ReachedRoot),
    };
    client.record_ancestry(&current);
    assert!(!client.verified_ancestry.contains_key(&key));
}

#[test]
fn an_unresolved_check_does_not_evict_a_verified_proof() {
    use identity::ConnectionEpoch;

    use super::AncestryCheck;
    use runtime::ancestry::AncestryVerdict;

    let server = ServerId::new();
    let displayed = SessionKey::new(server, SessionId::try_new("ses_shown").expect("session id"));
    let request = SessionKey::new(server, SessionId::try_new("ses_child").expect("session id"));
    let key = (displayed.clone(), request.clone());
    let mut client = ClientCoordinator::<String>::new();
    client.supervisor_tokens.insert(server, 7);
    client.verified_ancestry.insert(
        key.clone(),
        super::AncestryProof {
            epoch: ConnectionEpoch::new(2),
            supervisor_token: 7,
        },
    );

    // A concurrent second check on the same epoch and token that
    // times out must not destroy the proof the first one verified.
    let unresolved = AncestryCheck {
        displayed,
        request,
        epoch: ConnectionEpoch::new(2),
        supervisor_token: 7,
        verdict: AncestryVerdict::Unresolved(runtime::ancestry::UnresolvedReason::Saturated),
    };
    client.record_ancestry(&unresolved);
    assert_eq!(
        client.verified_ancestry.get(&key).map(|proof| proof.epoch),
        Some(ConnectionEpoch::new(2)),
        "an unresolved check must keep a verified proof"
    );
}

#[test]
fn a_check_from_a_replaced_supervisor_cannot_land_on_its_replacement() {
    use identity::ConnectionEpoch;

    use super::AncestryCheck;
    use runtime::ancestry::AncestryVerdict;

    let server = ServerId::new();
    let displayed = SessionKey::new(server, SessionId::try_new("ses_shown").expect("session id"));
    let request = SessionKey::new(server, SessionId::try_new("ses_child").expect("session id"));
    let key = (displayed.clone(), request.clone());
    let mut client = ClientCoordinator::<String>::new();
    // The replacement supervisor is attached with token 8 and, having
    // restarted, is also on epoch 1. No attached snapshot exists in
    // this unit test, so epoch equality alone would have admitted
    // the dead supervisor's check; the token must refuse it.
    client.supervisor_tokens.insert(server, 8);
    let dead = AncestryCheck {
        displayed,
        request,
        epoch: ConnectionEpoch::new(1),
        supervisor_token: 7,
        verdict: AncestryVerdict::Verified { depth: 0 },
    };
    client.record_ancestry(&dead);
    assert!(
        !client.verified_ancestry.contains_key(&key),
        "a proof from the dead supervisor must not authorize a reply on its replacement"
    );

    // Nor may the dead supervisor's refutation evict a proof the
    // replacement recorded in the meantime.
    client.verified_ancestry.insert(
        key.clone(),
        super::AncestryProof {
            epoch: ConnectionEpoch::new(1),
            supervisor_token: 8,
        },
    );
    let dead_refutation = AncestryCheck {
        epoch: ConnectionEpoch::new(1),
        supervisor_token: 7,
        verdict: AncestryVerdict::Unrelated(runtime::ancestry::UnrelatedReason::ReachedRoot),
        ..dead.clone()
    };
    client.record_ancestry(&dead_refutation);
    assert!(
        client.verified_ancestry.contains_key(&key),
        "the dead supervisor must not evict the replacement's proof"
    );
}
