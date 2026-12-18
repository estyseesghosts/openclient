//! Session-qualified recoverable drafts and the prompt-admission lifecycle.
//!
//! Admission policy itself lives in [`crate::AdmissionState`]. This coordinator
//! adds the application-level rule that drafts belong to exact qualified
//! sessions: a draft remembered for A can never be restored into B, and a later
//! session that reuses A's upstream id on another server is a different key.
//!
//! The stored draft type is opaque to this module, so attachment and mention
//! models stay with the frontend.

use std::collections::BTreeMap;
use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;

use identity::SessionKey;
use runtime::SubmissionOutcome;

use crate::admission::plan_draft_transfer;
use crate::admission::AdmissionState;
use crate::admission::ComposerContent;
use crate::admission::DraftTransfer;
use crate::admission::FinishedSubmission;
use crate::admission::PendingSubmission;
use crate::dispatch_guard::Admission;
use crate::dispatch_guard::DispatchGuard;
use crate::dispatch_guard::RetirementLedger;
use crate::notice::Notice;
use crate::operation::OperationId;

/// One remembered draft per qualified session for the current application run.
#[derive(Debug)]
pub struct DraftCoordinator<D> {
    admission: AdmissionState<D>,
    remembered: BTreeMap<SessionKey, D>,
    retirements: RetirementLedger,
}

impl<D> Default for DraftCoordinator<D> {
    fn default() -> Self {
        Self {
            admission: AdmissionState::new(),
            remembered: BTreeMap::new(),
            retirements: RetirementLedger::default(),
        }
    }
}

impl<D> DraftCoordinator<D> {
    /// Creates empty draft state.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records an edit to one session's composer and returns its generation.
    pub fn edited(&mut self, session: &SessionKey) -> u64 {
        self.admission.edited(session)
    }

    /// Counts an edit only when `content` differs from what the session's
    /// composer last held. Returns the new generation when it does.
    pub fn observe(&mut self, session: &SessionKey, content: &impl Hash) -> Option<u64> {
        self.admission.observe(session, fingerprint(content))
    }

    /// Notes what a composer was loaded with, without counting an edit.
    pub fn baseline(&mut self, session: &SessionKey, content: &impl Hash) {
        self.admission.baseline(session, fingerprint(content));
    }

    /// Current edit generation of one session's composer.
    #[must_use]
    pub fn generation(&self, session: &SessionKey) -> u64 {
        self.admission.generation(session)
    }

    /// Stores a complete draft for one session, replacing any previous one.
    pub fn remember(&mut self, session: SessionKey, draft: D) {
        self.remembered.insert(session, draft);
    }

    /// Removes and returns the draft for one session.
    pub fn take(&mut self, session: &SessionKey) -> Option<D> {
        self.remembered.remove(session)
    }

    /// Removes and returns the draft, or builds the default when none was
    /// remembered.
    pub fn take_or_default(&mut self, session: &SessionKey) -> D
    where
        D: Default,
    {
        self.remembered.remove(session).unwrap_or_default()
    }

    /// Forgets a session that no longer exists.
    ///
    /// The draft is discarded, never reassigned to the next conversation.
    pub fn forget(&mut self, session: &SessionKey) {
        self.remembered.remove(session);
    }

    /// Whether a draft is remembered for this exact session.
    #[must_use]
    pub fn contains(&self, session: &SessionKey) -> bool {
        self.remembered.contains_key(session)
    }

    /// Number of remembered session drafts.
    #[must_use]
    pub fn remembered_len(&self) -> usize {
        self.remembered.len()
    }

    /// Decides where outgoing composer text belongs during a session change.
    #[must_use]
    pub fn transfer(
        previous: Option<&SessionKey>,
        current: Option<&SessionKey>,
        text: &str,
    ) -> DraftTransfer {
        plan_draft_transfer(previous, current, text)
    }

    /// Queues a prompt that has been handed to the supervisor.
    /// Returns the composer generation, or `None` when this operation
    /// identity is already in flight and the submission was refused.
    pub fn begin_submission(
        &mut self,
        operation: OperationId,
        session: SessionKey,
        draft: D,
    ) -> Option<u64> {
        self.admission
            .begin_submission(operation.get(), session, draft)
    }

    /// Watches one queued operation for a dropped dispatch.
    pub(crate) fn guard(&self, operation: OperationId) -> DispatchGuard {
        self.retirements.guard(operation)
    }

    /// Removes the submissions whose dispatch was dropped, with their drafts.
    ///
    /// A report whose submission is no longer pending (settled another
    /// way, or from before a clear) is put back in the ledger rather than
    /// silently consumed, so its classification is not lost unnoticed.
    pub(crate) fn take_dropped(&mut self) -> Vec<(PendingSubmission<D>, Admission)> {
        let dropped = self.retirements.drain();
        let mut retired = Vec::new();
        let mut orphans = Vec::new();
        for (operation, admission) in dropped {
            match self.admission.finish_stopped(operation.get()) {
                Some(finished) => retired.push((finished.pending, admission)),
                None => orphans.push((operation, admission)),
            }
        }
        self.retirements.restore(orphans);
        retired
    }

    /// Removes every outstanding submission; those not proven unsent may be
    /// held by the server.
    pub(crate) fn take_outstanding(&mut self) -> Vec<(PendingSubmission<D>, Admission)> {
        let mut retired = self.take_dropped();
        let outstanding: Vec<u64> = self.admission.pending().map(|item| item.action).collect();
        retired.extend(outstanding.into_iter().filter_map(|action| {
            let finished = self.admission.finish_stopped(action)?;
            Some((finished.pending, Admission::Unknown))
        }));
        retired
    }

    /// Applies a server-proved outcome to the submission that produced it.
    pub fn finish(
        &mut self,
        operation: OperationId,
        outcome: &SubmissionOutcome,
        current_session: Option<&SessionKey>,
        composer_empty: ComposerContent,
    ) -> Option<FinishedSubmission<D>> {
        self.admission
            .finish(operation.get(), outcome, current_session, composer_empty)
    }

    /// Refuses a submission because the conversation must reconcile first.
    pub fn block_for_reconciliation(&mut self) {
        self.admission.block_for_reconciliation();
    }

    /// Reports a stopped supervisor without discarding pending drafts.
    pub fn stopped(&mut self) {
        self.admission.stopped();
    }

    /// Settles the unclassified operation and returns its recoverable draft.
    pub fn finish_stopped(&mut self, operation: OperationId) -> Option<FinishedSubmission<D>> {
        self.admission.finish_stopped(operation.get())
    }

    /// Removes the reader-facing notice.
    pub fn dismiss_notice(&mut self) {
        self.admission.dismiss_notice();
    }

    /// Current reader-facing notice text.
    #[must_use]
    pub fn notice(&self) -> Option<&str> {
        self.admission.notice()
    }

    /// Current notice with its typed severity.
    #[must_use]
    pub fn notice_detail(&self) -> Option<&Notice> {
        self.admission.notice_detail()
    }

    /// Number of prompts awaiting a proved outcome.
    #[must_use]
    pub fn pending_len(&self) -> usize {
        self.admission.pending_len()
    }

    /// Pending submissions, oldest first, for diagnostics and tests.
    pub fn pending(&self) -> impl Iterator<Item = &PendingSubmission<D>> + '_ {
        self.admission.pending()
    }

    /// Drops remembered drafts and admission state.
    ///
    /// The retirement ledger is reset with them: reports queued before
    /// the clear belong to the discarded lifecycle, and guards still
    /// outstanding report into the discarded ledger when they drop, so
    /// they cannot surface as orphans in the next lifecycle.
    pub fn clear(&mut self) {
        self.remembered.clear();
        self.admission = AdmissionState::new();
        self.retirements = RetirementLedger::default();
    }
}

/// Compared only within one run, never persisted.
fn fingerprint(content: &impl Hash) -> u64 {
    let mut hasher = DefaultHasher::new();
    content.hash(&mut hasher);
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;
    use runtime::SubmissionId;
    use runtime::SubmissionOutcome;

    use super::DraftCoordinator;
    use crate::admission::ComposerContent;
    use crate::admission::DraftDisposition;
    use crate::operation::OperationId;

    fn session(server: ServerId, name: &str) -> SessionKey {
        SessionKey::new(server, SessionId::try_new(name).expect("session id"))
    }

    fn outcome() -> SubmissionOutcome {
        SubmissionOutcome::Unknown {
            submission: SubmissionId::new(1),
            reason: "test".into(),
        }
    }

    #[test]
    fn drafts_are_never_assigned_to_a_same_named_session_on_another_server() {
        let first = ServerId::new();
        let second = ServerId::new();
        let a = session(first, "ses_a");
        let foreign = session(second, "ses_a");
        let mut drafts = DraftCoordinator::new();
        drafts.remember(a.clone(), "first".to_owned());
        assert_eq!(drafts.take(&foreign), None);
        assert_eq!(drafts.take(&a), Some("first".to_owned()));
    }

    #[test]
    fn a_late_outcome_settles_its_own_prompt_by_operation_identity() {
        let a = session(ServerId::new(), "ses_a");
        let b = session(ServerId::new(), "ses_b");
        let first = OperationId::new(1);
        let second = OperationId::new(2);
        let mut drafts = DraftCoordinator::new();
        drafts.begin_submission(first, a.clone(), "first".to_owned());
        drafts.begin_submission(second, b.clone(), "second".to_owned());

        let finished = drafts
            .finish(second, &outcome(), Some(&a), ComposerContent::Empty)
            .expect("second submission");
        assert_eq!(finished.pending.draft, "second", "wrong draft settled");
        assert_eq!(drafts.pending_len(), 1);

        let finished = drafts
            .finish(first, &outcome(), Some(&a), ComposerContent::Empty)
            .expect("first submission");
        assert_eq!(finished.pending.draft, "first");
        assert_eq!(drafts.pending_len(), 0);
    }

    #[test]
    fn clear_resets_the_retirement_ledger_and_orphans_are_not_consumed() {
        use crate::dispatch_guard::Admission;

        let a = session(ServerId::new(), "ses_a");
        let mut drafts = DraftCoordinator::new();
        drafts.begin_submission(OperationId::new(1), a.clone(), "first".to_owned());
        let stale_guard = drafts.guard(OperationId::new(1));
        drafts.clear();
        // The pre-clear guard now reports into the discarded ledger, and
        // the report queued before the clear is gone with that lifecycle.
        drop(stale_guard);
        assert!(drafts.retirements.drain().is_empty());

        // A report whose submission already settled is an orphan: it is
        // put back, not silently consumed by take_dropped.
        drafts.begin_submission(OperationId::new(2), a.clone(), "second".to_owned());
        let guard = drafts.guard(OperationId::new(2));
        drop(guard);
        let finished = drafts
            .finish(
                OperationId::new(2),
                &outcome(),
                Some(&a),
                ComposerContent::Empty,
            )
            .expect("settled by its outcome");
        assert_eq!(finished.pending.draft, "second");
        assert!(drafts.take_dropped().is_empty());
        assert_eq!(
            drafts.retirements.drain(),
            vec![(OperationId::new(2), Admission::NotSent)],
            "the orphan report must be retained for its owner"
        );
    }

    #[test]
    fn unchanged_content_and_other_sessions_are_not_edits() {
        let a = session(ServerId::new(), "ses_a");
        let b = session(ServerId::new(), "ses_b");
        let mut drafts: DraftCoordinator<String> = DraftCoordinator::new();
        drafts.baseline(&a, &"");
        assert_eq!(drafts.observe(&a, &""), None, "a focus change is no edit");
        assert_eq!(drafts.observe(&a, &"x"), Some(1));
        assert_eq!(drafts.observe(&a, &"x"), None);
        drafts.edited(&b);
        assert_eq!(drafts.generation(&a), 1, "another composer changed");
    }

    #[test]
    fn typing_elsewhere_does_not_stop_a_rejected_prompt_being_restored() {
        let a = session(ServerId::new(), "ses_a");
        let b = session(ServerId::new(), "ses_b");
        let mut drafts = DraftCoordinator::new();
        drafts.begin_submission(OperationId::new(1), a.clone(), "sent".to_owned());
        drafts.baseline(&a, &"");
        assert_eq!(drafts.observe(&a, &""), None, "clearing after send");
        drafts.edited(&b);
        let rejected = SubmissionOutcome::NotAdmitted {
            submission: SubmissionId::new(1),
            reason: "refused".into(),
        };
        let finished = drafts
            .finish(
                OperationId::new(1),
                &rejected,
                Some(&a),
                ComposerContent::Empty,
            )
            .expect("pending");
        assert_eq!(finished.disposition, DraftDisposition::Restore);
    }

    #[test]
    fn a_duplicate_outcome_cannot_settle_another_prompt() {
        let a = session(ServerId::new(), "ses_a");
        let mut drafts = DraftCoordinator::new();
        drafts.begin_submission(OperationId::new(1), a.clone(), "only".to_owned());
        assert!(drafts
            .finish(
                OperationId::new(2),
                &outcome(),
                Some(&a),
                ComposerContent::Empty
            )
            .is_none());
        assert_eq!(
            drafts.pending_len(),
            1,
            "the real submission is still pending"
        );
        assert!(drafts
            .finish(
                OperationId::new(1),
                &outcome(),
                Some(&a),
                ComposerContent::Empty
            )
            .is_some());
    }
}
