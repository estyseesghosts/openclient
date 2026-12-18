//! Prompt admission: the frontend-independent lifecycle of an authored prompt.
//!
//! A prompt is recoverable until the server proves admission. This module owns
//! that rule so every frontend applies the same policy:
//!
//! - Only `Accepted` removes the stored draft.
//! - A definite `NotAdmitted` restores it only when the reader is still in the
//!   same session, has not edited since, and the composer is empty.
//! - `Unknown` always keeps the draft; it is never silently resent.
//!
//! Outcomes settle the submission with the matching action identity, even
//! when requests on different servers complete out of order.

use std::collections::BTreeMap;
use std::collections::VecDeque;

use identity::SessionKey;
use runtime::SubmissionOutcome;

use crate::notice::Notice;

/// Where the composer text belongs while the active session changes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DraftTransfer {
    /// Nothing to move.
    Keep,
    /// The outgoing session's stored draft should be removed.
    Remove(SessionKey),
    /// The outgoing text should be written under this session.
    Save {
        /// Owning session.
        session: SessionKey,
        /// Text to persist.
        text: String,
    },
}

/// What to do with a submission's recoverable draft after the server answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DraftDisposition {
    /// Admission is proved: delete the stored draft.
    Remove,
    /// The submission was refused and the reader has not typed since: restore it.
    Restore,
    /// Keep the stored draft untouched.
    Keep,
}

/// One prompt whose admission the server has not decided yet.
#[derive(Clone, Debug)]
pub struct PendingSubmission<D> {
    /// Client-generated identity of this submission closure. It is independent
    /// of the runtime's `SubmissionId`, which the client learns only with the
    /// outcome; the closure that made the request already knows this value.
    pub action: u64,
    /// Session the prompt was sent to.
    pub session: SessionKey,
    /// Exactly the draft that was sent, retained until acceptance is proved.
    pub draft: D,
    /// Composer generation when the attempt began; a later edit supersedes
    /// restoring the old draft.
    pub generation: u64,
}

/// One finished submission: the queue entry and what to do with its draft.
#[derive(Clone, Debug)]
pub struct FinishedSubmission<D> {
    /// The prompt that received this outcome.
    pub pending: PendingSubmission<D>,
    /// Draft action derived from the outcome and the current composer.
    pub disposition: DraftDisposition,
}

/// Whether the reader is still in the session the submission was sent from.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionMatch {
    /// The reader is still in the submission's session.
    Same,
    /// The reader has moved to another session, or to none.
    Different,
}

/// Whether the composer changed after the submission began.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EditState {
    /// The composer changed after the submission began.
    Edited,
    /// The composer has not changed since the submission began.
    Unedited,
}

/// Whether the composer holds any text at decision time.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ComposerContent {
    /// The composer holds no text.
    Empty,
    /// The composer holds text.
    HasText,
}

/// Decides the fate of a submission's stored draft.
///
/// Only a proved acceptance removes it. A definite rejection restores it when
/// the reader is still in that session, has not edited since, and the composer
/// is empty. Unknown admission always keeps it.
#[must_use]
pub fn draft_disposition(
    outcome: &SubmissionOutcome,
    same_session: SessionMatch,
    edited_since: EditState,
    composer_empty: ComposerContent,
) -> DraftDisposition {
    match outcome {
        SubmissionOutcome::Accepted { .. } => {
            if same_session == SessionMatch::Different || edited_since == EditState::Unedited {
                DraftDisposition::Remove
            } else {
                DraftDisposition::Keep
            }
        }
        SubmissionOutcome::NotAdmitted { .. } => {
            if same_session == SessionMatch::Same
                && edited_since == EditState::Unedited
                && composer_empty == ComposerContent::Empty
            {
                DraftDisposition::Restore
            } else {
                DraftDisposition::Keep
            }
        }
        SubmissionOutcome::Unknown { .. } => DraftDisposition::Keep,
    }
}

/// Decides where composer text belongs during a session change.
#[must_use]
pub fn plan_draft_transfer(
    previous: Option<&SessionKey>,
    current: Option<&SessionKey>,
    text: &str,
) -> DraftTransfer {
    let Some(previous) = previous else {
        return DraftTransfer::Keep;
    };
    if Some(previous) == current {
        return DraftTransfer::Keep;
    }
    if text.trim().is_empty() {
        DraftTransfer::Remove(previous.clone())
    } else {
        DraftTransfer::Save {
            session: previous.clone(),
            text: text.to_owned(),
        }
    }
}

/// Frontend-independent admission queue and edit generation.
///
/// `D` is the frontend's complete recoverable draft. It is never inspected,
/// only stored and returned, so attachment or text models stay with the
/// renderer while the admission rules stay here.
#[derive(Debug)]
pub struct AdmissionState<D> {
    edits: BTreeMap<SessionKey, ComposerEdits>,
    pending: VecDeque<PendingSubmission<D>>,
    notice: Option<Notice>,
}

/// How often one session's composer changed, and what it last held.
#[derive(Clone, Copy, Debug, Default)]
struct ComposerEdits {
    generation: u64,
    fingerprint: Option<u64>,
}

impl<D> Default for AdmissionState<D> {
    fn default() -> Self {
        Self {
            edits: BTreeMap::new(),
            pending: VecDeque::new(),
            notice: None,
        }
    }
}

impl<D> AdmissionState<D> {
    /// Creates empty admission state.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records an edit to one session's composer and returns its generation.
    pub fn edited(&mut self, session: &SessionKey) -> u64 {
        let edits = self.edits.entry(session.clone()).or_default();
        edits.generation = edits.generation.wrapping_add(1);
        edits.generation
    }

    /// Records an edit only if the composer content differs from what it last
    /// held, so focus changes and programmatic reloads are not edits.
    pub fn observe(&mut self, session: &SessionKey, fingerprint: u64) -> Option<u64> {
        let edits = self.edits.entry(session.clone()).or_default();
        if edits.fingerprint == Some(fingerprint) {
            return None;
        }
        edits.fingerprint = Some(fingerprint);
        Some(self.edited(session))
    }

    /// Notes what a composer was loaded with, without counting an edit.
    pub fn baseline(&mut self, session: &SessionKey, fingerprint: u64) {
        self.edits.entry(session.clone()).or_default().fingerprint = Some(fingerprint);
    }

    /// Current edit generation of one session's composer.
    #[must_use]
    pub fn generation(&self, session: &SessionKey) -> u64 {
        self.edits.get(session).map_or(0, |edits| edits.generation)
    }

    /// Queues a prompt that has been handed to the supervisor.
    ///
    /// `action` is the caller's identity for the completion closure. It must be
    /// unique among in-flight submissions; a reusable counter is sufficient,
    /// and the coordinator that issues identities owns that uniqueness.
    /// A duplicate is refused (`None`, state untouched): settling matches
    /// the first entry with an action, so a duplicate would settle the
    /// wrong draft.
    pub fn begin_submission(&mut self, action: u64, session: SessionKey, draft: D) -> Option<u64> {
        if self.pending.iter().any(|pending| pending.action == action) {
            return None;
        }
        let generation = self.edited(&session);
        self.pending.push_back(PendingSubmission {
            action,
            session,
            draft,
            generation,
        });
        self.notice = None;
        Some(generation)
    }

    /// Applies a server-proved outcome to the submission that produced it.
    ///
    /// Matching the action identity, not the queue front, keeps a completion
    /// order-independent: two in-flight prompts may settle in either order, and
    /// a duplicate or cancelled completion finds no entry instead of consuming
    /// another draft.
    pub fn finish(
        &mut self,
        action: u64,
        outcome: &SubmissionOutcome,
        current_session: Option<&SessionKey>,
        composer_empty: ComposerContent,
    ) -> Option<FinishedSubmission<D>> {
        let index = self
            .pending
            .iter()
            .position(|pending| pending.action == action)?;
        let pending = self.pending.remove(index)?;
        let same_session = if current_session == Some(&pending.session) {
            SessionMatch::Same
        } else {
            SessionMatch::Different
        };
        let edited_since = if self.generation(&pending.session) == pending.generation {
            EditState::Unedited
        } else {
            EditState::Edited
        };
        self.notice = match outcome {
            SubmissionOutcome::Accepted { .. } => None,
            SubmissionOutcome::NotAdmitted { reason, .. } => Some(Notice::warning(reason.clone())),
            SubmissionOutcome::Unknown { reason, .. } => Some(Notice::warning(format!(
                "{reason}. The draft is kept; try again in a moment."
            ))),
        };
        let disposition = draft_disposition(outcome, same_session, edited_since, composer_empty);
        Some(FinishedSubmission {
            pending,
            disposition,
        })
    }

    /// Refuses a submission because the conversation must reconcile first.
    pub fn block_for_reconciliation(&mut self) {
        self.notice = Some(Notice::info(
            "Catching up with this conversation; send again in a moment.",
        ));
    }

    /// Reports a stopped supervisor without changing pending submissions.
    pub fn stopped(&mut self) {
        self.notice = Some(Notice::warning(
            "The server connection stopped; your draft is kept.",
        ));
    }

    /// Settles one unclassified submission and returns its recoverable draft.
    pub fn finish_stopped(&mut self, action: u64) -> Option<FinishedSubmission<D>> {
        let index = self
            .pending
            .iter()
            .position(|pending| pending.action == action)?;
        let pending = self.pending.remove(index)?;
        self.stopped();
        Some(FinishedSubmission {
            pending,
            disposition: DraftDisposition::Keep,
        })
    }

    /// Removes the reader-facing notice after its display time. Pending
    /// submissions, generation and draft disposition are not affected.
    pub fn dismiss_notice(&mut self) {
        self.notice = None;
    }

    /// Current reader-facing notice text.
    #[must_use]
    pub fn notice(&self) -> Option<&str> {
        self.notice.as_deref()
    }

    /// Current notice with its typed severity.
    #[must_use]
    pub fn notice_detail(&self) -> Option<&Notice> {
        self.notice.as_ref()
    }

    /// Number of prompts awaiting a proved outcome.
    #[must_use]
    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    /// Pending submissions in submission order.
    pub fn pending(&self) -> impl Iterator<Item = &PendingSubmission<D>> + '_ {
        self.pending.iter()
    }
}

#[cfg(test)]
mod tests {
    use identity::ServerId;
    use identity::SessionId;
    use runtime::SubmissionId;
    use runtime::SubmissionOutcome;

    use super::AdmissionState;
    use super::ComposerContent;
    use super::DraftDisposition;
    use super::DraftTransfer;
    use super::EditState;
    use super::SessionMatch;

    fn session(name: &str) -> identity::SessionKey {
        identity::SessionKey::new(
            ServerId::new(),
            SessionId::try_new(name).expect("session id"),
        )
    }

    fn rejected(id: u64) -> SubmissionOutcome {
        SubmissionOutcome::NotAdmitted {
            submission: SubmissionId::new(id),
            reason: "refused".into(),
        }
    }

    fn unknown(id: u64) -> SubmissionOutcome {
        SubmissionOutcome::Unknown {
            submission: SubmissionId::new(id),
            reason: "timeout".into(),
        }
    }

    #[test]
    fn an_unknown_outcome_always_keeps_the_draft() {
        assert_eq!(
            super::draft_disposition(
                &unknown(1),
                SessionMatch::Same,
                EditState::Unedited,
                ComposerContent::Empty
            ),
            DraftDisposition::Keep
        );
        assert_eq!(
            super::draft_disposition(
                &unknown(1),
                SessionMatch::Different,
                EditState::Edited,
                ComposerContent::HasText
            ),
            DraftDisposition::Keep
        );
    }

    #[test]
    fn a_rejection_restores_only_an_untouched_empty_composer() {
        assert_eq!(
            super::draft_disposition(
                &rejected(1),
                SessionMatch::Same,
                EditState::Unedited,
                ComposerContent::Empty
            ),
            DraftDisposition::Restore
        );
        assert_eq!(
            super::draft_disposition(
                &rejected(1),
                SessionMatch::Different,
                EditState::Unedited,
                ComposerContent::Empty
            ),
            DraftDisposition::Keep
        );
        assert_eq!(
            super::draft_disposition(
                &rejected(1),
                SessionMatch::Same,
                EditState::Edited,
                ComposerContent::Empty
            ),
            DraftDisposition::Keep
        );
        assert_eq!(
            super::draft_disposition(
                &rejected(1),
                SessionMatch::Same,
                EditState::Unedited,
                ComposerContent::HasText
            ),
            DraftDisposition::Keep
        );
    }

    #[test]
    fn a_duplicate_action_id_is_refused_not_queued() {
        let mut state = AdmissionState::new();
        let first = session("ses_1");
        assert!(state
            .begin_submission(1, first.clone(), "first".to_owned())
            .is_some());
        assert_eq!(
            state.begin_submission(1, session("ses_2"), "second".to_owned()),
            None,
            "a duplicate in-flight action must not queue behind the first"
        );
        assert_eq!(state.pending_len(), 1);
        let finished = state
            .finish(1, &unknown(1), Some(&first), ComposerContent::Empty)
            .expect("the first draft settles");
        assert_eq!(finished.pending.draft, "first");
        // Once settled, the identity may be reused.
        assert!(state
            .begin_submission(1, first, "again".to_owned())
            .is_some());
    }

    #[test]
    fn submissions_settle_by_action_identity_even_out_of_order() {
        let mut state = AdmissionState::new();
        let first = session("ses_1");
        let second = session("ses_2");
        state.begin_submission(1, first.clone(), "first".to_owned());
        state.begin_submission(2, second.clone(), "second".to_owned());
        assert_eq!(state.pending_len(), 2);

        // The second request finishes first. It must settle the second draft,
        // not consume the first queued entry.
        let finished = state
            .finish(2, &unknown(1), Some(&second), ComposerContent::Empty)
            .expect("second submission");
        assert_eq!(finished.pending.draft, "second");
        assert_eq!(finished.pending.session, second);
        assert_eq!(state.pending_len(), 1);

        let finished = state
            .finish(1, &rejected(2), Some(&first), ComposerContent::Empty)
            .expect("first submission");
        assert_eq!(finished.pending.draft, "first");
        // Sending in another session is not an edit here, so the older rejection
        // still restores into its own empty composer.
        assert_eq!(finished.disposition, DraftDisposition::Restore);
        assert_eq!(state.pending_len(), 0);
    }

    #[test]
    fn a_duplicate_completion_cannot_consume_another_draft() {
        let mut state = AdmissionState::new();
        let first = session("ses_1");
        state.begin_submission(1, first.clone(), "first".to_owned());
        state.begin_submission(2, session("ses_2"), "second".to_owned());

        drop(
            state
                .finish(1, &unknown(1), Some(&first), ComposerContent::Empty)
                .expect("first"),
        );
        assert!(
            state
                .finish(1, &unknown(1), Some(&first), ComposerContent::Empty)
                .is_none(),
            "a repeated action id is ignored"
        );
        assert_eq!(state.pending_len(), 1);
        assert!(state
            .finish(99, &unknown(9), Some(&first), ComposerContent::Empty)
            .is_none());
        assert_eq!(state.pending_len(), 1);
    }

    #[test]
    fn a_stop_settles_only_its_own_submission() {
        let mut state = AdmissionState::new();
        state.begin_submission(1, session("ses_1"), "first".to_owned());
        state.begin_submission(2, session("ses_2"), "second".to_owned());
        let finished = state.finish_stopped(1).expect("first submission");
        assert_eq!(finished.pending.draft, "first");
        assert_eq!(finished.disposition, DraftDisposition::Keep);
        assert_eq!(state.pending_len(), 1);
        assert!(state
            .finish(1, &unknown(2), None, ComposerContent::Empty)
            .is_none());
        let second = state
            .finish(2, &unknown(2), None, ComposerContent::Empty)
            .expect("second submission");
        assert_eq!(second.pending.draft, "second");
    }

    #[test]
    fn dismiss_notice_clears_only_the_notice() {
        let mut state = AdmissionState::new();
        let session = session("ses_1");
        state.begin_submission(1, session.clone(), "draft".to_owned());
        state.block_for_reconciliation();
        assert!(state.notice().is_some(), "the guard produced a notice");
        let generation = state.generation(&session);

        state.dismiss_notice();

        assert!(state.notice().is_none(), "the notice expired");
        assert_eq!(
            state.generation(&session),
            generation,
            "dismissing is not an edit"
        );
        assert_eq!(state.pending_len(), 1, "the queued submission is untouched");
    }

    #[test]
    fn an_edit_supersedes_restoration_for_an_older_submission() {
        let mut state = AdmissionState::new();
        let session = session("ses_1");
        state.begin_submission(1, session.clone(), "sent".to_owned());
        state.edited(&session);
        let finished = state
            .finish(1, &rejected(1), Some(&session), ComposerContent::Empty)
            .expect("submission");
        assert_eq!(finished.disposition, DraftDisposition::Keep);
    }

    #[test]
    fn session_transfer_never_moves_text_to_the_incoming_session() {
        let outgoing = session("ses_out");
        let incoming = session("ses_in");
        assert_eq!(
            super::plan_draft_transfer(Some(&outgoing), Some(&incoming), "half typed"),
            DraftTransfer::Save {
                session: outgoing.clone(),
                text: "half typed".into(),
            }
        );
        assert_eq!(
            super::plan_draft_transfer(Some(&outgoing), Some(&outgoing), "half typed"),
            DraftTransfer::Keep
        );
    }
}
