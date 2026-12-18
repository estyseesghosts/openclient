//! Portable history-boundary decisions for fork, undo and redo.
//!
//! Boundaries come from canonical user messages, never from a truncated
//! projected card. A chosen message must belong to the captured session and
//! must be a real, non-empty message; those checks are owned here so every
//! renderer applies the same rule.

use harness_api::RewindModel;
use identity::MessageId;
use identity::SessionKey;

/// A candidate boundary from canonical history.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CandidateBoundary {
    /// Session that owns the candidate. A selection made for another
    /// session must reject it, however plausible the message looks.
    pub session: SessionKey,
    /// Canonical message identity.
    pub message: MessageId,
    /// Recoverable text from the canonical message.
    pub text: String,
    /// Whether the server marked the message synthetic.
    pub synthetic: bool,
}

/// How the reader asked to fork.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ForkMode {
    /// Copy the whole session.
    Full,
    /// Copy history strictly before one selected message.
    Before,
}

/// Exact fork request, ready for `SessionMutation::Fork { before }`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForkChoice {
    /// Boundary to pass to the server; `None` only for a full fork.
    pub before: Option<MessageId>,
}

/// Builds the exact fork request after review.
///
/// A `Before` request without a validated boundary is refused rather than
/// silently downgraded to a full fork.
#[must_use]
pub fn fork_choice(mode: ForkMode, boundary: Option<MessageId>) -> Option<ForkChoice> {
    match mode {
        ForkMode::Full => Some(ForkChoice { before: None }),
        ForkMode::Before => boundary.map(|before| ForkChoice {
            before: Some(before),
        }),
    }
}

/// Validates a selected boundary and returns its canonical message identity.
///
/// Synthetic, empty, out-of-range and foreign-session selections are
/// rejected: the candidate must belong to the captured session.
#[must_use]
pub fn select_boundary(
    candidates: &[CandidateBoundary],
    session: &SessionKey,
    index: usize,
) -> Option<MessageId> {
    let candidate = candidates.get(index)?;
    if candidate.session != *session || candidate.synthetic || candidate.text.trim().is_empty() {
        return None;
    }
    Some(candidate.message.clone())
}

/// What an undo of one user message must do.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UndoPlan {
    /// A queued prompt can be taken back locally without a file revert.
    LocalTakeBack,
    /// A delivered prompt needs an interrupt, authoritative settlement and
    /// only then an explicit staged revert confirmation.
    InterruptThenStage,
}

/// Classifies an undo from the message's delivery state.
#[must_use]
pub fn undo_plan(delivered: bool) -> UndoPlan {
    if delivered {
        UndoPlan::InterruptThenStage
    } else {
        UndoPlan::LocalTakeBack
    }
}

/// Whether the server holds a staged revert for the session.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RevertStaging {
    /// The server has a staged revert that redo can clear.
    Staged,
    /// No revert is staged on the server.
    NotStaged,
}

/// Whether redo may clear a staged revert.
///
/// Redo clears the server's staged state; it never replays text as a turn.
/// Only a staged-files harness has server-staged state to clear: other
/// models take effect at their own commit and are not cleared by redo.
#[must_use]
pub const fn redo_clears(staged: RevertStaging, model: RewindModel) -> bool {
    matches!(staged, RevertStaging::Staged) && model.stages_files()
}

/// The rewind path a reported model takes.
///
/// Pure routing, so a frontend can show the right confirmation without
/// preparing anything: staged files and fork-checkpoint both go through
/// the backend stage/commit mechanism (staging resolves what commit
/// will do, and only commit rewrites files or forks), a history-revert
/// harness drops later turns, and `None` offers no rewind at all. The
/// two backend-staged routes differ in what commit does, not in how the
/// client prepares it: a staged-files commit applies the staged file
/// revert, a fork-checkpoint commit forks and restores a checkpoint.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RewindRoute {
    /// No rewind operation: boundary selection is browsing only.
    None,
    /// Stage a file revert, then commit it.
    Staged,
    /// Stage resolves the boundary's checkpoint; commit forks at the
    /// boundary and restores it. Never a plain session fork.
    ForkCheckpoint,
    /// Drop later turns from history; files are not changed.
    HistoryRevert,
}

impl RewindRoute {
    /// Whether preparation goes through the backend stage/commit
    /// mechanism (`RevertAction::Stage`, then `Commit`) rather than a
    /// direct history drop. Both backend-staged routes prepare the
    /// same way; they differ only in what the harness does at commit.
    #[must_use]
    pub const fn uses_backend_stage(self) -> bool {
        matches!(self, Self::Staged | Self::ForkCheckpoint)
    }

    /// The preparation path for a harness-reported rewind model.
    #[must_use]
    pub const fn from_model(model: RewindModel) -> Self {
        match model {
            RewindModel::None => Self::None,
            RewindModel::StagedFiles => Self::Staged,
            RewindModel::ForkCheckpoint => Self::ForkCheckpoint,
            RewindModel::HistoryRevert => Self::HistoryRevert,
        }
    }
}

#[cfg(test)]
mod tests {
    use identity::MessageId;

    use super::*;

    fn message(value: &str) -> MessageId {
        MessageId::try_new(value).expect("message id")
    }

    fn owner_session() -> SessionKey {
        SessionKey::new(
            identity::ServerId::new(),
            identity::SessionId::try_new("ses_owner").expect("session id"),
        )
    }

    fn boundary(owner: &SessionKey, value: &str, text: &str, synthetic: bool) -> CandidateBoundary {
        CandidateBoundary {
            session: owner.clone(),
            message: message(value),
            text: text.into(),
            synthetic,
        }
    }

    #[test]
    fn a_full_fork_never_invents_a_boundary() {
        let choice = fork_choice(ForkMode::Full, None).expect("full fork");
        assert_eq!(choice.before, None);
    }

    #[test]
    fn a_before_fork_uses_the_exact_selected_message() {
        let choice = fork_choice(ForkMode::Before, Some(message("msg_7"))).expect("boundary fork");
        assert_eq!(choice.before, Some(message("msg_7")));
    }

    #[test]
    fn a_before_fork_without_a_boundary_is_refused() {
        assert_eq!(fork_choice(ForkMode::Before, None), None);
    }

    #[test]
    fn boundary_selection_rejects_synthetic_empty_and_out_of_range() {
        let owner = owner_session();
        let candidates = vec![
            boundary(&owner, "msg_1", "first", false),
            boundary(&owner, "msg_2", "", false),
            boundary(&owner, "msg_3", "typed", true),
            boundary(&owner, "msg_4", "fourth", false),
        ];
        assert_eq!(
            select_boundary(&candidates, &owner, 0),
            Some(message("msg_1"))
        );
        assert_eq!(
            select_boundary(&candidates, &owner, 3),
            Some(message("msg_4"))
        );
        assert_eq!(select_boundary(&candidates, &owner, 1), None);
        assert_eq!(select_boundary(&candidates, &owner, 2), None);
        assert_eq!(select_boundary(&candidates, &owner, 4), None);
        let foreign = SessionKey::new(
            owner.server(),
            identity::SessionId::try_new("ses_other").expect("session id"),
        );
        assert_eq!(select_boundary(&candidates, &foreign, 0), None);
    }

    #[test]
    fn queued_and_delivered_undo_are_distinct() {
        assert_eq!(undo_plan(false), UndoPlan::LocalTakeBack);
        assert_eq!(undo_plan(true), UndoPlan::InterruptThenStage);
    }

    #[test]
    fn each_model_routes_to_its_own_preparation_path() {
        assert_eq!(
            RewindRoute::from_model(RewindModel::None),
            RewindRoute::None
        );
        assert_eq!(
            RewindRoute::from_model(RewindModel::StagedFiles),
            RewindRoute::Staged
        );
        assert_eq!(
            RewindRoute::from_model(RewindModel::ForkCheckpoint),
            RewindRoute::ForkCheckpoint
        );
        assert_eq!(
            RewindRoute::from_model(RewindModel::HistoryRevert),
            RewindRoute::HistoryRevert
        );
    }

    #[test]
    fn redo_only_clears_a_staged_revert_on_a_staged_files_harness() {
        assert!(redo_clears(RevertStaging::Staged, RewindModel::StagedFiles));
        assert!(!redo_clears(
            RevertStaging::NotStaged,
            RewindModel::StagedFiles
        ));
        for model in [
            RewindModel::None,
            RewindModel::HistoryRevert,
            RewindModel::ForkCheckpoint,
        ] {
            assert!(
                !redo_clears(RevertStaging::Staged, model),
                "{model:?} has no stage to clear"
            );
        }
    }
}
