//! OpenCode's staged-file rewind confirmation.
//!
//! Boundary selection and the read-only diff preview are harness-generic
//! and live in client-core. The staged half is OpenCode dialect: a
//! confirmation may only be captured once the preview of the selected
//! boundary has been shown, and only under a harness whose reported
//! rewind model stages files. A fork-checkpoint harness (Amaretto) has
//! no stage behind its confirmation, so it never captures one here.

use harness_api::RewindModel;
use identity::MessageId;
use identity::SessionKey;

/// Whether a harness with this rewind model may stage a file revert.
/// Only the staged-files model may; every other model rewinds (or does
/// not rewind) without a stage.
#[must_use]
pub const fn can_stage(model: RewindModel) -> bool {
    model.stages_files()
}

/// Whether the file preview for the selection was displayed to the reader.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FilePreview {
    /// The file preview for the selection was displayed.
    Shown,
    /// No file preview was displayed.
    NotShown,
}

/// What the reader agreed to when the staged confirmation opened.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StagedConfirmation {
    session: SessionKey,
    boundary: MessageId,
    revision: u64,
}

impl StagedConfirmation {
    /// Captures what the reader is about to confirm.
    ///
    /// Refused unless `preview` is `Shown` (the file preview for the
    /// selection was actually displayed) and `model` stages files. The
    /// `revision` is the review's current revision token: any later
    /// selection change advances it and voids this confirmation.
    #[must_use]
    pub fn capture(
        session: SessionKey,
        boundary: MessageId,
        revision: u64,
        preview: FilePreview,
        model: RewindModel,
    ) -> Option<Self> {
        if !can_stage(model) || preview == FilePreview::NotShown {
            return None;
        }
        Some(Self {
            session,
            boundary,
            revision,
        })
    }

    /// Owning session.
    #[must_use]
    pub const fn session(&self) -> &SessionKey {
        &self.session
    }

    /// Boundary shown to the reader.
    #[must_use]
    pub const fn boundary(&self) -> &MessageId {
        &self.boundary
    }

    /// Review revision the confirmation was captured at.
    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }

    /// Whether this confirmation still describes what is selected.
    #[must_use]
    pub fn still_holds(&self, session: &SessionKey, revision: u64, selected: &MessageId) -> bool {
        self.session == *session && self.revision == revision && self.boundary == *selected
    }
}

#[cfg(test)]
mod tests {
    use super::FilePreview;
    use harness_api::RewindModel;
    use identity::MessageId;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::can_stage;
    use super::StagedConfirmation;

    fn session() -> SessionKey {
        SessionKey::new(ServerId::new(), SessionId::try_new("ses_1").expect("id"))
    }

    fn message(name: &str) -> MessageId {
        MessageId::try_new(name).expect("id")
    }

    #[test]
    fn only_a_staged_files_model_can_capture_a_confirmation() {
        for model in [
            RewindModel::None,
            RewindModel::HistoryRevert,
            RewindModel::ForkCheckpoint,
        ] {
            assert!(!can_stage(model), "{model:?} must not stage");
            assert!(
                StagedConfirmation::capture(session(), message("a"), 0, FilePreview::Shown, model)
                    .is_none(),
                "{model:?} captured a stage"
            );
        }
        assert!(can_stage(RewindModel::StagedFiles));
        assert!(StagedConfirmation::capture(
            session(),
            message("a"),
            0,
            FilePreview::Shown,
            RewindModel::StagedFiles
        )
        .is_some());
    }

    #[test]
    fn nothing_is_captured_before_its_preview_is_shown() {
        assert!(StagedConfirmation::capture(
            session(),
            message("a"),
            3,
            FilePreview::NotShown,
            RewindModel::StagedFiles
        )
        .is_none());
    }

    #[test]
    fn moving_the_selection_voids_a_confirmation() {
        let session = session();
        let confirmation = StagedConfirmation::capture(
            session.clone(),
            message("a"),
            3,
            FilePreview::Shown,
            RewindModel::StagedFiles,
        )
        .expect("shown");
        assert_eq!(confirmation.session(), &session);
        assert_eq!(confirmation.boundary(), &message("a"));
        assert_eq!(confirmation.revision(), 3);
        assert!(confirmation.still_holds(&session, 3, &message("a")));
        assert!(!confirmation.still_holds(&session, 4, &message("a")));
        assert!(!confirmation.still_holds(&session, 3, &message("b")));
    }
}
