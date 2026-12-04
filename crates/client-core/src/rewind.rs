//! Choosing a revert boundary, previewing it read-only, and confirming it.
//!
//! Selecting and previewing never change anything on the server. A stage can
//! only be built from a confirmation that still names the selection and the
//! preview the reader was shown.

use harness_api::FileDiff;
use identity::MessageId;
use identity::SessionKey;

use crate::DiffReview;
use crate::DiffTicket;

/// A user message a session can be rewound to.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Boundary {
    /// The user message.
    pub message: MessageId,
    /// What the reader typed.
    pub text: String,
    /// Creation time, milliseconds since the epoch.
    pub created_ms: i64,
}

/// What the read-only diff for the selection shows.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum RewindPreview {
    /// Not requested.
    #[default]
    NotRequested,
    /// Being read.
    Loading,
    /// Could not be read; this does not mean there are no changes.
    Unavailable(String),
    /// Files the later turns changed. Empty means none were recorded.
    Files(Vec<FileDiff>),
}

/// What the reader agreed to when the confirmation opened.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StageConfirmation {
    /// Owning session.
    pub session: SessionKey,
    /// Boundary shown.
    pub boundary: MessageId,
    revision: u64,
}

/// One session's rewind browsing.
#[derive(Debug)]
pub struct RewindReview {
    session: SessionKey,
    boundaries: Vec<Boundary>,
    selected: usize,
    diff: DiffReview,
    preview: RewindPreview,
    revision: u64,
}

impl RewindReview {
    /// Starts browsing with the newest boundary selected. `None` when the
    /// session has no user message to rewind to.
    #[must_use]
    pub fn new(session: SessionKey, boundaries: Vec<Boundary>) -> Option<Self> {
        let selected = boundaries.len().checked_sub(1)?;
        Some(Self {
            session,
            boundaries,
            selected,
            diff: DiffReview::new(),
            preview: RewindPreview::NotRequested,
            revision: 0,
        })
    }

    /// Owning session.
    #[must_use]
    pub const fn session(&self) -> &SessionKey {
        &self.session
    }

    /// All boundaries, oldest first.
    #[must_use]
    pub fn boundaries(&self) -> &[Boundary] {
        &self.boundaries
    }

    /// Index of the selected boundary.
    #[must_use]
    pub const fn selected_index(&self) -> usize {
        self.selected
    }

    /// The selected boundary.
    #[must_use]
    pub fn selected(&self) -> Option<&Boundary> {
        self.boundaries.get(self.selected)
    }

    /// The current preview.
    #[must_use]
    pub const fn preview(&self) -> &RewindPreview {
        &self.preview
    }

    /// Selects a boundary, dropping the preview of the previous one.
    pub fn select(&mut self, index: usize) {
        let index = index.min(self.boundaries.len().saturating_sub(1));
        if index != self.selected {
            self.selected = index;
            self.diff.cancel();
            self.preview = RewindPreview::NotRequested;
            self.revision = self.revision.wrapping_add(1);
        }
    }

    /// Begins the read-only diff of every turn from the selection onward.
    pub fn begin_preview(&mut self) -> Option<DiffTicket> {
        let from = self.selected()?.message.clone();
        let to = self
            .boundaries
            .last()
            .map(|boundary| boundary.message.clone())
            .filter(|last| last != &from);
        self.preview = RewindPreview::Loading;
        self.revision = self.revision.wrapping_add(1);
        Some(self.diff.begin(self.session.clone(), Some(from), to))
    }

    /// Applies a diff result unless the selection has moved on.
    pub fn finish_preview(&mut self, ticket: &DiffTicket, result: Result<Vec<FileDiff>, String>) {
        if !self.diff.finish(ticket) {
            return;
        }
        self.preview = match result {
            Ok(files) => RewindPreview::Files(files),
            Err(reason) => RewindPreview::Unavailable(reason),
        };
        self.revision = self.revision.wrapping_add(1);
    }

    /// Captures what the reader is about to confirm. Refused until the file
    /// preview has been shown.
    #[must_use]
    pub fn confirm(&self) -> Option<StageConfirmation> {
        if !matches!(self.preview, RewindPreview::Files(_)) {
            return None;
        }
        Some(StageConfirmation {
            session: self.session.clone(),
            boundary: self.selected()?.message.clone(),
            revision: self.revision,
        })
    }

    /// Whether a confirmation still describes what is selected.
    #[must_use]
    pub fn still_holds(&self, confirmation: &StageConfirmation) -> bool {
        self.session == confirmation.session
            && self.revision == confirmation.revision
            && self
                .selected()
                .is_some_and(|selected| selected.message == confirmation.boundary)
    }
}

#[cfg(test)]
mod tests {
    use identity::MessageId;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::Boundary;
    use super::RewindPreview;
    use super::RewindReview;

    fn review() -> RewindReview {
        let session = SessionKey::new(ServerId::new(), SessionId::try_new("ses_1").expect("id"));
        let boundary = |name: &str| Boundary {
            message: MessageId::try_new(name).expect("id"),
            text: name.into(),
            created_ms: 0,
        };
        RewindReview::new(session, vec![boundary("a"), boundary("b")]).expect("boundaries")
    }

    #[test]
    fn nothing_can_be_confirmed_before_its_preview_is_shown() {
        let mut review = review();
        assert!(review.confirm().is_none());
        let ticket = review.begin_preview().expect("ticket");
        assert!(review.confirm().is_none());
        review.finish_preview(&ticket, Err("no snapshot".into()));
        assert!(review.confirm().is_none());
    }

    #[test]
    fn moving_the_selection_voids_confirmations_and_late_previews() {
        let mut review = review();
        let ticket = review.begin_preview().expect("ticket");
        review.finish_preview(&ticket, Ok(Vec::new()));
        let confirmation = review.confirm().expect("shown");
        assert!(review.still_holds(&confirmation));
        review.select(0);
        assert!(!review.still_holds(&confirmation));
        review.finish_preview(&ticket, Ok(Vec::new()));
        assert_eq!(review.preview(), &RewindPreview::NotRequested);
    }
}
