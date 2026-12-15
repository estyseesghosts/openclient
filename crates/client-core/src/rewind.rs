//! Choosing a rewind boundary and previewing it read-only.
//!
//! Selecting and previewing never change anything on the server. This
//! module carries no harness model: boundary selection and preview are
//! generic, and the staged confirmation a staged-files harness needs
//! before it stages lives with that harness (OpenCode's is
//! `backend_opencode::StagedConfirmation`). A checkpoint harness picks
//! a boundary here and confirms in its own terms.

use harness_api::FileDiff;
use identity::MessageId;
use identity::SessionKey;

use crate::DiffReview;
use crate::DiffTicket;

/// A user message a session can be rewound to.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Boundary {
    /// Session owning the boundary. A review built for another session
    /// refuses a list carrying foreign boundaries.
    pub session: SessionKey,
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
        if boundaries
            .iter()
            .any(|boundary| boundary.session != session)
        {
            return None;
        }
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

    /// The review's revision token. It advances whenever the selection
    /// or preview changes, so a harness confirmation captured against an
    /// earlier token no longer describes what is selected.
    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }

    /// Whether the selected boundary's file preview has been shown.
    /// A staged confirmation may only be captured on top of this.
    #[must_use]
    pub const fn preview_shown(&self) -> bool {
        matches!(self.preview, RewindPreview::Files(_))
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
        let owner = session.clone();
        let boundary = |name: &str| Boundary {
            session: owner.clone(),
            message: MessageId::try_new(name).expect("id"),
            text: name.into(),
            created_ms: 0,
        };
        RewindReview::new(session, vec![boundary("a"), boundary("b")]).expect("boundaries")
    }

    #[test]
    fn a_review_refuses_another_sessions_boundaries() {
        let session = SessionKey::new(ServerId::new(), SessionId::try_new("ses_1").expect("id"));
        let foreign = Boundary {
            session: SessionKey::new(session.server(), SessionId::try_new("ses_2").expect("id")),
            message: MessageId::try_new("a").expect("id"),
            text: "a".into(),
            created_ms: 0,
        };
        assert!(
            RewindReview::new(session, vec![foreign]).is_none(),
            "a stale list from another session must not be browsable here"
        );
    }

    #[test]
    fn the_newest_boundary_is_selected_first() {
        let review = review();
        assert_eq!(review.selected_index(), 1);
        assert_eq!(
            review.selected().map(|boundary| boundary.message.as_str()),
            Some("b")
        );
        assert!(!review.preview_shown());
        assert_eq!(review.revision(), 0);
    }

    #[test]
    fn a_preview_is_shown_only_after_its_diff_finishes() {
        let mut review = review();
        let ticket = review.begin_preview().expect("ticket");
        assert!(!review.preview_shown());
        review.finish_preview(&ticket, Err("no snapshot".into()));
        assert!(!review.preview_shown());
        assert_eq!(
            review.preview(),
            &RewindPreview::Unavailable("no snapshot".into())
        );
        let ticket = review.begin_preview().expect("ticket");
        review.finish_preview(&ticket, Ok(Vec::new()));
        assert!(review.preview_shown());
    }

    #[test]
    fn moving_the_selection_voids_late_previews_and_the_shown_preview() {
        let mut review = review();
        let ticket = review.begin_preview().expect("ticket");
        review.finish_preview(&ticket, Ok(Vec::new()));
        assert!(review.preview_shown());
        let revision = review.revision();
        review.select(0);
        assert!(!review.preview_shown());
        assert_ne!(review.revision(), revision);
        review.finish_preview(&ticket, Ok(Vec::new()));
        assert_eq!(review.preview(), &RewindPreview::NotRequested);
    }
}
