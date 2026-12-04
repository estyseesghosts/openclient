//! Portable request/selection state for a server-derived diff reviewer.
//!
//! The reviewer may issue overlapping requests. A ticket names the exact
//! session and range a request started for; a completion is applied only while
//! that ticket is still current. Files, patches, source-list entities and scroll
//! handles remain renderer state.
//!
//! The newest turn is deliberately volatile: callers only cache explicit ranges
//! (`from.is_some()`), and this model stores only identity and selection.

use identity::MessageId;
use identity::SessionKey;

/// The exact session and range one diff request reads.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DiffRange {
    /// Session the diff belongs to.
    pub session: SessionKey,
    /// Start user message; `None` means the server's newest turn.
    pub from: Option<MessageId>,
    /// End user message for a multi-turn range.
    pub to: Option<MessageId>,
}

/// A request marker that cannot settle a newer selection.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DiffTicket {
    range: DiffRange,
    generation: u64,
}

impl DiffTicket {
    /// The range the request was issued for.
    #[must_use]
    pub const fn range(&self) -> &DiffRange {
        &self.range
    }

    /// Whether this request names an explicit settled range rather than the
    /// volatile newest turn.
    #[must_use]
    pub fn is_settled_range(&self) -> bool {
        self.range.from.is_some()
    }
}

/// Request generation plus selected file index for one Changes surface.
#[derive(Debug, Default)]
pub struct DiffReview {
    generation: u64,
    range: Option<DiffRange>,
    selected: usize,
    loading: bool,
}

impl DiffReview {
    /// Creates empty review state.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Starts a request and returns its ticket.
    pub fn begin(
        &mut self,
        session: SessionKey,
        from: Option<MessageId>,
        to: Option<MessageId>,
    ) -> DiffTicket {
        self.generation = self.generation.wrapping_add(1);
        let range = DiffRange { session, from, to };
        self.range = Some(range.clone());
        self.loading = true;
        DiffTicket {
            range,
            generation: self.generation,
        }
    }

    /// Whether a completion still belongs to the current selection.
    #[must_use]
    pub fn is_current(&self, ticket: &DiffTicket) -> bool {
        self.generation == ticket.generation
            && self.range.as_ref() == Some(&ticket.range)
            && self.loading
    }

    /// Ends the request when it is still current. Returns false for a stale
    /// completion, which the caller must ignore.
    pub fn finish(&mut self, ticket: &DiffTicket) -> bool {
        if !self.is_current(ticket) {
            return false;
        }
        self.loading = false;
        true
    }

    /// Makes every in-flight request stale and stops loading. Used on a session
    /// switch, a reset, or a local readiness failure.
    pub fn cancel(&mut self) {
        self.generation = self.generation.wrapping_add(1);
        self.loading = false;
    }

    /// Resets the selected file and invalidates in-flight work.
    pub fn reset(&mut self) {
        self.selected = 0;
        self.cancel();
    }

    /// Selects one file, clamped to the current file count.
    pub fn select_file(&mut self, index: usize, file_count: usize) {
        self.selected = index.min(file_count.saturating_sub(1));
    }

    /// The selected file index, clamped when the file list shrinks.
    pub fn clamp_selection(&mut self, file_count: usize) {
        self.selected = self.selected.min(file_count.saturating_sub(1));
    }

    /// Current selected file index.
    #[must_use]
    pub const fn selected(&self) -> usize {
        self.selected
    }

    /// Start message of the selected range.
    #[must_use]
    pub fn from(&self) -> Option<&MessageId> {
        self.range.as_ref().and_then(|range| range.from.as_ref())
    }

    /// End message of a multi-turn range.
    #[must_use]
    pub fn to(&self) -> Option<&MessageId> {
        self.range.as_ref().and_then(|range| range.to.as_ref())
    }

    /// Whether a request is currently in flight.
    #[must_use]
    pub const fn is_loading(&self) -> bool {
        self.loading
    }
}

#[cfg(test)]
mod tests {
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::DiffReview;

    fn session(name: &str) -> SessionKey {
        SessionKey::new(
            ServerId::new(),
            SessionId::try_new(name).expect("session id"),
        )
    }

    fn message(name: &str) -> identity::MessageId {
        identity::MessageId::try_new(name).expect("message id")
    }

    #[test]
    fn only_the_current_ticket_may_finish() {
        let mut review = DiffReview::new();
        let first = review.begin(session("ses_1"), Some(message("a")), None);
        let second = review.begin(session("ses_1"), Some(message("b")), None);

        assert!(!review.finish(&first), "a superseded request is stale");
        assert!(review.is_loading(), "the newer request is still in flight");
        assert!(review.finish(&second));
        assert!(!review.is_loading());
        assert!(
            !review.finish(&second),
            "a finished request cannot settle twice"
        );
    }

    #[test]
    fn a_session_switch_or_reset_invalidates_inflight_work() {
        let mut review = DiffReview::new();
        let ticket = review.begin(session("ses_1"), None, None);
        review.cancel();
        assert!(!review.is_current(&ticket));
        assert!(!review.finish(&ticket));

        let ticket = review.begin(session("ses_1"), None, None);
        review.reset();
        assert!(!review.finish(&ticket));
        assert_eq!(review.selected(), 0);
    }

    #[test]
    fn selection_is_clamped_when_the_file_list_shrinks() {
        let mut review = DiffReview::new();
        review.select_file(5, 8);
        assert_eq!(review.selected(), 5);
        review.clamp_selection(2);
        assert_eq!(review.selected(), 1);
        review.select_file(99, 3);
        assert_eq!(review.selected(), 2);
    }

    #[test]
    fn an_explicit_range_is_distinguishable_from_the_volatile_newest_turn() {
        let mut review = DiffReview::new();
        let settled = review.begin(session("ses_1"), Some(message("a")), None);
        assert!(settled.is_settled_range());
        assert_eq!(review.from(), Some(&message("a")));

        let newest = review.begin(session("ses_1"), None, None);
        assert!(!newest.is_settled_range());
        assert_eq!(review.from(), None);
    }
}
