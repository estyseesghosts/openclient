//! Inline expansion state for tool and shell rows.
//!
//! Expansion is keyed by the stable transcript item identity rather than a row
//! index, so a recycled renderer row cannot inherit another item's open state.
//! The set holds no heights and no scroll offsets; the viewport owns that math.

use std::collections::HashSet;

use crate::TranscriptItemId;

/// Rows whose bounded inline body is currently open.
#[derive(Debug, Default)]
pub struct ExpansionSet {
    expanded: HashSet<TranscriptItemId>,
}

impl ExpansionSet {
    /// Creates an empty set.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether the row is open.
    #[must_use]
    pub fn contains(&self, id: &TranscriptItemId) -> bool {
        self.expanded.contains(id)
    }

    /// Opens a closed row or closes an open one, returning the new state.
    pub fn toggle(&mut self, id: &TranscriptItemId) -> bool {
        if self.expanded.remove(id) {
            false
        } else {
            self.expanded.insert(id.clone());
            true
        }
    }

    /// Closes one row if it was open.
    pub fn remove(&mut self, id: &TranscriptItemId) {
        self.expanded.remove(id);
    }

    /// Drops all open rows, for example when the active session changes.
    pub fn clear(&mut self) {
        self.expanded.clear();
    }

    /// Keeps only rows whose canonical identity is still present.
    pub fn retain(&mut self, mut keep: impl FnMut(&TranscriptItemId) -> bool) {
        self.expanded.retain(|id| keep(id));
    }

    /// Number of open rows.
    #[must_use]
    pub fn len(&self) -> usize {
        self.expanded.len()
    }

    /// Whether no row is open.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.expanded.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::ExpansionSet;
    use crate::TranscriptItemId;

    fn id(value: &str) -> TranscriptItemId {
        TranscriptItemId::from_encoded(value)
    }

    #[test]
    fn toggling_returns_the_new_state() {
        let mut expanded = ExpansionSet::new();
        let row = id("message/one/tool/call");

        assert!(!expanded.contains(&row));
        assert!(expanded.toggle(&row));
        assert!(expanded.contains(&row));
        assert!(!expanded.toggle(&row));
        assert!(!expanded.contains(&row));
    }

    #[test]
    fn rows_expand_independently() {
        let mut expanded = ExpansionSet::new();
        let first = id("message/one/tool/a");
        let second = id("message/two/shell/b");

        expanded.toggle(&first);
        expanded.toggle(&second);
        expanded.toggle(&first);

        assert!(!expanded.contains(&first));
        assert!(expanded.contains(&second));
        assert_eq!(expanded.len(), 1);
    }

    #[test]
    fn clearing_a_session_drops_every_open_row() {
        let mut expanded = ExpansionSet::new();
        expanded.toggle(&id("message/one/tool/a"));
        expanded.toggle(&id("message/two/shell/b"));

        expanded.clear();

        assert!(expanded.is_empty());
        assert_eq!(expanded.len(), 0);
    }
}
