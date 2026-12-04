//! Browsing accepted prompts without losing the draft being written.

/// Browsing state over one project's accepted prompts, oldest first.
#[derive(Clone, Debug, Default)]
pub struct PromptHistory {
    entries: Vec<String>,
    index: Option<usize>,
    saved: String,
}

impl PromptHistory {
    /// Adopts a project's entries and stops browsing.
    #[must_use]
    pub fn new(entries: Vec<String>) -> Self {
        Self {
            entries,
            index: None,
            saved: String::new(),
        }
    }

    /// The entry being shown, when browsing.
    #[must_use]
    pub fn current(&self) -> Option<&str> {
        self.index
            .and_then(|index| self.entries.get(index))
            .map(String::as_str)
    }

    /// Whether `composer` is still the untouched entry being shown. An edited
    /// entry is a draft of its own and must not be replaced by navigation.
    #[must_use]
    pub fn is_browsing(&self, composer: &str) -> bool {
        self.current() == Some(composer)
    }

    /// The next older entry. `draft` is kept the first time.
    pub fn back(&mut self, draft: &str) -> Option<String> {
        let index = match self.index.filter(|_| self.is_browsing(draft)) {
            Some(index) => index.checked_sub(1)?,
            None => {
                let newest = self.entries.len().checked_sub(1)?;
                self.saved = draft.to_owned();
                newest
            }
        };
        self.index = Some(index);
        self.entries.get(index).cloned()
    }

    /// The next newer entry, or the saved draft after the newest.
    pub fn forward(&mut self) -> Option<String> {
        let next = self.index?.checked_add(1)?;
        if let Some(entry) = self.entries.get(next) {
            self.index = Some(next);
            return Some(entry.clone());
        }
        self.index = None;
        Some(std::mem::take(&mut self.saved))
    }

    /// Entries containing `query`, newest first, ignoring case.
    #[must_use]
    pub fn search(&self, query: &str) -> Vec<String> {
        let needle = query.to_lowercase();
        self.entries
            .iter()
            .rev()
            .filter(|entry| entry.to_lowercase().contains(&needle))
            .cloned()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::PromptHistory;

    fn history() -> PromptHistory {
        PromptHistory::new(vec!["first".into(), "second\nline".into()])
    }

    #[test]
    fn going_back_and_forward_returns_the_exact_draft() {
        let mut history = history();
        let draft = "  half-written \u{1F408}\n";
        assert_eq!(history.back(draft).as_deref(), Some("second\nline"));
        assert_eq!(history.back("second\nline").as_deref(), Some("first"));
        assert_eq!(history.back("first"), None);
        assert_eq!(history.forward().as_deref(), Some("second\nline"));
        assert_eq!(history.forward().as_deref(), Some(draft));
        assert_eq!(history.forward(), None);
    }

    #[test]
    fn an_edited_entry_becomes_the_draft_to_keep() {
        let mut history = history();
        history.back("");
        assert!(!history.is_browsing("second\nline edited"));
        history.back("second\nline edited");
        assert_eq!(history.forward().as_deref(), Some("second\nline edited"));
    }

    #[test]
    fn search_is_newest_first_and_ignores_case() {
        assert_eq!(history().search("S"), ["second\nline", "first"]);
        assert!(history().search("absent").is_empty());
    }
}
