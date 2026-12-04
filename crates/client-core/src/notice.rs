//! Portable notice data for application results.
//!
//! Notices carry a severity plus text. Renderers choose colour and placement;
//! they never classify a result by matching its English text.

/// The severity a renderer may use for a notice.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NoticeKind {
    /// Neutral progress or guidance.
    Info,
    /// A completed operation.
    Success,
    /// A recoverable problem or a kept draft.
    Warning,
    /// A failed operation.
    Failure,
}

/// One application-level notice.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Notice {
    kind: NoticeKind,
    text: String,
}

impl Notice {
    /// Builds a notice with an explicit severity.
    #[must_use]
    pub fn new(kind: NoticeKind, text: impl Into<String>) -> Self {
        Self {
            kind,
            text: text.into(),
        }
    }

    /// A neutral notice.
    #[must_use]
    pub fn info(text: impl Into<String>) -> Self {
        Self::new(NoticeKind::Info, text)
    }

    /// A successful result.
    #[must_use]
    pub fn success(text: impl Into<String>) -> Self {
        Self::new(NoticeKind::Success, text)
    }

    /// A recoverable warning.
    #[must_use]
    pub fn warning(text: impl Into<String>) -> Self {
        Self::new(NoticeKind::Warning, text)
    }

    /// A failed result.
    #[must_use]
    pub fn failure(text: impl Into<String>) -> Self {
        Self::new(NoticeKind::Failure, text)
    }

    /// The severity.
    #[must_use]
    pub const fn kind(&self) -> NoticeKind {
        self.kind
    }

    /// The display text.
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }
}

impl std::ops::Deref for Notice {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        &self.text
    }
}

#[cfg(test)]
mod tests {
    use super::Notice;
    use super::NoticeKind;

    #[test]
    fn severity_is_data_not_parsed_from_text() {
        let notice = Notice::warning("the draft is kept");
        assert_eq!(notice.kind(), NoticeKind::Warning);
        assert!(notice.contains("draft"));
    }
}
