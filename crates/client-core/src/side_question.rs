//! Portable `/btw` parsing for transient side questions.
//!
//! Unlike composer command classification (see crate::composer_intent),
//! which only recognises a command as the very first character, this
//! parser trims leading whitespace first, so a draft submitted with
//! leading spaces still reaches the local side-question interceptor.
//! The difference is intentional: the two classifiers run at different
//! points, and each keeps the rule its caller relies on.
//!
//! The composer must keep `/btw` local: it is never forwarded to the server as
//! a literal prompt and never queued as an ordinary turn. This module only
//! classifies text; a frontend supplies its own prompt when the question is
//! empty and owns any result presentation after approval.

/// How composer text relates to the local side-question command.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SideQuestionInput {
    /// The text is ordinary composer input.
    Ordinary,
    /// `/btw` with a question ready to dispatch.
    Ask(String),
    /// `/btw` without a question; the host must ask for one.
    NeedsQuestion,
}

/// Classifies composer text without consulting a server.
///
/// Only an exact `/btw` token followed by whitespace or end-of-text counts.
/// `/btwfoo` stays ordinary input so a word that merely starts with the
/// command is never intercepted.
#[must_use]
pub fn parse_side_question(text: &str) -> SideQuestionInput {
    let trimmed = text.trim();
    if trimmed == "/btw" {
        return SideQuestionInput::NeedsQuestion;
    }
    match trimmed.strip_prefix("/btw") {
        Some(rest) if rest.starts_with(char::is_whitespace) => {
            let question = rest.trim();
            if question.is_empty() {
                SideQuestionInput::NeedsQuestion
            } else {
                SideQuestionInput::Ask(question.to_owned())
            }
        }
        _ => SideQuestionInput::Ordinary,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_question_after_btw_is_local() {
        assert_eq!(
            parse_side_question("  /btw  What is two plus two?  "),
            SideQuestionInput::Ask("What is two plus two?".into())
        );
    }

    #[test]
    fn an_empty_btw_needs_a_question() {
        assert_eq!(
            parse_side_question("/btw"),
            SideQuestionInput::NeedsQuestion
        );
        assert_eq!(
            parse_side_question("/btw   "),
            SideQuestionInput::NeedsQuestion
        );
    }

    #[test]
    fn a_similar_word_is_not_intercepted() {
        assert_eq!(parse_side_question("/btwfoo"), SideQuestionInput::Ordinary);
        assert_eq!(
            parse_side_question("please explain /btw later"),
            SideQuestionInput::Ordinary
        );
    }

    #[test]
    fn ordinary_prompts_stay_ordinary() {
        assert_eq!(
            parse_side_question("Summarise the last turn."),
            SideQuestionInput::Ordinary
        );
    }
}
