//! Execution boundaries and complete agent responses over canonical messages.
//!
//! OpenCode v2 records an `idle` message when a session goes idle; every step
//! since the previous `idle` belongs to one turn, including prompts steered in
//! while it was busy (`packages/schema/src/session-message.ts`, `Idle`). A
//! queued prompt stays in the inbox until the turn ends, so it starts the next
//! execution. A response is therefore the public assistant text of one
//! execution, across all of its assistant messages, closed by its own `idle`.
//!
//! Every selector here is a view over one reducer, [`ResponseIndex::build`],
//! so copy, print and headless consumers cannot disagree about a boundary.

use harness_api::ContentPart;
use harness_api::ConversationEntry;
use harness_api::EntryContent;
use harness_api::ItemId;
use harness_api::TurnOutcome;

/// How one execution ended, from its `idle` record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExecutionEnd {
    /// The server recorded success.
    Succeeded,
    /// The server recorded failure.
    Failed,
    /// The execution was interrupted.
    Interrupted,
    /// An outcome this client does not know.
    Unknown,
}

/// One execution as found in the loaded history.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Execution {
    /// The message that opened the execution: a prompt, a shell command, or
    /// the first assistant message when the opening is not loaded.
    pub opened_by: ItemId,
    /// Whether the opening prompt or shell command is in the loaded history.
    pub grounded: bool,
    /// Opening prompt text or shell command, when loaded.
    pub prompt: Option<String>,
    /// User messages delivered into this execution, in order: the opening
    /// prompt and any steered prompts.
    pub prompts: Vec<ItemId>,
    /// Assistant messages of this execution, in order.
    pub assistant_messages: Vec<ItemId>,
    /// Public assistant text: each part kept byte for byte, whitespace-only
    /// parts dropped, and parts joined with paragraph breaks.
    pub text: String,
    /// The `idle` record that closed it, if any.
    pub closed_by: Option<ItemId>,
    /// How it ended; `None` while still open.
    pub end: Option<ExecutionEnd>,
}

impl Execution {
    fn open(opened_by: ItemId, grounded: bool, prompt: Option<String>) -> Self {
        Self {
            opened_by,
            grounded,
            prompt,
            prompts: Vec::new(),
            assistant_messages: Vec::new(),
            text: String::new(),
            closed_by: None,
            end: None,
        }
    }

    /// Whether this execution is a provably complete response.
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.grounded && self.end == Some(ExecutionEnd::Succeeded) && !self.text.trim().is_empty()
    }

    fn state(&self) -> ResponseState {
        match self.end {
            None => ResponseState::InProgress,
            Some(ExecutionEnd::Failed) => ResponseState::Failed,
            Some(ExecutionEnd::Interrupted) => ResponseState::Interrupted,
            Some(ExecutionEnd::Unknown) => ResponseState::UnprovenHistory,
            Some(ExecutionEnd::Succeeded) if !self.grounded => ResponseState::UnprovenHistory,
            Some(ExecutionEnd::Succeeded) if self.text.trim().is_empty() => ResponseState::NoText,
            Some(ExecutionEnd::Succeeded) => ResponseState::Complete(Box::new(self.response())),
        }
    }

    fn response(&self) -> CompleteResponse {
        CompleteResponse {
            opened_by: self.opened_by.clone(),
            closed_by: self.closed_by.clone(),
            prompt: self.prompt.clone(),
            text: self.text.clone(),
        }
    }
}

/// One complete response.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompleteResponse {
    /// Message that opened the execution.
    pub opened_by: ItemId,
    /// The `idle` record that closed it.
    pub closed_by: Option<ItemId>,
    /// Opening prompt or shell command.
    pub prompt: Option<String>,
    /// Assistant Markdown, joined from the sent text parts (whitespace-only
    /// parts dropped, parts separated by paragraph breaks); reasoning and
    /// tools excluded. It is not a verbatim retransmission.
    pub text: String,
}

/// What is known about the response to one execution.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ResponseState {
    /// Closed with success and has public text.
    Complete(Box<CompleteResponse>),
    /// Not closed yet, or the admitted prompt has not been delivered.
    InProgress,
    /// Closed with failure. Partial text is never offered as an answer.
    Failed,
    /// Closed by interruption.
    Interrupted,
    /// Closed with success but produced no public text.
    NoText,
    /// The loaded history cannot prove the boundary: the opening is not loaded
    /// or the outcome is one this client does not know.
    UnprovenHistory,
}

/// The newest complete response.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LastResponse {
    /// The response.
    pub response: CompleteResponse,
    /// A newer execution exists and has not completed; this is an older answer.
    pub older: bool,
}

/// Why no complete response can be offered.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NoCompleteResponse {
    /// The loaded history holds no complete response.
    None,
    /// None is loaded, and older history that could hold one is not loaded.
    HistoryIncomplete,
}

/// Every execution in the loaded history, from one pass.
/// Whether the loaded messages are the whole conversation history.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryWindow {
    /// The loaded messages are the whole history.
    Complete,
    /// The server holds older messages than the loaded window.
    Partial,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ResponseIndex {
    executions: Vec<Execution>,
    history_incomplete: bool,
}

impl ResponseIndex {
    /// Builds the index from canonical messages in server order.
    ///
    /// `history` says whether the server holds messages older than the loaded
    /// window, so the first loaded execution may have started earlier.
    pub fn build<'a>(
        messages: impl IntoIterator<Item = &'a ConversationEntry>,
        history: HistoryWindow,
    ) -> Self {
        let mut executions = Vec::new();
        let mut open: Option<Execution> = None;
        // Until a boundary is seen, a loaded window that starts mid-history
        // cannot prove where the first execution began.
        let mut before_first_boundary = history == HistoryWindow::Partial;
        for message in messages {
            let id = message.item().clone();
            match &message.content {
                EntryContent::User { text, .. } => {
                    let execution = open.get_or_insert_with(|| {
                        Execution::open(id.clone(), !before_first_boundary, Some(text.clone()))
                    });
                    execution.prompts.push(id);
                }
                EntryContent::Shell { command, .. } => {
                    open.get_or_insert_with(|| {
                        Execution::open(id, !before_first_boundary, Some(command.clone()))
                    });
                }
                EntryContent::Assistant(assistant) => {
                    let execution =
                        open.get_or_insert_with(|| Execution::open(id.clone(), false, None));
                    execution.assistant_messages.push(id);
                    for part in &assistant.parts {
                        let ContentPart::Text(text) = part else {
                            continue;
                        };
                        if !text.trim().is_empty() {
                            join_assistant_text(&mut execution.text, text);
                        }
                    }
                }
                EntryContent::Idle { outcome, .. } => {
                    before_first_boundary = false;
                    let Some(mut execution) = open.take() else {
                        continue;
                    };
                    execution.closed_by = Some(id);
                    execution.end = Some(match outcome {
                        TurnOutcome::Succeeded => ExecutionEnd::Succeeded,
                        TurnOutcome::Failed => ExecutionEnd::Failed,
                        TurnOutcome::Interrupted => ExecutionEnd::Interrupted,
                        TurnOutcome::Unknown => ExecutionEnd::Unknown,
                    });
                    executions.push(execution);
                }
                // Decoration never opens an execution or splits a response.
                _ => {}
            }
        }
        if let Some(execution) = open {
            executions.push(execution);
        }
        Self {
            executions,
            history_incomplete: history == HistoryWindow::Partial,
        }
    }

    /// Every execution, oldest first.
    #[must_use]
    pub fn executions(&self) -> &[Execution] {
        &self.executions
    }

    /// Every provably complete response, oldest first.
    pub fn complete_responses(&self) -> impl Iterator<Item = CompleteResponse> + '_ {
        self.executions
            .iter()
            .filter(|execution| execution.is_complete())
            .map(Execution::response)
    }

    /// The newest complete response. When a newer execution has not
    /// completed, the previous complete one is returned with `older` set.
    ///
    /// # Errors
    ///
    /// Returns [`NoCompleteResponse::HistoryIncomplete`] when no execution has completed and the history is incomplete, and [`NoCompleteResponse::None`] when no execution has completed.
    pub fn last_complete_response(&self) -> Result<LastResponse, NoCompleteResponse> {
        let Some(index) = self.executions.iter().rposition(Execution::is_complete) else {
            return Err(if self.history_incomplete {
                NoCompleteResponse::HistoryIncomplete
            } else {
                NoCompleteResponse::None
            });
        };
        Ok(LastResponse {
            response: self.executions[index].response(),
            older: index + 1 != self.executions.len(),
        })
    }

    /// The response to the execution an admitted prompt was delivered into.
    ///
    /// A prompt not yet in the history is still queued: `InProgress`. A
    /// steered prompt belongs to the execution it was steered into.
    #[must_use]
    pub fn response_for_admitted_native(&self, native: &str) -> ResponseState {
        let prompt = self
            .executions
            .iter()
            .flat_map(|execution| &execution.prompts)
            .find(|prompt| prompt.native() == native);
        prompt.map_or(ResponseState::InProgress, |prompt| {
            self.response_for_admitted_message(prompt)
        })
    }

    /// [`Self::response_for_admitted_native`] for an already qualified item.
    #[must_use]
    pub fn response_for_admitted_message(&self, message: &ItemId) -> ResponseState {
        self.executions
            .iter()
            .find(|execution| {
                execution.prompts.contains(message) || &execution.opened_by == message
            })
            .map_or(ResponseState::InProgress, Execution::state)
    }

    /// The state of the newest execution.
    #[must_use]
    pub fn latest(&self) -> Option<ResponseState> {
        self.executions.last().map(Execution::state)
    }
}

/// Joins assistant text with the smallest paragraph break, keeping each part
/// byte for byte, as Margarita's `joinAssistantText` does. Parts of one
/// message are joined the same way as parts of different messages, so two
/// parts split mid-sentence gain a paragraph break between them.
fn join_assistant_text(text: &mut String, part: &str) {
    let separator = if text.is_empty() || text.ends_with("\n\n") {
        ""
    } else if text.ends_with('\n') {
        "\n"
    } else {
        "\n\n"
    };
    text.push_str(separator);
    text.push_str(part);
}

#[cfg(test)]
mod tests;
