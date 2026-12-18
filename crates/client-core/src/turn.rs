//! Following one admitted prompt to the end of its own execution, and the
//! shared "last response" copy contract.
//!
//! Both read [`projection::responses::ResponseIndex`], the one reducer over
//! canonical history and the server's `idle` records. A session going idle is
//! not enough: the prompt may still be queued behind another one. A following
//! user message is not enough either: it may have been steered into the same
//! execution.

use identity::MessageId;
use projection::responses::NoCompleteResponse;
use projection::responses::ResponseIndex;
use projection::responses::ResponseState;
use runtime::SessionActivity;

/// What is known about the admitted turn.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TurnState {
    /// The prompt is queued, or its execution has not ended.
    Waiting,
    /// The execution succeeded; this is its answer exactly as the server sent
    /// it, possibly empty when it produced no public text.
    Done(String),
    /// The execution failed or was interrupted, or its boundary is unproven.
    Failed(String),
}

/// Follows one admitted message.
#[derive(Clone, Debug)]
pub struct TurnObserver {
    message: MessageId,
}

impl TurnObserver {
    /// Follows the message the server admitted.
    #[must_use]
    pub const fn new(message: MessageId) -> Self {
        Self { message }
    }

    /// Reads one publication of the session's response index.
    #[must_use]
    pub fn observe(&self, index: &ResponseIndex) -> TurnState {
        match index.response_for_admitted_native(self.message.as_str()) {
            ResponseState::Complete(response) => TurnState::Done(response.text),
            ResponseState::NoText => TurnState::Done(String::new()),
            ResponseState::InProgress => TurnState::Waiting,
            ResponseState::Failed => TurnState::Failed("the turn failed".into()),
            ResponseState::Interrupted => TurnState::Failed("the turn was interrupted".into()),
            ResponseState::UnprovenHistory => TurnState::Failed(
                "the loaded history cannot prove where this turn began or how it ended".into(),
            ),
        }
    }
}

/// The answer the "copy last response" command may copy.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CopyLastResponse {
    /// The newest execution completed; this is its whole response.
    Ready(String),
    /// A newer execution is still running, so its answer may be partial.
    Running {
        /// The newest complete response before the running one, if any. It
        /// is offered separately, never as the last response.
        previous: Option<String>,
    },
    /// The newest execution ended without a complete answer (failure,
    /// interruption or no text).
    LatestIncomplete {
        /// The newest complete response before it, if any.
        previous: Option<String>,
    },
    /// No complete response is loaded, and older history is not loaded.
    HistoryUnavailable,
    /// No complete response exists in the loaded history.
    NoResponse,
}

/// Selects the last response from the canonical response index, shared by
/// every client so copy and print agree on one boundary.
#[must_use]
pub fn last_response_for_copy(
    index: &ResponseIndex,
    activity: &SessionActivity,
) -> CopyLastResponse {
    let running = activity.is_working() || index.latest() == Some(ResponseState::InProgress);
    match index.last_complete_response() {
        Ok(last) if !last.older && !running => CopyLastResponse::Ready(last.response.text),
        Ok(last) if running => CopyLastResponse::Running {
            previous: Some(last.response.text),
        },
        Ok(last) => CopyLastResponse::LatestIncomplete {
            previous: Some(last.response.text),
        },
        Err(_) if running => CopyLastResponse::Running { previous: None },
        Err(NoCompleteResponse::HistoryIncomplete) => CopyLastResponse::HistoryUnavailable,
        Err(NoCompleteResponse::None) if index.executions().is_empty() => {
            CopyLastResponse::NoResponse
        }
        Err(NoCompleteResponse::None) => CopyLastResponse::LatestIncomplete { previous: None },
    }
}

#[cfg(test)]
mod tests {
    use identity::MessageId;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;
    use projection::responses::ResponseIndex;
    use runtime::SessionActivity;
    use serde_json::json;
    use serde_json::Value;

    use super::last_response_for_copy;
    use super::CopyLastResponse;
    use super::TurnObserver;
    use super::TurnState;

    fn index(values: &[Value]) -> ResponseIndex {
        let session = SessionKey::new(
            ServerId::new(),
            SessionId::try_new("ses_turn").expect("session"),
        );
        let history = backend_opencode::decode_history(&session, values).expect("fixture history");
        ResponseIndex::build(
            &history.entries,
            projection::responses::HistoryWindow::Complete,
        )
    }

    fn user(id: &str) -> Value {
        json!({"id": id, "type": "user", "time": {"created": 1.0}, "text": id})
    }

    fn answer(id: &str, text: &str) -> Value {
        json!({"id": id, "type": "assistant", "time": {"created": 2.0},
            "content": [{"type": "text", "text": text}]})
    }

    fn idle(id: &str, outcome: &str) -> Value {
        json!({"id": id, "type": "idle", "time": {"created": 3.0}, "outcome": outcome})
    }

    fn observer(id: &str) -> TurnObserver {
        TurnObserver::new(MessageId::try_new(id).expect("id"))
    }

    #[test]
    fn a_queued_prompt_waits_while_another_execution_finishes() {
        let history = index(&[
            user("msg_first"),
            answer("msg_a1", "First."),
            idle("msg_i1", "succeeded"),
        ]);
        assert_eq!(observer("msg_queued").observe(&history), TurnState::Waiting);
        assert_eq!(
            observer("msg_first").observe(&history),
            TurnState::Done("First.".into())
        );
    }

    #[test]
    fn a_steered_follow_up_does_not_finish_the_turn_early() {
        let open = index(&[
            user("msg_u1"),
            answer("msg_a1", "Step one."),
            user("msg_steer"),
        ]);
        assert_eq!(observer("msg_u1").observe(&open), TurnState::Waiting);
        let closed = index(&[
            user("msg_u1"),
            answer("msg_a1", "Step one."),
            user("msg_steer"),
            answer("msg_a2", "Step two."),
            idle("msg_i1", "succeeded"),
        ]);
        assert_eq!(
            observer("msg_u1").observe(&closed),
            TurnState::Done("Step one.\n\nStep two.".into())
        );
    }

    #[test]
    fn failure_and_interruption_are_reported_not_printed() {
        let failed = index(&[
            user("msg_u1"),
            answer("msg_a1", "Partial"),
            idle("msg_i1", "failed"),
        ]);
        assert!(matches!(
            observer("msg_u1").observe(&failed),
            TurnState::Failed(_)
        ));
        let interrupted = index(&[user("msg_u1"), idle("msg_i1", "interrupted")]);
        assert!(matches!(
            observer("msg_u1").observe(&interrupted),
            TurnState::Failed(_)
        ));
    }

    #[test]
    fn copy_last_never_offers_a_running_or_failed_answer_as_the_last() {
        let running = index(&[
            user("msg_u1"),
            answer("msg_a1", "Done one."),
            idle("msg_i1", "succeeded"),
            user("msg_u2"),
            answer("msg_a2", "Partial"),
        ]);
        assert_eq!(
            last_response_for_copy(&running, &SessionActivity::Busy),
            CopyLastResponse::Running {
                previous: Some("Done one.".into())
            }
        );
        let failed = index(&[
            user("msg_u1"),
            answer("msg_a1", "Done one."),
            idle("msg_i1", "succeeded"),
            user("msg_u2"),
            idle("msg_i2", "failed"),
        ]);
        assert_eq!(
            last_response_for_copy(&failed, &SessionActivity::Idle),
            CopyLastResponse::LatestIncomplete {
                previous: Some("Done one.".into())
            }
        );
        let complete = index(&[
            user("msg_u1"),
            answer("msg_a1", "Whole."),
            idle("msg_i1", "succeeded"),
        ]);
        assert_eq!(
            last_response_for_copy(&complete, &SessionActivity::Idle),
            CopyLastResponse::Ready("Whole.".into())
        );
        assert_eq!(
            last_response_for_copy(&index(&[]), &SessionActivity::Idle),
            CopyLastResponse::NoResponse
        );
    }
}
