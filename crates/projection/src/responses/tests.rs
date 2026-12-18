//! Golden fixtures for execution boundaries. Each fixture is canonical v2
//! history as the server stores it; expected text is compared byte for byte.

use backend_opencode::decode_history_entry;
use backend_opencode::HistoryEntry;
use harness_api::ConversationEntry;
use harness_api::ItemId;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use serde_json::json;
use serde_json::Value;

use super::HistoryWindow;
use super::NoCompleteResponse;
use super::ResponseIndex;
use super::ResponseState;

fn session() -> SessionKey {
    SessionKey::new(
        "22222222-2222-4222-8222-222222222222"
            .parse::<ServerId>()
            .expect("server"),
        SessionId::try_new("response-tests").expect("session"),
    )
}

fn messages(values: Vec<Value>) -> Vec<ConversationEntry> {
    values
        .into_iter()
        .map(
            |value| match decode_history_entry(&session(), &value).expect("canonical message") {
                HistoryEntry::Entry(entry) => *entry,
                HistoryEntry::Diagnostic(_) => panic!("expected known message"),
            },
        )
        .collect()
}

fn id(value: &str) -> ItemId {
    ItemId::try_new(session(), None, value).expect("item id")
}

fn user(id: &str, text: &str) -> Value {
    json!({"id": id, "type": "user", "time": {"created": 1.0}, "text": text})
}

fn assistant(id: &str, parts: &[Value]) -> Value {
    json!({"id": id, "type": "assistant", "time": {"created": 2.0}, "content": parts})
}

fn text(value: &str) -> Value {
    json!({"type": "text", "text": value})
}

fn reasoning(value: &str) -> Value {
    json!({"type": "reasoning", "text": value})
}

fn tool(call: &str) -> Value {
    json!({
        "type": "tool", "id": call, "name": "bash",
        "state": {"status": "completed", "input": {"command": "ls"}, "content": [], "metadata": null},
        "time": {"created": 2.0}
    })
}

fn idle(id: &str, outcome: &str) -> Value {
    json!({"id": id, "type": "idle", "time": {"created": 3.0}, "outcome": outcome})
}

fn compaction(id: &str) -> Value {
    json!({"id": id, "type": "compaction", "time": {"created": 2.5}, "status": "completed"})
}

#[test]
fn a_multi_step_response_joins_every_assistant_message_byte_for_byte() {
    let history = messages(vec![
        user("msg_u1", "explain"),
        assistant(
            "msg_a1",
            &[
                reasoning("thinking"),
                text("First, the *plan*:\n"),
                tool("call_1"),
            ],
        ),
        assistant("msg_a2", &[text("- step one  \n- step two")]),
        assistant("msg_a3", &[text("```rust\nfn main() {}\n```\n\n")]),
        assistant("msg_a4", &[text("Done.")]),
        idle("msg_i1", "succeeded"),
    ]);
    let index = ResponseIndex::build(&history, HistoryWindow::Complete);
    let last = index.last_complete_response().expect("complete");
    assert!(!last.older);
    assert_eq!(
        last.response.text,
        "First, the *plan*:\n\n- step one  \n- step two\n\n```rust\nfn main() {}\n```\n\nDone."
    );
    assert_eq!(last.response.prompt.as_deref(), Some("explain"));
    assert_eq!(index.executions()[0].assistant_messages.len(), 4);
}

#[test]
fn a_steered_prompt_stays_in_its_execution_and_a_queued_one_starts_the_next() {
    let history = messages(vec![
        user("msg_u1", "build it"),
        assistant("msg_a1", &[text("Working.")]),
        // Steered in while the execution ran: same turn.
        user("msg_steer", "also add tests"),
        assistant("msg_a2", &[text("Added tests.")]),
        idle("msg_i1", "succeeded"),
        // Queued behind it; delivered after the idle record.
        user("msg_queued", "now docs"),
        assistant("msg_a3", &[text("Writing docs")]),
    ]);
    let index = ResponseIndex::build(&history, HistoryWindow::Complete);
    assert_eq!(index.executions().len(), 2);
    let first = ResponseState::Complete(Box::new(super::CompleteResponse {
        opened_by: id("msg_u1"),
        closed_by: Some(id("msg_i1")),
        prompt: Some("build it".into()),
        text: "Working.\n\nAdded tests.".into(),
    }));
    assert_eq!(index.response_for_admitted_message(&id("msg_steer")), first);
    assert_eq!(index.response_for_admitted_message(&id("msg_u1")), first);
    assert_eq!(
        index.response_for_admitted_message(&id("msg_queued")),
        ResponseState::InProgress,
        "the queued prompt's own execution is still open"
    );
    assert_eq!(
        index.response_for_admitted_message(&id("msg_not_delivered")),
        ResponseState::InProgress,
        "a prompt not in history yet is still queued"
    );
    let last = index.last_complete_response().expect("complete");
    assert!(last.older, "a newer execution is still running");
    assert_eq!(last.response.text, "Working.\n\nAdded tests.");
}

#[test]
fn compaction_inside_an_execution_does_not_split_its_response() {
    let history = messages(vec![
        user("msg_u1", "long task"),
        assistant("msg_a1", &[text("Part one.")]),
        compaction("msg_c1"),
        assistant("msg_a2", &[text("Part two.")]),
        idle("msg_i1", "succeeded"),
    ]);
    let index = ResponseIndex::build(&history, HistoryWindow::Complete);
    assert_eq!(
        index
            .last_complete_response()
            .expect("complete")
            .response
            .text,
        "Part one.\n\nPart two."
    );
}

#[test]
fn failed_and_interrupted_executions_are_never_complete_answers() {
    let history = messages(vec![
        user("msg_u1", "first"),
        assistant("msg_a1", &[text("Good answer.")]),
        idle("msg_i1", "succeeded"),
        user("msg_u2", "second"),
        assistant("msg_a2", &[text("Partial")]),
        idle("msg_i2", "failed"),
        user("msg_u3", "third"),
        assistant("msg_a3", &[text("Cut")]),
        idle("msg_i3", "interrupted"),
    ]);
    let index = ResponseIndex::build(&history, HistoryWindow::Complete);
    assert_eq!(
        index.response_for_admitted_message(&id("msg_u2")),
        ResponseState::Failed
    );
    assert_eq!(
        index.response_for_admitted_message(&id("msg_u3")),
        ResponseState::Interrupted
    );
    let last = index.last_complete_response().expect("an older answer");
    assert_eq!(last.response.text, "Good answer.");
    assert!(last.older);
    assert_eq!(index.complete_responses().count(), 1);
}

#[test]
fn a_partially_loaded_history_cannot_prove_its_first_execution() {
    // The window starts mid-execution: the opening prompt is older.
    let history = messages(vec![
        assistant("msg_a1", &[text("tail of an older turn")]),
        idle("msg_i1", "succeeded"),
        user("msg_u2", "next"),
        assistant("msg_a2", &[text("Next answer.")]),
        idle("msg_i2", "succeeded"),
    ]);
    let index = ResponseIndex::build(&history, HistoryWindow::Partial);
    assert!(
        !index.executions()[0].grounded,
        "an ungrounded opening is not a whole response"
    );
    assert_eq!(index.complete_responses().count(), 1);
    assert_eq!(
        index
            .last_complete_response()
            .expect("complete")
            .response
            .text,
        "Next answer."
    );

    // A window whose only loaded prompt precedes any boundary is unproven.
    let partial = messages(vec![
        user("msg_u9", "maybe a steer"),
        assistant("msg_a9", &[text("Answer")]),
        idle("msg_i9", "succeeded"),
    ]);
    let index = ResponseIndex::build(&partial, HistoryWindow::Partial);
    assert_eq!(
        index.response_for_admitted_message(&id("msg_u9")),
        ResponseState::UnprovenHistory,
        "the user message may have been steered into an older execution"
    );
    assert_eq!(
        index.last_complete_response(),
        Err(NoCompleteResponse::HistoryIncomplete)
    );
}

#[test]
fn idle_without_bounded_history_and_empty_text_are_not_answers() {
    let index = ResponseIndex::build(&messages(vec![]), HistoryWindow::Complete);
    assert_eq!(
        index.last_complete_response(),
        Err(NoCompleteResponse::None)
    );

    let tools_only = messages(vec![
        user("msg_u1", "run it"),
        assistant("msg_a1", &[reasoning("hmm"), tool("call_1"), text("   ")]),
        idle("msg_i1", "succeeded"),
    ]);
    let index = ResponseIndex::build(&tools_only, HistoryWindow::Complete);
    assert_eq!(index.latest(), Some(ResponseState::NoText));
    assert_eq!(
        index.last_complete_response(),
        Err(NoCompleteResponse::None)
    );
}

#[test]
fn a_later_prompt_before_final_idle_does_not_close_the_turn() {
    let history = messages(vec![
        user("msg_u1", "go"),
        assistant("msg_a1", &[text("Step one.")]),
        user("msg_u2", "steer"),
    ]);
    let index = ResponseIndex::build(&history, HistoryWindow::Complete);
    assert_eq!(index.executions().len(), 1);
    assert_eq!(
        index.response_for_admitted_message(&id("msg_u1")),
        ResponseState::InProgress,
        "a following user message is not completion"
    );
}
