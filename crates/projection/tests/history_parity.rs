//! The neutral pipeline must project a recorded OpenCode history exactly as
//! the wire-typed pipeline at revision e8d42a5 did. The golden file was written
//! by that revision; change it only together with a reviewed behavior change.

use std::fmt::Write as _;

use conversations::ConversationStore;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use projection::inspect_item;
use projection::responses::ResponseIndex;
use projection::Projection;

const HISTORY: &str = include_str!("../../../fixtures/opencode-v2/history-parity.json");

fn session() -> SessionKey {
    let server = "11111111-1111-4111-8111-111111111111"
        .parse::<ServerId>()
        .expect("constant UUID");
    SessionKey::new(server, SessionId::try_new("ses_parity").expect("session"))
}

const GOLDEN: &str = include_str!("../../../fixtures/opencode-v2/history-parity.golden.txt");

fn dump() -> String {
    let session = session();
    let rows: Vec<serde_json::Value> = serde_json::from_str(HISTORY).expect("fixture");
    let history = backend_opencode::decode_history(&session, &rows).expect("history");
    let mut store = ConversationStore::new(session.clone());
    let ticket = store.snapshot_ticket();
    store
        .apply_snapshot(ticket, history.entries)
        .expect("same session");
    let mut projection = Projection::new(session.clone());
    projection.refresh(&store);
    let mut out = String::new();
    for row in projection.items() {
        let message = row
            .message
            .as_ref()
            .map(|message| message.native().to_owned());
        let model = row
            .model
            .as_ref()
            .map(|model| (&model.provider, &model.model, &model.variant));
        writeln!(
            out,
            "row {} message={message:?} kind={:?} status={:?} heading={:?}",
            row.id, row.kind, row.status, row.heading
        )
        .expect("write");
        writeln!(out, "  body={:?}", row.body).expect("write");
        writeln!(
            out,
            "  full={} truncated={} shell={:?} model={model:?}",
            row.has_full_content, row.truncated, row.shell_id
        )
        .expect("write");
        writeln!(
            out,
            "  created={:?} duration={:?} exit={:?} end={:?}",
            row.created_ms, row.duration_ms, row.exit_code, row.shell_end
        )
        .expect("write");
        writeln!(out, "  diffs={:?}", row.diffs).expect("write");
        let full = inspect_item(&store, &session, &row.id);
        writeln!(out, "  inspect={full:?}").expect("write");
        for child in &row.children {
            writeln!(out, "  child {child:?}").expect("write");
            let full = inspect_item(&store, &session, &child.id);
            writeln!(out, "    inspect={full:?}").expect("write");
        }
    }
    let index = ResponseIndex::build(
        store.messages(),
        projection::responses::HistoryWindow::Complete,
    );
    for execution in index.executions() {
        writeln!(
            out,
            "execution grounded={} prompt={:?} text={:?} end={:?} prompts={} assistants={}",
            execution.grounded,
            execution.prompt,
            execution.text,
            execution.end,
            execution.prompts.len(),
            execution.assistant_messages.len()
        )
        .expect("write");
    }
    let usage = projection::usage::message_usage(store.messages());
    let activity = &usage.activity;
    writeln!(
        out,
        "usage compactions={} since={:?} last={:?} step={:?}",
        usage.compactions,
        usage.since_compaction,
        usage.last_compaction_ms,
        usage.latest_step.as_ref().map(|step| step.tokens)
    )
    .expect("write");
    writeln!(
        out,
        "activity calls={} ok={} failed={} running={} other={} categories={:?}",
        activity.tool_calls,
        activity.succeeded,
        activity.failed,
        activity.running,
        activity.other,
        activity.categories
    )
    .expect("write");
    out
}

#[test]
fn recorded_history_projects_as_before_the_extraction() {
    let actual = dump();
    for (line, (actual, expected)) in actual.lines().zip(GOLDEN.lines()).enumerate() {
        assert_eq!(actual, expected, "golden line {}", line + 1);
    }
    assert_eq!(actual.lines().count(), GOLDEN.lines().count());
}
