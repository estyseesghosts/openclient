//! Session transfer, durable logs and aggregate statistics.
//!
//! Export keeps what the harness wrote: a server export preserves the summary
//! and every message row so the same document can be imported again, while a
//! client-side export carries neutral conversation records read from history.
//! The two are distinguished by [`ExportPayload`], never by a silent guess.
//! Import, logs and statistics stay server-backed; a harness without them
//! reports unsupported instead of synthesising an answer.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

use identity::ProjectId;
use identity::SessionKey;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use crate::BackendError;
use crate::Connection;
use crate::ConversationEntry;
use crate::Diagnostic;
use crate::HistoryQuery;
use crate::HistoryRecord;
use crate::ModelRef;
use crate::SessionRecord;
use crate::Usage;

/// Whether an export redacts its contents.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ExportRedaction {
    /// Keep titles, text, file data, paths and metadata.
    #[default]
    Complete,
    /// Ask the server to redact them.
    Redacted,
}

/// Where an export's content came from.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExportSource {
    /// The harness's own projected transcript.
    Server,
    /// The neutral conversation read back from history by this client.
    ClientConversation,
}

/// The content of one export.
#[derive(Clone, Debug, PartialEq)]
pub enum ExportPayload {
    /// A server transfer document, preserved for import.
    Server {
        /// Session summary exactly as the server sent it.
        info: Value,
        /// Message rows exactly as the server sent them.
        messages: Vec<Value>,
        /// Envelope fields this build does not name.
        extra: BTreeMap<String, Value>,
    },
    /// Neutral conversation records read from message history.
    ClientConversation {
        /// Records in server order.
        records: Vec<ExportRecord>,
    },
}

/// One position in a client-side export.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ExportRecord {
    /// A canonical conversation entry.
    Entry(Box<ConversationEntry>),
    /// A row this build could not represent as an entry.
    Diagnostic(Diagnostic),
}

/// One server export document exactly as the server wrote it.
///
/// The summary and message rows stay raw so an import can send them back
/// unchanged. This is the document a frontend stores and hands to the
/// runtime; it never needs the wire type behind it.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SessionExportDocument {
    /// Session summary, preserved exactly as the server sent it.
    pub info: Value,
    /// Message rows, preserved exactly as the server sent them.
    pub messages: Vec<Value>,
    /// Envelope fields this build does not name, kept verbatim.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

impl SessionExportDocument {
    /// The session the summary names, when it names a valid one.
    ///
    /// An absent or invalid id is `None`: the caller must refuse rather than
    /// guess a target.
    #[must_use]
    pub fn session_id(&self) -> Option<identity::SessionId> {
        let raw = self.info.get("id")?.as_str()?;
        identity::SessionId::try_new(raw).ok()
    }
}

/// One exported session.
#[derive(Clone, Debug, PartialEq)]
pub struct SessionExport {
    /// The session the document describes.
    pub session: SessionRecord,
    /// What the document contains.
    pub payload: ExportPayload,
}

impl SessionExport {
    /// Where this document's content came from.
    #[must_use]
    pub const fn source(&self) -> ExportSource {
        match self.payload {
            ExportPayload::Server { .. } => ExportSource::Server,
            ExportPayload::ClientConversation { .. } => ExportSource::ClientConversation,
        }
    }
}

/// Query for aggregate session statistics.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct StatsQuery {
    /// Start of the range in Unix milliseconds, inclusive.
    pub from_ms: Option<f64>,
    /// End of the range in Unix milliseconds, exclusive.
    pub to_ms: Option<f64>,
    /// Restrict to one project.
    pub project: Option<ProjectId>,
    /// IANA time zone used to group activity by day.
    pub timezone: Option<String>,
    /// How much tool usage to report. `None` leaves the server default.
    pub tools: Option<StatsToolDetail>,
}

/// How much tool usage a statistics request asks for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatsToolDetail {
    /// No tool figures.
    None,
    /// Aggregate totals.
    Summary,
    /// Totals and per-tool rows.
    Detail,
}

/// The half-open time range a statistics answer covers.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct StatsRange {
    /// Start in Unix milliseconds, inclusive.
    pub from_ms: f64,
    /// End in Unix milliseconds, exclusive.
    pub to_ms: f64,
}

/// Call counts for all tools.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ToolTotals {
    /// Calls seen.
    pub calls: u64,
    /// Calls that succeeded.
    pub succeeded: u64,
    /// Calls that failed.
    pub failed: u64,
    /// Calls with no terminal state.
    pub unfinished: u64,
}

/// Call counts for one tool.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolUsage {
    /// Tool name.
    pub name: String,
    /// Calls seen.
    pub calls: u64,
    /// Calls that succeeded.
    pub succeeded: u64,
    /// Calls that failed.
    pub failed: u64,
    /// Calls with no terminal state.
    pub unfinished: u64,
    /// Median duration in milliseconds, when reported.
    pub duration_p50: Option<f64>,
}

/// Tool figures in a statistics answer.
#[derive(Clone, Debug, PartialEq)]
pub enum StatsTools {
    /// No tool figures.
    None,
    /// Aggregate totals.
    Summary {
        /// Call counts.
        totals: ToolTotals,
    },
    /// Totals and per-tool rows.
    Detail {
        /// Call counts.
        totals: ToolTotals,
        /// One row per tool.
        usage: Vec<ToolUsage>,
    },
    /// A mode this build does not interpret.
    Unknown,
}

/// One day's step count.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatsActivity {
    /// Calendar date in the requested time zone.
    pub date: String,
    /// Steps recorded that day.
    pub steps: u64,
}

/// Usage attributed to one model.
#[derive(Clone, Debug, PartialEq)]
pub struct StatsModelUsage {
    /// Model reference.
    pub model: ModelRef,
    /// Steps run on it.
    pub steps: u64,
    /// Tokens it consumed.
    pub tokens: Usage,
    /// Cost in US dollars.
    pub cost: f64,
}

/// Aggregate session activity for one range.
#[derive(Clone, Debug, PartialEq)]
pub struct SessionStats {
    /// Covered range.
    pub range: StatsRange,
    /// Sessions counted.
    pub sessions: u64,
    /// Subagent sessions counted.
    pub subagents: u64,
    /// Prompts counted.
    pub prompts: u64,
    /// Steps counted.
    pub steps: u64,
    /// Token totals.
    pub tokens: Usage,
    /// Cost in US dollars.
    pub cost: f64,
    /// Tool figures.
    pub tools: StatsTools,
    /// Days with activity.
    pub active_days: u64,
    /// Consecutive active days.
    pub streak: u64,
    /// Per-day activity.
    pub activity: Vec<StatsActivity>,
    /// Per-model usage.
    pub models: Vec<StatsModelUsage>,
    /// Fields the neutral model does not name, preserved as reported.
    pub extra: BTreeMap<String, Value>,
}

/// One durable session log item.
#[derive(Clone, Debug, PartialEq)]
pub struct SessionLogItem {
    /// Event identity, when the item carries one.
    pub id: Option<String>,
    /// Event kind, for example `session.created` or `log.synced`.
    pub kind: String,
    /// Aggregate sequence, when the item carries one.
    pub sequence: Option<u64>,
    /// Aggregate identity, when the item carries one.
    pub aggregate: Option<String>,
    /// Event version, when the item carries one.
    pub version: Option<Value>,
    /// Event body, kept raw.
    pub data: Value,
    /// Fields the neutral model does not name, preserved as reported.
    pub extra: BTreeMap<String, Value>,
}

/// One pull from a session log source.
pub type NextSessionLog<'a> =
    Pin<Box<dyn Future<Output = Option<Result<SessionLogItem, BackendError>>> + Send + 'a>>;

/// How much of a session log to open.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum SessionLogMode {
    /// The stored log only, ending cleanly at its last item.
    #[default]
    Snapshot,
    /// The stored log, then live items as they arrive.
    Follow,
}

impl SessionLogMode {
    /// Whether the stream stays open for live items after the stored ones.
    #[must_use]
    pub const fn follows(self) -> bool {
        matches!(self, Self::Follow)
    }
}

/// A live session log subscription.
///
/// This is intentionally pull-based: the owner drains it so a slow consumer
/// cannot block the socket.
pub trait SessionLogSource: Send {
    /// The next item, or `None` once the stream ends.
    fn next(&mut self) -> NextSessionLog<'_>;
}

/// Page size for a client-side export.
const EXPORT_PAGE_LIMIT: u32 = 200;
/// Pages a client-side export may read before giving up.
const EXPORT_MAX_PAGES: usize = 10_000;

/// Exports a session from neutral history when the harness has no server
/// export of its own.
///
/// The result is labelled [`ExportSource::ClientConversation`]. It never
/// claims to be a server document, and its records are the canonical entries
/// and diagnostics the history read returned, in server order.
///
/// # Errors
///
/// Returns [`BackendError`] when the session cannot be read or a history page
/// fails, or when the history never ends within the page bound.
pub async fn export_from_conversation(
    connection: &dyn Connection,
    session: &SessionKey,
) -> Result<SessionExport, BackendError> {
    let record = connection.session(session).await?;
    let mut records = Vec::new();
    let mut cursor: Option<String> = None;
    let mut pages = 0_usize;
    loop {
        pages += 1;
        if pages > EXPORT_MAX_PAGES {
            return Err(BackendError::new(
                crate::ErrorKind::ServerFailure,
                "the session history never ended within the export page bound",
            ));
        }
        let query = HistoryQuery {
            limit: Some(EXPORT_PAGE_LIMIT),
            cursor: cursor.take(),
            ..HistoryQuery::default()
        };
        let page = connection.history(session, &query).await?;
        for row in page.records {
            records.push(match row {
                HistoryRecord::Entry(entry) => ExportRecord::Entry(entry),
                HistoryRecord::Diagnostic(diagnostic) => ExportRecord::Diagnostic(diagnostic),
            });
        }
        match page.next {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    Ok(SessionExport {
        session: record,
        payload: ExportPayload::ClientConversation { records },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn unreachable_record() -> SessionRecord {
        // The source label only inspects the payload, so a minimal record is
        // enough; its fields are never asserted on.
        SessionRecord {
            id: identity::SessionId::try_new("ses_test").expect("session id"),
            parent: None,
            project: ProjectId::try_new("prj_test").expect("project id"),
            agent: None,
            model: None,
            permission_policy: None,
            pending_agent: None,
            pending_model: None,
            cost: None,
            tokens: Usage::default(),
            outcome: None,
            title: None,
            directory: String::new(),
            revert: None,
            busy_ms: None,
            idle_ms: None,
            updated_ms: 0.0,
            viewed: false,
            archived: false,
            status_detail: None,
        }
    }

    #[test]
    fn a_client_export_round_trips_its_records() {
        let records = vec![ExportRecord::Diagnostic(
            Diagnostic::new(
                "unmapped".into(),
                "a row this build cannot map".into(),
                false,
            )
            .expect("diagnostic"),
        )];
        let encoded = serde_json::to_value(&records).expect("encode");
        assert_eq!(
            encoded[0]["diagnostic"]["kind"],
            json!("unmapped"),
            "the record keeps its variant tag"
        );
        let decoded: Vec<ExportRecord> = serde_json::from_value(encoded).expect("decode");
        assert_eq!(decoded, records);
    }

    #[test]
    fn a_server_export_document_round_trips_its_raw_rows() {
        let document = SessionExportDocument {
            info: json!({"id": "ses_1", "projectID": "prj_1", "futureInfoField": 1}),
            messages: vec![json!({"type": "user", "futureMessageField": true})],
            extra: BTreeMap::from([("futureTransferField".into(), json!("kept"))]),
        };
        let encoded = serde_json::to_string(&document).expect("encode");
        let decoded: SessionExportDocument = serde_json::from_str(&encoded).expect("decode");
        assert_eq!(decoded, document);
        assert_eq!(
            decoded.session_id().map(|id| id.as_str().to_owned()),
            Some("ses_1".into())
        );
        assert_eq!(decoded.extra["futureTransferField"], json!("kept"));
    }

    #[test]
    fn a_document_without_a_valid_session_id_names_none() {
        let absent = SessionExportDocument {
            info: json!({"projectID": "prj_1"}),
            messages: Vec::new(),
            extra: BTreeMap::new(),
        };
        assert_eq!(absent.session_id(), None, "absent is not a guessed id");
        let invalid = SessionExportDocument {
            info: json!({"id": ""}),
            ..absent
        };
        assert_eq!(invalid.session_id(), None, "an invalid id is refused");
    }

    #[test]
    fn an_empty_record_list_is_not_an_absent_payload() {
        let export = SessionExport {
            session: unreachable_record(),
            payload: ExportPayload::ClientConversation {
                records: Vec::new(),
            },
        };
        assert_eq!(export.source(), ExportSource::ClientConversation);
        let ExportPayload::ClientConversation { records } = &export.payload else {
            panic!("client payload");
        };
        assert!(records.is_empty(), "empty is a real, complete export");
    }
}
