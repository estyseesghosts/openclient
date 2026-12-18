//! Complete transcript export.
//!
//! Export pages the authoritative message list from a captured session to
//! completion. It never reads rendered rows. Output goes to a temporary file
//! first and is renamed only after every page has been written, so a network or
//! disk failure cannot leave a plausible but incomplete "complete" transcript.

use std::collections::HashSet;
use std::fmt::Write as _;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;

use harness_api::Connection;
use harness_api::ContentPart;
use harness_api::ConversationEntry;
use harness_api::DataValue;
use harness_api::Diagnostic;
use harness_api::EntryContent;
use harness_api::HistoryQuery;
use harness_api::HistoryRecord;
use harness_api::PageOrder;
use harness_api::ShellStatus;
use harness_api::ToolState;
use serde::Deserialize;
use serde::Serialize;

use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;

/// One export format.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExportFormat {
    /// Human-readable Markdown.
    Markdown,
    /// Versioned canonical JSON.
    CanonicalJson,
}

impl ExportFormat {
    /// Picks a format from the destination extension, defaulting to Markdown.
    #[must_use]
    pub fn from_path(path: &Path) -> Self {
        match path
            .extension()
            .and_then(|extension| extension.to_str())
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("json") => Self::CanonicalJson,
            _ => Self::Markdown,
        }
    }
}

/// Result of one export request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExportOutcome {
    /// The complete file was written and atomically placed at the destination.
    Exported {
        /// Destination path.
        path: PathBuf,
        /// Number of unique messages written.
        messages: usize,
    },
    /// The export failed; any previous destination file is untouched.
    Failed {
        /// Safe diagnostic text.
        reason: String,
    },
}

/// Schema of exports written before entries became harness-neutral. Its
/// messages are OpenCode message objects.
const SCHEMA_V1: &str = "sandcat.transcript.v1";
/// Schema this build writes. Its messages are [`TranscriptRecord`]s.
const SCHEMA_V2: &str = "sandcat.transcript.v2";

/// One position in an exported transcript, in the harness's order.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum TranscriptRecord {
    /// A canonical conversation entry.
    Entry(Box<ConversationEntry>),
    /// A row the exporting build could not represent as an entry.
    Diagnostic(Diagnostic),
}

/// A canonical JSON export read back, of either schema version.
#[derive(Clone, Debug, PartialEq)]
pub struct Transcript {
    /// Session the transcript was exported from.
    pub session: SessionKey,
    /// Session title at export time.
    pub title: Option<String>,
    /// Records in transcript order.
    pub records: Vec<TranscriptRecord>,
}

/// Why a canonical JSON export could not be read.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TranscriptError {
    /// The document is not a transcript of a known shape.
    Malformed(String),
    /// The document names a schema this build does not know.
    UnknownSchema(String),
}

impl std::fmt::Display for TranscriptError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Malformed(reason) => write!(formatter, "malformed transcript: {reason}"),
            Self::UnknownSchema(schema) => write!(formatter, "unknown transcript schema {schema}"),
        }
    }
}

impl std::error::Error for TranscriptError {}

/// Translates one raw message row of a version 1 export. The harness that
/// wrote the export supplies it.
pub type LegacyDecoder = fn(&SessionKey, &serde_json::Value) -> Result<HistoryRecord, String>;

/// Reads a canonical JSON export written by this or an earlier build.
///
/// # Errors
///
/// Returns [`TranscriptError::Malformed`] if the document is not JSON of the transcript shape or carries an invalid server or session identity, and [`TranscriptError::UnknownSchema`] if its schema is not one this build reads.
pub fn read_transcript(
    document: &str,
    legacy: LegacyDecoder,
) -> Result<Transcript, TranscriptError> {
    #[derive(Deserialize)]
    struct Header {
        id: String,
        server: String,
        title: Option<String>,
    }
    #[derive(Deserialize)]
    struct Document {
        schema: String,
        session: Header,
        messages: Vec<serde_json::Value>,
    }
    fn malformed(error: impl std::fmt::Display) -> TranscriptError {
        TranscriptError::Malformed(error.to_string())
    }
    let document: Document = serde_json::from_str(document).map_err(malformed)?;
    let server: ServerId = document.session.server.parse().map_err(malformed)?;
    let id = SessionId::try_new(document.session.id).map_err(malformed)?;
    let session = SessionKey::new(server, id);
    let records = match document.schema.as_str() {
        SCHEMA_V1 => document
            .messages
            .iter()
            .map(|row| legacy(&session, row).map(record).map_err(malformed))
            .collect::<Result<Vec<_>, _>>()?,
        SCHEMA_V2 => document
            .messages
            .into_iter()
            .map(|row| serde_json::from_value(row).map_err(malformed))
            .collect::<Result<Vec<_>, _>>()?,
        _ => return Err(TranscriptError::UnknownSchema(document.schema)),
    };
    Ok(Transcript {
        session,
        title: document.session.title,
        records,
    })
}

fn record(decoded: HistoryRecord) -> TranscriptRecord {
    match decoded {
        HistoryRecord::Entry(entry) => TranscriptRecord::Entry(entry),
        HistoryRecord::Diagnostic(diagnostic) => TranscriptRecord::Diagnostic(diagnostic),
    }
}

const PAGE_LIMIT: u32 = 200;
const MAX_PAGES: usize = 10_000;

/// Exports one session completely, or fails without replacing the target.
pub async fn export_session(
    client: Arc<dyn Connection>,
    key: SessionKey,
    destination: PathBuf,
    format: ExportFormat,
    include_reasoning: ReasoningInclusion,
) -> ExportOutcome {
    let include_reasoning = include_reasoning == ReasoningInclusion::Include;
    match export_inner(
        client.as_ref(),
        &key,
        &destination,
        format,
        include_reasoning,
    )
    .await
    {
        Ok(messages) => ExportOutcome::Exported {
            path: destination,
            messages,
        },
        Err(reason) => ExportOutcome::Failed { reason },
    }
}

/// A `.partial` export file that removes itself unless it is committed.
///
/// Aborting the export task (a reconnect does this) drops the future at
/// whatever await it sits on, so cleanup cannot live only on the explicit
/// error paths: the guard owns it on every exit, including cancellation.
struct PartialFileGuard {
    path: PathBuf,
    armed: bool,
}

impl PartialFileGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PartialFileGuard {
    fn drop(&mut self) {
        if self.armed {
            drop(std::fs::remove_file(&self.path));
        }
    }
}

async fn export_inner(
    client: &dyn Connection,
    key: &SessionKey,
    destination: &Path,
    format: ExportFormat,
    include_reasoning: bool,
) -> Result<usize, String> {
    let mut guard = PartialFileGuard::new(temporary_path(destination));
    if let Some(parent) = guard.path.parent().map(Path::to_path_buf) {
        if !parent.as_os_str().is_empty() {
            tokio::task::spawn_blocking(move || std::fs::create_dir_all(&parent))
                .await
                .map_err(|error| format!("the export directory task failed: {error}"))?
                .map_err(|error| format!("could not create the export directory: {error}"))?;
        }
    }

    let messages = write_pages(client, key, &guard.path, format, include_reasoning).await?;
    let temp = guard.path.clone();
    let target = destination.to_path_buf();
    tokio::task::spawn_blocking(move || std::fs::rename(&temp, &target))
        .await
        .map_err(|error| format!("the export rename task failed: {error}"))?
        .map_err(|error| format!("could not place the completed export: {error}"))?;
    guard.disarm();
    Ok(messages)
}

async fn write_pages(
    client: &dyn Connection,
    key: &SessionKey,
    temp: &Path,
    format: ExportFormat,
    include_reasoning: bool,
) -> Result<usize, String> {
    let create_path = temp.to_path_buf();
    let created = tokio::task::spawn_blocking(move || std::fs::File::create(&create_path))
        .await
        .map_err(|error| format!("the export create task failed: {error}"))?;
    let file = Arc::new(Mutex::new(created.map_err(|error| {
        format!("could not create the temporary export: {error}")
    })?));
    let mut written = 0_usize;
    let mut seen_messages: HashSet<harness_api::MessageId> = HashSet::new();
    let mut seen_cursors: HashSet<String> = HashSet::new();
    let mut cursor = None;

    let session = client
        .session(key)
        .await
        .map_err(|error| format!("could not read session metadata: {}", error.message))?;

    let mut buffer = String::new();
    match format {
        ExportFormat::Markdown => {
            let _ = write!(
                buffer,
                "# {}\n\n- Session: `{}`\n- Server: `{}`\n- Exported: {}\n\n",
                session
                    .title
                    .clone()
                    .unwrap_or_else(|| "Untitled session".into()),
                key.session().as_str(),
                key.server(),
                now_ms()
            );
        }
        ExportFormat::CanonicalJson => {
            let _ = write!(buffer, "{{\"schema\":{},", json_string(SCHEMA_V2));
            let _ = write!(
                buffer,
                "\"session\":{{\"id\":{},\"server\":{},\"title\":{},\"exported_ms\":{}}},",
                json_string(key.session().as_str()),
                json_string(&key.server().to_string()),
                json_optional(session.title.as_deref()),
                now_ms()
            );
            buffer.push_str("\"messages\":[");
        }
    }
    append(&file, buffer).await?;
    let mut first_json_message = true;

    loop {
        if seen_cursors.len() >= MAX_PAGES {
            return Err("the server kept returning new pages; export was stopped".into());
        }
        let query = HistoryQuery {
            limit: Some(PAGE_LIMIT),
            order: Some(PageOrder::Ascending),
            cursor: cursor.clone(),
        };
        let page = client
            .history(key, &query)
            .await
            .map_err(|error| format!("history became unavailable: {}", error.message))?;

        let mut buffer = String::new();
        for decoded in page.records {
            let record = record(decoded);
            if let TranscriptRecord::Entry(entry) = &record {
                if let Some(id) = entry.message() {
                    if !seen_messages.insert(id.clone()) {
                        continue;
                    }
                }
                written += 1;
            }
            match format {
                ExportFormat::Markdown => {
                    buffer.push_str(&render_markdown(&record, include_reasoning));
                }
                ExportFormat::CanonicalJson => {
                    let serialized = serde_json::to_string(&record)
                        .map_err(|error| format!("a message could not be encoded: {error}"))?;
                    if !first_json_message {
                        buffer.push(',');
                    }
                    first_json_message = false;
                    buffer.push_str(&serialized);
                }
            }
        }
        append(&file, buffer).await?;

        cursor = page.next;
        let Some(next) = cursor.clone() else {
            break;
        };
        if !seen_cursors.insert(next) {
            return Err("the server repeated a page cursor; export was stopped".into());
        }
    }

    if format == ExportFormat::CanonicalJson {
        append(&file, "]}\n".into()).await?;
    }
    {
        let file = file.clone();
        tokio::task::spawn_blocking(move || {
            let file = file
                .lock()
                .map_err(|_| "the export writer was poisoned".to_owned())?;
            file.sync_all()
                .map_err(|error| format!("the export could not be flushed: {error}"))
        })
        .await
        .map_err(|error| format!("the export flush task failed: {error}"))??;
    }
    Ok(written)
}

async fn append(file: &Arc<Mutex<std::fs::File>>, buffer: String) -> Result<(), String> {
    if buffer.is_empty() {
        return Ok(());
    }
    let file = file.clone();
    tokio::task::spawn_blocking(move || {
        use std::io::Write;
        let mut file = file
            .lock()
            .map_err(|_| "the export writer was poisoned".to_owned())?;
        file.write_all(buffer.as_bytes())
            .map_err(|error| format!("could not append to the export: {error}"))
    })
    .await
    .map_err(|error| format!("the export writer task failed: {error}"))?
}

fn temporary_path(destination: &Path) -> PathBuf {
    let name = destination
        .file_name()
        .map_or_else(|| "transcript".into(), |name| name.to_string_lossy());
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    destination.with_file_name(format!(".{name}.sandcat-{stamp}.partial"))
}

fn render_markdown(record: &TranscriptRecord, include_reasoning: bool) -> String {
    let TranscriptRecord::Entry(entry) = record else {
        return "_Unsupported message type_\n\n".into();
    };
    let mut output = String::new();
    match &entry.content {
        EntryContent::User { text, attachments } => {
            output.push_str("## User\n\n");
            output.push_str(text);
            output.push_str("\n\n");
            for file in attachments {
                output.push_str("- attachment: ");
                output.push_str(&attachment_label(file));
                output.push('\n');
            }
            if !attachments.is_empty() {
                output.push('\n');
            }
        }
        EntryContent::Assistant(assistant) => {
            output.push_str("## Assistant\n\n");
            for part in &assistant.parts {
                match part {
                    ContentPart::Text(text) => {
                        output.push_str(text);
                        output.push_str("\n\n");
                    }
                    ContentPart::Reasoning { text, .. } if include_reasoning => {
                        output.push_str("> Reasoning: ");
                        output.push_str(&single_line(text, 2_000));
                        output.push_str("\n\n");
                    }
                    ContentPart::Reasoning { .. } => {}
                    ContentPart::Tool(tool) => {
                        let _ = writeln!(
                            output,
                            "- tool `{}`: {}",
                            tool.name,
                            tool_status(&tool.state)
                        );
                    }
                    ContentPart::Unknown(_) => {
                        output.push_str("- _unsupported assistant part_\n");
                    }
                }
            }
            output.push('\n');
        }
        EntryContent::Synthetic { text, .. } | EntryContent::System { text, .. } => {
            output.push_str("## Note\n\n");
            output.push_str(text);
            output.push_str("\n\n");
        }
        EntryContent::Skill { name, .. } => {
            let _ = writeln!(output, "_Skill: {name}_\n");
        }
        EntryContent::Shell {
            command,
            status,
            output: block,
            ..
        } => {
            let status = match status {
                ShellStatus::Running => "running",
                ShellStatus::Exited => "exited",
                ShellStatus::Timeout => "timed out",
                ShellStatus::Killed => "killed",
                ShellStatus::Unknown => "unknown",
            };
            let _ = writeln!(output, "- shell `{command}`: {status}");
            if block.as_ref().is_some_and(|block| block.truncated) {
                output.push_str("  - output is server-truncated\n");
            }
        }
        EntryContent::Compaction(_) => output.push_str("_Context compacted._\n\n"),
        EntryContent::Idle { .. } => output.push_str("_Turn ended._\n\n"),
        EntryContent::AgentSelected { agent, .. } => {
            let _ = writeln!(output, "_Agent switched to `{agent}`._\n");
        }
        EntryContent::ModelSelected => output.push_str("_Model switched._\n\n"),
        EntryContent::LocationSwitched => output.push_str("_Location switched._\n\n"),
        EntryContent::Unknown(_) => output.push_str("_Unsupported message type._\n\n"),
    }
    output
}

fn tool_status(state: &ToolState) -> String {
    match state {
        ToolState::Streaming { .. } => "proposed".into(),
        ToolState::Running { .. } => "running".into(),
        ToolState::Completed { .. } => "succeeded".into(),
        ToolState::Error { error, .. } => format!("failed: {}", single_line(&error.message, 500)),
        ToolState::Unknown(_) => "unknown".into(),
    }
}

fn attachment_label(file: &DataValue) -> String {
    let field = |name: &str| match file {
        DataValue::Object(fields) => match fields.get(name) {
            Some(DataValue::Text(text)) => Some(text.as_str()),
            _ => None,
        },
        _ => None,
    };
    let name = field("name").unwrap_or("attachment");
    let mime = field("mime")
        .or_else(|| {
            field("uri")
                .and_then(|uri| uri.strip_prefix("data:"))
                .and_then(|rest| rest.split(';').next())
        })
        .unwrap_or("unknown type");
    format!("{name} ({mime})")
}

fn single_line(text: &str, limit: usize) -> String {
    let mut output = String::new();
    let mut chars = text.chars();
    for character in chars.by_ref().take(limit) {
        output.push(if character == '\n' { ' ' } else { character });
    }
    if chars.next().is_some() {
        output.push('…');
    }
    output
}

fn json_string(value: &str) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "\"\"".into())
}

fn json_optional(value: Option<&str>) -> String {
    value.map_or_else(|| "null".into(), json_string)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
        })
}

#[cfg(test)]
mod tests {
    use identity::SessionKey;

    use super::read_transcript;
    use super::render_markdown;
    use super::TranscriptError;
    use super::TranscriptRecord;

    const SERVER: &str = "c18239f6-3ac3-4712-8a04-d055cb4cb167";

    fn session() -> SessionKey {
        SessionKey::new(
            SERVER.parse().expect("server id"),
            identity::SessionId::try_new("ses_a").expect("session id"),
        )
    }

    fn message(raw: &str) -> TranscriptRecord {
        let row = serde_json::from_str(raw).expect("row");
        super::record(backend_opencode::decode_history_entry(&session(), &row).expect("known row"))
    }

    fn document(schema: &str, messages: &str) -> String {
        format!(
            r#"{{"schema":"{schema}","session":{{"id":"ses_a","server":"{SERVER}","title":"T","exported_ms":1}},"messages":[{messages}]}}"#
        )
    }

    #[test]
    fn an_armed_partial_guard_removes_its_file_on_drop() {
        use super::PartialFileGuard;

        let path = std::env::temp_dir().join(format!(
            "sandcat-partial-guard-test-{}.partial",
            std::process::id()
        ));
        std::fs::write(&path, "partial").expect("seed partial file");
        drop(PartialFileGuard::new(path.clone()));
        assert!(
            !path.exists(),
            "an aborted export leaves no .partial behind"
        );

        std::fs::write(&path, "complete").expect("seed completed file");
        let mut guard = PartialFileGuard::new(path.clone());
        guard.disarm();
        drop(guard);
        assert!(path.exists(), "a committed export is kept");
        drop(std::fs::remove_file(&path));
    }

    #[test]
    fn both_schema_versions_read_to_the_same_records() {
        let row = r#"{"id":"msg_a","type":"assistant","time":{"created":1.0},"content":[{"type":"text","text":"answer"}]}"#;
        let old = read_transcript(
            &document("sandcat.transcript.v1", row),
            backend_opencode::decode_legacy_row,
        )
        .expect("v1");
        let written = serde_json::to_string(&message(row)).expect("v2 record");
        let new = read_transcript(
            &document("sandcat.transcript.v2", &written),
            backend_opencode::decode_legacy_row,
        )
        .expect("v2");
        assert_eq!(old, new);
        assert_eq!(old.session, session());
        assert_eq!(old.records, [message(row)]);
    }

    #[test]
    fn an_unknown_schema_is_refused() {
        assert_eq!(
            read_transcript(
                &document("sandcat.transcript.v9", ""),
                backend_opencode::decode_legacy_row,
            ),
            Err(TranscriptError::UnknownSchema(
                "sandcat.transcript.v9".into()
            ))
        );
    }

    #[test]
    fn markdown_matches_the_pre_extraction_golden() {
        let rows = [
            r#"{"id":"msg_1","type":"user","time":{"created":1.0},"text":"hi","files":[{"uri":"data:text/plain;base64,AA","name":"a.txt","mime":"text/plain","source":{"type":"inline"}}]}"#,
            r#"{"id":"msg_2","type":"assistant","time":{"created":2.0},"content":[{"type":"reasoning","text":"why"},{"type":"text","text":"ok"},{"type":"tool","id":"t1","name":"read","time":{"created":1.0},"state":{"status":"completed","input":{},"content":[]}},{"type":"tool","id":"t2","name":"edit","time":{"created":1.0},"state":{"status":"streaming","input":""}},{"type":"mystery"}]}"#,
            r#"{"id":"msg_3","type":"system","time":{"created":3.0},"text":"note"}"#,
            r#"{"id":"msg_4","type":"skill","time":{"created":4.0},"skill":"s","name":"deploy","text":"body"}"#,
            r#"{"id":"msg_5","type":"shell","time":{"created":5.0},"shellID":"sh_1","command":"ls","status":"timeout","output":{"output":"x","cursor":1,"size":9,"truncated":true}}"#,
            r#"{"id":"msg_6","type":"idle","time":{"created":6.0},"outcome":"succeeded"}"#,
            r#"{"id":"msg_7","type":"agent-switched","time":{"created":7.0},"agent":"plan"}"#,
            r#"{"id":"msg_8","type":"model-switched","time":{"created":8.0}}"#,
            r#"{"id":"msg_9","type":"location-switched","time":{"created":9.0}}"#,
        ];
        let rendered: String = rows.iter().map(|row| render_row(row)).collect();
        assert_eq!(
            rendered,
            concat!(
                "## User\n\nhi\n\n- attachment: a.txt (text/plain)\n\n",
                "## Assistant\n\n> Reasoning: why\n\nok\n\n",
                "- tool `read`: succeeded\n- tool `edit`: proposed\n- _unsupported assistant part_\n\n",
                "## Note\n\nnote\n\n",
                "_Skill: deploy_\n\n",
                "- shell `ls`: timed out\n  - output is server-truncated\n",
                "_Turn ended._\n\n",
                "_Agent switched to `plan`._\n\n",
                "_Model switched._\n\n",
                "_Location switched._\n\n",
            )
        );
    }

    fn render_row(row: &str) -> String {
        render_markdown(&message(row), true)
    }

    #[test]
    fn reasoning_is_excluded_unless_requested() {
        let message = message(
            r#"{"id":"msg_a","type":"assistant","time":{"created":1.0},
                "content":[{"type":"text","text":"answer"},
                           {"type":"reasoning","text":"secret chain"}]}"#,
        );
        let without = render_markdown(&message, false);
        assert!(without.contains("answer"));
        assert!(!without.contains("secret chain"));
        let with = render_markdown(&message, true);
        assert!(with.contains("secret chain"));
    }

    #[test]
    fn attachment_labels_never_copy_base64_payloads() {
        let message = message(
            r#"{"id":"msg_u","type":"user","time":{"created":1.0},"text":"see file",
                "files":[{"uri":"data:image/png;base64,AAAA","name":"pixel.png",
                          "source":{"type":"inline"}}]}"#,
        );
        let rendered = render_markdown(&message, false);
        assert!(rendered.contains("pixel.png (image/png)"));
        assert!(!rendered.contains("AAAA"));
        assert!(!rendered.contains("base64"));
    }

    #[test]
    fn failed_tool_output_is_a_bounded_summary() {
        let long = "x".repeat(2_000);
        let raw = format!(
            r#"{{"id":"msg_a","type":"assistant","time":{{"created":1.0}},
                "content":[{{"type":"tool","id":"t1","name":"bash","time":{{"created":1.0}},
                  "state":{{"status":"error","input":{{}},
                    "error":{{"type":"unknown","message":"{long}"}}}}}}]}}"#
        );
        let rendered = render_markdown(&message(&raw), false);
        assert!(rendered.contains("tool `bash`: failed"));
        assert!(rendered.chars().count() < 1_000);
    }
}

/// Whether an export includes model reasoning blocks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReasoningInclusion {
    Include,
    Omit,
}
