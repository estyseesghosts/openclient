//! The contract between a supervisor and a harness adapter.
//!
//! [`Connection`] is one authenticated connection generation. Every adapter
//! implements [`SessionBackend`]; the other traits are cohesive optional
//! capabilities whose methods report [`ErrorKind::Incompatible`] unless the
//! adapter overrides them, so a refused action is never mistaken for success.
//!
//! The futures are boxed so an adapter can be injected as `Arc<dyn Connection>`.
//! The cost is one allocation per request, small beside a network round trip.

use crate::usage_report::UsageReport;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use identity::ConnectionEpoch;
use identity::FormId;
use identity::LocationKey;
use identity::MessageId;
use identity::MessageKey;
use identity::OperationTarget;
use identity::PermissionId;
use identity::ProjectId;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;

use crate::conversation::ConversationEntry;
use crate::conversation::Diagnostic;
use crate::conversation::ShellOutput;
use crate::conversation::Usage;
use crate::interactions::FormAnswer;
use crate::interactions::FormInfo;
use crate::interactions::PermissionReply;
use crate::interactions::PermissionRequest;
use crate::models::AgentInfo;
use crate::models::CommandInfo;
use crate::models::McpResourceCatalog;
use crate::models::McpServerConfig;
use crate::models::McpServerInfo;
use crate::models::ModelInfo;
use crate::models::ModelRef;
use crate::models::SkillConfigOutcome;
use crate::models::SkillSelector;
use crate::models::SkillSummary;
use crate::permission_rules::PermissionRuleset;
use crate::policy::PermissionPolicy;
use crate::project::ProjectInfo;
use crate::project::Worktree;
use crate::server_events::ServerEvent;
use crate::session_values::Delivery;
use crate::session_values::FileDiff;
use crate::session_values::FsEntry;
use crate::session_values::FsFileContent;
use crate::session_values::GoalState;
use crate::session_values::InboxCompaction;
use crate::session_values::InboxUser;
use crate::session_values::JobInfo;
use crate::session_values::PromptAgentAttachment;
use crate::session_values::PromptDraft;
use crate::session_values::PromptFileAttachment;
use crate::session_values::RevertState;
use crate::session_values::SessionOutcome;
use crate::session_values::ShellRecord;
use crate::transfer::ExportRedaction;
use crate::transfer::SessionExport;
use crate::transfer::SessionExportDocument;
use crate::transfer::SessionLogMode;
use crate::transfer::SessionLogSource;
use crate::transfer::SessionStats;
use crate::transfer::StatsQuery;

/// One request's eventual result.
pub type Pending<'a, T> = Pin<Box<dyn Future<Output = Result<T, BackendError>> + Send + 'a>>;

/// Semantic class of a failed request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ErrorKind {
    /// Rejected as malformed before any server effect.
    InvalidRequest,
    /// The credential was missing, expired or rejected.
    Unauthorized,
    /// The credential is valid but the operation is not permitted.
    Forbidden,
    /// The target does not exist.
    NotFound,
    /// State changed concurrently.
    Conflict,
    /// The server is busy.
    Busy,
    /// The server or adapter lacks the operation.
    Incompatible,
    /// The network failed before a response was received.
    Transport,
    /// A response did not match the contract.
    Decode,
    /// Cancelled locally, which proves nothing about the server.
    Cancelled,
    /// The request exceeded its budget.
    Timeout,
    /// The server reported an internal failure.
    ServerFailure,
    /// A failure without a more specific class.
    Unknown,
}

impl ErrorKind {
    /// Whether a mutating request may have taken effect despite the failure.
    ///
    /// Only an explicit rejection proves non-admission; the caller must
    /// reconcile rather than resend otherwise.
    #[must_use]
    pub const fn admission_unknown(self) -> bool {
        matches!(
            self,
            Self::Transport
                | Self::Timeout
                | Self::ServerFailure
                | Self::Decode
                | Self::Cancelled
                | Self::Unknown
        )
    }

    /// Whether a read-only request is likely to succeed if repeated.
    #[must_use]
    pub const fn retryable_read(self) -> bool {
        matches!(
            self,
            Self::Transport | Self::Timeout | Self::ServerFailure | Self::Busy
        )
    }
}

/// Maximum bytes retained for a BackendError message.
pub const MAX_BACKEND_ERROR_MESSAGE_BYTES: usize = 4096;
/// Maximum conflict paths retained on a rewind-conflict error.
pub const MAX_BACKEND_ERROR_CONFLICTS: usize = 128;

/// Truncates diagnostic text to limit bytes at a character boundary.
fn bound_text(text: &str, limit: usize) -> String {
    if text.len() <= limit {
        return text.to_owned();
    }
    let mut end = limit;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}\u{2026}", &text[..end])
}

/// A failed request. The constructors bound the message (and, for
/// rewind conflicts, the retained path list); the public fields stay
/// readable for the many callers and match arms written against them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackendError {
    /// Semantic failure class.
    pub kind: ErrorKind,
    /// Protocol status code, when the server answered with one.
    pub status: Option<u16>,
    /// Bounded diagnostic text without credentials.
    pub message: String,
    /// Whether the response crossed the size budget, so a smaller page may work.
    pub too_large: bool,
    /// Files that blocked a rewind, when this is a rewind conflict.
    /// Empty for every other failure. A caller may retry a rewind
    /// that carries conflicts with force instead of parsing them
    /// out of `message`.
    pub conflicts: Vec<String>,
}

/// One conflict path as shown in an error message: at most 512
/// bytes, snapped to a character boundary, with an ellipsis when
/// truncated. The typed payload keeps the exact path.
fn display_name(path: &str) -> String {
    if path.len() <= 512 {
        return path.to_owned();
    }
    let mut end = 512;
    while end > 0 && !path.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}\u{2026}", &path[..end])
}

impl BackendError {
    /// Builds a failure that carries no server status.
    #[must_use]
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            status: None,
            message: bound_text(&message.into(), MAX_BACKEND_ERROR_MESSAGE_BYTES),
            too_large: false,
            conflicts: Vec::new(),
        }
    }

    /// A response the adapter could not interpret.
    #[must_use]
    pub fn decode(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Decode, message)
    }

    /// A rewind that stopped on files changed since the checkpoint.
    ///
    /// `files` names the blocking paths in detection order. Nothing
    /// was forked or restored; the caller may retry the same staged
    /// rewind with force (`RewindOptions::force`) to override.
    #[must_use]
    pub fn rewind_conflict(files: Vec<String>) -> Self {
        // Both payloads are bounded (OC-13#7): the retained paths
        // cap at MAX_BACKEND_ERROR_CONFLICTS and the joined message
        // caps as a whole, with the total noted when truncated.
        let total = files.len();
        let mut retained = files;
        retained.truncate(MAX_BACKEND_ERROR_CONFLICTS);
        let display: Vec<String> = retained.iter().map(|file| display_name(file)).collect();
        // Bound the joined message as a whole, not only each name:
        // thousands of short paths would otherwise mint a multi-MB
        // error that is then cloned through every propagation hop.
        let mut message = bound_text(
            &format!(
                "rewind conflicts with changed files: {}",
                display.join(", ")
            ),
            MAX_BACKEND_ERROR_MESSAGE_BYTES,
        );
        if total > retained.len() {
            message.push_str(&format!(
                " (\u{2026}and {} more, {} total)",
                total - retained.len(),
                total
            ));
        }
        Self {
            kind: ErrorKind::Conflict,
            status: None,
            message,
            too_large: false,
            conflicts: retained,
        }
    }

    /// An operation this adapter does not offer. Nothing was sent.
    #[must_use]
    pub fn unsupported(operation: &str) -> Self {
        Self::new(
            ErrorKind::Incompatible,
            format!("this harness does not support {operation}"),
        )
    }
}

impl std::fmt::Display for BackendError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for BackendError {}

/// The one absent-capability sentinel the default sub-backend getters
/// return, so coherence checks can recognize it by identity.
static UNSUPPORTED_BACKEND: Unsupported = Unsupported;

/// What a connected server reports about itself.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackendInfo {
    /// Server build version.
    pub version: String,
}

/// One session as the server lists it.
#[derive(Clone, Debug, PartialEq)]
pub struct SessionRecord {
    /// Native session identity.
    pub id: SessionId,
    /// Parent of a subagent session.
    pub parent: Option<SessionId>,
    /// Native project identity.
    pub project: ProjectId,
    /// Selected agent.
    pub agent: Option<String>,
    /// Selected model.
    pub model: Option<ModelRef>,
    /// Effective permission policy, when the harness reported one.
    /// Parts are independent; a value this build does not interpret is
    /// `Unknown`, never a guessed default.
    pub permission_policy: Option<PermissionPolicy>,
    /// Agent switch recorded but not yet in effect: the target the
    /// next user message applies. `None` when no switch is pending.
    pub pending_agent: Option<String>,
    /// Model switch recorded but not yet in effect: the reference
    /// the next user message applies. `None` when none is pending.
    pub pending_model: Option<ModelRef>,
    /// Accumulated cost in US dollars, when the harness reports one.
    /// `None` means not reported, never a reported zero.
    pub cost: Option<f64>,
    /// Accumulated token usage.
    pub tokens: Usage,
    /// Outcome of the last execution.
    pub outcome: Option<SessionOutcome>,
    /// Display title.
    pub title: Option<String>,
    /// Working directory, in the server's spelling.
    pub directory: String,
    /// Staged, uncommitted rewind.
    pub revert: Option<RevertState>,
    /// When execution last began, in milliseconds.
    pub busy_ms: Option<f64>,
    /// When the session last became idle.
    pub idle_ms: Option<f64>,
    /// Last update.
    pub updated_ms: f64,
    /// Whether the session has ever been marked viewed.
    pub viewed: bool,
    /// Whether the session is archived.
    pub archived: bool,
    /// Live status detail (wait, goal line, background counts,
    /// last-message cache usage, checkpoint availability), when
    /// the server reported a status for this session. None means
    /// unknown, never that every count is zero.
    pub status_detail: Option<crate::session_values::SessionStatusDetail>,
}

/// A page request over sessions, newest first unless `order` says otherwise.
///
/// Every optional field is a filter the server applies. An adapter that
/// cannot honor one refuses the request through
/// [`SessionFilter::check_supported`] instead of dropping it, so a caller
/// never mistakes a narrower listing for the one it asked for.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SessionFilter {
    /// Maximum page size.
    pub limit: Option<u32>,
    /// Page order. `None` leaves the adapter's default, newest first.
    pub order: Option<PageOrder>,
    /// Only the children of this session. `None` means any parent.
    pub parent: Option<SessionId>,
    /// Only sessions whose archived state matches. `None` leaves the
    /// server's default.
    pub archived: Option<bool>,
    /// Free-text search the server performs.
    pub search: Option<String>,
    /// Server location filter, in the server's path semantics.
    pub directory: Option<String>,
    /// Server project filter.
    pub project: Option<ProjectId>,
    /// Opaque cursor from the previous page.
    pub cursor: Option<String>,
}

/// One page of sessions.
#[derive(Clone, Debug, PartialEq)]
pub struct SessionPage {
    /// Sessions in server order.
    pub sessions: Vec<SessionRecord>,
    /// Cursor of the following page.
    pub next: Option<String>,
}

/// Page order for a first request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PageOrder {
    /// Oldest first.
    Ascending,
    /// Newest first.
    Descending,
}

/// Which optional [`SessionFilter`] fields an adapter honors.
///
/// An adapter declares this once and calls
/// [`SessionFilter::check_supported`] before building a request. The default
/// refuses everything, so a new adapter opts in field by field.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SessionFilterSupport {
    /// Free-text search reaches the server.
    pub search: bool,
    /// Archived rows can be included or excluded.
    pub archived: bool,
    /// A location filter reaches the server.
    pub directory: bool,
    /// A project filter reaches the server.
    pub project: bool,
    /// Oldest-first order is honored. Newest first is always the default.
    pub ascending_order: bool,
}

impl SessionFilter {
    /// Refuses the first set field `support` says the adapter cannot honor.
    ///
    /// # Errors
    ///
    /// Returns [`BackendError::unsupported`] naming the filter. Adapters
    /// call this before any request, so a refusal has no server effect.
    pub fn check_supported(&self, support: SessionFilterSupport) -> Result<(), BackendError> {
        if self.search.is_some() && !support.search {
            return Err(BackendError::unsupported("session search"));
        }
        if self.archived.is_some() && !support.archived {
            return Err(BackendError::unsupported("archived session filtering"));
        }
        if self.directory.is_some() && !support.directory {
            return Err(BackendError::unsupported("session directory filtering"));
        }
        if self.project.is_some() && !support.project {
            return Err(BackendError::unsupported("session project filtering"));
        }
        if self.order == Some(PageOrder::Ascending) && !support.ascending_order {
            return Err(BackendError::unsupported("oldest-first session order"));
        }
        Ok(())
    }
}

/// A page request over one session's messages.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct HistoryQuery {
    /// Maximum page size.
    pub limit: Option<u32>,
    /// Order of the first page; a cursor already carries its own.
    pub order: Option<PageOrder>,
    /// Opaque cursor.
    pub cursor: Option<String>,
}

/// One message position in history.
#[derive(Clone, Debug, PartialEq)]
pub enum HistoryRecord {
    /// A canonical entry.
    Entry(Box<ConversationEntry>),
    /// A row this build cannot represent as an entry.
    Diagnostic(Diagnostic),
}

/// A history page split into what the transcript shows and what it cannot.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DecodedHistory {
    /// Entries in the order the server returned them.
    pub entries: Vec<ConversationEntry>,
    /// Rows this build cannot represent as entries.
    pub diagnostics: Vec<Diagnostic>,
}

impl FromIterator<HistoryRecord> for DecodedHistory {
    fn from_iter<I: IntoIterator<Item = HistoryRecord>>(records: I) -> Self {
        let mut decoded = Self::default();
        for record in records {
            match record {
                HistoryRecord::Entry(entry) => decoded.entries.push(*entry),
                HistoryRecord::Diagnostic(diagnostic) => decoded.diagnostics.push(diagnostic),
            }
        }
        decoded
    }
}

/// One page of history in server order.
#[derive(Clone, Debug, PartialEq)]
pub struct HistoryPage {
    /// One record per server row.
    pub records: Vec<HistoryRecord>,
    /// Cursor of the following page.
    pub next: Option<String>,
}

/// A session to create.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NewSession {
    /// Working directory, in the server's spelling.
    pub directory: LocationKey,
    /// Model to pin, or the server default.
    pub model: Option<ModelRef>,
    /// Agent to start with.
    pub agent: Option<String>,
    /// Permission policy to request, or the server's own default.
    pub policy: Option<PermissionPolicy>,
    /// Display title.
    pub title: Option<String>,
}

/// A transient answer that never enters the conversation.
#[derive(Clone, Debug, PartialEq)]
pub struct Generated {
    /// Answer text.
    pub text: String,
    /// Token usage counted toward the session.
    pub tokens: Usage,
    /// Cost in US dollars, when the harness reports one.
    pub cost: Option<f64>,
}

/// The next live event, or `None` once the stream ends.
pub type NextEvent<'a> =
    Pin<Box<dyn Future<Output = Option<Result<ServerEvent, BackendError>>> + Send + 'a>>;

/// Live events of one connection.
pub trait EventSource: Send {
    /// The next event, or `None` once the stream ends.
    fn next(&mut self) -> NextEvent<'_>;
}

/// Builds a connection for one connection generation. A new endpoint or
/// credential is a new connector.
pub trait Connector: Send + Sync + std::fmt::Debug {
    /// Prepares a connection. This performs no network request.
    ///
    /// # Errors
    ///
    /// Returns [`BackendError`] when the backend cannot prepare a connection
    /// for `server` at `epoch`.
    fn connect(
        &self,
        server: ServerId,
        epoch: ConnectionEpoch,
    ) -> Result<Arc<dyn Connection>, BackendError>;

    /// The longest wait between two attempts to reconnect. A connector whose
    /// attempts cost nothing, such as a local socket, can ask for less.
    fn longest_reconnect_wait(&self) -> std::time::Duration {
        std::time::Duration::from_secs(10)
    }
}

/// Sessions, history and turns: what every adapter provides.
pub trait SessionBackend: Send + Sync {
    /// Server identity and version.
    fn info(&self) -> Pending<'_, BackendInfo>;
    /// Opens the live event stream.
    fn events(&self) -> Pending<'_, Box<dyn EventSource>>;
    /// Lists sessions in the requested order, newest first by default.
    ///
    /// A filter the adapter cannot honor is refused with
    /// [`BackendError::unsupported`], never silently dropped.
    fn list_sessions<'a>(&'a self, filter: &'a SessionFilter) -> Pending<'a, SessionPage>;
    /// Sessions the server reports as running right now. A complete answer is
    /// authoritative for every session of the server: a session absent from
    /// it is not running. Harnesses without such a list say so.
    fn running_sessions(&self) -> Pending<'_, Vec<SessionId>> {
        unsupported("running sessions")
    }
    /// Reads one session.
    fn session<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, SessionRecord>;
    /// Creates a session.
    fn create_session<'a>(&'a self, new: &'a NewSession) -> Pending<'a, SessionRecord>;
    /// Reads one page of messages.
    fn history<'a>(
        &'a self,
        session: &'a SessionKey,
        query: &'a HistoryQuery,
    ) -> Pending<'a, HistoryPage>;
    /// Reads one message.
    fn message<'a>(&'a self, message: &'a MessageKey) -> Pending<'a, HistoryRecord>;
    /// Submits a prompt and returns the server's queue acknowledgement.
    fn send_prompt<'a>(
        &'a self,
        target: &'a OperationTarget,
        draft: &'a PromptDraft,
    ) -> Pending<'a, InboxUser>;
    /// Interrupts the running turn; `false` when nothing was running.
    fn interrupt<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, bool>;
    /// Tells the harness that no reader shows this session any more, so a
    /// harness that discards unused sessions may let go of it. Most have
    /// nothing to do.
    fn release_session<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, ()> {
        Box::pin(std::future::ready(Ok(())))
    }
}

/// Session management beyond reading and prompting.
pub trait ManagementBackend: Send + Sync {
    /// Starts a native review of the explicitly selected repository changes.
    fn start_review<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _changes: &'a crate::NativeReviewTarget,
    ) -> Pending<'a, ()> {
        unsupported("native review")
    }

    /// Renames or archives a session.
    fn update_session<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _title: Option<&'a str>,
        _archived: Option<bool>,
    ) -> Pending<'a, ()> {
        unsupported("session editing")
    }
    /// Deletes a session.
    fn delete_session<'a>(&'a self, _target: &'a OperationTarget) -> Pending<'a, ()> {
        unsupported("session deletion")
    }
    /// Forks a session, optionally before one message.
    fn fork_session<'a>(
        &'a self,
        _session: &'a SessionKey,
        _before: Option<&'a MessageId>,
    ) -> Pending<'a, SessionRecord> {
        unsupported("forking")
    }
    /// Moves a session to another project directory.
    ///
    /// `delivery` selects the boundary: `None` applies the move now, while
    /// `Some(Delivery::Queue)` lets the server deliver it at the next step
    /// boundary. A move whose acknowledgement was lost is never retried.
    fn move_session<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _destination: &'a LocationKey,
        _delivery: Option<Delivery>,
    ) -> Pending<'a, ()> {
        unsupported("moving sessions")
    }
    /// Records that the idle state at `idle_ms` was seen.
    fn mark_viewed<'a>(&'a self, _target: &'a OperationTarget, _idle_ms: f64) -> Pending<'a, ()> {
        unsupported("read receipts")
    }
    /// Drops the turn holding `before` and everything after it from the
    /// conversation. Files are not changed.
    fn revert_history<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _before: &'a MessageId,
    ) -> Pending<'a, ()> {
        unsupported("history revert")
    }
    /// Undoes the file changes of the last `turns` turns.
    fn undo_file_changes<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _turns: u32,
    ) -> Pending<'a, ()> {
        unsupported("file undo")
    }
    /// Redoes the file changes most recently undone.
    fn redo_file_changes<'a>(&'a self, _target: &'a OperationTarget) -> Pending<'a, ()> {
        unsupported("file redo")
    }
    /// Sets the session's permission mode.
    fn set_permission_mode<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _mode: crate::PermissionMode,
    ) -> Pending<'a, ()> {
        unsupported("permission mode")
    }
    /// Sets the session's permission policy. The harness applies it from
    /// the next turn; nothing already running is changed.
    fn set_permission_policy<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _policy: PermissionPolicy,
    ) -> Pending<'a, ()> {
        unsupported("permission policy changes")
    }
    /// Pins the session's model.
    fn switch_model<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _model: &'a ModelRef,
    ) -> Pending<'a, ()> {
        unsupported("model switching")
    }
    /// Pins the session's agent.
    fn switch_agent<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _agent: &'a str,
    ) -> Pending<'a, ()> {
        unsupported("agent switching")
    }
    /// Runs a server command with arguments.
    fn run_command<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _name: &'a str,
        _text: &'a str,
        _files: &'a [PromptFileAttachment],
        _agents: &'a [PromptAgentAttachment],
        _delivery: Option<Delivery>,
    ) -> Pending<'a, ()> {
        unsupported("server commands")
    }
    /// Asks a transient side question.
    fn generate<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _prompt: &'a str,
    ) -> Pending<'a, Generated> {
        unsupported("side questions")
    }
    /// Exports one session.
    ///
    /// A server export preserves the harness's own document for import. A
    /// harness without one may build a client-side export from neutral
    /// history; [`SessionExport::source`] always says which, and a client
    /// export never claims to be a server document.
    fn export_session<'a>(
        &'a self,
        _session: &'a SessionKey,
        _redaction: ExportRedaction,
    ) -> Pending<'a, SessionExport> {
        unsupported("session export")
    }
    /// Imports one previously exported session.
    ///
    /// Only a server export can be imported. `location` overrides the target
    /// directory when set; `None` leaves the document's own location.
    fn import_session<'a>(
        &'a self,
        _export: &'a SessionExport,
        _location: Option<&'a LocationKey>,
    ) -> Pending<'a, SessionRecord> {
        unsupported("session import")
    }
    /// Imports one server export document exactly as the server wrote it.
    ///
    /// The document is the neutral shape of a server transfer: the summary,
    /// the message rows and any envelope fields this build does not name. A
    /// harness that imports a [`SessionExport`] can import this too; the
    /// default refuses because the rows are the harness's own.
    fn import_session_document<'a>(
        &'a self,
        _document: &'a SessionExportDocument,
        _location: Option<&'a LocationKey>,
    ) -> Pending<'a, SessionRecord> {
        unsupported("session import")
    }
    /// Activates a published skill in a session.
    ///
    /// `resume` asks the server to resume execution after appending the
    /// skill message; `None` leaves the server's default. This is a
    /// mutation, so a lost acknowledgement is never retried blindly.
    fn activate_skill<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _skill: &'a str,
        _resume: Option<bool>,
    ) -> Pending<'a, ()> {
        unsupported("skill activation")
    }
}

/// What a location offers.
pub trait CatalogBackend: Send + Sync {
    /// Models.
    fn models<'a>(&'a self, _directory: &'a str) -> Pending<'a, Vec<ModelInfo>> {
        unsupported("model catalogs")
    }
    /// The model used when none is pinned. An adapter that cannot name one
    /// answers `None`: that is an ordinary answer, not a failed read.
    fn default_model<'a>(&'a self, _directory: &'a str) -> Pending<'a, Option<ModelInfo>> {
        Box::pin(std::future::ready(Ok(None)))
    }
    /// Agents.
    fn agents<'a>(&'a self, _directory: &'a str) -> Pending<'a, Vec<AgentInfo>> {
        unsupported("agent catalogs")
    }
    /// Named commands.
    fn commands<'a>(&'a self, _directory: &'a str) -> Pending<'a, Vec<CommandInfo>> {
        unsupported("command catalogs")
    }
    /// MCP servers.
    fn mcp_servers<'a>(&'a self, _directory: &'a str) -> Pending<'a, Vec<McpServerInfo>> {
        unsupported("MCP status")
    }
    /// MCP resources and URI templates, kept distinct. An empty catalog is a
    /// real answer; an adapter without this capability fails instead.
    fn mcp_resources<'a>(&'a self, _directory: &'a str) -> Pending<'a, McpResourceCatalog> {
        unsupported("MCP resources")
    }
    /// Installs or replaces one MCP server at a location. A server with an
    /// existing name is updated, since the wire has one operation for both.
    ///
    /// An adapter that cannot mutate without provider authentication refuses a
    /// server requiring OAuth before sending anything.
    fn add_mcp_server<'a>(
        &'a self,
        _directory: &'a str,
        _config: &'a McpServerConfig,
    ) -> Pending<'a, ()> {
        unsupported("MCP server mutation")
    }
    /// Removes one MCP server from a location's runtime set.
    fn remove_mcp_server<'a>(&'a self, _directory: &'a str, _name: &'a str) -> Pending<'a, ()> {
        unsupported("MCP server mutation")
    }
    /// Connects one MCP server at runtime, overriding a disabled
    /// configuration until restart.
    ///
    /// An adapter that cannot connect without provider authentication refuses
    /// a server the location reports as requiring it before sending the
    /// connect request.
    fn connect_mcp_server<'a>(&'a self, _directory: &'a str, _name: &'a str) -> Pending<'a, ()> {
        unsupported("MCP server connection")
    }
    /// Disconnects one MCP server at runtime, removing its tools until it is
    /// reconnected.
    fn disconnect_mcp_server<'a>(&'a self, _directory: &'a str, _name: &'a str) -> Pending<'a, ()> {
        unsupported("MCP server connection")
    }
    /// Published skills, without their file bodies.
    fn skills<'a>(&'a self, _directory: &'a str) -> Pending<'a, Vec<SkillSummary>> {
        unsupported("skills")
    }
    /// One file of a published skill, bounded by `max_bytes`.
    ///
    /// `skill` is the server skill identifier from `skills`, and `path` is
    /// relative to the skill root in the server's spelling. An empty answer
    /// is a real empty file; an adapter without this capability fails
    /// instead.
    fn skill_file<'a>(
        &'a self,
        _directory: &'a str,
        _skill: &'a str,
        _path: &'a str,
        _max_bytes: usize,
    ) -> Pending<'a, FsFileContent> {
        unsupported("skill files")
    }
    /// Enables or disables one published skill.
    ///
    /// The selector names exactly one skill, by its published name or its
    /// server path. The answer reports the effective state, which can differ
    /// from the request when a policy overrides it.
    fn set_skill_enabled<'a>(
        &'a self,
        _directory: &'a str,
        _selector: &'a SkillSelector,
        _enabled: bool,
    ) -> Pending<'a, SkillConfigOutcome> {
        unsupported("skill configuration writes")
    }
    /// Replaces the extra roots searched for skills.
    ///
    /// The list is authoritative: a root left out is removed, and an empty
    /// list clears them.
    fn set_skill_extra_roots<'a>(
        &'a self,
        _directory: &'a str,
        _roots: &'a [String],
    ) -> Pending<'a, ()> {
        unsupported("skill extra roots")
    }
}

/// Pending permissions and forms. Replies are authoritative only once listed.
pub trait InteractionBackend: Send + Sync {
    /// A session's permission requests.
    fn permissions<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, Vec<PermissionRequest>> {
        unsupported("permissions")
    }
    /// Answers a permission request.
    fn reply_permission<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _request: &'a PermissionId,
        _reply: PermissionReply,
    ) -> Pending<'a, ()> {
        unsupported("permissions")
    }
    /// A session's forms.
    fn forms<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, Vec<FormInfo>> {
        unsupported("forms")
    }
    /// One session form by identity, as the server currently reports it.
    fn form<'a>(&'a self, _session: &'a SessionKey, _form: &'a FormId) -> Pending<'a, FormInfo> {
        unsupported("one form")
    }
    /// Answers a session form.
    fn reply_form<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _form: &'a FormId,
        _answer: &'a FormAnswer,
    ) -> Pending<'a, ()> {
        unsupported("forms")
    }
    /// Cancels a session form.
    fn cancel_form<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _form: &'a FormId,
        _message: Option<&'a str>,
    ) -> Pending<'a, ()> {
        unsupported("forms")
    }
    /// Forms owned by a location rather than a session.
    fn location_forms<'a>(&'a self, _directory: &'a str) -> Pending<'a, Vec<FormInfo>> {
        unsupported("location forms")
    }
    /// Answers a location form.
    fn reply_location_form<'a>(
        &'a self,
        _directory: &'a str,
        _form: &'a FormId,
        _answer: &'a FormAnswer,
    ) -> Pending<'a, ()> {
        unsupported("location forms")
    }
    /// Cancels a location form.
    fn cancel_location_form<'a>(
        &'a self,
        _directory: &'a str,
        _form: &'a FormId,
    ) -> Pending<'a, ()> {
        unsupported("location forms")
    }
}

/// The server-owned input queue, including compaction requests.
pub trait InboxBackend: Send + Sync {
    /// Queued user inputs.
    fn list<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, Vec<InboxUser>> {
        unsupported("a server inbox")
    }
    /// Changes a queued input between queue and steer.
    fn update_delivery<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _input: &'a MessageId,
        _delivery: Delivery,
    ) -> Pending<'a, ()> {
        unsupported("changing delivery")
    }
    /// Cancels a queued input.
    fn cancel<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _input: &'a MessageId,
    ) -> Pending<'a, ()> {
        unsupported("cancelling queued input")
    }
    /// Queued compaction requests.
    fn pending_compactions<'a>(
        &'a self,
        _session: &'a SessionKey,
    ) -> Pending<'a, Vec<InboxCompaction>> {
        unsupported("compaction")
    }
    /// Requests compaction.
    fn compact<'a>(&'a self, _target: &'a OperationTarget) -> Pending<'a, InboxCompaction> {
        unsupported("compaction")
    }
}

/// Shells and background jobs.
pub trait JobBackend: Send + Sync {
    /// A session's background jobs.
    fn list<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, Vec<JobInfo>> {
        unsupported("background jobs")
    }
    /// Every background job the server lists, across its sessions, in one
    /// read. Each job names its owning session; a job without one cannot be
    /// attributed and is not returned as zero for anyone.
    fn list_all<'a>(&'a self) -> Pending<'a, Vec<JobInfo>> {
        unsupported("background jobs")
    }
    /// Cancels one job.
    fn cancel<'a>(&'a self, _job: &'a str) -> Pending<'a, ()> {
        unsupported("cancelling jobs")
    }
    /// Cancels one job named by qualified target.
    ///
    /// Job ids alone are a bare-string convention and repeat across
    /// sessions on some harnesses, so a caller that captured a
    /// session passes its target alongside the id. The default fails
    /// closed with unsupported rather than delegating to the bare-id
    /// cancel: an adapter whose ids repeat across sessions must
    /// override this and address the job in the target session,
    /// refusing a qualified id that names a different session. Only
    /// an adapter whose job ids are proven globally unique may
    /// override this by delegating to the bare-id cancel.
    fn cancel_at<'a>(&'a self, _target: &'a OperationTarget, _job: &'a str) -> Pending<'a, ()> {
        unsupported("cancelling jobs")
    }
    /// Moves the session's running tools to the background.
    fn background_tools<'a>(&'a self, _target: &'a OperationTarget) -> Pending<'a, ()> {
        unsupported("backgrounding tools")
    }
    /// Starts a user shell command.
    fn run_shell<'a>(&'a self, _target: &'a OperationTarget, _command: &'a str) -> Pending<'a, ()> {
        unsupported("shell commands")
    }
    /// Reads retained shell output.
    fn shell_output<'a>(
        &'a self,
        _session: &'a SessionKey,
        _directory: Option<&'a str>,
        _shell: &'a str,
        _cursor: Option<u64>,
        _limit: Option<u64>,
    ) -> Pending<'a, ShellOutput> {
        unsupported("shell output")
    }
    /// Lists the shells at one location.
    ///
    /// An empty list is a real answer: the location has no shells, which is
    /// distinct from a harness that cannot report them.
    fn list_shells<'a>(&'a self, _directory: &'a str) -> Pending<'a, Vec<ShellRecord>> {
        unsupported("shell inventory")
    }
    /// Reads one shell's final status and exit.
    ///
    /// This is metadata only. Output stays behind `shell_output`; no terminal
    /// is emulated.
    fn shell<'a>(&'a self, _directory: &'a str, _shell: &'a str) -> Pending<'a, ShellRecord> {
        unsupported("shell inventory")
    }
    /// Kills and forgets a shell.
    fn remove_shell<'a>(
        &'a self,
        _session: &'a SessionKey,
        _directory: Option<&'a str>,
        _shell: &'a str,
    ) -> Pending<'a, ()> {
        unsupported("removing shells")
    }
}

/// How a staged rewind commit runs.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RewindOptions {
    /// Restore even when files changed since the checkpoint
    /// conflict. Ignored for a conversation-only rewind, which
    /// restores nothing.
    pub force: bool,
    /// Whether the commit restores files or only forks the
    /// conversation at the staged boundary.
    pub files: crate::session_values::RewindFiles,
}

impl RewindOptions {
    /// Restores files, overriding conflicts when `force` is set.
    #[must_use]
    pub const fn restoring(force: bool) -> Self {
        Self {
            force,
            files: crate::session_values::RewindFiles::Restore,
        }
    }

    /// Forks the conversation only; files stay as they are.
    #[must_use]
    pub const fn conversation_only() -> Self {
        Self {
            force: false,
            files: crate::session_values::RewindFiles::ConversationOnly,
        }
    }
}

/// Staged rewinds.
pub trait RewindBackend: Send + Sync {
    /// Stages a rewind to a message.
    fn stage<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _boundary: &'a MessageId,
    ) -> Pending<'a, RevertState> {
        unsupported("rewind")
    }
    /// Stages a rewind with explicit options. The staged mode is
    /// recorded with the stage, so a plain `commit` after a
    /// reconnect keeps it. Adapters whose rewind has no such
    /// options report unsupported for non-default options rather than
    /// silently discarding them by delegating to the plain stage.
    fn stage_with_options<'a>(
        &'a self,
        target: &'a OperationTarget,
        boundary: &'a MessageId,
        options: RewindOptions,
    ) -> Pending<'a, RevertState> {
        if options != RewindOptions::default() {
            return unsupported("rewind options");
        }
        self.stage(target, boundary)
    }
    /// Makes a staged rewind permanent. Resolves to the session the rewind
    /// forked, when the harness forks one (`None` when it rewinds in place).
    fn commit<'a>(&'a self, _target: &'a OperationTarget) -> Pending<'a, Option<SessionId>> {
        unsupported("rewind")
    }
    /// Makes a staged rewind permanent with explicit options.
    ///
    /// A commit that stops on changed files fails with
    /// [`BackendError::rewind_conflict`]: the error names the
    /// blocking files in its `conflicts` field, nothing was forked
    /// or restored, and the stage is kept so the caller can retry
    /// with `force` set. Adapters without such options report
    /// unsupported for non-default options instead of ignoring them.
    fn commit_with_options<'a>(
        &'a self,
        target: &'a OperationTarget,
        options: RewindOptions,
    ) -> Pending<'a, Option<SessionId>> {
        if options != RewindOptions::default() {
            return unsupported("rewind commit options");
        }
        self.commit(target)
    }
    /// Discards a staged rewind.
    fn clear<'a>(&'a self, _target: &'a OperationTarget) -> Pending<'a, ()> {
        unsupported("rewind")
    }
}

/// Read-only inspection of a session's workspace.
pub trait InspectionBackend: Send + Sync {
    /// File changes between two messages.
    fn diff<'a>(
        &'a self,
        _session: &'a SessionKey,
        _from: Option<&'a MessageId>,
        _to: Option<&'a MessageId>,
        _context: Option<u32>,
    ) -> Pending<'a, Vec<FileDiff>> {
        unsupported("diffs")
    }
    /// The account's usage limits at one location.
    ///
    /// `directory` is the location in the server's own spelling. The report
    /// captures it, and preserves figures the harness leaves absent as
    /// `None` rather than zero. `None` as the result means the harness
    /// answered with no limits at all, which is distinct from an empty report.
    fn usage_limits<'a>(&'a self, _directory: &'a str) -> Pending<'a, Option<UsageReport>> {
        unsupported("usage limits")
    }
    /// The permission policy the harness applies at one location. Read only;
    /// this never changes the harness's configuration.
    fn permission_policy<'a>(&'a self, _directory: &'a str) -> Pending<'a, PermissionPolicy> {
        unsupported("permission policy")
    }
    /// The permission ruleset the harness applies at one location. Read only;
    /// this never changes saved rules.
    ///
    /// The two failure shapes mean different things. An
    /// [`ErrorKind::Incompatible`] error means the harness has no ruleset
    /// concept at all, while `Ok(PermissionRuleset::default())` is a harness
    /// that has one and applies no rules. A caller must not treat the empty
    /// set as "no capability", or it will offer rule management to a harness
    /// that cannot answer.
    fn permission_rules<'a>(&'a self, _directory: &'a str) -> Pending<'a, PermissionRuleset> {
        unsupported("permission rules")
    }
    /// Searches files by name.
    fn find_files<'a>(
        &'a self,
        _directory: &'a str,
        _query: &'a str,
        _limit: u32,
    ) -> Pending<'a, Vec<FsEntry>> {
        unsupported("file search")
    }
    /// Lists one remote directory. The path is relative to `directory` in the
    /// server's spelling. An empty result is a real answer, distinct from
    /// unsupported.
    fn list_files<'a>(&'a self, _directory: &'a str, _path: &'a str) -> Pending<'a, Vec<FsEntry>> {
        unsupported("file list")
    }
    /// Reads one remote file, keeping content as bytes.
    ///
    /// The path is validated before the request and must stay inside its
    /// root. The result never exceeds `max_bytes`; an oversize file is an
    /// error, not a truncated read.
    fn read_file<'a>(
        &'a self,
        _directory: &'a str,
        _path: &'a str,
        _max_bytes: usize,
    ) -> Pending<'a, FsFileContent> {
        unsupported("file read")
    }
    /// Lists the server's authoritative projects, including those without
    /// sessions.
    ///
    /// Identity is the server's own project id. An adapter must not infer
    /// groups from session directories. An empty list is a server with no
    /// projects, distinct from the unsupported default.
    fn projects(&self) -> Pending<'_, Vec<ProjectInfo>> {
        unsupported("projects")
    }
    /// The saved worktree inventory for one project.
    ///
    /// `project` is the server-owned project id, never a directory-derived
    /// group. Each directory stays in the server's spelling. An empty list is
    /// a project with no saved worktrees, distinct from the unsupported
    /// default; this read never creates, refreshes or removes one.
    fn worktrees<'a>(&'a self, _project: &'a ProjectId) -> Pending<'a, Vec<Worktree>> {
        unsupported("worktrees")
    }
    /// Repository state at one location: provider and branches.
    ///
    /// `directory` is the location in the harness's own spelling. The read
    /// never mutates the repository, and a harness without a VCS concept
    /// refuses instead of answering an empty repository.
    fn vcs_info<'a>(&'a self, _directory: &'a str) -> Pending<'a, crate::VcsInfo> {
        unsupported("VCS info")
    }
    /// Working-tree file status at one location.
    ///
    /// An empty list is a clean repository, not a refused read.
    fn vcs_status<'a>(&'a self, _directory: &'a str) -> Pending<'a, Vec<crate::VcsStatus>> {
        unsupported("VCS status")
    }
    /// The comparison base the harness chose, when it reports one.
    fn vcs_base<'a>(&'a self, _directory: &'a str) -> Pending<'a, Option<crate::VcsBase>> {
        unsupported("VCS base")
    }
    /// Branch names at one location, optionally filtered and bounded.
    ///
    /// `search` and `limit` are applied by the server; an adapter that
    /// cannot honor one refuses the request instead of dropping it.
    fn vcs_branches<'a>(
        &'a self,
        _directory: &'a str,
        _search: Option<&'a str>,
        _limit: Option<u32>,
    ) -> Pending<'a, Vec<String>> {
        unsupported("VCS branches")
    }
    /// A repository diff at one location.
    ///
    /// `mode` is required by the wire contract. `base` narrows a branch
    /// comparison, `context` bounds the patch context, and `untracked`
    /// chooses how untracked entries are reported.
    fn vcs_diff<'a>(
        &'a self,
        _directory: &'a str,
        _mode: crate::VcsMode,
        _base: Option<&'a str>,
        _context: Option<u32>,
        _untracked: Option<crate::VcsUntracked>,
    ) -> Pending<'a, Vec<crate::FileDiff>> {
        unsupported("VCS diff")
    }
    /// The session's goal.
    fn goal<'a>(
        &'a self,
        _session: &'a SessionKey,
        _directory: &'a str,
    ) -> Pending<'a, Option<GoalState>> {
        unsupported("goals")
    }

    /// How this harness measures a native goal, as reported by the
    /// adapter implementing this trait. Defaults to GoalModel::None
    /// so an adapter that reports nothing never inherits another
    /// harness' measurements.
    fn goal_model(&self) -> GoalModel {
        GoalModel::None
    }

    /// Reads the native goal with harness-specific progress measurements.
    ///
    /// The default delegates to goal only when the adapter reports
    /// GoalModel::Rounds; a token-accounted or unreported harness must
    /// override this instead of having round counts it never measured
    /// reported for it.
    fn native_goal<'a>(
        &'a self,
        session: &'a SessionKey,
        directory: &'a str,
    ) -> Pending<'a, Option<crate::NativeGoal>> {
        if self.goal_model() != GoalModel::Rounds {
            return unsupported("native goals");
        }
        Box::pin(async move {
            self.goal(session, directory)
                .await
                .map(|goal| goal.map(crate::NativeGoal::Rounds))
        })
    }

    /// Applies a person-selected action and reads back the native goal.
    fn change_native_goal<'a>(
        &'a self,
        _target: &'a OperationTarget,
        _action: &'a crate::NativeGoalAction,
    ) -> Pending<'a, Option<crate::NativeGoal>> {
        unsupported("native goal changes")
    }

    /// Reads a session's durable event log.
    ///
    /// `after` is an exclusive sequence; `None` starts at the beginning.
    /// The mode chooses the stored tail or a stream that stays open for live
    /// items after it.
    fn session_log<'a>(
        &'a self,
        _session: &'a SessionKey,
        _after: Option<u64>,
        _mode: SessionLogMode,
    ) -> Pending<'a, Box<dyn SessionLogSource>> {
        unsupported("session log")
    }

    /// Reads aggregate session activity for an optional range.
    ///
    /// An answer with zero counts is a real, empty range; a harness without
    /// the route reports unsupported instead.
    fn session_stats<'a>(&'a self, _query: &'a StatsQuery) -> Pending<'a, SessionStats> {
        unsupported("session stats")
    }
}

/// One operation against the backend service itself.
///
/// These act on the process or configuration behind a connection, not on a
/// session. They are deliberately separate from reconnecting: a reconnect
/// redials whatever is already running, while a reload asks the running
/// service to re-read its configuration and a restart replaces the process.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ServiceOperation {
    /// Re-read configuration without replacing the process.
    Reload,
    /// Stop the process and start it again with the same configuration.
    Restart,
}

impl ServiceOperation {
    /// The feature that publishes whether an adapter offers this operation.
    #[must_use]
    pub const fn feature(self) -> Feature {
        match self {
            Self::Reload => Feature::ServiceReload,
            Self::Restart => Feature::ServiceRestart,
        }
    }
}

/// Lifecycle of the backend service behind a connection.
///
/// An adapter that does not implement this reports no support, and the
/// default methods refuse. Reload is only offered when the harness documents
/// a route that rebuilds its configuration; restart is only offered when this
/// client owns the process. An attached server is somebody else's process:
/// refuse its restart with the reason instead of reconnecting in its place.
pub trait ServiceBackend: Send + Sync {
    /// Whether this client owns the process behind the service.
    ///
    /// Ownership is what makes a restart possible. It is false for an
    /// attached daemon or HTTP server even when the socket is on the same
    /// machine.
    fn owns_service(&self) -> bool {
        false
    }

    /// Asks the running service to re-read its configuration.
    ///
    /// The connection keeps its generation. The service may cancel pending
    /// interactions and rebuild its workers, so the caller reconciles
    /// afterwards. Nothing is reported as reloaded unless the service
    /// acknowledged it.
    fn reload_service(&self) -> Pending<'_, ()> {
        unsupported("service reload")
    }

    /// Stops the service and starts it again with the same configuration.
    ///
    /// Only an owned service can do this. The new process uses the
    /// configuration the adapter was built with, never a guess from the
    /// current session.
    fn restart_service(&self) -> Pending<'_, ()> {
        unsupported("service restart")
    }
}

/// An adapter's absent capability: every method reports unsupported.
#[derive(Clone, Copy, Debug, Default)]
pub struct Unsupported;

impl ManagementBackend for Unsupported {}
impl CatalogBackend for Unsupported {}
impl InteractionBackend for Unsupported {}
impl InboxBackend for Unsupported {}
impl JobBackend for Unsupported {}
impl RewindBackend for Unsupported {}
impl InspectionBackend for Unsupported {}
impl ServiceBackend for Unsupported {}

fn unsupported<'a, T: Send + 'a>(operation: &'static str) -> Pending<'a, T> {
    Box::pin(async move { Err(BackendError::unsupported(operation)) })
}

/// Every [`Feature`], for adapters and snapshots that enumerate them.
pub const FEATURES: [Feature; 51] = [
    Feature::SessionEditing,
    Feature::Fork,
    Feature::ModelSelection,
    Feature::AgentSelection,
    Feature::Models,
    Feature::Agents,
    Feature::Commands,
    Feature::Mcp,
    Feature::Skills,
    Feature::SkillFiles,
    Feature::SkillConfigWrite,
    Feature::SkillExtraRoots,
    Feature::SideQuestions,
    Feature::ReadReceipts,
    Feature::Interactions,
    Feature::LocationForms,
    Feature::LocationFormEvents,
    Feature::Inbox,
    Feature::Compaction,
    Feature::Jobs,
    Feature::BackgroundTools,
    Feature::Shell,
    Feature::ShellInventory,
    Feature::Rewind,
    Feature::Diff,
    Feature::FileSearch,
    Feature::FileList,
    Feature::FileRead,
    Feature::Goals,
    Feature::NativeReview,
    Feature::HistoryRevert,
    Feature::UsageLimits,
    Feature::PermissionPolicy,
    Feature::PermissionPolicySet,
    Feature::FileUndo,
    Feature::PermissionMode,
    Feature::PermissionRules,
    Feature::Projects,
    Feature::Worktrees,
    Feature::McpResources,
    Feature::VcsRead,
    Feature::McpMutation,
    Feature::FormGet,
    Feature::ServiceReload,
    Feature::ServiceRestart,
    Feature::SessionExport,
    Feature::SessionImport,
    Feature::SessionLog,
    Feature::SessionStats,
    Feature::McpConnection,
    Feature::SkillActivation,
];

/// One optional behavior an adapter may offer beyond sessions and turns.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Feature {
    /// Renaming, archiving, moving or deleting sessions, as an adapter
    /// backs them.
    SessionEditing,
    /// Forking a session.
    Fork,
    /// Pinning a session model.
    ModelSelection,
    /// Pinning a session agent.
    AgentSelection,
    /// The model catalog.
    Models,
    /// The agent catalog.
    Agents,
    /// Named commands.
    Commands,
    /// MCP server status.
    Mcp,
    /// MCP resource and URI-template metadata, as reported by
    /// CatalogBackend::mcp_resources.
    McpResources,
    /// Published skills, as reported by CatalogBackend::skills.
    Skills,
    /// Reading one file of a published skill, as done by
    /// CatalogBackend::skill_file.
    SkillFiles,
    /// Enabling or disabling a published skill, as done by
    /// CatalogBackend::set_skill_enabled.
    SkillConfigWrite,
    /// Replacing the extra skill roots, as done by
    /// CatalogBackend::set_skill_extra_roots.
    SkillExtraRoots,
    /// Transient side questions.
    SideQuestions,
    /// Marking a session viewed.
    ReadReceipts,
    /// Session permissions and forms.
    Interactions,
    /// Location-owned form lists.
    LocationForms,
    /// Live location-owned forms.
    LocationFormEvents,
    /// The server input queue.
    Inbox,
    /// Context compaction.
    Compaction,
    /// Background jobs.
    Jobs,
    /// Backgrounding running tools.
    BackgroundTools,
    /// User shell commands and output.
    Shell,
    /// Shell inventory, as reported by JobBackend::list_shells and
    /// JobBackend::shell.
    ShellInventory,
    /// Staged rewind.
    Rewind,
    /// Session diffs.
    Diff,
    /// File search.
    FileSearch,
    /// Listing remote files, as reported by InspectionBackend::list_files.
    FileList,
    /// Reading remote file bytes, as reported by InspectionBackend::read_file.
    FileRead,
    /// Session goals.
    Goals,
    /// A native review of explicit changes in a session's working tree.
    NativeReview,
    /// Dropping later turns from a conversation without touching files.
    HistoryRevert,
    /// Account usage limits.
    UsageLimits,
    /// The permission policy applied at one location, as reported
    /// by InspectionBackend::permission_policy.
    PermissionPolicy,
    /// Setting one session's permission policy, as done by
    /// ManagementBackend::set_permission_policy.
    PermissionPolicySet,
    /// Undoing and redoing the file changes of recent turns.
    FileUndo,
    /// Reading the session's permission mode and setting it.
    PermissionMode,
    /// The permission ruleset applied at one location, as reported by
    /// InspectionBackend::permission_rules.
    PermissionRules,
    /// The server's authoritative project inventory, as reported by
    /// InspectionBackend::projects.
    Projects,
    /// Saved worktree directories for a project, as reported by
    /// InspectionBackend::worktrees.
    Worktrees,
    /// Repository state, branches and diffs at one location, as reported by
    /// InspectionBackend's VCS reads.
    VcsRead,
    /// Adding, replacing and removing MCP servers, as done by
    /// CatalogBackend::add_mcp_server and CatalogBackend::remove_mcp_server.
    McpMutation,
    /// Reading one form by identity, as done by InteractionBackend::form.
    FormGet,
    /// Reloading the backend service's configuration, as done by
    /// ServiceBackend::reload_service.
    ServiceReload,
    /// Restarting the backend service's process, as done by
    /// ServiceBackend::restart_service.
    ServiceRestart,
    /// Exporting one session, from the harness or from neutral history.
    SessionExport,
    /// Importing one previously exported session.
    SessionImport,
    /// A session's durable event log.
    SessionLog,
    /// Aggregate session activity.
    SessionStats,
    /// Connecting and disconnecting MCP servers at runtime, as done by
    /// CatalogBackend::connect_mcp_server and
    /// CatalogBackend::disconnect_mcp_server.
    McpConnection,
    /// Activating a published skill in a session, as done by
    /// ManagementBackend::activate_skill.
    SkillActivation,
}

/// One kind of attachment a harness admits in a prompt.
///
/// Classification stays with the client, which sniffs bytes instead of
/// trusting a name; a harness only decides which sniffed kinds it takes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AttachmentKind {
    /// PNG raster image.
    Png,
    /// JPEG raster image.
    Jpeg,
    /// GIF raster image.
    Gif,
    /// WebP raster image.
    WebP,
    /// BMP raster image.
    Bmp,
    /// PDF document.
    Pdf,
    /// WAV audio.
    Wav,
    /// MP3 audio.
    Mp3,
    /// UTF-8 text, including source files.
    Text,
}

/// How typed `@` references reach a harness.
///
/// OpenCode reads server `file:` URIs, one-based `start`/`end` line-range
/// queries and mention spans in UTF-16 code units. A plain-text harness
/// reads the typed draft unchanged, with attachments travelling separately,
/// so no URI and no span is ever built for it.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum MentionDialect {
    /// Typed text is sent unchanged; no file URI or span is produced.
    #[default]
    PlainText,
    /// Server `file:` URIs with a one-based `start`/`end` query, and
    /// mention spans measured in UTF-16 code units.
    OpenCodeUri,
}

impl MentionDialect {
    /// Whether this dialect builds OpenCode `file:` URIs.
    #[must_use]
    pub const fn uses_open_code_uri(self) -> bool {
        matches!(self, Self::OpenCodeUri)
    }
}

/// How a harness rewinds a session to an earlier boundary.
///
/// OpenCode stages a file revert and applies it on a later commit; Codex
/// drops later turns from the conversation without touching files; a
/// checkpoint harness resolves a checkpoint when a rewind is staged and
/// forks and restores it when that rewind commits. These
/// are different operations sharing only the boundary a person picked, so
/// the client gates the staged half on RewindModel::StagedFiles alone
/// instead of assuming every harness stages.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum RewindModel {
    /// No rewind operation: boundary selection is browsing only.
    #[default]
    None,
    /// A staged file revert is previewed, confirmed, then staged.
    StagedFiles,
    /// Later turns are dropped from history; files are not changed.
    HistoryRevert,
    /// Staging resolves the boundary's checkpoint; committing forks at
    /// the boundary and restores that checkpoint. A plain session fork
    /// is not this operation and never substitutes for it.
    ForkCheckpoint,
}

impl RewindModel {
    /// Whether this model stages a file revert behind a confirmation.
    #[must_use]
    pub const fn stages_files(self) -> bool {
        matches!(self, Self::StagedFiles)
    }

    /// Whether this model offers any rewind operation at all.
    #[must_use]
    pub const fn is_supported(self) -> bool {
        !matches!(self, Self::None)
    }
}

/// How a harness measures progress toward a native goal.
///
/// A client-local plan is kept on the device either way; this describes
/// only the server's native goal surface, so a harness reporting
/// GoalModel::None offers no native goal command to show.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum GoalModel {
    /// The harness has no native goal.
    #[default]
    None,
    /// Progress is counted in continuation rounds.
    Rounds,
    /// Progress is counted in tokens spent.
    Tokens,
}

impl GoalModel {
    /// Whether this harness offers a native goal surface at all.
    #[must_use]
    pub const fn is_supported(self) -> bool {
        !matches!(self, Self::None)
    }
}

/// What a harness admits in a prompt, how typed references are sent, and
/// which rewind and native-goal models it reports.
///
/// The default refuses every attachment, sends typed text unchanged, and
/// reports no rewind and no native goal, so an adapter that reports
/// nothing fails closed instead of inheriting another harness' numbers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PromptPolicy {
    /// Per-attachment byte limit; zero refuses every payload.
    pub max_attachment_bytes: usize,
    /// Sniffed kinds the harness admits.
    pub admitted_kinds: &'static [AttachmentKind],
    /// How typed `@` references are sent.
    pub mention_dialect: MentionDialect,
    /// How the harness rewinds; RewindModel::None unless reported.
    pub rewind_model: RewindModel,
    /// How the harness measures a native goal; GoalModel::None unless
    /// reported.
    pub goal_model: GoalModel,
}

impl Default for PromptPolicy {
    fn default() -> Self {
        Self {
            max_attachment_bytes: 0,
            admitted_kinds: &[],
            mention_dialect: MentionDialect::PlainText,
            rewind_model: RewindModel::None,
            goal_model: GoalModel::None,
        }
    }
}

impl PromptPolicy {
    /// Builds a policy from the values one harness reports.
    #[must_use]
    pub const fn new(
        max_attachment_bytes: usize,
        admitted_kinds: &'static [AttachmentKind],
        mention_dialect: MentionDialect,
    ) -> Self {
        Self {
            max_attachment_bytes,
            admitted_kinds,
            mention_dialect,
            rewind_model: RewindModel::None,
            goal_model: GoalModel::None,
        }
    }

    /// Reports the rewind model this harness offers.
    #[must_use]
    pub const fn with_rewind_model(mut self, rewind_model: RewindModel) -> Self {
        self.rewind_model = rewind_model;
        self
    }

    /// Reports the native-goal model this harness offers.
    #[must_use]
    pub const fn with_goal_model(mut self, goal_model: GoalModel) -> Self {
        self.goal_model = goal_model;
        self
    }

    /// Whether this policy admits one sniffed kind.
    #[must_use]
    pub fn admits(self, kind: AttachmentKind) -> bool {
        self.admitted_kinds.contains(&kind)
    }
}

/// One connection: sessions plus whichever capabilities the adapter has.
///
/// Publication contract (OC-13#8): supports is the publication half
/// and the sub-backend getters are the implementation half. The one
/// hard rule is one-directional: a feature must never be reported
/// supported while the sub-backend that backs it still returns the
/// unsupported sentinel, because its calls can then only fail. The
/// reverse is not incoherence: a present sub-backend object (often
/// the connection itself) implements each method individually and
/// may still report unsupported per method, and some features are
/// version-gated at runtime. supports_coherence_violations checks
/// exactly the hard rule and nothing else, so it is truthful for
/// real adapters; adapters run it in their contract tests.
///
/// Precedence for the rewind/goal models: the rewind_model and
/// goal_model accessors win over the matching PromptPolicy fields.
/// The defaults derive the accessors from the policy, so an adapter
/// should override one source or the other, not both divergently.
pub trait Connection: SessionBackend {
    /// Whether the adapter offers a feature at all. Nothing is assumed.
    fn supports(&self, _feature: Feature) -> bool {
        false
    }
    /// Features reported supported whose backing sub-backend getter
    /// still returns the unsupported sentinel: every call into them
    /// can only fail, so the publication is certainly wrong. The
    /// reverse (a present sub-backend behind an unsupported feature)
    /// is not listed: presence says nothing about individual
    /// methods, and features may be gated per version. Every one of
    /// the 51 features in FEATURES names its backing sub-backend
    /// here, side questions included: they are ManagementBackend
    /// operations, not session operations.
    fn supports_coherence_violations(&self) -> Vec<Feature> {
        use std::ptr::eq as ptr_eq;
        let management = !ptr_eq(self.management(), &UNSUPPORTED_BACKEND);
        let catalogs = !ptr_eq(self.catalogs(), &UNSUPPORTED_BACKEND);
        let interactions = !ptr_eq(self.interactions(), &UNSUPPORTED_BACKEND);
        let inbox = !ptr_eq(self.inbox(), &UNSUPPORTED_BACKEND);
        let jobs = !ptr_eq(self.jobs(), &UNSUPPORTED_BACKEND);
        let rewind = !ptr_eq(self.rewind(), &UNSUPPORTED_BACKEND);
        let inspection = !ptr_eq(self.inspection(), &UNSUPPORTED_BACKEND);
        let service = !ptr_eq(self.service(), &UNSUPPORTED_BACKEND);
        let backed: [(Feature, bool); 45] = [
            (Feature::SessionEditing, management),
            (Feature::Fork, management),
            (Feature::ModelSelection, management),
            (Feature::AgentSelection, management),
            (Feature::SideQuestions, management),
            (Feature::ReadReceipts, management),
            (Feature::HistoryRevert, management),
            (Feature::FileUndo, management),
            (Feature::PermissionMode, management),
            (Feature::PermissionPolicySet, management),
            (Feature::NativeReview, management),
            (Feature::Models, catalogs),
            (Feature::Agents, catalogs),
            (Feature::Mcp, catalogs),
            (Feature::McpResources, catalogs),
            (Feature::Skills, catalogs),
            (Feature::SkillFiles, catalogs),
            (Feature::SkillConfigWrite, catalogs),
            (Feature::SkillExtraRoots, catalogs),
            (Feature::Commands, catalogs),
            (Feature::Interactions, interactions),
            (Feature::LocationForms, interactions),
            (Feature::LocationFormEvents, interactions),
            (Feature::Inbox, inbox),
            (Feature::Compaction, inbox),
            (Feature::Jobs, jobs),
            (Feature::BackgroundTools, jobs),
            (Feature::Shell, jobs),
            (Feature::ShellInventory, jobs),
            (Feature::Rewind, rewind),
            (Feature::Diff, inspection),
            (Feature::FileSearch, inspection),
            (Feature::FileList, inspection),
            (Feature::FileRead, inspection),
            (Feature::Projects, inspection),
            (Feature::Worktrees, inspection),
            (Feature::VcsRead, inspection),
            (Feature::McpMutation, catalogs),
            (Feature::FormGet, interactions),
            (Feature::SessionExport, management),
            (Feature::SessionImport, management),
            (Feature::SessionLog, inspection),
            (Feature::SessionStats, inspection),
            (Feature::McpConnection, catalogs),
            (Feature::SkillActivation, management),
        ];
        let mut violations: Vec<Feature> = backed
            .into_iter()
            .filter(|(feature, present)| self.supports(*feature) && !*present)
            .map(|(feature, _)| feature)
            .collect();
        // Goals, UsageLimits, PermissionPolicy and PermissionRules are
        // inspection backed too; the same one-directional rule applies.
        // Service operations have their own sub-backend.
        for (feature, present) in [
            (Feature::UsageLimits, inspection),
            (Feature::Goals, inspection),
            (Feature::PermissionPolicy, inspection),
            (Feature::PermissionRules, inspection),
            (Feature::ServiceReload, service),
            (Feature::ServiceRestart, service),
        ] {
            if self.supports(feature) && !present {
                violations.push(feature);
            }
        }
        violations
    }
    /// Session management.
    fn management(&self) -> &dyn ManagementBackend {
        &UNSUPPORTED_BACKEND
    }
    /// Location catalogs.
    fn catalogs(&self) -> &dyn CatalogBackend {
        &UNSUPPORTED_BACKEND
    }
    /// Permissions and forms.
    fn interactions(&self) -> &dyn InteractionBackend {
        &UNSUPPORTED_BACKEND
    }
    /// The server input queue.
    fn inbox(&self) -> &dyn InboxBackend {
        &UNSUPPORTED_BACKEND
    }
    /// Shells and jobs.
    fn jobs(&self) -> &dyn JobBackend {
        &UNSUPPORTED_BACKEND
    }
    /// Rewinds.
    fn rewind(&self) -> &dyn RewindBackend {
        &UNSUPPORTED_BACKEND
    }
    /// Workspace inspection.
    fn inspection(&self) -> &dyn InspectionBackend {
        &UNSUPPORTED_BACKEND
    }
    /// Lifecycle of the backend service behind this connection.
    fn service(&self) -> &dyn ServiceBackend {
        &UNSUPPORTED_BACKEND
    }
    /// Whether a steer should also move running tools to the background, as
    /// OpenCode's clients do. No other harness inherits this.
    fn backgrounds_tools_after_steer(&self) -> bool {
        false
    }
    /// Attachment and mention policy for prompts sent to this harness.
    /// The default refuses attachments and sends typed text unchanged.
    fn prompt_policy(&self) -> PromptPolicy {
        PromptPolicy::default()
    }
    /// How this harness rewinds. Defaults to the model named by the
    /// prompt policy, which is RewindModel::None unless reported.
    fn rewind_model(&self) -> RewindModel {
        self.prompt_policy().rewind_model
    }
    /// How this harness measures a native goal. Defaults to the model
    /// named by the prompt policy, which is GoalModel::None unless
    /// reported.
    fn goal_model(&self) -> GoalModel {
        self.prompt_policy().goal_model
    }
}

#[cfg(test)]
mod tests {
    use super::AttachmentKind;
    use super::BackendError;
    use super::CatalogBackend;
    use super::ErrorKind;
    use super::Feature;
    use super::GoalModel;
    use super::InspectionBackend;
    use super::JobBackend;
    use super::McpResourceCatalog;
    use super::MentionDialect;
    use super::MessageId;
    use super::MessageKey;
    use super::OperationTarget;
    use super::Pending;
    use super::PermissionRuleset;
    use super::PromptPolicy;
    use super::RewindBackend;
    use super::RewindModel;
    use super::RewindOptions;
    use super::ServerId;
    use super::SessionId;
    use super::SessionKey;

    /// A harness that has a ruleset concept and applies no rules.
    struct EmptyRules;

    impl InspectionBackend for EmptyRules {
        fn permission_rules<'a>(&'a self, _directory: &'a str) -> Pending<'a, PermissionRuleset> {
            Box::pin(async { Ok(PermissionRuleset::default()) })
        }
    }

    #[tokio::test]
    async fn no_ruleset_capability_is_distinct_from_an_empty_ruleset() {
        let absent = super::Unsupported
            .permission_rules("dir")
            .await
            .expect_err("the default has no ruleset capability");
        assert_eq!(absent.kind, ErrorKind::Incompatible);
        let empty = EmptyRules
            .permission_rules("dir")
            .await
            .expect("an empty ruleset is still an answer");
        assert!(empty.is_empty());
    }

    /// A harness that can report MCP resources and currently has none.
    struct EmptyCatalogs;

    impl CatalogBackend for EmptyCatalogs {
        fn mcp_resources<'a>(&'a self, _directory: &'a str) -> Pending<'a, McpResourceCatalog> {
            Box::pin(async { Ok(McpResourceCatalog::default()) })
        }
    }

    #[tokio::test]
    async fn no_resource_capability_is_distinct_from_an_empty_catalog() {
        let absent = super::Unsupported
            .mcp_resources("dir")
            .await
            .expect_err("the default has no resource capability");
        assert_eq!(absent.kind, ErrorKind::Incompatible);
        let empty = EmptyCatalogs
            .mcp_resources("dir")
            .await
            .expect("an empty catalog is still an answer");
        assert!(empty.is_empty());
    }

    #[test]
    fn the_default_policy_refuses_attachments_and_sends_plain_text() {
        let policy = PromptPolicy::default();
        assert_eq!(policy.max_attachment_bytes, 0);
        assert!(policy.admitted_kinds.is_empty());
        assert_eq!(policy.mention_dialect, MentionDialect::PlainText);
        assert!(!policy.mention_dialect.uses_open_code_uri());
        assert!(!policy.admits(AttachmentKind::Png));
        assert!(!policy.admits(AttachmentKind::Text));
        assert_eq!(policy.rewind_model, RewindModel::None);
        assert_eq!(policy.goal_model, GoalModel::None);
        assert!(!policy.rewind_model.is_supported());
        assert!(!policy.goal_model.is_supported());
    }

    #[test]
    fn a_reported_policy_admits_only_the_kinds_it_lists() {
        const KINDS: &[AttachmentKind] = &[AttachmentKind::Png, AttachmentKind::Text];
        let policy = PromptPolicy::new(1024, KINDS, MentionDialect::OpenCodeUri);
        assert_eq!(policy.max_attachment_bytes, 1024);
        assert!(policy.admits(AttachmentKind::Png));
        assert!(policy.admits(AttachmentKind::Text));
        assert!(!policy.admits(AttachmentKind::Pdf));
        assert!(policy.mention_dialect.uses_open_code_uri());
    }

    #[test]
    fn reported_rewind_and_goal_models_stay_visible() {
        let policy = PromptPolicy::default()
            .with_rewind_model(RewindModel::StagedFiles)
            .with_goal_model(GoalModel::Rounds);
        assert_eq!(policy.rewind_model, RewindModel::StagedFiles);
        assert!(policy.rewind_model.stages_files());
        assert!(policy.rewind_model.is_supported());
        assert_eq!(policy.goal_model, GoalModel::Rounds);
        assert!(policy.goal_model.is_supported());
        assert!(!RewindModel::HistoryRevert.stages_files());
        assert!(!RewindModel::ForkCheckpoint.stages_files());
        assert!(RewindModel::HistoryRevert.is_supported());
        assert!(GoalModel::Tokens.is_supported());
    }

    fn poll_ready<T>(mut future: Pending<'_, T>) -> Result<T, BackendError> {
        let waker = std::task::Waker::noop();
        let mut context = std::task::Context::from_waker(waker);
        for _ in 0..100 {
            if let std::task::Poll::Ready(result) = future.as_mut().poll(&mut context) {
                return result;
            }
        }
        panic!("future did not complete");
    }

    fn session_key() -> SessionKey {
        SessionKey::new(
            ServerId::new(),
            SessionId::try_new("ses_1").expect("session id"),
        )
    }

    struct GoalFake(GoalModel);

    impl InspectionBackend for GoalFake {
        fn goal_model(&self) -> GoalModel {
            self.0
        }

        fn goal<'a>(
            &'a self,
            _session: &'a SessionKey,
            _directory: &'a str,
        ) -> Pending<'a, Option<crate::session_values::GoalState>> {
            Box::pin(async move {
                Ok(Some(crate::session_values::GoalState {
                    id: "g1".to_owned(),
                    objective: "ship".to_owned(),
                    status: crate::session_values::GoalStatus::Active,
                    reason: None,
                    rounds: 3,
                    max_rounds: 10,
                }))
            })
        }
    }

    #[test]
    fn the_default_native_goal_only_reports_rounds_it_measured() {
        let key = session_key();
        for model in [GoalModel::None, GoalModel::Tokens] {
            let error = poll_ready(GoalFake(model).native_goal(&key, "/repo"))
                .expect_err("non-rounds model must not be labelled Rounds");
            assert_eq!(error.kind, ErrorKind::Incompatible, "{model:?}");
        }
        let goal = poll_ready(GoalFake(GoalModel::Rounds).native_goal(&key, "/repo"))
            .expect("rounds model")
            .expect("goal present");
        assert!(matches!(goal, crate::NativeGoal::Rounds(_)));
    }

    struct RewindFake {
        stages: std::sync::atomic::AtomicUsize,
        commits: std::sync::atomic::AtomicUsize,
    }

    impl RewindBackend for RewindFake {
        fn stage<'a>(
            &'a self,
            _target: &'a OperationTarget,
            _boundary: &'a MessageId,
        ) -> Pending<'a, crate::session_values::RevertState> {
            self.stages
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move {
                Ok(crate::session_values::RevertState {
                    message_id: MessageId::try_new("msg_1").expect("message id"),
                    snapshot: None,
                    files: Vec::new(),
                    files_mode: Default::default(),
                })
            })
        }

        fn commit<'a>(&'a self, _target: &'a OperationTarget) -> Pending<'a, Option<SessionId>> {
            self.commits
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move { Ok(None) })
        }
    }

    #[test]
    fn non_default_rewind_options_are_not_silently_ignored_by_default() {
        use std::sync::atomic::Ordering::SeqCst;
        let fake = RewindFake {
            stages: std::sync::atomic::AtomicUsize::new(0),
            commits: std::sync::atomic::AtomicUsize::new(0),
        };
        let target = OperationTarget::new(
            session_key(),
            identity::BindingRevision::new(1),
            identity::ConnectionEpoch::new(1),
        );
        let boundary = MessageId::try_new("msg_1").expect("message id");
        let error = poll_ready(fake.stage_with_options(
            &target,
            &boundary,
            RewindOptions::conversation_only(),
        ))
        .expect_err("conversation-only stage must not silently restore files");
        assert_eq!(error.kind, ErrorKind::Incompatible);
        assert_eq!(fake.stages.load(SeqCst), 0);
        let error = poll_ready(fake.commit_with_options(&target, RewindOptions::restoring(true)))
            .expect_err("forced commit must not silently drop force");
        assert_eq!(error.kind, ErrorKind::Incompatible);
        assert_eq!(fake.commits.load(SeqCst), 0);
        poll_ready(fake.stage_with_options(&target, &boundary, RewindOptions::default()))
            .expect("default options delegate to the plain stage");
        assert_eq!(fake.stages.load(SeqCst), 1);
    }

    struct JobFake {
        cancelled: std::sync::Mutex<Vec<String>>,
    }

    impl JobBackend for JobFake {
        fn cancel<'a>(&'a self, job: &'a str) -> Pending<'a, ()> {
            self.cancelled.lock().expect("lock").push(job.to_owned());
            Box::pin(async move { Ok(()) })
        }
    }

    #[test]
    fn cancel_at_fails_closed_by_default() {
        struct UniqueFake;
        impl JobBackend for UniqueFake {
            fn cancel_at<'a>(
                &'a self,
                _target: &'a OperationTarget,
                job: &'a str,
            ) -> Pending<'a, ()> {
                Box::pin(async move {
                    assert_eq!(job, "job-1");
                    Ok(())
                })
            }
        }
        // Regression for OC-13#1: the default must not delegate to the
        // bare-id cancel, whose id may repeat in another session.
        let fake = JobFake {
            cancelled: std::sync::Mutex::new(Vec::new()),
        };
        let target = OperationTarget::new(
            session_key(),
            identity::BindingRevision::new(1),
            identity::ConnectionEpoch::new(1),
        );
        let error = poll_ready(fake.cancel_at(&target, "job-1"))
            .expect_err("default cancel_at must fail closed");
        assert_eq!(error.kind, ErrorKind::Incompatible);
        assert!(fake.cancelled.lock().expect("lock").is_empty());
        // An adapter with globally unique ids opts in explicitly.
        poll_ready(UniqueFake.cancel_at(&target, "job-1")).expect("explicit override works");
    }

    #[test]
    fn error_constructors_bound_message_and_conflicts() {
        // Regression for OC-13#7.
        let error = BackendError::new(ErrorKind::ServerFailure, "x".repeat(100_000));
        assert!(error.message.len() <= super::MAX_BACKEND_ERROR_MESSAGE_BYTES + 3);
        let files: Vec<String> = (0..10_000).map(|index| format!("file-{index}")).collect();
        let error = BackendError::rewind_conflict(files);
        assert_eq!(error.conflicts.len(), super::MAX_BACKEND_ERROR_CONFLICTS);
        assert!(error.message.len() < 8192);
        assert!(error.message.contains("10000 total"));
    }

    #[test]
    fn a_session_filter_refuses_what_an_adapter_cannot_honor() {
        use super::PageOrder;
        use super::SessionFilter;
        use super::SessionFilterSupport;
        use identity::ProjectId;

        let support = SessionFilterSupport {
            search: true,
            archived: false,
            directory: true,
            project: false,
            ascending_order: false,
        };
        let filter = SessionFilter {
            archived: Some(true),
            ..SessionFilter::default()
        };
        assert_eq!(
            filter.check_supported(support).unwrap_err().kind,
            ErrorKind::Incompatible
        );
        let filter = SessionFilter {
            search: Some("needle".into()),
            directory: Some("/srv/work".into()),
            ..SessionFilter::default()
        };
        assert!(filter.check_supported(support).is_ok());
        let filter = SessionFilter {
            project: Some(ProjectId::try_new("prj_one").expect("project id")),
            ..SessionFilter::default()
        };
        assert!(filter.check_supported(support).is_err());
        let filter = SessionFilter {
            order: Some(PageOrder::Ascending),
            ..SessionFilter::default()
        };
        assert!(filter.check_supported(support).is_err());
        // Newest first is the universal default and is never refused.
        let filter = SessionFilter {
            order: Some(PageOrder::Descending),
            ..SessionFilter::default()
        };
        assert!(filter.check_supported(support).is_ok());
    }

    struct EmptyEvents;
    impl super::EventSource for EmptyEvents {
        fn next(&mut self) -> super::NextEvent<'_> {
            Box::pin(async move { None })
        }
    }

    /// A connection that publishes Jobs but leaves jobs() at the
    /// unsupported sentinel: the incoherence OC-13#8 describes.
    struct IncoherentConnection {
        jobs: JobFake,
    }
    impl super::SessionBackend for IncoherentConnection {
        fn info(&self) -> Pending<'_, super::BackendInfo> {
            super::unsupported("info")
        }
        fn events(&self) -> Pending<'_, Box<dyn super::EventSource>> {
            Box::pin(async move { Ok(Box::new(EmptyEvents) as Box<dyn super::EventSource>) })
        }
        fn list_sessions<'a>(
            &'a self,
            _filter: &'a super::SessionFilter,
        ) -> Pending<'a, super::SessionPage> {
            super::unsupported("list")
        }
        fn session<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, super::SessionRecord> {
            super::unsupported("session")
        }
        fn create_session<'a>(
            &'a self,
            _new: &'a super::NewSession,
        ) -> Pending<'a, super::SessionRecord> {
            super::unsupported("create")
        }
        fn history<'a>(
            &'a self,
            _session: &'a SessionKey,
            _query: &'a super::HistoryQuery,
        ) -> Pending<'a, super::HistoryPage> {
            super::unsupported("history")
        }
        fn message<'a>(
            &'a self,
            _message: &'a super::MessageKey,
        ) -> Pending<'a, super::HistoryRecord> {
            super::unsupported("message")
        }
        fn send_prompt<'a>(
            &'a self,
            _target: &'a OperationTarget,
            _draft: &'a super::PromptDraft,
        ) -> Pending<'a, super::InboxUser> {
            super::unsupported("prompt")
        }
        fn interrupt<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, bool> {
            super::unsupported("interrupt")
        }
    }
    impl super::Connection for IncoherentConnection {
        fn supports(&self, feature: Feature) -> bool {
            matches!(
                feature,
                Feature::Jobs | Feature::BackgroundTools | Feature::Shell
            )
        }
        fn jobs(&self) -> &dyn JobBackend {
            &self.jobs
        }
    }

    #[test]
    fn supports_publication_must_agree_with_sub_backends() {
        struct BareConnection(IncoherentConnection);
        impl super::SessionBackend for BareConnection {
            fn info(&self) -> Pending<'_, super::BackendInfo> {
                self.0.info()
            }
            fn events(&self) -> Pending<'_, Box<dyn super::EventSource>> {
                self.0.events()
            }
            fn list_sessions<'a>(
                &'a self,
                filter: &'a super::SessionFilter,
            ) -> Pending<'a, super::SessionPage> {
                self.0.list_sessions(filter)
            }
            fn session<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, super::SessionRecord> {
                self.0.session(session)
            }
            fn create_session<'a>(
                &'a self,
                new: &'a super::NewSession,
            ) -> Pending<'a, super::SessionRecord> {
                self.0.create_session(new)
            }
            fn history<'a>(
                &'a self,
                session: &'a SessionKey,
                query: &'a super::HistoryQuery,
            ) -> Pending<'a, super::HistoryPage> {
                self.0.history(session, query)
            }
            fn message<'a>(
                &'a self,
                message: &'a super::MessageKey,
            ) -> Pending<'a, super::HistoryRecord> {
                self.0.message(message)
            }
            fn send_prompt<'a>(
                &'a self,
                target: &'a OperationTarget,
                draft: &'a super::PromptDraft,
            ) -> Pending<'a, super::InboxUser> {
                self.0.send_prompt(target, draft)
            }
            fn interrupt<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, bool> {
                self.0.interrupt(session)
            }
        }
        impl super::Connection for BareConnection {
            fn supports(&self, feature: Feature) -> bool {
                matches!(
                    feature,
                    Feature::Jobs | Feature::BackgroundTools | Feature::Shell
                )
            }
            // jobs() deliberately left at the sentinel default.
        }
        struct FakeInspection;
        impl InspectionBackend for FakeInspection {}
        struct SubsetConnection {
            inspection: FakeInspection,
            goals_by_version: bool,
        }
        impl super::SessionBackend for SubsetConnection {
            fn info(&self) -> Pending<'_, super::BackendInfo> {
                super::unsupported("info")
            }
            fn events(&self) -> Pending<'_, Box<dyn super::EventSource>> {
                Box::pin(async move { Ok(Box::new(EmptyEvents) as Box<dyn super::EventSource>) })
            }
            fn list_sessions<'a>(
                &'a self,
                _filter: &'a super::SessionFilter,
            ) -> Pending<'a, super::SessionPage> {
                super::unsupported("list")
            }
            fn session<'a>(
                &'a self,
                _session: &'a SessionKey,
            ) -> Pending<'a, super::SessionRecord> {
                super::unsupported("session")
            }
            fn create_session<'a>(
                &'a self,
                _new: &'a super::NewSession,
            ) -> Pending<'a, super::SessionRecord> {
                super::unsupported("create")
            }
            fn history<'a>(
                &'a self,
                _session: &'a SessionKey,
                _query: &'a super::HistoryQuery,
            ) -> Pending<'a, super::HistoryPage> {
                super::unsupported("history")
            }
            fn message<'a>(
                &'a self,
                _message: &'a super::MessageKey,
            ) -> Pending<'a, super::HistoryRecord> {
                super::unsupported("message")
            }
            fn send_prompt<'a>(
                &'a self,
                _target: &'a OperationTarget,
                _draft: &'a super::PromptDraft,
            ) -> Pending<'a, super::InboxUser> {
                super::unsupported("prompt")
            }
            fn interrupt<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, bool> {
                super::unsupported("interrupt")
            }
        }
        impl super::Connection for SubsetConnection {
            fn supports(&self, feature: Feature) -> bool {
                match feature {
                    Feature::Diff => true,
                    Feature::Goals => self.goals_by_version,
                    _ => false,
                }
            }
            fn inspection(&self) -> &dyn InspectionBackend {
                &self.inspection
            }
        }
        use super::Connection as _;
        // Regression for OC-13#8: supports(Jobs) with the sentinel
        // jobs() is a violation; backing jobs() coherently clears it.
        let incoherent = IncoherentConnection {
            jobs: JobFake {
                cancelled: std::sync::Mutex::new(Vec::new()),
            },
        };
        // jobs() here returns the fake, so Jobs is coherent; Shell is
        // not reported, matching the fake backend present. The
        // sentinel case is the bare default connection:
        let bare = BareConnection(IncoherentConnection {
            jobs: JobFake {
                cancelled: std::sync::Mutex::new(Vec::new()),
            },
        });
        assert_eq!(
            bare.supports_coherence_violations(),
            vec![Feature::Jobs, Feature::BackgroundTools, Feature::Shell],
            "publishing Jobs over the sentinel must be flagged"
        );
        assert!(
            incoherent.supports_coherence_violations().is_empty(),
            "backing Jobs with a real sub-backend is coherent: {:?}",
            incoherent.supports_coherence_violations()
        );
        // Real adapters return themselves from every getter while
        // supports() publishes a subset (OpenCode: inspection is
        // present but PermissionPolicy is not; Codex: Goals tracks
        // the live version). The reverse direction is not a
        // violation, so both patterns must pass clean.
        for goals_by_version in [true, false] {
            let subset = SubsetConnection {
                inspection: FakeInspection,
                goals_by_version,
            };
            assert!(
                subset.supports_coherence_violations().is_empty(),
                "present inspection behind unsupported PermissionPolicy, and version-gated Goals, are coherent: {:?}",
                subset.supports_coherence_violations()
            );
        }
    }

    #[test]
    fn every_feature_is_listed_and_permission_policy_is_backed() {
        assert!(super::FEATURES.contains(&Feature::PermissionPolicy));
        assert!(super::FEATURES.contains(&Feature::PermissionPolicySet));
        assert!(super::FEATURES.contains(&Feature::PermissionRules));
        assert!(super::FEATURES.contains(&Feature::FileList));
        assert!(super::FEATURES.contains(&Feature::FileRead));
        assert!(super::FEATURES.contains(&Feature::Projects));
        assert!(super::FEATURES.contains(&Feature::Worktrees));
        assert!(super::FEATURES.contains(&Feature::McpResources));
        assert!(super::FEATURES.contains(&Feature::Skills));
        assert!(super::FEATURES.contains(&Feature::SkillFiles));
        assert!(super::FEATURES.contains(&Feature::SkillConfigWrite));
        assert!(super::FEATURES.contains(&Feature::SkillExtraRoots));
        assert!(super::FEATURES.contains(&Feature::ShellInventory));
        assert!(super::FEATURES.contains(&Feature::VcsRead));
        assert!(super::FEATURES.contains(&Feature::McpMutation));
        assert!(super::FEATURES.contains(&Feature::FormGet));
        assert!(super::FEATURES.contains(&Feature::ServiceReload));
        assert!(super::FEATURES.contains(&Feature::ServiceRestart));
        assert!(super::FEATURES.contains(&Feature::SessionExport));
        assert!(super::FEATURES.contains(&Feature::SessionImport));
        assert!(super::FEATURES.contains(&Feature::SessionLog));
        assert!(super::FEATURES.contains(&Feature::SessionStats));
        assert!(super::FEATURES.contains(&Feature::McpConnection));
        assert!(super::FEATURES.contains(&Feature::SkillActivation));
        assert_eq!(super::FEATURES.len(), 51);
        let mut listed = super::FEATURES.to_vec();
        listed.sort_by_key(|feature| format!("{feature:?}"));
        listed.dedup();
        assert_eq!(listed.len(), super::FEATURES.len());
    }

    #[tokio::test]
    async fn transfer_defaults_report_unsupported_instead_of_an_empty_answer() {
        use identity::ServerId;
        use identity::SessionId;
        use identity::SessionKey;

        use crate::ErrorKind;
        use crate::InspectionBackend;
        use crate::ManagementBackend;
        use crate::StatsQuery;
        use crate::Unsupported;

        let unsupported = Unsupported;
        let session = SessionKey::new(
            ServerId::new(),
            SessionId::try_new("ses_default").expect("session id"),
        );
        let export = unsupported
            .export_session(&session, crate::ExportRedaction::Complete)
            .await
            .expect_err("no export");
        assert_eq!(export.kind, ErrorKind::Incompatible);
        let log = unsupported
            .session_log(&session, None, crate::SessionLogMode::Snapshot)
            .await
            .err()
            .expect("no log");
        assert_eq!(log.kind, ErrorKind::Incompatible);
        let stats = unsupported
            .session_stats(&StatsQuery::default())
            .await
            .expect_err("no stats");
        assert_eq!(stats.kind, ErrorKind::Incompatible);
        assert!(stats.message.contains("stats"), "{stats}");
    }

    #[test]
    fn every_feature_is_enumerated_exactly_once() {
        let listed = [
            Feature::SessionEditing,
            Feature::Fork,
            Feature::ModelSelection,
            Feature::AgentSelection,
            Feature::Models,
            Feature::Agents,
            Feature::Commands,
            Feature::Mcp,
            Feature::Skills,
            Feature::SkillFiles,
            Feature::SkillConfigWrite,
            Feature::SkillExtraRoots,
            Feature::SideQuestions,
            Feature::ReadReceipts,
            Feature::Interactions,
            Feature::LocationForms,
            Feature::LocationFormEvents,
            Feature::Inbox,
            Feature::Compaction,
            Feature::Jobs,
            Feature::BackgroundTools,
            Feature::Shell,
            Feature::ShellInventory,
            Feature::Rewind,
            Feature::Diff,
            Feature::FileSearch,
            Feature::FileList,
            Feature::FileRead,
            Feature::Goals,
            Feature::NativeReview,
            Feature::HistoryRevert,
            Feature::UsageLimits,
            Feature::PermissionPolicy,
            Feature::PermissionPolicySet,
            Feature::FileUndo,
            Feature::PermissionMode,
            Feature::PermissionRules,
            Feature::Projects,
            Feature::Worktrees,
            Feature::McpResources,
            Feature::VcsRead,
            Feature::McpMutation,
            Feature::FormGet,
            Feature::ServiceReload,
            Feature::ServiceRestart,
            Feature::SessionExport,
            Feature::SessionImport,
            Feature::SessionLog,
            Feature::SessionStats,
            Feature::McpConnection,
            Feature::SkillActivation,
        ];
        assert_eq!(listed.len(), super::FEATURES.len());
        for feature in listed {
            assert_eq!(
                super::FEATURES
                    .iter()
                    .filter(|known| **known == feature)
                    .count(),
                1,
                "{feature:?} must appear exactly once in FEATURES"
            );
        }
        let mut sorted = super::FEATURES.to_vec();
        sorted.sort_by_key(|feature| format!("{feature:?}"));
        sorted.dedup();
        assert_eq!(
            sorted.len(),
            super::FEATURES.len(),
            "FEATURES must not repeat a variant"
        );
    }

    /// A connection that advertises exactly the listed features and
    /// backs none of them, leaving every sub-backend getter at the
    /// unsupported sentinel.
    struct AdvertisedOnly {
        advertised: &'static [Feature],
    }

    impl super::SessionBackend for AdvertisedOnly {
        fn info(&self) -> Pending<'_, super::BackendInfo> {
            super::unsupported("info")
        }
        fn events(&self) -> Pending<'_, Box<dyn super::EventSource>> {
            super::unsupported("events")
        }
        fn list_sessions<'a>(
            &'a self,
            _filter: &'a super::SessionFilter,
        ) -> Pending<'a, super::SessionPage> {
            super::unsupported("list")
        }
        fn session<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, super::SessionRecord> {
            super::unsupported("session")
        }
        fn create_session<'a>(
            &'a self,
            _new: &'a super::NewSession,
        ) -> Pending<'a, super::SessionRecord> {
            super::unsupported("create")
        }
        fn history<'a>(
            &'a self,
            _session: &'a SessionKey,
            _query: &'a super::HistoryQuery,
        ) -> Pending<'a, super::HistoryPage> {
            super::unsupported("history")
        }
        fn message<'a>(&'a self, _message: &'a MessageKey) -> Pending<'a, super::HistoryRecord> {
            super::unsupported("message")
        }
        fn send_prompt<'a>(
            &'a self,
            _target: &'a OperationTarget,
            _draft: &'a super::PromptDraft,
        ) -> Pending<'a, super::InboxUser> {
            super::unsupported("prompt")
        }
        fn interrupt<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, bool> {
            super::unsupported("interrupt")
        }
    }

    impl super::Connection for AdvertisedOnly {
        fn supports(&self, feature: Feature) -> bool {
            self.advertised.contains(&feature)
        }
    }

    #[test]
    fn an_advertised_feature_over_the_sentinel_is_a_violation() {
        use super::Connection as _;
        let silent = AdvertisedOnly { advertised: &[] };
        assert!(
            silent.supports_coherence_violations().is_empty(),
            "advertising nothing is always coherent"
        );
        let commands = AdvertisedOnly {
            advertised: &[Feature::Commands],
        };
        assert_eq!(
            commands.supports_coherence_violations(),
            vec![Feature::Commands],
            "advertising Commands with catalogs() at the sentinel is a violation"
        );
    }
}
