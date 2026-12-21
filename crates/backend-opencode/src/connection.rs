//! The OpenCode implementation of the connection contract.
//!
//! Each method is one `OpenCodeClient` call plus translation, so request bytes,
//! authentication, TLS and limits stay exactly the transport's.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use harness_api as domain;
use harness_api::BackendError;
use harness_api::Pending;
use identity::ConnectionEpoch;
use identity::FormId;
use identity::LocationKey;
use identity::MessageId;
use identity::MessageKey;
use identity::OperationTarget;
use identity::PermissionId;
use identity::ProjectId;
use identity::ServerId;
use identity::SessionKey;
use transport::ClientLimits;
use transport::Credential;
use transport::OpenCodeClient;
use transport::ServerEndpoint;
use transport::SessionLogMode;
use transport::TransportError;

use crate::catalog;
use crate::conversation;
use crate::goal_action;
use crate::interactions;
use crate::record;
use crate::server_events;
use crate::session_values;

/// OpenCode's per-attachment limit for prompt file input, in bytes.
pub const MAX_ATTACHMENT_BYTES: usize = 20 * 1024 * 1024;

/// Attachment kinds OpenCode admits in a prompt, as sniffed by the client.
const OPENCODE_ADMITTED_KINDS: &[domain::AttachmentKind] = &[
    domain::AttachmentKind::Png,
    domain::AttachmentKind::Jpeg,
    domain::AttachmentKind::Gif,
    domain::AttachmentKind::WebP,
    domain::AttachmentKind::Bmp,
    domain::AttachmentKind::Pdf,
    domain::AttachmentKind::Text,
];

/// The prompt policy OpenCode connections report: its own 20 MB limit and
/// admitted kinds, and its `file:` URI mention dialect with one-based
/// `start`/`end` queries and UTF-16 mention spans.
///
/// The reported rewind model is the staged file rewind. Conversation
/// revert is a separate capability, advertised as
/// `Feature::HistoryRevert` and served by the conversation-only revert
/// stage and its commit.
#[must_use]
pub const fn open_code_prompt_policy() -> domain::PromptPolicy {
    domain::PromptPolicy::new(
        MAX_ATTACHMENT_BYTES,
        OPENCODE_ADMITTED_KINDS,
        domain::MentionDialect::OpenCodeUri,
    )
    .with_rewind_model(domain::RewindModel::StagedFiles)
    .with_goal_model(domain::GoalModel::Rounds)
}

/// Everything needed to open OpenCode connections to one service generation.
#[derive(Clone, Debug)]
pub struct OpenCodeConnector {
    /// Base endpoint.
    pub endpoint: ServerEndpoint,
    /// Credential, or `None`.
    pub credential: Option<Credential>,
    /// Network bounds.
    pub limits: ClientLimits,
}

impl OpenCodeConnector {
    /// Builds the connector as the shared trait object a supervisor takes.
    #[must_use]
    pub fn shared(
        endpoint: ServerEndpoint,
        credential: Option<Credential>,
        limits: ClientLimits,
    ) -> Arc<dyn domain::Connector> {
        Arc::new(Self {
            endpoint,
            credential,
            limits,
        })
    }
}

impl domain::Connector for OpenCodeConnector {
    fn connect(
        &self,
        server: ServerId,
        epoch: ConnectionEpoch,
    ) -> Result<Arc<dyn domain::Connection>, BackendError> {
        let client = OpenCodeClient::new(
            server,
            epoch,
            self.endpoint.clone(),
            self.credential.clone(),
            self.limits,
        )
        .map_err(backend_error)?;
        Ok(Arc::new(OpenCodeConnection { server, client }))
    }
}

/// Translates a transport failure. Its message is already redacted and bounded.
#[must_use]
pub fn backend_error(error: TransportError) -> BackendError {
    use protocol_v2::ApiErrorKind as Wire;
    let too_large = error.is_response_too_large();
    let status = error.status;
    let kind = match error.kind {
        Wire::InvalidRequest => domain::ErrorKind::InvalidRequest,
        Wire::Unauthorized => domain::ErrorKind::Unauthorized,
        Wire::Forbidden => domain::ErrorKind::Forbidden,
        Wire::NotFound => domain::ErrorKind::NotFound,
        Wire::Conflict => domain::ErrorKind::Conflict,
        Wire::Busy => domain::ErrorKind::Busy,
        Wire::Incompatible => domain::ErrorKind::Incompatible,
        Wire::Transport => domain::ErrorKind::Transport,
        Wire::Decode => domain::ErrorKind::Decode,
        Wire::Cancelled => domain::ErrorKind::Cancelled,
        Wire::Timeout => domain::ErrorKind::Timeout,
        Wire::ServerFailure => domain::ErrorKind::ServerFailure,
        Wire::Unknown => domain::ErrorKind::Unknown,
    };
    let mut backend = BackendError::new(kind, error.message);
    backend.status = status;
    backend.too_large = too_large;
    backend
}

struct OpenCodeConnection {
    server: ServerId,
    client: OpenCodeClient,
}

/// Boxes one transport call and translates both outcomes.
fn call<'a, W, T>(
    future: impl Future<Output = Result<W, TransportError>> + Send + 'a,
    translate: impl FnOnce(W) -> Result<T, BackendError> + Send + 'a,
) -> Pending<'a, T>
where
    W: Send + 'a,
    T: Send + 'a,
{
    Box::pin(async move { translate(future.await.map_err(backend_error)?) })
}

fn unit(
    future: Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + '_>>,
) -> Pending<'_, ()> {
    call(future, Ok)
}

fn fs_entry(entry: transport::FsEntry) -> domain::FsEntry {
    domain::FsEntry {
        path: entry.path,
        kind: entry.kind,
    }
}

fn fs_file_content(file: transport::FileBytes) -> domain::FsFileContent {
    domain::FsFileContent {
        bytes: file.bytes,
        content_type: file.content_type,
    }
}

fn project_info(info: protocol_v2::ProjectInfo) -> Result<domain::ProjectInfo, BackendError> {
    let id = ProjectId::try_new(&info.id)
        .map_err(|error| BackendError::decode(format!("invalid project id: {error}")))?;
    Ok(domain::ProjectInfo {
        id,
        canonical: info.canonical,
        name: info.name,
        time: domain::ProjectTime {
            created_ms: info.time.created,
            updated_ms: info.time.updated,
            active_ms: info.time.active,
        },
        extra: info.extra,
    })
}

fn neutral_worktree(worktree: protocol_v2::WorktreeDirectory) -> domain::Worktree {
    domain::Worktree {
        directory: worktree.directory,
        strategy: worktree.strategy,
        extra: worktree.extra,
    }
}

fn neutral_export(
    data: protocol_v2::SessionTransferData,
) -> Result<domain::SessionExport, BackendError> {
    let info = data.session_info().map_err(|error| {
        BackendError::decode(format!("invalid exported session summary: {error}"))
    })?;
    Ok(domain::SessionExport {
        session: session_record(info),
        payload: domain::ExportPayload::Server {
            info: data.info,
            messages: data.messages,
            extra: data.extra,
        },
    })
}

fn neutral_tool_totals(totals: &protocol_v2::SessionToolTotals) -> domain::ToolTotals {
    domain::ToolTotals {
        calls: totals.calls,
        succeeded: totals.succeeded,
        failed: totals.failed,
        unfinished: totals.unfinished,
    }
}

fn neutral_tool_usage(usage: protocol_v2::SessionToolUsage) -> domain::ToolUsage {
    domain::ToolUsage {
        name: usage.name,
        calls: usage.calls,
        succeeded: usage.succeeded,
        failed: usage.failed,
        unfinished: usage.unfinished,
        duration_p50: usage.duration_p50,
    }
}

fn neutral_stats_tools(tools: protocol_v2::SessionStatsTools) -> domain::StatsTools {
    match tools {
        protocol_v2::SessionStatsTools::None => domain::StatsTools::None,
        protocol_v2::SessionStatsTools::Summary { totals } => domain::StatsTools::Summary {
            totals: neutral_tool_totals(&totals),
        },
        protocol_v2::SessionStatsTools::Detail { totals, usage } => domain::StatsTools::Detail {
            totals: neutral_tool_totals(&totals),
            usage: usage.into_iter().map(neutral_tool_usage).collect(),
        },
        protocol_v2::SessionStatsTools::Unknown => domain::StatsTools::Unknown,
    }
}

fn neutral_stats(info: protocol_v2::SessionStatsInfo) -> domain::SessionStats {
    domain::SessionStats {
        range: domain::StatsRange {
            from_ms: info.range.from,
            to_ms: info.range.to,
        },
        sessions: info.sessions,
        subagents: info.subagents,
        prompts: info.prompts,
        steps: info.steps,
        tokens: conversation::usage(&info.tokens),
        cost: info.cost,
        tools: neutral_stats_tools(info.tools),
        active_days: info.active_days,
        streak: info.streak,
        activity: info
            .activity
            .into_iter()
            .map(|activity| domain::StatsActivity {
                date: activity.date,
                steps: activity.steps,
            })
            .collect(),
        models: info
            .models
            .into_iter()
            .map(|model| domain::StatsModelUsage {
                model: catalog::model_ref(&model.model),
                steps: model.steps,
                tokens: conversation::usage(&model.tokens),
                cost: model.cost,
            })
            .collect(),
        extra: info.extra,
    }
}

fn neutral_log_item(item: protocol_v2::SessionLogItem) -> domain::SessionLogItem {
    let sequence = item.sequence();
    let aggregate = item.aggregate().map(str::to_owned);
    let version = item.durable.and_then(|durable| match durable.version {
        serde_json::Value::Null => None,
        version => Some(version),
    });
    domain::SessionLogItem {
        id: item.id,
        kind: item.kind,
        sequence,
        aggregate,
        version,
        data: item.data,
        extra: item.extra,
    }
}

/// The transport log stream as the neutral pull-based source.
struct LogSource {
    stream: transport::SessionLogStream,
}

impl domain::SessionLogSource for LogSource {
    fn next(&mut self) -> domain::NextSessionLog<'_> {
        Box::pin(async move {
            self.stream
                .next()
                .await
                .map(|item| item.map(neutral_log_item).map_err(backend_error))
        })
    }
}

fn neutral_vcs_info(info: protocol_v2::VcsInfo) -> domain::VcsInfo {
    domain::VcsInfo {
        provider: info.provider,
        branch: neutral_vcs_branch(info.branch),
        extra: info.extra,
    }
}

fn neutral_vcs_branch(branch: protocol_v2::VcsBranch) -> domain::VcsBranch {
    domain::VcsBranch {
        current: branch.current,
        default: branch.default,
        extra: branch.extra,
    }
}

fn neutral_vcs_status(status: protocol_v2::VcsFileStatus) -> domain::VcsStatus {
    let kind = match status.status {
        protocol_v2::VcsFileStatusKind::Added => domain::VcsFileStatus::Added,
        protocol_v2::VcsFileStatusKind::Deleted => domain::VcsFileStatus::Deleted,
        protocol_v2::VcsFileStatusKind::Modified => domain::VcsFileStatus::Modified,
        protocol_v2::VcsFileStatusKind::Unknown => domain::VcsFileStatus::Unknown,
    };
    domain::VcsStatus {
        file: status.file,
        additions: status.additions,
        deletions: status.deletions,
        status: kind,
        extra: status.extra,
    }
}

fn neutral_vcs_base(base: protocol_v2::VcsBase) -> domain::VcsBase {
    let source = match base.source {
        protocol_v2::VcsBaseSource::Reflog => domain::VcsBaseSource::Reflog,
        protocol_v2::VcsBaseSource::Default => domain::VcsBaseSource::Default,
        protocol_v2::VcsBaseSource::Unknown => domain::VcsBaseSource::Unknown,
    };
    domain::VcsBase {
        name: base.name,
        reference: base.reference,
        source,
        extra: base.extra,
    }
}

fn wire_vcs_mode(mode: domain::VcsMode) -> protocol_v2::VcsMode {
    match mode {
        domain::VcsMode::Working => protocol_v2::VcsMode::Working,
        domain::VcsMode::Branch => protocol_v2::VcsMode::Branch,
        domain::VcsMode::Committed => protocol_v2::VcsMode::Committed,
    }
}

fn wire_vcs_untracked(untracked: domain::VcsUntracked) -> protocol_v2::VcsUntracked {
    match untracked {
        domain::VcsUntracked::Files => protocol_v2::VcsUntracked::Files,
        domain::VcsUntracked::Folders => protocol_v2::VcsUntracked::Folders,
    }
}

fn session_record(info: protocol_v2::SessionInfo) -> domain::SessionRecord {
    domain::SessionRecord {
        revert: info.revert.as_ref().map(session_values::revert_state),
        model: info.model.as_ref().map(catalog::model_ref),
        permission_policy: None,
        tokens: conversation::usage(&info.tokens),
        outcome: info.outcome.map(session_values::session_outcome),
        id: info.id,
        parent: info.parent_id,
        project: info.project_id,
        agent: info.agent,
        pending_agent: None,
        pending_model: None,
        cost: Some(info.cost),
        title: info.title,
        directory: info.location.directory.as_str().to_owned(),
        busy_ms: info.time.busy,
        idle_ms: info.time.idle,
        updated_ms: info.time.updated,
        viewed: info.time.viewed.is_some(),
        archived: info.time.archived.is_some(),
        status_detail: None,
    }
}

fn history_record(
    session: &SessionKey,
    row: &serde_json::Value,
) -> Result<domain::HistoryRecord, BackendError> {
    conversation::decode_history_entry(session, row)
        .map_err(|error| BackendError::decode(error.to_string()))
}

fn wire_draft(draft: &domain::PromptDraft) -> transport::PromptDraft {
    transport::PromptDraft {
        text: draft.text.clone(),
        delivery: draft.delivery.map(session_values::wire_delivery),
        files: draft
            .files
            .iter()
            .map(session_values::wire_file_attachment)
            .collect(),
        agents: draft
            .agents
            .iter()
            .map(session_values::wire_agent_attachment)
            .collect(),
        resume: draft.resume,
    }
}

fn wire_order(order: domain::PageOrder) -> transport::SessionOrder {
    match order {
        domain::PageOrder::Ascending => transport::SessionOrder::Ascending,
        domain::PageOrder::Descending => transport::SessionOrder::Descending,
    }
}

/// Most sessions whose tool names one stream may seed before the
/// oldest seeding is forgotten and may be fetched again. A hostile
/// or merely busy server naming a fresh session per event cannot
/// grow this set without bound for the stream's life.
const SEED_SESSION_CAP: usize = 128;
/// History page size for a seeding refetch.
const SEED_PAGE_LIMIT: u32 = 50;
/// Pages a seeding refetch may scan. The scan stops earlier when
/// it finds the tool that triggered it or the history ends; this
/// bound is the end for a target older than the scanned tail.
const SEED_MAX_PAGES: usize = 10;

/// Bounded FIFO set of sessions already seeded (or being seeded)
/// on one stream. Inserting past the cap evicts the oldest entry.
#[derive(Default)]
struct SeededSessions {
    set: std::collections::HashSet<String>,
    order: std::collections::VecDeque<String>,
}

impl SeededSessions {
    fn contains(&self, session_id: &str) -> bool {
        self.set.contains(session_id)
    }

    fn insert(&mut self, session_id: &str) {
        if !self.set.insert(session_id.to_owned()) {
            return;
        }
        self.order.push_back(session_id.to_owned());
        while self.set.len() > SEED_SESSION_CAP {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.set.remove(&oldest);
        }
    }

    fn remove(&mut self, session_id: &str) {
        self.set.remove(session_id);
        self.order.retain(|queued| queued != session_id);
    }
}

/// Tool names learned by one background seeding refetch, reported
/// back to the pump when the fetch settles. `seeded` is false when
/// any page failed, so the session is un-marked and a later event
/// may retry instead of gating that session for the stream's life.
struct SeedOutcome {
    session_id: String,
    tools: Vec<(String, String, String)>,
    seeded: bool,
}

/// Pages one session's history newest-first until the triggering
/// tool is found, the history ends, or the page bound is hit, and
/// collects the names of every still-running tool passed on the way.
/// Runs off the event pump in a spawned task.
async fn fetch_seed_tools(
    client: OpenCodeClient,
    server: ServerId,
    session: identity::SessionId,
    target_message: String,
    target_tool: String,
    outcome: std::sync::mpsc::Sender<SeedOutcome>,
) {
    let session_id = session.as_str().to_owned();
    let key = SessionKey::new(server, session);
    let mut tools: Vec<(String, String, String)> = Vec::new();
    let mut cursor: Option<String> = None;
    let mut seeded = true;
    for _ in 0..SEED_MAX_PAGES {
        let page = client
            .list_raw_messages(
                &key,
                &transport::MessageQuery {
                    limit: Some(SEED_PAGE_LIMIT),
                    order: cursor
                        .is_none()
                        .then_some(transport::SessionOrder::Descending),
                    cursor: cursor.clone(),
                    kind: None,
                },
            )
            .await;
        let Ok(page) = page else {
            seeded = false;
            break;
        };
        if page.data.is_empty() {
            break;
        }
        let mut found = false;
        for row in &page.data {
            let Ok(domain::HistoryRecord::Entry(entry)) = history_record(&key, row) else {
                continue;
            };
            let Some(message) = entry.message() else {
                continue;
            };
            let domain::EntryContent::Assistant(assistant) = &entry.content else {
                continue;
            };
            for part in &assistant.parts {
                let domain::ContentPart::Tool(tool) = part else {
                    continue;
                };
                if message.native() == target_message && tool.id == target_tool {
                    found = true;
                }
                if matches!(
                    tool.state,
                    domain::ToolState::Running { .. } | domain::ToolState::Streaming { .. }
                ) {
                    tools.push((
                        message.native().to_owned(),
                        tool.id.clone(),
                        tool.name.clone(),
                    ));
                }
            }
        }
        if found {
            break;
        }
        match page.cursor.next {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    // The receiver may already be gone; a closed channel is not an error here.
    drop(outcome.send(SeedOutcome {
        session_id,
        tools,
        seeded,
    }));
}

struct Events {
    server: ServerId,
    client: OpenCodeClient,
    /// Sessions whose history tail was already refetched (or is
    /// being refetched) to seed tool names this stream never heard
    /// named. Bounded: the oldest entry is evicted past the cap.
    seeded: SeededSessions,
    /// Sessions with a seeding refetch currently in flight.
    seeding: std::collections::HashSet<String>,
    seed_sender: std::sync::mpsc::Sender<SeedOutcome>,
    seed_receiver: std::sync::mpsc::Receiver<SeedOutcome>,
    stream: transport::EventStream,
    /// Stateful translator remembering tool names so only execute
    /// targets derive children live.
    translator: server_events::ServerEventTranslator,
    /// Server events translated from one envelope but not yet
    /// handed out: one envelope can carry more than one change.
    pending: std::collections::VecDeque<domain::ServerEvent>,
    /// A run of consecutive undecodable envelopes reports once: every
    /// Undecodable makes the supervisor refresh, so a stream of them
    /// must not become a refresh per frame.
    undecodable_burst: bool,
}

impl Events {
    /// Applies every seeding outcome that has already settled,
    /// without waiting for any fetch still in flight. A failed
    /// fetch un-marks its session so a later event retries it.
    fn drain_seed_outcomes(&mut self) {
        while let Ok(outcome) = self.seed_receiver.try_recv() {
            self.seeding.remove(&outcome.session_id);
            if outcome.seeded {
                self.seeded.insert(&outcome.session_id);
                for (message, tool, name) in &outcome.tools {
                    self.translator
                        .seed_tool_name(&outcome.session_id, message, tool, name);
                }
            } else {
                self.seeded.remove(&outcome.session_id);
            }
        }
    }

    /// Per-envelope preprocessing for every envelope read from the
    /// stream, whether it is the first or a follow-up read inside
    /// the empty-translation loop: record the raw envelope, then
    /// queue a background seed when it is a metadata-bearing tool
    /// event whose name this stream never learned. Seeding runs in
    /// the background, so a slow or failing refetch never stalls
    /// event delivery behind it.
    fn preprocess_envelope(&mut self, envelope: &protocol_v2::EventEnvelope) {
        record::record_envelope(envelope);
        if let Some((session_id, message_id, tool_id)) = seed_target(envelope, &self.translator) {
            self.queue_seed(&session_id, &message_id, &tool_id);
        }
    }

    /// Queues a background seeding refetch for one session. The
    /// pump never awaits it: the triggering event is delivered
    /// ungated and later events pick the learned names up once
    /// the outcome drains. Deduped per session while queued, in
    /// flight, or seeded.
    fn queue_seed(&mut self, session_id: &str, message_id: &str, tool_id: &str) {
        if self.seeded.contains(session_id) || self.seeding.contains(session_id) {
            return;
        }
        let Ok(session) = identity::SessionId::try_new(session_id) else {
            return;
        };
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        self.seeded.insert(session_id);
        self.seeding.insert(session_id.to_owned());
        handle.spawn(fetch_seed_tools(
            self.client.clone(),
            self.server,
            session,
            message_id.to_owned(),
            tool_id.to_owned(),
            self.seed_sender.clone(),
        ));
    }
}

/// The tool target an envelope needs seeded, when it is a
/// metadata-bearing tool event naming a target this translator
/// has not learned the name of. Other envelopes, and targets
/// whose names are already known, need no seed.
fn seed_target(
    envelope: &protocol_v2::EventEnvelope,
    translator: &server_events::ServerEventTranslator,
) -> Option<(String, String, String)> {
    if !matches!(
        envelope.kind.as_str(),
        "session.tool.progress" | "session.tool.success" | "session.tool.failed"
    ) {
        return None;
    }
    let session_id = envelope
        .data
        .get("sessionID")
        .and_then(serde_json::Value::as_str)?;
    let message_id = envelope
        .data
        .get("assistantMessageID")
        .and_then(serde_json::Value::as_str)?;
    let tool_id = envelope
        .data
        .get("id")
        .and_then(serde_json::Value::as_str)?;
    if translator.knows_tool_name(session_id, message_id, tool_id) {
        return None;
    }
    Some((
        session_id.to_owned(),
        message_id.to_owned(),
        tool_id.to_owned(),
    ))
}

impl domain::EventSource for Events {
    fn next(&mut self) -> domain::NextEvent<'_> {
        Box::pin(async move {
            self.drain_seed_outcomes();
            if let Some(event) = self.pending.pop_front() {
                return Some(Ok(event));
            }
            // Loop rather than expect: a translator that ever
            // yields no event for an envelope must not panic the
            // event task; the next envelope is read instead.
            loop {
                let events = match self.stream.next().await? {
                    Ok(envelope) => {
                        self.preprocess_envelope(&envelope);
                        self.translator.server_event(self.server, &envelope)
                    }
                    Err(error) if error.is_stream_payload_decode() => {
                        vec![server_events::undecodable_event(error.message)]
                    }
                    Err(error) => return Some(Err(backend_error(error))),
                };
                let undecodable = events
                    .iter()
                    .any(|event| matches!(event.change, domain::ServerChange::Undecodable(_)));
                if undecodable {
                    if self.undecodable_burst {
                        continue;
                    }
                    self.undecodable_burst = true;
                } else {
                    self.undecodable_burst = false;
                }
                self.pending.extend(events);
                if let Some(event) = self.pending.pop_front() {
                    return Some(Ok(event));
                }
            }
        })
    }
}

/// OpenCode's session list expresses every neutral filter.
const SESSION_FILTER_SUPPORT: domain::SessionFilterSupport = domain::SessionFilterSupport {
    search: true,
    archived: true,
    directory: true,
    project: true,
    ascending_order: true,
};

/// Maps the neutral filter onto OpenCode's session query.
///
/// `parent: None` means any parent, so it becomes `ParentFilter::Any`, and
/// `order: None` keeps the newest-first default. A directory is validated as
/// a location key because OpenCode treats it as a server path, not free text.
fn session_query(filter: &domain::SessionFilter) -> Result<transport::SessionQuery, BackendError> {
    filter.check_supported(SESSION_FILTER_SUPPORT)?;
    let directory = filter
        .directory
        .as_deref()
        .map(LocationKey::try_new)
        .transpose()
        .map_err(|error| {
            BackendError::new(
                domain::ErrorKind::InvalidRequest,
                format!("invalid session directory: {error}"),
            )
        })?;
    let order = match filter.order.unwrap_or(domain::PageOrder::Descending) {
        domain::PageOrder::Ascending => transport::SessionOrder::Ascending,
        domain::PageOrder::Descending => transport::SessionOrder::Descending,
    };
    Ok(transport::SessionQuery {
        limit: filter.limit,
        order: Some(order),
        directory,
        project: filter.project.clone(),
        parent: filter
            .parent
            .clone()
            .map_or(transport::ParentFilter::Any, transport::ParentFilter::Of),
        archived: filter.archived,
        search: filter.search.clone(),
        cursor: filter.cursor.clone(),
    })
}

impl domain::SessionBackend for OpenCodeConnection {
    fn running_sessions(&self) -> Pending<'_, Vec<identity::SessionId>> {
        call(self.client.active_sessions(), Ok)
    }
    fn info(&self) -> Pending<'_, domain::BackendInfo> {
        call(self.client.info(), |info| {
            Ok(domain::BackendInfo {
                version: info.version,
            })
        })
    }

    fn events(&self) -> Pending<'_, Box<dyn domain::EventSource>> {
        let server = self.server;
        let client = self.client.clone();
        call(self.client.event_stream(), move |stream| {
            let (seed_sender, seed_receiver) = std::sync::mpsc::channel();
            Ok(Box::new(Events {
                server,
                client,
                seeded: SeededSessions::default(),
                seeding: std::collections::HashSet::new(),
                seed_sender,
                seed_receiver,
                stream,
                translator: server_events::ServerEventTranslator::new(),
                pending: std::collections::VecDeque::new(),
                undecodable_burst: false,
            }) as Box<dyn domain::EventSource>)
        })
    }

    fn list_sessions<'a>(
        &'a self,
        filter: &'a domain::SessionFilter,
    ) -> Pending<'a, domain::SessionPage> {
        Box::pin(async move {
            let query = session_query(filter)?;
            let page = self
                .client
                .list_sessions(&query)
                .await
                .map_err(backend_error)?;
            Ok(domain::SessionPage {
                sessions: page.data.into_iter().map(session_record).collect(),
                next: page.cursor.next,
            })
        })
    }

    fn session<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, domain::SessionRecord> {
        call(self.client.get_session(session), |info| {
            Ok(session_record(info))
        })
    }

    fn create_session<'a>(
        &'a self,
        new: &'a domain::NewSession,
    ) -> Pending<'a, domain::SessionRecord> {
        Box::pin(async move {
            if new.policy.is_some() {
                return Err(BackendError::unsupported(
                    "choosing a permission policy at creation",
                ));
            }
            let new = transport::NewSession {
                directory: new.directory.clone(),
                model: new.model.as_ref().map(catalog::wire_model_ref),
                agent: new.agent.clone(),
                title: new.title.clone(),
            };
            let info = self
                .client
                .create_session(&new)
                .await
                .map_err(backend_error)?;
            Ok(session_record(info))
        })
    }

    fn history<'a>(
        &'a self,
        session: &'a SessionKey,
        query: &'a domain::HistoryQuery,
    ) -> Pending<'a, domain::HistoryPage> {
        Box::pin(async move {
            let query = transport::MessageQuery {
                limit: query.limit,
                order: query.order.map(wire_order),
                cursor: query.cursor.clone(),
                kind: None,
            };
            let page = self
                .client
                .list_raw_messages(session, &query)
                .await
                .map_err(backend_error)?;
            // OpenCode v2 encodes a cursor pair for every non-empty page,
            // including the one that reached the start of the session, so a
            // page shorter than its limit is what exhausted that direction.
            let full = query
                .limit
                .is_none_or(|limit| page.data.len() >= limit as usize);
            Ok(domain::HistoryPage {
                records: page
                    .data
                    .into_iter()
                    .map(|row| history_record(session, &row))
                    .collect::<Result<_, _>>()?,
                // A malformed cursor is passed on so the client reports it.
                next: page
                    .cursor
                    .next
                    .filter(|next| full || next.chars().any(char::is_control)),
            })
        })
    }

    fn message<'a>(&'a self, message: &'a MessageKey) -> Pending<'a, domain::HistoryRecord> {
        call(self.client.get_raw_message(message), move |row| {
            history_record(message.session(), &row)
        })
    }

    fn send_prompt<'a>(
        &'a self,
        target: &'a OperationTarget,
        draft: &'a domain::PromptDraft,
    ) -> Pending<'a, domain::InboxUser> {
        Box::pin(async move {
            let item = self
                .client
                .send_prompt(target, &wire_draft(draft))
                .await
                .map_err(backend_error)?;
            Ok(session_values::inbox_user(&item))
        })
    }

    fn interrupt<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, bool> {
        call(self.client.interrupt(session), Ok)
    }
}

impl domain::Connection for OpenCodeConnection {
    fn supports(&self, feature: domain::Feature) -> bool {
        // Exhaustive on purpose: a future Feature variant must fail
        // to compile here instead of silently defaulting to true.
        // NativeReview is not implemented by this adapter. History
        // revert is the conversation-only revert stage and commit, a
        // separate capability from the staged file rewind under
        // Rewind. OpenCode reports no permission policy through this
        // contract, and its saved permission rules are read-only; the
        // policy default stays unsupported rather than guessing one.
        // ServiceReload is the documented `location.reload` route. There
        // is no documented restart: the server is an external process this
        // client does not own, so ServiceRestart stays off rather than
        // reconnecting under another name.
        match feature {
            domain::Feature::SessionEditing
            | domain::Feature::Fork
            | domain::Feature::ModelSelection
            | domain::Feature::AgentSelection
            | domain::Feature::Models
            | domain::Feature::Agents
            | domain::Feature::Commands
            | domain::Feature::Mcp
            | domain::Feature::McpResources
            | domain::Feature::McpMutation
            | domain::Feature::McpConnection
            | domain::Feature::FormGet
            | domain::Feature::Skills
            | domain::Feature::SkillFiles
            | domain::Feature::SkillActivation
            | domain::Feature::SideQuestions
            | domain::Feature::ReadReceipts
            | domain::Feature::Interactions
            | domain::Feature::LocationForms
            | domain::Feature::LocationFormEvents
            | domain::Feature::Inbox
            | domain::Feature::Compaction
            | domain::Feature::Jobs
            | domain::Feature::BackgroundTools
            | domain::Feature::Shell
            | domain::Feature::ShellInventory
            | domain::Feature::Rewind
            | domain::Feature::HistoryRevert
            | domain::Feature::Diff
            | domain::Feature::FileSearch
            | domain::Feature::FileList
            | domain::Feature::FileRead
            | domain::Feature::VcsRead
            | domain::Feature::UsageLimits
            | domain::Feature::Goals
            | domain::Feature::Projects
            | domain::Feature::Worktrees
            | domain::Feature::PermissionRules
            | domain::Feature::ServiceReload
            | domain::Feature::SessionExport
            | domain::Feature::SessionImport
            | domain::Feature::SessionLog
            | domain::Feature::SessionStats => true,
            // Skill configuration writes and extra roots are Codex
            // surfaces this adapter does not implement; skill file reads
            // are supported above.
            domain::Feature::SkillConfigWrite
            | domain::Feature::SkillExtraRoots
            | domain::Feature::NativeReview
            | domain::Feature::PermissionPolicy
            | domain::Feature::PermissionPolicySet
            | domain::Feature::FileUndo
            | domain::Feature::PermissionMode
            | domain::Feature::ServiceRestart => false,
        }
    }
    fn management(&self) -> &dyn domain::ManagementBackend {
        self
    }
    fn catalogs(&self) -> &dyn domain::CatalogBackend {
        self
    }
    fn interactions(&self) -> &dyn domain::InteractionBackend {
        self
    }
    fn inbox(&self) -> &dyn domain::InboxBackend {
        self
    }
    fn jobs(&self) -> &dyn domain::JobBackend {
        self
    }
    fn rewind(&self) -> &dyn domain::RewindBackend {
        self
    }
    fn inspection(&self) -> &dyn domain::InspectionBackend {
        self
    }
    fn service(&self) -> &dyn domain::ServiceBackend {
        self
    }
    fn backgrounds_tools_after_steer(&self) -> bool {
        true
    }
    fn prompt_policy(&self) -> domain::PromptPolicy {
        open_code_prompt_policy()
    }
    fn rewind_model(&self) -> domain::RewindModel {
        domain::RewindModel::StagedFiles
    }
    fn goal_model(&self) -> domain::GoalModel {
        domain::GoalModel::Rounds
    }
}

impl domain::ManagementBackend for OpenCodeConnection {
    fn update_session<'a>(
        &'a self,
        target: &'a OperationTarget,
        title: Option<&'a str>,
        archived: Option<bool>,
    ) -> Pending<'a, ()> {
        unit(Box::pin(
            self.client.update_session(target, title, archived),
        ))
    }

    fn delete_session<'a>(&'a self, target: &'a OperationTarget) -> Pending<'a, ()> {
        unit(Box::pin(self.client.delete_session(target)))
    }

    fn fork_session<'a>(
        &'a self,
        session: &'a SessionKey,
        before: Option<&'a MessageId>,
    ) -> Pending<'a, domain::SessionRecord> {
        call(self.client.fork_session(session, before), |info| {
            Ok(session_record(info))
        })
    }

    fn move_session<'a>(
        &'a self,
        target: &'a OperationTarget,
        destination: &'a LocationKey,
        delivery: Option<domain::Delivery>,
    ) -> Pending<'a, ()> {
        unit(Box::pin(self.client.move_session(
            target,
            destination.as_str(),
            delivery.map(session_values::wire_delivery),
        )))
    }

    fn mark_viewed<'a>(&'a self, target: &'a OperationTarget, idle_ms: f64) -> Pending<'a, ()> {
        unit(Box::pin(self.client.mark_viewed(target, idle_ms)))
    }

    fn revert_history<'a>(
        &'a self,
        target: &'a OperationTarget,
        before: &'a MessageId,
    ) -> Pending<'a, ()> {
        // A conversation revert stages with files: false and commits at
        // once. The stage changes no files, but it must not linger: a
        // definite commit refusal clears it. An uncertain commit may have
        // applied, so its stage stays for a read to reconcile instead of
        // being cleared blindly.
        Box::pin(async move {
            self.client
                .revert_stage(target, before, false)
                .await
                .map_err(backend_error)?;
            match self.client.revert_commit(target).await {
                Ok(()) => Ok(()),
                Err(error) => {
                    let error = backend_error(error);
                    if error.kind.admission_unknown() {
                        return Err(error);
                    }
                    match self.client.revert_clear(target).await {
                        Ok(()) => Err(error),
                        Err(clear_error) => {
                            let clear_error = backend_error(clear_error);
                            Err(BackendError::new(
                                error.kind,
                                format!(
                                    "{}; clearing the staged revert also failed: {}",
                                    error.message, clear_error.message
                                ),
                            ))
                        }
                    }
                }
            }
        })
    }

    fn switch_model<'a>(
        &'a self,
        target: &'a OperationTarget,
        model: &'a domain::ModelRef,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            self.client
                .switch_model(target, &catalog::wire_model_ref(model))
                .await
                .map_err(backend_error)
        })
    }

    fn switch_agent<'a>(&'a self, target: &'a OperationTarget, agent: &'a str) -> Pending<'a, ()> {
        unit(Box::pin(self.client.switch_agent(target, agent)))
    }

    fn run_command<'a>(
        &'a self,
        target: &'a OperationTarget,
        name: &'a str,
        text: &'a str,
        files: &'a [domain::PromptFileAttachment],
        agents: &'a [domain::PromptAgentAttachment],
        delivery: Option<domain::Delivery>,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let files: Vec<_> = files
                .iter()
                .map(session_values::wire_file_attachment)
                .collect();
            let agents: Vec<_> = agents
                .iter()
                .map(session_values::wire_agent_attachment)
                .collect();
            self.client
                .run_command(
                    target,
                    name,
                    text,
                    &files,
                    &agents,
                    delivery.map(session_values::wire_delivery),
                )
                .await
                .map_err(backend_error)
        })
    }

    fn activate_skill<'a>(
        &'a self,
        target: &'a OperationTarget,
        skill: &'a str,
        resume: Option<bool>,
    ) -> Pending<'a, ()> {
        unit(Box::pin(self.client.activate_skill(target, skill, resume)))
    }

    fn generate<'a>(
        &'a self,
        target: &'a OperationTarget,
        prompt: &'a str,
    ) -> Pending<'a, domain::Generated> {
        call(self.client.generate(target, prompt), |generated| {
            Ok(domain::Generated {
                tokens: conversation::usage(&generated.tokens),
                text: generated.text,
                cost: Some(generated.cost),
            })
        })
    }

    fn export_session<'a>(
        &'a self,
        session: &'a SessionKey,
        redaction: domain::ExportRedaction,
    ) -> Pending<'a, domain::SessionExport> {
        let sanitize = match redaction {
            domain::ExportRedaction::Complete => None,
            domain::ExportRedaction::Redacted => Some(true),
        };
        call(
            self.client.export_session(session, sanitize),
            neutral_export,
        )
    }

    fn import_session<'a>(
        &'a self,
        export: &'a domain::SessionExport,
        location: Option<&'a LocationKey>,
    ) -> Pending<'a, domain::SessionRecord> {
        Box::pin(async move {
            let domain::ExportPayload::Server { info, messages, .. } = &export.payload else {
                return Err(BackendError::new(
                    domain::ErrorKind::InvalidRequest,
                    "a client-side export cannot be imported",
                ));
            };
            let info = self
                .client
                .import_session(info, messages, location)
                .await
                .map_err(backend_error)?;
            Ok(session_record(info))
        })
    }

    fn import_session_document<'a>(
        &'a self,
        document: &'a domain::SessionExportDocument,
        location: Option<&'a LocationKey>,
    ) -> Pending<'a, domain::SessionRecord> {
        Box::pin(async move {
            let info = self
                .client
                .import_session(&document.info, &document.messages, location)
                .await
                .map_err(backend_error)?;
            Ok(session_record(info))
        })
    }
}

impl domain::CatalogBackend for OpenCodeConnection {
    fn models<'a>(&'a self, directory: &'a str) -> Pending<'a, Vec<domain::ModelInfo>> {
        call(self.client.list_models(directory), |values| {
            Ok(values.iter().map(catalog::model_info).collect())
        })
    }
    fn default_model<'a>(&'a self, directory: &'a str) -> Pending<'a, Option<domain::ModelInfo>> {
        call(self.client.default_model(directory), |value| {
            Ok(value.as_ref().map(catalog::model_info))
        })
    }
    fn agents<'a>(&'a self, directory: &'a str) -> Pending<'a, Vec<domain::AgentInfo>> {
        call(self.client.list_agents(directory), |values| {
            Ok(values.iter().map(catalog::agent_info).collect())
        })
    }
    fn commands<'a>(&'a self, directory: &'a str) -> Pending<'a, Vec<domain::CommandInfo>> {
        call(self.client.list_commands(directory), |values| {
            Ok(values.iter().map(catalog::command_info).collect())
        })
    }
    fn mcp_servers<'a>(&'a self, directory: &'a str) -> Pending<'a, Vec<domain::McpServerInfo>> {
        call(self.client.list_mcp_servers(directory), |values| {
            Ok(values.iter().map(catalog::mcp_server).collect())
        })
    }
    fn mcp_resources<'a>(&'a self, directory: &'a str) -> Pending<'a, domain::McpResourceCatalog> {
        call(self.client.mcp_resource_catalog(directory), |value| {
            Ok(catalog::mcp_resource_catalog(&value))
        })
    }
    fn add_mcp_server<'a>(
        &'a self,
        directory: &'a str,
        config: &'a domain::McpServerConfig,
    ) -> Pending<'a, ()> {
        let wire = match catalog::mcp_config(config) {
            Ok(wire) => wire,
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        unit(Box::pin(self.client.add_mcp_server(
            directory,
            &config.name,
            wire,
        )))
    }
    fn remove_mcp_server<'a>(&'a self, directory: &'a str, name: &'a str) -> Pending<'a, ()> {
        unit(Box::pin(self.client.remove_mcp_server(directory, name)))
    }
    fn connect_mcp_server<'a>(&'a self, directory: &'a str, name: &'a str) -> Pending<'a, ()> {
        Box::pin(async move {
            let servers = self
                .client
                .list_mcp_servers(directory)
                .await
                .map_err(backend_error)?;
            let servers: Vec<domain::McpServerInfo> =
                servers.iter().map(catalog::mcp_server).collect();
            catalog::ensure_no_authentication(&servers, name)?;
            self.client
                .connect_mcp_server(directory, name)
                .await
                .map_err(backend_error)
        })
    }
    fn disconnect_mcp_server<'a>(&'a self, directory: &'a str, name: &'a str) -> Pending<'a, ()> {
        unit(Box::pin(self.client.disconnect_mcp_server(directory, name)))
    }
    fn skills<'a>(&'a self, directory: &'a str) -> Pending<'a, Vec<domain::SkillSummary>> {
        call(self.client.list_skills(directory), |values| {
            Ok(values.iter().map(catalog::skill_summary).collect())
        })
    }
    fn skill_file<'a>(
        &'a self,
        directory: &'a str,
        skill: &'a str,
        path: &'a str,
        max_bytes: usize,
    ) -> Pending<'a, domain::FsFileContent> {
        call(
            self.client
                .read_skill_file(directory, skill, path, max_bytes),
            |file| Ok(fs_file_content(file)),
        )
    }
}

impl domain::InteractionBackend for OpenCodeConnection {
    fn permissions<'a>(
        &'a self,
        session: &'a SessionKey,
    ) -> Pending<'a, Vec<domain::PermissionRequest>> {
        call(self.client.list_permissions(session), |values| {
            Ok(values
                .iter()
                .map(interactions::permission_request)
                .collect())
        })
    }
    fn reply_permission<'a>(
        &'a self,
        target: &'a OperationTarget,
        request: &'a PermissionId,
        reply: domain::PermissionReply,
    ) -> Pending<'a, ()> {
        let Some(wire_reply) = interactions::wire_permission_reply(reply) else {
            return Box::pin(async move {
                Err(BackendError::new(
                    domain::ErrorKind::InvalidRequest,
                    "this harness does not offer plan approvals",
                ))
            });
        };
        unit(Box::pin(
            self.client.reply_permission(target, request, wire_reply),
        ))
    }
    fn forms<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, Vec<domain::FormInfo>> {
        call(self.client.list_forms(session), |values| {
            Ok(values.iter().map(interactions::form_info).collect())
        })
    }
    fn form<'a>(
        &'a self,
        session: &'a SessionKey,
        form: &'a FormId,
    ) -> Pending<'a, domain::FormInfo> {
        call(self.client.get_form(session, form), |value| {
            Ok(interactions::form_info(&value))
        })
    }
    fn reply_form<'a>(
        &'a self,
        target: &'a OperationTarget,
        form: &'a FormId,
        answer: &'a domain::FormAnswer,
    ) -> Pending<'a, ()> {
        unit(Box::pin(self.client.reply_form(
            target,
            form,
            interactions::wire_form_answer(answer),
        )))
    }
    fn cancel_form<'a>(
        &'a self,
        target: &'a OperationTarget,
        form: &'a FormId,
        message: Option<&'a str>,
    ) -> Pending<'a, ()> {
        unit(Box::pin(self.client.cancel_form(target, form, message)))
    }
    fn location_forms<'a>(&'a self, directory: &'a str) -> Pending<'a, Vec<domain::FormInfo>> {
        call(self.client.list_location_forms(directory), |values| {
            Ok(values.iter().map(interactions::form_info).collect())
        })
    }
    fn reply_location_form<'a>(
        &'a self,
        directory: &'a str,
        form: &'a FormId,
        answer: &'a domain::FormAnswer,
    ) -> Pending<'a, ()> {
        unit(Box::pin(self.client.reply_location_form(
            directory,
            form,
            interactions::wire_form_answer(answer),
        )))
    }
    fn cancel_location_form<'a>(&'a self, directory: &'a str, form: &'a FormId) -> Pending<'a, ()> {
        unit(Box::pin(self.client.cancel_location_form(directory, form)))
    }
}

impl domain::InboxBackend for OpenCodeConnection {
    fn list<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, Vec<domain::InboxUser>> {
        call(self.client.list_inbox(session), |values| {
            Ok(values.iter().map(session_values::inbox_user).collect())
        })
    }
    fn update_delivery<'a>(
        &'a self,
        target: &'a OperationTarget,
        input: &'a MessageId,
        delivery: domain::Delivery,
    ) -> Pending<'a, ()> {
        unit(Box::pin(self.client.update_inbox_delivery(
            target,
            input,
            session_values::wire_delivery(delivery),
        )))
    }
    fn cancel<'a>(&'a self, target: &'a OperationTarget, input: &'a MessageId) -> Pending<'a, ()> {
        unit(Box::pin(self.client.cancel_inbox(target, input)))
    }
    fn pending_compactions<'a>(
        &'a self,
        session: &'a SessionKey,
    ) -> Pending<'a, Vec<domain::InboxCompaction>> {
        call(self.client.pending_compactions(session), |values| {
            Ok(values
                .iter()
                .map(session_values::inbox_compaction)
                .collect())
        })
    }
    fn compact<'a>(&'a self, target: &'a OperationTarget) -> Pending<'a, domain::InboxCompaction> {
        call(self.client.compact(target), |item| {
            Ok(session_values::inbox_compaction(&item))
        })
    }
}

impl domain::JobBackend for OpenCodeConnection {
    fn list<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, Vec<domain::JobInfo>> {
        call(self.client.list_jobs(session), |jobs| {
            Ok(jobs
                .into_iter()
                .map(|job| domain::JobInfo {
                    id: job.id,
                    session_id: Some(job.session_id),
                    kind: job.kind,
                    status: job.status,
                    title: job.title,
                    command: job.command,
                    description: job.description,
                    shell_id: job.shell_id,
                    child_session_id: job.child_session_id,
                })
                .collect())
        })
    }
    fn list_all<'a>(&'a self) -> Pending<'a, Vec<domain::JobInfo>> {
        call(self.client.list_all_jobs(), |jobs| {
            Ok(jobs
                .into_iter()
                .map(|job| domain::JobInfo {
                    id: job.id,
                    session_id: Some(job.session_id),
                    kind: job.kind,
                    status: job.status,
                    title: job.title,
                    command: job.command,
                    description: job.description,
                    shell_id: job.shell_id,
                    child_session_id: job.child_session_id,
                })
                .collect())
        })
    }
    fn cancel<'a>(&'a self, job: &'a str) -> Pending<'a, ()> {
        unit(Box::pin(self.client.cancel_job(job)))
    }
    // OpenCode job ids are server-generated and globally unique, so
    // the qualified cancel delegates explicitly (OC-13#1) instead of
    // relying on a permissive trait default.
    fn cancel_at<'a>(&'a self, _target: &'a OperationTarget, job: &'a str) -> Pending<'a, ()> {
        self.cancel(job)
    }
    fn background_tools<'a>(&'a self, target: &'a OperationTarget) -> Pending<'a, ()> {
        unit(Box::pin(self.client.background_tools(target)))
    }
    fn run_shell<'a>(&'a self, target: &'a OperationTarget, command: &'a str) -> Pending<'a, ()> {
        unit(Box::pin(self.client.run_shell(target, command)))
    }
    fn shell_output<'a>(
        &'a self,
        session: &'a SessionKey,
        directory: Option<&'a str>,
        shell: &'a str,
        cursor: Option<u64>,
        limit: Option<u64>,
    ) -> Pending<'a, domain::ShellOutput> {
        call(
            self.client
                .shell_output(session, directory, shell, cursor, limit),
            |output| Ok(session_values::shell_output(output)),
        )
    }
    fn list_shells<'a>(&'a self, directory: &'a str) -> Pending<'a, Vec<domain::ShellRecord>> {
        call(self.client.list_shells(directory), |shells| {
            Ok(shells
                .into_iter()
                .map(session_values::shell_record)
                .collect())
        })
    }
    fn shell<'a>(&'a self, directory: &'a str, shell: &'a str) -> Pending<'a, domain::ShellRecord> {
        call(self.client.get_shell(shell, directory), |info| {
            Ok(session_values::shell_record(info))
        })
    }
    fn remove_shell<'a>(
        &'a self,
        session: &'a SessionKey,
        directory: Option<&'a str>,
        shell: &'a str,
    ) -> Pending<'a, ()> {
        unit(Box::pin(
            self.client.remove_shell(session, directory, shell),
        ))
    }
}

impl domain::RewindBackend for OpenCodeConnection {
    fn stage<'a>(
        &'a self,
        target: &'a OperationTarget,
        boundary: &'a MessageId,
    ) -> Pending<'a, domain::RevertState> {
        // The plain stage is the default options: restore files.
        call(self.client.revert_stage(target, boundary, true), |state| {
            Ok(session_values::revert_state_with_mode(
                &state,
                domain::RewindFiles::Restore,
            ))
        })
    }
    fn stage_with_options<'a>(
        &'a self,
        target: &'a OperationTarget,
        boundary: &'a MessageId,
        options: domain::RewindOptions,
    ) -> Pending<'a, domain::RevertState> {
        // Thread the files choice into the transport body. A
        // conversation-only stage goes out as `files: false`; it is
        // never silently expressed as a restore. `force` is a
        // commit-time option and is not consumed at stage time.
        let restore_files = options.files == domain::RewindFiles::Restore;
        let files_mode = options.files;
        call(
            self.client.revert_stage(target, boundary, restore_files),
            move |state| Ok(session_values::revert_state_with_mode(&state, files_mode)),
        )
    }
    fn commit<'a>(
        &'a self,
        target: &'a OperationTarget,
    ) -> Pending<'a, Option<identity::SessionId>> {
        call(Box::pin(self.client.revert_commit(target)), |()| Ok(None))
    }
    fn clear<'a>(&'a self, target: &'a OperationTarget) -> Pending<'a, ()> {
        unit(Box::pin(self.client.revert_clear(target)))
    }
}

impl domain::InspectionBackend for OpenCodeConnection {
    fn usage_limits<'a>(&'a self, directory: &'a str) -> Pending<'a, Option<domain::UsageReport>> {
        call(self.client.usage_limits(directory), |limits| {
            Ok(limits.map(|limits| session_values::usage_report(limits, directory)))
        })
    }
    fn goal_model(&self) -> domain::GoalModel {
        domain::GoalModel::Rounds
    }
    fn diff<'a>(
        &'a self,
        session: &'a SessionKey,
        from: Option<&'a MessageId>,
        to: Option<&'a MessageId>,
        context: Option<u32>,
    ) -> Pending<'a, Vec<domain::FileDiff>> {
        call(
            self.client.session_diff(session, from, to, context),
            |values| Ok(values.iter().map(session_values::file_diff).collect()),
        )
    }
    fn find_files<'a>(
        &'a self,
        directory: &'a str,
        query: &'a str,
        limit: u32,
    ) -> Pending<'a, Vec<domain::FsEntry>> {
        call(self.client.find_files(directory, query, limit), |entries| {
            Ok(entries.into_iter().map(fs_entry).collect())
        })
    }
    fn list_files<'a>(
        &'a self,
        directory: &'a str,
        path: &'a str,
    ) -> Pending<'a, Vec<domain::FsEntry>> {
        call(self.client.list_files(directory, path), |entries| {
            Ok(entries.into_iter().map(fs_entry).collect())
        })
    }
    fn read_file<'a>(
        &'a self,
        directory: &'a str,
        path: &'a str,
        max_bytes: usize,
    ) -> Pending<'a, domain::FsFileContent> {
        call(self.client.read_file(directory, path, max_bytes), |file| {
            Ok(fs_file_content(file))
        })
    }
    fn projects(&self) -> Pending<'_, Vec<domain::ProjectInfo>> {
        call(self.client.list_projects(), |projects| {
            projects.into_iter().map(project_info).collect()
        })
    }
    fn worktrees<'a>(&'a self, project: &'a ProjectId) -> Pending<'a, Vec<domain::Worktree>> {
        call(self.client.list_worktrees(project.as_str()), |worktrees| {
            Ok(worktrees.into_iter().map(neutral_worktree).collect())
        })
    }
    fn vcs_info<'a>(&'a self, directory: &'a str) -> Pending<'a, domain::VcsInfo> {
        call(self.client.vcs_info(directory), |info| {
            Ok(neutral_vcs_info(info))
        })
    }
    fn vcs_status<'a>(&'a self, directory: &'a str) -> Pending<'a, Vec<domain::VcsStatus>> {
        call(self.client.vcs_status(directory), |statuses| {
            Ok(statuses.into_iter().map(neutral_vcs_status).collect())
        })
    }
    fn vcs_base<'a>(&'a self, directory: &'a str) -> Pending<'a, Option<domain::VcsBase>> {
        call(self.client.vcs_base(directory), |base| {
            Ok(base.map(neutral_vcs_base))
        })
    }
    fn vcs_branches<'a>(
        &'a self,
        directory: &'a str,
        search: Option<&'a str>,
        limit: Option<u32>,
    ) -> Pending<'a, Vec<String>> {
        call(self.client.vcs_branches(directory, search, limit), Ok)
    }
    fn vcs_diff<'a>(
        &'a self,
        directory: &'a str,
        mode: domain::VcsMode,
        base: Option<&'a str>,
        context: Option<u32>,
        untracked: Option<domain::VcsUntracked>,
    ) -> Pending<'a, Vec<domain::FileDiff>> {
        call(
            self.client.vcs_diff(
                directory,
                wire_vcs_mode(mode),
                base,
                context,
                untracked.map(wire_vcs_untracked),
            ),
            |values| Ok(values.iter().map(session_values::file_diff).collect()),
        )
    }
    fn goal<'a>(
        &'a self,
        session: &'a SessionKey,
        directory: &'a str,
    ) -> Pending<'a, Option<domain::GoalState>> {
        call(self.client.get_goal(session, directory), |goal| {
            Ok(goal.as_ref().map(session_values::goal_state))
        })
    }

    fn permission_rules<'a>(
        &'a self,
        directory: &'a str,
    ) -> Pending<'a, domain::PermissionRuleset> {
        // The saved-rule route has no location parameter in the pin, so the
        // directory is resolved to its server-owned project first. An empty
        // saved list is a real ruleset, not a missing capability.
        Box::pin(async move {
            let location = self
                .client
                .location(directory)
                .await
                .map_err(backend_error)?;
            let saved = self
                .client
                .list_saved_permissions(Some(location.project.id.as_str()))
                .await
                .map_err(backend_error)?;
            Ok(session_values::permission_ruleset(saved))
        })
    }

    fn change_native_goal<'a>(
        &'a self,
        target: &'a OperationTarget,
        action: &'a domain::NativeGoalAction,
    ) -> Pending<'a, Option<domain::NativeGoal>> {
        Box::pin(goal_action::change(&self.client, target, action))
    }

    fn session_log<'a>(
        &'a self,
        session: &'a SessionKey,
        after: Option<u64>,
        mode: domain::SessionLogMode,
    ) -> Pending<'a, Box<dyn domain::SessionLogSource>> {
        Box::pin(async move {
            let mode = match mode {
                domain::SessionLogMode::Snapshot => SessionLogMode::Snapshot,
                domain::SessionLogMode::Follow => SessionLogMode::Follow,
            };
            let stream = self
                .client
                .session_log(session, after, mode)
                .await
                .map_err(backend_error)?;
            Ok(Box::new(LogSource { stream }) as Box<dyn domain::SessionLogSource>)
        })
    }

    fn session_stats<'a>(
        &'a self,
        query: &'a domain::StatsQuery,
    ) -> Pending<'a, domain::SessionStats> {
        Box::pin(async move {
            let wire = transport::StatsQuery {
                from_ms: query.from_ms,
                to_ms: query.to_ms,
                project: query.project.clone(),
                timezone: query.timezone.clone(),
                tools: query.tools.map(|tools| match tools {
                    domain::StatsToolDetail::None => protocol_v2::SessionStatsToolMode::None,
                    domain::StatsToolDetail::Summary => protocol_v2::SessionStatsToolMode::Summary,
                    domain::StatsToolDetail::Detail => protocol_v2::SessionStatsToolMode::Detail,
                }),
            };
            let info = self
                .client
                .session_stats(&wire)
                .await
                .map_err(backend_error)?;
            Ok(neutral_stats(info))
        })
    }
}

impl domain::ServiceBackend for OpenCodeConnection {
    fn reload_service(&self) -> Pending<'_, ()> {
        // The documented route rebuilds every loaded location and answers
        // once the replacements settle. A failure is passed on unchanged;
        // the caller never hears that a reload happened when it did not.
        unit(Box::pin(self.client.reload_location()))
    }

    fn restart_service(&self) -> Pending<'_, ()> {
        // The server is an external process. The pin documents no restart
        // route, and reconnecting would only redial the same process.
        Box::pin(async {
            Err(BackendError::unsupported(
                "service restart: OpenCode runs as an external server; restart it where it was started",
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::open_code_prompt_policy;
    use super::SeededSessions;
    use super::MAX_ATTACHMENT_BYTES;
    use super::SEED_SESSION_CAP;
    use harness_api::AttachmentKind;
    use harness_api::GoalModel;
    use harness_api::MentionDialect;
    use harness_api::RewindModel;

    #[test]
    fn opencode_reports_its_20_mb_limit_and_all_current_kinds() {
        let policy = open_code_prompt_policy();
        assert_eq!(MAX_ATTACHMENT_BYTES, 20 * 1024 * 1024);
        assert_eq!(policy.max_attachment_bytes, MAX_ATTACHMENT_BYTES);
        for kind in [
            AttachmentKind::Png,
            AttachmentKind::Jpeg,
            AttachmentKind::Gif,
            AttachmentKind::WebP,
            AttachmentKind::Bmp,
            AttachmentKind::Pdf,
            AttachmentKind::Text,
        ] {
            assert!(policy.admits(kind), "{kind:?}");
        }
        assert_eq!(policy.mention_dialect, MentionDialect::OpenCodeUri);
        assert_eq!(policy.rewind_model, RewindModel::StagedFiles);
        assert_eq!(policy.goal_model, GoalModel::Rounds);
    }

    #[test]
    fn a_later_tool_envelope_still_needs_a_seed() {
        use serde_json::json;

        use super::seed_target;
        use crate::server_events::ServerEventTranslator;

        // A stream that has learned no tool names. The first
        // envelope is an ordinary text delta: it yields the event
        // the loop returns at once in production.
        let translator = ServerEventTranslator::new();
        let first: protocol_v2::EventEnvelope = serde_json::from_value(json!({
            "id": "evt_1",
            "type": "session.text.delta",
            "data": {"sessionID": "ses_1", "assistantMessageID": "msg_1", "delta": "hi"}
        }))
        .expect("first envelope decodes");
        assert_eq!(
            seed_target(&first, &translator),
            None,
            "a non-tool envelope never needs a seed"
        );

        // The second envelope -- e.g. one read inside the
        // empty-translation loop after a first envelope translated
        // to nothing -- is a tool progress event for a target this
        // stream never heard named. It must still be recognised as
        // needing a seed, or its live children are lost.
        let second: protocol_v2::EventEnvelope = serde_json::from_value(json!({
            "id": "evt_2",
            "type": "session.tool.progress",
            "data": {"sessionID": "ses_1", "assistantMessageID": "msg_1", "id": "call_1", "metadata": {}}
        }))
        .expect("second envelope decodes");
        assert_eq!(
            seed_target(&second, &translator),
            Some(("ses_1".to_owned(), "msg_1".to_owned(), "call_1".to_owned())),
            "a later tool envelope for an unknown target needs a seed"
        );

        // Once the name is known, the same envelope needs no seed.
        let mut seeded = ServerEventTranslator::new();
        seeded.seed_tool_name("ses_1", "msg_1", "call_1", "execute");
        assert_eq!(seed_target(&second, &seeded), None);
    }

    #[test]
    fn seeded_sessions_are_bounded_and_removable_for_retry() {
        let mut seeded = SeededSessions::default();
        seeded.insert("ses_0");
        seeded.insert("ses_0");
        assert!(seeded.contains("ses_0"));
        for index in 1..=SEED_SESSION_CAP {
            seeded.insert(&format!("ses_{index}"));
        }
        assert_eq!(seeded.set.len(), SEED_SESSION_CAP);
        assert!(
            !seeded.contains("ses_0"),
            "the oldest seeded session is evicted past the cap"
        );
        assert!(seeded.contains(&format!("ses_{SEED_SESSION_CAP}")));

        // A failed refetch un-marks its session so a later event retries it.
        let newest = format!("ses_{SEED_SESSION_CAP}");
        seeded.remove(&newest);
        assert!(!seeded.contains(&newest));
        seeded.insert(&newest);
        assert!(seeded.contains(&newest));
    }

    #[test]
    fn the_session_query_carries_every_filter_and_defaults_newest_first() {
        use harness_api::PageOrder;
        use harness_api::SessionFilter;
        use identity::ProjectId;
        use identity::SessionId;

        let default = super::session_query(&SessionFilter::default()).expect("default maps");
        assert_eq!(default.order, Some(transport::SessionOrder::Descending));
        assert_eq!(default.parent, transport::ParentFilter::Any);
        assert_eq!(default.archived, None);
        assert_eq!(default.search, None);
        assert_eq!(default.directory, None);
        assert_eq!(default.project, None);

        let parent = SessionId::try_new("ses_parent").expect("session id");
        let filter = SessionFilter {
            limit: Some(7),
            order: Some(PageOrder::Ascending),
            parent: Some(parent.clone()),
            archived: Some(true),
            search: Some("needle".into()),
            directory: Some("/srv/work".into()),
            project: Some(ProjectId::try_new("prj_one").expect("project id")),
            cursor: Some("cursor-1".into()),
        };
        let query = super::session_query(&filter).expect("full filter maps");
        assert_eq!(query.limit, Some(7));
        assert_eq!(query.order, Some(transport::SessionOrder::Ascending));
        assert_eq!(query.parent, transport::ParentFilter::Of(parent));
        assert_eq!(query.archived, Some(true));
        assert_eq!(query.search.as_deref(), Some("needle"));
        assert_eq!(query.directory.expect("directory").as_str(), "/srv/work");
        assert_eq!(query.project.expect("project").as_str(), "prj_one");
        assert_eq!(query.cursor.as_deref(), Some("cursor-1"));
    }

    #[test]
    fn the_opencode_connection_is_coherent() {
        use identity::ConnectionEpoch;
        use identity::ServerId;
        use transport::ClientLimits;
        use transport::ServerEndpoint;
        use transport::TransportSecurity;

        let endpoint =
            ServerEndpoint::parse("http://127.0.0.1:9", TransportSecurity::AllowPlaintext)
                .expect("plain test endpoint");
        let connector = super::OpenCodeConnector::shared(endpoint, None, ClientLimits::default());
        let connection = connector
            .connect(ServerId::new(), ConnectionEpoch::new(1))
            .expect("connection");
        assert!(
            connection.supports_coherence_violations().is_empty(),
            "{:?}",
            connection.supports_coherence_violations()
        );
        // The saved-rule read exists; the policy is still not reported
        // rather than guessed from pending requests.
        assert!(!connection.supports(harness_api::Feature::PermissionPolicy));
        assert!(connection.supports(harness_api::Feature::PermissionRules));
    }
}
