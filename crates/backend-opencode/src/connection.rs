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
use identity::MessageId;
use identity::MessageKey;
use identity::OperationTarget;
use identity::PermissionId;
use identity::ServerId;
use identity::SessionKey;
use transport::ClientLimits;
use transport::Credential;
use transport::OpenCodeClient;
use transport::ServerEndpoint;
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
    BackendError {
        kind: match error.kind {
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
        },
        status: error.status,
        message: error.message,
        too_large,
        conflicts: Vec::new(),
    }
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

fn session_record(info: protocol_v2::SessionInfo) -> domain::SessionRecord {
    domain::SessionRecord {
        revert: info.revert.as_ref().map(session_values::revert_state),
        model: info.model.as_ref().map(catalog::model_ref),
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

struct Events {
    server: ServerId,
    client: OpenCodeClient,
    /// Sessions whose history tail was already refetched to seed tool
    /// names this stream never heard named.
    seeded: std::collections::HashSet<String>,
    stream: transport::EventStream,
    /// Stateful translator remembering tool names so only execute
    /// targets derive children live.
    translator: server_events::ServerEventTranslator,
    /// Server events translated from one envelope but not yet
    /// handed out: one envelope can carry more than one change.
    pending: std::collections::VecDeque<domain::ServerEvent>,
}

impl Events {
    /// Refetches one session tail (once per stream) and seeds the
    /// names of its still-running tools, so execute children derive
    /// live even when this stream attached or reconnected mid-turn,
    /// after the naming event. Best-effort: a failed refetch leaves
    /// the gate closed and the idle history re-read still reconciles.
    async fn seed_session(&mut self, session_id: &str) {
        if !self.seeded.insert(session_id.to_owned()) {
            return;
        }
        let Ok(session) = identity::SessionId::try_new(session_id) else {
            return;
        };
        let key = SessionKey::new(self.server, session);
        let Ok(page) = self
            .client
            .list_raw_messages(
                &key,
                &transport::MessageQuery {
                    limit: Some(50),
                    order: Some(transport::SessionOrder::Descending),
                    cursor: None,
                    kind: None,
                },
            )
            .await
        else {
            return;
        };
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
                if matches!(
                    tool.state,
                    domain::ToolState::Running { .. } | domain::ToolState::Streaming { .. }
                ) {
                    self.translator.seed_tool_name(
                        session_id,
                        message.native(),
                        &tool.id,
                        &tool.name,
                    );
                }
            }
        }
    }
}

impl domain::EventSource for Events {
    fn next(&mut self) -> domain::NextEvent<'_> {
        Box::pin(async move {
            if let Some(event) = self.pending.pop_front() {
                return Some(Ok(event));
            }
            let next = self.stream.next().await?;
            if let Ok(envelope) = &next {
                record::record_envelope(envelope);
                // Only a metadata-bearing tool event whose name this
                // stream never learned triggers the refetch; other
                // events flow straight through (a gated history read
                // must never stall the pump behind unrelated events).
                if matches!(
                    envelope.kind.as_str(),
                    "session.tool.progress" | "session.tool.success" | "session.tool.failed"
                ) {
                    let session_id = envelope
                        .data
                        .get("sessionID")
                        .and_then(serde_json::Value::as_str);
                    let message_id = envelope
                        .data
                        .get("assistantMessageID")
                        .and_then(serde_json::Value::as_str);
                    let tool_id = envelope.data.get("id").and_then(serde_json::Value::as_str);
                    if let (Some(session_id), Some(message_id), Some(tool_id)) =
                        (session_id, message_id, tool_id)
                    {
                        if !self
                            .translator
                            .knows_tool_name(session_id, message_id, tool_id)
                        {
                            let session_id = session_id.to_owned();
                            self.seed_session(&session_id).await;
                        }
                    }
                }
            }
            match next.map(|envelope| self.translator.server_event(self.server, &envelope)) {
                Ok(events) => {
                    self.pending.extend(events);
                    Some(Ok(self
                        .pending
                        .pop_front()
                        .expect("pending was just extended")))
                }
                Err(error) => Some(Err(backend_error(error))),
            }
        })
    }
}

impl domain::SessionBackend for OpenCodeConnection {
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
            Ok(Box::new(Events {
                server,
                client,
                seeded: std::collections::HashSet::new(),
                stream,
                translator: server_events::ServerEventTranslator::new(),
                pending: std::collections::VecDeque::new(),
            }) as Box<dyn domain::EventSource>)
        })
    }

    fn list_sessions<'a>(
        &'a self,
        filter: &'a domain::SessionFilter,
    ) -> Pending<'a, domain::SessionPage> {
        Box::pin(async move {
            let query = transport::SessionQuery {
                limit: filter.limit,
                order: Some(transport::SessionOrder::Descending),
                cursor: filter.cursor.clone(),
                parent: filter
                    .parent
                    .clone()
                    .map_or_else(Default::default, transport::ParentFilter::Of),
                ..transport::SessionQuery::default()
            };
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
        !matches!(
            feature,
            domain::Feature::HistoryRevert
                | domain::Feature::UsageLimits
                | domain::Feature::NativeReview
                // OpenCode reports no permission policy through this
                // contract; the default inspection method stays
                // unsupported rather than guessing one.
                | domain::Feature::PermissionPolicy
        )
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

    fn mark_viewed<'a>(&'a self, target: &'a OperationTarget, idle_ms: f64) -> Pending<'a, ()> {
        unit(Box::pin(self.client.mark_viewed(target, idle_ms)))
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
    fn cancel<'a>(&'a self, job: &'a str) -> Pending<'a, ()> {
        unit(Box::pin(self.client.cancel_job(job)))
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
            Ok(session_values::revert_state(&state))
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
        call(
            self.client.revert_stage(target, boundary, restore_files),
            |state| Ok(session_values::revert_state(&state)),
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
            Ok(entries
                .into_iter()
                .map(|entry| domain::FsEntry {
                    path: entry.path,
                    kind: entry.kind,
                })
                .collect())
        })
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

    fn change_native_goal<'a>(
        &'a self,
        target: &'a OperationTarget,
        action: &'a domain::NativeGoalAction,
    ) -> Pending<'a, Option<domain::NativeGoal>> {
        Box::pin(goal_action::change(&self.client, target, action))
    }
}

#[cfg(test)]
mod tests {
    use super::open_code_prompt_policy;
    use super::MAX_ATTACHMENT_BYTES;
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
}
