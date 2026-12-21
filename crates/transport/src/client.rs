use protocol_v2::RevertState;
use secrets::SecretString;
use std::collections::VecDeque;
use std::time::Duration;

use identity::ConnectionEpoch;
use identity::LocationKey;
use identity::MessageId;
use identity::MessageKey;
use identity::OperationTarget;
use identity::PermissionId;
use identity::ProjectId;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use protocol_v2::ActiveSessions;
use protocol_v2::AgentInfo;
use protocol_v2::AgentList;
use protocol_v2::ApiErrorKind;
use protocol_v2::AutomationSummary;
use protocol_v2::CommandInfo;
use protocol_v2::CommandList;
use protocol_v2::Delivery;
use protocol_v2::EventEnvelope;
use protocol_v2::FileDiff;
use protocol_v2::FormAnswer;
use protocol_v2::FormInfo;
use protocol_v2::GenerateResponse;
use protocol_v2::GeneratedText;
use protocol_v2::GoalGetResponse;
use protocol_v2::GoalState;
use protocol_v2::InboxCompaction;
use protocol_v2::InboxUser;
use protocol_v2::IntegrationSummary;
use protocol_v2::LocationEnvelope;
use protocol_v2::LocationPublicInfo;
use protocol_v2::LocationPublicRef;
use protocol_v2::McpAddRequest;
use protocol_v2::McpConfig;
use protocol_v2::McpResourceCatalog;
use protocol_v2::McpServerInfo;
use protocol_v2::Message;
use protocol_v2::MessagePage;
use protocol_v2::ModelInfo;
use protocol_v2::ModelList;
use protocol_v2::ModelRef;
use protocol_v2::Operation;
use protocol_v2::PermissionReply;
use protocol_v2::PermissionRequest;
use protocol_v2::ProjectInfo;
use protocol_v2::PromptAgentAttachment;
use protocol_v2::PromptFileAttachment;
use protocol_v2::ProviderInfo;
use protocol_v2::ReferenceInfo;
use protocol_v2::SavedPermission;
use protocol_v2::ServerInfo;
use protocol_v2::SessionActiveKind;
use protocol_v2::SessionImportRequest;
use protocol_v2::SessionInfo;
use protocol_v2::SessionLogItem;
use protocol_v2::SessionStatsInfo;
use protocol_v2::SessionStatsToolMode;
use protocol_v2::SessionTransferData;
use protocol_v2::SessionsPage;
use protocol_v2::ShellInfo;
use protocol_v2::ShellOutput;
use protocol_v2::SkillActivation;
use protocol_v2::SkillSummary;
use protocol_v2::UsageLimits;
use protocol_v2::VcsBase;
use protocol_v2::VcsFileStatus;
use protocol_v2::VcsInfo;
use protocol_v2::VcsMode;
use protocol_v2::VcsUntracked;
use protocol_v2::WireError;
use protocol_v2::WorktreeDirectory;
use protocol_v2::GOAL_RPC_ID;
use reqwest::Client;
use reqwest::Method;
use reqwest::RequestBuilder;
use reqwest::Response;
use reqwest::StatusCode;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::json;
use serde_json::Value;

use crate::auth::Credential;
use crate::endpoint::ServerEndpoint;
use crate::error::TransportError;
use crate::sse::SseEvent;
use crate::sse::SseParser;

/// Message rows before DTO decoding discards unknown fields.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct RawMessagePage {
    pub data: Vec<Value>,
    pub cursor: protocol_v2::session::Cursors,
}

/// Per-client network bounds.
#[derive(Clone, Copy, Debug)]
pub struct ClientLimits {
    /// TCP/TLS connection budget.
    pub connect_timeout: Duration,
    /// Budget for a single non-streaming request, including body read.
    pub request_timeout: Duration,
    /// Maximum accepted JSON response body.
    pub max_json_bytes: usize,
    /// Maximum buffered error body used for diagnostics.
    pub max_error_bytes: usize,
    /// Maximum unparsed SSE buffer.
    pub sse_buffer_bytes: usize,
    /// Maximum single SSE event payload.
    pub sse_event_bytes: usize,
    /// How long a live event stream may go without a chunk before it
    /// expires. Each chunk that arrives resets the budget, so a healthy
    /// long-lived subscription is not cut off. Expiry surfaces as a
    /// clean end-of-stream, so the caller's reconnect path takes over
    /// instead of the pump blocking forever on a wedged connection.
    ///
    /// No heartbeat cadence is documented for the pinned server in this
    /// repository, so the 90s default is a chosen bound: long enough to
    /// absorb a quiet server, short enough that a silent freeze is
    /// noticed and reconnected.
    pub stream_idle_timeout: Duration,
}

impl Default for ClientLimits {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(30),
            max_json_bytes: 8 * 1024 * 1024,
            max_error_bytes: 64 * 1024,
            sse_buffer_bytes: 1024 * 1024,
            sse_event_bytes: 512 * 1024,
            stream_idle_timeout: Duration::from_secs(90),
        }
    }
}

/// Rejects zero budgets up front. Every limit is a budget some path
/// enforces by failing, so a zero fails later and opaquely — every
/// request times out, every decode reports oversize, every stream
/// expires at once — with nothing naming the config as the cause.
fn validate_limits(limits: &ClientLimits) -> Result<(), TransportError> {
    let invalid = |field: &str| TransportError {
        kind: ApiErrorKind::InvalidRequest,
        status: None,
        wire_tag: Some("InvalidClientLimits".into()),
        message: format!("client limit {field} must be positive"),
        retry_after_ms: None,
    };
    if limits.connect_timeout.is_zero() {
        return Err(invalid("connect_timeout"));
    }
    if limits.request_timeout.is_zero() {
        return Err(invalid("request_timeout"));
    }
    if limits.max_json_bytes == 0 {
        return Err(invalid("max_json_bytes"));
    }
    if limits.max_error_bytes == 0 {
        return Err(invalid("max_error_bytes"));
    }
    if limits.sse_buffer_bytes == 0 {
        return Err(invalid("sse_buffer_bytes"));
    }
    if limits.sse_event_bytes == 0 {
        return Err(invalid("sse_event_bytes"));
    }
    if limits.stream_idle_timeout.is_zero() {
        return Err(invalid("stream_idle_timeout"));
    }
    Ok(())
}
/// Ordering for a session list request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionOrder {
    /// Newest first.
    Descending,
    /// Oldest first.
    Ascending,
}

impl SessionOrder {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Descending => "desc",
            Self::Ascending => "asc",
        }
    }
}

/// Parent filter for `session.list`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum ParentFilter {
    /// No parent filter.
    #[default]
    Any,
    /// Only root sessions (`parentID: null`).
    Roots,
    /// Children of one session.
    Of(SessionId),
}

/// How `experimental.session.log` reads a session's durable event log.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionLogMode {
    /// Read the stored log and end at its current tail.
    Snapshot,
    /// Keep the stream open for live items after the stored ones.
    Follow,
}

/// Filters for `GET /api/session`.
#[derive(Clone, Debug, Default)]
pub struct SessionQuery {
    /// Maximum page size.
    pub limit: Option<u32>,
    /// Page order.
    pub order: Option<SessionOrder>,
    /// Server location filter, in the server's path semantics.
    pub directory: Option<LocationKey>,
    /// Server project filter.
    pub project: Option<ProjectId>,
    /// Parent filter.
    pub parent: ParentFilter,
    /// Archived filter.
    pub archived: Option<bool>,
    /// Free-text search performed by the server.
    pub search: Option<String>,
    /// Opaque page cursor from a previous response.
    pub cursor: Option<String>,
}

impl SessionQuery {
    fn pairs(&self) -> Vec<(&'static str, String)> {
        let mut pairs = Vec::new();
        if let Some(limit) = self.limit {
            pairs.push(("limit", limit.to_string()));
        }
        if let Some(order) = self.order {
            pairs.push(("order", order.as_str().to_string()));
        }
        if let Some(directory) = &self.directory {
            pairs.push(("directory", directory.as_str().to_string()));
        }
        if let Some(project) = &self.project {
            pairs.push(("project", project.as_str().to_string()));
        }
        match &self.parent {
            ParentFilter::Any => {}
            ParentFilter::Roots => pairs.push(("parentID", "null".to_string())),
            ParentFilter::Of(session) => pairs.push(("parentID", session.as_str().to_string())),
        }
        if let Some(archived) = self.archived {
            pairs.push(("archived", archived.to_string()));
        }
        if let Some(search) = &self.search {
            pairs.push(("search", search.clone()));
        }
        if let Some(cursor) = &self.cursor {
            pairs.push(("cursor", cursor.clone()));
        }
        pairs
    }
}

/// Filters for `GET /api/session/{sessionID}/message`.
#[derive(Clone, Debug, Default)]
pub struct MessageQuery {
    /// Maximum page size.
    pub limit: Option<u32>,
    /// Page order.
    ///
    /// Only honoured on the first page. The server rejects `order` together
    /// with `cursor` because the cursor already carries the order and the
    /// direction it was issued with.
    pub order: Option<SessionOrder>,
    /// Opaque page cursor.
    pub cursor: Option<String>,
    /// Server message-type filter.
    pub kind: Option<String>,
}

impl MessageQuery {
    fn pairs(&self) -> Vec<(&'static str, String)> {
        let mut pairs = Vec::new();
        if let Some(limit) = self.limit {
            pairs.push(("limit", limit.to_string()));
        }
        // Sending both makes the server answer 400 InvalidCursorError. The
        // cursor already names the order it was encoded with.
        if let Some(order) = self.order.filter(|_| self.cursor.is_none()) {
            pairs.push(("order", order.as_str().to_string()));
        }
        if let Some(cursor) = &self.cursor {
            pairs.push(("cursor", cursor.clone()));
        }
        if let Some(kind) = &self.kind {
            pairs.push(("type", kind.clone()));
        }
        pairs
    }
}

/// Filters for `GET /api/experimental/session/stats`.
///
/// Every field is optional; `None` leaves the server default in place.
#[derive(Clone, Debug, Default)]
pub struct StatsQuery {
    /// Start of the range in Unix milliseconds, inclusive.
    pub from_ms: Option<f64>,
    /// End of the range in Unix milliseconds, exclusive.
    pub to_ms: Option<f64>,
    /// Restrict to one project.
    pub project: Option<ProjectId>,
    /// IANA time zone used to group activity by day.
    pub timezone: Option<String>,
    /// How much tool usage to report.
    pub tools: Option<SessionStatsToolMode>,
}

impl StatsQuery {
    fn pairs(&self) -> Result<Vec<(&'static str, String)>, TransportError> {
        let mut pairs = Vec::new();
        for (name, value) in [("from", self.from_ms), ("to", self.to_ms)] {
            if let Some(value) = value {
                if !value.is_finite() {
                    return Err(TransportError {
                        kind: ApiErrorKind::InvalidRequest,
                        status: None,
                        wire_tag: Some("NonFiniteStatsRange".into()),
                        message: format!("stats {name} must be a finite millisecond value"),
                        retry_after_ms: None,
                    });
                }
                pairs.push((name, value.to_string()));
            }
        }
        if let Some(project) = &self.project {
            pairs.push(("project", project.as_str().to_string()));
        }
        if let Some(timezone) = &self.timezone {
            pairs.push(("timezone", timezone.clone()));
        }
        if let Some(tools) = self.tools {
            pairs.push(("tools", tools.as_str().to_string()));
        }
        Ok(pairs)
    }
}

/// A prompt draft. Admission is explicit; a draft is not a sent message.
#[derive(Clone, Debug, Default)]
pub struct PromptDraft {
    /// Authored text.
    pub text: String,
    /// Delivery mode. `None` lets the server apply its documented default.
    pub delivery: Option<Delivery>,
    /// Attachment URIs supported by the server.
    pub files: Vec<PromptFileAttachment>,
    /// Explicit `@agent` mentions; these do not switch the session agent.
    pub agents: Vec<PromptAgentAttachment>,
    /// Whether to resume the agent loop.
    pub resume: Option<bool>,
}

/// One entry the server's file search returned.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub struct FsEntry {
    /// Path relative to the searched location, in the server's spelling.
    pub path: String,
    /// `file` or `directory`.
    #[serde(rename = "type")]
    pub kind: String,
}

/// A bounded, read-only byte preview returned by `fs.read`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileBytes {
    /// Captured bytes, never larger than the caller's budget.
    pub bytes: Vec<u8>,
    /// Content type reported by the server, when present.
    pub content_type: Option<String>,
    /// Number of captured bytes.
    pub size: usize,
}

/// One background job as the server lists it.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub struct JobInfo {
    /// Job identity.
    pub id: String,
    /// `shell`, `subagent` and others.
    pub kind: String,
    /// Owning session, reported on every wire job.
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    /// `running`, `completed`, `error` or `cancelled`.
    pub status: String,
    /// Display title.
    #[serde(default)]
    pub title: Option<String>,
    /// Shell command, for shell jobs.
    #[serde(default)]
    pub command: Option<String>,
    /// Subagent description.
    #[serde(default)]
    pub description: Option<String>,
    /// Server shell this job runs, for shell jobs.
    #[serde(default, rename = "shellID")]
    pub shell_id: Option<String>,
    /// Child session this job runs, for subagent jobs.
    #[serde(default, rename = "childSessionID")]
    pub child_session_id: Option<String>,
}

/// A new session to create at one explicit server location.
///
/// Creation is a mutation: callers name the location and, when they need a
/// non-default model, the exact server-advertised reference. The server never
/// guesses which project or model an unqualified request meant.
#[derive(Clone, Debug)]
pub struct NewSession {
    /// Server location to create the session in, in the server's own spelling.
    pub directory: LocationKey,
    /// Model to pin, or `None` to let the server use its default.
    pub model: Option<ModelRef>,
    /// Agent to start with, or `None` for the server's choice.
    pub agent: Option<String>,
    /// Display title. Presentation only; the server may replace it.
    pub title: Option<String>,
}

/// One OpenCode v2 server connection.
///
/// The client is immutable apart from its HTTP pool. Replacing a credential or
/// endpoint means constructing a new client with a new connection epoch, not
/// mutating this one in place.
#[derive(Clone, Debug)]
pub struct OpenCodeClient {
    server: ServerId,
    epoch: ConnectionEpoch,
    endpoint: ServerEndpoint,
    credential: Option<Credential>,
    http: Client,
    limits: ClientLimits,
}

impl OpenCodeClient {
    /// Builds a client for one server generation.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the limits fail validation, the HTTP client cannot be built,
    /// or on Android no TLS crypto provider can be installed.
    pub fn new(
        server: ServerId,
        epoch: ConnectionEpoch,
        endpoint: ServerEndpoint,
        credential: Option<Credential>,
        limits: ClientLimits,
    ) -> Result<Self, TransportError> {
        validate_limits(&limits)?;
        // Android uses rustls without a default provider so the pure-Rust ring
        // backend is selected. Windows uses Schannel and never reaches this.
        // A failed install means another provider won the race; that is only
        // fatal when no provider is installed at all, because TLS would then
        // fail later with an opaque error instead of naming the cause here.
        #[cfg(target_os = "android")]
        match crypto_provider_outcome(
            rustls::crypto::ring::default_provider()
                .install_default()
                .is_err(),
            rustls::crypto::CryptoProvider::get_default().is_some(),
        ) {
            CryptoProviderOutcome::Installed | CryptoProviderOutcome::AlreadyPresent => {}
            CryptoProviderOutcome::Missing => {
                return Err(TransportError::transport(
                    "rustls crypto provider could not be installed",
                ));
            }
        }
        // Redirects are never followed: a redirect could carry the Basic
        // credential or a pairing code to another origin, and an OpenCode API
        // response is never legitimately one.
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(limits.connect_timeout)
            .user_agent(concat!("sandcat/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|error| TransportError::from_reqwest(&error))?;
        Ok(Self {
            server,
            epoch,
            endpoint,
            credential,
            http,
            limits,
        })
    }

    /// The owning server.
    #[must_use]
    pub const fn server(&self) -> ServerId {
        self.server
    }

    /// The connection generation captured by this client.
    #[must_use]
    pub const fn epoch(&self) -> ConnectionEpoch {
        self.epoch
    }

    /// The immutable base endpoint.
    #[must_use]
    pub const fn endpoint(&self) -> &ServerEndpoint {
        &self.endpoint
    }

    /// Probes `GET /api/info`.
    ///
    /// A `404` is classified as incompatible because it means this process is
    /// not a v2 service with the health route, not that it is an old version.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn info(&self) -> Result<ServerInfo, TransportError> {
        let request = self.request("server.info", &[], &[])?;
        self.send_json(request).await.map_err(|error| {
            if error.status == Some(StatusCode::NOT_FOUND.as_u16()) {
                TransportError {
                    kind: ApiErrorKind::Incompatible,
                    ..error
                }
            } else {
                error
            }
        })
    }

    /// Redeems a one-use pairing code (`GET /auth/connect/{code}` with
    /// `Accept: application/json`) for a session token.
    ///
    /// The token is the Basic password for later requests; verify it with
    /// [`Self::info`] on a client that carries it before persisting anything.
    /// An expired or already used code is `Unauthorized`. A redirect, which
    /// is what a browser-style response would be, is refused.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the server returns an empty pairing token, or the request
    /// cannot be built, the transport fails or times out, the server returns a non-success status,
    /// the response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn redeem_pairing_code(
        &self,
        code: &SecretString,
    ) -> Result<SecretString, TransportError> {
        #[derive(serde::Deserialize)]
        struct PairingSession {
            token: String,
        }
        let request = self
            .request("server.connect", &[("code", code.expose())], &[])?
            .header(reqwest::header::ACCEPT, "application/json");
        let session: PairingSession = self.send_json(request).await?;
        if session.token.is_empty() {
            return Err(TransportError::decode(
                "the server returned an empty pairing token",
            ));
        }
        Ok(SecretString::new(session.token))
    }

    /// Lists the chat model catalog available at one location.
    ///
    /// The catalog supplies the human-readable model name; it is not identity.
    /// A missing or failed catalog never blocks a session.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn list_models(&self, directory: &str) -> Result<Vec<ModelInfo>, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("model.list", &[], &query)?;
        let envelope: ModelList = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Lists the MCP servers configured for one location.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn list_mcp_servers(
        &self,
        directory: &str,
    ) -> Result<Vec<McpServerInfo>, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("mcp.list", &[], &query)?;
        let envelope: DataEnvelope<Vec<McpServerInfo>> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Installs or replaces one MCP server at a location.
    ///
    /// The route connects the server immediately. There is no separate update
    /// operation: a server with an existing name replaces the old entry.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn add_mcp_server(
        &self,
        directory: &str,
        name: &str,
        config: McpConfig,
    ) -> Result<(), TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("experimental.mcp.add", &[("server", name)], &query)?;
        self.send_empty(request.json(&McpAddRequest { config }))
            .await
    }

    /// Removes one MCP server from a location's runtime set.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn remove_mcp_server(
        &self,
        directory: &str,
        name: &str,
    ) -> Result<(), TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("experimental.mcp.remove", &[("server", name)], &query)?;
        self.send_empty(request).await
    }

    /// Connects one MCP server at runtime, overriding a disabled configuration
    /// until restart.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn connect_mcp_server(
        &self,
        directory: &str,
        name: &str,
    ) -> Result<(), TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("experimental.mcp.connect", &[("server", name)], &query)?;
        self.send_empty(request).await
    }

    /// Disconnects one MCP server at runtime, removing its tools until it is
    /// reconnected.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn disconnect_mcp_server(
        &self,
        directory: &str,
        name: &str,
    ) -> Result<(), TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("experimental.mcp.disconnect", &[("server", name)], &query)?;
        self.send_empty(request).await
    }

    /// Reads one provider's display-safe availability at a location.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn provider(
        &self,
        provider_id: &str,
        directory: &str,
    ) -> Result<ProviderInfo, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("provider.get", &[("providerID", provider_id)], &query)?;
        let envelope: LocationEnvelope<ProviderInfo> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Lists integration identities at a location without connection details.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn list_integrations(
        &self,
        directory: &str,
    ) -> Result<Vec<IntegrationSummary>, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("integration.list", &[], &query)?;
        let envelope: LocationEnvelope<Vec<IntegrationSummary>> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Reads one integration identity without connection or credential data.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn integration(
        &self,
        integration_id: &str,
        directory: &str,
    ) -> Result<IntegrationSummary, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request(
            "integration.get",
            &[("integrationID", integration_id)],
            &query,
        )?;
        let envelope: LocationEnvelope<IntegrationSummary> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Reads OpenCode Go and Console limits. `None` is a genuine null.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn usage_limits(
        &self,
        directory: &str,
    ) -> Result<Option<UsageLimits>, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("experimental.usage.limits", &[], &query)?;
        let envelope: LocationEnvelope<Option<UsageLimits>> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Reads MCP resource metadata. Templates are distinct from resources.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn mcp_resource_catalog(
        &self,
        directory: &str,
    ) -> Result<McpResourceCatalog, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("mcp.resource.catalog", &[], &query)?;
        let envelope: LocationEnvelope<McpResourceCatalog> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Lists the server's skill identities without reading any skill file.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn list_skills(&self, directory: &str) -> Result<Vec<SkillSummary>, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("skill.list", &[], &query)?;
        let envelope: LocationEnvelope<Vec<SkillSummary>> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Reads one file of a skill as bounded bytes.
    ///
    /// `path` is relative to the skill root in the server's spelling and is
    /// sent as explicit URL segments. `SKILL.md` returns the body without
    /// frontmatter. An oversize file is rejected before it is buffered.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the remote path is not valid, the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, or the
    /// file exceeds the size limit.
    pub async fn read_skill_file(
        &self,
        directory: &str,
        skill: &str,
        path: &str,
        max_bytes: usize,
    ) -> Result<FileBytes, TransportError> {
        if !is_valid_remote_path(path) {
            return Err(TransportError {
                kind: ApiErrorKind::InvalidRequest,
                status: None,
                wire_tag: Some("InvalidRemotePath".into()),
                message: "the skill file path is not a relative path".into(),
                retry_after_ms: None,
            });
        }
        let normalized = path.replace('\\', "/");
        let request = self.request(
            "experimental.skill.file",
            &[("skillID", skill), ("path", &normalized)],
            &[("location[directory]", directory.to_owned())],
        )?;
        self.send_bytes(request, max_bytes).await
    }

    /// Activates one skill in a session.
    ///
    /// The server appends a skill message and, when `resume` is set, resumes
    /// execution. This is a mutation: a lost acknowledgement is never
    /// retried blindly.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, the request cannot be built, the transport fails or times out,
    /// the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn activate_skill(
        &self,
        target: &OperationTarget,
        skill: &str,
        resume: Option<bool>,
    ) -> Result<(), TransportError> {
        self.ensure_target(target)?;
        let request = self.request(
            "experimental.session.skill",
            &[("sessionID", target.session().session().as_str())],
            &[],
        )?;
        self.send_empty(request.json(&SkillActivation {
            id: skill.to_owned(),
            resume,
        }))
        .await
    }

    /// Reads one agent's display-safe identity at a location.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn agent(
        &self,
        agent_id: &str,
        directory: &str,
    ) -> Result<AgentInfo, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("agent.get", &[("agentID", agent_id)], &query)?;
        let envelope: LocationEnvelope<AgentInfo> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Lists pending permission requests owned by a location.
    ///
    /// This is discovery only; it never grants a permission or invents one.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn list_location_permissions(
        &self,
        directory: &str,
    ) -> Result<Vec<PermissionRequest>, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("permission.request.list", &[], &query)?;
        let envelope: LocationEnvelope<Vec<PermissionRequest>> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Lists saved permission rules, optionally for one project.
    ///
    /// The route carries no location parameter, so a caller that has a
    /// directory resolves its project first and passes that identity here.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn list_saved_permissions(
        &self,
        project: Option<&str>,
    ) -> Result<Vec<SavedPermission>, TransportError> {
        let query: Vec<(&str, String)> = match project {
            Some(project) => vec![("projectID", project.to_owned())],
            None => Vec::new(),
        };
        let request = self.request("permission.saved.list", &[], &query)?;
        let envelope: ItemsEnvelope<SavedPermission> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Lists authoritative projects, including those without sessions.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn list_projects(&self) -> Result<Vec<ProjectInfo>, TransportError> {
        let request = self.request("project.list", &[], &[])?;
        let projects: Vec<ProjectInfo> = self.send_json(request).await?;
        Ok(projects)
    }

    /// Validates one directory and returns its server-owned project identity.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn location(&self, directory: &str) -> Result<LocationPublicInfo, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("location.get", &[], &query)?;
        self.send_json(request).await
    }

    /// Asks the server to shut down and rebuild every loaded location.
    ///
    /// The server re-reads its configuration in place; this is not a
    /// reconnect and the connection stays valid. Pending permissions and
    /// forms are cancelled, and running sessions continue at their next
    /// step boundary. The call succeeds only once the replacements settle.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the
    /// transport fails or times out, or the server returns a non-success
    /// status.
    pub async fn reload_location(&self) -> Result<(), TransportError> {
        let request = self.request("location.reload", &[], &[])?;
        self.send_empty(request).await
    }

    /// Moves a captured session to an explicitly validated directory.
    ///
    /// The delivery boundary is sent only when the caller selected one. This
    /// is a server mutation; a lost acknowledgement is never retried locally.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, or the request cannot be built, the transport fails or times out,
    /// the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn move_session(
        &self,
        target: &OperationTarget,
        directory: &str,
        delivery: Option<Delivery>,
    ) -> Result<(), TransportError> {
        self.ensure_target(target)?;
        let mut body = serde_json::Map::new();
        body.insert("directory".into(), Value::String(directory.to_owned()));
        if let Some(delivery) = delivery {
            body.insert("delivery".into(), json!(delivery));
        }
        let request = self.request(
            "session.move",
            &[("sessionID", target.session().session().as_str())],
            &[],
        )?;
        self.send_empty(request.json(&Value::Object(body))).await
    }

    /// Lists the saved worktree inventory for one project.
    ///
    /// The route answers a bare array, not a `data` envelope.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn list_worktrees(
        &self,
        project_id: &str,
    ) -> Result<Vec<WorktreeDirectory>, TransportError> {
        let query = [("projectID", project_id.to_owned())];
        let request = self.request("worktree.list", &[], &query)?;
        self.send_json(request).await
    }

    /// Reads repository provider and branch state at one location.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn vcs_info(&self, directory: &str) -> Result<VcsInfo, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("vcs.get", &[], &query)?;
        let envelope: LocationEnvelope<VcsInfo> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Reads working-tree file status at one location.
    ///
    /// An empty list is a clean repository, not a missing route.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn vcs_status(&self, directory: &str) -> Result<Vec<VcsFileStatus>, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("vcs.status", &[], &query)?;
        let envelope: LocationEnvelope<Vec<VcsFileStatus>> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Reads the comparison base the server chose, when it reports one.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn vcs_base(&self, directory: &str) -> Result<Option<VcsBase>, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("vcs.base", &[], &query)?;
        let envelope: LocationEnvelope<Option<VcsBase>> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Lists branch names at one location, optionally filtered and bounded.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn vcs_branches(
        &self,
        directory: &str,
        search: Option<&str>,
        limit: Option<u32>,
    ) -> Result<Vec<String>, TransportError> {
        let mut query = vec![("location[directory]", directory.to_owned())];
        if let Some(search) = search {
            query.push(("search", search.to_owned()));
        }
        if let Some(limit) = limit {
            query.push(("limit", limit.to_string()));
        }
        let request = self.request("vcs.branch.list", &[], &query)?;
        let envelope: LocationEnvelope<Vec<String>> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Reads a repository diff at one location.
    ///
    /// `mode` is required by the wire contract.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn vcs_diff(
        &self,
        directory: &str,
        mode: VcsMode,
        base: Option<&str>,
        context: Option<u32>,
        untracked: Option<VcsUntracked>,
    ) -> Result<Vec<FileDiff>, TransportError> {
        let mut query = vec![
            ("location[directory]", directory.to_owned()),
            ("mode", mode.as_str().to_owned()),
        ];
        if let Some(base) = base {
            query.push(("base", base.to_owned()));
        }
        if let Some(context) = context {
            query.push(("context", context.to_string()));
        }
        if let Some(untracked) = untracked {
            query.push(("untracked", untracked.as_str().to_owned()));
        }
        let request = self.request("vcs.diff", &[], &query)?;
        let envelope: LocationEnvelope<Vec<FileDiff>> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Reads the snapshot of sessions running in this server process.
    ///
    /// An ID missing from the result is idle at this snapshot, not proof that
    /// a later event or permission was removed. Unknown states are not treated
    /// as running.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn active_sessions(&self) -> Result<Vec<SessionId>, TransportError> {
        let request = self.request("session.active", &[], &[])?;
        let snapshot: ActiveSessions = self.send_json(request).await?;
        running_sessions(&snapshot)
    }

    /// Reads the active context messages since compaction for one session.
    ///
    /// This is not the canonical transcript and must never replace it.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, the
    /// response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn session_context(&self, key: &SessionKey) -> Result<Vec<Message>, TransportError> {
        self.ensure_session(key)?;
        let request = self.request(
            "session.context",
            &[("sessionID", key.session().as_str())],
            &[],
        )?;
        let envelope: DataEnvelope<Vec<Message>> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Lists shells currently running at one location.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn list_shells(&self, directory: &str) -> Result<Vec<ShellInfo>, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("shell.list", &[], &query)?;
        let envelope: LocationEnvelope<Vec<ShellInfo>> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Reads the final status and exit information for one shell.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn get_shell(
        &self,
        shell_id: &str,
        directory: &str,
    ) -> Result<ShellInfo, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("shell.get", &[("id", shell_id)], &query)?;
        let envelope: LocationEnvelope<ShellInfo> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Requests cancellation of one known background job.
    ///
    /// This is a transition request, not shell removal or session interrupt. A
    /// finished job may legitimately no-op. A lost acknowledgement is never
    /// retried automatically.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn cancel_job(&self, job_id: &str) -> Result<(), TransportError> {
        let request = self.request("experimental.job.cancel", &[("id", job_id)], &[])?;
        self.send_empty(request).await
    }

    /// Lists the server-reported diff for one turn or turn range.
    ///
    /// `from` selects the user message whose turn starts the range. `None`
    /// asks for the newest turn. `to` extends the range to a later turn.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, the
    /// response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn session_diff(
        &self,
        key: &SessionKey,
        from: Option<&MessageId>,
        to: Option<&MessageId>,
        context: Option<u32>,
    ) -> Result<Vec<FileDiff>, TransportError> {
        self.ensure_session(key)?;
        let mut query = Vec::new();
        if let Some(from) = from {
            query.push(("from", from.as_str().to_owned()));
        }
        if let Some(to) = to {
            query.push(("to", to.as_str().to_owned()));
        }
        if let Some(context) = context {
            query.push(("context", context.to_string()));
        }
        let request = self.request(
            "session.diff",
            &[("sessionID", key.session().as_str())],
            &query,
        )?;
        let envelope: ItemsEnvelope<FileDiff> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Pages retained server output for one shell.
    ///
    /// `cursor` is an absolute byte offset. The returned `cursor` is the offset
    /// after the last byte in `output`, so the caller can consume incrementally
    /// without refetching the whole buffer. UTF-8 boundaries are the server's
    /// responsibility; Sandcat treats the cursor as a byte count.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, the
    /// response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn shell_output(
        &self,
        key: &SessionKey,
        directory: Option<&str>,
        shell_id: &str,
        cursor: Option<u64>,
        limit: Option<u64>,
    ) -> Result<ShellOutput, TransportError> {
        self.ensure_session(key)?;
        let mut query = Vec::new();
        if let Some(directory) = directory.filter(|value| !value.is_empty()) {
            query.push(("location[directory]", directory.to_owned()));
        }
        if let Some(cursor) = cursor {
            query.push(("cursor", cursor.to_string()));
        }
        if let Some(limit) = limit {
            query.push(("limit", limit.to_string()));
        }
        let request = self.request("shell.output", &[("id", shell_id)], &query)?;
        let envelope: DataEnvelope<ShellOutput> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Removes one background shell. OpenCode kills a still-running command
    /// (it reports one `shell.exited` with status `killed`, then
    /// `shell.deleted`); an unknown id is not an error.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, or reading
    /// the acknowledgement fails.
    pub async fn remove_shell(
        &self,
        key: &SessionKey,
        directory: Option<&str>,
        shell_id: &str,
    ) -> Result<(), TransportError> {
        self.ensure_session(key)?;
        let mut query = Vec::new();
        if let Some(directory) = directory.filter(|value| !value.is_empty()) {
            query.push(("location[directory]", directory.to_owned()));
        }
        let request = self.request("shell.remove", &[("id", shell_id)], &query)?;
        self.send_empty(request).await
    }

    /// The model a session without an explicit choice would use here.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn default_model(
        &self,
        directory: &str,
    ) -> Result<Option<ModelInfo>, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("model.default", &[], &query)?;
        let envelope: DataEnvelope<Option<ModelInfo>> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Fuzzy file and folder search under a location, on the server.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn find_files(
        &self,
        directory: &str,
        query: &str,
        limit: u32,
    ) -> Result<Vec<FsEntry>, TransportError> {
        let request = self.request(
            "fs.find",
            &[],
            &[
                ("location[directory]", directory.to_owned()),
                ("query", query.to_owned()),
                ("limit", limit.to_string()),
            ],
        )?;
        let envelope: DataEnvelope<Vec<FsEntry>> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Lists one explicitly requested remote directory.
    ///
    /// This never silently switches the session location or crawls outside the
    /// requested path.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn list_files(
        &self,
        directory: &str,
        path: &str,
    ) -> Result<Vec<FsEntry>, TransportError> {
        let query = [
            ("location[directory]", directory.to_owned()),
            ("path", path.to_owned()),
        ];
        let request = self.request("fs.list", &[], &query)?;
        let envelope: LocationEnvelope<Vec<FsEntry>> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Reads a bounded byte preview of one remote file.
    ///
    /// The path is sent as explicit URL segments in the server's spelling; it
    /// is never used to construct a client filesystem destination. An oversize
    /// body is rejected before it is buffered.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the remote path is not valid, the remote file URL cannot be
    /// built, the transport fails or times out, the server returns a non-success status, or the
    /// file exceeds the size limit.
    pub async fn read_file(
        &self,
        directory: &str,
        remote_path: &str,
        max_bytes: usize,
    ) -> Result<FileBytes, TransportError> {
        if !is_valid_remote_path(remote_path) {
            return Err(TransportError {
                kind: ApiErrorKind::InvalidRequest,
                status: None,
                wire_tag: Some("InvalidRemotePath".into()),
                message: "the remote path is not a relative path".into(),
                retry_after_ms: None,
            });
        }
        // The declared operation owns the URL shape, including the
        // catch-all path. Backslashes are separators in the server's
        // spelling, so normalize them before the catch-all splits on '/'.
        let normalized = remote_path.replace('\\', "/");
        let request = self.request(
            "fs.read",
            &[("path", &normalized)],
            &[("location[directory]", directory.to_owned())],
        )?;
        self.send_bytes(request, max_bytes).await
    }

    /// Lists read-only file references for composer suggestions.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn list_references(
        &self,
        directory: &str,
    ) -> Result<Vec<ReferenceInfo>, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("reference.list", &[], &query)?;
        let envelope: LocationEnvelope<Vec<ReferenceInfo>> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Lists display-safe automation metadata for one directory.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn list_automations(
        &self,
        directory: &str,
    ) -> Result<Vec<AutomationSummary>, TransportError> {
        let query = [("directory", directory.to_owned())];
        let request = self.request("experimental.automation.list", &[], &query)?;
        let envelope: DataEnvelope<Vec<AutomationSummary>> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Reads one automation's display-safe metadata.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn automation(
        &self,
        automation_id: &str,
    ) -> Result<AutomationSummary, TransportError> {
        let request = self.request(
            "experimental.automation.get",
            &[("automationID", automation_id)],
            &[],
        )?;
        let envelope: DataEnvelope<AutomationSummary> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Requests a pause transition and returns the authoritative new state.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn pause_automation(
        &self,
        automation_id: &str,
    ) -> Result<AutomationSummary, TransportError> {
        let request = self.request(
            "experimental.automation.pause",
            &[("automationID", automation_id)],
            &[],
        )?;
        let envelope: DataEnvelope<AutomationSummary> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Requests a resume transition and returns the authoritative new state.
    ///
    /// A missed one-time schedule may execute on resume; the caller must
    /// confirm that effect before invoking this method.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn resume_automation(
        &self,
        automation_id: &str,
    ) -> Result<AutomationSummary, TransportError> {
        let request = self.request(
            "experimental.automation.resume",
            &[("automationID", automation_id)],
            &[],
        )?;
        let envelope: DataEnvelope<AutomationSummary> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Deletes one explicitly selected automation.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn delete_automation(&self, automation_id: &str) -> Result<(), TransportError> {
        let request = self.request(
            "experimental.automation.delete",
            &[("automationID", automation_id)],
            &[],
        )?;
        self.send_empty(request).await
    }

    /// Lists the agent catalog available at one location.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn list_agents(&self, directory: &str) -> Result<Vec<AgentInfo>, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("agent.list", &[], &query)?;
        let envelope: AgentList = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Lists named OpenCode commands available at one location.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn list_commands(&self, directory: &str) -> Result<Vec<CommandInfo>, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("command.list", &[], &query)?;
        let envelope: CommandList = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Reads a session's native goal through the plugin's read-only RPC.
    ///
    /// `Ok(None)` is the server saying there is no goal. A missing plugin or a
    /// failed read is an error, never an absence.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, the
    /// response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn get_goal(
        &self,
        key: &SessionKey,
        directory: &str,
    ) -> Result<Option<GoalState>, TransportError> {
        self.ensure_session(key)?;
        let request = self.request(
            "rpc.call",
            &[("rpcID", GOAL_RPC_ID), ("method", "get")],
            &[("location[directory]", directory.to_owned())],
        )?;
        let response: GoalGetResponse = self
            .send_json(request.json(&json!({"input": {"sessionID": key.session().as_str()}})))
            .await?;
        Ok(response.output)
    }

    /// Moves blocking foreground tools into background observation.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, or the request cannot be built, the transport fails or times out,
    /// the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn background_tools(&self, target: &OperationTarget) -> Result<(), TransportError> {
        self.ensure_target(target)?;
        let request = self.request(
            "session.background",
            &[("sessionID", target.session().session().as_str())],
            &[],
        )?;
        self.send_empty(request).await
    }

    /// Executes one named command. The request proves acceptance, not that the
    /// resulting prompt has finished.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, or the request cannot be built, the transport fails or times out,
    /// the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn run_command(
        &self,
        target: &OperationTarget,
        name: &str,
        text: &str,
        files: &[PromptFileAttachment],
        agents: &[PromptAgentAttachment],
        delivery: Option<Delivery>,
    ) -> Result<(), TransportError> {
        self.ensure_target(target)?;
        let mut body = serde_json::Map::new();
        body.insert("name".into(), json!(name));
        body.insert("text".into(), json!(text));
        if !files.is_empty() {
            body.insert("files".into(), json!(files));
        }
        if !agents.is_empty() {
            body.insert("agents".into(), json!(agents));
        }
        if let Some(delivery) = delivery {
            body.insert("delivery".into(), json!(delivery));
        }
        let request = self.request(
            "session.command",
            &[("sessionID", target.session().session().as_str())],
            &[],
        )?;
        self.send_empty(request.json(&Value::Object(body))).await
    }

    /// Lists sessions visible to this server.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn list_sessions(
        &self,
        query: &SessionQuery,
    ) -> Result<SessionsPage, TransportError> {
        let pairs = query.pairs();
        let request = self.request("session.list", &[], &pairs)?;
        self.send_json(request).await
    }

    /// Creates a session at an explicit location.
    ///
    /// The response is the authoritative summary, including the server's
    /// project and model choice. Creation is never retried here: a transport
    /// failure leaves the outcome unknown and the caller lists sessions to
    /// reconcile, exactly like prompt admission.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn create_session(&self, new: &NewSession) -> Result<SessionInfo, TransportError> {
        let body = new_session_body(new);
        let request = self.request("session.create", &[], &[])?;
        let envelope: DataEnvelope<SessionInfo> = self.send_json(request.json(&body)).await?;
        Ok(envelope.data)
    }

    /// Reads one authoritative session summary.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, the
    /// response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn get_session(&self, key: &SessionKey) -> Result<SessionInfo, TransportError> {
        self.ensure_session(key)?;
        let request = self.request("session.get", &[("sessionID", key.session().as_str())], &[])?;
        let envelope: DataEnvelope<SessionInfo> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Updates mutable session properties and returns the authoritative summary.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, neither a title nor an archived flag is given, or the request
    /// cannot be built, the transport fails or times out, the server returns a non-success status,
    /// or reading the acknowledgement fails.
    pub async fn update_session(
        &self,
        target: &OperationTarget,
        title: Option<&str>,
        archived: Option<bool>,
    ) -> Result<(), TransportError> {
        self.ensure_target(target)?;
        if title.is_none() && archived.is_none() {
            return Err(TransportError {
                kind: ApiErrorKind::InvalidRequest,
                status: None,
                wire_tag: Some("EmptyUpdate".into()),
                message: "session update has no fields".into(),
                retry_after_ms: None,
            });
        }
        let mut body = serde_json::Map::new();
        if let Some(title) = title {
            body.insert("title".into(), json!(title));
        }
        if let Some(archived) = archived {
            body.insert("archived".into(), json!(archived));
        }
        let request = self.request(
            "session.update",
            &[("sessionID", target.session().session().as_str())],
            &[],
        )?;
        // OpenCode v2.3 acknowledges an update with an empty body; older
        // fixtures returned the updated session. The caller refreshes the
        // catalog either way, so only the status is contractual.
        self.send_empty(request.json(&Value::Object(body))).await
    }

    /// Deletes one session and its descendants, as the server defines.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, or the request cannot be built, the transport fails or times out,
    /// the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn delete_session(&self, target: &OperationTarget) -> Result<(), TransportError> {
        self.ensure_target(target)?;
        let request = self.request(
            "session.remove",
            &[("sessionID", target.session().session().as_str())],
            &[],
        )?;
        self.send_empty(request).await
    }

    /// Forks one session before a message, or copies its full history.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, the
    /// response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn fork_session(
        &self,
        key: &SessionKey,
        before: Option<&MessageId>,
    ) -> Result<SessionInfo, TransportError> {
        self.ensure_session(key)?;
        let request = self.request(
            "session.fork",
            &[("sessionID", key.session().as_str())],
            &[],
        )?;
        let envelope: DataEnvelope<SessionInfo> = self
            .send_json(request.json(&json!({ "before": before })))
            .await?;
        Ok(envelope.data)
    }

    /// Marks the idle transition observed by this viewer as viewed.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, the idle value is not finite, or the request cannot be built, the
    /// transport fails or times out, the server returns a non-success status, or reading the
    /// acknowledgement fails.
    pub async fn mark_viewed(
        &self,
        target: &OperationTarget,
        idle: f64,
    ) -> Result<(), TransportError> {
        self.ensure_target(target)?;
        // serde_json serializes non-finite floats as null, which the
        // pinned schema rejects as a server 400. Fail locally instead,
        // mirroring the empty-prompt guards in `generate`/`send_prompt`.
        if !idle.is_finite() {
            return Err(TransportError {
                kind: ApiErrorKind::InvalidRequest,
                status: None,
                wire_tag: Some("NonFiniteIdle".into()),
                message: "idle must be a finite number".into(),
                retry_after_ms: None,
            });
        }
        let request = self.request(
            "session.view",
            &[("sessionID", target.session().session().as_str())],
            &[],
        )?;
        self.send_empty(request.json(&json!({ "idle": idle })))
            .await
    }

    /// Lists a session's messages.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, the
    /// response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn list_messages(
        &self,
        key: &SessionKey,
        query: &MessageQuery,
    ) -> Result<MessagePage, TransportError> {
        self.ensure_session(key)?;
        let pairs = query.pairs();
        let request = self.request(
            "session.message.list",
            &[("sessionID", key.session().as_str())],
            &pairs,
        )?;
        self.send_json(request).await
    }

    /// Read raw history rows for provider-boundary translation.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, the
    /// response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn list_raw_messages(
        &self,
        key: &SessionKey,
        query: &MessageQuery,
    ) -> Result<RawMessagePage, TransportError> {
        self.ensure_session(key)?;
        let pairs = query.pairs();
        let request = self.request(
            "session.message.list",
            &[("sessionID", key.session().as_str())],
            &pairs,
        )?;
        self.send_json(request).await
    }

    /// Fetches one message authoritatively.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, the
    /// response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn get_message(&self, key: &MessageKey) -> Result<Message, TransportError> {
        self.ensure_session(key.session())?;
        let request = self.request(
            "session.message.get",
            &[
                ("sessionID", key.session().session().as_str()),
                ("messageID", key.message().as_str()),
            ],
            &[],
        )?;
        let envelope: DataEnvelope<Message> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Fetch a raw row before provider decoding discards unknown fields.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, the
    /// response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn get_raw_message(&self, key: &MessageKey) -> Result<Value, TransportError> {
        self.ensure_session(key.session())?;
        let request = self.request(
            "session.message.get",
            &[
                ("sessionID", key.session().session().as_str()),
                ("messageID", key.message().as_str()),
            ],
            &[],
        )?;
        let envelope: DataEnvelope<Value> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Asks for a transient answer from the session's context.
    ///
    /// The route does not admit a turn or insert a message. Its token usage
    /// and cost count toward the session, so callers must reconcile them with
    /// usage events rather than adding them twice. A transport failure leaves
    /// completion unknown; this method never retries the request.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, the prompt is blank, or the request cannot be built, the transport
    /// fails or times out, the server returns a non-success status, the response exceeds the size
    /// limit, or the body does not match the pinned v2 contract.
    pub async fn generate(
        &self,
        target: &OperationTarget,
        prompt: &str,
    ) -> Result<GeneratedText, TransportError> {
        self.ensure_target(target)?;
        if prompt.trim().is_empty() {
            return Err(TransportError {
                kind: ApiErrorKind::InvalidRequest,
                status: None,
                wire_tag: Some("EmptyPrompt".into()),
                message: "prompt text is empty".into(),
                retry_after_ms: None,
            });
        }
        let request = self.request(
            "session.generate",
            &[("sessionID", target.session().session().as_str())],
            &[],
        )?;
        let response: GenerateResponse = self
            .send_json(request.json(&json!({ "prompt": prompt })))
            .await?;
        Ok(response.data)
    }

    /// Durably admits a prompt.
    ///
    /// A transport failure here leaves admission unknown. The caller must
    /// inspect the inbox/messages before retrying; this method never retries a
    /// mutation (`PROJECT-RULES.md` 10).
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, the draft text is blank, or the request cannot be built, the
    /// transport fails or times out, the server returns a non-success status, the response exceeds
    /// the size limit, or the body does not match the pinned v2 contract.
    pub async fn send_prompt(
        &self,
        target: &OperationTarget,
        draft: &PromptDraft,
    ) -> Result<InboxUser, TransportError> {
        self.ensure_target(target)?;
        if draft.text.trim().is_empty() {
            return Err(TransportError {
                kind: ApiErrorKind::InvalidRequest,
                status: None,
                wire_tag: Some("EmptyPrompt".into()),
                message: "prompt text is empty".into(),
                retry_after_ms: None,
            });
        }
        let body = prompt_body(draft)?;
        let request = self.request(
            "session.prompt",
            &[("sessionID", target.session().session().as_str())],
            &[],
        )?;
        let envelope: DataEnvelope<InboxUser> = self.send_json(request.json(&body)).await?;
        Ok(envelope.data)
    }

    /// Requests interruption of one session's active execution.
    ///
    /// The boolean only reports whether this server process owned an active
    /// execution; it is not proof that an agent stopped.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, the
    /// response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn interrupt(&self, key: &SessionKey) -> Result<bool, TransportError> {
        self.ensure_session(key)?;
        let request = self.request(
            "session.interrupt",
            &[("sessionID", key.session().as_str())],
            &[],
        )?;
        let response: InterruptResponse = self.send_json(request).await?;
        Ok(response.interrupted)
    }

    /// Lists pending permissions owned by one session.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, the
    /// response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn list_permissions(
        &self,
        key: &SessionKey,
    ) -> Result<Vec<PermissionRequest>, TransportError> {
        self.ensure_session(key)?;
        let request = self.request(
            "session.permission.list",
            &[("sessionID", key.session().as_str())],
            &[],
        )?;
        let envelope: ItemsEnvelope<PermissionRequest> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Answers one permission request.
    ///
    /// The target is revalidated here before the request is formed. A `409`
    /// means the request was already settled; callers refresh rather than
    /// replaying the answer.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, or the request cannot be built, the transport fails or times out,
    /// the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn reply_permission(
        &self,
        target: &OperationTarget,
        request_id: &PermissionId,
        reply: PermissionReply,
    ) -> Result<(), TransportError> {
        self.ensure_target(target)?;
        let request = self.request(
            "session.permission.reply",
            &[
                ("sessionID", target.session().session().as_str()),
                ("requestID", request_id.as_str()),
            ],
            &[],
        )?;
        self.send_empty(request.json(&json!({ "decision": reply })))
            .await
    }

    /// Lists pending forms owned by one session.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, the
    /// response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn list_forms(&self, key: &SessionKey) -> Result<Vec<FormInfo>, TransportError> {
        self.ensure_session(key)?;
        let request = self.request(
            "session.form.list",
            &[("sessionID", key.session().as_str())],
            &[],
        )?;
        let envelope: ItemsEnvelope<FormInfo> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Reads one session form by identity.
    ///
    /// The server answers a form outside this session as not found, so the
    /// session and form are always sent together.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, the
    /// response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn get_form(
        &self,
        key: &SessionKey,
        form_id: &identity::FormId,
    ) -> Result<FormInfo, TransportError> {
        self.ensure_session(key)?;
        let request = self.request(
            "session.form.get",
            &[
                ("sessionID", key.session().as_str()),
                ("formID", form_id.as_str()),
            ],
            &[],
        )?;
        let envelope: DataEnvelope<FormInfo> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Submits a schema-valid form answer.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, or the request cannot be built, the transport fails or times out,
    /// the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn reply_form(
        &self,
        target: &OperationTarget,
        form_id: &identity::FormId,
        answer: FormAnswer,
    ) -> Result<(), TransportError> {
        self.ensure_target(target)?;
        refuse_global(target.session())?;
        let request = self.request(
            "session.form.reply",
            &[
                ("sessionID", target.session().session().as_str()),
                ("formID", form_id.as_str()),
            ],
            &[],
        )?;
        self.send_empty(request.json(&json!({ "answer": answer })))
            .await
    }

    /// Cancels one session-owned form, optionally saying why.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, or the request cannot be built, the transport fails or times out,
    /// the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn cancel_form(
        &self,
        target: &OperationTarget,
        form_id: &identity::FormId,
        message: Option<&str>,
    ) -> Result<(), TransportError> {
        self.ensure_target(target)?;
        refuse_global(target.session())?;
        let query: Vec<_> = message
            .map(|message| ("message", message.to_owned()))
            .into_iter()
            .collect();
        let request = self.request(
            "session.form.cancel",
            &[
                ("sessionID", target.session().session().as_str()),
                ("formID", form_id.as_str()),
            ],
            &query,
        )?;
        self.send_empty(request).await
    }

    /// Pending forms owned by a location rather than a session, such as an MCP
    /// elicitation. The server files them under the session id `global`.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn list_location_forms(
        &self,
        directory: &str,
    ) -> Result<Vec<FormInfo>, TransportError> {
        let query = [("location[directory]", directory.to_owned())];
        let request = self.request("form.list", &[], &query)?;
        let envelope: DataEnvelope<Vec<FormInfo>> = self.send_json(request).await?;
        Ok(envelope
            .data
            .into_iter()
            .filter(|form| form.session_id.as_str() == GLOBAL_FORMS)
            .collect())
    }

    /// Answers a location-owned form. The location header is what routes it.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn reply_location_form(
        &self,
        directory: &str,
        form_id: &identity::FormId,
        answer: FormAnswer,
    ) -> Result<(), TransportError> {
        let request = self.request(
            "session.form.reply",
            &[("sessionID", GLOBAL_FORMS), ("formID", form_id.as_str())],
            &[],
        )?;
        let request = request.header(LOCATION_HEADER, encode_component(directory));
        self.send_empty(request.json(&json!({ "answer": answer })))
            .await
    }

    /// Cancels a location-owned form.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn cancel_location_form(
        &self,
        directory: &str,
        form_id: &identity::FormId,
    ) -> Result<(), TransportError> {
        let request = self.request(
            "session.form.cancel",
            &[("sessionID", GLOBAL_FORMS), ("formID", form_id.as_str())],
            &[],
        )?;
        self.send_empty(request.header(LOCATION_HEADER, encode_component(directory)))
            .await
    }

    /// Lists not-yet-delivered inputs for one session, oldest first.
    ///
    /// OpenCode's inbox is an untagged union of user prompts and synthetic
    /// entries. Only `user` entries can be promoted, edited or cancelled, so
    /// other kinds are ignored rather than failing the whole read.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, the
    /// response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn list_inbox(&self, key: &SessionKey) -> Result<Vec<InboxUser>, TransportError> {
        self.ensure_session(key)?;
        let request = self.request(
            "session.inbox.list",
            &[("sessionID", key.session().as_str())],
            &[],
        )?;
        let envelope: ItemsEnvelope<serde_json::Value> = self.send_json(request).await?;
        let mut users = Vec::new();
        for value in envelope.data {
            if value.get("type").and_then(serde_json::Value::as_str) != Some("user") {
                continue;
            }
            let user = serde_json::from_value(value).map_err(|error| {
                TransportError::decode(format!(
                    "inbox user entry does not match the pinned v2 contract: {error}"
                ))
            })?;
            users.push(user);
        }
        Ok(users)
    }

    /// Compaction requests still waiting in the session's inbox.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, the
    /// response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn pending_compactions(
        &self,
        key: &SessionKey,
    ) -> Result<Vec<InboxCompaction>, TransportError> {
        self.ensure_session(key)?;
        let request = self.request(
            "session.inbox.list",
            &[("sessionID", key.session().as_str())],
            &[],
        )?;
        let envelope: ItemsEnvelope<serde_json::Value> = self.send_json(request).await?;
        envelope
            .data
            .into_iter()
            .filter(|value| {
                value.get("type").and_then(serde_json::Value::as_str) == Some("compaction")
            })
            .map(|value| {
                serde_json::from_value(value).map_err(|error| {
                    TransportError::decode(format!(
                        "inbox compaction entry does not match the pinned v2 contract: {error}"
                    ))
                })
            })
            .collect()
    }

    /// Queues a compaction. The returned inbox item proves admission only.
    ///
    /// A transport failure leaves admission unknown; this method never retries.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, or the request cannot be built, the transport fails or times out,
    /// the server returns a non-success status, the response exceeds the size limit, or the body
    /// does not match the pinned v2 contract.
    pub async fn compact(
        &self,
        target: &OperationTarget,
    ) -> Result<InboxCompaction, TransportError> {
        self.ensure_target(target)?;
        let request = self.request(
            "session.compact",
            &[("sessionID", target.session().session().as_str())],
            &[],
        )?;
        let envelope: DataEnvelope<InboxCompaction> =
            self.send_json(request.json(&json!({}))).await?;
        Ok(envelope.data)
    }

    /// Stages a revert to a user message. When `restore_files` is set this
    /// restores files on the server at once and is not a preview; when it is
    /// clear the stage is conversation-only. The choice is explicit at this
    /// boundary and is threaded into the body rather than defaulted here, so
    /// a conversation-only stage can never be silently sent as `files: true`.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, or the request cannot be built, the transport fails or times out,
    /// the server returns a non-success status, the response exceeds the size limit, or the body
    /// does not match the pinned v2 contract.
    // xtask-allow(bool-parameter): the pinned v2 revert body carries the boolean "files" wire field
    pub async fn revert_stage(
        &self,
        target: &OperationTarget,
        boundary: &MessageId,
        restore_files: bool,
    ) -> Result<RevertState, TransportError> {
        self.ensure_target(target)?;
        let request = self.request(
            "session.revert.stage",
            &[("sessionID", target.session().session().as_str())],
            &[],
        )?;
        let envelope: DataEnvelope<RevertState> = self
            .send_json(request.json(&revert_stage_body(boundary, restore_files)))
            .await?;
        Ok(envelope.data)
    }

    /// Makes the staged boundary permanent.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, or the request cannot be built, the transport fails or times out,
    /// the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn revert_commit(&self, target: &OperationTarget) -> Result<(), TransportError> {
        self.ensure_target(target)?;
        let request = self.request(
            "session.revert.commit",
            &[("sessionID", target.session().session().as_str())],
            &[],
        )?;
        self.send_empty(request).await
    }

    /// Cancels the staged revert. The server restores files again.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, or the request cannot be built, the transport fails or times out,
    /// the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn revert_clear(&self, target: &OperationTarget) -> Result<(), TransportError> {
        self.ensure_target(target)?;
        let request = self.request(
            "session.revert.clear",
            &[("sessionID", target.session().session().as_str())],
            &[],
        )?;
        self.send_empty(request).await
    }

    /// Runs one shell command in the session's directory on the server.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, or the request cannot be built, the transport fails or times out,
    /// the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn run_shell(
        &self,
        target: &OperationTarget,
        command: &str,
    ) -> Result<(), TransportError> {
        self.ensure_target(target)?;
        let request = self.request(
            "session.shell",
            &[("sessionID", target.session().session().as_str())],
            &[],
        )?;
        self.send_empty(request.json(&json!({ "command": command })))
            .await
    }

    /// Background jobs of one session. Experimental on the server.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, the
    /// response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn list_jobs(&self, key: &SessionKey) -> Result<Vec<JobInfo>, TransportError> {
        self.ensure_session(key)?;
        let request = self.request(
            "experimental.job.list",
            &[],
            &[("sessionID", key.session().as_str().to_owned())],
        )?;
        let envelope: DataEnvelope<Vec<JobInfo>> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Every background job the server lists, across sessions, in one request
    /// (`experimental.job.list` without a session filter).
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn list_all_jobs(&self) -> Result<Vec<JobInfo>, TransportError> {
        let request = self.request("experimental.job.list", &[], &[])?;
        let envelope: DataEnvelope<Vec<JobInfo>> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Changes a pending inbox item's delivery mode.
    ///
    /// Steering wakes execution; the caller must re-read the authoritative
    /// inbox afterwards rather than assuming the item was delivered.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, or the request cannot be built, the transport fails or times out,
    /// the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn update_inbox_delivery(
        &self,
        target: &OperationTarget,
        inbox_id: &MessageId,
        delivery: Delivery,
    ) -> Result<(), TransportError> {
        self.ensure_target(target)?;
        let request = self.request(
            "session.inbox.update",
            &[
                ("sessionID", target.session().session().as_str()),
                ("inboxID", inbox_id.as_str()),
            ],
            &[],
        )?;
        self.send_empty(request.json(&json!({ "delivery": delivery })))
            .await
    }

    /// Cancels an inbox item that has not been delivered.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, or the request cannot be built, the transport fails or times out,
    /// the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn cancel_inbox(
        &self,
        target: &OperationTarget,
        inbox_id: &MessageId,
    ) -> Result<(), TransportError> {
        self.ensure_target(target)?;
        let request = self.request(
            "session.inbox.cancel",
            &[
                ("sessionID", target.session().session().as_str()),
                ("inboxID", inbox_id.as_str()),
            ],
            &[],
        )?;
        self.send_empty(request).await
    }

    /// Switches the session's model using a server-advertised reference.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, or the request cannot be built, the transport fails or times out,
    /// the server returns a non-success status, or reading the acknowledgement fails.
    pub async fn switch_model(
        &self,
        target: &OperationTarget,
        model: &ModelRef,
    ) -> Result<(), TransportError> {
        self.ensure_target(target)?;
        let request = self.request(
            "session.switchModel",
            &[("sessionID", target.session().session().as_str())],
            &[],
        )?;
        self.send_empty(request.json(&json!({ "model": model })))
            .await
    }

    /// Switches the session's agent.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the target belongs to another server or was observed on
    /// another connection epoch, the agent name is empty, or the request cannot be built, the
    /// transport fails or times out, the server returns a non-success status, or reading the
    /// acknowledgement fails.
    pub async fn switch_agent(
        &self,
        target: &OperationTarget,
        agent: &str,
    ) -> Result<(), TransportError> {
        self.ensure_target(target)?;
        if agent.is_empty() {
            return Err(TransportError {
                kind: ApiErrorKind::InvalidRequest,
                status: None,
                wire_tag: Some("EmptyAgent".into()),
                message: "agent id is empty".into(),
                retry_after_ms: None,
            });
        }
        let request = self.request(
            "session.switchAgent",
            &[("sessionID", target.session().session().as_str())],
            &[],
        )?;
        self.send_empty(request.json(&json!({ "agent": agent })))
            .await
    }

    /// Exports one complete projected transcript.
    ///
    /// `sanitize` is sent only when the caller chose it: `None` omits the
    /// query parameter, `Some(true)` asks for redaction and `Some(false)`
    /// states the default explicitly.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, the
    /// response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn export_session(
        &self,
        key: &SessionKey,
        sanitize: Option<bool>,
    ) -> Result<SessionTransferData, TransportError> {
        self.ensure_session(key)?;
        let query: Vec<(&str, String)> = sanitize
            .map(|value| vec![("sanitize", value.to_string())])
            .unwrap_or_default();
        let request = self.request(
            "experimental.session.export",
            &[("sessionID", key.session().as_str())],
            &query,
        )?;
        let envelope: DataEnvelope<SessionTransferData> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Imports one projected transcript, optionally at an explicit location.
    ///
    /// The request body carries the exported summary and message rows back
    /// unchanged. A `None` location omits the field; it is never sent as null.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the request cannot be built, the transport fails or times
    /// out, the server returns a non-success status, the response exceeds the size limit, or the
    /// body does not match the pinned v2 contract.
    pub async fn import_session(
        &self,
        info: &Value,
        messages: &[Value],
        location: Option<&LocationKey>,
    ) -> Result<SessionInfo, TransportError> {
        let body = SessionImportRequest {
            info: info.clone(),
            messages: messages.to_vec(),
            location: location.map(|directory| LocationPublicRef {
                directory: directory.clone(),
            }),
        };
        let request = self.request("experimental.session.import", &[], &[])?;
        let envelope: DataEnvelope<SessionInfo> = self.send_json(request.json(&body)).await?;
        Ok(envelope.data)
    }

    /// Reads aggregate session activity for an optional range.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when a range bound is not finite, or the request cannot be
    /// built, the transport fails or times out, the server returns a non-success status, the
    /// response exceeds the size limit, or the body does not match the pinned v2 contract.
    pub async fn session_stats(
        &self,
        query: &StatsQuery,
    ) -> Result<SessionStatsInfo, TransportError> {
        let pairs = query.pairs()?;
        let request = self.request("experimental.session.stats", &[], &pairs)?;
        let envelope: DataEnvelope<SessionStatsInfo> = self.send_json(request).await?;
        Ok(envelope.data)
    }

    /// Reads a session's durable event log as a server-sent event stream.
    ///
    /// `after` is an exclusive aggregate sequence. `mode` chooses whether the
    /// stream ends at the stored tail ([SessionLogMode::Snapshot]) or stays open
    /// for live events after it ([SessionLogMode::Follow]).
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the key belongs to another server, the operation is
    /// missing from the inventory, its URL cannot be built, the connection fails or does not
    /// respond within the request timeout, or the server returns a non-success status.
    pub async fn session_log(
        &self,
        key: &SessionKey,
        after: Option<u64>,
        mode: SessionLogMode,
    ) -> Result<SessionLogStream, TransportError> {
        self.ensure_session(key)?;
        let operation = Operation::find("experimental.session.log").ok_or_else(|| {
            TransportError::decode(
                "experimental.session.log is missing from the operation inventory",
            )
        })?;
        let mut query: Vec<(&str, String)> = Vec::new();
        if let Some(after) = after {
            query.push(("after", after.to_string()));
        }
        if matches!(mode, SessionLogMode::Follow) {
            query.push(("follow", "true".to_owned()));
        }
        let url = self
            .endpoint
            .request_url(
                operation.path,
                &[("sessionID", key.session().as_str())],
                &query,
            )
            .map_err(|error| TransportError::decode(error.to_string()))?;
        let request = self.http.get(url);
        let request = match &self.credential {
            Some(credential) => credential.apply(request),
            None => request,
        };
        self.open_sse(request, decode_log_item).await
    }

    /// Subscribes to `/api/event`.
    ///
    /// Events arriving during disconnection are lost. The caller reconciles
    /// after every reconnect or overflow.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the event subscription cannot be opened, as described for
    /// [`OpenCodeClient::event_stream_after`].
    pub async fn event_stream(&self) -> Result<EventStream, TransportError> {
        self.event_stream_after(None).await
    }

    /// Subscribes to `/api/event`, resuming after `last_event_id` when one
    /// is supplied: it is sent as the `Last-Event-ID` header so a server
    /// that honours resume can replay from that point. [`EventStream::last_event_id`]
    /// supplies the value from a previous stream. A server that ignores the
    /// header simply starts live, as with [`Self::event_stream`], and the
    /// caller still reconciles after reconnecting.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the subscribe operation is missing from the inventory or its
    /// URL cannot be built, the resume id is not a valid header value, the connection fails or does
    /// not respond within the request timeout, or the server returns a non-success status.
    pub async fn event_stream_after(
        &self,
        last_event_id: Option<&str>,
    ) -> Result<EventStream, TransportError> {
        let operation = Operation::find("event.subscribe").ok_or_else(|| {
            TransportError::decode("event.subscribe is missing from the operation inventory")
        })?;
        let url = self
            .endpoint
            .request_url(operation.path, &[], &[])
            .map_err(|error| TransportError::decode(error.to_string()))?;
        let mut request = self.http.get(url);
        if let Some(last_event_id) = last_event_id.filter(|id| !id.is_empty()) {
            let value = reqwest::header::HeaderValue::from_str(last_event_id)
                .map_err(|_| TransportError::decode("last event id is not a valid header value"))?;
            request = request.header(
                reqwest::header::HeaderName::from_static("last-event-id"),
                value,
            );
        }
        if let Some(credential) = &self.credential {
            request = credential.apply(request);
        }
        self.open_sse(request, decode_envelope).await
    }

    /// Opens one SSE response and wraps it in a bounded, pull-based stream.
    ///
    /// The header phase is bounded by the request timeout so a server that
    /// accepts and never sends headers fails here. The streaming body that
    /// follows is bounded per read by `stream_idle_timeout` instead, and
    /// every chunk resets that budget, so a healthy long-lived subscription
    /// survives while a silent one expires into the caller's reconnect path.
    async fn open_sse<T>(
        &self,
        request: RequestBuilder,
        decode: fn(&SseEvent) -> Result<T, TransportError>,
    ) -> Result<SseStream<T>, TransportError> {
        let response = match tokio::time::timeout(self.limits.request_timeout, request.send()).await
        {
            Ok(result) => result.map_err(|error| TransportError::from_reqwest(&error))?,
            Err(_) => return Err(TransportError::timeout()),
        };
        let status = response.status();
        if !status.is_success() {
            let retry_after_ms = retry_after_header(response.headers());
            // The header phase above was bounded, but this request
            // carries no reqwest timeout, so an error body that trickles
            // would hang the subscribe call and stall reconnect forever.
            // Bound the body read by the same request budget.
            let bytes = match tokio::time::timeout(
                self.limits.request_timeout,
                read_error_body(response, status, self.limits.max_error_bytes),
            )
            .await
            {
                Ok(bytes) => bytes?,
                Err(_) => return Err(TransportError::timeout()),
            };
            return Err(self.response_error(status, &bytes, retry_after_ms));
        }
        let is_event_stream = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with("text/event-stream"));
        if !is_event_stream {
            return Err(TransportError::decode(
                "streaming read did not return text/event-stream",
            ));
        }
        Ok(SseStream {
            response,
            parser: SseParser::new(self.limits.sse_buffer_bytes, self.limits.sse_event_bytes),
            pending: VecDeque::new(),
            terminal_error: None,
            idle_timeout: self.limits.stream_idle_timeout,
            ended: false,
            server: self.server,
            epoch: self.epoch,
            decode,
        })
    }

    fn ensure_session(&self, key: &SessionKey) -> Result<(), TransportError> {
        if key.server() != self.server {
            return Err(TransportError::stale_target(format!(
                "session {} belongs to a different server",
                key.session()
            )));
        }
        Ok(())
    }

    fn ensure_target(&self, target: &OperationTarget) -> Result<(), TransportError> {
        self.ensure_session(target.session())?;
        if target.expected_connection() != self.epoch {
            return Err(TransportError::stale_target(format!(
                "target observed connection epoch {}, client owns {}",
                target.expected_connection().get(),
                self.epoch.get()
            )));
        }
        Ok(())
    }

    fn request(
        &self,
        operation_id: &str,
        params: &[(&str, &str)],
        query: &[(&str, String)],
    ) -> Result<RequestBuilder, TransportError> {
        let operation = Operation::find(operation_id).ok_or_else(|| {
            TransportError::decode(format!("{operation_id} is not in the operation inventory"))
        })?;
        let url = self
            .endpoint
            .request_url(operation.path, params, query)
            .map_err(|error| TransportError::decode(error.to_string()))?;
        let method = Method::from_bytes(operation.method.as_bytes())
            .map_err(|error| TransportError::decode(error.to_string()))?;
        let request = self
            .http
            .request(method, url)
            .timeout(self.limits.request_timeout);
        Ok(match &self.credential {
            Some(credential) => credential.apply(request),
            None => request,
        })
    }

    async fn send_json<T>(&self, request: RequestBuilder) -> Result<T, TransportError>
    where
        T: DeserializeOwned,
    {
        let response = request
            .send()
            .await
            .map_err(|error| TransportError::from_reqwest(&error))?;
        let status = response.status();
        if !status.is_success() {
            let retry_after_ms = retry_after_header(response.headers());
            let bytes = read_error_body(response, status, self.limits.max_error_bytes).await?;
            return Err(self.response_error(status, &bytes, retry_after_ms));
        }
        if let Some(length) = response.content_length() {
            if length > self.limits.max_json_bytes as u64 {
                return Err(TransportError::response_too_large());
            }
        }
        let bytes = read_bounded(response, self.limits.max_json_bytes).await?;
        serde_json::from_slice(&bytes).map_err(|error| {
            TransportError::decode(format!(
                "response body does not match the pinned v2 contract: {error}"
            ))
        })
    }

    async fn send_bytes(
        &self,
        request: RequestBuilder,
        max_bytes: usize,
    ) -> Result<FileBytes, TransportError> {
        let response = request
            .send()
            .await
            .map_err(|error| TransportError::from_reqwest(&error))?;
        let status = response.status();
        if !status.is_success() {
            let retry_after_ms = retry_after_header(response.headers());
            let bytes = read_error_body(response, status, self.limits.max_error_bytes).await?;
            return Err(self.response_error(status, &bytes, retry_after_ms));
        }
        let budget = max_bytes.min(self.limits.max_json_bytes);
        if response
            .content_length()
            .is_some_and(|length| length > budget as u64)
        {
            return Err(TransportError::response_too_large());
        }
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let bytes = read_bounded(response, budget).await?;
        Ok(FileBytes {
            size: bytes.len(),
            bytes,
            content_type,
        })
    }

    async fn send_empty(&self, request: RequestBuilder) -> Result<(), TransportError> {
        let response = request
            .send()
            .await
            .map_err(|error| TransportError::from_reqwest(&error))?;
        let status = response.status();
        if !status.is_success() {
            let retry_after_ms = retry_after_header(response.headers());
            let bytes = read_error_body(response, status, self.limits.max_error_bytes).await?;
            return Err(self.response_error(status, &bytes, retry_after_ms));
        }
        // Drain at most the configured success budget; a server that sends an
        // endless body to an empty response cannot consume memory without
        // bound. An oversize acknowledgement is still a success: the
        // mutation already took effect on the server, so reporting
        // ResponseTooLarge would send callers to reconcile or retry
        // against an admitted change. The connection is simply dropped
        // instead of reused. Only transport read errors fail the call,
        // since those leave admission genuinely unknown.
        match read_bounded(response, self.limits.max_json_bytes).await {
            Ok(_) => Ok(()),
            Err(error) if error.is_response_too_large() => Ok(()),
            Err(error) => Err(error),
        }
    }

    fn response_error(
        &self,
        status: StatusCode,
        bytes: &[u8],
        retry_after_ms: Option<u64>,
    ) -> TransportError {
        let wire: Option<WireError> = serde_json::from_slice(bytes).ok();
        let tag = wire.as_ref().and_then(|error| error.tag.clone());
        let message = crate::error::safe_server_message(tag.as_deref(), status.as_u16());
        TransportError::from_response_with_retry_after(
            status.as_u16(),
            tag,
            &message,
            retry_after_ms,
        )
    }
}

/// Iterator-style SSE subscription handle.
///
/// This is intentionally pull-based: the runtime actor drains it into a
/// bounded queue so a slow renderer cannot block the socket.
pub struct SseStream<T> {
    response: Response,
    parser: SseParser,
    pending: VecDeque<SseEvent>,
    terminal_error: Option<TransportError>,
    idle_timeout: Duration,
    ended: bool,
    server: ServerId,
    epoch: ConnectionEpoch,
    decode: fn(&SseEvent) -> Result<T, TransportError>,
}

/// The `/api/event` subscription.
pub type EventStream = SseStream<EventEnvelope>;

/// The `experimental.session.log` subscription.
pub type SessionLogStream = SseStream<SessionLogItem>;

impl<T> std::fmt::Debug for SseStream<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SseStream")
            .field("server", &self.server)
            .field("epoch", &self.epoch)
            .finish_non_exhaustive()
    }
}

impl<T> SseStream<T> {
    /// The owning server.
    #[must_use]
    pub const fn server(&self) -> ServerId {
        self.server
    }

    /// The connection generation that owns this stream.
    #[must_use]
    pub const fn epoch(&self) -> ConnectionEpoch {
        self.epoch
    }

    /// The most recent SSE `id:` seen on this stream, retained across
    /// dispatches. A caller reconnecting through
    /// [`OpenCodeClient::event_stream_after`] can pass it back as the
    /// `Last-Event-ID` resume point.
    #[must_use]
    pub fn last_event_id(&self) -> Option<&str> {
        self.parser.last_event_id()
    }

    /// Produces the next decoded event.
    ///
    /// Returns `None` at clean end-of-stream, and also when no chunk
    /// arrives within `stream_idle_timeout`: idle expiry is a stream
    /// end, not an error, so the caller's reconnect path takes over
    /// exactly as it does for a clean close. A payload decode error is
    /// returned for that event only and the stream remains usable. A parser
    /// failure and a transport chunk failure are both terminal: the parser
    /// state is unrecoverable and a broken body cannot be re-polled with
    /// defined results, so the same error is returned by every later call
    /// once any already-drained pending events have been delivered, and
    /// the caller must reconnect.
    pub async fn next(&mut self) -> Option<Result<T, TransportError>> {
        loop {
            if let Some(event) = self.pending.pop_front() {
                return Some((self.decode)(&event));
            }
            if let Some(error) = &self.terminal_error {
                return Some(Err(error.clone()));
            }
            if self.ended {
                return None;
            }
            match tokio::time::timeout(self.idle_timeout, self.response.chunk()).await {
                Err(_) => {
                    self.ended = true;
                    return None;
                }
                Ok(Ok(Some(chunk))) => match self.parser.push(&chunk) {
                    Ok(events) => self.pending.extend(events),
                    Err(failure) => {
                        // Deliver events completed earlier in this chunk
                        // first: they sit in `pending` ahead of the
                        // terminal error and are drained by the loophead.
                        self.pending.extend(failure.events);
                        let error = TransportError::decode(format!(
                            "event stream parse failure: {}",
                            failure.error
                        ));
                        self.terminal_error = Some(error);
                    }
                },
                Ok(Ok(None)) => match self.parser.finish() {
                    Ok(events) if !events.is_empty() => self.pending.extend(events),
                    Ok(_) => return None,
                    Err(failure) => {
                        self.pending.extend(failure.events);
                        let error = TransportError::decode(format!(
                            "event stream parse failure: {}",
                            failure.error
                        ));
                        self.terminal_error = Some(error);
                    }
                },
                Ok(Err(error)) => {
                    self.terminal_error = Some(TransportError::from_reqwest(&error));
                }
            }
        }
    }
}

/// Reads a response body up to `limit` bytes, failing while reading if the
/// limit is crossed.
async fn read_bounded(mut response: Response, limit: usize) -> Result<Vec<u8>, TransportError> {
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| TransportError::from_reqwest(&error))?
    {
        if body.len().saturating_add(chunk.len()) > limit {
            return Err(TransportError::response_too_large());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// Reads a bounded error body. Oversize diagnostics are replaced by a status
/// error rather than buffering the whole remote message.
async fn read_error_body(
    mut response: Response,
    status: StatusCode,
    limit: usize,
) -> Result<Vec<u8>, TransportError> {
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| TransportError::from_reqwest(&error))?
    {
        if body.len().saturating_add(chunk.len()) > limit {
            return Err(TransportError::from_response(
                status.as_u16(),
                None,
                "error response exceeded the diagnostic budget",
            ));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn decode_envelope(event: &SseEvent) -> Result<EventEnvelope, TransportError> {
    serde_json::from_str(&event.data).map_err(|error| {
        TransportError::stream_payload_decode(format!(
            "event payload does not match the pinned v2 contract: {error}"
        ))
    })
}

/// Decodes one log frame. The pinned schema types the SSE `data` as a JSON
/// string holding the item, so the string is unwrapped before the item decode.
fn decode_log_item(event: &SseEvent) -> Result<SessionLogItem, TransportError> {
    let encoded: String = serde_json::from_str(&event.data).map_err(|error| {
        TransportError::stream_payload_decode(format!(
            "session log frame is not an encoded string: {error}"
        ))
    })?;
    serde_json::from_str(&encoded).map_err(|error| {
        TransportError::stream_payload_decode(format!(
            "session log item does not match the pinned v2 contract: {error}"
        ))
    })
}

#[derive(Deserialize)]
struct DataEnvelope<T> {
    data: T,
}

#[derive(Deserialize)]
struct ItemsEnvelope<T> {
    data: Vec<T>,
}

#[derive(Deserialize)]
struct InterruptResponse {
    interrupted: bool,
}

/// Builds the `session.create` body without an explicit null variant.
/// Maps an impossible prompt-section serialization failure to the wire error
/// type instead of panicking.
fn prompt_encoding_error(section: &str, error: &serde_json::Error) -> TransportError {
    TransportError {
        kind: ApiErrorKind::InvalidRequest,
        status: None,
        wire_tag: Some(format!("Prompt.{section}")),
        message: format!("prompt {section} could not be encoded: {error}"),
        retry_after_ms: None,
    }
}

const GLOBAL_FORMS: &str = "global";
const LOCATION_HEADER: &str = "x-opencode-directory";

/// A location-owned form answered without its location could reach any.
fn refuse_global(session: &SessionKey) -> Result<(), TransportError> {
    if session.session().as_str() != GLOBAL_FORMS {
        return Ok(());
    }
    Err(TransportError {
        kind: ApiErrorKind::InvalidRequest,
        status: None,
        wire_tag: Some("GlobalFormWithoutLocation".into()),
        message: "a location-owned form needs its location".into(),
        retry_after_ms: None,
    })
}

/// Reads the server-requested retry delay from response headers, when the
/// value parses as delta-seconds or an HTTP-date.
fn retry_after_header(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(crate::error::parse_retry_after_ms)
}

/// Extracts the running sessions from an active-session snapshot.
///
/// A running entry whose ID fails structural validation is a decode error,
/// never a silently dropped session: absence from the result means idle,
/// so dropping it would silently reclassify a running session.
fn running_sessions(snapshot: &ActiveSessions) -> Result<Vec<SessionId>, TransportError> {
    let mut running = Vec::new();
    for (id, state) in &snapshot.data {
        if state.kind == SessionActiveKind::Running {
            let session = SessionId::try_new(id).map_err(|_| {
                TransportError::decode("active session snapshot contains an invalid session id")
            })?;
            running.push(session);
        }
    }
    Ok(running)
}

/// Whether a remote path is relative and stays within its root.
///
/// Both `/` and `\` separate segments, because the server may be on
/// Windows while the spelling arrives either way. Only an exact `.` or
/// `..` segment is traversal; a name such as `a..b` is an ordinary file.
fn is_valid_remote_path(remote_path: &str) -> bool {
    if remote_path.is_empty() || remote_path.starts_with('/') || remote_path.starts_with('\\') {
        return false;
    }
    // Drive-absolute (`C:/...`, `C:\...`) and drive-relative (`C:file`)
    // shapes are absolute on a Windows server even without a leading
    // separator, so a letter followed by ':' at the start is rejected.
    let bytes = remote_path.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return false;
    }
    remote_path
        .split(['/', '\\'])
        .all(|segment| !matches!(segment, "." | ".."))
}

/// Outcome of installing the Android rustls crypto provider.
#[cfg_attr(
    all(not(test), not(target_os = "android")),
    expect(dead_code, reason = "the provider probe is Android-only outside tests")
)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CryptoProviderOutcome {
    /// This call installed the provider.
    Installed,
    /// Another provider was already installed and is kept.
    AlreadyPresent,
    /// Installation failed and no provider is available.
    Missing,
}

/// Decides the Android provider outcome from the install result and
/// whether a default provider exists afterwards. Production code is
/// Android-only; the decision itself is tested on every platform.
#[cfg_attr(
    all(not(test), not(target_os = "android")),
    expect(dead_code, reason = "the provider probe is Android-only outside tests")
)]
const fn crypto_provider_outcome(
    install_failed: bool,
    provider_present: bool,
) -> CryptoProviderOutcome {
    match (install_failed, provider_present) {
        (false, _) => CryptoProviderOutcome::Installed,
        (true, true) => CryptoProviderOutcome::AlreadyPresent,
        (true, false) => CryptoProviderOutcome::Missing,
    }
}

/// The server decodes this header as a URI component.
fn encode_component(value: &str) -> String {
    value
        .bytes()
        .map(|byte| {
            if byte.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&byte) {
                char::from(byte).to_string()
            } else {
                format!("%{byte:02X}")
            }
        })
        .collect()
}

/// The `session.revert.stage` body. `restore_files` is threaded verbatim:
/// the pinned schema accepts a boolean `files`, and omitting or forcing it
/// here would silently change a conversation-only stage into a restore.
fn revert_stage_body(boundary: &MessageId, restore_files: bool) -> Value {
    json!({"messageID": boundary.as_str(), "files": restore_files})
}

/// Builds the `session.prompt` body, omitting every unset optional field
/// rather than emitting it as null: the pinned server rejects explicit
/// nulls for these keys.
fn prompt_body(draft: &PromptDraft) -> Result<Value, TransportError> {
    let mut body = serde_json::Map::new();
    body.insert("text".into(), Value::String(draft.text.clone()));
    if let Some(delivery) = draft.delivery {
        body.insert("delivery".into(), json!(delivery));
    }
    if !draft.files.is_empty() {
        let files = serde_json::to_value(&draft.files)
            .map_err(|error| prompt_encoding_error("files", &error))?;
        body.insert("files".into(), files);
    }
    if !draft.agents.is_empty() {
        let agents = serde_json::to_value(&draft.agents)
            .map_err(|error| prompt_encoding_error("agents", &error))?;
        body.insert("agents".into(), agents);
    }
    if let Some(resume) = draft.resume {
        body.insert("resume".into(), Value::Bool(resume));
    }
    Ok(Value::Object(body))
}

fn new_session_body(new: &NewSession) -> Value {
    let mut body = serde_json::Map::new();
    body.insert(
        "location".into(),
        json!({ "directory": new.directory.as_str() }),
    );
    if let Some(agent) = &new.agent {
        body.insert("agent".into(), Value::String(agent.clone()));
    }
    if let Some(model) = &new.model {
        let mut reference = serde_json::Map::new();
        reference.insert("id".into(), Value::String(model.id.clone()));
        reference.insert(
            "providerID".into(),
            Value::String(model.provider_id.clone()),
        );
        if let Some(variant) = &model.variant {
            reference.insert("variant".into(), Value::String(variant.clone()));
        }
        body.insert("model".into(), Value::Object(reference));
    }
    if let Some(title) = &new.title {
        body.insert("title".into(), Value::String(title.clone()));
    }
    Value::Object(body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use identity::BindingRevision;

    fn client(server: ServerId, epoch: ConnectionEpoch) -> OpenCodeClient {
        let endpoint = ServerEndpoint::parse(
            "https://example.test",
            crate::endpoint::TransportSecurity::TlsOnly,
        )
        .expect("endpoint");
        OpenCodeClient::new(server, epoch, endpoint, None, ClientLimits::default()).expect("client")
    }

    fn session(server: ServerId) -> SessionKey {
        SessionKey::new(server, SessionId::try_new("ses_1").expect("session"))
    }

    #[tokio::test]
    async fn targets_from_another_server_are_rejected_before_network() {
        let client = client(ServerId::new(), ConnectionEpoch::new(2));
        let other = session(ServerId::new());
        let target = OperationTarget::new(other, BindingRevision::new(1), ConnectionEpoch::new(2));

        let error = client
            .send_prompt(&target, &PromptDraft::default())
            .await
            .expect_err("cross-server target");

        assert_eq!(error.wire_tag.as_deref(), Some("StaleTarget"));
    }

    #[tokio::test]
    async fn a_global_form_is_never_answered_without_its_location() {
        let server = ServerId::new();
        let client = client(server, ConnectionEpoch::new(1));
        let key = SessionKey::new(server, SessionId::try_new("global").expect("session"));
        let target = OperationTarget::new(key, BindingRevision::new(1), ConnectionEpoch::new(1));
        let form = identity::FormId::try_new("frm_1").expect("form");

        let error = client
            .cancel_form(&target, &form, None)
            .await
            .expect_err("no location");

        assert_eq!(error.wire_tag.as_deref(), Some("GlobalFormWithoutLocation"));
        assert_eq!(encode_component(r"C:\a b"), "C%3A%5Ca%20b");
    }

    #[tokio::test]
    async fn targets_from_an_old_epoch_are_rejected_before_network() {
        let server = ServerId::new();
        let client = client(server, ConnectionEpoch::new(3));
        let target = OperationTarget::new(
            session(server),
            BindingRevision::new(1),
            ConnectionEpoch::new(2),
        );

        let error = client
            .send_prompt(&target, &PromptDraft::default())
            .await
            .expect_err("old epoch");

        assert_eq!(error.wire_tag.as_deref(), Some("StaleTarget"));
    }

    #[test]
    fn remote_paths_reject_traversal_segments_on_either_separator() {
        assert!(is_valid_remote_path("a..b/file.txt"));
        assert!(is_valid_remote_path("dir/sub/file.rs"));
        assert!(!is_valid_remote_path("../secret"));
        assert!(!is_valid_remote_path("dir/../secret"));
        assert!(!is_valid_remote_path("..\\secret"));
        assert!(!is_valid_remote_path("dir/./file"));
        assert!(!is_valid_remote_path("/absolute/file"));
        assert!(!is_valid_remote_path("\\absolute\\file"));
        assert!(!is_valid_remote_path("C:/absolute/file"));
        assert!(!is_valid_remote_path("C:\\absolute\\file"));
        assert!(!is_valid_remote_path("c:relative.txt"));
        assert!(!is_valid_remote_path(""));
    }

    #[test]
    fn a_running_session_with_an_invalid_id_is_a_decode_error() {
        let snapshot: ActiveSessions =
            serde_json::from_str(r#"{"data":{"":{"type":"running"}}}"#).expect("decode snapshot");
        assert!(running_sessions(&snapshot).is_err());

        let snapshot: ActiveSessions =
            serde_json::from_str(r#"{"data":{"ses_1":{"type":"running"},"":{"type":"running"}}}"#)
                .expect("decode snapshot");
        assert!(running_sessions(&snapshot).is_err());
    }

    #[test]
    fn a_missing_crypto_provider_is_fatal_but_a_racing_install_is_not() {
        assert_eq!(
            crypto_provider_outcome(false, false),
            CryptoProviderOutcome::Installed
        );
        assert_eq!(
            crypto_provider_outcome(true, true),
            CryptoProviderOutcome::AlreadyPresent
        );
        assert_eq!(
            crypto_provider_outcome(true, false),
            CryptoProviderOutcome::Missing
        );
    }

    #[tokio::test]
    async fn event_subscription_times_out_while_waiting_for_headers() {
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let address = listener.local_addr().expect("loopback address");
        tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut buffer = [0_u8; 1024];
                drop(socket.read(&mut buffer).await);
                // Hold the connection open and never send headers.
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        });
        let endpoint = ServerEndpoint::parse(
            &format!("http://{address}"),
            crate::endpoint::TransportSecurity::AllowPlaintext,
        )
        .expect("endpoint");
        let limits = ClientLimits {
            request_timeout: Duration::from_millis(100),
            ..ClientLimits::default()
        };
        let client = OpenCodeClient::new(
            ServerId::new(),
            ConnectionEpoch::INITIAL,
            endpoint,
            None,
            limits,
        )
        .expect("client");
        // Bound the whole assertion so a regression hangs the test for
        // seconds, not forever.
        let result = tokio::time::timeout(Duration::from_secs(5), client.event_stream())
            .await
            .expect("subscription must not hang waiting for headers");
        let Err(error) = result else {
            panic!("no headers ever arrive");
        };
        assert_eq!(error.kind, ApiErrorKind::Timeout);
    }

    #[tokio::test]
    async fn a_parser_failure_is_terminal_for_the_event_stream() {
        use tokio::io::AsyncReadExt;
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let address = listener.local_addr().expect("loopback address");
        tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut buffer = [0_u8; 2048];
                drop(socket.read(&mut buffer).await);
                let payload =
                    "data: {\"id\":\"evt_1\",\"type\":\"server.connected\",\"data\":{}}\n\n";
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\n\r\n{payload}",
                    payload.len()
                );
                drop(socket.write_all(response.as_bytes()).await);
                // Keep the socket open: a usable stream would block here
                // waiting for more bytes instead of answering.
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        });
        let endpoint = ServerEndpoint::parse(
            &format!("http://{address}"),
            crate::endpoint::TransportSecurity::AllowPlaintext,
        )
        .expect("endpoint");
        let limits = ClientLimits {
            sse_event_bytes: 8,
            ..ClientLimits::default()
        };
        let client = OpenCodeClient::new(
            ServerId::new(),
            ConnectionEpoch::INITIAL,
            endpoint,
            None,
            limits,
        )
        .expect("client");
        let mut stream = client.event_stream().await.expect("subscription opens");
        let first = stream
            .next()
            .await
            .expect("first result")
            .expect_err("oversized event is a parse failure");
        let second = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .expect("terminal error returns without waiting for more bytes")
            .expect("terminal result kept")
            .expect_err("same terminal failure");
        assert_eq!(second.message, first.message);
    }

    #[tokio::test]
    async fn events_drained_before_a_parser_failure_are_delivered_first() {
        use tokio::io::AsyncReadExt;
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let address = listener.local_addr().expect("loopback address");
        tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut buffer = [0_u8; 2048];
                drop(socket.read(&mut buffer).await);
                let payload =
                    "data: {\"id\":\"evt_1\",\"type\":\"server.connected\",\"data\":{}}\n\n";
                let mut body = payload.as_bytes().to_vec();
                body.extend_from_slice(&[0xff, b'\n']);
                let mut response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n",
                    body.len()
                )
                .into_bytes();
                response.extend_from_slice(&body);
                response.extend_from_slice(b"\r\n");
                drop(socket.write_all(&response).await);
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        });
        let endpoint = ServerEndpoint::parse(
            &format!("http://{address}"),
            crate::endpoint::TransportSecurity::AllowPlaintext,
        )
        .expect("endpoint");
        // A 64-byte event bound admits the valid envelope below but the
        // terminal failure after it is what this test is about.
        let limits = ClientLimits {
            sse_event_bytes: 64,
            ..ClientLimits::default()
        };
        let client = OpenCodeClient::new(
            ServerId::new(),
            ConnectionEpoch::INITIAL,
            endpoint,
            None,
            limits,
        )
        .expect("client");
        let mut stream = client.event_stream().await.expect("subscription opens");
        let envelope = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("drained event must not be lost")
            .expect("event result")
            .expect("drained event decodes");
        assert_eq!(envelope.kind, "server.connected");
        let failure = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("terminal failure follows the drained event")
            .expect("terminal result present")
            .expect_err("invalid UTF-8 line after the event");
        let repeated = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .expect("terminal error returns without waiting")
            .expect("terminal result present")
            .expect_err("same terminal failure kept");
        assert_eq!(repeated.message, failure.message);
    }

    #[tokio::test]
    async fn a_chunk_error_is_terminal_for_the_event_stream() {
        use tokio::io::AsyncReadExt;
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let address = listener.local_addr().expect("loopback address");
        tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut buffer = [0_u8; 2048];
                drop(socket.read(&mut buffer).await);
                // An invalid chunk size is a transport-level body error.
                drop(socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\nZZZ\r\n",
                    )
                    .await);
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        });
        let endpoint = ServerEndpoint::parse(
            &format!("http://{address}"),
            crate::endpoint::TransportSecurity::AllowPlaintext,
        )
        .expect("endpoint");
        let client = OpenCodeClient::new(
            ServerId::new(),
            ConnectionEpoch::INITIAL,
            endpoint,
            None,
            ClientLimits::default(),
        )
        .expect("client");
        let mut stream = client.event_stream().await.expect("subscription opens");
        let failure = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("chunk error must surface")
            .expect("chunk result present")
            .expect_err("broken chunked body");
        let repeated = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .expect("terminal error returns without re-polling the body")
            .expect("terminal result present")
            .expect_err("same terminal failure kept");
        assert_eq!(repeated.message, failure.message);
    }

    #[tokio::test]
    async fn last_event_id_is_exposed_and_sent_on_resume() {
        use tokio::io::AsyncReadExt;
        use tokio::io::AsyncWriteExt;

        // A resume id that is not a header value fails before any network.
        let client = client(ServerId::new(), ConnectionEpoch::INITIAL);
        let Err(error) = client.event_stream_after(Some("evt\r\nInjected: 1")).await else {
            panic!("newline in a resume id must be rejected");
        };
        assert_eq!(error.kind, ApiErrorKind::Decode);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let address = listener.local_addr().expect("loopback address");
        let (request_tx, request_rx) = tokio::sync::oneshot::channel::<String>();
        tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut buffer = [0_u8; 4096];
                let read = socket.read(&mut buffer).await.unwrap_or(0);
                drop(request_tx.send(String::from_utf8_lossy(&buffer[..read]).into_owned()));
                let payload =
                    "id: evt-42\ndata: {\"id\":\"evt_1\",\"type\":\"server.connected\",\"data\":{}}\n\n";
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\n\r\n{payload}",
                    payload.len()
                );
                drop(socket.write_all(response.as_bytes()).await);
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        });
        let endpoint = ServerEndpoint::parse(
            &format!("http://{address}"),
            crate::endpoint::TransportSecurity::AllowPlaintext,
        )
        .expect("endpoint");
        let client = OpenCodeClient::new(
            ServerId::new(),
            ConnectionEpoch::INITIAL,
            endpoint,
            None,
            ClientLimits::default(),
        )
        .expect("client");
        let mut stream = client
            .event_stream_after(Some("evt-41"))
            .await
            .expect("subscription opens");
        let request = request_rx.await.expect("request captured");
        assert!(
            request
                .to_ascii_lowercase()
                .contains("last-event-id: evt-41"),
            "resume header missing from request: {request}"
        );
        let envelope = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("event arrives")
            .expect("event result")
            .expect("event decodes");
        assert_eq!(envelope.kind, "server.connected");
        assert_eq!(stream.last_event_id(), Some("evt-42"));
    }

    #[tokio::test]
    async fn a_silent_event_stream_expires_as_clean_end() {
        use tokio::io::AsyncReadExt;
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let address = listener.local_addr().expect("loopback address");
        tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut buffer = [0_u8; 2048];
                drop(socket.read(&mut buffer).await);
                drop(socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n",
                    )
                    .await);
                // Hold the connection open and never send a chunk: the
                // wedged-but-open shape that used to block forever.
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        });
        let endpoint = ServerEndpoint::parse(
            &format!("http://{address}"),
            crate::endpoint::TransportSecurity::AllowPlaintext,
        )
        .expect("endpoint");
        let limits = ClientLimits {
            stream_idle_timeout: Duration::from_millis(100),
            ..ClientLimits::default()
        };
        let client = OpenCodeClient::new(
            ServerId::new(),
            ConnectionEpoch::INITIAL,
            endpoint,
            None,
            limits,
        )
        .expect("client");
        let mut stream = client.event_stream().await.expect("subscription opens");
        let first = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("idle expiry must not hang the pump");
        assert!(first.is_none(), "idle expiry is a clean stream end");
        let second = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("an expired stream stays ended");
        assert!(second.is_none(), "idle expiry is latched, not flaky");
    }

    #[tokio::test]
    async fn chunks_within_the_idle_budget_keep_the_event_stream_alive() {
        use tokio::io::AsyncReadExt;
        use tokio::io::AsyncWriteExt;

        fn chunk(payload: &str) -> String {
            format!("{:x}\r\n{payload}\r\n", payload.len())
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let address = listener.local_addr().expect("loopback address");
        tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut buffer = [0_u8; 2048];
                drop(socket.read(&mut buffer).await);
                drop(socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n",
                    )
                    .await);
                // Six heartbeats at 40ms intervals: each chunk resets the
                // 150ms idle budget, so the stream outlives the budget in
                // total without ever expiring.
                for _ in 0..6 {
                    drop(socket.write_all(chunk(": heartbeat\n\n").as_bytes()).await);
                    tokio::time::sleep(Duration::from_millis(40)).await;
                }
                let event =
                    "data: {\"id\":\"evt_1\",\"type\":\"server.connected\",\"data\":{}}\n\n";
                drop(socket.write_all(chunk(event).as_bytes()).await);
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        });
        let endpoint = ServerEndpoint::parse(
            &format!("http://{address}"),
            crate::endpoint::TransportSecurity::AllowPlaintext,
        )
        .expect("endpoint");
        let limits = ClientLimits {
            stream_idle_timeout: Duration::from_millis(150),
            ..ClientLimits::default()
        };
        let client = OpenCodeClient::new(
            ServerId::new(),
            ConnectionEpoch::INITIAL,
            endpoint,
            None,
            limits,
        )
        .expect("client");
        let mut stream = client.event_stream().await.expect("subscription opens");
        let envelope = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("a yielding stream must not be cut off")
            .expect("event result")
            .expect("event decodes");
        assert_eq!(envelope.kind, "server.connected");
    }

    #[test]
    fn a_revert_stage_body_threads_the_files_choice() {
        let boundary = MessageId::try_new("msg_1").expect("boundary");
        assert_eq!(
            revert_stage_body(&boundary, true),
            json!({"messageID": "msg_1", "files": true})
        );
        assert_eq!(
            revert_stage_body(&boundary, false),
            json!({"messageID": "msg_1", "files": false}),
            "a conversation-only stage must never be expressed as files: true"
        );
    }

    #[test]
    fn session_queries_are_encoded_as_documented() {
        let query = SessionQuery {
            limit: Some(20),
            order: Some(SessionOrder::Descending),
            directory: Some(LocationKey::try_new("/srv/repo").expect("directory")),
            parent: ParentFilter::Roots,
            archived: Some(false),
            ..SessionQuery::default()
        };

        let pairs = query.pairs();
        assert!(pairs.contains(&("limit", "20".into())));
        assert!(pairs.contains(&("order", "desc".into())));
        assert!(pairs.contains(&("parentID", "null".into())));
        assert!(pairs.contains(&("archived", "false".into())));
    }

    #[test]
    fn a_message_cursor_replaces_the_order_it_was_issued_with() {
        let query = MessageQuery {
            limit: Some(50),
            order: Some(SessionOrder::Descending),
            cursor: Some("cursor-2".into()),
            kind: None,
        };

        let pairs = query.pairs();
        assert!(pairs.contains(&("limit", "50".into())));
        assert!(pairs.contains(&("cursor", "cursor-2".into())));
        assert!(
            !pairs.iter().any(|(key, _)| *key == "order"),
            "the server rejects order together with cursor: {pairs:?}"
        );
    }

    #[test]
    fn remote_error_text_is_not_copied_into_diagnostics() {
        let client = client(ServerId::new(), ConnectionEpoch::INITIAL);
        let error = client.response_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            br#"{"_tag":"UnknownError","message":"prompt fragment: my password is hunter2 and token sk_live_abc123"}"#,
            Some(2500),
        );
        assert_eq!(error.retry_after_ms, Some(2500));
        assert_eq!(error.message, "server error");
        assert!(!error.message.contains("prompt fragment"));
        assert!(!error.message.contains("hunter2"));
    }

    #[test]
    fn prompt_draft_serializes_optional_fields_only_when_set() {
        // Drive the production builder `send_prompt` uses. Building a
        // json! value in the test body proved nothing about it: always
        // emitting `resume` (even as null) left the old test green.
        let draft = PromptDraft {
            text: "hello".into(),
            ..PromptDraft::default()
        };
        let body = prompt_body(&draft).expect("prompt body");

        assert_eq!(body, json!({ "text": "hello" }));
        for absent in ["resume", "delivery", "files", "agents"] {
            assert!(body.get(absent).is_none(), "{absent} must be omitted");
        }

        let resumed = PromptDraft {
            resume: Some(false),
            ..draft
        };
        let body = prompt_body(&resumed).expect("prompt body");
        assert_eq!(
            body.get("resume"),
            Some(&json!(false)),
            "an explicit false is set and must serialize"
        );
    }

    #[test]
    fn zero_client_limits_are_rejected_naming_the_field() {
        let endpoint = ServerEndpoint::parse(
            "https://example.test",
            crate::endpoint::TransportSecurity::TlsOnly,
        )
        .expect("endpoint");
        let zeroed = [
            (
                "connect_timeout",
                ClientLimits {
                    connect_timeout: Duration::ZERO,
                    ..ClientLimits::default()
                },
            ),
            (
                "request_timeout",
                ClientLimits {
                    request_timeout: Duration::ZERO,
                    ..ClientLimits::default()
                },
            ),
            (
                "max_json_bytes",
                ClientLimits {
                    max_json_bytes: 0,
                    ..ClientLimits::default()
                },
            ),
            (
                "max_error_bytes",
                ClientLimits {
                    max_error_bytes: 0,
                    ..ClientLimits::default()
                },
            ),
            (
                "sse_buffer_bytes",
                ClientLimits {
                    sse_buffer_bytes: 0,
                    ..ClientLimits::default()
                },
            ),
            (
                "sse_event_bytes",
                ClientLimits {
                    sse_event_bytes: 0,
                    ..ClientLimits::default()
                },
            ),
            (
                "stream_idle_timeout",
                ClientLimits {
                    stream_idle_timeout: Duration::ZERO,
                    ..ClientLimits::default()
                },
            ),
        ];
        for (field, limits) in zeroed {
            let error = OpenCodeClient::new(
                ServerId::new(),
                ConnectionEpoch::new(1),
                endpoint.clone(),
                None,
                limits,
            )
            .expect_err("zero limit must be rejected");
            assert!(
                error.message.contains(field),
                "error must name the offending field {field}: {}",
                error.message
            );
        }
    }

    #[tokio::test]
    async fn non_finite_idle_is_rejected_before_network() {
        let server = ServerId::new();
        let client = client(server, ConnectionEpoch::new(1));
        let target = OperationTarget::new(
            session(server),
            BindingRevision::new(1),
            ConnectionEpoch::new(1),
        );
        for idle in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let error = client
                .mark_viewed(&target, idle)
                .await
                .expect_err("non-finite idle");
            assert_eq!(error.wire_tag.as_deref(), Some("NonFiniteIdle"));
        }
    }

    #[tokio::test]
    async fn an_event_subscription_error_body_that_trickles_times_out() {
        use tokio::io::AsyncReadExt;
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let address = listener.local_addr().expect("loopback address");
        tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut buffer = [0_u8; 1024];
                drop(socket.read(&mut buffer).await);
                drop(socket
                    .write_all(
                        b"HTTP/1.1 500 Internal Server Error\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\n\r\n",
                    )
                    .await);
                loop {
                    if socket.write_all(b"1\r\nx\r\n").await.is_err() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        });
        let endpoint = ServerEndpoint::parse(
            &format!("http://{address}"),
            crate::endpoint::TransportSecurity::AllowPlaintext,
        )
        .expect("endpoint");
        let limits = ClientLimits {
            request_timeout: Duration::from_millis(200),
            ..ClientLimits::default()
        };
        let client = OpenCodeClient::new(
            ServerId::new(),
            ConnectionEpoch::INITIAL,
            endpoint,
            None,
            limits,
        )
        .expect("client");
        let result = tokio::time::timeout(Duration::from_secs(5), client.event_stream())
            .await
            .expect("subscription must not hang on a trickling error body");
        let Err(error) = result else {
            panic!("a trickling 500 was accepted");
        };
        assert_eq!(error.kind, ApiErrorKind::Timeout);
    }

    #[tokio::test]
    async fn an_oversize_success_acknowledgement_is_still_success() {
        use tokio::io::AsyncReadExt;
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let address = listener.local_addr().expect("loopback address");
        tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut buffer = [0_u8; 1024];
                drop(socket.read(&mut buffer).await);
                let body = vec![b'x'; 4096];
                drop(socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 4096\r\n\r\n",
                    )
                    .await);
                drop(socket.write_all(&body).await);
            }
        });
        let server = ServerId::new();
        let endpoint = ServerEndpoint::parse(
            &format!("http://{address}"),
            crate::endpoint::TransportSecurity::AllowPlaintext,
        )
        .expect("endpoint");
        let limits = ClientLimits {
            max_json_bytes: 1024,
            ..ClientLimits::default()
        };
        let client = OpenCodeClient::new(server, ConnectionEpoch::new(1), endpoint, None, limits)
            .expect("client");
        let target = OperationTarget::new(
            session(server),
            BindingRevision::new(1),
            ConnectionEpoch::new(1),
        );

        client
            .mark_viewed(&target, 1.0)
            .await
            .expect("an oversize ack body is a dropped connection, not a failed mutation");
    }
    #[test]
    fn new_session_omits_an_absent_model_variant() {
        let new = NewSession {
            agent: None,
            directory: LocationKey::try_new("/srv/repo").expect("directory"),
            model: Some(ModelRef {
                id: "longcat-2.5-free".into(),
                provider_id: "opencode-go".into(),
                variant: None,
            }),
            title: None,
        };
        let body = new_session_body(&new);
        let model = &body["model"];

        assert_eq!(model["id"], "longcat-2.5-free");
        assert_eq!(model["providerID"], "opencode-go");
        // A live server rejects `"variant": null`; the key must be absent.
        assert!(model.get("variant").is_none());
        assert!(body.get("title").is_none());
        assert_eq!(body["location"]["directory"], "/srv/repo");

        let with_variant = NewSession {
            agent: None,
            model: Some(ModelRef {
                variant: Some("high".into()),
                ..new.model.expect("model")
            }),
            ..new
        };
        assert_eq!(new_session_body(&with_variant)["model"]["variant"], "high");
    }
}
