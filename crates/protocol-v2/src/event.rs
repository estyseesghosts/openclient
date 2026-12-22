use identity::MessageId;
use identity::PermissionId;
use identity::ProjectId;
use identity::SessionId;
use identity::ToolCallId;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde::Serialize;

use crate::compaction::CompactionReason;
use crate::error::DecodeError;
use crate::error::StructuredError;
use crate::goal::GoalState;
use crate::goal::GOAL_CHANGED_EVENT;
use crate::interaction::FormAnswer;
use crate::interaction::FormInfo;
use crate::interaction::PermissionReply;
use crate::interaction::PermissionRequest;
use crate::location::LocationRef;
use crate::message::ShellOutput;
use crate::message::ToolContent;
use crate::revert::RevertState;
use crate::session::ModelRef;
use crate::session::TokenUsage;
use crate::shell::ShellInfo;

/// Durable sequence metadata attached to some events.
///
/// Its presence is an optimization for the experimental log, not a
/// durability guarantee for `/api/event`; missed events still require
/// reconciliation (`docs/opencode/server-api.md`).
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct DurableEventInfo {
    /// Aggregate identity chosen by the server.
    #[serde(rename = "aggregateID")]
    pub aggregate_id: String,
    /// Per-aggregate sequence number.
    pub seq: u64,
    /// Event version.
    #[serde(default)]
    pub version: serde_json::Value,
}

/// One `GET /api/event` frame.
///
/// The envelope is deliberately lossless: `data` stays raw so an unknown or
/// malformed known event can be reported and reconciled without dropping the
/// stream. Typed decoding is opt-in through [`EventEnvelope::decode`].
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct EventEnvelope {
    /// Server event identifier.
    pub id: String,
    /// Server timestamp, when provided.
    #[serde(default)]
    pub created: Option<f64>,
    /// Event kind string, e.g. `session.text.delta`.
    #[serde(rename = "type")]
    pub kind: String,
    /// Event location, when the event is location-scoped.
    #[serde(default)]
    pub location: Option<LocationRef>,
    /// Durable sequence metadata, when provided.
    #[serde(default)]
    pub durable: Option<DurableEventInfo>,
    /// Event metadata, retained for diagnostics.
    #[serde(default)]
    pub metadata: Option<serde_json::Value>,
    /// Raw event payload.
    #[serde(default)]
    pub data: serde_json::Value,
}

impl EventEnvelope {
    /// Decodes a known event family.
    ///
    /// Unknown kinds return [`DecodedEvent::Unknown`]. A kind this build knows
    /// but whose payload does not match the pinned schema returns an error so
    /// the caller can schedule an authoritative refresh instead of applying a
    /// partial mutation.
    ///
    /// # Errors
    ///
    /// Returns [`DecodeError`] when the payload of a known kind does not match the
    /// pinned schema.
    pub fn decode(&self) -> Result<DecodedEvent, DecodeError> {
        match self.kind.as_str() {
            "server.connected" => Ok(DecodedEvent::ServerConnected),
            "session.created" => {
                let data: SessionCreatedData = self.data()?;
                Ok(DecodedEvent::SessionCreated {
                    session_id: data.session_id,
                    project_id: data.project_id,
                    location: data.location,
                    parent_id: data.parent_id,
                    title: data.title,
                    agent: data.agent,
                    model: data.model,
                })
            }
            "session.moved" => {
                let data: SessionMovedData = self.data()?;
                Ok(DecodedEvent::SessionMoved {
                    session_id: data.session_id,
                    project_id: data.project_id,
                    location: data.location,
                    subpath: data.subpath,
                })
            }
            "session.deleted" => Ok(DecodedEvent::SessionDeleted {
                session_id: self.session_only()?,
            }),
            "session.archived" => Ok(DecodedEvent::SessionArchived {
                session_id: self.session_only()?,
            }),
            "session.unarchived" => Ok(DecodedEvent::SessionUnarchived {
                session_id: self.session_only()?,
            }),
            "session.renamed" => {
                let data: SessionRenamedData = self.data()?;
                Ok(DecodedEvent::SessionRenamed {
                    session_id: data.session_id,
                    title: data.title,
                })
            }
            "session.idle" => Ok(DecodedEvent::SessionIdle {
                session_id: self.session_only()?,
            }),
            "session.status" => {
                let data: SessionStatusData = self.data()?;
                Ok(DecodedEvent::SessionStatus {
                    session_id: data.session_id,
                    status: data.status,
                })
            }
            "session.execution.started" => Ok(DecodedEvent::SessionExecution {
                session_id: self.session_only()?,
                phase: ExecutionPhase::Started,
            }),
            "session.execution.succeeded" => Ok(DecodedEvent::SessionExecution {
                session_id: self.session_only()?,
                phase: ExecutionPhase::Succeeded,
            }),
            "session.execution.failed" => Ok(DecodedEvent::SessionExecution {
                session_id: self.session_only()?,
                phase: ExecutionPhase::Failed,
            }),
            "session.execution.interrupted" => Ok(DecodedEvent::SessionExecution {
                session_id: self.session_only()?,
                phase: ExecutionPhase::Interrupted,
            }),
            "session.text.started" => {
                let data: PartOrdinalData = self.data()?;
                Ok(DecodedEvent::TextStarted {
                    session_id: data.session_id,
                    message_id: data.assistant_message_id,
                    ordinal: data.ordinal,
                })
            }
            "session.text.delta" => {
                let data: TextDeltaData = self.data()?;
                Ok(DecodedEvent::TextDelta {
                    session_id: data.session_id,
                    message_id: data.assistant_message_id,
                    ordinal: data.ordinal,
                    delta: data.delta,
                })
            }
            "session.text.ended" => {
                let data: TextEndedData = self.data()?;
                Ok(DecodedEvent::TextEnded {
                    session_id: data.session_id,
                    message_id: data.assistant_message_id,
                    ordinal: data.ordinal,
                    text: data.text,
                })
            }
            "session.reasoning.started" => {
                let data: PartOrdinalData = self.data()?;
                Ok(DecodedEvent::ReasoningStarted {
                    session_id: data.session_id,
                    message_id: data.assistant_message_id,
                    ordinal: data.ordinal,
                })
            }
            "session.reasoning.delta" => {
                let data: TextDeltaData = self.data()?;
                Ok(DecodedEvent::ReasoningDelta {
                    session_id: data.session_id,
                    message_id: data.assistant_message_id,
                    ordinal: data.ordinal,
                    delta: data.delta,
                })
            }
            "session.reasoning.ended" => {
                let data: TextEndedData = self.data()?;
                Ok(DecodedEvent::ReasoningEnded {
                    session_id: data.session_id,
                    message_id: data.assistant_message_id,
                    ordinal: data.ordinal,
                    text: data.text,
                })
            }
            "session.tool.input.started" => {
                let data: ToolInputStartedData = self.data()?;
                Ok(DecodedEvent::ToolInputStarted {
                    session_id: data.session_id,
                    message_id: data.assistant_message_id,
                    tool_call_id: data.id,
                    name: data.name,
                })
            }
            "session.tool.input.delta" => {
                let data: ToolInputDeltaData = self.data()?;
                Ok(DecodedEvent::ToolInputDelta {
                    session_id: data.session_id,
                    message_id: data.assistant_message_id,
                    tool_call_id: data.id,
                    delta: data.delta,
                })
            }
            "session.tool.input.ended" => {
                let data: ToolInputEndedData = self.data()?;
                Ok(DecodedEvent::ToolInputEnded {
                    session_id: data.session_id,
                    message_id: data.assistant_message_id,
                    tool_call_id: data.id,
                    text: data.text,
                })
            }
            "session.tool.called" => {
                let data: ToolCalledData = self.data()?;
                Ok(DecodedEvent::ToolCalled {
                    session_id: data.session_id,
                    message_id: data.assistant_message_id,
                    tool_call_id: data.id,
                    input: data.input,
                    executed: data.executed,
                })
            }
            "session.tool.progress" => {
                let data: ToolProgressData = self.data()?;
                Ok(DecodedEvent::ToolProgress {
                    session_id: data.session_id,
                    message_id: data.assistant_message_id,
                    tool_call_id: data.id,
                    metadata: data.metadata,
                })
            }
            "session.tool.success" => {
                let data: ToolSucceededData = self.data()?;
                Ok(DecodedEvent::ToolSucceeded {
                    session_id: data.session_id,
                    message_id: data.assistant_message_id,
                    tool_call_id: data.id,
                    content: data.content,
                    executed: data.executed,
                })
            }
            "session.tool.failed" => {
                let data: ToolFailedData = self.data()?;
                Ok(DecodedEvent::ToolFailed {
                    session_id: data.session_id,
                    message_id: data.assistant_message_id,
                    tool_call_id: data.id,
                    error: data.error,
                    content: data.content,
                    executed: data.executed,
                })
            }
            "session.inbox.enqueued" => {
                let data: InboxEnqueuedData = self.data()?;
                Ok(DecodedEvent::InboxEnqueued {
                    session_id: data.session_id,
                    inbox_id: data.inbox_id,
                    item: data.item,
                })
            }
            "session.inbox.delivered" => {
                let data: InboxIdData = self.data()?;
                Ok(DecodedEvent::InboxDelivered {
                    session_id: data.session_id,
                    inbox_id: data.inbox_id,
                })
            }
            "session.inbox.cancelled" => {
                let data: InboxIdData = self.data()?;
                Ok(DecodedEvent::InboxCancelled {
                    session_id: data.session_id,
                    inbox_id: data.inbox_id,
                })
            }
            "session.inbox.delivery.changed" => {
                let data: InboxDeliveryData = self.data()?;
                Ok(DecodedEvent::InboxDeliveryChanged {
                    session_id: data.session_id,
                    inbox_id: data.inbox_id,
                    delivery: data.delivery,
                })
            }
            "permission.asked" => {
                let request: PermissionRequest = self.data()?;
                Ok(DecodedEvent::PermissionAsked { request })
            }
            "permission.replied" => {
                let data: PermissionRepliedData = self.data()?;
                Ok(DecodedEvent::PermissionReplied {
                    session_id: data.session_id,
                    request_id: data.request_id,
                    reply: data.reply,
                })
            }
            "form.created" => {
                let data: FormCreatedData = self.data()?;
                Ok(DecodedEvent::FormCreated { form: data.form })
            }
            "form.replied" => {
                let data: FormRepliedData = self.data()?;
                Ok(DecodedEvent::FormReplied {
                    session_id: data.session_id,
                    form_id: data.id,
                    answer: data.answer,
                })
            }
            "form.cancelled" => {
                let data: FormCancelledData = self.data()?;
                Ok(DecodedEvent::FormCancelled {
                    session_id: data.session_id,
                    form_id: data.id,
                })
            }
            "session.compaction.started" => {
                let data: CompactionStartedData = self.data()?;
                Ok(DecodedEvent::CompactionStarted {
                    session_id: data.session_id,
                    reason: data.reason,
                    input_id: data.input_id,
                })
            }
            "session.compaction.delta" => {
                let data: CompactionDeltaData = self.data()?;
                Ok(DecodedEvent::CompactionDelta {
                    session_id: data.session_id,
                    text: data.text,
                })
            }
            "session.message.content.updated" => {
                let data: MessageContentUpdatedData = self.data()?;
                Ok(DecodedEvent::MessageContentUpdated {
                    session_id: data.session_id,
                    message_id: data.message_id,
                })
            }
            "session.compaction.ended" => {
                let data: CompactionEndedData = self.data()?;
                Ok(DecodedEvent::CompactionEnded {
                    session_id: data.session_id,
                    reason: data.reason,
                    text: data.text,
                    cost: data.cost,
                    tokens: data.tokens,
                })
            }
            "session.compaction.failed" => {
                let data: CompactionFailedData = self.data()?;
                Ok(DecodedEvent::CompactionFailed {
                    session_id: data.session_id,
                    reason: data.reason,
                    error: data.error,
                    input_id: data.input_id,
                    cost: data.cost,
                    tokens: data.tokens,
                })
            }
            "session.shell.started" => {
                let data: ShellStartedData = self.data()?;
                Ok(DecodedEvent::ShellStarted {
                    session_id: data.session_id,
                    shell: data.shell,
                })
            }
            "session.shell.ended" => {
                let data: ShellEndedData = self.data()?;
                Ok(DecodedEvent::ShellEnded {
                    session_id: data.session_id,
                    shell: data.shell,
                    output: data.output,
                })
            }
            "session.revert.staged" => {
                let data: RevertStagedData = self.data()?;
                Ok(DecodedEvent::RevertStaged {
                    session_id: data.session_id,
                    revert: data.revert,
                })
            }
            "session.revert.cleared" => Ok(DecodedEvent::RevertCleared {
                session_id: self.session_only()?,
            }),
            "session.revert.committed" => {
                let data: RevertCommittedData = self.data()?;
                Ok(DecodedEvent::RevertCommitted {
                    session_id: data.session_id,
                    to: data.to,
                })
            }
            "session.agent.selected" => {
                let data: AgentSelectedData = self.data()?;
                Ok(DecodedEvent::AgentSelected {
                    session_id: data.session_id,
                    agent: data.agent,
                    previous: data.previous,
                })
            }
            "session.model.selected" => {
                let data: ModelSelectedData = self.data()?;
                Ok(DecodedEvent::ModelSelected {
                    session_id: data.session_id,
                    model: data.model,
                    previous: data.previous,
                })
            }
            "session.retry.scheduled" => {
                let data: RetryScheduledData = self.data()?;
                Ok(DecodedEvent::RetryScheduled {
                    session_id: data.session_id,
                    message_id: data.assistant_message_id,
                    attempt: data.attempt,
                    at: data.at,
                    error: data.error,
                })
            }
            "session.step.started" => {
                let data: StepStartedData = self.data()?;
                Ok(DecodedEvent::StepStarted {
                    session_id: data.session_id,
                    message_id: data.assistant_message_id,
                    agent: data.agent,
                    model: data.model,
                    started: data.started,
                })
            }
            "session.step.ended" => {
                let data: StepEndedData = self.data()?;
                Ok(DecodedEvent::StepEnded {
                    session_id: data.session_id,
                    message_id: data.assistant_message_id,
                    finish: data.finish,
                    cost: data.cost,
                    tokens: data.tokens,
                })
            }
            "session.step.failed" => {
                let data: StepFailedData = self.data()?;
                Ok(DecodedEvent::StepFailed {
                    session_id: data.session_id,
                    message_id: data.assistant_message_id,
                    error: data.error,
                })
            }
            "session.step.streamed" => {
                let data: StepStreamedData = self.data()?;
                Ok(DecodedEvent::StepStreamed {
                    session_id: data.session_id,
                    message_id: data.assistant_message_id,
                })
            }
            "session.step.first-token" => {
                let data: StepStreamedData = self.data()?;
                Ok(DecodedEvent::StepFirstToken {
                    session_id: data.session_id,
                    message_id: data.assistant_message_id,
                })
            }
            "session.usage.updated" => {
                let data: UsageUpdatedData = self.data()?;
                Ok(DecodedEvent::UsageUpdated {
                    session_id: data.session_id,
                    cost: data.cost,
                    tokens: data.tokens,
                })
            }
            GOAL_CHANGED_EVENT => {
                let data: GoalChangedData = self.data()?;
                Ok(DecodedEvent::GoalChanged {
                    session_id: data.session_id,
                    goal: data.goal,
                })
            }
            // Pinned session-scoped changes with no field-by-field
            // interpretation here. Decoding the session id (instead of
            // falling through to Unknown) lets the translator reload
            // that session, so a fork made elsewhere, a synthetic
            // message, or a permission-rule change does not sit stale
            // until an unrelated reload.
            "session.forked"
            | "session.metadata.updated"
            | "session.permissions"
            | "session.synthetic"
            | "session.skill.activated"
            | "session.usage.recorded"
            | "session.instructions.updated"
            | "session.viewed" => Ok(DecodedEvent::SessionChanged {
                session_id: self.session_only()?,
                kind: self.kind.clone(),
            }),
            // Post-pin: shape unpinned, so a payload without a session
            // id stays Unknown rather than becoming a decode error.
            "session.tool.durable" => match self.session_only() {
                Ok(session_id) => Ok(DecodedEvent::SessionChanged {
                    session_id,
                    kind: self.kind.clone(),
                }),
                Err(_) => Ok(DecodedEvent::Unknown {
                    kind: self.kind.clone(),
                }),
            },
            // Server catalogs change outside any session. Model, agent and
            // command catalogs are re-read by their own capability; the rest
            // are retained as a kind this build does not refresh so the
            // change is not silently dropped.
            "model.updated" | "models-dev.refreshed" => Ok(DecodedEvent::CatalogChanged {
                kind: CatalogChangeKind::Models,
                server: None,
            }),
            "agent.updated" => Ok(DecodedEvent::CatalogChanged {
                kind: CatalogChangeKind::Agents,
                server: None,
            }),
            "command.updated" => Ok(DecodedEvent::CatalogChanged {
                kind: CatalogChangeKind::Commands,
                server: None,
            }),
            // Post-pin: shape unpinned, so a payload without a named server
            // stays Unknown rather than becoming a decode error.
            "mcp.status.changed" | "mcp.resources.changed" => match self.data::<McpServerData>() {
                Ok(data) => Ok(DecodedEvent::CatalogChanged {
                    kind: CatalogChangeKind::Mcp,
                    server: Some(data.server),
                }),
                Err(_) => Ok(DecodedEvent::Unknown {
                    kind: self.kind.clone(),
                }),
            },
            "skill.updated" => Ok(DecodedEvent::CatalogChanged {
                kind: CatalogChangeKind::Skills,
                server: None,
            }),
            "provider.updated"
            | "project.updated"
            | "experimental.job.updated"
            | "config.updated"
            | "credential.updated"
            | "worktree.updated"
            | "worktree.resolved"
            | "vcs.branch.updated" => Ok(DecodedEvent::CatalogChanged {
                kind: CatalogChangeKind::Other(self.kind.clone()),
                server: None,
            }),
            "location.shutdown" => Ok(DecodedEvent::LocationShutdown),
            "filesystem.changed" => Ok(DecodedEvent::FilesystemChanged),
            // Pinned kinds whose surfaces this client does not present
            // (terminal sessions, TUI, installation and plugin notices).
            // They are known, so they must not be reported as unknown;
            // they change no client state.
            "credential.switched"
            | "integration.updated"
            | "reference.updated"
            | "plugin.updated"
            | "pty.created"
            | "pty.updated"
            | "pty.exited"
            | "pty.deleted"
            | "persistent-pty.added"
            | "persistent-pty.removed"
            | "persistent-pty.updated"
            | "shell.created"
            | "shell.exited"
            | "shell.deleted"
            | "websearch.updated"
            | "experimental.push.updated"
            | "artifact.updated"
            | "tui.prompt.append"
            | "tui.command.execute"
            | "tui.toast.show"
            | "tui.session.select"
            | "installation.updated"
            | "installation.update-available"
            | "experimental.mcp.event" => Ok(DecodedEvent::Ignored {
                kind: self.kind.clone(),
            }),
            _ => Ok(DecodedEvent::Unknown {
                kind: self.kind.clone(),
            }),
        }
    }

    fn data<T>(&self) -> Result<T, DecodeError>
    where
        T: DeserializeOwned,
    {
        T::deserialize(&self.data).map_err(|error| DecodeError::Field {
            field: self.kind.clone(),
            reason: error.to_string(),
        })
    }

    fn session_only(&self) -> Result<SessionId, DecodeError> {
        self.data::<SessionOnlyData>().map(|data| data.session_id)
    }
}

/// The server catalog a [`DecodedEvent::CatalogChanged`] names.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CatalogChangeKind {
    /// The chat model catalog.
    Models,
    /// The agent catalog.
    Agents,
    /// The named-command catalog.
    Commands,
    /// The MCP server catalog. `mcp.resources.changed` shares this kind
    /// today: no consumer caches the resource catalog separately yet.
    Mcp,
    /// The per-location skill catalog.
    Skills,
    /// A catalog-shaped event this build does not refresh. The string is the
    /// server's event kind, retained for diagnostics.
    Other(String),
}

/// A decoded event this client understands.
///
/// Deliberate exception to the `#[non_exhaustive]` policy: the variant
/// set is closed by the pinned schema, and consumers match it
/// exhaustively. `#[non_exhaustive]` would force wildcard arms that
/// silently drop future variants instead of failing to compile until
/// they are handled. New variants arrive only with a new pin, which
/// is where the exhaustive matches get updated.
#[derive(Clone, Debug, PartialEq)]
pub enum DecodedEvent {
    /// The initial event on a fresh SSE subscription.
    ServerConnected,
    /// A session was created at a location.
    SessionCreated {
        /// New session.
        session_id: SessionId,
        /// Project identifier.
        project_id: ProjectId,
        /// Location binding.
        location: LocationRef,
        /// Parent session for a subagent session.
        parent_id: Option<SessionId>,
        /// Initial title.
        title: Option<String>,
        /// Selected agent.
        agent: Option<String>,
        /// Selected model.
        model: Option<ModelRef>,
    },
    /// A session moved to a new project/location binding.
    SessionMoved {
        /// Session identity, preserved across the move.
        session_id: SessionId,
        /// New project identifier.
        project_id: ProjectId,
        /// New location binding.
        location: LocationRef,
        /// New subpath.
        subpath: Option<String>,
    },
    /// A session was deleted.
    SessionDeleted {
        /// Deleted session.
        session_id: SessionId,
    },
    /// A session was archived.
    SessionArchived {
        /// Archived session.
        session_id: SessionId,
    },
    /// A session was unarchived.
    SessionUnarchived {
        /// Unarchived session.
        session_id: SessionId,
    },
    /// A session title changed.
    SessionRenamed {
        /// Session identity.
        session_id: SessionId,
        /// New title.
        title: String,
    },
    /// The session's turn ended.
    SessionIdle {
        /// Session identity.
        session_id: SessionId,
    },
    /// Session execution status changed.
    SessionStatus {
        /// Session identity.
        session_id: SessionId,
        /// New status.
        status: SessionStatus,
    },
    /// Execution lifecycle changed.
    SessionExecution {
        /// Session identity.
        session_id: SessionId,
        /// Lifecycle phase.
        phase: ExecutionPhase,
    },
    /// Assistant text part started.
    TextStarted {
        /// Owning session.
        session_id: SessionId,
        /// Owning assistant message.
        message_id: MessageId,
        /// Content ordinal within the message.
        ordinal: u64,
    },
    /// Assistant text delta.
    TextDelta {
        /// Owning session.
        session_id: SessionId,
        /// Owning assistant message.
        message_id: MessageId,
        /// Content ordinal within the message.
        ordinal: u64,
        /// Incremental text.
        delta: String,
    },
    /// Assistant text part ended with authoritative text.
    TextEnded {
        /// Owning session.
        session_id: SessionId,
        /// Owning assistant message.
        message_id: MessageId,
        /// Content ordinal within the message.
        ordinal: u64,
        /// Authoritative full text for the part.
        text: String,
    },
    /// Reasoning part started.
    ReasoningStarted {
        /// Owning session.
        session_id: SessionId,
        /// Owning assistant message.
        message_id: MessageId,
        /// Content ordinal within the message.
        ordinal: u64,
    },
    /// Reasoning delta.
    ReasoningDelta {
        /// Owning session.
        session_id: SessionId,
        /// Owning assistant message.
        message_id: MessageId,
        /// Content ordinal within the message.
        ordinal: u64,
        /// Incremental text.
        delta: String,
    },
    /// Reasoning part ended with authoritative text.
    ReasoningEnded {
        /// Owning session.
        session_id: SessionId,
        /// Owning assistant message.
        message_id: MessageId,
        /// Content ordinal within the message.
        ordinal: u64,
        /// Authoritative full text for the part.
        text: String,
    },
    /// Tool input started streaming.
    ToolInputStarted {
        /// Owning session.
        session_id: SessionId,
        /// Owning assistant message.
        message_id: MessageId,
        /// Tool call identifier.
        tool_call_id: ToolCallId,
        /// Tool name.
        name: String,
    },
    /// Tool input delta.
    ToolInputDelta {
        /// Owning session.
        session_id: SessionId,
        /// Owning assistant message.
        message_id: MessageId,
        /// Tool call identifier.
        tool_call_id: ToolCallId,
        /// Incremental argument text.
        delta: String,
    },
    /// Tool input ended with authoritative argument text.
    ToolInputEnded {
        /// Owning session.
        session_id: SessionId,
        /// Owning assistant message.
        message_id: MessageId,
        /// Tool call identifier.
        tool_call_id: ToolCallId,
        /// Authoritative argument text.
        text: String,
    },
    /// Tool was called with parsed arguments.
    ToolCalled {
        /// Owning session.
        session_id: SessionId,
        /// Owning assistant message.
        message_id: MessageId,
        /// Tool call identifier.
        tool_call_id: ToolCallId,
        /// Parsed arguments.
        input: serde_json::Value,
        /// Whether the server executed it.
        executed: bool,
    },
    /// Tool reported progress.
    ToolProgress {
        /// Owning session.
        session_id: SessionId,
        /// Owning assistant message.
        message_id: MessageId,
        /// Tool call identifier.
        tool_call_id: ToolCallId,
        /// Progress metadata.
        metadata: serde_json::Value,
    },
    /// Tool completed successfully.
    ToolSucceeded {
        /// Owning session.
        session_id: SessionId,
        /// Owning assistant message.
        message_id: MessageId,
        /// Tool call identifier.
        tool_call_id: ToolCallId,
        /// Bounded result content.
        content: Vec<ToolContent>,
        /// Whether the server executed it.
        executed: bool,
    },
    /// Tool failed.
    ToolFailed {
        /// Owning session.
        session_id: SessionId,
        /// Owning assistant message.
        message_id: MessageId,
        /// Tool call identifier.
        tool_call_id: ToolCallId,
        /// Structured failure.
        error: StructuredError,
        /// Bounded result content.
        content: Vec<ToolContent>,
        /// Whether the server executed it.
        executed: bool,
    },
    /// Durable input was enqueued.
    InboxEnqueued {
        /// Owning session.
        session_id: SessionId,
        /// Inbox item identifier.
        inbox_id: MessageId,
        /// Raw item, retained until authoritative reconciliation.
        item: serde_json::Value,
    },
    /// Durable input was delivered.
    InboxDelivered {
        /// Owning session.
        session_id: SessionId,
        /// Inbox item identifier.
        inbox_id: MessageId,
    },
    /// Durable input was cancelled.
    InboxCancelled {
        /// Owning session.
        session_id: SessionId,
        /// Inbox item identifier.
        inbox_id: MessageId,
    },
    /// Durable input delivery mode changed.
    InboxDeliveryChanged {
        /// Owning session.
        session_id: SessionId,
        /// Inbox item identifier.
        inbox_id: MessageId,
        /// New delivery mode.
        delivery: String,
    },
    /// A permission request was asked.
    PermissionAsked {
        /// Owning request.
        request: PermissionRequest,
    },
    /// A permission request was answered elsewhere.
    PermissionReplied {
        /// Owning session.
        session_id: SessionId,
        /// Request identifier.
        request_id: PermissionId,
        /// Reply.
        reply: PermissionReply,
    },
    /// A form was created.
    FormCreated {
        /// Owning form.
        form: FormInfo,
    },
    /// A form was answered.
    FormReplied {
        /// Owning session.
        session_id: SessionId,
        /// Form identifier.
        form_id: identity::FormId,
        /// Answer body.
        answer: FormAnswer,
    },
    /// A form was cancelled.
    FormCancelled {
        /// Owning session.
        session_id: SessionId,
        /// Form identifier.
        form_id: identity::FormId,
    },
    /// A compaction began.
    CompactionStarted {
        /// Owning session.
        session_id: SessionId,
        /// What requested it.
        reason: CompactionReason,
        /// Inbox item it came from, when requested.
        input_id: Option<MessageId>,
    },
    /// Summary text streamed. Ephemeral on the server.
    CompactionDelta {
        /// Owning session.
        session_id: SessionId,
        /// Incremental summary text.
        text: String,
    },
    /// A message's content was replaced after the fact (replay-only on the server).
    MessageContentUpdated {
        /// Owning session.
        session_id: SessionId,
        /// The message whose content changed.
        message_id: MessageId,
    },
    /// A compaction replaced the context.
    CompactionEnded {
        /// Owning session.
        session_id: SessionId,
        /// What requested it.
        reason: CompactionReason,
        /// Authoritative summary.
        text: String,
        /// Cost of the compaction request.
        cost: Option<f64>,
        /// Usage of the compaction request.
        tokens: Option<TokenUsage>,
    },
    /// A compaction failed.
    CompactionFailed {
        /// Owning session.
        session_id: SessionId,
        /// What requested it.
        reason: CompactionReason,
        /// Server failure.
        error: StructuredError,
        /// Inbox item it came from, when requested.
        input_id: Option<MessageId>,
        /// Cost of the compaction request.
        cost: Option<f64>,
        /// Usage of the compaction request.
        tokens: Option<TokenUsage>,
    },
    /// A session shell command started.
    ShellStarted {
        /// Owning session.
        session_id: SessionId,
        /// Process record.
        shell: ShellInfo,
    },
    /// A session shell command ended.
    ShellEnded {
        /// Owning session.
        session_id: SessionId,
        /// Final process record.
        shell: ShellInfo,
        /// Bounded output.
        output: ShellOutput,
    },
    /// A revert boundary was staged or moved.
    RevertStaged {
        /// Owning session.
        session_id: SessionId,
        /// Staged state.
        revert: RevertState,
    },
    /// A staged revert was cleared.
    RevertCleared {
        /// Owning session.
        session_id: SessionId,
    },
    /// A staged revert was committed.
    RevertCommitted {
        /// Owning session.
        session_id: SessionId,
        /// Committed boundary.
        to: MessageId,
    },
    /// The session's agent was switched, here or elsewhere.
    AgentSelected {
        /// Owning session.
        session_id: SessionId,
        /// Newly selected agent.
        agent: String,
        /// Previously selected agent, when reported.
        previous: Option<String>,
    },
    /// The session's model was switched, here or elsewhere.
    ModelSelected {
        /// Owning session.
        session_id: SessionId,
        /// Newly selected model.
        model: ModelRef,
        /// Previously selected model, when reported.
        previous: Option<ModelRef>,
    },
    /// A provider failure scheduled a retry of the step.
    RetryScheduled {
        /// Owning session.
        session_id: SessionId,
        /// Owning assistant message.
        message_id: MessageId,
        /// Attempt number.
        attempt: u64,
        /// Millisecond timestamp of the next attempt.
        at: u64,
        /// Structured failure behind the retry.
        error: StructuredError,
    },
    /// A model step started.
    StepStarted {
        /// Owning session.
        session_id: SessionId,
        /// Owning assistant message.
        message_id: MessageId,
        /// Agent running the step.
        agent: String,
        /// Model running the step.
        model: ModelRef,
        /// Step start timestamp, when reported.
        started: Option<u64>,
    },
    /// A model step ended.
    StepEnded {
        /// Owning session.
        session_id: SessionId,
        /// Owning assistant message.
        message_id: MessageId,
        /// Finish reason as reported (stop, length, tool-calls, ...).
        finish: String,
        /// Cost of the step.
        cost: Option<f64>,
        /// Usage of the step.
        tokens: Option<TokenUsage>,
    },
    /// A model step failed.
    StepFailed {
        /// Owning session.
        session_id: SessionId,
        /// Owning assistant message.
        message_id: MessageId,
        /// Structured failure.
        error: StructuredError,
    },
    /// A model step streamed output.
    StepStreamed {
        /// Owning session.
        session_id: SessionId,
        /// Owning assistant message.
        message_id: MessageId,
    },
    /// A model step produced its first token.
    StepFirstToken {
        /// Owning session.
        session_id: SessionId,
        /// Owning assistant message.
        message_id: MessageId,
    },
    /// Lifetime session usage changed.
    UsageUpdated {
        /// Owning session.
        session_id: SessionId,
        /// Lifetime cost.
        cost: f64,
        /// Lifetime tokens.
        tokens: TokenUsage,
    },
    /// A pinned session-scoped change this client does not apply
    /// field-by-field (fork, metadata, permissions, synthetic
    /// message, skill activation, recorded usage, instructions,
    /// viewed, or message-content update). The owning session is
    /// carried so the translator can reload it authoritatively.
    SessionChanged {
        /// Owning session.
        session_id: SessionId,
        /// Server event kind, retained for diagnostics.
        kind: String,
    },
    /// The native goal changed.
    GoalChanged {
        /// Owning session.
        session_id: SessionId,
        /// New goal, or `None` when cleared.
        goal: Option<GoalState>,
    },
    /// A server catalog changed outside any session. The owner re-reads just
    /// that catalog instead of reloading all server state.
    CatalogChanged {
        /// Which catalog changed.
        kind: CatalogChangeKind,
        /// MCP server name, when the event names one.
        server: Option<String>,
    },
    /// A server location shut down; affected state must be reconciled.
    LocationShutdown,
    /// Files changed on the server; caches may need invalidation.
    FilesystemChanged,
    /// A pinned kind this client knows exists and deliberately ignores:
    /// terminal, TUI and other UI-only surfaces it does not present. It
    /// changes no client state and must not be reported as unknown.
    Ignored {
        /// Server event kind.
        kind: String,
    },
    /// A kind this build does not interpret. It is retained, never applied.
    Unknown {
        /// Server event kind.
        kind: String,
    },
}

/// Execution lifecycle phase.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExecutionPhase {
    /// Execution began.
    Started,
    /// Execution succeeded.
    Succeeded,
    /// Execution failed.
    Failed,
    /// Execution was interrupted.
    Interrupted,
}

/// Session execution status.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum SessionStatus {
    /// No active execution.
    Idle,
    /// The server is running the session.
    Busy,
    /// The server will retry after a provider failure.
    Retry {
        /// Attempt number.
        attempt: u64,
        /// Human-readable reason.
        message: String,
        /// Millisecond timestamp of the next attempt.
        next: u64,
        /// Suggested recovery action.
        #[serde(default)]
        action: Option<serde_json::Value>,
    },
    /// A status family this build does not interpret.
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
struct McpServerData {
    server: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionOnlyData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionCreatedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "projectID")]
    project_id: ProjectId,
    location: LocationRef,
    #[serde(rename = "parentID", default)]
    parent_id: Option<SessionId>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    agent: Option<String>,
    #[serde(default)]
    model: Option<ModelRef>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionMovedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "projectID")]
    project_id: ProjectId,
    location: LocationRef,
    #[serde(default)]
    subpath: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionRenamedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    title: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionStatusData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    status: SessionStatus,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PartOrdinalData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "assistantMessageID")]
    assistant_message_id: MessageId,
    ordinal: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TextDeltaData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "assistantMessageID")]
    assistant_message_id: MessageId,
    ordinal: u64,
    delta: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TextEndedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "assistantMessageID")]
    assistant_message_id: MessageId,
    ordinal: u64,
    // Pinned-required: a missing final text is a decode error, never an
    // empty authoritative transcript entry.
    text: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ToolInputStartedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "assistantMessageID")]
    assistant_message_id: MessageId,
    id: ToolCallId,
    name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ToolInputDeltaData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "assistantMessageID")]
    assistant_message_id: MessageId,
    id: ToolCallId,
    delta: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ToolInputEndedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "assistantMessageID")]
    assistant_message_id: MessageId,
    id: ToolCallId,
    text: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ToolCalledData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "assistantMessageID")]
    assistant_message_id: MessageId,
    id: ToolCallId,
    input: serde_json::Value,
    executed: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ToolProgressData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "assistantMessageID")]
    assistant_message_id: MessageId,
    id: ToolCallId,
    metadata: serde_json::Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ToolSucceededData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "assistantMessageID")]
    assistant_message_id: MessageId,
    id: ToolCallId,
    content: Vec<ToolContent>,
    executed: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ToolFailedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "assistantMessageID")]
    assistant_message_id: MessageId,
    id: ToolCallId,
    error: StructuredError,
    #[serde(default)]
    content: Vec<ToolContent>,
    // Pinned-required for a failed tool call; content stays optional.
    executed: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct InboxEnqueuedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "inboxID")]
    inbox_id: MessageId,
    item: serde_json::Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct InboxIdData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "inboxID")]
    inbox_id: MessageId,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct InboxDeliveryData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "inboxID")]
    inbox_id: MessageId,
    delivery: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PermissionRepliedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "requestID")]
    request_id: PermissionId,
    reply: PermissionReply,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FormCreatedData {
    form: FormInfo,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FormRepliedData {
    id: identity::FormId,
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    answer: FormAnswer,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FormCancelledData {
    id: identity::FormId,
    #[serde(rename = "sessionID")]
    session_id: SessionId,
}

#[derive(Deserialize)]
struct CompactionStartedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    reason: CompactionReason,
    #[serde(rename = "inputID", default)]
    input_id: Option<MessageId>,
}

#[derive(Deserialize)]
struct CompactionDeltaData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    text: String,
}

#[derive(Deserialize)]
struct MessageContentUpdatedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "messageID")]
    message_id: MessageId,
}

#[derive(Deserialize)]
struct CompactionEndedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    reason: CompactionReason,
    text: String,
    #[serde(default)]
    cost: Option<f64>,
    #[serde(default)]
    tokens: Option<TokenUsage>,
}

#[derive(Deserialize)]
struct CompactionFailedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    reason: CompactionReason,
    error: StructuredError,
    #[serde(rename = "inputID", default)]
    input_id: Option<MessageId>,
    #[serde(default)]
    cost: Option<f64>,
    #[serde(default)]
    tokens: Option<TokenUsage>,
}

#[derive(Deserialize)]
struct ShellStartedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    shell: ShellInfo,
}

#[derive(Deserialize)]
struct ShellEndedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    shell: ShellInfo,
    output: ShellOutput,
}

#[derive(Deserialize)]
struct RevertStagedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    revert: RevertState,
}

#[derive(Deserialize)]
struct RevertCommittedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    to: MessageId,
}

#[derive(Deserialize)]
struct UsageUpdatedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    cost: f64,
    tokens: TokenUsage,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AgentSelectedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    agent: String,
    #[serde(default)]
    previous: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelSelectedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    model: ModelRef,
    #[serde(default)]
    previous: Option<ModelRef>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RetryScheduledData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "assistantMessageID")]
    assistant_message_id: MessageId,
    attempt: u64,
    at: u64,
    error: StructuredError,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StepStartedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "assistantMessageID")]
    assistant_message_id: MessageId,
    agent: String,
    model: ModelRef,
    #[serde(default)]
    started: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StepEndedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "assistantMessageID")]
    assistant_message_id: MessageId,
    finish: String,
    #[serde(default)]
    cost: Option<f64>,
    #[serde(default)]
    tokens: Option<TokenUsage>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StepFailedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "assistantMessageID")]
    assistant_message_id: MessageId,
    error: StructuredError,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StepStreamedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    #[serde(rename = "assistantMessageID")]
    assistant_message_id: MessageId,
}

#[derive(Deserialize)]
struct GoalChangedData {
    #[serde(rename = "sessionID")]
    session_id: SessionId,
    // Required: a payload without `goal` must not read as "cleared".
    #[serde(deserialize_with = "Option::deserialize")]
    goal: Option<GoalState>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compaction_revert_shell_and_goal_events_decode() {
        let decoded = envelope(
            "session.compaction.started",
            serde_json::json!({"sessionID": "ses_1", "reason": "manual", "inputID": "msg_c"}),
        )
        .decode()
        .expect("compaction started");
        assert!(matches!(decoded, DecodedEvent::CompactionStarted { .. }));

        let decoded = envelope(
            "session.revert.committed",
            serde_json::json!({"sessionID": "ses_1", "to": "msg_1"}),
        )
        .decode()
        .expect("revert committed");
        assert!(matches!(decoded, DecodedEvent::RevertCommitted { .. }));

        let decoded = envelope(
            "session.shell.ended",
            serde_json::json!({
                "sessionID": "ses_1",
                "shell": {"id": "sh_1", "status": "exited", "command": "ls", "exit": 0},
                "output": {"output": "a", "cursor": 1, "size": 1, "truncated": false}
            }),
        )
        .decode()
        .expect("shell ended");
        assert!(matches!(decoded, DecodedEvent::ShellEnded { .. }));

        let decoded = envelope(
            "rpc.opencode.goal.changed",
            serde_json::json!({"sessionID": "ses_1", "goal": null}),
        )
        .decode()
        .expect("goal cleared");
        assert!(matches!(
            decoded,
            DecodedEvent::GoalChanged { goal: None, .. }
        ));
    }

    #[test]
    fn incomplete_new_events_are_errors_not_defaults() {
        for (kind, data) in [
            (
                "rpc.opencode.goal.changed",
                serde_json::json!({"sessionID": "ses_1"}),
            ),
            (
                "session.compaction.ended",
                serde_json::json!({"sessionID": "ses_1"}),
            ),
            (
                "session.revert.staged",
                serde_json::json!({"sessionID": "ses_1"}),
            ),
            (
                "session.usage.updated",
                serde_json::json!({"sessionID": "ses_1"}),
            ),
            (
                "session.text.ended",
                serde_json::json!({"sessionID": "ses_1", "assistantMessageID": "msg_1", "ordinal": 0}),
            ),
            (
                "session.tool.called",
                serde_json::json!({"sessionID": "ses_1", "assistantMessageID": "msg_1", "id": "call_1"}),
            ),
            (
                "session.tool.success",
                serde_json::json!({"sessionID": "ses_1", "assistantMessageID": "msg_1", "id": "call_1"}),
            ),
            (
                "session.tool.progress",
                serde_json::json!({"sessionID": "ses_1", "assistantMessageID": "msg_1", "id": "call_1"}),
            ),
            (
                "form.replied",
                serde_json::json!({"id": "frm_1", "sessionID": "ses_1"}),
            ),
        ] {
            assert!(
                matches!(
                    envelope(kind, data).decode(),
                    Err(DecodeError::Field { .. })
                ),
                "{kind} accepted an incomplete payload"
            );
        }
    }

    #[test]
    fn pinned_session_scoped_events_decode_to_session_changed() {
        for kind in [
            "session.forked",
            "session.metadata.updated",
            "session.permissions",
            "session.synthetic",
            "session.skill.activated",
            "session.usage.recorded",
            "session.instructions.updated",
            "session.viewed",
            "session.tool.durable",
        ] {
            let decoded = envelope(kind, serde_json::json!({"sessionID": "ses_1"}))
                .decode()
                .expect("pinned session-scoped event decodes");
            assert_eq!(
                decoded,
                DecodedEvent::SessionChanged {
                    session_id: SessionId::try_new("ses_1").expect("session id"),
                    kind: kind.into(),
                },
                "{kind} keeps its session id instead of decoding to Unknown"
            );
        }

        // A pinned payload without a session id is a decode error, never
        // a silent Unknown that loses the refresh signal entirely.
        assert!(matches!(
            envelope("session.forked", serde_json::json!({})).decode(),
            Err(DecodeError::Field { .. })
        ));
        // The post-pin kind has no pinned shape to violate, so a
        // session-less payload stays Unknown.
        assert_eq!(
            envelope("session.tool.durable", serde_json::json!({}))
                .decode()
                .expect("post-pin event without session id"),
            DecodedEvent::Unknown {
                kind: "session.tool.durable".into()
            }
        );
    }

    #[test]
    fn catalog_events_decode_to_their_scoped_kind() {
        for (kind, expected) in [
            ("model.updated", CatalogChangeKind::Models),
            ("models-dev.refreshed", CatalogChangeKind::Models),
            ("agent.updated", CatalogChangeKind::Agents),
            ("command.updated", CatalogChangeKind::Commands),
            (
                "provider.updated",
                CatalogChangeKind::Other("provider.updated".into()),
            ),
            (
                "project.updated",
                CatalogChangeKind::Other("project.updated".into()),
            ),
            (
                "experimental.job.updated",
                CatalogChangeKind::Other("experimental.job.updated".into()),
            ),
            ("skill.updated", CatalogChangeKind::Skills),
            (
                "config.updated",
                CatalogChangeKind::Other("config.updated".into()),
            ),
            (
                "credential.updated",
                CatalogChangeKind::Other("credential.updated".into()),
            ),
            (
                "worktree.updated",
                CatalogChangeKind::Other("worktree.updated".into()),
            ),
            (
                "worktree.resolved",
                CatalogChangeKind::Other("worktree.resolved".into()),
            ),
            (
                "vcs.branch.updated",
                CatalogChangeKind::Other("vcs.branch.updated".into()),
            ),
        ] {
            assert_eq!(
                envelope(kind, serde_json::json!({}))
                    .decode()
                    .expect("catalog event decodes"),
                DecodedEvent::CatalogChanged {
                    kind: expected,
                    server: None,
                },
                "{kind} must keep its catalog kind"
            );
        }

        for (kind, server) in [
            ("mcp.status.changed", "mcp_a"),
            ("mcp.resources.changed", "mcp_b"),
        ] {
            assert_eq!(
                envelope(kind, serde_json::json!({"server": server}))
                    .decode()
                    .expect("MCP catalog event decodes"),
                DecodedEvent::CatalogChanged {
                    kind: CatalogChangeKind::Mcp,
                    server: Some(server.into()),
                },
                "{kind} names its server"
            );
            // The post-pin shape is not pinned field by field, so a
            // payload without a string server stays Unknown rather than
            // becoming a decode error.
            for data in [serde_json::json!({}), serde_json::json!({"server": 7})] {
                assert_eq!(
                    envelope(kind, data).decode().expect("post-pin MCP event"),
                    DecodedEvent::Unknown { kind: kind.into() },
                    "{kind} without a server name is not a catalog change"
                );
            }
        }
    }

    #[test]
    fn known_ignored_event_kinds_are_not_reported_unknown() {
        for kind in [
            "credential.switched",
            "integration.updated",
            "reference.updated",
            "plugin.updated",
            "pty.created",
            "pty.updated",
            "pty.exited",
            "pty.deleted",
            "persistent-pty.added",
            "persistent-pty.removed",
            "persistent-pty.updated",
            "shell.created",
            "shell.exited",
            "shell.deleted",
            "websearch.updated",
            "experimental.push.updated",
            "artifact.updated",
            "tui.prompt.append",
            "tui.command.execute",
            "tui.toast.show",
            "tui.session.select",
            "installation.updated",
            "installation.update-available",
            "experimental.mcp.event",
        ] {
            assert_eq!(
                envelope(kind, serde_json::json!({}))
                    .decode()
                    .expect("pinned ignored event decodes"),
                DecodedEvent::Ignored { kind: kind.into() },
                "{kind} is pinned and ignored, not unknown"
            );
        }
        assert_eq!(
            envelope("session.truly.new", serde_json::json!({}))
                .decode()
                .expect("unknown event still decodes"),
            DecodedEvent::Unknown {
                kind: "session.truly.new".into()
            },
            "a kind outside the pinned set is still reported unknown"
        );
    }

    fn envelope(kind: &str, data: serde_json::Value) -> EventEnvelope {
        EventEnvelope {
            id: "evt_1".into(),
            created: Some(1.0),
            kind: kind.into(),
            location: None,
            durable: None,
            metadata: None,
            data,
        }
    }

    #[test]
    fn known_deltas_decode_and_unknown_kinds_are_retained() {
        let decoded = envelope(
            "session.text.delta",
            serde_json::json!({
                "sessionID": "ses_1",
                "assistantMessageID": "msg_1",
                "ordinal": 2,
                "delta": "hello"
            }),
        )
        .decode()
        .expect("decode text delta");

        assert_eq!(
            decoded,
            DecodedEvent::TextDelta {
                session_id: SessionId::try_new("ses_1").expect("session"),
                message_id: MessageId::try_new("msg_1").expect("message"),
                ordinal: 2,
                delta: "hello".into(),
            }
        );

        let unknown = envelope("session.future.thing", serde_json::json!({}))
            .decode()
            .expect("decode unknown");
        assert_eq!(
            unknown,
            DecodedEvent::Unknown {
                kind: "session.future.thing".into()
            }
        );
    }

    #[test]
    fn malformed_known_events_are_errors_not_partial_mutations() {
        let error = envelope("session.text.delta", serde_json::json!({"delta": "x"}))
            .decode()
            .expect_err("missing identifiers must fail");

        assert!(matches!(error, DecodeError::Field { .. }));
    }
}
