//! Translation of daemon catalog data and session metadata.
//!
//! Models come from `daemon.status`: each `provider/model` ref splits
//! into a neutral provider and model id, and the entry's `variants`
//! become the model's offered variants. The daemon's resolved
//! per-model settings (autocompact threshold, prompt caching, vision
//! and pdf support) have no neutral slot in `ModelInfo`, so they are
//! not invented into limits; context stays unknown rather than being
//! confused with the compaction trigger. Commands come from the
//! daemon's pushed command frames, cached by the transport.
//!
//! Session-scoped catalogs (agents, MCP servers, file search) are
//! translated here from their per-session replies. Fields the
//! neutral contracts have no slot for (an agent definition's mode
//! of operation and permission mode) are dropped rather than
//! reinterpreted, and each translation below says what was dropped
//! and why.

use amaretto_proto::client::AgentInfo as ProtoAgentInfo;
use amaretto_proto::client::AgentKind;
use amaretto_proto::client::GoalState as ProtoGoalState;
use amaretto_proto::client::McpServerInfo as ProtoMcpServerInfo;
use amaretto_proto::client::ModelStatus;
use amaretto_proto::client::QueueEntry;
use amaretto_proto::client::QueueKind;
use amaretto_proto::client::SessionGoalRes;
use amaretto_proto::client::SessionMeta;
use amaretto_proto::client::Status;
use amaretto_proto::client::TurnState;
use harness_api::AgentInfo;
use harness_api::AgentMode;
use harness_api::ApprovalPolicy;
use harness_api::BackendError;
use harness_api::BackgroundCounts;
use harness_api::CheckpointAvailability;
use harness_api::CommandInfo;
use harness_api::Delivery;
use harness_api::FsEntry;
use harness_api::GoalState;
use harness_api::GoalStatus;
use harness_api::InboxFile;
use harness_api::InboxTime;
use harness_api::InboxUser;
use harness_api::InboxUserPayload;
use harness_api::McpServerInfo;
use harness_api::McpStatus;
use harness_api::ModelInfo;
use harness_api::ModelRef;
use harness_api::ModelVariant;
use harness_api::PermissionPolicy;
use harness_api::SandboxPolicy;
use harness_api::SessionRecord;
use harness_api::SessionStatusDetail;
use harness_api::SessionWait;
use harness_api::Usage;
use identity::MessageId;
use identity::ProjectId;
use identity::SessionId;

/// Fallback project identity when a working directory is not a valid id.
const FALLBACK_PROJECT: &str = "amaretto";

/// Splits a `provider/model` ref. A ref without a slash keeps the
/// whole string as the model under the fallback provider.
pub(crate) fn split_model_ref(value: &str) -> (String, String) {
    match value.split_once('/') {
        Some((provider, model)) if !provider.is_empty() && !model.is_empty() => {
            (provider.to_owned(), model.to_owned())
        }
        _ => (FALLBACK_PROJECT.to_owned(), value.to_owned()),
    }
}

/// Splits a `provider/model#variant` ref. The first `#` separates
/// the variant, matching the daemon's own split, so a model id may
/// still contain `/`. A trailing `#` with an empty name yields no
/// variant: the daemon refuses such a ref at creation, and an empty
/// variant here would match nothing in any catalog.
#[must_use]
pub(crate) fn split_model_variant_ref(value: &str) -> (String, String, Option<String>) {
    let (base, variant) = match value.split_once('#') {
        Some((base, variant)) if !variant.is_empty() => (base, Some(variant.to_owned())),
        Some((base, _)) => (base, None),
        None => (value, None),
    };
    let (provider_id, id) = split_model_ref(base);
    (provider_id, id, variant)
}

/// The wire ref a selection names (`provider/model`, with
/// `#variant` appended when the selection carries one).
#[must_use]
pub(crate) fn wire_model_ref(value: &ModelRef) -> String {
    let base = if value.provider_id.is_empty() {
        value.id.clone()
    } else {
        format!("{}/{}", value.provider_id, value.id)
    };
    match &value.variant {
        Some(variant) if !variant.is_empty() => format!("{base}#{variant}"),
        _ => base,
    }
}

/// Whether a model's provider has a proven key, so the model can be used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Availability {
    Enabled,
    Disabled,
}

/// Translates one daemon model entry. The daemon lists each
/// model's defined variant names in sorted order; a model that
/// defines none stays a plain entry with an empty variant list,
/// exactly as a harness offers it.
///
/// Name, kind and limit stay None, deliberately. The wire type
/// (ModelStatus in amaretto-proto) carries only the ref, variant
/// names, the autocompact trigger, prompt_caching, vision and
/// pdf. The daemon resolves a context window internally but
/// does not serialize it into daemon.status (its handle_status
/// builds ModelStatus without the window it resolved), and no
/// display name or model kind exists anywhere in the frame.
/// Filling the name from the id segment, or the limit from the
/// autocompact trigger, would invent facts the daemon never
/// claimed. The per-session usable context limit does arrive on
/// the session Status frame and rides SessionStatusDetail.
#[must_use]
pub(crate) fn model_info(value: &ModelStatus, availability: Availability) -> ModelInfo {
    let (provider_id, id) = split_model_ref(&value.model_ref);
    ModelInfo {
        provider_id,
        id,
        name: None,
        kind: None,
        enabled: availability == Availability::Enabled,
        variants: value
            .variants
            .iter()
            .map(|variant| ModelVariant {
                id: variant.clone(),
            })
            .collect(),
        limit: None,
    }
}

/// Translates one pushed daemon command.
#[must_use]
pub(crate) fn command_info(value: &amaretto_proto::client::CommandInfo) -> CommandInfo {
    CommandInfo {
        name: value.name.clone(),
        description: if value.description.is_empty() {
            None
        } else {
            Some(value.description.clone())
        },
    }
}

fn session_id(value: &str) -> Result<SessionId, BackendError> {
    SessionId::try_new(value)
        .map_err(|_| BackendError::decode("amaretto sent an invalid session identifier"))
}

/// Translates session metadata, enriched by the last known status and
/// turn state when the caller has them.
pub(crate) fn session_record(
    meta: &SessionMeta,
    status: Option<&Status>,
    turn: Option<TurnState>,
) -> Result<SessionRecord, BackendError> {
    // Wire totals are signed; negative means unknown. Clamp
    // the same way status_detail_of filters its figures.
    fn tokens(value: i64) -> f64 {
        u64::try_from(value).unwrap_or(0) as f64
    }
    let id = session_id(&meta.id)?;
    let parent = meta.parent_id.as_deref().map(session_id).transpose()?;
    // Amaretto has no project identity; sessions group by directory,
    // the same rule the Codex adapter uses for threads.
    let project = ProjectId::try_new(&meta.cwd)
        .or_else(|_| ProjectId::try_new(FALLBACK_PROJECT))
        .map_err(|_| BackendError::decode("a project identity is invalid"))?;
    // The persisted selection may carry its variant as a
    // `#variant` suffix on the meta model ref. The status frame
    // separately names the active variant (omitted when the base
    // model is active); the persisted suffix wins when both are
    // present, because a cached status can be older than the meta
    // a list reply just returned.
    let (provider_id, model_id, meta_variant) = split_model_variant_ref(&meta.model);
    let variant = meta_variant.or_else(|| status.and_then(|status| status.variant.clone()));
    let model = if meta.model.is_empty() {
        None
    } else {
        Some(ModelRef {
            id: model_id,
            provider_id,
            variant,
        })
    };
    let updated_ms = crate::conversation::parse_ts_ms(&meta.updated_at).unwrap_or(0.0);
    let running = turn.is_some_and(|turn| turn != TurnState::Idle);
    // Provider-exact cumulative totals come from Status. Its
    // context_tokens is an estimate of the current context and is
    // never used here: presenting it as accumulated usage would be
    // false. Status reports cache usage for the last assistant
    // message only; those are the only cache numbers Status offers,
    // so they are carried as reported rather than summed into a
    // cumulative cache total Status never claimed. Reasoning has no
    // Status field, so it stays at the contract's empty zero rather
    // than being invented.
    let tokens = status.map_or_else(Usage::default, |status| Usage {
        input: tokens(status.input_tokens_total),
        output: tokens(status.output_tokens_total),
        reasoning: 0.0,
        cache_read: tokens(status.cache.read_tokens_last),
        cache_write: tokens(status.cache.write_tokens_last),
    });
    // Pending switches ride the status frame: the recorded
    // target the next user message applies, kept distinct from
    // the agent/model in effect now. An empty pending model
    // string names nothing, so it stays pending-free.
    let pending_agent = status
        .and_then(|status| status.pending_agent.clone())
        .filter(|agent| !agent.is_empty());
    let pending_model = status
        .and_then(|status| status.pending_model.clone())
        .filter(|model| !model.is_empty())
        .map(|model| {
            let (provider_id, id, variant) = split_model_variant_ref(&model);
            ModelRef {
                id,
                provider_id,
                variant,
            }
        });
    let status_detail = status.map(status_detail_of);
    Ok(SessionRecord {
        id,
        parent,
        project,
        agent: meta.agent.clone(),
        model,
        permission_policy: None,
        pending_agent,
        pending_model,
        cost: status.and_then(|status| status.cost_usd),
        tokens,
        outcome: None,
        title: meta.title.clone(),
        directory: meta.cwd.clone(),
        revert: None,
        busy_ms: running.then_some(updated_ms),
        idle_ms: (!running && turn.is_some()).then_some(updated_ms),
        updated_ms,
        viewed: true,
        archived: meta.archived_at.is_some(),
        status_detail,
    })
}

/// Translates the live detail of one session Status frame.
/// Wait, goal line, background counts, last-message cache usage
/// and checkpoint availability ride here; counts are the
/// server's own, and a negative or zero context figure (the
/// daemon's unknown spelling on the wire) becomes None rather
/// than a reported zero. An unrecognised checkpoint word stays
/// Unknown, never enabled.
fn status_detail_of(status: &Status) -> SessionStatusDetail {
    SessionStatusDetail {
        wait: status.wait.as_ref().map(|wait| SessionWait {
            id: wait.wait_id.clone(),
            summary: wait.summary.clone(),
            deadline_ms: wait.deadline_ms,
        }),
        goal_line: status.goal.clone().filter(|line| !line.is_empty()),
        background: BackgroundCounts {
            shells: status.background.shells,
            repls: status.background.repls,
            agents: status.background.agents,
            mcp_ready: status.background.mcp_ready,
            mcp_failed: status.background.mcp_failed,
        },
        cache_read_last: u64::try_from(status.cache.read_tokens_last).unwrap_or(0),
        cache_write_last: u64::try_from(status.cache.write_tokens_last).unwrap_or(0),
        checkpoints: match status.checkpoints.as_str() {
            "on" => CheckpointAvailability::Enabled,
            "off" => CheckpointAvailability::Disabled,
            "unavailable" => CheckpointAvailability::Unavailable,
            _ => CheckpointAvailability::Unknown,
        },
        context_tokens: u64::try_from(status.context_tokens).ok().filter(|v| *v > 0),
        context_limit: u64::try_from(status.context_limit).ok().filter(|v| *v > 0),
        permission_mode: harness_api::PermissionMode::from_wire(&status.permission_mode),
    }
}

/// Translates one agent definition from session.agents.list.
/// The definition's mode of operation (`build`/`plan`/
/// `orchestrate`), its effective permission mode and its tool
/// restrictions have no slot in the neutral entry and are
/// dropped: switching carries the mode with the definition, so
/// no separate mode selection is invented here. A definition
/// that pins a model surfaces it as a `provider/model` ref,
/// variant suffix included when the pin carries one.
#[must_use]
pub(crate) fn agent_info(value: &ProtoAgentInfo) -> AgentInfo {
    AgentInfo {
        id: value.name.clone(),
        name: value.name.clone(),
        mode: match value.kind {
            AgentKind::Primary => AgentMode::Primary,
            AgentKind::Subagent => AgentMode::Subagent,
        },
        hidden: false,
        description: if value.description.is_empty() {
            None
        } else {
            Some(value.description.clone())
        },
        model: value.model.as_deref().map(|model| {
            let (provider_id, id, variant) = split_model_variant_ref(model);
            ModelRef {
                id,
                provider_id,
                variant,
            }
        }),
        color: None,
    }
}

/// Translates one MCP server from `session.mcp.list`. The
/// daemon's state words map onto the neutral states without
/// renaming their meaning: `ready` is connected, `starting`
/// is pending, and `failed` is failed with a neutral sentence
/// where the daemon reported no failure text. `stopped` means
/// configured but not started yet, which is neither disabled
/// nor unknown to amaretto, so it stays `Unknown` here rather
/// than being relabelled disabled. Any future state word is
/// likewise `Unknown`, never connected. The indexed tool
/// names have no neutral slot and are dropped.
#[must_use]
pub(crate) fn mcp_server_info(value: &ProtoMcpServerInfo) -> McpServerInfo {
    McpServerInfo {
        name: value.name.clone(),
        status: match value.state.as_str() {
            "ready" => McpStatus::Connected,
            "starting" => McpStatus::Pending,
            "failed" => McpStatus::Failed {
                error: "amaretto reports this server as failed".to_owned(),
            },
            _ => McpStatus::Unknown,
        },
        title: None,
        integration_id: None,
    }
}

/// Translates one `session.goal.*` snapshot. Amaretto strikes
/// are its continuation rounds: each unmet check is one round
/// counted against `max_strikes`, and resume resets both, so
/// strikes ride in the neutral rounds slot. The frames carry
/// no goal id, so the id names the session's one goal slot,
/// which is all a session can hold. A snapshot with no text
/// stands for no goal, including `achieved`: a met goal was
/// cleared by its check, so there is no standing objective to
/// report, and inventing one from the cleared text would be
/// fabrication.
#[must_use]
pub(crate) fn goal_state(session_id: &SessionId, value: &SessionGoalRes) -> Option<GoalState> {
    let objective = value.text.as_ref()?;
    let status = match value.state {
        ProtoGoalState::Active => GoalStatus::Active,
        ProtoGoalState::Paused => GoalStatus::Paused,
        // `achieved` carries no text (handled above); if a
        // future core sends text with it, the honest neutral
        // reading is complete.
        ProtoGoalState::Achieved => GoalStatus::Complete,
        ProtoGoalState::None => return None,
    };
    Some(GoalState {
        id: format!("amaretto-goal:{}", session_id.as_str()),
        objective: objective.clone(),
        status,
        reason: None,
        rounds: value.strikes,
        max_rounds: value.max_strikes,
    })
}

/// Translates one queued entry from `session.queue.list`.
/// Steers become steer deliveries and deferred entries become
/// queued deliveries. The payload carries the full text when the
/// core sends it, and the core's 120-character preview only from
/// a core that predates the full field. Attachments keep their order and count;
/// only a reported `name` surfaces, because that is the one
/// file fact the neutral payload carries. Queue entries carry
/// no admission time, so `created` is the listing time, the
/// one timestamp this translation actually knows.
pub(crate) fn inbox_user(
    session_id: &SessionId,
    value: &QueueEntry,
    listed_ms: f64,
) -> Result<InboxUser, BackendError> {
    let id = MessageId::try_new(value.id.as_str())
        .map_err(|_| BackendError::decode("amaretto sent an invalid queue entry id"))?;
    let files = value
        .attachments
        .iter()
        .map(|attachment| InboxFile {
            name: attachment
                .get("name")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned),
        })
        .collect();
    Ok(InboxUser {
        id,
        session_id: session_id.clone(),
        time: InboxTime { created: listed_ms },
        payload: InboxUserPayload {
            text: if value.text.is_empty() {
                value.text_preview.clone()
            } else {
                value.text.clone()
            },
            files,
        },
        delivery: match value.kind {
            QueueKind::Steer => Delivery::Steer,
            QueueKind::Deferred => Delivery::Queue,
        },
    })
}

/// Translates one path from `session.files.search`. The
/// daemon's walk enumerates files only, so every path it
/// returns is a file; the search's truncation flag has no
/// neutral slot and is dropped by the caller-facing shape.
#[must_use]
pub(crate) fn fs_entry(path: String) -> FsEntry {
    FsEntry {
        path,
        kind: "file".to_owned(),
    }
}

/// Translates a session's permission mode (`Status.permission_mode`) into
/// the neutral policy. The daemon's modes are approval rules, not an OS
/// sandbox: `ask` and `auto` ask when they judge a request needs it,
/// `always` (and `full-access`, which the daemon reads as `always`) never
/// asks, and `readonly` never asks but refuses anything that is not
/// read-only. Amaretto runs commands on the host under those rules, so the
/// sandbox side is `DangerFullAccess` in the first three and `ReadOnly` for
/// `readonly`, which refuses writes without a prompt. An unrecognised mode
/// is `Unknown` on both axes rather than a guessed default.
#[must_use]
pub(crate) fn permission_policy(mode: &str) -> PermissionPolicy {
    match mode {
        "ask" | "auto" => {
            PermissionPolicy::new(ApprovalPolicy::OnRequest, SandboxPolicy::DangerFullAccess)
        }
        "always" | "full-access" => {
            PermissionPolicy::new(ApprovalPolicy::Never, SandboxPolicy::DangerFullAccess)
        }
        "readonly" => PermissionPolicy::new(ApprovalPolicy::Never, SandboxPolicy::ReadOnly),
        _ => PermissionPolicy::new(ApprovalPolicy::Unknown, SandboxPolicy::Unknown),
    }
}
