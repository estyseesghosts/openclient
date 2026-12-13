//! Translation of daemon catalog data and session metadata.
//!
//! Models come from `daemon.status`: each `provider/model` ref splits
//! into a neutral provider and model id. The daemon's resolved
//! per-model settings (autocompact threshold, prompt caching, vision
//! and pdf support) have no neutral slot in `ModelInfo`, so they are
//! not invented into limits; context stays unknown rather than being
//! confused with the compaction trigger. Commands come from the
//! daemon's pushed command frames, cached by the transport.

use amaretto_proto::client::ModelStatus;
use amaretto_proto::client::SessionMeta;
use amaretto_proto::client::Status;
use amaretto_proto::client::TurnState;
use harness_api::BackendError;
use harness_api::CommandInfo;
use harness_api::ModelInfo;
use harness_api::ModelRef;
use harness_api::SessionRecord;
use harness_api::Usage;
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

/// The wire ref a selection names (`provider/model`).
#[must_use]
pub(crate) fn wire_model_ref(value: &ModelRef) -> String {
    if value.provider_id.is_empty() {
        value.id.clone()
    } else {
        format!("{}/{}", value.provider_id, value.id)
    }
}

/// Translates one daemon model entry.
#[must_use]
pub(crate) fn model_info(value: &ModelStatus, enabled: bool) -> ModelInfo {
    let (provider_id, id) = split_model_ref(&value.model_ref);
    ModelInfo {
        provider_id,
        id,
        name: None,
        kind: None,
        enabled,
        variants: Vec::new(),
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
    let id = session_id(&meta.id)?;
    let parent = meta.parent_id.as_deref().map(session_id).transpose()?;
    // Amaretto has no project identity; sessions group by directory,
    // the same rule the Codex adapter uses for threads.
    let project = ProjectId::try_new(&meta.cwd)
        .or_else(|_| ProjectId::try_new(FALLBACK_PROJECT))
        .map_err(|_| BackendError::decode("a project identity is invalid"))?;
    let (provider_id, model_id) = split_model_ref(&meta.model);
    let model = if meta.model.is_empty() {
        None
    } else {
        Some(ModelRef {
            id: model_id,
            provider_id,
            variant: None,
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
        input: status.input_tokens_total as f64,
        output: status.output_tokens_total as f64,
        reasoning: 0.0,
        cache_read: status.cache.read_tokens_last as f64,
        cache_write: status.cache.write_tokens_last as f64,
    });
    Ok(SessionRecord {
        id,
        parent,
        project,
        agent: meta.agent.clone(),
        model,
        cost: status.and_then(|status| status.cost_usd).unwrap_or(0.0),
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
    })
}
