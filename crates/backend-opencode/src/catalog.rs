//! Translation between OpenCode catalog DTOs and the neutral catalog types.

use harness_api as domain;
use protocol_v2 as wire;

/// Translates a reported model selection.
#[must_use]
pub fn model_ref(value: &wire::ModelRef) -> domain::ModelRef {
    domain::ModelRef {
        id: value.id.clone(),
        provider_id: value.provider_id.clone(),
        variant: value.variant.clone(),
    }
}

/// The wire form of a selection, for requests.
#[must_use]
pub fn wire_model_ref(value: &domain::ModelRef) -> wire::ModelRef {
    wire::ModelRef {
        id: value.id.clone(),
        provider_id: value.provider_id.clone(),
        variant: value.variant.clone(),
    }
}

/// Translates one listed model.
#[must_use]
pub fn model_info(value: &wire::ModelInfo) -> domain::ModelInfo {
    domain::ModelInfo {
        provider_id: value.provider_id.clone(),
        id: value.model_id().to_owned(),
        name: value.name.clone(),
        kind: value.kind.clone(),
        enabled: value.enabled,
        variants: value
            .variants
            .iter()
            .map(|variant| domain::ModelVariant {
                id: variant.id.clone(),
            })
            .collect(),
        limit: value.limit.map(|limit| domain::ModelLimit {
            context: limit.context,
            input: limit.input,
            output: limit.output,
        }),
    }
}

/// Translates one listed agent.
#[must_use]
pub fn agent_info(value: &wire::AgentInfo) -> domain::AgentInfo {
    domain::AgentInfo {
        id: value.id.clone(),
        name: value.name.clone(),
        mode: match value.mode {
            wire::AgentMode::Subagent => domain::AgentMode::Subagent,
            wire::AgentMode::Primary => domain::AgentMode::Primary,
            wire::AgentMode::All => domain::AgentMode::All,
            wire::AgentMode::Unknown => domain::AgentMode::Unknown,
        },
        hidden: value.hidden,
        description: value.description.clone(),
        model: value.model.as_ref().map(model_ref),
        color: value.color.clone(),
    }
}

/// Translates one listed command.
#[must_use]
pub fn command_info(value: &wire::CommandInfo) -> domain::CommandInfo {
    domain::CommandInfo {
        name: value.name.clone(),
        description: value.description.clone(),
    }
}

/// Translates one listed tool server.
#[must_use]
pub fn mcp_server(value: &wire::McpServerInfo) -> domain::McpServerInfo {
    domain::McpServerInfo {
        name: value.name.clone(),
        status: match &value.status {
            wire::McpStatus::Connected => domain::McpStatus::Connected,
            wire::McpStatus::Pending => domain::McpStatus::Pending,
            wire::McpStatus::Disabled => domain::McpStatus::Disabled,
            wire::McpStatus::Failed { error } => domain::McpStatus::Failed {
                error: error.clone(),
            },
            wire::McpStatus::NeedsAuth { error } => domain::McpStatus::NeedsAuth {
                error: error.clone(),
            },
            wire::McpStatus::Unknown => domain::McpStatus::Unknown,
        },
        title: value.title.clone(),
        integration_id: value.integration_id.clone(),
    }
}
