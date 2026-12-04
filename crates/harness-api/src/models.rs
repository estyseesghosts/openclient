//! Catalog entries a client offers for selection: models, agents, commands and
//! tool servers. Adapters translate their harness's listings into these.

use std::fmt;

use serde::Deserialize;
use serde::Serialize;

/// A selected model.
///
/// The serialized spelling is the one saved preferences and recent-model lists
/// already use, so changing it would lose a person's saved choices.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ModelRef {
    /// Model identifier within the provider.
    pub id: String,
    /// Provider identifier.
    #[serde(rename = "providerID")]
    pub provider_id: String,
    /// Provider-specific variant, when selected.
    #[serde(default)]
    pub variant: Option<String>,
}

/// One model a location offers.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ModelInfo {
    /// Provider identifier.
    pub provider_id: String,
    /// Model identifier within the provider. Empty when the harness listed the
    /// entry without one; such an entry matches no selection.
    pub id: String,
    /// Display name.
    pub name: Option<String>,
    /// Reported model type, such as `chat`; absent when unreported.
    pub kind: Option<String>,
    /// Whether the model may be selected.
    pub enabled: bool,
    /// Offered variants.
    pub variants: Vec<ModelVariant>,
    /// Reported limits.
    pub limit: Option<ModelLimit>,
}

impl ModelInfo {
    /// The identifier a selection names.
    #[must_use]
    pub fn model_id(&self) -> &str {
        &self.id
    }
}

/// A named variant of a model.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ModelVariant {
    /// Variant identifier.
    pub id: String,
}

/// Reported token limits. Absent is unknown, never zero.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ModelLimit {
    /// Context window.
    pub context: Option<u64>,
    /// Input limit.
    pub input: Option<u64>,
    /// Output limit.
    pub output: Option<u64>,
}

/// Why a model cannot be used in a location.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ModelUnavailable {
    /// The location's catalog has not been read.
    CatalogNotLoaded,
    /// The location does not offer the model.
    Unknown,
    /// The model is offered but disabled.
    Disabled,
    /// The model has no such variant.
    UnknownVariant(String),
}

impl fmt::Display for ModelUnavailable {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CatalogNotLoaded => formatter.write_str("the model list has not loaded"),
            Self::Unknown => formatter.write_str("the server does not offer it"),
            Self::Disabled => formatter.write_str("it is disabled on the server"),
            Self::UnknownVariant(variant) => write!(formatter, "it has no variant {variant}"),
        }
    }
}

/// Checks a model and variant against the catalog of the location it will be
/// used in. `None` means that catalog has not loaded, which never passes, so
/// a billable request never goes out with a model nobody confirmed. A variant
/// is checked against the model it is paired with, never dropped.
pub fn check_model(
    model: &ModelRef,
    catalog: Option<&[ModelInfo]>,
) -> Result<(), ModelUnavailable> {
    let catalog = catalog.ok_or(ModelUnavailable::CatalogNotLoaded)?;
    let listed = catalog
        .iter()
        .find(|entry| entry.provider_id == model.provider_id && entry.model_id() == model.id)
        .ok_or(ModelUnavailable::Unknown)?;
    if !listed.enabled {
        return Err(ModelUnavailable::Disabled);
    }
    match &model.variant {
        Some(variant) if !listed.variants.iter().any(|known| &known.id == variant) => {
            Err(ModelUnavailable::UnknownVariant(variant.clone()))
        }
        _ => Ok(()),
    }
}

/// One agent a location offers.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct AgentInfo {
    /// Agent identifier.
    pub id: String,
    /// Display name.
    pub name: String,
    /// Where the agent may be used.
    pub mode: AgentMode,
    /// Whether the harness hides it from pickers.
    pub hidden: bool,
    /// Description.
    pub description: Option<String>,
    /// Model the agent prefers.
    pub model: Option<ModelRef>,
    /// Harness-reported color.
    pub color: Option<String>,
}

/// Where an agent may be used.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub enum AgentMode {
    /// Only as a delegated child.
    Subagent,
    /// Only as a session's own agent.
    Primary,
    /// Either.
    #[default]
    All,
    /// A mode this build does not know; offered nowhere.
    Unknown,
}

impl AgentMode {
    /// Whether a person may select it for a session.
    #[must_use]
    pub const fn selectable(self) -> bool {
        matches!(self, Self::Primary | Self::All)
    }

    /// Whether a prompt may mention it.
    #[must_use]
    pub const fn mentionable(self) -> bool {
        matches!(self, Self::Subagent | Self::All)
    }
}

/// One server-side command.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CommandInfo {
    /// Command name without its leading slash.
    pub name: String,
    /// Description.
    pub description: Option<String>,
}

/// One tool server as reported for a location. A tool name is only attributed
/// to a server the location actually reports.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct McpServerInfo {
    /// Server name used as the tool-name prefix.
    pub name: String,
    /// Current connection state.
    pub status: McpStatus,
    /// Display name, when supplied.
    pub title: Option<String>,
    /// Integration identifier, when present.
    pub integration_id: Option<String>,
}

/// Tool server connection state.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum McpStatus {
    /// Connected and usable.
    Connected,
    /// Still starting.
    Pending,
    /// Configured but disabled.
    Disabled,
    /// Failed to start.
    Failed {
        /// Reported failure text.
        error: String,
    },
    /// Requires authentication.
    NeedsAuth {
        /// Reported failure text.
        error: String,
    },
    /// A state this build does not know; never treated as connected.
    Unknown,
}

impl McpStatus {
    /// Whether tools from this server may be attributed to it.
    #[must_use]
    pub const fn is_connected(&self) -> bool {
        matches!(self, Self::Connected)
    }
}
