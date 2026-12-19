//! Catalog entries a client offers for selection: models, agents, commands and
//! tool servers. Adapters translate their harness's listings into these.

use std::collections::BTreeMap;
use std::fmt;

use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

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
///
/// # Errors
///
/// Returns [`ModelUnavailable::Unknown`] for a blank id or a model the catalog
/// does not list, [`ModelUnavailable::CatalogNotLoaded`] when there is no
/// catalog, and [`ModelUnavailable::Disabled`] when the listed model is off.
pub fn check_model(
    model: &ModelRef,
    catalog: Option<&[ModelInfo]>,
) -> Result<(), ModelUnavailable> {
    if model.id.trim().is_empty() || model.provider_id.trim().is_empty() {
        return Err(ModelUnavailable::Unknown);
    }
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
    #[serde(other)]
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

/// One addressable MCP resource. It is not a URI template: a template
/// describes a family of URIs and cannot be read as a single resource.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct McpResource {
    /// Owning MCP server name.
    pub server: String,
    /// Resource name as reported.
    pub name: String,
    /// Addressable resource URI.
    pub uri: String,
}

/// One MCP URI template. It names a family of resources, so it is kept
/// apart from the addressable resources instead of being promoted to one.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct McpResourceTemplate {
    /// Owning MCP server name.
    pub server: String,
    /// Template name as reported.
    pub name: String,
    /// URI template with its placeholders intact.
    pub uri_template: String,
}

/// Read-only MCP resource metadata for one location. An empty catalog is a
/// real answer: the location reported no resources. It is distinct from an
/// adapter that does not support resource discovery at all, which fails the
/// read instead of returning this value.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct McpResourceCatalog {
    /// Addressable resources.
    pub resources: Vec<McpResource>,
    /// URI templates, never merged into `resources`.
    pub templates: Vec<McpResourceTemplate>,
}

impl McpResourceCatalog {
    /// Whether the location reported neither a resource nor a template.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.resources.is_empty() && self.templates.is_empty()
    }
}

/// One published skill, without its file body or local path.
///
/// A skill is an instruction bundle the server advertises. Reading its
/// `SKILL.md` and activating it are separate operations, so this summary
/// carries identity and display metadata only. A description the server did
/// not publish stays `None`; it is never flattened to an empty string.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SkillSummary {
    /// Server skill identifier.
    pub id: String,
    /// Skill name.
    pub name: String,
    /// Description, when the server published one.
    #[serde(default)]
    pub description: Option<String>,
    /// Whether the server invokes it automatically.
    #[serde(default)]
    pub autoinvoke: bool,
    /// Whether the server currently enables the skill, when it says so.
    /// An unreported state stays `None`, distinct from a reported `false`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    /// Where the skill comes from, when the server says so.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<SkillScope>,
    /// Fields the neutral model does not name, preserved as reported.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Where a published skill comes from.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum SkillScope {
    /// Installed for the person.
    User,
    /// Part of the repository.
    Repo,
    /// Shipped with the harness.
    System,
    /// Installed by an administrator.
    Admin,
    /// A scope this build does not interpret.
    #[default]
    #[serde(other)]
    Unknown,
}

/// Which published skill a configuration write selects.
///
/// Exactly one selector is used. A name and a path are different identities,
/// so this is an enum rather than two optional fields that could both be set
/// or both be absent.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum SkillSelector {
    /// The skill's published name.
    Name(String),
    /// The skill's server path.
    Path(String),
}

/// The server's answer to a skill configuration write.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SkillConfigOutcome {
    /// Whether the skill is enabled after the write, as the server reports.
    /// A policy can override the request, so this is authoritative.
    pub effective_enabled: bool,
    /// Fields the neutral model does not name, preserved as reported.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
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
    #[serde(other)]
    Unknown,
}

impl McpStatus {
    /// Whether tools from this server may be attributed to it.
    #[must_use]
    pub const fn is_connected(&self) -> bool {
        matches!(self, Self::Connected)
    }
}

/// One MCP server to install or replace at a location.
///
/// Installing a server with an existing name updates it: the wire has one
/// operation for both. A remote server that requires OAuth is refused by the
/// adapter before any request, because provider authentication and
/// credentialing are outside this contract.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct McpServerConfig {
    /// Server name, used as the tool-name prefix.
    pub name: String,
    /// Whether the server starts disabled.
    pub disabled: bool,
    /// How the server is launched or reached.
    pub transport: McpTransport,
}

/// How an MCP server is reached.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum McpTransport {
    /// A process the harness launches (stdio).
    Local(McpLocalTransport),
    /// An HTTP endpoint.
    Remote(McpRemoteTransport),
}

/// A locally launched MCP server.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct McpLocalTransport {
    /// Executable and arguments.
    pub command: Vec<String>,
    /// Working directory, when one is required.
    pub cwd: Option<String>,
    /// Extra environment variables.
    pub environment: BTreeMap<String, String>,
}

/// A remote MCP server.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct McpRemoteTransport {
    /// Endpoint URL.
    pub url: String,
    /// Extra request headers.
    pub headers: BTreeMap<String, String>,
    /// OAuth declaration.
    pub auth: McpAuth,
}

/// OAuth declaration for a remote MCP server.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum McpAuth {
    /// No OAuth field is sent.
    Unspecified,
    /// OAuth is explicitly disabled.
    Disabled,
    /// OAuth is required. A mutation carrying this is refused before any
    /// request is sent.
    Required,
}

#[cfg(test)]
mod tests {
    use super::check_model;
    use super::AgentInfo;
    use super::AgentMode;
    use super::McpResource;
    use super::McpResourceCatalog;
    use super::McpResourceTemplate;
    use super::McpServerInfo;
    use super::McpStatus;
    use super::ModelInfo;
    use super::ModelRef;
    use super::ModelUnavailable;

    fn model(id: &str, provider_id: &str) -> ModelRef {
        ModelRef {
            id: id.to_owned(),
            provider_id: provider_id.to_owned(),
            variant: None,
        }
    }

    fn entry(id: &str, provider_id: &str) -> ModelInfo {
        ModelInfo {
            provider_id: provider_id.to_owned(),
            id: id.to_owned(),
            name: None,
            kind: None,
            enabled: true,
            variants: Vec::new(),
            limit: None,
        }
    }

    #[test]
    fn an_empty_model_or_provider_id_matches_no_catalog_entry() {
        let catalog = vec![entry("", "prov"), entry("m1", "")];
        assert_eq!(
            check_model(&model("", "prov"), Some(&catalog)),
            Err(ModelUnavailable::Unknown)
        );
        assert_eq!(
            check_model(&model("m1", ""), Some(&catalog)),
            Err(ModelUnavailable::Unknown)
        );
        assert_eq!(
            check_model(&model("  ", "prov"), Some(&catalog)),
            Err(ModelUnavailable::Unknown)
        );
    }

    #[test]
    fn a_named_enabled_model_still_passes() {
        let catalog = vec![entry("m1", "prov")];
        assert_eq!(check_model(&model("m1", "prov"), Some(&catalog)), Ok(()));
    }

    #[test]
    fn a_resource_and_a_template_roundtrip_without_collapsing() {
        let catalog = McpResourceCatalog {
            resources: vec![McpResource {
                server: "files".into(),
                name: "readme".into(),
                uri: "file:///readme".into(),
            }],
            templates: vec![McpResourceTemplate {
                server: "files".into(),
                name: "by-id".into(),
                uri_template: "file:///{id}".into(),
            }],
        };
        let json = serde_json::to_string(&catalog).expect("encode");
        let decoded: McpResourceCatalog = serde_json::from_str(&json).expect("decode");
        assert_eq!(decoded, catalog);
        assert!(!decoded.is_empty());
        assert!(McpResourceCatalog::default().is_empty());
    }

    #[test]
    fn unknown_agent_mode_and_mcp_status_deserialize_as_unknown() {
        let agent: AgentInfo = serde_json::from_value(serde_json::json!({
            "id": "a1", "name": "A", "mode": "future-mode", "hidden": false
        }))
        .expect("unknown mode must not fail the catalog entry");
        assert_eq!(agent.mode, AgentMode::Unknown);
        assert!(!agent.mode.selectable());
        assert!(!agent.mode.mentionable());
        let server: McpServerInfo = serde_json::from_value(serde_json::json!({
            "name": "srv", "status": "future-status"
        }))
        .expect("unknown MCP status must not fail the catalog entry");
        assert_eq!(server.status, McpStatus::Unknown);
        assert!(!server.status.is_connected());
    }
}
