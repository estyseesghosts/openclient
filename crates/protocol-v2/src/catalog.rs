//! Safe, typed projections of the v2.4.3 discovery catalogs.
//!
//! These DTOs deliberately keep only fields needed for read-only display and
//! availability decisions. Provider headers/bodies, integration methods and
//! connections, and skill file bodies are never decoded into stored state:
//! they can carry credentials or arbitrary prompt content.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use crate::LocationPublicRef;

/// Location-qualified response envelope used by the discovery routes.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct LocationEnvelope<T> {
    /// Location the server answered for, in the server's own spelling.
    pub location: LocationPublicRef,
    /// Typed, display-safe payload.
    pub data: T,
}

/// Whether a provider is available at a location.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ProviderActivation {
    /// Selected automatically by the server.
    Auto,
    /// Explicitly enabled.
    Enabled,
    /// Explicitly disabled.
    Disabled,
    /// A future server value; never treated as enabled.
    #[serde(other)]
    Unknown,
}

/// Display-safe provider identity and activation state.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ProviderInfo {
    /// Server provider identifier.
    pub id: String,
    /// Human-readable provider name.
    pub name: String,
    /// Authoritative availability at this location.
    pub activation: ProviderActivation,
    /// Provider package name.
    pub package: String,
}

/// Integration identity without connection or credential details.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct IntegrationSummary {
    /// Server integration identifier.
    pub id: String,
    /// Human-readable integration name.
    pub name: String,
}

/// A workspace budget reported by OpenCode Console.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct UsageBudget {
    /// Budget identifier.
    pub id: String,
    /// Budget ceiling in US dollars.
    pub limit: f64,
    /// Amount already spent in US dollars.
    pub spent: f64,
    /// Milliseconds since the Unix epoch when the budget resets.
    #[serde(rename = "resetsAt")]
    pub resets_at: f64,
    /// Fields this projection does not name, preserved as reported.
    #[serde(flatten, default)]
    pub extra: BTreeMap<String, Value>,
}

/// One allowance meter for OpenCode Go.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct UsageMeter {
    /// Fraction of the allowance used, from 0 to 100.
    pub percent: f64,
    /// Whether the allowance is limited.
    pub limited: bool,
    /// Milliseconds since the Unix epoch when the meter resets.
    #[serde(rename = "resetsAt")]
    pub resets_at: f64,
    /// Fields this projection does not name, preserved as reported.
    #[serde(flatten, default)]
    pub extra: BTreeMap<String, Value>,
}

/// The three OpenCode Go allowance windows.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct GoLimits {
    /// Rolling allowance.
    pub rolling: UsageMeter,
    /// Weekly allowance.
    pub weekly: UsageMeter,
    /// Monthly allowance.
    pub monthly: UsageMeter,
    /// Fields this projection does not name, preserved as reported.
    #[serde(flatten, default)]
    pub extra: BTreeMap<String, Value>,
}

/// OpenCode Console workspace identity, when present.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct UsageWorkspace {
    /// Workspace identifier.
    pub id: String,
    /// Optional display name.
    #[serde(default)]
    pub name: Option<String>,
    /// User-facing usage URL.
    #[serde(rename = "usageURL")]
    pub usage_url: String,
    /// Fields this projection does not name, preserved as reported.
    #[serde(flatten, default)]
    pub extra: BTreeMap<String, Value>,
}

/// Allowances and budgets. This is not a general provider quota.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct UsageLimits {
    /// Console workspace, when the server belongs to one.
    #[serde(default)]
    pub workspace: Option<UsageWorkspace>,
    /// OpenCode Go allowance, when present.
    #[serde(default)]
    pub go: Option<GoLimits>,
    /// Console workspace budgets.
    #[serde(default)]
    pub budgets: Vec<UsageBudget>,
    /// Fields this projection does not name, preserved as reported.
    #[serde(flatten, default)]
    pub extra: BTreeMap<String, Value>,
}

/// A real MCP resource, distinct from a URI template.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct McpResource {
    /// Owning MCP server name.
    pub server: String,
    /// Resource name.
    pub name: String,
    /// Resource URI.
    pub uri: String,
}

/// An MCP URI template; it is not an addressable resource.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct McpResourceTemplate {
    /// Owning MCP server name.
    pub server: String,
    /// Template name.
    pub name: String,
    /// URI template.
    #[serde(rename = "uriTemplate")]
    pub uri_template: String,
}

/// Read-only MCP resource metadata.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct McpResourceCatalog {
    /// Addressable resources.
    #[serde(default)]
    pub resources: Vec<McpResource>,
    /// URI templates, kept separate from real resources.
    #[serde(default)]
    pub templates: Vec<McpResourceTemplate>,
}

/// Request body that activates one skill in a session.
///
/// `resume` is omitted when absent so the server keeps its own default,
/// which is distinct from an explicit false.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SkillActivation {
    /// Skill identifier from the catalog.
    pub id: String,
    /// Whether the server resumes execution after appending the message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume: Option<bool>,
}

/// Skill catalog entry without the SKILL.md body or local path.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SkillSummary {
    /// Server skill identifier.
    pub id: String,
    /// Skill name.
    pub name: String,
    /// Optional description.
    #[serde(default)]
    pub description: Option<String>,
    /// Whether the server invokes it automatically.
    #[serde(default)]
    pub autoinvoke: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_location_envelope_keeps_the_server_spelling() {
        let raw = br#"{
            "location": {"directory": "C:/Work/Project"},
            "data": {"id": "anthropic", "name": "Anthropic",
                     "activation": "enabled", "package": "@opencode/anthropic"}
        }"#;
        let envelope: LocationEnvelope<ProviderInfo> =
            serde_json::from_slice(raw).expect("provider envelope");
        assert_eq!(envelope.location.directory.as_str(), "C:/Work/Project");
        assert_eq!(envelope.data.activation, ProviderActivation::Enabled);
    }

    #[test]
    fn an_unknown_activation_is_never_enabled() {
        let raw = br#"{
            "id": "future", "name": "Future", "activation": "surprise", "package": "p"
        }"#;
        let provider: ProviderInfo = serde_json::from_slice(raw).expect("provider");
        assert_eq!(provider.activation, ProviderActivation::Unknown);
    }

    #[test]
    fn usage_limits_distinguish_null_and_present() {
        let raw = br#"{
            "location": {"directory": "/work"},
            "data": {
                "workspace": {"id": "ws_1", "name": "Example", "usageURL": "https://example.test/usage"},
                "go": {"rolling": {"percent": 10, "limited": false, "resetsAt": 0},
                       "weekly": {"percent": 20, "limited": false, "resetsAt": 0},
                       "monthly": {"percent": 30, "limited": true, "resetsAt": 0}},
                "budgets": [{"id": "b1", "limit": 100, "spent": 12,
                             "scope": "each", "per": "set", "coverage": "all",
                             "models": [], "vendors": [], "picked": true,
                             "shared": false, "resetsAt": 0}]
            }
        }"#;
        let envelope: LocationEnvelope<UsageLimits> =
            serde_json::from_slice(raw).expect("usage envelope");
        let limits = envelope.data;
        assert_eq!(
            limits.workspace.expect("workspace").name.as_deref(),
            Some("Example")
        );
        assert_eq!(limits.go.expect("go").monthly.percent, 30.0);
        assert_eq!(limits.budgets.len(), 1);
    }

    #[test]
    fn mcp_templates_are_not_promoted_to_resources() {
        let raw = br#"{
            "location": {"directory": "/work"},
            "data": {
                "resources": [{"server": "s", "name": "r", "uri": "file:///r"}],
                "templates": [{"server": "s", "name": "t", "uriTemplate": "file:///{id}"}]
            }
        }"#;
        let envelope: LocationEnvelope<McpResourceCatalog> =
            serde_json::from_slice(raw).expect("mcp envelope");
        assert_eq!(envelope.data.resources.len(), 1);
        assert_eq!(envelope.data.resources[0].uri, "file:///r");
        assert_eq!(envelope.data.templates.len(), 1);
        assert_eq!(envelope.data.templates[0].uri_template, "file:///{id}");
    }

    #[test]
    fn a_missing_skill_description_stays_unknown() {
        let raw = br#"{"id": "sk_1", "name": "review"}"#;
        let skill: SkillSummary = serde_json::from_slice(raw).expect("skill summary");
        assert_eq!(skill.description, None, "absent is unknown, not empty");
        assert!(!skill.autoinvoke);
    }

    #[test]
    fn integration_details_are_not_retained() {
        let raw = br#"{
            "id": "int_1", "name": "Example",
            "methods": [{"type": "oauth", "clientID": "secret-should-not-matter"}],
            "connections": [{"credential": "secret-should-not-matter"}]
        }"#;
        let summary: IntegrationSummary = serde_json::from_slice(raw).expect("integration");
        assert_eq!(summary.id, "int_1");
        assert_eq!(summary.name, "Example");
        let rendered = serde_json::to_string(&summary).expect("encode");
        assert!(!rendered.contains("secret"), "opaque details were retained");
    }
}
