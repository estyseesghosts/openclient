//! Agent catalog wire types.
//!
//! `GET /api/agent` lists the agents available at one location. The session's
//! own selected agent remains authoritative on `SessionInfo.agent`; this
//! catalog only supplies names, modes and display metadata.

use serde::Deserialize;
use serde::Serialize;

/// One agent entry from `GET /api/agent`.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct AgentInfo {
    /// Agent identifier passed to `session.switchAgent`.
    pub id: String,
    /// Human-readable name.
    pub name: String,
    /// Where the agent may be used. A missing mode decodes as
    /// [`AgentMode::Unknown`]: neither selectable nor mentionable.
    #[serde(default)]
    pub mode: AgentMode,
    /// Whether the server hides it from ordinary pickers.
    #[serde(default)]
    pub hidden: bool,
    /// Optional explanation.
    #[serde(default)]
    pub description: Option<String>,
    /// Model the agent prefers, when supplied.
    #[serde(default)]
    pub model: Option<crate::session::ModelRef>,
    /// Optional accent colour token from the server.
    #[serde(default)]
    pub color: Option<String>,
}

/// Agent availability class.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum AgentMode {
    /// Only usable as a subagent mention.
    Subagent,
    /// Selectable as the session's own agent.
    Primary,
    /// Both.
    All,
    /// A future mode this client does not interpret, and the fail-closed
    /// default for an agent that reports no mode at all.
    #[default]
    #[serde(other)]
    Unknown,
}

impl AgentMode {
    /// Whether the agent can become the session's selected agent.
    #[must_use]
    pub const fn selectable(self) -> bool {
        matches!(self, Self::Primary | Self::All)
    }

    /// Whether the agent can be attached with `@`.
    #[must_use]
    pub const fn mentionable(self) -> bool {
        matches!(self, Self::Subagent | Self::All)
    }
}

/// `GET /api/agent` response body.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct AgentList {
    /// Catalog entries at the requested location.
    pub data: Vec<AgentInfo>,
}

#[cfg(test)]
mod tests {
    use super::AgentList;
    use super::AgentMode;

    #[test]
    fn the_live_agent_shape_decodes_mode_and_ignores_request_rules() {
        let raw = r#"{
            "location": {"directory": "/srv/repo"},
            "data": [{
                "id": "build",
                "name": "Build",
                "mode": "primary",
                "hidden": false,
                "request": {"settings": {}},
                "permissions": []
            }]
        }"#;
        let list: AgentList = serde_json::from_str(raw).expect("agent catalog");
        assert_eq!(list.data[0].id, "build");
        assert_eq!(list.data[0].mode, AgentMode::Primary);
        assert!(!list.data[0].hidden);
    }

    #[test]
    fn a_missing_mode_defaults_to_unknown_not_all() {
        let raw = r#"{"data":[{"id":"mystery","name":"Mystery"}]}"#;
        let list: AgentList = serde_json::from_str(raw).expect("agent catalog");
        assert_eq!(list.data[0].mode, AgentMode::Unknown);
        assert!(!list.data[0].mode.selectable());
        assert!(!list.data[0].mode.mentionable());
    }

    #[test]
    fn an_unknown_mode_is_kept_but_not_selectable_or_mentionable() {
        let raw = r#"{"data":[{"id":"future","name":"Future","mode":"orbital"}]}"#;
        let list: AgentList = serde_json::from_str(raw).expect("agent catalog");
        assert_eq!(list.data[0].mode, AgentMode::Unknown);
        assert!(!list.data[0].mode.selectable());
        assert!(!list.data[0].mode.mentionable());
    }
}
