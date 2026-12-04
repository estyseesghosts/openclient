//! MCP server discovery (`mcp.list`).
//!
//! Tool names are only attributed to an MCP server the location actually
//! reports. An unknown prefix is never turned into a guessed server label.

use serde::Deserialize;
use serde::Serialize;

/// One MCP server as reported for a location.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct McpServerInfo {
    /// Server name used as the tool-name prefix.
    pub name: String,
    /// Current connection state.
    pub status: McpStatus,
    /// Display name, when the server supplies one.
    #[serde(default)]
    pub title: Option<String>,
    /// Integration identifier, when present.
    #[serde(default, rename = "integrationID")]
    pub integration_id: Option<String>,
}

/// MCP server connection state.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum McpStatus {
    /// Connected and usable.
    Connected,
    /// Still starting.
    Pending,
    /// Configured but disabled.
    Disabled,
    /// Failed to start.
    Failed {
        /// Server-reported failure text.
        error: String,
    },
    /// Requires authentication.
    NeedsAuth {
        /// Server-reported failure text.
        error: String,
    },
    /// A state this build does not know. Its name is retained for diagnostics
    /// but it is not treated as connected.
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

#[cfg(test)]
mod tests {
    use super::McpServerInfo;
    use super::McpStatus;

    #[test]
    fn connected_and_failed_servers_decode_and_a_future_state_is_not_connected() {
        let servers: Vec<McpServerInfo> = serde_json::from_value(serde_json::json!([
            {"name": "github", "status": {"status": "connected"}, "title": "GitHub"},
            {"name": "files", "status": {"status": "failed", "error": "crashed"}},
            {"name": "later", "status": {"status": "reticulating"}}
        ]))
        .expect("servers");
        assert!(servers[0].status.is_connected());
        assert_eq!(servers[0].title.as_deref(), Some("GitHub"));
        assert_eq!(
            servers[1].status,
            McpStatus::Failed {
                error: "crashed".into()
            }
        );
        assert_eq!(servers[2].status, McpStatus::Unknown);
        assert!(!servers[2].status.is_connected());
    }
}
