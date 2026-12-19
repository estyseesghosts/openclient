//! MCP server discovery (`mcp.list`) and configuration.
//!
//! Tool names are only attributed to an MCP server the location actually
//! reports. An unknown prefix is never turned into a guessed server label.
//! Configuration models follow the pinned schema's `Mcp.LocalConfigEncoded`
//! and `Mcp.RemoteConfigEncoded`; fields this build does not name are kept in
//! `extra` so a configuration round-trips without silent loss.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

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

/// Request body for `experimental.mcp.add`.
///
/// The route installs a server or replaces the existing one with the same
/// name, so there is no separate update operation.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct McpAddRequest {
    /// Server configuration to install.
    pub config: McpConfig,
}

/// One MCP server configuration accepted by `experimental.mcp.add`.
///
/// The `type` tag selects the transport. A configuration this build cannot
/// interpret fails to decode rather than being guessed.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum McpConfig {
    /// A process the server launches (stdio).
    Local(McpLocalConfig),
    /// An HTTP endpoint the server connects to.
    Remote(McpRemoteConfig),
}

/// A locally launched MCP server.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct McpLocalConfig {
    /// Executable and arguments.
    pub command: Vec<String>,
    /// Working directory for the process.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// Extra environment variables.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub environment: BTreeMap<String, String>,
    /// Whether the server starts disabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disabled: Option<bool>,
    /// Fields this build does not name, preserved as reported.
    #[serde(flatten, default)]
    pub extra: BTreeMap<String, Value>,
}

/// A remote MCP server.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct McpRemoteConfig {
    /// Endpoint URL.
    pub url: String,
    /// Extra request headers.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    /// OAuth declaration. Its presence is what marks a server as
    /// requiring authentication.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oauth: Option<McpOAuth>,
    /// Whether the server starts disabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disabled: Option<bool>,
    /// Fields this build does not name, preserved as reported.
    #[serde(flatten, default)]
    pub extra: BTreeMap<String, Value>,
}

/// OAuth declaration on a remote MCP server.
///
/// The pinned schema allows an OAuth client configuration object or the
/// literal `false`. The client only ever constructs `Disabled(false)`; the
/// other value is kept so a decoded configuration re-encodes unchanged.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(untagged)]
pub enum McpOAuth {
    /// Explicit opt-out. Only `false` is valid on the wire.
    Disabled(bool),
    /// OAuth client configuration, kept as the server defines it.
    Configured(Value),
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::McpAddRequest;
    use super::McpConfig;
    use super::McpOAuth;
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

    #[test]
    fn a_local_configuration_round_trips_with_unnamed_fields() {
        let original = json!({
            "config": {
                "type": "local",
                "command": ["node", "server.js"],
                "cwd": "/srv/mcp",
                "environment": {"TOKEN": "not-a-real-secret"},
                "disabled": false,
                "futureOption": {"nested": true}
            }
        });
        let request: McpAddRequest = serde_json::from_value(original.clone())
            .expect("local configuration matches the pinned contract");
        let McpConfig::Local(local) = &request.config else {
            panic!("a local tag must decode as a local configuration");
        };
        assert_eq!(local.command, ["node".to_owned(), "server.js".to_owned()]);
        assert_eq!(local.disabled, Some(false));
        assert_eq!(local.extra["futureOption"], json!({"nested": true}));
        let encoded = serde_json::to_value(&request).expect("encode");
        assert_eq!(encoded, original, "an unnamed field must survive");
    }

    #[test]
    fn a_remote_configuration_keeps_its_oauth_declaration_and_future_fields() {
        let original = json!({
            "config": {
                "type": "remote",
                "url": "https://mcp.example.test",
                "headers": {"X-Client": "openclient"},
                "oauth": {"clientId": "abc", "scopes": ["tools"]},
                "futureField": 7
            }
        });
        let request: McpAddRequest = serde_json::from_value(original.clone())
            .expect("remote configuration matches the pinned contract");
        let McpConfig::Remote(remote) = &request.config else {
            panic!("a remote tag must decode as a remote configuration");
        };
        assert!(
            matches!(remote.oauth, Some(McpOAuth::Configured(_))),
            "an object OAuth declaration is a configured requirement"
        );
        assert_eq!(remote.extra["futureField"], json!(7));
        let encoded = serde_json::to_value(&request).expect("encode");
        assert_eq!(encoded, original, "an unnamed field must survive");

        let disabled: McpAddRequest = serde_json::from_value(json!({
            "config": {"type": "remote", "url": "https://mcp.example.test", "oauth": false}
        }))
        .expect("explicit opt-out decodes");
        let McpConfig::Remote(remote) = &disabled.config else {
            panic!("a remote tag must decode as a remote configuration");
        };
        assert_eq!(remote.oauth, Some(McpOAuth::Disabled(false)));
    }
}
