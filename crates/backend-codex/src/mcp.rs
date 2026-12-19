//! Codex MCP server status and its read-only resource inventory.
//!
//! `mcpServerStatus/list` answers both surfaces: each server's connection
//! state and the resources and URI templates it exposes. This module only
//! reads; it never starts, authenticates or reconfigures a server.

use harness_api::BackendError;
use harness_api::McpResource;
use harness_api::McpResourceCatalog;
use harness_api::McpResourceTemplate;
use harness_api::McpServerInfo;
use harness_api::McpStatus;
use serde::Deserialize;
use serde_json::json;

use crate::connection::CodexConnection;

/// Status pages per read. Bounded so a repeating cursor cannot loop.
const PAGES: u32 = 20;

/// One server as `mcpServerStatus/list` reports it. Fields this adapter does
/// not read (tools, capabilities, metadata) are ignored by serde.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ServerStatus {
    name: String,
    auth_status: AuthStatus,
    #[serde(default)]
    runtime_status: Option<RuntimeStatus>,
    #[serde(default)]
    server_info: Option<ServerInfo>,
    #[serde(default)]
    plugin_id: Option<String>,
    resources: Vec<Resource>,
    resource_templates: Vec<ResourceTemplate>,
    #[serde(default)]
    tools_error: Option<String>,
}

/// The authentication state Codex reports for one server.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
enum AuthStatus {
    Unknown,
    Unsupported,
    NotLoggedIn,
    BearerToken,
    OAuth,
    /// A state this build does not know. It is never read as authenticated.
    #[serde(other)]
    Other,
}

/// The thread-runtime connection state, when Codex has one.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
enum RuntimeStatus {
    NotStarted,
    Starting,
    Connected,
    AuthenticationRequired,
    Failed,
    Cancelled,
    Disabled,
    /// A state this build does not know. It is never read as connected.
    #[serde(other)]
    Other,
}

/// Presentation metadata an initialized MCP server advertised.
#[derive(Debug, Deserialize)]
struct ServerInfo {
    #[serde(default)]
    title: Option<String>,
}

/// One addressable resource.
#[derive(Debug, Deserialize)]
struct Resource {
    name: String,
    uri: String,
}

/// One URI template, kept apart from addressable resources.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResourceTemplate {
    name: String,
    uri_template: String,
}

/// One page of server status.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    data: Vec<ServerStatus>,
    #[serde(default)]
    next_cursor: Option<String>,
}

/// The neutral status for one reported server.
///
/// Authentication wins over the runtime state: a server that says it is not
/// logged in is `NeedsAuth` even when a stale runtime state says connected.
fn status(server: &ServerStatus) -> McpStatus {
    let needs_auth = matches!(server.auth_status, AuthStatus::NotLoggedIn)
        || matches!(
            server.runtime_status.as_ref(),
            Some(RuntimeStatus::AuthenticationRequired)
        );
    if needs_auth {
        return McpStatus::NeedsAuth {
            error: server
                .tools_error
                .clone()
                .unwrap_or_else(|| "authentication required".to_owned()),
        };
    }
    match server.runtime_status.as_ref() {
        Some(RuntimeStatus::Connected) => McpStatus::Connected,
        Some(RuntimeStatus::Starting | RuntimeStatus::NotStarted) => McpStatus::Pending,
        Some(RuntimeStatus::Disabled) => McpStatus::Disabled,
        Some(RuntimeStatus::Failed) => McpStatus::Failed {
            error: server
                .tools_error
                .clone()
                .unwrap_or_else(|| "the MCP server failed to start".to_owned()),
        },
        Some(RuntimeStatus::Cancelled) => McpStatus::Failed {
            error: "the MCP server start was cancelled".to_owned(),
        },
        Some(RuntimeStatus::AuthenticationRequired) => McpStatus::NeedsAuth {
            error: server
                .tools_error
                .clone()
                .unwrap_or_else(|| "authentication required".to_owned()),
        },
        Some(RuntimeStatus::Other) | None => McpStatus::Unknown,
    }
}

fn server_info(server: &ServerStatus) -> McpServerInfo {
    McpServerInfo {
        name: server.name.clone(),
        status: status(server),
        title: server
            .server_info
            .as_ref()
            .and_then(|info| info.title.clone()),
        // Codex names the plugin that supplied a server; that is the only
        // integration identity it reports.
        integration_id: server.plugin_id.clone(),
    }
}

fn resource_catalog(servers: &[ServerStatus]) -> McpResourceCatalog {
    let mut catalog = McpResourceCatalog::default();
    for server in servers {
        for resource in &server.resources {
            catalog.resources.push(McpResource {
                server: server.name.clone(),
                name: resource.name.clone(),
                uri: resource.uri.clone(),
            });
        }
        for template in &server.resource_templates {
            catalog.templates.push(McpResourceTemplate {
                server: server.name.clone(),
                name: template.name.clone(),
                uri_template: template.uri_template.clone(),
            });
        }
    }
    catalog
}

impl CodexConnection {
    /// Every status page, aggregated. An empty list is a real answer.
    async fn inventory(&self) -> Result<Vec<ServerStatus>, BackendError> {
        let mut servers = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..PAGES {
            let page: Page = self
                .ask(
                    "mcpServerStatus/list",
                    json!({ "cursor": cursor.as_deref(), "detail": "full" }),
                )
                .await?;
            servers.extend(page.data);
            match page.next_cursor {
                Some(next) if Some(&next) != cursor.as_ref() => cursor = Some(next),
                _ => break,
            }
        }
        Ok(servers)
    }

    pub(crate) async fn read_mcp_servers(&self) -> Result<Vec<McpServerInfo>, BackendError> {
        if !self.live().await?.mcp_inventory {
            return Err(BackendError::unsupported("Codex MCP status"));
        }
        Ok(self.inventory().await?.iter().map(server_info).collect())
    }

    pub(crate) async fn read_mcp_resource_catalog(
        &self,
    ) -> Result<McpResourceCatalog, BackendError> {
        if !self.live().await?.mcp_inventory {
            return Err(BackendError::unsupported("Codex MCP resources"));
        }
        Ok(resource_catalog(&self.inventory().await?))
    }
}

#[cfg(test)]
mod tests {
    use harness_api::McpStatus;
    use serde_json::json;

    use super::status;
    use super::ServerStatus;

    fn server(value: serde_json::Value) -> ServerStatus {
        serde_json::from_value(value).expect("a server status")
    }

    #[test]
    fn authentication_wins_over_a_stale_connected_state() {
        let reported = server(json!({
            "name": "s", "authStatus": "notLoggedIn", "runtimeStatus": "connected",
            "resources": [], "resourceTemplates": [], "tools": {}
        }));
        assert!(matches!(status(&reported), McpStatus::NeedsAuth { .. }));
    }

    #[test]
    fn every_runtime_state_maps_to_a_known_neutral_state() {
        for (runtime, expected) in [
            ("connected", McpStatus::Connected),
            ("starting", McpStatus::Pending),
            ("notStarted", McpStatus::Pending),
            ("disabled", McpStatus::Disabled),
            (
                "failed",
                McpStatus::Failed {
                    error: "the MCP server failed to start".to_owned(),
                },
            ),
            (
                "cancelled",
                McpStatus::Failed {
                    error: "the MCP server start was cancelled".to_owned(),
                },
            ),
            ("a-future-state", McpStatus::Unknown),
        ] {
            let reported = server(json!({
                "name": "s", "authStatus": "unsupported", "runtimeStatus": runtime,
                "resources": [], "resourceTemplates": [], "tools": {}
            }));
            assert_eq!(status(&reported), expected, "{runtime}");
        }
    }

    #[test]
    fn an_absent_runtime_state_is_unknown_not_connected() {
        let reported = server(json!({
            "name": "s", "authStatus": "unsupported",
            "resources": [], "resourceTemplates": [], "tools": {}
        }));
        assert_eq!(status(&reported), McpStatus::Unknown);
    }
}
