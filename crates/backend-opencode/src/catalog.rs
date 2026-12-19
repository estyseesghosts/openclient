//! Translation between OpenCode catalog DTOs and the neutral catalog types.

use std::collections::BTreeMap;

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

/// Translates one addressable MCP resource.
#[must_use]
pub fn mcp_resource(value: &wire::McpResource) -> domain::McpResource {
    domain::McpResource {
        server: value.server.clone(),
        name: value.name.clone(),
        uri: value.uri.clone(),
    }
}

/// Translates one MCP URI template without promoting it to a resource.
#[must_use]
pub fn mcp_resource_template(value: &wire::McpResourceTemplate) -> domain::McpResourceTemplate {
    domain::McpResourceTemplate {
        server: value.server.clone(),
        name: value.name.clone(),
        uri_template: value.uri_template.clone(),
    }
}

/// Translates the resource catalog, keeping resources and templates apart.
#[must_use]
pub fn mcp_resource_catalog(value: &wire::McpResourceCatalog) -> domain::McpResourceCatalog {
    domain::McpResourceCatalog {
        resources: value.resources.iter().map(mcp_resource).collect(),
        templates: value.templates.iter().map(mcp_resource_template).collect(),
    }
}

/// Translates one listed skill, dropping any file body or path the wire
/// carried alongside it.
#[must_use]
pub(crate) fn skill_summary(value: &wire::SkillSummary) -> domain::SkillSummary {
    domain::SkillSummary {
        id: value.id.clone(),
        name: value.name.clone(),
        description: value.description.clone(),
        autoinvoke: value.autoinvoke,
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

/// Translates one MCP server configuration for `experimental.mcp.add`.
///
/// A remote server that requires OAuth is refused here, before any request:
/// provider authentication and credentialing are outside this contract.
///
/// # Errors
///
/// Returns an `InvalidRequest` error when the remote configuration requires
/// OAuth.
pub(crate) fn mcp_config(
    config: &domain::McpServerConfig,
) -> Result<wire::McpConfig, domain::BackendError> {
    let disabled = config.disabled.then_some(true);
    match &config.transport {
        domain::McpTransport::Local(local) => Ok(wire::McpConfig::Local(wire::McpLocalConfig {
            command: local.command.clone(),
            cwd: local.cwd.clone(),
            environment: local.environment.clone(),
            disabled,
            extra: BTreeMap::new(),
        })),
        domain::McpTransport::Remote(remote) => {
            let oauth = match remote.auth {
                domain::McpAuth::Unspecified => None,
                domain::McpAuth::Disabled => Some(wire::McpOAuth::Disabled(false)),
                domain::McpAuth::Required => {
                    return Err(domain::BackendError::new(
                        domain::ErrorKind::InvalidRequest,
                        format!(
                            "MCP server {} requires OAuth; provider authentication is not part of this operation",
                            config.name
                        ),
                    ));
                }
            };
            Ok(wire::McpConfig::Remote(wire::McpRemoteConfig {
                url: remote.url.clone(),
                headers: remote.headers.clone(),
                oauth,
                disabled,
                extra: BTreeMap::new(),
            }))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::mcp_config;
    use super::mcp_resource_catalog;

    #[test]
    fn a_template_is_not_a_resource_and_an_empty_catalog_stays_empty() {
        let wire = protocol_v2::McpResourceCatalog {
            resources: vec![protocol_v2::McpResource {
                server: "files".into(),
                name: "readme".into(),
                uri: "file:///readme".into(),
            }],
            templates: vec![protocol_v2::McpResourceTemplate {
                server: "files".into(),
                name: "by-id".into(),
                uri_template: "file:///{id}".into(),
            }],
        };
        let catalog = mcp_resource_catalog(&wire);
        assert_eq!(catalog.resources.len(), 1);
        assert_eq!(catalog.resources[0].uri, "file:///readme");
        assert_eq!(catalog.templates.len(), 1);
        assert_eq!(catalog.templates[0].uri_template, "file:///{id}");
        assert!(!catalog.is_empty());

        let empty = mcp_resource_catalog(&protocol_v2::McpResourceCatalog::default());
        assert!(empty.is_empty());
        assert!(empty.resources.is_empty());
        assert!(empty.templates.is_empty());
    }

    fn server(name: &str, transport: harness_api::McpTransport) -> harness_api::McpServerConfig {
        harness_api::McpServerConfig {
            name: name.to_owned(),
            disabled: false,
            transport,
        }
    }

    #[test]
    fn local_and_unauthenticated_remote_configurations_map_to_the_pinned_shape() {
        let local = server(
            "files",
            harness_api::McpTransport::Local(harness_api::McpLocalTransport {
                command: vec!["node".into(), "server.js".into()],
                cwd: Some("/srv/mcp".into()),
                environment: std::collections::BTreeMap::from([("A".into(), "1".into())]),
            }),
        );
        let wire = mcp_config(&local).expect("local configuration maps");
        let protocol_v2::McpConfig::Local(wire) = wire else {
            panic!("a local transport must map to a local configuration");
        };
        assert_eq!(wire.command, ["node", "server.js"]);
        assert_eq!(wire.cwd.as_deref(), Some("/srv/mcp"));
        assert_eq!(wire.environment["A"], "1");
        assert_eq!(wire.disabled, None);

        let remote = server(
            "remote",
            harness_api::McpTransport::Remote(harness_api::McpRemoteTransport {
                url: "https://mcp.example.test".into(),
                headers: std::collections::BTreeMap::new(),
                auth: harness_api::McpAuth::Disabled,
            }),
        );
        let wire = mcp_config(&remote).expect("an OAuth opt-out maps");
        let protocol_v2::McpConfig::Remote(wire) = wire else {
            panic!("a remote transport must map to a remote configuration");
        };
        assert_eq!(
            wire.oauth,
            Some(protocol_v2::McpOAuth::Disabled(false)),
            "an explicit opt-out is sent, not dropped"
        );
    }

    #[test]
    fn a_remote_oauth_requirement_is_refused_before_it_becomes_wire() {
        let remote = server(
            "remote",
            harness_api::McpTransport::Remote(harness_api::McpRemoteTransport {
                url: "https://mcp.example.test".into(),
                headers: std::collections::BTreeMap::new(),
                auth: harness_api::McpAuth::Required,
            }),
        );
        let error = mcp_config(&remote).expect_err("OAuth mutation is refused");
        assert_eq!(error.kind, harness_api::ErrorKind::InvalidRequest);
        assert!(error.message.contains("OAuth"), "{error}");
        assert!(error.message.contains("remote"), "{error}");
    }
}
