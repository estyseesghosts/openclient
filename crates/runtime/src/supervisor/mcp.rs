//! MCP server reads and changes for one location.

use super::location_catalogs::CatalogKind;
use super::{Actor, CallerSettlement, Completion};
use crate::commands::CommandOutcome;
use harness_api::McpAuth;
use harness_api::McpServerConfig;
use harness_api::McpTransport;
use tokio::sync::oneshot;

/// One MCP change, so one handler covers all four routes.
pub(super) enum McpChange {
    Add(McpServerConfig),
    Remove(String),
    Connect(String),
    Disconnect(String),
}

impl McpChange {
    /// The server this change names.
    fn server(&self) -> &str {
        match self {
            Self::Add(config) => &config.name,
            Self::Remove(name) | Self::Connect(name) | Self::Disconnect(name) => name,
        }
    }
}

impl Actor {
    /// Reads the MCP resources and templates one location reports.
    pub(super) fn mcp_resources(
        &mut self,
        directory: String,
        completion: oneshot::Sender<Result<harness_api::McpResourceCatalog, String>>,
    ) {
        if !self.supports(harness_api::Feature::McpResources) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(
                completion.send(Err(self
                    .refusal("this server does not support MCP resources")
                    .into())),
            );
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline; MCP resources cannot be read".into())));
            return;
        };
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            Err("the MCP resource read was cancelled before dispatch".into()),
            Err("connection changed before the MCP resources were read".into()),
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(client.catalogs().mcp_resources(&directory)).await;
            let completion = settle.take_sender();
            Completion::McpResources {
                epoch,
                completion,
                result,
            }
        });
    }

    /// Installs, removes, connects or disconnects one MCP server.
    pub(super) fn mcp_change(
        &mut self,
        directory: String,
        change: McpChange,
        completion: oneshot::Sender<CommandOutcome>,
    ) {
        let refused = |reason: &str| CommandOutcome::NotAdmitted {
            reason: reason.into(),
        };
        let feature = match change {
            McpChange::Add(_) | McpChange::Remove(_) => harness_api::Feature::McpMutation,
            McpChange::Connect(_) | McpChange::Disconnect(_) => harness_api::Feature::McpConnection,
        };
        if !self.supports(feature) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(refused(
                self.refusal("this server does not support MCP server changes"),
            )));
            return;
        }
        if let McpChange::Add(config) = &change {
            if matches!(
                &config.transport,
                McpTransport::Remote(remote) if remote.auth == McpAuth::Required
            ) {
                // OAuth is never attempted here: the adapter would refuse it
                // anyway, and signing in is the server owner's business.
                drop(completion.send(refused(
                    "this server requires OAuth; sign in with the server's own tooling, then add it without OAuth",
                )));
                return;
            }
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(refused("offline; the MCP server was not changed")));
            return;
        };
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            refused("the MCP change was cancelled before dispatch"),
            CommandOutcome::Unknown {
                reason: "connection changed before the MCP change was known".into(),
            },
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result = match &change {
                McpChange::Add(config) => {
                    super::bounded_request(client.catalogs().add_mcp_server(&directory, config))
                        .await
                }
                McpChange::Remove(name) => {
                    super::bounded_request(client.catalogs().remove_mcp_server(&directory, name))
                        .await
                }
                McpChange::Connect(name) => {
                    super::bounded_request(client.catalogs().connect_mcp_server(&directory, name))
                        .await
                }
                McpChange::Disconnect(name) => {
                    super::bounded_request(
                        client.catalogs().disconnect_mcp_server(&directory, name),
                    )
                    .await
                }
            };
            let completion = settle.take_sender();
            Completion::McpMutation {
                epoch,
                location: directory,
                server: change.server().to_owned(),
                completion,
                result,
            }
        });
    }

    /// Applies one MCP resource read to its requester.
    pub(super) fn complete_mcp_resources(&mut self, completion: Completion) {
        let Completion::McpResources {
            epoch,
            completion,
            result,
        } = completion
        else {
            return;
        };
        let outcome = if epoch != self.connection.epoch {
            Err("connection changed before the MCP resources were read".into())
        } else {
            result.map_err(|error| error.message)
        };
        // The requester may have stopped waiting; a lost reply is not an error.
        drop(completion.send(outcome));
    }

    /// Reports one MCP change and re-reads the catalog it affected.
    pub(super) fn complete_mcp_mutation(&mut self, completion: Completion) {
        let Completion::McpMutation {
            epoch,
            location,
            server,
            completion,
            result,
        } = completion
        else {
            return;
        };
        let outcome = if epoch != self.connection.epoch {
            CommandOutcome::Unknown {
                reason: "connection changed before the MCP change was known".into(),
            }
        } else {
            match result {
                Ok(()) => {
                    self.connection.last_error = None;
                    let entry = self.catalogs.locations.entry(&location);
                    entry.invalidate(CatalogKind::Mcp);
                    self.refresh_catalog(CatalogKind::Mcp, location);
                    CommandOutcome::Succeeded
                }
                Err(error) => {
                    self.connection.last_error = Some(error.message.clone());
                    CommandOutcome::Rejected {
                        reason: format!("{server}: {}", error.message),
                    }
                }
            }
        };
        // The requester may have stopped waiting; a lost reply is not an error.
        drop(completion.send(outcome));
        self.publish();
    }
}
