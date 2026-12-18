//! Connector configuration for a registered harness.

use std::sync::Arc;

use backend_opencode::OpenCodeConnector;
use harness_api::ConnectionIdentity;
use harness_api::Connector;
use harness_api::HarnessKind;
use platform_api::SecretStore;
use storage_redb::StorageError;
use storage_redb::Store;
use transport::ClientLimits;
use transport::Credential;
use transport::ServerEndpoint;

use crate::ProfileError;

/// Connector preparation for the exact registered identity.
#[non_exhaustive]
pub enum ProfileConnector {
    /// The profile is configured. The supervisor still has to connect and
    /// establish protocol and session readiness.
    Configured(Arc<dyn Connector>),
    /// The requested identity is absent from storage.
    Missing,
    /// The daemon socket path cannot be resolved from this profile.
    NeedsExternalSetup,
}

impl std::fmt::Debug for ProfileConnector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Configured(_) => f.debug_tuple("Configured").finish_non_exhaustive(),
            Self::Missing => f.write_str("Missing"),
            Self::NeedsExternalSetup => f.write_str("NeedsExternalSetup"),
        }
    }
}

/// Resolves the current stored binding without starting or stopping a daemon.
///
/// OpenCode uses its existing pairing credential and local trust checks.
/// Codex is configured for attachment to the user's daemon.
///
/// # Errors
///
/// Returns [`StorageError::HarnessMismatch`] when the stored profile belongs to
/// another harness, and the errors of [`crate::resolve_stored`] or the profile
/// read otherwise.
pub fn registered_connector(
    store: &Store,
    secrets: &dyn SecretStore,
    identity: &ConnectionIdentity,
    limits: ClientLimits,
) -> Result<ProfileConnector, ProfileError> {
    let server = identity.server();
    let Some(profile) = store.profile(server)? else {
        return Ok(ProfileConnector::Missing);
    };
    if profile.harness != identity.harness() {
        return Err(StorageError::HarnessMismatch.into());
    }
    match profile.harness {
        HarnessKind::OpenCode => {
            let Some(resolved) = crate::resolve_stored(store, secrets, server)? else {
                return Ok(ProfileConnector::Missing);
            };
            Ok(ProfileConnector::Configured(opencode_connector(
                resolved.endpoint().clone(),
                resolved.credential().cloned(),
                limits,
            )))
        }
        HarnessKind::Codex => {
            let Some(connector) = crate::codex_connector(store, server)? else {
                return Ok(ProfileConnector::NeedsExternalSetup);
            };
            Ok(ProfileConnector::Configured(connector))
        }
        HarnessKind::Amaretto => {
            let Some(connector) = crate::amaretto_connector(store, server)? else {
                return Ok(ProfileConnector::NeedsExternalSetup);
            };
            Ok(ProfileConnector::Configured(connector))
        }
    }
}

/// Builds the connector a supervisor takes for one OpenCode service generation.
#[must_use]
pub fn opencode_connector(
    endpoint: ServerEndpoint,
    credential: Option<Credential>,
    limits: ClientLimits,
) -> Arc<dyn Connector> {
    OpenCodeConnector::shared(endpoint, credential, limits)
}
