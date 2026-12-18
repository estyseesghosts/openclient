//! Binding a discovered local service to one profile.
//!
//! Discovery alone is not trust. The caller decides, explicitly, that a
//! profile may use the installation that was discovered; that decision is a
//! [`LocalRegistrationBinding`]. These functions perform the two halves together:
//!
//! - [`bind_local_service`] is the explicit first use of a discovered service;
//! - [`load_local_service`] reconnects through a binding already stored in the
//!   profile and fails closed if the registered installation changed.
//!
//! In both cases the credential is written to, or read back from, the platform
//! secret store. The record's password is never returned directly, so a caller
//! cannot accidentally bypass the store.

use identity::ServerId;

use crate::capability::{grant, Grant, LocalRegistrationBinding, VerifiedLocalService};
use crate::registration::DiscoveredLocalService;
use crate::secret::{CredentialSlot, SecretRef, SecretStore, SecretStoreError, SecretString};

/// A profile that is allowed to use one validated local installation.
#[derive(Clone, Debug)]
pub struct LocalServiceProfile {
    server: ServerId,
    service: VerifiedLocalService,
    binding: LocalRegistrationBinding,
    endpoint: String,
    credential_ref: SecretRef,
    credential: Option<SecretString>,
    capabilities: Grant,
}

impl LocalServiceProfile {
    /// The profile this binding belongs to.
    #[must_use]
    pub const fn server(&self) -> ServerId {
        self.server
    }

    /// The service observation that was verified and bound.
    #[must_use]
    pub fn service(&self) -> &VerifiedLocalService {
        &self.service
    }

    /// The persisted trust decision.
    #[must_use]
    pub fn binding(&self) -> &LocalRegistrationBinding {
        &self.binding
    }

    /// The validated endpoint advertised by the service.
    #[must_use]
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// The credential-store reference to persist in the profile.
    #[must_use]
    pub fn credential_ref(&self) -> &SecretRef {
        &self.credential_ref
    }

    /// The credential loaded from the platform store, when the service uses one.
    #[must_use]
    pub fn credential(&self) -> Option<&SecretString> {
        self.credential.as_ref()
    }

    /// The capabilities granted by this binding.
    #[must_use]
    pub const fn capabilities(&self) -> &Grant {
        &self.capabilities
    }
}

/// An explicitly accepted local service could not be bound.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum LocalProfileError {
    /// The platform credential store failed.
    #[error("the platform credential store failed: {0}")]
    Secret(#[from] SecretStoreError),
    /// The record carried a password, but the store did not return it.
    #[error("the credential for server {server} is missing from the platform store")]
    MissingCredential {
        /// Profile that expected the credential.
        server: ServerId,
    },
    /// Discovery now names a different registration authority than the stored
    /// binding.
    #[error("the local registration source for server {server} changed; bind it again explicitly")]
    TrustChanged {
        /// Profile whose binding no longer matches.
        server: ServerId,
    },
}

/// Binds a discovered installation to `server` and stores its credential.
///
/// Call this only from an explicit "use the local service" action. It replaces
/// a credential left by an earlier binding for the same profile slot.
///
/// # Errors
///
/// Returns [`LocalProfileError`] when the service is not trusted for `server`,
/// or when its credential cannot be written to the secret store.
pub fn bind_local_service(
    server: ServerId,
    discovered: &DiscoveredLocalService,
    secrets: &dyn SecretStore,
) -> Result<LocalServiceProfile, LocalProfileError> {
    let service = discovered.service().clone();
    let binding = LocalRegistrationBinding::new(server, service.source().clone());
    let capabilities = require_trusted(server, &service, &binding)?;
    let (credential_ref, credential) = bind_credential(server, discovered, secrets)?;

    Ok(LocalServiceProfile {
        server,
        endpoint: service.endpoint().to_owned(),
        service,
        binding,
        credential_ref,
        credential,
        capabilities,
    })
}

/// Reloads a profile through a binding stored earlier.
///
/// The current registration must still name the bound installation. A
/// replacement service fails with [`LocalProfileError::TrustChanged`] instead
/// of silently inheriting local capabilities.
///
/// # Errors
///
/// Returns [`LocalProfileError::TrustChanged`] when the current registration
/// does not name the bound installation, and the credential error when the
/// stored secret cannot be read.
pub fn load_local_service(
    server: ServerId,
    discovered: &DiscoveredLocalService,
    binding: &LocalRegistrationBinding,
    secrets: &dyn SecretStore,
) -> Result<LocalServiceProfile, LocalProfileError> {
    let service = discovered.service().clone();
    let capabilities = require_trusted(server, &service, binding)?;
    let (credential_ref, credential) = load_credential(server, discovered, secrets)?;

    Ok(LocalServiceProfile {
        server,
        endpoint: service.endpoint().to_owned(),
        service,
        binding: binding.clone(),
        credential_ref,
        credential,
        capabilities,
    })
}

fn require_trusted(
    server: ServerId,
    service: &VerifiedLocalService,
    binding: &LocalRegistrationBinding,
) -> Result<Grant, LocalProfileError> {
    let capabilities = grant(server, Some(service), Some(binding));
    if capabilities.is_trusted_local() {
        Ok(capabilities)
    } else {
        Err(LocalProfileError::TrustChanged { server })
    }
}

fn bind_credential(
    server: ServerId,
    discovered: &DiscoveredLocalService,
    secrets: &dyn SecretStore,
) -> Result<(SecretRef, Option<SecretString>), LocalProfileError> {
    let reference = SecretRef::for_server(server, CredentialSlot::AuthToken);
    let Some(password) = discovered.password() else {
        // A record without a password means the binding no longer needs one.
        // Removing a stale value prevents an old secret from being attached.
        secrets.delete(&reference)?;
        return Ok((reference, None));
    };

    secrets.put(&reference, password)?;
    let credential = secrets
        .get(&reference)?
        .ok_or(LocalProfileError::MissingCredential { server })?;
    Ok((reference, Some(credential)))
}

fn load_credential(
    server: ServerId,
    discovered: &DiscoveredLocalService,
    secrets: &dyn SecretStore,
) -> Result<(SecretRef, Option<SecretString>), LocalProfileError> {
    let reference = SecretRef::for_server(server, CredentialSlot::AuthToken);
    let Some(password) = discovered.password() else {
        secrets.delete(&reference)?;
        return Ok((reference, None));
    };

    let Some(stored) = secrets.get(&reference)? else {
        // A lost credential is not silently restored from the record. The
        // caller must bind again, which is an explicit action.
        return Err(LocalProfileError::MissingCredential { server });
    };
    if stored.expose() == password.expose() {
        return Ok((reference, Some(stored)));
    }

    // The validated record is authoritative for the current password. Rotate
    // the stored value through the store and read it back.
    secrets.put(&reference, password)?;
    let credential = secrets
        .get(&reference)?
        .ok_or(LocalProfileError::MissingCredential { server })?;
    Ok((reference, Some(credential)))
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::Path;

    use identity::ServerId;

    use super::{bind_local_service, load_local_service, LocalProfileError};
    use crate::capability::{grant, Capability, LocalRegistrationBinding, LocalRegistrationSource};
    use crate::registration::{ServiceChannel, ServiceRegistrationFile};
    use crate::secret::{MemorySecretStore, SecretRef, SecretStore};

    const FIRST: &str = r#"{"id":"svc_1","version":"2.3.0","url":"http://127.0.0.1:4096","pid":4242,"password":"first"}"#;
    const SECOND: &str = r#"{"id":"svc_2","version":"2.3.0","url":"http://127.0.0.1:4097","pid":4243,"password":"second"}"#;

    fn write_record(root: &Path, body: &str) {
        let directory = root.join("opencode");
        fs::create_dir_all(&directory).expect("state directory should be created");
        let path = directory.join(ServiceChannel::Local.file_name());
        fs::write(&path, body).expect("record should be written");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600))
                .expect("record permissions should be private");
        }
    }

    fn discover(root: &Path) -> crate::registration::DiscoveredLocalService {
        ServiceRegistrationFile::new(root, ServiceChannel::Local)
            .discover()
            .expect("record should be valid")
            .expect("record should exist")
    }

    #[test]
    fn binding_stores_and_reloads_the_credential() {
        let root = crate::registration::private_temp_root();
        write_record(root.path(), FIRST);
        let server = ServerId::new();
        let secrets = MemorySecretStore::new();
        let discovered = discover(root.path());

        let bound = bind_local_service(server, &discovered, &secrets)
            .expect("first binding should succeed");
        assert_eq!(
            bound.binding().source().channel(),
            crate::registration::ServiceChannel::Local
        );
        assert_eq!(bound.endpoint(), "http://127.0.0.1:4096/");
        assert_eq!(
            bound
                .credential()
                .expect("credential should be loaded")
                .expose(),
            "first"
        );
        assert!(bound.capabilities().allows(Capability::StartLocalService));

        let loaded = load_local_service(server, &discovered, bound.binding(), &secrets)
            .expect("reload should succeed");
        assert_eq!(
            loaded
                .credential()
                .expect("credential should be loaded")
                .expose(),
            "first"
        );
    }

    #[test]
    fn a_restarted_generation_keeps_local_trust() {
        let root = crate::registration::private_temp_root();
        write_record(root.path(), FIRST);
        let server = ServerId::new();
        let secrets = MemorySecretStore::new();
        let bound = bind_local_service(server, &discover(root.path()), &secrets)
            .expect("first binding should succeed");

        // A restart writes a new UUID, PID and port in the same source.
        write_record(root.path(), SECOND);
        let replacement = discover(root.path());
        let loaded = load_local_service(server, &replacement, bound.binding(), &secrets)
            .expect("a normal restart is not a trust change");
        assert_eq!(loaded.service().service_id(), Some("svc_2"));
        assert!(loaded.capabilities().is_trusted_local());
    }

    #[test]
    fn a_different_registration_source_fails_closed() {
        let root = crate::registration::private_temp_root();
        write_record(root.path(), FIRST);
        let server = ServerId::new();
        let secrets = MemorySecretStore::new();
        let _bound = bind_local_service(server, &discover(root.path()), &secrets)
            .expect("first binding should succeed");
        let foreign = LocalRegistrationBinding::new(
            server,
            LocalRegistrationSource::new(
                crate::registration::ServiceChannel::Default,
                root.path().join("opencode").join("service.json"),
            ),
        );

        let error = load_local_service(server, &discover(root.path()), &foreign, &secrets)
            .expect_err("another registration authority must not be trusted");
        assert!(matches!(error, LocalProfileError::TrustChanged { .. }));
        let capabilities = grant(
            server,
            Some(discover(root.path()).service()),
            Some(&foreign),
        );
        assert!(!capabilities.is_trusted_local());
        assert!(capabilities.require(Capability::StartLocalService).is_err());
    }

    #[test]
    fn an_unbound_installation_grants_nothing() {
        let root = crate::registration::private_temp_root();
        write_record(root.path(), FIRST);
        let server = ServerId::new();
        let discovered = discover(root.path());

        let capabilities = grant(server, Some(discovered.service()), None);
        assert!(!capabilities.is_trusted_local());
        assert!(capabilities
            .require(Capability::DiscoverLocalService)
            .is_err());

        let secrets = MemorySecretStore::new();
        let other = ServerId::new();
        let foreign = LocalRegistrationBinding::new(
            other,
            LocalRegistrationSource::new(
                crate::registration::ServiceChannel::Default,
                "foreign/service.json",
            ),
        );
        let error = load_local_service(server, &discovered, &foreign, &secrets)
            .expect_err("another profile's binding must not transfer");
        assert!(matches!(error, LocalProfileError::TrustChanged { .. }));
    }

    #[test]
    fn a_removed_password_removes_the_stored_credential() {
        let root = crate::registration::private_temp_root();
        write_record(root.path(), FIRST);
        let server = ServerId::new();
        let secrets = MemorySecretStore::new();
        let bound = bind_local_service(server, &discover(root.path()), &secrets)
            .expect("first binding should succeed");

        write_record(
            root.path(),
            r#"{"id":"svc_1","version":"2.3.0","url":"http://127.0.0.1:4096","pid":4242}"#,
        );
        let loaded = load_local_service(server, &discover(root.path()), bound.binding(), &secrets)
            .expect("reload should succeed");

        assert!(loaded.credential().is_none());
        assert!(secrets
            .get(&SecretRef::for_server(
                server,
                crate::secret::CredentialSlot::AuthToken
            ))
            .expect("lookup should succeed")
            .is_none());
    }

    #[test]
    fn a_missing_stored_credential_is_not_replaced_from_the_record() {
        let root = crate::registration::private_temp_root();
        write_record(root.path(), FIRST);
        let server = ServerId::new();
        let secrets = MemorySecretStore::new();
        let bound = bind_local_service(server, &discover(root.path()), &secrets)
            .expect("first binding should succeed");

        secrets
            .delete(&SecretRef::for_server(
                server,
                crate::secret::CredentialSlot::AuthToken,
            ))
            .expect("delete should succeed");
        let error = load_local_service(server, &discover(root.path()), bound.binding(), &secrets)
            .expect_err("missing stored credential must fail");

        assert!(matches!(error, LocalProfileError::MissingCredential { .. }));
    }

    #[test]
    fn a_rotated_password_is_written_through_the_store() {
        let root = crate::registration::private_temp_root();
        write_record(root.path(), FIRST);
        let server = ServerId::new();
        let secrets = MemorySecretStore::new();
        let bound = bind_local_service(server, &discover(root.path()), &secrets)
            .expect("first binding should succeed");

        write_record(
            root.path(),
            r#"{"id":"svc_1","version":"2.3.0","url":"http://127.0.0.1:4096","pid":4242,"password":"rotated"}"#,
        );
        let loaded = load_local_service(server, &discover(root.path()), bound.binding(), &secrets)
            .expect("reload should succeed");

        assert_eq!(
            loaded
                .credential()
                .expect("credential should be loaded")
                .expose(),
            "rotated"
        );
        assert_eq!(
            secrets
                .get(&SecretRef::for_server(
                    server,
                    crate::secret::CredentialSlot::AuthToken
                ))
                .expect("lookup should succeed")
                .expect("credential should exist")
                .expose(),
            "rotated"
        );
    }

    #[test]
    fn a_record_without_an_identifier_can_be_bound() {
        let root = crate::registration::private_temp_root();
        write_record(root.path(), r#"{"url":"http://localhost:4096","pid":1}"#);

        let server = ServerId::new();
        let secrets = MemorySecretStore::new();
        let discovered = discover(root.path());
        let bound = bind_local_service(server, &discovered, &secrets)
            .expect("an identifier-less record is bound by its source");
        assert_eq!(bound.service().service_id(), None);
        assert!(bound.capabilities().is_trusted_local());
    }
}
