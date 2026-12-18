//! Unverified build stubs for every non-Windows target.
//!
//! These targets expose the same application-facing surface as the Windows
//! adapter, but no native credential store has been implemented or tested.
//! Every secret-store operation fails closed. Discovery uses the shared
//! validated registration-file reading, so it cannot diverge from profiles
//! discovery; binding still fails here because the secret store refuses.
//!
//! This module exists to keep the workspace buildable and to make the
//! unverified status explicit in code and diagnostics. It is not a product
//! claim; see `sandcat/docs/release-checklist.md` for the native-testing gate.

use crate::registration::{
    discover_first_registered, state_home, DiscoveredLocalService, RegistrationError,
};
use crate::secret::{SecretRef, SecretStore, SecretStoreError, SecretString};

/// Human-readable status for diagnostics, logs and release notes.
#[cfg_attr(
    any(windows, target_os = "linux"),
    expect(
        unreachable_pub,
        reason = "re-exported from lib.rs only on targets without a native credential store"
    )
)]
pub const PLATFORM_STATUS: &str =
    "unverified build stub: native credential storage is not implemented or tested on this platform";
/// A fail-closed stand-in for the Windows Credential Manager adapter.
///
/// `open()` always fails. The [`SecretStore`] implementation is present so the
/// type can still be named by shared application code, but no instance can be
/// constructed through the public API.
pub struct UnverifiedSecretStore {
    // OC-13#16: a private field makes the type non-constructible
    // outside this crate, so the documented "no instance can be
    // constructed through the public API" is true, not just intended.
    _sealed: (),
}

impl std::fmt::Debug for UnverifiedSecretStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnverifiedSecretStore")
            .finish_non_exhaustive()
    }
}

impl UnverifiedSecretStore {
    /// Refuses to open because this platform has no tested adapter.
    ///
    /// # Errors
    ///
    /// Always returns [`SecretStoreError`]: this platform has no tested adapter.
    pub fn open() -> Result<Self, SecretStoreError> {
        Err(unsupported())
    }
}

impl SecretStore for UnverifiedSecretStore {
    fn put(&self, _reference: &SecretRef, _secret: &SecretString) -> Result<(), SecretStoreError> {
        Err(unsupported())
    }

    fn get(&self, _reference: &SecretRef) -> Result<Option<SecretString>, SecretStoreError> {
        Err(unsupported())
    }

    fn delete(&self, _reference: &SecretRef) -> Result<bool, SecretStoreError> {
        Err(unsupported())
    }
}

/// Discovers a local service registration by the same validated file
/// reading every platform uses, released channel first.
///
/// Discovery alone grants nothing: binding still needs a working secret
/// store, which this stub refuses, so callers on unverified platforms must
/// use manual pairing. Keeping the read here stops this helper from
/// silently diverging from profiles discovery, which works on Unix.
///
/// # Errors
///
/// Returns the errors of [`state_home`] and of reading the registration file.
pub fn discover_local_service() -> Result<Option<DiscoveredLocalService>, RegistrationError> {
    discover_first_registered(&state_home()?)
}

/// Refuses to open external URLs on unverified platforms.
///
/// # Errors
///
/// Always returns the platform status message, because no URL is opened here.
pub fn open_external_url(_url: &str) -> Result<(), String> {
    Err(PLATFORM_STATUS.to_owned())
}

fn unsupported() -> SecretStoreError {
    SecretStoreError::Unavailable {
        reason: PLATFORM_STATUS.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::UnverifiedSecretStore;
    use crate::secret::CredentialSlot;
    use crate::secret::SecretRef;
    use crate::secret::SecretStore;
    use crate::secret::SecretString;

    #[test]
    fn status_names_credential_storage_only_not_discovery() {
        assert!(super::PLATFORM_STATUS.contains("credential storage"));
        assert!(!super::PLATFORM_STATUS.contains("local-service discovery"));
    }

    #[test]
    fn the_stub_refuses_to_open_the_credential_store() {
        assert!(UnverifiedSecretStore::open().is_err());
    }

    #[test]
    fn discovery_reports_no_installation_in_an_empty_state_home() {
        let root = tempfile::TempDir::new().expect("temporary directory");
        let discovered = crate::registration::discover_first_registered(root.path())
            .expect("discovery is not an error");
        assert!(discovered.is_none());
    }

    #[test]
    fn the_store_never_accepts_or_returns_a_secret() {
        let store = UnverifiedSecretStore { _sealed: () };
        let reference = SecretRef::for_server(identity::ServerId::new(), CredentialSlot::AuthToken);
        assert!(store
            .put(&reference, &SecretString::new("must-not-persist"))
            .is_err());
        assert!(store.get(&reference).is_err());
        assert!(store.delete(&reference).is_err());
    }
}
