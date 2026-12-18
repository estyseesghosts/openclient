//! Windows adapters: the Credential Manager and local service discovery.
//!
//! The keyring ecosystem wraps the Windows Credential Manager in safe Rust,
//! so the workspace's `unsafe_code = "forbid"` lint stays in force. Credentials
//! are generic credentials scoped to the current Windows user; the profile in
//! redb stores only the [`SecretRef`] target.

use std::sync::Arc;

use keyring_core::{CredentialStore, Entry};
use windows_native_keyring_store::Store;

use crate::registration::{
    discover_first_registered, state_home, DiscoveredLocalService, RegistrationError,
};
use crate::secret::{SecretRef, SecretStore, SecretStoreError, SecretString};

/// Credential Manager service name for sandcat entries.
const SERVICE: &str = "dev.sandcat.credentials";

/// A [`SecretStore`] backed by the Windows Credential Manager.
pub struct WindowsSecretStore {
    store: Arc<CredentialStore>,
}

impl std::fmt::Debug for WindowsSecretStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WindowsSecretStore").finish_non_exhaustive()
    }
}

impl WindowsSecretStore {
    /// Opens the current user's credential store.
    ///
    /// # Errors
    ///
    /// Returns [`SecretStoreError::Unavailable`] when the Windows Credential
    /// Manager cannot be opened.
    pub fn open() -> Result<Self, SecretStoreError> {
        let store: Arc<CredentialStore> =
            Store::new().map_err(|error| SecretStoreError::Unavailable {
                reason: error.to_string(),
            })?;
        Ok(Self { store })
    }

    fn entry(&self, reference: &SecretRef) -> Result<Entry, SecretStoreError> {
        Entry::new_in_store(&self.store, SERVICE, reference.as_str()).map_err(|error| {
            SecretStoreError::Backend {
                operation: "open the credential",
                message: error.to_string(),
            }
        })
    }
}

impl SecretStore for WindowsSecretStore {
    fn put(&self, reference: &SecretRef, secret: &SecretString) -> Result<(), SecretStoreError> {
        self.entry(reference)?
            .set_password(secret.expose())
            .map_err(|error| SecretStoreError::Backend {
                operation: "store the credential",
                message: error.to_string(),
            })
    }

    fn get(&self, reference: &SecretRef) -> Result<Option<SecretString>, SecretStoreError> {
        match self.entry(reference)?.get_password() {
            Ok(password) => Ok(Some(SecretString::new(password))),
            Err(keyring_core::Error::NoEntry) => Ok(None),
            Err(error) => Err(SecretStoreError::Backend {
                operation: "read the credential",
                message: error.to_string(),
            }),
        }
    }

    fn delete(&self, reference: &SecretRef) -> Result<bool, SecretStoreError> {
        match self.entry(reference)?.delete_credential() {
            Ok(()) => Ok(true),
            Err(keyring_core::Error::NoEntry) => Ok(false),
            Err(error) => Err(SecretStoreError::Backend {
                operation: "delete the credential",
                message: error.to_string(),
            }),
        }
    }
}

/// Discovers the local service registered for this user, released channel
/// first and then the local development channel, matching profiles
/// discovery.
///
/// This reads the same records the OpenCode client reads; it never starts,
/// stops or reconfigures the service.
///
/// # Errors
///
/// Returns the errors of [`state_home`] and of reading the registration file.
pub fn discover_local_service() -> Result<Option<DiscoveredLocalService>, RegistrationError> {
    discover_first_registered(&state_home()?)
}

/// Opens a hardcoded official documentation URL in the user's browser.
///
/// This is deliberately the only external-URL capability: callers pass a
/// constant, never server data or user input. The URL must be HTTP(S).
///
/// # Errors
///
/// Returns an error for a non-HTTP(S) or overlong URL, and when the browser
/// process cannot be started.
pub fn open_external_url(url: &str) -> Result<(), String> {
    if !(url.starts_with("https://") || url.starts_with("http://")) || url.len() > 2048 {
        return Err("refusing to open a non-HTTP documentation URL".into());
    }
    std::process::Command::new("explorer.exe")
        .arg(url)
        .spawn()
        .map(|_| ())
        .map_err(|error| format!("could not open the browser: {}", error.kind()))
}

#[cfg(test)]
mod tests {
    use super::{SecretRef, SecretStore, WindowsSecretStore};
    use crate::secret::{CredentialSlot, SecretString};

    struct Cleanup<'a> {
        store: &'a WindowsSecretStore,
        reference: SecretRef,
    }

    impl Drop for Cleanup<'_> {
        fn drop(&mut self) {
            drop(self.store.delete(&self.reference));
        }
    }

    fn reference() -> SecretRef {
        SecretRef::for_server(identity::ServerId::new(), CredentialSlot::AuthToken)
    }

    #[test]
    fn the_credential_manager_round_trips_a_secret() {
        let store = WindowsSecretStore::open().expect("the credential store should open");
        let reference = reference();
        let _cleanup = Cleanup {
            store: &store,
            reference: reference.clone(),
        };

        assert!(
            store
                .get(&reference)
                .expect("lookup should succeed")
                .is_none(),
            "a fresh reference must not resolve to a credential"
        );

        store
            .put(&reference, &SecretString::new("first-secret"))
            .expect("write should succeed");
        assert_eq!(
            store
                .get(&reference)
                .expect("read should succeed")
                .expect("credential should exist")
                .expose(),
            "first-secret"
        );

        store
            .put(&reference, &SecretString::new("second-secret"))
            .expect("overwrite should succeed");
        assert_eq!(
            store
                .get(&reference)
                .expect("read should succeed")
                .expect("credential should exist")
                .expose(),
            "second-secret"
        );

        assert!(store.delete(&reference).expect("delete should succeed"));
        assert!(store
            .get(&reference)
            .expect("lookup should succeed")
            .is_none());
        assert!(!store.delete(&reference).expect("delete should succeed"));
    }
}
