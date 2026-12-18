//! Credential references and the platform secret store.
//!
//! A profile persists only a [`SecretRef`]; the credential itself lives in the
//! operating system's protected store. References are scoped by [`ServerId`] so
//! two profiles can never read each other's secrets, even when they use the
//! same alias or endpoint.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;
use std::sync::{Mutex, MutexGuard};

use identity::ServerId;
pub use secrets::SecretString;

/// The maximum accepted length of a credential reference.
const MAX_REFERENCE_BYTES: usize = 256;

/// A place in the platform store that holds one profile credential.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum CredentialSlot {
    /// HTTP Basic password or bearer token for the profile's server.
    AuthToken,
}

impl CredentialSlot {
    /// Stable spelling used inside a reference.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AuthToken => "auth",
        }
    }
}

/// A validated, non-secret reference to a stored credential.
///
/// The value is safe to persist in a profile and to place in logs; it reveals
/// only which profile and slot it names.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SecretRef(String);

impl SecretRef {
    /// Validates a reference read from storage or typed by a person.
    ///
    /// # Errors
    ///
    /// Returns [`SecretRefError::Empty`] for an empty value,
    /// [`SecretRefError::TooLong`] above the length limit, and
    /// [`SecretRefError::InvalidCharacter`] for any character other than an ASCII
    /// letter, digit, `.`, `-` or `_`.
    pub fn new(value: impl Into<String>) -> Result<Self, SecretRefError> {
        let value = value.into();
        if value.is_empty() {
            return Err(SecretRefError::Empty);
        }
        if value.len() > MAX_REFERENCE_BYTES {
            return Err(SecretRefError::TooLong {
                limit: MAX_REFERENCE_BYTES,
            });
        }
        for character in value.chars() {
            if !(character.is_ascii_alphanumeric() || matches!(character, '.' | '-' | '_')) {
                return Err(SecretRefError::InvalidCharacter { character });
            }
        }
        Ok(Self(value))
    }

    /// The reference for one slot of one profile.
    ///
    /// [`ServerId`] is locally generated and stable across renames, so this
    /// value survives an alias or endpoint change without migrating the secret.
    #[must_use]
    pub fn for_server(server: ServerId, slot: CredentialSlot) -> Self {
        Self(format!("server-{server}-{}", slot.as_str()))
    }

    /// Allocates an independent reference for one credential write.
    #[must_use]
    pub fn for_binding(server: ServerId, slot: CredentialSlot) -> Self {
        Self(format!(
            "server-{server}-{}-{}",
            slot.as_str(),
            ServerId::new()
        ))
    }

    /// Whether this reference names a slot of `server`.
    ///
    /// A reference read from storage is only a naming convention until it
    /// is checked against the profile that carries it: a corrupted or
    /// tampered record must not resolve (or delete) another server's
    /// credential. Both [`SecretRef::for_server`] and
    /// [`SecretRef::for_binding`] spellings qualify.
    #[must_use]
    pub fn names_server(&self, server: ServerId) -> bool {
        let prefix = format!("server-{server}-");
        let Some(rest) = self.0.strip_prefix(&prefix) else {
            return false;
        };
        let slot = CredentialSlot::AuthToken.as_str();
        // OC-13#12: a binding suffix must be a whole ServerId (the
        // spelling for_binding generates), not arbitrary garbage
        // after "auth-".
        rest == slot
            || rest.strip_prefix(slot).is_some_and(|tail| {
                tail.strip_prefix('-')
                    .is_some_and(|suffix| suffix.parse::<ServerId>().is_ok())
            })
    }
    /// The reference as stored.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SecretRef {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for SecretRef {
    type Err = SecretRefError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

/// A reference that cannot name a credential safely.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum SecretRefError {
    /// The value was empty.
    #[error("credential reference is empty")]
    Empty,
    /// The value exceeded the accepted length.
    #[error("credential reference is longer than {limit} bytes")]
    TooLong {
        /// Maximum accepted length.
        limit: usize,
    },
    /// The value contained a character outside the portable set.
    #[error("credential reference contains the unsupported character {character:?}")]
    InvalidCharacter {
        /// Rejected character.
        character: char,
    },
}

/// Failure of a platform secret store operation.
///
/// No variant carries secret bytes or a backend payload that could contain
/// them; [`SecretString`] keeps the value out of error reporting.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum SecretStoreError {
    /// The reference was constructed outside the validated type.
    #[error("credential reference is invalid: {0}")]
    InvalidReference(#[from] SecretRefError),
    /// The operating system store could not be opened.
    #[error("the platform credential store is unavailable: {reason}")]
    Unavailable {
        /// Backend explanation without secret material.
        reason: String,
    },
    /// The operating system store rejected an operation.
    #[error("the platform credential store could not {operation}: {message}")]
    Backend {
        /// Operation that failed.
        operation: &'static str,
        /// Backend explanation without secret material.
        message: String,
    },
}

/// Stores secrets in an operating system protected store.
///
/// Implementations must treat the reference as the complete key: a lookup
/// never falls back to another profile or to an in-process cache.
pub trait SecretStore {
    /// Writes or replaces one secret.
    ///
    /// # Errors
    ///
    /// Returns [`SecretStoreError`] when the platform store is unavailable or
    /// refuses the write.
    fn put(&self, reference: &SecretRef, secret: &SecretString) -> Result<(), SecretStoreError>;

    /// Reads one secret, or `None` when it was never written or was deleted.
    ///
    /// # Errors
    ///
    /// Returns [`SecretStoreError`] when the platform store is unavailable or
    /// cannot be read. A missing secret is `Ok(None)`, not an error.
    fn get(&self, reference: &SecretRef) -> Result<Option<SecretString>, SecretStoreError>;

    /// Deletes one secret and reports whether it existed.
    ///
    /// # Errors
    ///
    /// Returns [`SecretStoreError`] when the platform store is unavailable or
    /// refuses the deletion. A missing secret is `Ok(false)`, not an error.
    fn delete(&self, reference: &SecretRef) -> Result<bool, SecretStoreError>;
}

/// A process-local store for tests and ephemeral sessions.
///
/// It never persists, so a profile that points at it loses its credential on
/// exit. Production profiles use the platform adapter.
#[derive(Default)]
pub struct MemorySecretStore {
    entries: Mutex<BTreeMap<SecretRef, SecretString>>,
}

impl std::fmt::Debug for MemorySecretStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Secret values are never printed; only the type name is shown.
        f.debug_struct("MemorySecretStore").finish_non_exhaustive()
    }
}

impl MemorySecretStore {
    /// Creates an empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn entries(
        &self,
    ) -> Result<MutexGuard<'_, BTreeMap<SecretRef, SecretString>>, SecretStoreError> {
        // OC-13#14: never reach inside a poisoned mutex. A panicked
        // holder may have left the map inconsistent, so surface the
        // poison as an unavailable store instead of serving it.
        self.entries
            .lock()
            .map_err(|_| SecretStoreError::Unavailable {
                reason: "the in-memory secret store lock was poisoned".to_owned(),
            })
    }
}

impl SecretStore for MemorySecretStore {
    fn put(&self, reference: &SecretRef, secret: &SecretString) -> Result<(), SecretStoreError> {
        self.entries()?.insert(reference.clone(), secret.clone());
        Ok(())
    }

    fn get(&self, reference: &SecretRef) -> Result<Option<SecretString>, SecretStoreError> {
        Ok(self.entries()?.get(reference).cloned())
    }

    fn delete(&self, reference: &SecretRef) -> Result<bool, SecretStoreError> {
        Ok(self.entries()?.remove(reference).is_some())
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CredentialSlot, MemorySecretStore, SecretRef, SecretRefError, SecretStore, SecretString,
    };

    #[test]
    fn a_server_reference_is_stable_and_names_the_slot() {
        let server = identity::ServerId::new();
        let reference = SecretRef::for_server(server, CredentialSlot::AuthToken);
        let expected = format!("server-{server}-auth");

        assert_eq!(reference.as_str(), expected);
        assert_eq!(
            SecretRef::for_server(server, CredentialSlot::AuthToken),
            reference
        );
    }

    #[test]
    fn two_servers_never_share_a_reference() {
        let first = SecretRef::for_server(identity::ServerId::new(), CredentialSlot::AuthToken);
        let second = SecretRef::for_server(identity::ServerId::new(), CredentialSlot::AuthToken);

        assert_ne!(first, second);
    }

    #[test]
    fn a_reference_names_only_its_own_server() {
        let server = identity::ServerId::new();
        let other = identity::ServerId::new();

        assert!(SecretRef::for_server(server, CredentialSlot::AuthToken).names_server(server));
        assert!(SecretRef::for_binding(server, CredentialSlot::AuthToken).names_server(server));
        assert!(!SecretRef::for_server(server, CredentialSlot::AuthToken).names_server(other));
        assert!(!SecretRef::for_binding(server, CredentialSlot::AuthToken).names_server(other));
        let arbitrary = SecretRef::new("server-one-auth").expect("reference is valid");
        assert!(!arbitrary.names_server(server));
        // OC-13#12: garbage or empty binding suffixes are not this
        // server's reference, however they are spelled.
        for tampered in [
            format!("server-{server}-auth-"),
            format!("server-{server}-auth-x"),
            format!("server-{server}-auth-not-a-server-id"),
            format!("server-{server}-auth-{server}-extra"),
        ] {
            let reference = SecretRef::new(tampered.as_str()).expect("reference is valid");
            assert!(!reference.names_server(server), "{tampered}");
        }
    }
    #[test]
    fn empty_references_are_rejected() {
        assert_eq!(SecretRef::new(""), Err(SecretRefError::Empty));
    }

    #[test]
    fn overlength_references_are_rejected() {
        let value = "a".repeat(257);

        assert_eq!(
            SecretRef::new(value),
            Err(SecretRefError::TooLong { limit: 256 })
        );
    }

    #[test]
    fn separators_outside_the_portable_set_are_rejected() {
        for value in ["server/one", "server one", "server\none", "server:one"] {
            let error = SecretRef::new(value).expect_err("reference should be rejected");
            assert!(matches!(error, SecretRefError::InvalidCharacter { .. }));
        }
    }

    #[test]
    fn a_reference_round_trips_through_its_string_form() {
        let reference: SecretRef = "server-abc-auth"
            .parse()
            .expect("reference should parse from its display form");

        assert_eq!(reference.to_string(), "server-abc-auth");
    }

    #[test]
    fn memory_store_round_trips_and_deletes() {
        let store = MemorySecretStore::new();
        let reference = SecretRef::new("server-one-auth").expect("reference is valid");
        let secret = SecretString::new("first-secret");

        store.put(&reference, &secret).expect("put should succeed");
        assert_eq!(
            store
                .get(&reference)
                .expect("get should succeed")
                .expect("secret should exist")
                .expose(),
            "first-secret"
        );

        let replacement = SecretString::new("second-secret");
        store
            .put(&reference, &replacement)
            .expect("overwrite should succeed");
        assert_eq!(
            store
                .get(&reference)
                .expect("get should succeed")
                .expect("secret should exist")
                .expose(),
            "second-secret"
        );

        assert!(store.delete(&reference).expect("delete should succeed"));
        assert!(store.get(&reference).expect("get should succeed").is_none());
        assert!(!store.delete(&reference).expect("delete should succeed"));
    }

    #[test]
    fn memory_store_keeps_servers_separate() {
        let store = MemorySecretStore::new();
        let first = SecretRef::new("server-one-auth").expect("reference is valid");
        let second = SecretRef::new("server-two-auth").expect("reference is valid");

        store
            .put(&first, &SecretString::new("one"))
            .expect("put should succeed");
        store
            .put(&second, &SecretString::new("two"))
            .expect("put should succeed");

        assert_eq!(
            store
                .get(&first)
                .expect("get should succeed")
                .expect("first secret should exist")
                .expose(),
            "one"
        );
        assert_eq!(
            store
                .get(&second)
                .expect("get should succeed")
                .expect("second secret should exist")
                .expose(),
            "two"
        );
    }

    #[test]
    fn poisoned_store_surfaces_an_error_instead_of_serving_the_map() {
        // Regression for OC-13#14.
        let store = std::sync::Arc::new(MemorySecretStore::new());
        let reference = SecretRef::new("server-one-auth").expect("reference is valid");
        store
            .put(&reference, &SecretString::new("value"))
            .expect("put should succeed");
        let held = std::sync::Arc::clone(&store);
        let handle = std::thread::spawn(move || {
            let _guard = held.entries.lock().expect("lock");
            panic!("holder panics while holding the store lock");
        });
        assert!(handle.join().is_err());
        assert!(store.get(&reference).is_err());
        assert!(store.put(&reference, &SecretString::new("other")).is_err());
        assert!(store.delete(&reference).is_err());
    }

    #[test]
    fn empty_secrets_are_stored_as_written() {
        let store = MemorySecretStore::new();
        let reference = SecretRef::new("server-one-auth").expect("reference is valid");

        store
            .put(&reference, &SecretString::new(""))
            .expect("put should succeed");

        let secret = store
            .get(&reference)
            .expect("get should succeed")
            .expect("empty secret should exist");
        assert!(secret.is_empty());
    }
}
