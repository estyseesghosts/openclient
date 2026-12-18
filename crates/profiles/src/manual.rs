//! Persisted identity for a manually configured server.
//!
//! A manual endpoint comes from the environment, but its client-side identity
//! is a local record. It must not be derived from the URL, port or credential:
//! rotating any of those keeps drafts, cache keys and view state attached to
//! the same server. Replacing the identity is an explicit destructive action.

use std::str::FromStr;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use identity::ServerId;
use platform_api::grant;
use platform_api::CredentialSlot;
use platform_api::SecretRef;
use platform_api::SecretStore;
use platform_api::SecretString;
use storage_redb::ServerProfile;
use storage_redb::Store;
use transport::Credential;
use transport::ServerEndpoint;
use transport::TransportSecurity;

use crate::ProfileError;
use crate::ResolvedServer;

/// Preference key holding the manual profile's `ServerId`.
pub const MANUAL_SERVER_PREFERENCE: &str = "profiles.manual.server";

/// Reads the stored manual identity without creating one.
///
/// # Errors
///
/// Returns [`ProfileError::InvalidServerId`] when the stored value is not a
/// valid identity, and [`ProfileError::Storage`] when the preference cannot be
/// read.
pub fn manual_server_id(store: &Store) -> Result<Option<ServerId>, ProfileError> {
    let Some(value) = store.preference(MANUAL_SERVER_PREFERENCE)? else {
        return Ok(None);
    };
    ServerId::from_str(&value)
        .map(Some)
        .map_err(|_| ProfileError::InvalidServerId { value })
}

/// Returns the manual profile's stable identity, creating one on first use.
///
/// The endpoint and credential are deliberately absent from this function:
/// changing either must not change the identity.
///
/// # Errors
///
/// Returns [`ProfileError::InvalidServerId`] when the stored value is not a
/// valid identity, and [`ProfileError::Storage`] when the preference cannot be
/// read or written.
///
/// # Panics
///
/// Does not panic in practice: the update closure always returns a value, so
/// the stored value is always present.
pub fn ensure_manual_server_id(store: &Store) -> Result<ServerId, ProfileError> {
    // Audit #162: create-if-absent inside one write transaction. The old
    // read, mint, unconditional overwrite let two first launches bind
    // under different ids, orphaning the loser. update_preference reads
    // and writes atomically, so every racer adopts the winner.
    let candidate = ServerId::new();
    let stored = store.update_preference(MANUAL_SERVER_PREFERENCE, |existing| {
        Some(existing.unwrap_or_else(|| candidate.to_string()))
    })?;
    let value = stored.expect("update_preference returns the stored value");
    ServerId::from_str(&value).map_err(|_| ProfileError::InvalidServerId { value })
}

/// Replaces the manual identity with a new one.
///
/// This is the explicit re-pair/identity-change flow. Existing server-scoped
/// drafts, cache and view state remain in the database under the old identity
/// and are no longer reachable through the normal lookup path; callers should
/// confirm the action before invoking this.
///
/// # Errors
///
/// Returns [`ProfileError::Storage`] when the new identity cannot be written.
pub fn reset_manual_server_identity(store: &Store) -> Result<ServerId, ProfileError> {
    let server = ServerId::new();
    store.put_preference(MANUAL_SERVER_PREFERENCE, &server.to_string())?;
    Ok(server)
}

/// Pairs a new remote endpoint and persists its registration.
///
/// A fresh [`ServerId`] is created: two endpoints are two profiles even when
/// they use the same host, and rotating this endpoint later is an edit of the
/// profile rather than a new identity. The password, when present, is written
/// to the platform store; the profile holds only a reference.
///
/// # Errors
///
/// Returns the errors of [`pair_manual_at`] for a fresh identity.
pub fn pair_manual(
    store: &Store,
    secrets: &dyn SecretStore,
    endpoint: &str,
    security: TransportSecurity,
    password: Option<SecretString>,
    alias: Option<String>,
) -> Result<ResolvedServer, ProfileError> {
    pair_manual_at(
        store,
        secrets,
        ServerId::new(),
        endpoint,
        security,
        password,
        alias,
    )
}

/// Pairs an endpoint under an existing local identity.
///
/// The environment path uses this so `SANDCAT_SERVER_URL` and its password stay
/// attached to the same drafts and cache across URL or credential rotation.
///
/// # Errors
///
/// Returns [`ProfileError::Unavailable`] for plain HTTP to a non-loopback host,
/// the endpoint and alias validation errors for a malformed URL or name, and
/// storage or secret-store errors when the profile or its password cannot be
/// written.
pub fn pair_manual_at(
    store: &Store,
    secrets: &dyn SecretStore,
    server: ServerId,
    endpoint: &str,
    security: TransportSecurity,
    password: Option<SecretString>,
    alias: Option<String>,
) -> Result<ResolvedServer, ProfileError> {
    crate::require_opencode(store, server)?;
    let endpoint = ServerEndpoint::parse(endpoint, security)?;
    if endpoint.is_plaintext() && !is_loopback(endpoint.base().as_str()) {
        return Err(ProfileError::Unavailable {
            reason: "refusing plain HTTP to a non-loopback host".to_owned(),
        });
    }
    let lock = store.lock_profile_operations()?;
    let snapshot = store.profile_snapshot(server)?;
    let previous = snapshot.profile.as_ref();
    let reference = SecretRef::for_binding(server, CredentialSlot::AuthToken);
    let password = password.filter(|secret| !secret.is_empty());
    let auth_ref = password.as_ref().map(|_| reference.as_str().to_owned());
    // Audit #172: a supplied alias is validated through ServerAlias.
    let supplied_alias = match alias {
        Some(value) if !value.trim().is_empty() => Some(crate::validated_alias(&value)?),
        _ => None,
    };
    let profile = ServerProfile {
        codex: None,
        amaretto: None,
        harness: storage_redb::HarnessKind::OpenCode,
        // Audit #173: re-pairing preserves the existing alias and pairing
        // time when the caller supplies neither, like the pairing path.
        alias: supplied_alias
            .or_else(|| previous.and_then(|profile| profile.alias.clone()))
            .or_else(|| Some(default_alias(&endpoint))),
        endpoint: endpoint.base().to_string().trim_end_matches('/').to_owned(),
        local: false,
        local_installation: None,
        local_source: None,
        auth_ref,
        allow_plaintext: security == TransportSecurity::AllowPlaintext,
        paired_at_ms: previous.map_or_else(now_ms, |profile| profile.paired_at_ms),
    };
    crate::journal_credentials(store, &reference, previous)?;
    crate::pairing::commit(secrets, &reference, password.as_ref(), || {
        store
            .compare_and_put_profile(server, &snapshot, &profile)
            .map_err(ProfileError::from)
    })?;
    // Post-commit cleanup is best-effort (OC-13#4, see pairing.rs).
    drop(crate::delete_displaced_secret(
        secrets, server, previous, &profile,
    ));
    drop(crate::registry::settle_credentials_locked(store, secrets));
    drop(lock);
    drop(store.put_preference(crate::SELECTED_SERVER_PREFERENCE, &server.to_string()));

    let committed = store.profile_snapshot(server)?;
    let credential = stored_credential(&profile, server, secrets);
    if !crate::is_committed_successor(&snapshot, &committed, &profile)
        || store.profile_snapshot(server)? != committed
    {
        return Err(storage_redb::StorageError::ProfileChanged.into());
    }

    Ok(ResolvedServer::new(
        server,
        endpoint,
        credential?,
        grant(server, None, None),
        None,
    ))
}

/// Resolves a previously paired remote profile from storage.
///
/// Plaintext is accepted only when the stored endpoint is loopback; a remote
/// endpoint must be HTTPS. The stored allow_plaintext flag never widens
/// this beyond loopback (audit #161): a tampered or migrated record must
/// not be able to turn a remote endpoint into cleartext carrying the
/// credential. A credential reference that no longer has a secret
/// fails closed instead of connecting unauthenticated.
///
/// # Errors
///
/// Returns [`ProfileError::Storage`] when the profile cannot be read, and
/// [`storage_redb::StorageError::ProfileChanged`] when it changes while it is resolved. An
/// endpoint that fails validation, or a credential that cannot be read, is
/// returned as its own error rather than connecting without authentication.
pub fn resolve_manual(
    store: &Store,
    secrets: &dyn SecretStore,
    server: ServerId,
) -> Result<Option<ResolvedServer>, ProfileError> {
    crate::require_opencode(store, server)?;
    let snapshot = store.profile_snapshot(server)?;
    let Some(profile) = snapshot.profile.as_ref() else {
        return Ok(None);
    };
    if profile.local || profile.local_installation.is_some() || profile.local_source.is_some() {
        return Ok(None);
    }
    let security = if is_loopback(&profile.endpoint) {
        TransportSecurity::AllowPlaintext
    } else {
        TransportSecurity::TlsOnly
    };
    let endpoint = ServerEndpoint::parse(&profile.endpoint, security)?;
    let credential = stored_credential(profile, server, secrets);
    if store.profile_snapshot(server)? != snapshot {
        return Err(storage_redb::StorageError::ProfileChanged.into());
    }
    Ok(Some(ResolvedServer::new(
        server,
        endpoint,
        credential?,
        grant(server, None, None),
        None,
    )))
}

fn stored_credential(
    profile: &ServerProfile,
    server: ServerId,
    secrets: &dyn SecretStore,
) -> Result<Option<Credential>, ProfileError> {
    let Some(value) = &profile.auth_ref else {
        return Ok(None);
    };
    let reference: SecretRef = value
        .parse()
        .map_err(|_| ProfileError::InvalidCredentialRef { server })?;
    if !reference.names_server(server) {
        return Err(ProfileError::InvalidCredentialRef { server });
    }
    let password = secrets
        .get(&reference)?
        .ok_or(ProfileError::MissingCredential { server })?;
    Ok(Some(Credential::Basic {
        username: "opencode".to_owned(),
        password,
    }))
}

fn is_loopback(endpoint: &str) -> bool {
    let Ok(url) = url::Url::parse(endpoint) else {
        return false;
    };
    match url.host() {
        Some(url::Host::Ipv4(address)) => address.is_loopback(),
        Some(url::Host::Ipv6(address)) => address.is_loopback(),
        Some(url::Host::Domain(name)) => {
            name.eq_ignore_ascii_case("localhost")
                || name.to_ascii_lowercase().ends_with(".localhost")
        }
        None => false,
    }
}

fn default_alias(endpoint: &ServerEndpoint) -> String {
    let base = endpoint.base();
    let host = base.host_str().unwrap_or("OpenCode");
    match base.port_or_known_default() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
        })
}

#[cfg(test)]
mod tests {
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;
    use platform_api::CredentialSlot;
    use platform_api::SecretRef;
    use platform_api::SecretStore;
    use platform_api::SecretString;
    use storage_redb::ServerProfile;
    use storage_redb::Store;
    use tempfile::TempDir;

    use super::ensure_manual_server_id;
    use super::manual_server_id;
    use super::pair_manual;
    use super::pair_manual_at;
    use super::reset_manual_server_identity;
    use super::resolve_manual;
    use super::MANUAL_SERVER_PREFERENCE;
    use platform_api::MemorySecretStore;
    use transport::TransportSecurity;

    fn fixture() -> (TempDir, std::path::PathBuf) {
        let directory = TempDir::new().expect("temporary directory");
        let path = directory.path().join("profiles.redb");
        (directory, path)
    }

    #[test]
    fn manual_identity_is_stable_across_a_restart() {
        let (_directory, path) = fixture();
        let first = {
            let store = Store::open(&path).expect("open");
            ensure_manual_server_id(&store).expect("first identity")
        };
        let second = {
            let store = Store::open(&path).expect("reopen");
            ensure_manual_server_id(&store).expect("second identity")
        };
        assert_eq!(first, second);
    }

    #[test]
    fn concurrent_first_use_adopts_one_manual_identity() {
        // Regression for audit #162. Races are timing dependent on the old
        // read-mint-overwrite code; the atomic create-if-absent makes the
        // single winner deterministic.
        let (_directory, path) = fixture();
        let store = Store::open(&path).expect("open");
        let winners: Vec<ServerId> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..8)
                .map(|_| scope.spawn(|| ensure_manual_server_id(&store).expect("identity")))
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().expect("thread joins"))
                .collect()
        });
        assert!(winners.windows(2).all(|pair| pair[0] == pair[1]));
        assert_eq!(manual_server_id(&store).expect("read"), Some(winners[0]));
    }

    #[test]
    fn identity_stores_only_an_id_not_the_endpoint_or_credential() {
        let (_directory, path) = fixture();
        let store = Store::open(&path).expect("open");
        let server = ensure_manual_server_id(&store).expect("identity");
        let stored = store
            .preference(MANUAL_SERVER_PREFERENCE)
            .expect("read")
            .expect("present");
        assert_eq!(stored, server.to_string());
        assert!(!stored.contains("http"));
        assert!(!stored.contains("password"));
    }

    #[test]
    fn endpoint_and_credential_rotation_keep_the_manual_identity() {
        let (_directory, path) = fixture();
        let store = Store::open(&path).expect("open");
        let server = ensure_manual_server_id(&store).expect("identity");
        let profile = |endpoint: &str, auth_ref: &str| ServerProfile {
            codex: None,
            amaretto: None,
            harness: storage_redb::HarnessKind::OpenCode,
            alias: None,
            endpoint: endpoint.into(),
            local: false,
            local_installation: None,
            local_source: None,
            auth_ref: Some(auth_ref.into()),
            allow_plaintext: false,
            paired_at_ms: 1,
        };

        store
            .put_profile(server, &profile("https://example.test:443", "credential-a"))
            .expect("first profile");
        assert_eq!(ensure_manual_server_id(&store).expect("identity"), server);

        // A port change and credential rotation touch the profile, never the
        // identity.
        store
            .compare_and_put_profile(
                server,
                &store.profile_snapshot(server).expect("snapshot"),
                &profile("https://example.test:8443", "credential-b"),
            )
            .expect("rotated profile");
        assert_eq!(
            ensure_manual_server_id(&store).expect("identity after rotation"),
            server
        );
        assert_eq!(
            store
                .profile(server)
                .expect("read")
                .expect("profile")
                .endpoint,
            "https://example.test:8443"
        );
    }

    #[test]
    fn two_manual_servers_with_the_same_upstream_session_stay_distinct() {
        let (_first_dir, first_path) = fixture();
        let (_second_dir, second_path) = fixture();
        let first = ensure_manual_server_id(&Store::open(&first_path).expect("open a"))
            .expect("identity a");
        let second = ensure_manual_server_id(&Store::open(&second_path).expect("open b"))
            .expect("identity b");
        assert_ne!(first, second);

        let upstream = SessionId::try_new("ses_shared").expect("session id");
        assert_ne!(
            SessionKey::new(first, upstream.clone()),
            SessionKey::new(second, upstream)
        );
    }

    #[test]
    fn pairing_a_manual_server_persists_a_profile_and_a_secret_reference_only() {
        let (_directory, path) = fixture();
        let store = Store::open(&path).expect("open");
        let secrets = MemorySecretStore::new();

        let resolved = pair_manual(
            &store,
            &secrets,
            "http://127.0.0.1:4096",
            TransportSecurity::AllowPlaintext,
            Some(transport::SecretString::new("test-password")),
            Some("Work".into()),
        )
        .expect("pair manual");

        let stored = store
            .profile(resolved.server())
            .expect("read profile")
            .expect("profile exists");
        assert_eq!(stored.alias.as_deref(), Some("Work"));
        assert_eq!(stored.endpoint, "http://127.0.0.1:4096");
        assert!(!stored.local);
        assert!(stored.allow_plaintext);
        assert!(stored.auth_ref.is_some());
        assert!(!format!("{stored:?}").contains("test-password"));

        let reconnected = resolve_manual(&store, &secrets, resolved.server())
            .expect("resolve")
            .expect("registered");
        let credential = reconnected.credential().expect("credential");
        match credential {
            transport::Credential::Basic { username, password } => {
                assert_eq!(username, "opencode");
                assert_eq!(password.expose(), "test-password");
            }
            other => panic!("expected basic auth, got {other:?}"),
        }
    }

    #[test]
    fn foreign_harness_pairing_keeps_the_existing_credential() {
        let (_directory, path) = fixture();
        let store = Store::open(&path).expect("open");
        let secrets = MemorySecretStore::new();
        let server = ServerId::new();
        let reference = SecretRef::for_server(server, CredentialSlot::AuthToken);
        secrets
            .put(&reference, &SecretString::new("original"))
            .expect("credential");
        let profile = ServerProfile {
            codex: None,
            amaretto: None,
            harness: storage_redb::HarnessKind::Codex,
            alias: None,
            endpoint: "https://example.test".into(),
            local: false,
            local_installation: None,
            local_source: None,
            auth_ref: Some(reference.as_str().into()),
            allow_plaintext: false,
            paired_at_ms: 1,
        };
        store.put_profile(server, &profile).expect("profile");
        assert!(pair_manual_at(
            &store,
            &secrets,
            server,
            "https://example.test",
            TransportSecurity::TlsOnly,
            Some(SecretString::new("replacement")),
            None
        )
        .is_err());
        assert_eq!(
            secrets
                .get(&reference)
                .expect("read")
                .expect("retained")
                .expose(),
            "original"
        );
        assert_eq!(store.profile(server).expect("read"), Some(profile));
    }

    #[test]
    fn invalid_alias_is_refused_and_nothing_is_stored() {
        // Regression for audit #172.
        let (_directory, path) = fixture();
        let store = Store::open(&path).expect("open");
        let secrets = MemorySecretStore::new();
        let server = ServerId::new();
        let result = pair_manual_at(
            &store,
            &secrets,
            server,
            "https://example.test",
            TransportSecurity::TlsOnly,
            None,
            Some("bad\nalias".into()),
        );
        assert!(matches!(
            result,
            Err(crate::ProfileError::InvalidAlias { .. })
        ));
        assert!(store.profile(server).expect("read").is_none());
        let oversized = pair_manual_at(
            &store,
            &secrets,
            server,
            "https://example.test",
            TransportSecurity::TlsOnly,
            None,
            Some("x".repeat(257)),
        );
        assert!(matches!(
            oversized,
            Err(crate::ProfileError::InvalidAlias { .. })
        ));
    }

    #[test]
    fn a_failed_displaced_secret_delete_after_commit_still_pairs() {
        // Regression for OC-13#4: post-commit cleanup failure must not
        // report pairing failure for a profile that is stored.
        struct FailDelete {
            inner: MemorySecretStore,
        }
        impl platform_api::SecretStore for FailDelete {
            fn put(
                &self,
                reference: &SecretRef,
                secret: &SecretString,
            ) -> Result<(), platform_api::SecretStoreError> {
                self.inner.put(reference, secret)
            }
            fn get(
                &self,
                reference: &SecretRef,
            ) -> Result<Option<SecretString>, platform_api::SecretStoreError> {
                self.inner.get(reference)
            }
            fn delete(
                &self,
                _reference: &SecretRef,
            ) -> Result<bool, platform_api::SecretStoreError> {
                Err(platform_api::SecretStoreError::Unavailable {
                    reason: "injected delete failure".into(),
                })
            }
        }
        let (_directory, path) = fixture();
        let store = Store::open(&path).expect("open");
        let secrets = FailDelete {
            inner: MemorySecretStore::new(),
        };
        let server = ServerId::new();
        let original = SecretRef::for_server(server, CredentialSlot::AuthToken);
        secrets
            .put(&original, &SecretString::new("original"))
            .expect("seed secret");
        let seeded = ServerProfile {
            codex: None,
            amaretto: None,
            harness: storage_redb::HarnessKind::OpenCode,
            alias: None,
            endpoint: "https://old.example.test".into(),
            local: false,
            local_installation: None,
            local_source: None,
            auth_ref: Some(original.as_str().into()),
            allow_plaintext: false,
            paired_at_ms: 1,
        };
        store.put_profile(server, &seeded).expect("seed");
        let resolved = pair_manual_at(
            &store,
            &secrets,
            server,
            "https://new.example.test",
            TransportSecurity::TlsOnly,
            Some(SecretString::new("replacement")),
            None,
        )
        .expect("pairing succeeds despite the cleanup failure");
        assert_eq!(resolved.server(), server);
        let stored = store.profile(server).expect("read").expect("profile");
        assert_eq!(stored.endpoint, "https://new.example.test");
    }

    #[test]
    fn re_pairing_preserves_alias_and_pairing_time_when_caller_supplies_neither() {
        // Regression for audit #173.
        let (_directory, path) = fixture();
        let store = Store::open(&path).expect("open");
        let secrets = MemorySecretStore::new();
        let server = ServerId::new();
        let seeded = ServerProfile {
            codex: None,
            amaretto: None,
            harness: storage_redb::HarnessKind::OpenCode,
            alias: Some("Keep me".into()),
            endpoint: "https://old.example.test".into(),
            local: false,
            local_installation: None,
            local_source: None,
            auth_ref: None,
            allow_plaintext: false,
            paired_at_ms: 42,
        };
        store.put_profile(server, &seeded).expect("seed");
        pair_manual_at(
            &store,
            &secrets,
            server,
            "https://new.example.test",
            TransportSecurity::TlsOnly,
            None,
            None,
        )
        .expect("re-pair");
        let stored = store.profile(server).expect("read").expect("profile");
        assert_eq!(stored.alias.as_deref(), Some("Keep me"));
        assert_eq!(stored.paired_at_ms, 42);
        assert_eq!(stored.endpoint, "https://new.example.test");
    }

    #[test]
    fn a_credential_reference_naming_another_server_is_rejected_at_resolve() {
        let (_directory, path) = fixture();
        let store = Store::open(&path).expect("open");
        let secrets = MemorySecretStore::new();
        let server = ServerId::new();
        let foreign = SecretRef::for_server(ServerId::new(), CredentialSlot::AuthToken);
        secrets
            .put(&foreign, &SecretString::new("other-server-secret"))
            .expect("credential");
        let profile = ServerProfile {
            codex: None,
            amaretto: None,
            harness: storage_redb::HarnessKind::OpenCode,
            alias: None,
            endpoint: "https://example.test".into(),
            local: false,
            local_installation: None,
            local_source: None,
            auth_ref: Some(foreign.as_str().into()),
            allow_plaintext: false,
            paired_at_ms: 1,
        };
        store.put_profile(server, &profile).expect("profile");

        let error = resolve_manual(&store, &secrets, server)
            .expect_err("a foreign reference must not resolve");
        assert!(matches!(
            error,
            super::ProfileError::InvalidCredentialRef { server: found } if found == server
        ));
        assert_eq!(
            secrets
                .get(&foreign)
                .expect("read")
                .expect("still stored")
                .expose(),
            "other-server-secret",
            "the other server's credential must be untouched"
        );
    }

    #[test]
    fn credential_read_discards_a_profile_changed_during_lookup() {
        struct RacingStore<'a> {
            inner: MemorySecretStore,
            db: &'a Store,
            server: ServerId,
            new: ServerProfile,
        }
        impl SecretStore for RacingStore<'_> {
            fn put(
                &self,
                key: &SecretRef,
                value: &SecretString,
            ) -> Result<(), platform_api::SecretStoreError> {
                self.inner.put(key, value)
            }
            fn get(
                &self,
                key: &SecretRef,
            ) -> Result<Option<SecretString>, platform_api::SecretStoreError> {
                let value = self.inner.get(key)?;
                self.db
                    .compare_and_put_profile(
                        self.server,
                        &self.db.profile_snapshot(self.server).expect("snapshot"),
                        &self.new,
                    )
                    .expect("concurrent replacement");
                self.inner.delete(key)?;
                Ok(value)
            }
            fn delete(&self, key: &SecretRef) -> Result<bool, platform_api::SecretStoreError> {
                self.inner.delete(key)
            }
        }
        let (_directory, path) = fixture();
        let store = Store::open(&path).expect("open");
        let server = ServerId::new();
        let reference = SecretRef::for_binding(server, CredentialSlot::AuthToken);
        let old = ServerProfile {
            codex: None,
            amaretto: None,
            harness: storage_redb::HarnessKind::OpenCode,
            alias: None,
            endpoint: "https://example.test".into(),
            local: false,
            local_installation: None,
            local_source: None,
            auth_ref: Some(reference.as_str().into()),
            allow_plaintext: false,
            paired_at_ms: 1,
        };
        let mut new = old.clone();
        new.auth_ref = Some(
            SecretRef::for_binding(server, CredentialSlot::AuthToken)
                .as_str()
                .into(),
        );
        store.put_profile(server, &old).expect("profile");
        let secrets = RacingStore {
            inner: MemorySecretStore::new(),
            db: &store,
            server,
            new,
        };
        secrets
            .put(&reference, &SecretString::new("old secret"))
            .expect("credential");
        assert!(matches!(
            resolve_manual(&store, &secrets, server),
            Err(super::ProfileError::Storage(
                storage_redb::StorageError::ProfileChanged
            ))
        ));
    }

    #[test]
    fn stored_plaintext_flag_never_permits_cleartext_to_a_remote_host() {
        // Regression for audit #161: a stored allow_plaintext flag must not
        // turn a remote HTTP endpoint into a plaintext connection.
        let (_directory, path) = fixture();
        let store = Store::open(&path).expect("open");
        let secrets = MemorySecretStore::new();
        let server = ServerId::new();
        let stored = ServerProfile {
            codex: None,
            amaretto: None,
            harness: storage_redb::HarnessKind::OpenCode,
            alias: None,
            endpoint: "http://example.test:4096".into(),
            local: false,
            local_installation: None,
            local_source: None,
            auth_ref: None,
            allow_plaintext: true,
            paired_at_ms: 1,
        };
        store.put_profile(server, &stored).expect("profile");
        assert!(resolve_manual(&store, &secrets, server).is_err());
        // The same record over HTTPS, and a loopback HTTP record even
        // without the flag, still resolve.
        let mut https = stored.clone();
        https.endpoint = "https://example.test:4096".into();
        https.allow_plaintext = false;
        store
            .compare_and_put_profile(
                server,
                &store.profile_snapshot(server).expect("snapshot"),
                &https,
            )
            .expect("https profile");
        assert!(resolve_manual(&store, &secrets, server)
            .expect("resolve https")
            .is_some());
        let mut loopback = https;
        loopback.endpoint = "http://127.0.0.1:4096".into();
        store
            .compare_and_put_profile(
                server,
                &store.profile_snapshot(server).expect("snapshot"),
                &loopback,
            )
            .expect("loopback profile");
        assert!(resolve_manual(&store, &secrets, server)
            .expect("resolve loopback")
            .is_some());
    }

    #[test]
    fn an_explicit_re_pair_changes_the_identity_and_persists_it() {
        let (_directory, path) = fixture();
        let before = {
            let store = Store::open(&path).expect("open");
            ensure_manual_server_id(&store).expect("identity")
        };
        let after = {
            let store = Store::open(&path).expect("open");
            let replaced = reset_manual_server_identity(&store).expect("re-pair");
            assert_ne!(replaced, before);
            assert_eq!(
                manual_server_id(&store).expect("read").expect("present"),
                replaced
            );
            replaced
        };
        let reopened = Store::open(&path).expect("reopen");
        assert_eq!(
            manual_server_id(&reopened).expect("read").expect("present"),
            after
        );
    }
}
