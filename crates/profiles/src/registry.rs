//! The durable list of servers this installation is paired to.
//!
//! Registration is separate from connection lifetime: a profile stays after a
//! supervisor stops, and a connection never invents an identity. Startup reads
//! this list, reconnects the selected profile through its stored binding, and
//! falls back to the first-launch setup when no profile can be resolved.

use std::str::FromStr;

use harness_api::ConnectionIdentity;
use harness_api::HarnessKind;
use identity::ServerId;
use platform_api::SecretRef;
use platform_api::SecretStore;
use storage_redb::ServerProfile;
use storage_redb::Store;

use crate::local::resolve_stored_local;
use crate::manual::resolve_manual;
use crate::ProfileError;
use crate::ResolvedServer;

/// Preference holding the server the window last selected.
pub const SELECTED_SERVER_PREFERENCE: &str = "profiles.selected.server";

/// One paired server read from durable storage.
#[derive(Clone, Debug)]
pub struct StoredServer {
    server: ServerId,
    profile: ServerProfile,
}

impl StoredServer {
    /// Stable identity and explicitly registered protocol family.
    #[must_use]
    pub fn identity(&self) -> ConnectionIdentity {
        ConnectionIdentity::new(self.server, self.profile.harness)
    }

    /// Local identity of the server.
    #[must_use]
    pub const fn server(&self) -> ServerId {
        self.server
    }

    /// The persisted profile. It never contains a secret.
    #[must_use]
    pub const fn profile(&self) -> &ServerProfile {
        &self.profile
    }

    /// User-facing alias, when one was recorded.
    #[must_use]
    pub fn alias(&self) -> Option<&str> {
        self.profile.alias.as_deref()
    }

    /// Sanitized endpoint recorded at pairing time.
    #[must_use]
    pub fn endpoint(&self) -> &str {
        &self.profile.endpoint
    }

    /// Whether this profile came from trusted local discovery.
    #[must_use]
    pub const fn is_local(&self) -> bool {
        self.profile.local
    }
}

/// Every paired OpenCode server, newest pairing first. Codex profiles are
/// listed by [`crate::codex_profiles`]: they have no address to resolve.
///
/// # Errors
///
/// Returns [`ProfileError::Storage`] when the profile records cannot be read.
pub fn stored_servers(store: &Store) -> Result<Vec<StoredServer>, ProfileError> {
    profiles_of(store, storage_redb::HarnessKind::OpenCode)
}

/// Discovers stored profiles across both harnesses without probing a service
/// or reading its credentials.
///
/// # Errors
///
/// Returns [`ProfileError::Storage`] when the profile records cannot be read.
pub fn registered_profiles(store: &Store) -> Result<Vec<StoredServer>, ProfileError> {
    list_profiles(store, None)
}

pub(crate) fn profiles_of(
    store: &Store,
    harness: HarnessKind,
) -> Result<Vec<StoredServer>, ProfileError> {
    list_profiles(store, Some(harness))
}

fn list_profiles(
    store: &Store,
    harness: Option<HarnessKind>,
) -> Result<Vec<StoredServer>, ProfileError> {
    let mut profiles = store.profiles()?;
    if let Some(harness) = harness {
        profiles.retain(|(_, profile)| profile.harness == harness);
    }
    profiles.sort_by(|(left_server, left), (right_server, right)| {
        right
            .paired_at_ms
            .cmp(&left.paired_at_ms)
            .then_with(|| left.endpoint.cmp(&right.endpoint))
            .then_with(|| left_server.cmp(right_server))
    });
    Ok(profiles
        .into_iter()
        .map(|(server, profile)| StoredServer { server, profile })
        .collect())
}

/// The server selected most recently, when the preference is valid.
///
/// A profile may have been forgotten while the preference remained; callers
/// must still verify that the returned identity is in [`stored_servers`].
///
/// # Errors
///
/// Returns [`ProfileError::InvalidServerId`] when the stored preference is not
/// a valid identity, and [`ProfileError::Storage`] when it cannot be read.
pub fn selected_server(store: &Store) -> Result<Option<ServerId>, ProfileError> {
    let Some(value) = store.preference(SELECTED_SERVER_PREFERENCE)? else {
        return Ok(None);
    };
    ServerId::from_str(&value)
        .map(Some)
        .map_err(|_| ProfileError::InvalidServerId { value })
}

/// Records the server a window is displaying.
///
/// # Errors
///
/// Returns [`ProfileError::Storage`] when the preference cannot be written.
pub fn select_server(store: &Store, server: ServerId) -> Result<(), ProfileError> {
    store.put_preference(SELECTED_SERVER_PREFERENCE, &server.to_string())?;
    Ok(())
}

/// Resolves any stored profile into a connection.
///
/// Local profiles reconnect only through the stored installation binding; a
/// changed installation is reported as [`ProfileError::TrustChanged`]. Remote
/// profiles read their credential reference from the platform store.
///
/// # Errors
///
/// Returns [`ProfileError::TrustChanged`] when a local binding no longer
/// matches its installation, and the errors of [`resolve_stored_local`] or
/// [`resolve_manual`] otherwise.
pub fn resolve_stored(
    store: &Store,
    secrets: &dyn SecretStore,
    server: ServerId,
) -> Result<Option<ResolvedServer>, ProfileError> {
    crate::require_opencode(store, server)?;
    let Some(profile) = store.profile(server)? else {
        return Ok(None);
    };
    if profile.local || profile.local_installation.is_some() || profile.local_source.is_some() {
        resolve_stored_local(store, secrets, server)
    } else {
        resolve_manual(store, secrets, server)
    }
}

/// Changes a paired server's name. A blank name returns to the address.
///
/// The identity, credential reference and cached data are unaffected.
///
/// # Errors
///
/// Returns the alias validation error when a non-blank name is refused, and
/// [`ProfileError::Storage`] when the profile cannot be read or written.
pub fn rename_server(store: &Store, server: ServerId, alias: &str) -> Result<bool, ProfileError> {
    let snapshot = store.profile_snapshot(server)?;
    let Some(mut profile) = snapshot.profile.clone() else {
        return Ok(false);
    };
    let alias = alias.trim();
    // Audit #172: validate through ServerAlias instead of storing any
    // trimmed string. A blank name still clears the alias.
    profile.alias = if alias.is_empty() {
        None
    } else {
        Some(crate::validated_alias(alias)?)
    };
    store.compare_and_put_profile(server, &snapshot, &profile)?;
    Ok(true)
}

/// Recovers interrupted unpair operations before profile enumeration or use.
///
/// This acquires the database-wide profile-operation lock. A precommit operation
/// restores the original credential and profile; a detached operation finishes
/// deleting its temporary backup. A failure leaves the journal for another try.
///
/// # Errors
///
/// Returns [`ProfileError::Storage`] when the lock or journal cannot be read or
/// written, and the credential error when a restored secret cannot be settled.
/// The journal is left in place so a later call can retry.
pub fn recover_unpairs(store: &Store, secrets: &dyn SecretStore) -> Result<(), ProfileError> {
    let _lock = store.lock_profile_operations()?;
    recover_unpairs_locked(store, secrets)?;
    settle_credentials_locked(store, secrets)
}

/// Deletes every journaled secret that no profile or unpair journal refers to,
/// then forgets it. The caller holds the profile-operation lock, so no write is
/// between staging a secret and committing its profile.
pub(crate) fn settle_credentials_locked(
    store: &Store,
    secrets: &dyn SecretStore,
) -> Result<(), ProfileError> {
    let journaled = store.journaled_credentials()?;
    if journaled.is_empty() {
        return Ok(());
    }
    let profiles = store.profiles()?;
    let mut referenced: std::collections::HashSet<String> = profiles
        .iter()
        .filter_map(|(_, profile)| profile.auth_ref.clone())
        .collect();
    let mut known_servers: std::collections::HashSet<ServerId> =
        profiles.into_iter().map(|(server, _)| server).collect();
    for (server, pending) in store.pending_unpairs()? {
        known_servers.insert(server);
        referenced.extend(pending.profile.auth_ref);
        referenced.extend(pending.backup_ref);
    }
    for value in journaled {
        if !referenced.contains(&value) {
            // A value that is not a reference, or that does not name a
            // server with a profile (or pending unpair) in this store,
            // names no secret this installation may delete: a tampered
            // journal must not delete another server's credential.
            if let Ok(reference) = value.parse::<SecretRef>() {
                if reference_owner(&reference).is_some_and(|owner| known_servers.contains(&owner)) {
                    secrets.delete(&reference)?;
                }
            }
        }
        store.forget_credential(&value)?;
    }
    Ok(())
}

fn checked_reference(value: &str, server: ServerId) -> Result<SecretRef, ProfileError> {
    let reference: SecretRef = value
        .parse()
        .map_err(|_| ProfileError::InvalidCredentialRef { server })?;
    if !reference.names_server(server) {
        return Err(ProfileError::InvalidCredentialRef { server });
    }
    Ok(reference)
}

/// The server a well-formed reference names, when it names any.
fn reference_owner(reference: &SecretRef) -> Option<ServerId> {
    let rest = reference.as_str().strip_prefix("server-")?;
    let owner: ServerId = rest.get(..36)?.parse().ok()?;
    reference.names_server(owner).then_some(owner)
}

fn recover_unpairs_locked(store: &Store, secrets: &dyn SecretStore) -> Result<(), ProfileError> {
    for (server, mut pending) in store.pending_unpairs()? {
        let backup = pending
            .backup_ref
            .as_deref()
            .map(|value| checked_reference(value, server))
            .transpose()?;
        if backup
            .as_ref()
            .is_some_and(|backup| pending.profile.auth_ref.as_deref() == Some(backup.as_str()))
        {
            return Err(ProfileError::InvalidCredentialRef { server });
        }
        match pending.phase {
            storage_redb::UnpairPhase::Preparing => {
                if let Some(backup) = &backup {
                    secrets.delete(backup)?;
                }
            }
            storage_redb::UnpairPhase::BackupReady => {
                // OC-13#3: a legacy journal can sit at BackupReady
                // after finish_unpair already removed the profile.
                // Never resurrect its credential as an orphan.
                let profile_gone = matches!(store.profile(server), Ok(None));
                if profile_gone {
                    if let Some(backup) = &backup {
                        secrets.delete(backup)?;
                    }
                    store.replace_pending_unpair(server, &pending, None)?;
                    continue;
                }
                if let Some(backup) = &backup {
                    let original = checked_reference(
                        pending
                            .profile
                            .auth_ref
                            .as_deref()
                            .ok_or(ProfileError::InvalidCredentialRef { server })?,
                        server,
                    )?;
                    let secret = secrets
                        .get(backup)?
                        .ok_or(ProfileError::MissingCredential { server })?;
                    secrets.put(&original, &secret)?;
                }
                let mut restored = pending.clone();
                restored.phase = storage_redb::UnpairPhase::Restored;
                store.replace_pending_unpair(server, &pending, Some(&restored))?;
                pending = restored;
                if let Some(backup) = &backup {
                    secrets.delete(backup)?;
                }
            }
            storage_redb::UnpairPhase::Restored => {
                if let Some(backup) = &backup {
                    secrets.delete(backup)?;
                }
            }
            storage_redb::UnpairPhase::Detached => {
                if let Some(backup) = &backup {
                    secrets.delete(backup)?;
                }
            }
        }
        store.replace_pending_unpair(server, &pending, None)?;
    }
    Ok(())
}

/// Removes a pairing with a restart-safe credential backup and journal.
/// A failed credential deletion restores the profile and cached data.
///
/// # Errors
///
/// Returns the lock, recovery, and storage errors, and the credential error
/// when the stored secret cannot be deleted. A failed deletion restores the
/// profile and its cached data.
pub fn unpair_server(
    store: &Store,
    secrets: &dyn SecretStore,
    server: ServerId,
) -> Result<bool, ProfileError> {
    let _lock = store.lock_profile_operations()?;
    recover_unpairs_locked(store, secrets)?;
    let snapshot = store.profile_snapshot(server)?;
    let Some(profile) = snapshot.profile else {
        return Ok(false);
    };
    let identity = snapshot
        .identity
        .ok_or(storage_redb::StorageError::ProfileChanged)?;
    let original = profile
        .auth_ref
        .as_deref()
        .map(|value| checked_reference(value, server))
        .transpose()?;
    let secret = match &original {
        Some(reference) => secrets.get(reference)?,
        None => None,
    };
    let backup = secret
        .as_ref()
        .map(|_| SecretRef::for_binding(server, platform_api::CredentialSlot::AuthToken));
    let mut pending = storage_redb::PendingUnpair {
        operation: ServerId::new(),
        profile,
        identity,
        backup_ref: backup.as_ref().map(|v| v.as_str().to_owned()),
        phase: storage_redb::UnpairPhase::Preparing,
    };
    store.begin_unpair(server, &pending)?;
    let operation = (|| -> Result<(), ProfileError> {
        if let (Some(backup), Some(secret)) = (&backup, &secret) {
            secrets.put(backup, secret)?;
        }
        let mut next = pending.clone();
        next.phase = storage_redb::UnpairPhase::BackupReady;
        store.replace_pending_unpair(server, &pending, Some(&next))?;
        pending = next;
        if let Some(original) = &original {
            secrets.delete(original)?;
        }
        store.finish_unpair(server, &pending)?;
        // The profile is gone and the journal is Detached (stored
        // atomically by finish_unpair). A backup-delete failure from
        // here is cleanup pending, not an unpair failure: recovery
        // deletes the backup, and reporting failure would resurrect
        // nothing while lying about the profile (OC-13#3).
        pending.phase = storage_redb::UnpairPhase::Detached;
        let backup_deleted = match &backup {
            Some(backup) => secrets.delete(backup).is_ok(),
            None => true,
        };
        if backup_deleted {
            store.replace_pending_unpair(server, &pending, None)?;
        }
        Ok(())
    })();
    if let Err(error) = operation {
        recover_unpairs_locked(store, secrets)?;
        return Err(error);
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use identity::ServerId;
    use platform_api::CredentialSlot;
    use platform_api::MemorySecretStore;
    use platform_api::SecretRef;
    use platform_api::SecretStore;
    use platform_api::SecretString;
    use std::sync::atomic::{AtomicBool, Ordering};
    use storage_redb::ServerProfile;
    use storage_redb::Store;
    use tempfile::TempDir;

    #[test]
    fn recovery_deletes_only_unreferenced_journaled_credentials() {
        let directory = TempDir::new().expect("directory");
        let path = directory.path().join("profiles.redb");
        let server = ServerId::new();
        let committed = SecretRef::for_binding(server, CredentialSlot::AuthToken);
        let orphan = SecretRef::for_binding(server, CredentialSlot::AuthToken);
        let secrets = MemorySecretStore::new();
        {
            let store = Store::open(&path).expect("open");
            let mut stored = profile("https://example.test", 1);
            stored.auth_ref = Some(committed.as_str().into());
            store.put_profile(server, &stored).expect("profile");
            // A process that died after staging a replacement secret and
            // before its profile write.
            store
                .journal_credentials(&[orphan.as_str(), committed.as_str()])
                .expect("journal");
            for reference in [&committed, &orphan] {
                secrets
                    .put(reference, &SecretString::new("value"))
                    .expect("secret");
            }
        }
        let store = Store::open(&path).expect("reopen");
        recover_unpairs(&store, &secrets).expect("recovery");
        assert!(secrets.get(&orphan).expect("read").is_none());
        assert!(secrets.get(&committed).expect("read").is_some());
        assert!(store.journaled_credentials().expect("journal").is_empty());
    }

    #[test]
    fn failed_unpair_delete_restores_profile_and_credential() {
        struct FailOnce {
            inner: MemorySecretStore,
            reference: SecretRef,
            fail: AtomicBool,
        }
        impl SecretStore for FailOnce {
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
                self.inner.get(key)
            }
            fn delete(&self, key: &SecretRef) -> Result<bool, platform_api::SecretStoreError> {
                if key == &self.reference && self.fail.swap(false, Ordering::SeqCst) {
                    return Err(platform_api::SecretStoreError::Unavailable {
                        reason: "injected".into(),
                    });
                }
                self.inner.delete(key)
            }
        }
        let directory = TempDir::new().expect("directory");
        let store = Store::open(&directory.path().join("profiles.redb")).expect("open");
        let server = ServerId::new();
        let reference = SecretRef::for_server(server, CredentialSlot::AuthToken);
        let secrets = FailOnce {
            inner: MemorySecretStore::new(),
            reference: reference.clone(),
            fail: AtomicBool::new(true),
        };
        secrets
            .put(&reference, &SecretString::new("original"))
            .expect("secret");
        let mut stored = profile("https://example.test", 1);
        stored.auth_ref = Some(reference.as_str().into());
        store.put_profile(server, &stored).expect("profile");
        assert!(unpair_server(&store, &secrets, server).is_err());
        assert_eq!(store.profile(server).expect("read"), Some(stored));
        assert_eq!(
            secrets
                .get(&reference)
                .expect("read")
                .expect("secret")
                .expose(),
            "original"
        );
        assert!(store.pending_unpairs().expect("journal").is_empty());
        assert!(unpair_server(&store, &secrets, server).expect("retry"));
    }

    #[test]
    fn failed_backup_delete_after_detach_does_not_resurrect_the_credential() {
        // Regression for OC-13#3: the delete of the backup secret is
        // the SECOND delete in unpair (the original goes first). If
        // it fails after finish_unpair, recovery must delete the
        // backup, not put the secret back for the deleted profile.
        struct FailBackupDelete {
            inner: MemorySecretStore,
            deletes: std::sync::atomic::AtomicUsize,
        }
        impl SecretStore for FailBackupDelete {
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
                self.inner.get(key)
            }
            fn delete(&self, key: &SecretRef) -> Result<bool, platform_api::SecretStoreError> {
                let count = self.deletes.fetch_add(1, Ordering::SeqCst) + 1;
                if count == 2 {
                    return Err(platform_api::SecretStoreError::Unavailable {
                        reason: "injected backup-delete failure".into(),
                    });
                }
                self.inner.delete(key)
            }
        }
        let directory = TempDir::new().expect("directory");
        let store = Store::open(&directory.path().join("profiles.redb")).expect("open");
        let server = ServerId::new();
        let reference = SecretRef::for_server(server, CredentialSlot::AuthToken);
        let secrets = FailBackupDelete {
            inner: MemorySecretStore::new(),
            deletes: std::sync::atomic::AtomicUsize::new(0),
        };
        secrets
            .put(&reference, &SecretString::new("original"))
            .expect("secret");
        let mut stored = profile("https://example.test", 1);
        stored.auth_ref = Some(reference.as_str().into());
        store.put_profile(server, &stored).expect("profile");
        assert!(unpair_server(&store, &secrets, server).expect("unpair succeeds post-detach"));
        let pending = store.pending_unpairs().expect("journal");
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].1.phase, storage_redb::UnpairPhase::Detached);
        // The failure left a Detached journal; recovery finishes it
        // without resurrecting the credential at the original ref.
        recover_unpairs(&store, &secrets).expect("recovery");
        assert_eq!(store.profile(server).expect("read"), None);
        assert!(secrets.get(&reference).expect("read").is_none());
        assert!(store.pending_unpairs().expect("journal").is_empty());
    }

    #[test]
    fn recovery_restores_credential_after_interrupted_deletion() {
        let directory = TempDir::new().expect("directory");
        let path = directory.path().join("profiles.redb");
        let server = ServerId::new();
        let original = SecretRef::for_server(server, CredentialSlot::AuthToken);
        let backup = SecretRef::for_binding(server, CredentialSlot::AuthToken);
        let secrets = MemorySecretStore::new();
        let mut stored = profile("https://example.test", 1);
        stored.auth_ref = Some(original.as_str().into());
        {
            let store = Store::open(&path).expect("open");
            store.put_profile(server, &stored).expect("profile");
            secrets
                .put(&backup, &SecretString::new("original"))
                .expect("backup");
            let mut pending = storage_redb::PendingUnpair {
                identity: store
                    .profile_snapshot(server)
                    .expect("snapshot")
                    .identity
                    .expect("identity"),
                operation: ServerId::new(),
                profile: stored.clone(),
                backup_ref: Some(backup.as_str().into()),
                phase: storage_redb::UnpairPhase::Preparing,
            };
            store.begin_unpair(server, &pending).expect("reserve");
            let mut ready = pending.clone();
            ready.phase = storage_redb::UnpairPhase::BackupReady;
            store
                .replace_pending_unpair(server, &pending, Some(&ready))
                .expect("backup phase");
            pending = ready;
            assert!(matches!(
                store.profile(server),
                Err(storage_redb::StorageError::UnpairPending)
            ));
            assert_eq!(pending.phase, storage_redb::UnpairPhase::BackupReady);
        }
        let store = Store::open(&path).expect("reopen");
        recover_unpairs(&store, &secrets).expect("recovery");
        assert_eq!(store.profile(server).expect("profile"), Some(stored));
        assert_eq!(
            secrets
                .get(&original)
                .expect("read")
                .expect("restored")
                .expose(),
            "original"
        );
        assert!(secrets.get(&backup).expect("read").is_none());
    }

    #[test]
    fn recovery_finishes_detached_backup_cleanup_after_reopen() {
        let directory = TempDir::new().expect("directory");
        let path = directory.path().join("profiles.redb");
        let server = ServerId::new();
        let original = SecretRef::for_server(server, CredentialSlot::AuthToken);
        let backup = SecretRef::for_binding(server, CredentialSlot::AuthToken);
        let secrets = MemorySecretStore::new();
        let mut stored = profile("https://example.test", 1);
        stored.auth_ref = Some(original.as_str().into());
        {
            let store = Store::open(&path).expect("open");
            store.put_profile(server, &stored).expect("profile");
            secrets
                .put(&backup, &SecretString::new("original"))
                .expect("backup");
            let pending = storage_redb::PendingUnpair {
                identity: store
                    .profile_snapshot(server)
                    .expect("snapshot")
                    .identity
                    .expect("identity"),
                operation: ServerId::new(),
                profile: stored,
                backup_ref: Some(backup.as_str().into()),
                phase: storage_redb::UnpairPhase::Preparing,
            };
            store.begin_unpair(server, &pending).expect("reserve");
            let mut ready = pending.clone();
            ready.phase = storage_redb::UnpairPhase::BackupReady;
            store
                .replace_pending_unpair(server, &pending, Some(&ready))
                .expect("backup phase");
            store.finish_unpair(server, &ready).expect("detach");
        }
        let store = Store::open(&path).expect("reopen");
        recover_unpairs(&store, &secrets).expect("recovery");
        assert_eq!(store.profile(server).expect("profile"), None);
        assert!(secrets.get(&backup).expect("read").is_none());
    }

    #[test]
    fn unpair_refuses_a_foreign_auth_ref_and_keeps_the_other_secret() {
        let directory = TempDir::new().expect("directory");
        let store = Store::open(&directory.path().join("profiles.redb")).expect("open");
        let secrets = MemorySecretStore::new();
        let attacker = ServerId::new();
        let victim = ServerId::new();
        let victim_ref = SecretRef::for_server(victim, CredentialSlot::AuthToken);
        secrets
            .put(&victim_ref, &SecretString::new("victim"))
            .expect("secret");
        let mut victim_profile = profile("https://victim.test", 1);
        victim_profile.auth_ref = Some(victim_ref.as_str().into());
        store.put_profile(victim, &victim_profile).expect("profile");
        let mut attacker_profile = profile("https://attacker.test", 2);
        attacker_profile.auth_ref = Some(victim_ref.as_str().into());
        store
            .put_profile(attacker, &attacker_profile)
            .expect("profile");

        assert!(matches!(
            unpair_server(&store, &secrets, attacker),
            Err(crate::ProfileError::InvalidCredentialRef { server }) if server == attacker
        ));
        assert_eq!(
            secrets
                .get(&victim_ref)
                .expect("read")
                .expect("secret")
                .expose(),
            "victim"
        );
        assert_eq!(
            store.profile(attacker).expect("read"),
            Some(attacker_profile)
        );
        assert!(store.pending_unpairs().expect("journal").is_empty());
    }

    #[test]
    fn recovery_refuses_a_foreign_original_before_putting_any_secret() {
        let directory = TempDir::new().expect("directory");
        let path = directory.path().join("profiles.redb");
        let attacker = ServerId::new();
        let victim = ServerId::new();
        let victim_ref = SecretRef::for_server(victim, CredentialSlot::AuthToken);
        let backup = SecretRef::for_binding(attacker, CredentialSlot::AuthToken);
        let secrets = MemorySecretStore::new();
        secrets
            .put(&victim_ref, &SecretString::new("victim"))
            .expect("secret");
        secrets
            .put(&backup, &SecretString::new("backup"))
            .expect("backup");
        let mut stored = profile("https://attacker.test", 1);
        stored.auth_ref = Some(victim_ref.as_str().into());
        {
            let store = Store::open(&path).expect("open");
            store.put_profile(attacker, &stored).expect("profile");
            store
                .put_profile(victim, &profile("https://victim.test", 1))
                .expect("profile");
            let pending = storage_redb::PendingUnpair {
                identity: store
                    .profile_snapshot(attacker)
                    .expect("snapshot")
                    .identity
                    .expect("identity"),
                operation: ServerId::new(),
                profile: stored.clone(),
                backup_ref: Some(backup.as_str().into()),
                phase: storage_redb::UnpairPhase::Preparing,
            };
            store.begin_unpair(attacker, &pending).expect("reserve");
            let mut ready = pending.clone();
            ready.phase = storage_redb::UnpairPhase::BackupReady;
            store
                .replace_pending_unpair(attacker, &pending, Some(&ready))
                .expect("phase");
        }
        let store = Store::open(&path).expect("reopen");
        assert!(matches!(
            recover_unpairs(&store, &secrets),
            Err(crate::ProfileError::InvalidCredentialRef { server }) if server == attacker
        ));
        assert_eq!(
            secrets
                .get(&victim_ref)
                .expect("read")
                .expect("secret")
                .expose(),
            "victim"
        );
        assert!(
            secrets.get(&backup).expect("read").is_some(),
            "backup is untouched"
        );
    }

    #[test]
    fn settling_never_deletes_a_journaled_ref_for_an_unknown_server() {
        let directory = TempDir::new().expect("directory");
        let store = Store::open(&directory.path().join("profiles.redb")).expect("open");
        let known = ServerId::new();
        let foreign = SecretRef::for_server(ServerId::new(), CredentialSlot::AuthToken);
        let secrets = MemorySecretStore::new();
        secrets
            .put(&foreign, &SecretString::new("foreign"))
            .expect("secret");
        store
            .journal_credentials(&[foreign.as_str()])
            .expect("journal");
        store
            .put_profile(known, &profile("https://known.test", 1))
            .expect("profile");
        recover_unpairs(&store, &secrets).expect("recovery");
        assert!(secrets.get(&foreign).expect("read").is_some());
        assert!(store.journaled_credentials().expect("journal").is_empty());
    }

    use super::recover_unpairs;
    use super::rename_server;
    use super::select_server;
    use super::selected_server;
    use super::stored_servers;
    use super::unpair_server;

    fn profile(endpoint: &str, paired_at_ms: i64) -> ServerProfile {
        ServerProfile {
            codex: None,
            amaretto: None,
            harness: storage_redb::HarnessKind::OpenCode,
            alias: Some(endpoint.to_owned()),
            endpoint: endpoint.to_owned(),
            local: false,
            local_installation: None,
            local_source: None,
            auth_ref: None,
            allow_plaintext: false,
            paired_at_ms,
        }
    }

    #[test]
    fn unpairing_removes_the_credential_and_only_that_server() {
        let directory = TempDir::new().expect("temporary directory");
        let store = Store::open(&directory.path().join("profiles.redb")).expect("open");
        let secrets = MemorySecretStore::new();
        let gone = ServerId::new();
        let kept = ServerId::new();
        for server in [gone, kept] {
            let reference = SecretRef::for_server(server, CredentialSlot::AuthToken);
            secrets
                .put(&reference, &SecretString::new("secret"))
                .expect("secret");
            let mut stored = profile("https://a.test:443", 1);
            stored.auth_ref = Some(reference.as_str().to_owned());
            store.put_profile(server, &stored).expect("profile");
        }

        assert!(rename_server(&store, kept, "  Build box ").expect("rename"));
        assert!(unpair_server(&store, &secrets, gone).expect("unpair"));
        assert!(!unpair_server(&store, &secrets, gone).expect("again"));

        let listed = stored_servers(&store).expect("list");
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].alias(), Some("Build box"));
        let reference = |server| SecretRef::for_server(server, CredentialSlot::AuthToken);
        assert!(secrets.get(&reference(gone)).expect("read").is_none());
        assert!(secrets.get(&reference(kept)).expect("read").is_some());
    }

    #[test]
    fn rename_refuses_an_invalid_alias_and_keeps_the_old_one() {
        // Regression for audit #172.
        let directory = TempDir::new().expect("directory");
        let store = Store::open(&directory.path().join("profiles.redb")).expect("open");
        let server = ServerId::new();
        store
            .put_profile(server, &profile("https://a.test:443", 1))
            .expect("profile");
        assert!(matches!(
            rename_server(&store, server, "bad\nalias"),
            Err(crate::ProfileError::InvalidAlias { .. })
        ));
        assert!(matches!(
            rename_server(&store, server, &"x".repeat(257)),
            Err(crate::ProfileError::InvalidAlias { .. })
        ));
        let listed = stored_servers(&store).expect("list");
        assert_eq!(listed[0].alias(), Some("https://a.test:443"));
    }

    #[test]
    fn paired_servers_are_listed_newest_first_and_selection_survives_reopen() {
        let directory = TempDir::new().expect("temporary directory");
        let path = directory.path().join("profiles.redb");
        let older = ServerId::new();
        let newer = ServerId::new();
        {
            let store = Store::open(&path).expect("open");
            store
                .put_profile(older, &profile("https://older.test:443", 1))
                .expect("older profile");
            store
                .put_profile(newer, &profile("https://newer.test:443", 2))
                .expect("newer profile");
            select_server(&store, older).expect("select");
        }

        let store = Store::open(&path).expect("reopen");
        let listed = stored_servers(&store).expect("list");
        assert_eq!(
            listed
                .iter()
                .map(|entry| entry.server())
                .collect::<Vec<_>>(),
            vec![newer, older],
            "the newest pairing is presented first"
        );
        assert_eq!(selected_server(&store).expect("selection"), Some(older));
    }

    #[test]
    fn mixed_profiles_are_discovered_and_selected_by_registered_identity() {
        let directory = TempDir::new().expect("temporary directory");
        let store = Store::open(&directory.path().join("profiles.redb")).expect("open");
        let secrets = MemorySecretStore::new();
        let codex_request = crate::CodexRequest {
            environment: [(
                "CODEX_HOME".into(),
                directory.path().join("codex").display().to_string(),
            )]
            .into(),
            ..crate::CodexRequest::default()
        };
        let codex = crate::add_codex_profile(&store, &codex_request).expect("register Codex");
        let opencode = ServerId::new();
        store
            .put_profile(opencode, &profile("https://example.test:443", 1))
            .expect("register OpenCode");

        let registered = super::registered_profiles(&store).expect("mixed profiles");
        assert_eq!(registered.len(), 2);
        for (server, harness) in [
            (codex, harness_api::HarnessKind::Codex),
            (opencode, harness_api::HarnessKind::OpenCode),
        ] {
            let profile = registered
                .iter()
                .find(|profile| profile.server() == server)
                .expect("registered identity");
            assert_eq!(profile.identity().harness(), harness);
            assert!(matches!(
                crate::registered_connector(
                    &store,
                    &secrets,
                    &profile.identity(),
                    crate::ClientLimits::default()
                )
                .expect("prepare registered connector"),
                crate::ProfileConnector::Configured(_)
            ));
            select_server(&store, profile.server()).expect("select registered profile");
            assert_eq!(selected_server(&store).expect("selection"), Some(server));
        }

        let wrong = harness_api::ConnectionIdentity::new(codex, harness_api::HarnessKind::OpenCode);
        assert!(matches!(
            crate::registered_connector(&store, &secrets, &wrong, crate::ClientLimits::default()),
            Err(crate::ProfileError::Storage(
                storage_redb::StorageError::HarnessMismatch
            ))
        ));
    }
}
