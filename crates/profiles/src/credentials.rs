//! Credential journal and displaced-secret cleanup for profile writes.

use crate::ProfileError;

/// Journals the secret a profile write stages and the one it may displace. The
/// caller holds the profile-operation lock until the write is settled.
pub(crate) fn journal_credentials(
    store: &storage_redb::Store,
    staged: &platform_api::SecretRef,
    previous: Option<&storage_redb::ServerProfile>,
) -> Result<(), ProfileError> {
    let mut references = vec![staged.as_str()];
    references.extend(previous.and_then(|profile| profile.auth_ref.as_deref()));
    store.journal_credentials(&references)?;
    Ok(())
}

// Only call after a successful profile CAS. A failed delete is surfaced; the
// profile change has already committed and the journal retries the delete at
// the next recovery.
pub(crate) fn delete_displaced_secret(
    secrets: &dyn platform_api::SecretStore,
    server: identity::ServerId,
    previous: Option<&storage_redb::ServerProfile>,
    current: &storage_redb::ServerProfile,
) -> Result<(), ProfileError> {
    if let Some(value) = previous.and_then(|profile| profile.auth_ref.as_ref()) {
        if current.auth_ref.as_ref() != Some(value) {
            let reference: platform_api::SecretRef = value
                .parse()
                .map_err(|_| ProfileError::InvalidCredentialRef { server })?;
            if !reference.names_server(server) {
                return Err(ProfileError::InvalidCredentialRef { server });
            }
            secrets.delete(&reference)?;
        }
    }
    Ok(())
}
