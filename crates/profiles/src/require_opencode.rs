//! Guard that refuses to treat a non-OpenCode profile as OpenCode.

use crate::ProfileError;

pub(crate) fn require_opencode(
    store: &storage_redb::Store,
    server: identity::ServerId,
) -> Result<(), ProfileError> {
    if store
        .profile(server)?
        .is_some_and(|profile| profile.harness != storage_redb::HarnessKind::OpenCode)
    {
        return Err(storage_redb::StorageError::HarnessMismatch.into());
    }
    Ok(())
}
