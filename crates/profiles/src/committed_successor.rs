//! Check that a profile write committed exactly the intended successor.

pub(crate) fn is_committed_successor(
    before: &storage_redb::ProfileSnapshot,
    after: &storage_redb::ProfileSnapshot,
    profile: &storage_redb::ServerProfile,
) -> bool {
    let previous_generation = before
        .identity
        .as_ref()
        .map_or(0, |identity| identity.generation);
    after.profile.as_ref() == Some(profile)
        && after.identity.as_ref().is_some_and(|identity| {
            identity.harness == profile.harness
                && previous_generation.checked_add(1) == Some(identity.generation)
        })
}
