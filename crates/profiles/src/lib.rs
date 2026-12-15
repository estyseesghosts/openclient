//! Persisted server profiles resolved into connection configurations.
//!
//! This crate is the boundary between platform discovery, local storage and
//! the transport. It has no rendering dependencies: the desktop shell asks for
//! a [`ResolvedServer`] and uses it to start a supervisor.

mod amaretto;
mod attach;
mod codex;
mod connector;
mod local;
mod manual;
mod pairing;
mod probe;
mod registry;

pub use amaretto::{
    add_amaretto_profile, add_amaretto_request, amaretto_connector, amaretto_default_socket,
    amaretto_profiles, amaretto_socket_connector, AmarettoProfileError, AmarettoRequest,
};
pub use attach::{
    after_probe, local_state, plan_attach, probe_reason, AttachRefusal, AttachRequest, AttachStep,
    LocalState, StartPermission,
};
pub use backend_amaretto::SocketPathError as AmarettoSocketPathError;
pub use codex::add_codex_profile;
pub use codex::codex_autoconnect;
pub use codex::codex_connector;
pub use codex::codex_daemon_running;
pub use codex::codex_profiles;
pub use codex::set_codex_autoconnect;
pub use codex::CodexProfileError;
pub use codex::CodexRequest;
pub use connector::{opencode_connector, registered_connector, ProfileConnector};
pub use local::{
    adopt_local_source, discover_all_local_candidates, discover_all_local_candidates_at,
    discover_local_candidate, discover_local_candidate_for_generation,
    discover_local_candidate_for_generation_at, discover_local_candidate_for_source,
    ensure_local_server_id, rebind_local_source, repair_local, resolve_local, resolve_stored_local,
    resolve_stored_local_at, source_from_record, BindingPolicy, LocalCandidate, LocalSourceOption,
    ProfileError, ResolvedServer, LOCAL_SERVER_PREFERENCE,
};
pub use manual::{
    ensure_manual_server_id, manual_server_id, pair_manual, pair_manual_at,
    reset_manual_server_identity, resolve_manual, MANUAL_SERVER_PREFERENCE,
};
pub use pairing::{pair, PairError, PairOptions, PairOutcome, PairRequest};
pub use probe::{probe, CredentialPolicy, LocalProbe};
pub use registry::{
    recover_unpairs, registered_profiles, rename_server, resolve_stored, select_server,
    selected_server, stored_servers, unpair_server, StoredServer, SELECTED_SERVER_PREFERENCE,
};
/// Connection setup types, re-exported so frontends assemble a profile
/// without depending on the transport.
pub use transport::ClientLimits;
pub use transport::Credential;
pub use transport::SecretString;
pub use transport::ServerEndpoint;
pub use transport::TransportSecurity;

/// Validates a caller-supplied alias through identity::ServerAlias (audit
/// #172). Callers trim first and treat an empty result as "no alias".
pub(crate) fn validated_alias(value: &str) -> Result<String, ProfileError> {
    identity::ServerAlias::try_new(value.trim().to_owned())
        .map(|alias| alias.as_str().to_owned())
        .map_err(|error| ProfileError::InvalidAlias {
            reason: error.to_string(),
        })
}

/// Whether an environment variable name marks a secret value (audit #177).
///
/// Matching is per underscore segment, plus the concatenated endings the
/// old substring list already caught, so widened names like MY_AUTH and
/// SESSION_COOKIE are refused while legitimate names that merely contain
/// a marker as part of a longer word (AUTHOR_NAME, KEYSTONE) are not.
pub(crate) fn is_secret_variable_name(name: &str) -> bool {
    const SECRET_SEGMENTS: [&str; 12] = [
        "KEY",
        "TOKEN",
        "SECRET",
        "PASSWORD",
        "PASSWD",
        "PASSPHRASE",
        "CREDENTIAL",
        "CREDENTIALS",
        "AUTH",
        "COOKIE",
        "BEARER",
        "SESSIONID",
    ];
    const SECRET_ENDINGS: [&str; 6] =
        ["KEY", "TOKEN", "SECRET", "PASSWORD", "CREDENTIAL", "COOKIE"];
    let upper = name.to_ascii_uppercase();
    if upper == "SESSIONID" || upper.contains("SESSION_ID") {
        return true;
    }
    upper
        .split('_')
        .filter(|segment| !segment.is_empty())
        .any(|segment| {
            SECRET_SEGMENTS.contains(&segment)
                || SECRET_ENDINGS
                    .iter()
                    .any(|ending| segment.len() > ending.len() && segment.ends_with(ending))
        })
}

fn require_opencode(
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

fn is_committed_successor(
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

/// Journals the secret a profile write stages and the one it may displace. The
/// caller holds the profile-operation lock until the write is settled.
fn journal_credentials(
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
fn delete_displaced_secret(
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
