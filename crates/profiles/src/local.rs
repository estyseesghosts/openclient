//! Local-service profile resolution and persistence.
//!
//! A profile is the client's own record. It never contains a credential: it
//! stores the validated registration *source* it was bound to and a reference
//! into the platform store. OpenCode's process UUID, PID and port are
//! observations of the current daemon generation and are not trust keys, so a
//! normal restart reconnects without a prompt.

use std::path::PathBuf;
use std::str::FromStr;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use identity::ServerId;
use platform_api::bind_local_service;
use platform_api::load_local_service;
use platform_api::DiscoveredLocalService;
use platform_api::Grant;
use platform_api::LocalProfileError;
use platform_api::LocalRegistrationBinding;
use platform_api::LocalRegistrationSource;
use platform_api::LocalServiceProfile;
use platform_api::RegistrationError;
use platform_api::SecretStore;
use platform_api::ServiceChannel;
use platform_api::ServiceRegistrationFile;
use platform_api::VerifiedLocalService;
use platform_api::{CredentialSlot, SecretRef, SecretStoreError, SecretString};
use storage_redb::LocalSourceRecord;
use storage_redb::ServerProfile;
use storage_redb::StorageError;
use storage_redb::Store;
use transport::Credential;
use transport::EndpointError;
use transport::ServerEndpoint;
use transport::TransportSecurity;

/// Preference key holding the `ServerId` of the local profile.
pub const LOCAL_SERVER_PREFERENCE: &str = "profiles.local.server";

/// Whether resolution may create a first binding.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BindingPolicy {
    /// A first explicit "use the local service" action: create the binding if
    /// the profile has never been bound.
    BindIfMissing,
    /// Startup or reconnect: use only the binding already stored.
    ExistingOnly,
}

/// One valid registration candidate found in the user's state directory.
#[derive(Clone, Debug)]
pub struct LocalCandidate {
    channel: ServiceChannel,
    registration: ServiceRegistrationFile,
    discovered: DiscoveredLocalService,
}

impl LocalCandidate {
    /// Which channel produced the record.
    #[must_use]
    pub const fn channel(&self) -> ServiceChannel {
        self.channel
    }

    /// The candidate file, used to discover again during resolution.
    #[must_use]
    pub const fn registration(&self) -> &ServiceRegistrationFile {
        &self.registration
    }

    /// The validated service observation.
    #[must_use]
    pub const fn discovered(&self) -> &DiscoveredLocalService {
        &self.discovered
    }

    /// The validated service observation.
    #[must_use]
    pub fn service(&self) -> &VerifiedLocalService {
        self.discovered.service()
    }

    /// The registration source this candidate was read from.
    #[must_use]
    pub fn source(&self) -> &LocalRegistrationSource {
        self.service().source()
    }
}

/// One choice when a legacy profile cannot identify its old channel.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LocalSourceOption {
    /// The validated registration source.
    pub source: LocalRegistrationSource,
    /// Endpoint advertised by that source, for secondary display only.
    pub endpoint: String,
    /// Whether this is the released/default channel.
    pub default_channel: bool,
}

/// Discovers the first valid local service registration from either channel.
///
/// # Errors
///
/// Returns the error of [`discover_all_local_candidates`] when either channel's
/// registration is malformed, unsafe, or cannot be read.
pub fn discover_local_candidate() -> Result<Option<LocalCandidate>, ProfileError> {
    let mut candidates = discover_all_local_candidates()?;
    Ok(if candidates.is_empty() {
        None
    } else {
        Some(candidates.remove(0))
    })
}

/// Discovers every valid registration, default channel first.
///
/// A malformed or unsafe record is reported, not skipped: silently preferring
/// the other channel could hide a tampered or broken installation.
///
/// # Errors
///
/// Returns an error when a registration on either channel is malformed or
/// unsafe, or when its state root cannot be determined or read.
pub fn discover_all_local_candidates() -> Result<Vec<LocalCandidate>, ProfileError> {
    discover_all_local_candidates_at(None)
}

/// Discovers every valid registration under an explicit state root.
///
/// Tests use this so a developer machine's real service cannot leak into a
/// fixture. Production passes `None` and reads the process environment.
///
/// # Errors
///
/// Returns an error when a registration under `state_root` on either channel
/// is malformed or unsafe, or when it cannot be read.
pub fn discover_all_local_candidates_at(
    state_root: Option<&std::path::Path>,
) -> Result<Vec<LocalCandidate>, ProfileError> {
    let mut candidates = Vec::new();
    for channel in [ServiceChannel::Default, ServiceChannel::Local] {
        let registration = match state_root {
            Some(root) => ServiceRegistrationFile::new(root.to_owned(), channel),
            None => ServiceRegistrationFile::from_environment(channel)?,
        };
        if let Some(discovered) = registration.discover()? {
            candidates.push(LocalCandidate {
                channel,
                registration,
                discovered,
            });
        }
    }
    Ok(candidates)
}

/// Discovers the candidate whose registration source matches `source`.
///
/// # Errors
///
/// Returns an error when the registration behind `source` is malformed,
/// unsafe, or cannot be read.
pub fn discover_local_candidate_for_source(
    source: &LocalRegistrationSource,
) -> Result<Option<LocalCandidate>, ProfileError> {
    let registration = ServiceRegistrationFile::from_source(source);
    let Some(discovered) = registration.discover()? else {
        return Ok(None);
    };
    Ok(Some(LocalCandidate {
        channel: source.channel(),
        registration,
        discovered,
    }))
}

/// Discovers the candidate whose current generation matches `service_id`.
///
/// Used only to identify the channel of a legacy version 1 profile. A match is
/// evidence, not trust: the source still has to validate and probe healthy.
///
/// # Errors
///
/// Returns the error of [`discover_all_local_candidates`] when a registration
/// is malformed, unsafe, or cannot be read.
pub fn discover_local_candidate_for_generation(
    service_id: &str,
) -> Result<Option<LocalCandidate>, ProfileError> {
    discover_local_candidate_for_generation_at(service_id, None)
}

/// Generation match under an explicit state root.
///
/// # Errors
///
/// Returns the error of [`discover_all_local_candidates_at`] when a
/// registration under `state_root` is malformed, unsafe, or cannot be read.
pub fn discover_local_candidate_for_generation_at(
    service_id: &str,
    state_root: Option<&std::path::Path>,
) -> Result<Option<LocalCandidate>, ProfileError> {
    for candidate in discover_all_local_candidates_at(state_root)? {
        if candidate.service().service_id() == Some(service_id) {
            return Ok(Some(candidate));
        }
    }
    Ok(None)
}

/// A persisted profile resolved into a usable connection.
#[derive(Clone, Debug)]
pub struct ResolvedServer {
    server: ServerId,
    endpoint: ServerEndpoint,
    credential: Option<Credential>,
    capabilities: Grant,
    service: Option<VerifiedLocalService>,
}

impl ResolvedServer {
    /// Creates a resolved connection for a profile.
    pub(crate) fn new(
        server: ServerId,
        endpoint: ServerEndpoint,
        credential: Option<Credential>,
        capabilities: Grant,
        service: Option<VerifiedLocalService>,
    ) -> Self {
        Self {
            server,
            endpoint,
            credential,
            capabilities,
            service,
        }
    }

    /// The profile identifier.
    #[must_use]
    pub const fn server(&self) -> ServerId {
        self.server
    }

    /// The validated endpoint.
    #[must_use]
    pub const fn endpoint(&self) -> &ServerEndpoint {
        &self.endpoint
    }

    /// The credential loaded from the platform store.
    #[must_use]
    pub const fn credential(&self) -> Option<&Credential> {
        self.credential.as_ref()
    }

    /// Capabilities granted by the stored binding and current discovery.
    #[must_use]
    pub const fn capabilities(&self) -> &Grant {
        &self.capabilities
    }

    /// The current service observation, when this is a local profile.
    #[must_use]
    pub const fn service(&self) -> Option<&VerifiedLocalService> {
        self.service.as_ref()
    }
}

/// A profile could not be resolved.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum ProfileError {
    /// The profile database failed.
    #[error("storage failed: {0}")]
    Storage(#[from] StorageError),
    /// The registration record failed validation.
    #[error("local service discovery failed: {0}")]
    Registration(#[from] RegistrationError),
    /// A Codex profile was refused.
    #[error(transparent)]
    Codex(#[from] crate::CodexProfileError),
    /// An Amaretto profile was refused.
    #[error(transparent)]
    Amaretto(#[from] crate::AmarettoProfileError),
    /// The binding or credential operation failed.
    #[error("local service binding failed: {0}")]
    Local(#[from] LocalProfileError),
    /// The validated endpoint is not a transport endpoint.
    #[error("server endpoint is invalid: {0}")]
    Endpoint(#[from] EndpointError),
    /// No local record exists to resolve.
    #[error("no local OpenCode service is registered")]
    NoLocalService,
    /// The profile has no local binding, or it is not a local profile.
    #[error("server {server} is not bound to a local registration source")]
    NotBound {
        /// Profile that needs an explicit binding.
        server: ServerId,
    },
    /// A supplied server alias failed validation.
    #[error("the server alias is invalid: {reason}")]
    InvalidAlias {
        /// Safe explanation.
        reason: String,
    },
    /// The stored preference is not a `ServerId`.
    #[error("the stored local server identifier is invalid: {value}")]
    InvalidServerId {
        /// Stored value.
        value: String,
    },
    /// The registered source is not the one this profile was bound to.
    #[error("the local registration source for server {server} changed; pair it again")]
    TrustChanged {
        /// Profile whose registration authority changed.
        server: ServerId,
    },
    /// A version 1 profile cannot tell which of two healthy channels it used.
    #[error("server {server} could have used the installed or development OpenCode service")]
    AmbiguousLegacyLocalSource {
        /// Profile that needs the person to choose.
        server: ServerId,
        /// Validated choices, default channel first.
        options: Vec<LocalSourceOption>,
    },
    /// A manual profile's credential is missing from the platform store.
    #[error("the credential for server {server} is missing; pair it again")]
    MissingCredential {
        /// Profile that expected a credential.
        server: ServerId,
    },
    /// A manual profile stores a reference that cannot name a credential.
    #[error("the credential reference for server {server} is invalid")]
    InvalidCredentialRef {
        /// Profile with the invalid reference.
        server: ServerId,
    },
    /// The platform secret store failed.
    #[error("the platform credential store failed: {0}")]
    Secret(#[from] platform_api::SecretStoreError),
    /// Local profile machinery could not start.
    #[error("{reason}")]
    Unavailable {
        /// Safe diagnostic.
        reason: String,
    },
}

/// Returns the local profile's `ServerId`, creating and persisting one on first use.
///
/// # Errors
///
/// Returns [`ProfileError::Storage`] when the preference cannot be read or
/// written, and [`ProfileError::InvalidServerId`] when the stored value is not
/// a valid identity.
///
/// # Panics
///
/// Does not panic in practice: the update closure always returns a value, so
/// the stored value is always present.
pub fn ensure_local_server_id(store: &Store) -> Result<ServerId, ProfileError> {
    // Audit #162: create-if-absent inside one write transaction, so
    // simultaneous first launches adopt one winner instead of each
    // overwriting the preference under a different identity.
    let candidate = ServerId::new();
    let stored = store.update_preference(LOCAL_SERVER_PREFERENCE, |existing| {
        Some(existing.unwrap_or_else(|| candidate.to_string()))
    })?;
    let value = stored.expect("update_preference returns the stored value");
    ServerId::from_str(&value).map_err(|_| ProfileError::InvalidServerId { value })
}

/// Discovers the registered local service and resolves `server` against it.
///
/// # Errors
///
/// Returns [`ProfileError::TrustChanged`] when the stored source no longer
/// matches the discovered registration, and storage, credential, or binding
/// errors when the profile or its secret cannot be read or persisted.
pub fn resolve_local(
    store: &Store,
    secrets: &dyn SecretStore,
    registration: &ServiceRegistrationFile,
    server: ServerId,
    policy: BindingPolicy,
) -> Result<Option<ResolvedServer>, ProfileError> {
    crate::require_opencode(store, server)?;
    let Some(discovered) = registration.discover()? else {
        return Ok(None);
    };
    let snapshot = store.profile_snapshot(server)?;
    let stored = snapshot.profile.as_ref();
    let source = discovered.service().source().clone();
    let _lock = store.lock_profile_operations()?;
    let mut staged = StagedLocalSecret::new(secrets, server, stored)?;
    crate::journal_credentials(store, &staged.staged, stored)?;

    let prepared = match stored {
        Some(profile) if profile.local_source.is_some() => {
            let expected = profile
                .local_source
                .as_ref()
                .and_then(source_from_record)
                .ok_or(ProfileError::TrustChanged { server })?;
            if expected != source {
                return Err(ProfileError::TrustChanged { server });
            }
            let binding = LocalRegistrationBinding::new(server, source);
            load_local_service(server, &discovered, &binding, &staged)?
        }
        Some(_profile) if _profile.local_installation.is_some() => {
            // Version 1 record. The caller has already chosen this source; the
            // successful validated discovery migrates it below. A legacy
            // record has no protected credential to load, so binding provisions
            // it for the same profile slot.
            bind_local_service(server, &discovered, &staged)?
        }
        Some(_) => return Err(ProfileError::NotBound { server }),
        None => match policy {
            BindingPolicy::BindIfMissing => bind_local_service(server, &discovered, &staged)?,
            BindingPolicy::ExistingOnly => return Err(ProfileError::NotBound { server }),
        },
    };

    // The registration validator already proved the endpoint is a loopback
    // HTTP(S) address without embedded credentials. Plaintext is therefore
    // permitted only for this validated local transport.
    let endpoint = ServerEndpoint::parse(prepared.endpoint(), TransportSecurity::AllowPlaintext)?;
    persist(store, server, &snapshot, &prepared, &mut staged)?;

    Ok(Some(ResolvedServer {
        server,
        endpoint,
        credential: basic_credential(&prepared),
        capabilities: prepared.capabilities().clone(),
        service: Some(prepared.service().clone()),
    }))
}

/// Resolves an already-paired local profile against the current registration.
///
/// A version 1 profile migrates silently when exactly one healthy source is
/// plausible; two plausible channels surface [`ProfileError::AmbiguousLegacyLocalSource`].
///
/// # Errors
///
/// Returns [`ProfileError::AmbiguousLegacyLocalSource`] when two healthy
/// channels are plausible for a version 1 profile, and the errors of
/// [`resolve_stored_local_at`] otherwise.
pub fn resolve_stored_local(
    store: &Store,
    secrets: &dyn SecretStore,
    server: ServerId,
) -> Result<Option<ResolvedServer>, ProfileError> {
    resolve_stored_local_at(store, secrets, server, None)
}

/// Resolves a local profile under an explicit state root. The root also
/// rebuilds a migrated profile's stored source path (audit #180); its
/// channel is preserved.
///
/// # Errors
///
/// Returns [`ProfileError::TrustChanged`] when the stored source record cannot
/// be read back, and [`ProfileError::AmbiguousLegacyLocalSource`] when a
/// legacy record matches more than one channel. Storage, registration, and
/// credential failures are returned as their own variants.
pub fn resolve_stored_local_at(
    store: &Store,
    secrets: &dyn SecretStore,
    server: ServerId,
    state_root: Option<&std::path::Path>,
) -> Result<Option<ResolvedServer>, ProfileError> {
    crate::require_opencode(store, server)?;
    let Some(profile) = store.profile(server)? else {
        return Ok(None);
    };
    if let Some(record) = profile.local_source.as_ref() {
        let Some(source) = source_from_record(record) else {
            return Err(ProfileError::TrustChanged { server });
        };
        // Audit #180: an explicit state root applies to migrated profiles
        // too. The stored source keeps its channel (the trust decision),
        // but its absolute path is rebuilt under the given root; a root
        // that finds no candidate on that channel resolves as absent,
        // and a rebuilt path rebinds and persists the new location.
        if let Some(root) = state_root {
            let candidates = discover_all_local_candidates_at(Some(root))?;
            let Some(candidate) = candidates
                .into_iter()
                .find(|candidate| candidate.channel() == source.channel())
            else {
                return Ok(None);
            };
            if candidate.source() == &source {
                return resolve_local(
                    store,
                    secrets,
                    candidate.registration(),
                    server,
                    BindingPolicy::ExistingOnly,
                );
            }
            return rebind_local_source(store, secrets, server, candidate.source());
        }
        return match discover_local_candidate_for_source(&source)? {
            Some(candidate) => resolve_local(
                store,
                secrets,
                candidate.registration(),
                server,
                BindingPolicy::ExistingOnly,
            ),
            None => Ok(None),
        };
    }
    let Some(legacy_id) = profile.local_installation.clone() else {
        return Err(ProfileError::NotBound { server });
    };

    // A current registration may still carry the old generation id. That is
    // direct evidence of the channel the profile used.
    if let Some(candidate) = discover_local_candidate_for_generation_at(&legacy_id, state_root)? {
        return resolve_local(
            store,
            secrets,
            candidate.registration(),
            server,
            BindingPolicy::ExistingOnly,
        );
    }

    let candidates = discover_all_local_candidates_at(state_root)?;
    match candidates.len() {
        0 => Ok(None),
        1 => {
            let candidate = &candidates[0];
            resolve_local(
                store,
                secrets,
                candidate.registration(),
                server,
                BindingPolicy::ExistingOnly,
            )
        }
        _ => Err(ProfileError::AmbiguousLegacyLocalSource {
            server,
            options: candidates
                .iter()
                .map(|candidate| LocalSourceOption {
                    source: candidate.source().clone(),
                    endpoint: candidate.service().endpoint().to_owned(),
                    default_channel: candidate.channel() == ServiceChannel::Default,
                })
                .collect(),
        }),
    }
}

/// Rebinds the current validated endpoint and credential under the same
/// `ServerId` when the protected credential was lost.
///
/// This is the explicit Repair action. It never changes the profile identity
/// and never runs for an unsafe registration.
///
/// # Errors
///
/// Returns [`ProfileError::NotBound`] for a manual remote profile,
/// [`ProfileError::AmbiguousLegacyLocalSource`] when a legacy record cannot be
/// matched to exactly one healthy channel, and storage, registration, or
/// credential failures from the rebind.
pub fn repair_local(
    store: &Store,
    secrets: &dyn SecretStore,
    server: ServerId,
) -> Result<Option<ResolvedServer>, ProfileError> {
    crate::require_opencode(store, server)?;
    let snapshot = store.profile_snapshot(server)?;
    let Some(profile) = snapshot.profile.as_ref() else {
        return Ok(None);
    };
    // OC-13#6: repair rebinds a LOCAL profile. A manual remote profile
    // (no local flag, source or installation) must never be silently
    // retargeted at the discovered loopback daemon.
    if !profile.local && profile.local_source.is_none() && profile.local_installation.is_none() {
        return Err(ProfileError::NotBound { server });
    }
    let source = match profile.local_source.as_ref().and_then(source_from_record) {
        Some(source) => source,
        None => {
            // A version 1 record may still have exactly one healthy channel.
            let candidates = discover_all_local_candidates()?;
            if candidates.len() != 1 {
                return Err(ProfileError::AmbiguousLegacyLocalSource {
                    server,
                    options: candidates
                        .iter()
                        .map(|candidate| LocalSourceOption {
                            source: candidate.source().clone(),
                            endpoint: candidate.service().endpoint().to_owned(),
                            default_channel: candidate.channel() == ServiceChannel::Default,
                        })
                        .collect(),
                });
            }
            candidates[0].source().clone()
        }
    };
    let Some(candidate) = discover_local_candidate_for_source(&source)? else {
        return Ok(None);
    };
    let _lock = store.lock_profile_operations()?;
    let mut staged = StagedLocalSecret::new(secrets, server, Some(profile))?;
    crate::journal_credentials(store, &staged.staged, Some(profile))?;
    let prepared = bind_local_service(server, candidate.discovered(), &staged)?;
    let endpoint = ServerEndpoint::parse(prepared.endpoint(), TransportSecurity::AllowPlaintext)?;
    persist(store, server, &snapshot, &prepared, &mut staged)?;
    Ok(Some(ResolvedServer {
        server,
        endpoint,
        credential: basic_credential(&prepared),
        capabilities: prepared.capabilities().clone(),
        service: Some(prepared.service().clone()),
    }))
}

/// Explicitly rebinds a local profile to a chosen validated source, preserving
/// the profile identity and all cached data.
///
/// # Errors
///
/// Returns storage, registration, or credential failures from discovering the
/// source, staging its secret, or persisting the new binding. Nothing is
/// persisted when the rebind fails before the profile write.
pub fn rebind_local_source(
    store: &Store,
    secrets: &dyn SecretStore,
    server: ServerId,
    source: &LocalRegistrationSource,
) -> Result<Option<ResolvedServer>, ProfileError> {
    crate::require_opencode(store, server)?;
    let Some(candidate) = discover_local_candidate_for_source(source)? else {
        return Ok(None);
    };
    let snapshot = store.profile_snapshot(server)?;
    let stored = snapshot.profile.as_ref();
    let _lock = store.lock_profile_operations()?;
    let mut staged = StagedLocalSecret::new(secrets, server, stored)?;
    crate::journal_credentials(store, &staged.staged, stored)?;
    let prepared = bind_local_service(server, candidate.discovered(), &staged)?;
    let endpoint = ServerEndpoint::parse(prepared.endpoint(), TransportSecurity::AllowPlaintext)?;
    persist(store, server, &snapshot, &prepared, &mut staged)?;
    Ok(Some(ResolvedServer {
        server,
        endpoint,
        credential: basic_credential(&prepared),
        capabilities: prepared.capabilities().clone(),
        service: Some(prepared.service().clone()),
    }))
}

/// Migrates a legacy profile to an explicitly chosen validated source.
///
/// # Errors
///
/// Returns the errors of [`resolve_local`] for the discovered source.
pub fn adopt_local_source(
    store: &Store,
    secrets: &dyn SecretStore,
    server: ServerId,
    source: &LocalRegistrationSource,
) -> Result<Option<ResolvedServer>, ProfileError> {
    let Some(candidate) = discover_local_candidate_for_source(source)? else {
        return Ok(None);
    };
    resolve_local(
        store,
        secrets,
        candidate.registration(),
        server,
        BindingPolicy::ExistingOnly,
    )
}

fn persist(
    store: &Store,
    server: ServerId,
    snapshot: &storage_redb::ProfileSnapshot,
    prepared: &LocalServiceProfile,
    staged: &mut StagedLocalSecret<'_>,
) -> Result<(), ProfileError> {
    let stored = snapshot.profile.as_ref();
    let mut reference = staged.staged.clone();
    if let (Some(old), Some(credential)) = (
        stored.and_then(|p| p.auth_ref.as_ref()),
        prepared.credential(),
    ) {
        let old: SecretRef = old
            .parse()
            .map_err(|_| ProfileError::InvalidCredentialRef { server })?;
        if !old.names_server(server) {
            return Err(ProfileError::InvalidCredentialRef { server });
        }
        if staged
            .store
            .get(&old)?
            .is_some_and(|secret| secret.expose() == credential.expose())
        {
            reference = old;
        }
    }
    let source = prepared.binding().source();
    let record = ServerProfile {
        codex: None,
        amaretto: None,
        harness: storage_redb::HarnessKind::OpenCode,
        alias: stored
            .and_then(|profile| profile.alias.clone())
            .or_else(|| Some("Local OpenCode".to_owned())),
        endpoint: prepared.endpoint().to_owned(),
        local: true,
        // Deprecated observation, kept for downgrade readability only.
        local_installation: prepared.service().service_id().map(str::to_owned),
        local_source: Some(LocalSourceRecord::new(
            channel_name(source.channel()),
            source.path().display().to_string(),
        )),
        auth_ref: prepared.credential().map(|_| reference.as_str().to_owned()),
        allow_plaintext: true,
        paired_at_ms: stored.map_or_else(now_ms, |profile| profile.paired_at_ms),
    };
    store.compare_and_put_profile(server, snapshot, &record)?;
    staged.retained = prepared.credential().is_some() && reference == staged.staged;
    crate::delete_displaced_secret(staged.store, server, stored, &record)?;
    crate::registry::settle_credentials_locked(store, staged.store)?;
    if !crate::is_committed_successor(snapshot, &store.profile_snapshot(server)?, &record) {
        return Err(StorageError::ProfileChanged.into());
    }
    Ok(())
}

// The platform local-service code addresses the legacy per-server slot. Redirect
// those reads and writes to a unique staging slot, so failed CAS never touches
// a credential belonging to another binding.
struct StagedLocalSecret<'a> {
    store: &'a dyn SecretStore,
    legacy: SecretRef,
    staged: SecretRef,
    retained: bool,
}

impl<'a> StagedLocalSecret<'a> {
    fn new(
        store: &'a dyn SecretStore,
        server: ServerId,
        profile: Option<&ServerProfile>,
    ) -> Result<Self, ProfileError> {
        let staged = SecretRef::for_binding(server, CredentialSlot::AuthToken);
        let result = Self {
            store,
            legacy: SecretRef::for_server(server, CredentialSlot::AuthToken),
            staged,
            retained: false,
        };
        if let Some(value) = profile.and_then(|profile| profile.auth_ref.as_ref()) {
            let old: SecretRef = value
                .parse()
                .map_err(|_| ProfileError::InvalidCredentialRef { server })?;
            if !old.names_server(server) {
                return Err(ProfileError::InvalidCredentialRef { server });
            }
            if let Some(secret) = store.get(&old)? {
                store.put(&result.staged, &secret)?;
            }
        }
        Ok(result)
    }

    fn target<'b>(&'b self, reference: &'b SecretRef) -> &'b SecretRef {
        if reference == &self.legacy {
            &self.staged
        } else {
            reference
        }
    }
}

impl SecretStore for StagedLocalSecret<'_> {
    fn put(&self, reference: &SecretRef, secret: &SecretString) -> Result<(), SecretStoreError> {
        self.store.put(self.target(reference), secret)
    }
    fn get(&self, reference: &SecretRef) -> Result<Option<SecretString>, SecretStoreError> {
        self.store.get(self.target(reference))
    }
    fn delete(&self, reference: &SecretRef) -> Result<bool, SecretStoreError> {
        self.store.delete(self.target(reference))
    }
}

impl Drop for StagedLocalSecret<'_> {
    fn drop(&mut self) {
        if !self.retained {
            drop(self.store.delete(&self.staged));
        }
    }
}

/// Converts a persisted source record back into a validated source.
#[must_use]
pub fn source_from_record(record: &LocalSourceRecord) -> Option<LocalRegistrationSource> {
    let channel = match record.channel.as_str() {
        "default" => ServiceChannel::Default,
        "local" => ServiceChannel::Local,
        _ => return None,
    };
    let path = PathBuf::from(&record.path);
    // OC-13#5: a relative stored path would resolve under the
    // process working directory, which is not a trust anchor.
    if !path.is_absolute() {
        return None;
    }
    Some(LocalRegistrationSource::new(channel, path))
}

fn channel_name(channel: ServiceChannel) -> &'static str {
    match channel {
        ServiceChannel::Default => "default",
        ServiceChannel::Local => "local",
        _ => "default",
    }
}

fn basic_credential(profile: &LocalServiceProfile) -> Option<Credential> {
    profile.credential().map(|password| Credential::Basic {
        username: "opencode".to_owned(),
        password: password.clone(),
    })
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
        })
}
