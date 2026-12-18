//! Portable remote pairing: one service for every client.
//!
//! [`pair`] turns a [`PairRequest`] into a stored, verified profile. It is the
//! same call for the desktop, Margarita, a headless tool or a test:
//!
//! 1. **Parse and normalize.** The address is parsed by
//!    [`ServerEndpoint::parse`], which refuses embedded credentials, queries
//!    and fragments, and keeps a reverse-proxy base path. The trailing slash
//!    is dropped, so `https://h/oc/` and `https://h/oc` are one endpoint.
//! 2. **Transport policy.** Plain HTTP is accepted for loopback hosts. Any
//!    other host needs HTTPS unless the caller sets
//!    [`PairOptions::allow_insecure_http`], the explicit unsafe override
//!    (the same rule as Margarita's `assertSecureTransport`).
//! 3. **Redeem** (links only). `GET /auth/connect/{code}` consumes the
//!    one-use code and returns a session token; see [`transport::pairing`].
//! 4. **Verify read-only.** `GET /api/info` with the credential must succeed
//!    and report a 2.x server. Nothing has been stored yet, so a wrong
//!    password, an expired code or an old server leaves no trace.
//! 5. **Commit.** An existing remote profile with the same endpoint keeps its
//!    [`ServerId`] (re-pairing never orphans drafts or cache). The secret is
//!    written to the [`SecretStore`] first and the profile second; if the
//!    profile write fails, the previous secret is restored.
//!
//! Secrets live only in the `SecretStore`. The profile holds a reference.

use identity::ConnectionEpoch;
use identity::ServerId;
use platform_api::grant;
use platform_api::CredentialSlot;
use platform_api::SecretRef;
use platform_api::SecretStore;
use platform_api::SecretString;
use protocol_v2::ApiErrorKind;
use storage_redb::ServerProfile;
use storage_redb::Store;
use thiserror::Error;
use transport::ClientLimits;
use transport::Credential;
use transport::OpenCodeClient;
use transport::PairingLink;
use transport::PairingLinkError;
use transport::ServerEndpoint;
use transport::TransportError;
use transport::TransportSecurity;

use crate::registry::resolve_stored;
use crate::ProfileError;
use crate::ResolvedServer;

/// The fixed HTTP Basic user name of an OpenCode service
/// (`packages/server/src/auth.ts`).
const OPENCODE_USERNAME: &str = "opencode";

/// What to pair.
#[derive(Debug)]
pub enum PairRequest {
    /// A one-use link printed by `opencode pair`
    /// (`https://host[/prefix]/auth/connect/<code>`).
    Link(String),
    /// An address, with the server password or anonymous when `None`.
    Manual {
        /// Server base URL.
        url: String,
        /// Server password. User name is always `opencode`.
        password: Option<SecretString>,
    },
    /// Reconnect a stored profile: resolve and verify it, change nothing.
    Existing(ServerId),
}

/// Options shared by every request.
#[derive(Clone, Debug, Default)]
pub struct PairOptions {
    /// Name to show. `None` keeps an existing profile's name, or uses
    /// `host:port` for a new one. A name another server uses gets a suffix.
    pub alias: Option<String>,
    /// Allows plain HTTP to a non-loopback host. This sends the credential
    /// unencrypted; offer it only behind an explicit, warned choice.
    pub allow_insecure_http: bool,
    /// Request limits for the verification calls.
    pub limits: ClientLimits,
}

/// A verified, stored pairing.
#[derive(Debug)]
pub struct PairOutcome {
    /// Connection settings for a supervisor.
    pub resolved: ResolvedServer,
    /// Version reported by the verified `/api/info`.
    pub version: String,
    /// Host name, when the server disclosed one.
    pub hostname: Option<String>,
    /// Whether an existing profile with this endpoint was updated in place.
    pub updated_existing: bool,
}

/// Why pairing did not complete.
///
/// Failures before the profile commit store nothing. After the
/// commit, displaced-secret deletion, credential settling and
/// selection are best-effort (their journals finish the work on the
/// next recovery), so the only post-commit error is a successor
/// check finding the profile was changed by someone else: then the
/// stored profile is not the one this call committed, and retrying
/// pairing re-reads it (OC-13#4).
#[derive(Debug, Error)]
pub enum PairError {
    /// The link could not be parsed.
    #[error(transparent)]
    Link(#[from] PairingLinkError),
    /// The address failed validation.
    #[error("the server address is invalid: {0}")]
    Endpoint(#[from] transport::EndpointError),
    /// Plain HTTP to a remote host without the explicit override.
    #[error("refusing to send credentials over plain HTTP to {host}; use https:// or a tunnel to localhost")]
    InsecureTransport {
        /// Host that was refused.
        host: String,
    },
    /// The code was expired or used, or the password was wrong.
    #[error("the server refused the credential: the pairing code is expired, already used, or the password is wrong")]
    Unauthorized,
    /// The server is not an OpenCode v2 service.
    #[error("this server runs OpenCode {version}; a 2.x service is required")]
    Incompatible {
        /// Reported version, or `unknown`.
        version: String,
    },
    /// The server could not be reached or answered with an error.
    #[error("the server could not be verified: {0}")]
    Transport(TransportError),
    /// `Existing` named a server that is not stored.
    #[error("server {0} is not paired")]
    NotPaired(ServerId),
    /// Storage or the secret store failed.
    #[error(transparent)]
    Profile(#[from] ProfileError),
}

impl From<TransportError> for PairError {
    fn from(error: TransportError) -> Self {
        match error.kind {
            ApiErrorKind::Unauthorized | ApiErrorKind::Forbidden => Self::Unauthorized,
            ApiErrorKind::Incompatible => Self::Incompatible {
                version: "unknown".to_owned(),
            },
            _ => Self::Transport(error),
        }
    }
}

/// Pairs, re-pairs or reconnects one server. See the module documentation.
///
/// # Errors
///
/// Returns [`PairError::InsecureTransport`] for plaintext to a non-loopback
/// host without permission, the parse error for a malformed link or URL, the
/// error of a failed pairing-code redemption or server verification, and a
/// storage or secret error when the profile cannot be stored.
pub async fn pair(
    store: &Store,
    secrets: &dyn SecretStore,
    request: PairRequest,
    options: &PairOptions,
) -> Result<PairOutcome, PairError> {
    let (url, password) = match request {
        PairRequest::Existing(server) => return reconnect(store, secrets, server, options).await,
        PairRequest::Manual { url, password } => {
            (url, password.filter(|secret| !secret.is_empty()))
        }
        PairRequest::Link(link) => {
            let link = PairingLink::parse(&link)?;
            let endpoint = checked_endpoint(link.base(), options)?;
            let anonymous = client(endpoint, None, options)?;
            let token = anonymous.redeem_pairing_code(link.code()).await?;
            (link.base().to_owned(), Some(token))
        }
    };
    let endpoint = checked_endpoint(&url, options)?;
    let credential = password.clone().map(basic);
    let info = verify(client(endpoint.clone(), credential.clone(), options)?).await?;

    let normalized = normalize(&endpoint);
    let lock = store
        .lock_profile_operations()
        .map_err(ProfileError::from)?;
    let existing = store
        .profiles()
        .map_err(ProfileError::from)?
        .into_iter()
        .find(|(_, profile)| {
            profile.harness == storage_redb::HarnessKind::OpenCode
                && !is_local(profile)
                && profile.endpoint == normalized
        });
    let updated_existing = existing.is_some();
    let (server, previous) =
        existing.map_or_else(|| (ServerId::new(), None), |(id, p)| (id, Some(p)));
    let snapshot = store.profile_snapshot(server).map_err(ProfileError::from)?;
    if snapshot.profile != previous {
        return Err(ProfileError::from(storage_redb::StorageError::ProfileChanged).into());
    }
    let wanted = options
        .alias
        .as_deref()
        .map(str::trim)
        .filter(|alias| !alias.is_empty())
        .map(str::to_owned)
        .or_else(|| previous.as_ref().and_then(|p| p.alias.clone()))
        .unwrap_or_else(|| default_alias(&endpoint));
    let alias = unique_alias(store, server, &wanted)?;
    let reference = SecretRef::for_binding(server, CredentialSlot::AuthToken);
    let profile = ServerProfile {
        codex: None,
        amaretto: None,
        harness: storage_redb::HarnessKind::OpenCode,
        alias: Some(alias),
        endpoint: normalized,
        local: false,
        local_installation: None,
        local_source: None,
        auth_ref: password.is_some().then(|| reference.as_str().to_owned()),
        allow_plaintext: endpoint.is_plaintext(),
        paired_at_ms: previous.as_ref().map_or_else(now_ms, |p| p.paired_at_ms),
    };
    crate::journal_credentials(store, &reference, previous.as_ref())?;
    commit(secrets, &reference, password.as_ref(), || {
        store
            .compare_and_put_profile(server, &snapshot, &profile)
            .map_err(ProfileError::from)
    })?;
    // Post-commit cleanup is best-effort: the profile is stored and
    // verified, and the credential journal settles on the next
    // recovery. Reporting failure here would claim nothing was
    // stored when it was (OC-13#4).
    drop(crate::delete_displaced_secret(
        secrets,
        server,
        previous.as_ref(),
        &profile,
    ));
    drop(crate::registry::settle_credentials_locked(store, secrets));
    drop(lock);
    let committed = store.profile_snapshot(server).map_err(ProfileError::from)?;
    if !crate::is_committed_successor(&snapshot, &committed, &profile) {
        return Err(ProfileError::from(storage_redb::StorageError::ProfileChanged).into());
    }
    drop(crate::select_server(store, server));
    Ok(PairOutcome {
        resolved: ResolvedServer::new(
            server,
            endpoint,
            credential,
            grant(server, None, None),
            None,
        ),
        version: info.version,
        hostname: info.hostname,
        updated_existing,
    })
}

async fn reconnect(
    store: &Store,
    secrets: &dyn SecretStore,
    server: ServerId,
    options: &PairOptions,
) -> Result<PairOutcome, PairError> {
    crate::require_opencode(store, server)?;
    let resolved = resolve_stored(store, secrets, server)?.ok_or(PairError::NotPaired(server))?;
    let info = verify(client(
        resolved.endpoint().clone(),
        resolved.credential().cloned(),
        options,
    )?)
    .await?;
    Ok(PairOutcome {
        resolved,
        version: info.version,
        hostname: info.hostname,
        updated_existing: true,
    })
}

/// Writes the secret, then runs `write_profile`; on failure, restores the
/// secret that was there before (or removes the new one).
///
/// The order matters: a profile is never stored that points at a missing
/// secret, and a failed re-pair keeps the working credential.
pub(crate) fn commit(
    secrets: &dyn SecretStore,
    reference: &SecretRef,
    secret: Option<&SecretString>,
    write_profile: impl FnOnce() -> Result<(), ProfileError>,
) -> Result<(), ProfileError> {
    let previous = secrets.get(reference)?;
    match secret {
        Some(secret) => secrets.put(reference, secret)?,
        None => {
            secrets.delete(reference)?;
        }
    }
    if let Err(error) = write_profile() {
        // Best effort: the original error is the one to report.
        drop(match &previous {
            Some(previous) => secrets.put(reference, previous),
            None => secrets.delete(reference).map(|_| ()),
        });
        return Err(error);
    }
    Ok(())
}

fn checked_endpoint(url: &str, options: &PairOptions) -> Result<ServerEndpoint, PairError> {
    let endpoint = ServerEndpoint::parse(url.trim(), TransportSecurity::AllowPlaintext)?;
    if endpoint.is_plaintext() && !is_loopback(&endpoint) && !options.allow_insecure_http {
        return Err(PairError::InsecureTransport {
            host: endpoint.base().host_str().unwrap_or_default().to_owned(),
        });
    }
    Ok(endpoint)
}

fn client(
    endpoint: ServerEndpoint,
    credential: Option<Credential>,
    options: &PairOptions,
) -> Result<OpenCodeClient, PairError> {
    // Verification clients are throwaway; the identity is not used for
    // routing, and the supervisor builds its own client after pairing.
    Ok(OpenCodeClient::new(
        ServerId::new(),
        ConnectionEpoch::INITIAL,
        endpoint,
        credential,
        options.limits,
    )?)
}

async fn verify(client: OpenCodeClient) -> Result<protocol_v2::ServerInfo, PairError> {
    let info = client.info().await?;
    // OpenCode 1.x has no `/api/info`; any other major is untested
    // (Margarita `src/adapter/pairing.ts` applies the same `2.` check).
    if !info.version.starts_with("2.") {
        return Err(PairError::Incompatible {
            version: info.version,
        });
    }
    Ok(info)
}

fn basic(password: SecretString) -> Credential {
    Credential::Basic {
        username: OPENCODE_USERNAME.to_owned(),
        password,
    }
}

fn normalize(endpoint: &ServerEndpoint) -> String {
    endpoint.base().as_str().trim_end_matches('/').to_owned()
}

const fn is_local(profile: &ServerProfile) -> bool {
    profile.local || profile.local_installation.is_some() || profile.local_source.is_some()
}

fn is_loopback(endpoint: &ServerEndpoint) -> bool {
    match endpoint.base().host() {
        Some(url::Host::Ipv4(address)) => address.is_loopback(),
        Some(url::Host::Ipv6(address)) => address.is_loopback(),
        Some(url::Host::Domain(name)) => {
            name.eq_ignore_ascii_case("localhost")
                || name.to_ascii_lowercase().ends_with(".localhost")
        }
        None => false,
    }
}

pub(crate) fn unique_alias(
    store: &Store,
    server: ServerId,
    wanted: &str,
) -> Result<String, ProfileError> {
    // Audit #172: every alias stored through here is validated, so a
    // newline or oversized label cannot reach the database raw.
    let wanted = crate::validated_alias(wanted)?;
    let taken: Vec<String> = store
        .profiles()?
        .into_iter()
        .filter(|(other, _)| *other != server)
        .filter_map(|(_, profile)| profile.alias)
        .collect();
    if !taken.contains(&wanted) {
        return Ok(wanted);
    }
    let mut n = 2_usize;
    loop {
        let suffix = format!(" ({n})");
        n += 1;
        // Keep the suffixed candidate inside the ServerAlias bound by
        // trimming whole characters off the base when it would overflow.
        let mut base = wanted.clone();
        while base.len() + suffix.len() > 256 {
            base.pop();
        }
        let candidate = format!("{base}{suffix}");
        if !taken.contains(&candidate) {
            return crate::validated_alias(&candidate);
        }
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
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
        })
}

#[cfg(test)]
mod tests;
