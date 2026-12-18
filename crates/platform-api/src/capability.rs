//! Capability grants derived from explicit trust, never from an address.
//!
//! A remote OpenCode service speaks the same protocol as a local one, so the
//! protocol surface cannot distinguish them. Local privileges therefore come
//! from two things together:
//!
//! 1. a validated registration record written by the local service into the
//!    user's state directory ([`crate::registration`]), which only the service
//!    and the user can write; and
//! 2. an explicit binding of that registration **source** to a [`ServerId`] in
//!    the profile.
//!
//! OpenCode's registration `id` is a service-generation identifier: a restarted
//! daemon writes a different value. It is therefore an observation about the
//! current process, not an installation identity. Trust is keyed by the channel
//! and validated path of the registration instead, so a normal restart does not
//! change what the profile trusts.
//!
//! A loopback URL, an SSH tunnel, a container port forward or a server's own
//! claim of being local proves nothing. If either half is missing or refers to
//! another server, the grant stays at the remote set.

use std::collections::BTreeSet;
use std::path::PathBuf;

use identity::ServerId;

use crate::registration::ServiceChannel;

/// A capability that the client may exercise.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum Capability {
    /// Send prompts, interrupt, answer permissions and forms.
    SessionControl,
    /// Read sessions, messages and project data through the server API.
    ReadProjectData,
    /// Inspect the user's local service registration records.
    DiscoverLocalService,
    /// Ask the platform to start an installed service.
    StartLocalService,
    /// Inspect the service process named by a registration record.
    InspectLocalProcess,
    /// Open a path from the local filesystem.
    OpenLocalPath,
    /// Open a hardcoded official documentation URL in the user's browser.
    OpenDocumentation,
}

/// The capabilities granted to one server profile.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Grant {
    server: ServerId,
    trusted_local: bool,
    capabilities: BTreeSet<Capability>,
}

impl Grant {
    fn new(server: ServerId, trusted_local: bool, capabilities: &[Capability]) -> Self {
        Self {
            server,
            trusted_local,
            capabilities: capabilities.iter().copied().collect(),
        }
    }

    /// The profile this grant belongs to.
    #[must_use]
    pub const fn server(&self) -> ServerId {
        self.server
    }

    /// Whether local privileges were granted.
    #[must_use]
    pub const fn is_trusted_local(&self) -> bool {
        self.trusted_local
    }

    /// Whether one capability is granted.
    #[must_use]
    pub fn allows(&self, capability: Capability) -> bool {
        self.capabilities.contains(&capability)
    }

    /// All granted capabilities.
    pub fn capabilities(&self) -> impl Iterator<Item = Capability> + '_ {
        self.capabilities.iter().copied()
    }

    /// Refuses an action that the grant does not cover.
    ///
    /// # Errors
    ///
    /// Returns [`CapabilityDenied`] when the grant does not allow `capability`.
    pub fn require(&self, capability: Capability) -> Result<(), CapabilityDenied> {
        if self.allows(capability) {
            Ok(())
        } else {
            Err(CapabilityDenied {
                server: self.server,
                capability,
            })
        }
    }
}

/// An action was attempted without the capability that authorizes it.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("server {server} is not allowed to {capability:?}")]
pub struct CapabilityDenied {
    /// Profile that attempted the action.
    pub server: ServerId,
    /// Missing capability.
    pub capability: Capability,
}

const REMOTE: &[Capability] = &[Capability::SessionControl, Capability::ReadProjectData];

const TRUSTED_LOCAL: &[Capability] = &[
    Capability::SessionControl,
    Capability::ReadProjectData,
    Capability::DiscoverLocalService,
    Capability::StartLocalService,
    Capability::InspectLocalProcess,
    Capability::OpenLocalPath,
    Capability::OpenDocumentation,
];

/// The channel and validated path that produced a local registration.
///
/// This is what a profile trusts. It survives daemon restarts because neither
/// the channel nor the path changes when OpenCode writes a new process ID.
#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct LocalRegistrationSource {
    channel: ServiceChannel,
    path: PathBuf,
}

impl LocalRegistrationSource {
    /// Records the validated registration source.
    #[must_use]
    pub fn new(channel: ServiceChannel, path: impl Into<PathBuf>) -> Self {
        Self {
            channel,
            path: path.into(),
        }
    }

    /// Which channel writes this registration.
    #[must_use]
    pub const fn channel(&self) -> ServiceChannel {
        self.channel
    }

    /// The validated registration path.
    #[must_use]
    pub fn path(&self) -> &std::path::Path {
        &self.path
    }
}

/// A validated local service registration.
///
/// Construction is restricted to the discovery module, which is the only place
/// that checks where the record came from. Holding one of these does not grant
/// anything by itself; [`grant`] also needs the profile's explicit binding.
///
/// The registration `id`, PID, endpoint and version are observations of the
/// current service generation. None of them is a trust key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedLocalService {
    source: LocalRegistrationSource,
    service_id: Option<String>,
    endpoint: String,
    pid: u32,
    version: Option<String>,
}

impl VerifiedLocalService {
    /// Used by the discovery implementation after it has validated the record.
    pub(crate) fn from_verified_record(
        source: LocalRegistrationSource,
        service_id: Option<String>,
        endpoint: String,
        pid: u32,
        version: Option<String>,
    ) -> Self {
        Self {
            source,
            service_id,
            endpoint,
            pid,
            version,
        }
    }

    /// The registration source this record came from.
    #[must_use]
    pub const fn source(&self) -> &LocalRegistrationSource {
        &self.source
    }

    /// Current service-generation identifier, when OpenCode wrote one.
    ///
    /// This value changes on every daemon start and is never compared across
    /// launches.
    #[must_use]
    pub fn service_id(&self) -> Option<&str> {
        self.service_id.as_deref()
    }

    /// Endpoint advertised by the current service.
    #[must_use]
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// Process identifier written by the current service.
    #[must_use]
    pub const fn pid(&self) -> u32 {
        self.pid
    }

    /// Service version, when the record carries one.
    #[must_use]
    pub fn version(&self) -> Option<&str> {
        self.version.as_deref()
    }
}

/// The profile's stored decision to trust one validated registration source.
///
/// This is persisted with the profile. Creating it is a user action ("use the
/// local service"), not something the client infers from an address.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LocalRegistrationBinding {
    server: ServerId,
    source: LocalRegistrationSource,
}

impl LocalRegistrationBinding {
    /// Records that `server` may use the registration at this source.
    #[must_use]
    pub fn new(server: ServerId, source: LocalRegistrationSource) -> Self {
        Self { server, source }
    }

    /// The bound profile.
    #[must_use]
    pub const fn server(&self) -> ServerId {
        self.server
    }

    /// The registration source the profile trusts.
    #[must_use]
    pub const fn source(&self) -> &LocalRegistrationSource {
        &self.source
    }
}

/// Computes the capabilities of one profile.
///
/// `local` is the currently verified registration (if discovery and the health
/// probe ran), and `binding` is the profile's persisted trust decision. Both
/// must agree on the registration source and the server; otherwise only remote
/// capabilities are granted.
#[must_use]
pub fn grant(
    server: ServerId,
    local: Option<&VerifiedLocalService>,
    binding: Option<&LocalRegistrationBinding>,
) -> Grant {
    let trusted = match (local, binding) {
        (Some(local), Some(binding)) => {
            binding.server == server && binding.source == *local.source()
        }
        _ => false,
    };
    if trusted {
        Grant::new(server, true, TRUSTED_LOCAL)
    } else {
        Grant::new(server, false, REMOTE)
    }
}

/// Availability of a configured server, as shown in the UI.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ServerAvailability {
    /// No credential or endpoint has been established yet.
    Unpaired,
    /// A connection attempt is running.
    Connecting,
    /// The server answered and is current.
    Online,
    /// The server could not be reached.
    Offline,
    /// The server rejected the credential.
    Unauthorized,
    /// The server does not speak the pinned v2 contract.
    Incompatible,
    /// Discovery or pairing evidence changed for a trusted local profile.
    TrustChanged,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source(channel: ServiceChannel, name: &str) -> LocalRegistrationSource {
        LocalRegistrationSource::new(channel, PathBuf::from(name))
    }

    fn service(id: &str, source: LocalRegistrationSource) -> VerifiedLocalService {
        VerifiedLocalService::from_verified_record(
            source,
            Some(id.into()),
            "http://127.0.0.1:4096".into(),
            4242,
            Some("2.3.0".into()),
        )
    }

    #[test]
    fn remote_servers_never_receive_local_capabilities() {
        let server = ServerId::new();
        let grant = grant(server, None, None);
        assert!(!grant.is_trusted_local());
        assert!(grant.allows(Capability::SessionControl));
        assert!(!grant.allows(Capability::StartLocalService));
        assert!(!grant.allows(Capability::InspectLocalProcess));
        assert!(!grant.allows(Capability::OpenLocalPath));
        assert!(!grant.allows(Capability::DiscoverLocalService));
        assert!(!grant.allows(Capability::OpenDocumentation));
    }

    #[test]
    fn a_loopback_record_alone_grants_nothing() {
        let server = ServerId::new();
        let install = service("svc_1", source(ServiceChannel::Default, "service.json"));
        // Discovery succeeded, but the profile never bound that source.
        let grant = grant(server, Some(&install), None);
        assert!(!grant.is_trusted_local());
        assert!(grant.require(Capability::StartLocalService).is_err());
    }

    #[test]
    fn binding_another_servers_source_fails_closed() {
        let server = ServerId::new();
        let other = ServerId::new();
        let install = service("svc_1", source(ServiceChannel::Default, "service.json"));
        let binding =
            LocalRegistrationBinding::new(other, source(ServiceChannel::Default, "service.json"));
        let grant = grant(server, Some(&install), Some(&binding));
        assert!(!grant.is_trusted_local());
    }

    #[test]
    fn a_restarted_service_keeps_local_trust() {
        let server = ServerId::new();
        let registration_source = source(ServiceChannel::Default, "service.json");
        // Generation A was bound; generation B has a different id and pid.
        let binding = LocalRegistrationBinding::new(server, registration_source.clone());
        let restarted = VerifiedLocalService::from_verified_record(
            registration_source,
            Some("a-new-generation".into()),
            "http://127.0.0.1:4097".into(),
            9001,
            Some("2.4.0".into()),
        );
        let grant = grant(server, Some(&restarted), Some(&binding));
        assert!(grant.is_trusted_local());
    }

    #[test]
    fn a_different_registration_authority_fails_closed() {
        let server = ServerId::new();
        let install = service("svc_1", source(ServiceChannel::Local, "service-local.json"));
        let binding =
            LocalRegistrationBinding::new(server, source(ServiceChannel::Default, "service.json"));
        let grant = grant(server, Some(&install), Some(&binding));
        assert!(!grant.is_trusted_local());
    }

    #[test]
    fn a_matching_binding_grants_the_local_set() {
        let server = ServerId::new();
        let registration_source = source(ServiceChannel::Default, "service.json");
        let install = service("svc_1", registration_source.clone());
        let binding = LocalRegistrationBinding::new(server, registration_source);
        let grant = grant(server, Some(&install), Some(&binding));
        assert!(grant.is_trusted_local());
        for capability in TRUSTED_LOCAL {
            assert!(grant.allows(*capability));
        }
        assert_eq!(grant.capabilities().count(), TRUSTED_LOCAL.len());
    }
}
