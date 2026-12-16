//! Platform capability interfaces shared by desktop and mobile.
//!
//! These traits never grant privileges based on a URL. A trusted platform
//! adapter is what proves same-machine ownership; remote servers use the same
//! transport with no local capabilities.
//!
//! The pieces fit together like this:
//!
//! - [`Grant`] computes what a profile may do from a validated installation
//!   *and* the profile's explicit binding.
//! - [`ServiceRegistrationFile`] reads and validates the local service record.
//! - [`SecretStore`] stores credentials in an operating system protected store.
//!
//! Applications name [`PlatformSecretStore`]. On Windows it is the tested
//! Credential Manager adapter ([`WindowsSecretStore`]). On Linux it is
//! [`SecretServiceStore`], the freedesktop Secret Service through
//! `secret-tool`, whose `open()` fails closed when no service is reachable. On
//! every other target it is [`UnverifiedSecretStore`], a fail-closed stub
//! whose status is reported by [`PLATFORM_STATUS`]. Registration discovery
//! is the same validated file reading on every target, released channel
//! first, but binding a discovered service still needs a working secret
//! store, so an unverified target gains no local capability from a loopback
//! URL or a registration file alone.

mod capability;
mod local_service;
mod registration;
mod secret;
mod secret_service;
#[cfg(not(windows))]
mod unsupported;
#[cfg(windows)]
mod windows;

pub use capability::{
    grant, Capability, CapabilityDenied, Grant, LocalRegistrationBinding, LocalRegistrationSource,
    ServerAvailability, VerifiedLocalService,
};
pub use local_service::{
    bind_local_service, load_local_service, LocalProfileError, LocalServiceProfile,
};
pub use registration::{
    state_home, DiscoveredLocalService, RegistrationError, ServiceChannel, ServiceRegistration,
    ServiceRegistrationFile,
};
pub use secret::{
    CredentialSlot, MemorySecretStore, SecretRef, SecretRefError, SecretStore, SecretStoreError,
    SecretString,
};
pub use secret_service::SecretServiceStore;
#[cfg(windows)]
pub use windows::discover_local_service;
#[cfg(windows)]
pub use windows::open_external_url;
#[cfg(windows)]
pub use windows::WindowsSecretStore;
#[cfg(windows)]
pub use windows::WindowsSecretStore as PlatformSecretStore;

#[cfg(target_os = "linux")]
pub use secret_service::SecretServiceStore as PlatformSecretStore;
#[cfg(not(windows))]
pub use unsupported::discover_local_service;
#[cfg(not(windows))]
pub use unsupported::open_external_url;
#[cfg(not(windows))]
pub use unsupported::UnverifiedSecretStore;
#[cfg(not(any(windows, target_os = "linux")))]
pub use unsupported::UnverifiedSecretStore as PlatformSecretStore;
// OC-13#16: the unverified-stub status is exported only where no
// real store exists (matching the PlatformSecretStore alias gates),
// so Linux diagnostics never report a working SecretServiceStore as
// the unverified stub.
#[cfg(not(any(windows, target_os = "linux")))]
pub use unsupported::PLATFORM_STATUS;
