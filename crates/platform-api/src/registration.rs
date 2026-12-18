//! The local OpenCode service registration record.
//!
//! The service advertises its address in the user's state directory:
//! `$XDG_STATE_HOME/opencode/service-local.json` for a local build, or
//! `.../service.json` for a released channel. The record carries `id`,
//! `version`, `url`, `pid` and an optional `password`.
//!
//! This module treats that file as a security boundary. It rejects files that
//! are not private regular files, refuses records whose endpoint is not a
//! loopback HTTP(S) origin without embedded credentials, and bounds every
//! field. Discovery returns an installation only after all of that succeeds.
//! A validated record is still not a capability grant; see
//! [`crate::capability`] for the binding that must accompany it.

use std::env;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

use url::Url;

use crate::capability::{LocalRegistrationSource, VerifiedLocalService};
use crate::secret::SecretString;

// The policy half is consumed only by the Windows record check, but its
// unit tests run on every platform (see the module docs), so it compiles for
// Windows and for tests only.
#[cfg(any(windows, test))]
mod acl;

/// Registering services write a small JSON object; anything larger is not one.
const MAX_RECORD_BYTES: u64 = 16 * 1024;

const MAX_URL_BYTES: usize = 2048;
const MAX_ID_BYTES: usize = 128;
const MAX_VERSION_BYTES: usize = 64;
const MAX_PASSWORD_BYTES: usize = 4096;

/// The OpenCode state directory entry name.
const STATE_DIRECTORY: &str = "opencode";

/// On Windows, this attribute marks a junction, symlink or other reparse point.
#[cfg(windows)]
const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0000_0400;

/// Which registration file a channel writes.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub enum ServiceChannel {
    /// The released channel (`service.json`).
    Default,
    /// The local development channel (`service-local.json`).
    Local,
}

impl ServiceChannel {
    /// The file name written under the OpenCode state directory.
    #[must_use]
    pub const fn file_name(self) -> &'static str {
        match self {
            Self::Default => "service.json",
            Self::Local => "service-local.json",
        }
    }
}

/// The state directory a client searches.
///
/// OpenCode follows the XDG state convention on every platform:
/// `$XDG_STATE_HOME/opencode`, or `~/.local/state/opencode`.
///
/// # Errors
///
/// Returns [`RegistrationError::StateDirectoryUnavailable`] when neither
/// `XDG_STATE_HOME` nor the home directory is set to an absolute path.
pub fn state_home() -> Result<PathBuf, RegistrationError> {
    // OC-13#5: relative XDG_STATE_HOME or HOME values are invalid
    // (the XDG convention says to ignore them) and must never anchor
    // discovery under the process working directory, which is where
    // an untrusted checkout sits when a CLI runs inside it.
    if let Some(directory) = env::var_os("XDG_STATE_HOME") {
        let path = PathBuf::from(directory);
        if path.is_absolute() {
            return Ok(path);
        }
    }
    #[cfg(windows)]
    let home = env::var_os("USERPROFILE").or_else(|| env::var_os("HOME"));
    #[cfg(not(windows))]
    let home = env::var_os("HOME").or_else(|| env::var_os("USERPROFILE"));
    let home = home.filter(|value| PathBuf::from(value).is_absolute());
    let home = home.ok_or(RegistrationError::StateDirectoryUnavailable)?;
    Ok(PathBuf::from(home).join(".local").join("state"))
}

/// Discovers the first valid registration under `state_home`, released
/// channel first, then the local development channel.
///
/// This is the order profiles discovery uses. A malformed or unsafe record
/// is reported rather than skipped in favour of the other channel, so a
/// tampered released record cannot be hidden by a local one.
pub(crate) fn discover_first_registered(
    state_home: &Path,
) -> Result<Option<DiscoveredLocalService>, RegistrationError> {
    for channel in [ServiceChannel::Default, ServiceChannel::Local] {
        if let Some(discovered) = ServiceRegistrationFile::new(state_home, channel).discover()? {
            return Ok(Some(discovered));
        }
    }
    Ok(None)
}
/// One candidate registration file.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServiceRegistrationFile {
    channel: ServiceChannel,
    path: PathBuf,
}

impl ServiceRegistrationFile {
    /// Builds the candidate path for `state_home` and `channel`.
    #[must_use]
    pub fn new(state_home: impl Into<PathBuf>, channel: ServiceChannel) -> Self {
        Self {
            channel,
            path: state_home
                .into()
                .join(STATE_DIRECTORY)
                .join(channel.file_name()),
        }
    }

    /// Builds the candidate path from the process environment.
    ///
    /// # Errors
    ///
    /// Returns the error of [`state_home`] when no absolute state directory is
    /// available.
    pub fn from_environment(channel: ServiceChannel) -> Result<Self, RegistrationError> {
        Ok(Self::new(state_home()?, channel))
    }

    /// Rebuilds a candidate from a persisted validated source.
    #[must_use]
    pub fn from_source(source: &LocalRegistrationSource) -> Self {
        Self {
            channel: source.channel(),
            path: source.path().to_owned(),
        }
    }

    /// Which channel this candidate belongs to.
    #[must_use]
    pub const fn channel(&self) -> ServiceChannel {
        self.channel
    }

    /// The candidate file path.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The source identity a validated record from this file is bound to.
    #[must_use]
    pub fn source(&self) -> LocalRegistrationSource {
        LocalRegistrationSource::new(self.channel, self.path.clone())
    }

    /// Reads and validates the record, or `None` when it does not exist.
    ///
    /// The OpenCode client treats a missing and a corrupt registration the
    /// same way, but this client keeps them distinct: a corrupt record is a
    /// visible error rather than a silent absence.
    ///
    /// # Errors
    ///
    /// Returns [`RegistrationError::UnsafeLocation`] when the directory or the
    /// record is a link or is not the expected kind of entry, and
    /// [`RegistrationError::StateDirectoryUnavailable`] when the record path has
    /// no parent directory. A record that cannot be read or fails validation is
    /// returned as its own variant.
    pub fn read(&self) -> Result<Option<ServiceRegistration>, RegistrationError> {
        let directory = self
            .path
            .parent()
            .ok_or(RegistrationError::StateDirectoryUnavailable)?;
        let Some(directory_metadata) = metadata(directory, "inspect")? else {
            return Ok(None);
        };
        if !directory_metadata.is_dir() || is_link(&directory_metadata) {
            return Err(RegistrationError::UnsafeLocation {
                path: directory.to_owned(),
            });
        }

        let Some(file_metadata) = metadata(&self.path, "inspect")? else {
            return Ok(None);
        };
        if !file_metadata.is_file() || is_link(&file_metadata) {
            return Err(RegistrationError::UnsafeLocation {
                path: self.path.clone(),
            });
        }
        if file_metadata.len() > MAX_RECORD_BYTES {
            return Err(RegistrationError::TooLarge {
                bytes: file_metadata.len(),
                limit: MAX_RECORD_BYTES,
            });
        }
        #[cfg(unix)]
        require_private_permissions(&file_metadata)?;

        // Pin the containing directory before opening the record through
        // it, so swapping an ancestor directory between the checks above
        // and the open cannot redirect the read to a different directory.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        let pinned_directory = pin_directory(directory, &directory_metadata)?;
        #[cfg(any(target_os = "linux", target_os = "android"))]
        let file_name = self
            .path
            .file_name()
            .ok_or_else(|| RegistrationError::UnsafeLocation {
                path: self.path.clone(),
            })?;
        #[cfg(any(target_os = "linux", target_os = "android"))]
        let file = open_in_pinned_directory(&pinned_directory, file_name).map_err(|source| {
            RegistrationError::Io {
                operation: "open",
                path: self.path.clone(),
                source,
            }
        })?;
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        let file = open_private(&self.path).map_err(|source| RegistrationError::Io {
            operation: "open",
            path: self.path.clone(),
            source,
        })?;
        // Re-check the opened object. A record swapped between the metadata
        // call and the open must not become trusted.
        let opened = file.metadata().map_err(|source| RegistrationError::Io {
            operation: "inspect",
            path: self.path.clone(),
            source,
        })?;
        #[cfg(unix)]
        let same_object = same_object(&opened, &file_metadata);
        #[cfg(not(unix))]
        let same_object = true;
        if !opened.is_file() || is_link(&opened) || opened.len() > MAX_RECORD_BYTES || !same_object
        {
            return Err(RegistrationError::UnsafeLocation {
                path: self.path.clone(),
            });
        }
        // Recheck the mode on the opened file, not only the pre-open
        // metadata: a same-user swap between the two could substitute a
        // world-readable file, as the Windows handle ACL check covers.
        #[cfg(unix)]
        require_private_permissions(&opened)?;
        require_private_record(&file, directory)?;

        let mut bytes = Vec::new();
        let mut reader = file.take(MAX_RECORD_BYTES + 1);
        reader
            .read_to_end(&mut bytes)
            .map_err(|source| RegistrationError::Io {
                operation: "read",
                path: self.path.clone(),
                source,
            })?;
        if bytes.len() as u64 > MAX_RECORD_BYTES {
            return Err(RegistrationError::TooLarge {
                bytes: bytes.len() as u64,
                limit: MAX_RECORD_BYTES,
            });
        }
        let text = String::from_utf8(bytes).map_err(|_| RegistrationError::NotUtf8 {
            path: self.path.clone(),
        })?;
        ServiceRegistration::parse(&text).map(Some)
    }

    /// Reads and validates a record together with the verified service
    /// it backs (OC-13#2). This is the only public way to obtain a
    /// VerifiedLocalService: provenance is carried by the type, so no
    /// downstream crate can fabricate one from a string literal.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Self::read`].
    pub fn read_verified(
        &self,
    ) -> Result<Option<(ServiceRegistration, VerifiedLocalService)>, RegistrationError> {
        Ok(self.read()?.map(|registration| {
            let verified = registration.verified(self.source());
            (registration, verified)
        }))
    }

    /// Reads and validates a record that can back a local trust binding.
    ///
    /// An absent `id` is valid: OpenCode declares the registration identifier
    /// optional and regenerates it on every daemon start. Trust is keyed by the
    /// validated source, not by that transient identifier.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Self::read`] when the record cannot be read or
    /// fails validation.
    pub fn discover(&self) -> Result<Option<DiscoveredLocalService>, RegistrationError> {
        let Some(registration) = self.read()? else {
            return Ok(None);
        };
        let installation = registration.verified(self.source());
        Ok(Some(DiscoveredLocalService {
            service: installation,
            password: registration.password().cloned(),
        }))
    }
}

/// A registration record that passed structural and endpoint validation.
#[derive(Clone, Debug)]
pub struct ServiceRegistration {
    id: Option<String>,
    version: Option<String>,
    url: Url,
    pid: u32,
    password: Option<SecretString>,
}

impl ServiceRegistration {
    /// Parses and validates a registration file's contents.
    ///
    /// Crate-private (OC-13#2): downstream callers go through
    /// ServiceRegistrationFile::read / read_verified, which prove the
    /// record came from a validated file. Unknown fields are ignored
    /// so a newer OpenCode build can add informational fields without
    /// breaking this client. Every field this client acts on is
    /// validated.
    pub(crate) fn parse(text: &str) -> Result<Self, RegistrationError> {
        let wire: RegistrationWire =
            serde_json::from_str(text).map_err(|source| RegistrationError::Malformed { source })?;

        let id = wire
            .id
            .map(|value| validate_token("id", &value, MAX_ID_BYTES))
            .transpose()?;
        let version = wire
            .version
            .map(|value| validate_token("version", &value, MAX_VERSION_BYTES))
            .transpose()?;
        if wire.pid == 0 {
            return Err(RegistrationError::InvalidField { field: "pid" });
        }
        let url = validate_endpoint(&wire.url)?;
        let password = match wire.password {
            Some(value) if value.is_empty() => None,
            Some(value) => {
                validate_password(&value)?;
                Some(SecretString::new(value))
            }
            None => None,
        };

        Ok(Self {
            id,
            version,
            url,
            pid: wire.pid,
            password,
        })
    }

    /// Installation identifier, when the service wrote one.
    #[must_use]
    pub fn id(&self) -> Option<&str> {
        self.id.as_deref()
    }

    /// Service version, when the record carries one.
    #[must_use]
    pub fn version(&self) -> Option<&str> {
        self.version.as_deref()
    }

    /// Validated service endpoint.
    #[must_use]
    pub fn url(&self) -> &Url {
        &self.url
    }

    /// Process identifier written by the service.
    #[must_use]
    pub const fn pid(&self) -> u32 {
        self.pid
    }

    /// Basic-auth password for the registered service, when present.
    #[must_use]
    pub fn password(&self) -> Option<&SecretString> {
        self.password.as_ref()
    }

    /// Builds the current-generation observation for this validated record.
    ///
    /// The source is supplied by the caller that validated the path; the
    /// process `id`, PID, endpoint and version are observations only.
    #[must_use]
    pub(crate) fn verified(&self, source: LocalRegistrationSource) -> VerifiedLocalService {
        VerifiedLocalService::from_verified_record(
            source,
            self.id().map(str::to_owned),
            self.url().as_str().to_owned(),
            self.pid(),
            self.version().map(str::to_owned),
        )
    }
}

/// A validated registration plus the credential needed to connect to it.
#[derive(Clone, Debug)]
pub struct DiscoveredLocalService {
    service: VerifiedLocalService,
    password: Option<SecretString>,
}

impl DiscoveredLocalService {
    /// The validated service observation.
    #[must_use]
    pub fn service(&self) -> &VerifiedLocalService {
        &self.service
    }

    /// The registered password, when the service requires one.
    #[must_use]
    pub fn password(&self) -> Option<&SecretString> {
        self.password.as_ref()
    }
}

#[derive(serde::Deserialize)]
struct RegistrationWire {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    version: Option<String>,
    url: String,
    pid: u32,
    #[serde(default)]
    password: Option<String>,
}

fn metadata(
    path: &Path,
    operation: &'static str,
) -> Result<Option<fs::Metadata>, RegistrationError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(source) => Err(RegistrationError::Io {
            operation,
            path: path.to_owned(),
            source,
        }),
    }
}

#[cfg(windows)]
fn open_private(path: &Path) -> std::io::Result<fs::File> {
    use std::os::windows::fs::OpenOptionsExt;

    const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    fs::OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn open_private(path: &Path) -> std::io::Result<fs::File> {
    use std::os::unix::fs::OpenOptionsExt;

    const O_NOFOLLOW: i32 = 0o400000;
    fs::OpenOptions::new()
        .read(true)
        .custom_flags(O_NOFOLLOW)
        .open(path)
}

#[cfg(not(any(windows, target_os = "linux", target_os = "android")))]
fn open_private(path: &Path) -> std::io::Result<fs::File> {
    fs::File::open(path)
}

#[cfg(windows)]
fn is_link(metadata: &fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;

    metadata.file_type().is_symlink()
        || metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
}

#[cfg(not(windows))]
fn is_link(metadata: &fs::Metadata) -> bool {
    metadata.file_type().is_symlink()
}

#[cfg(unix)]
fn require_private_permissions(metadata: &fs::Metadata) -> Result<(), RegistrationError> {
    use std::os::unix::fs::PermissionsExt;

    let mode = metadata.permissions().mode() & 0o777;
    if mode & 0o077 != 0 {
        return Err(RegistrationError::InsecurePermissions { mode });
    }
    Ok(())
}

#[cfg(unix)]
fn same_object(left: &fs::Metadata, right: &fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;

    left.dev() == right.dev() && left.ino() == right.ino()
}

/// Opens `directory` without following a final symlink and confirms it is
/// the same directory object the path check inspected.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn pin_directory(directory: &Path, expected: &fs::Metadata) -> Result<fs::File, RegistrationError> {
    use std::os::unix::fs::MetadataExt;
    use std::os::unix::fs::OpenOptionsExt;

    const O_DIRECTORY: i32 = 0o0200000;
    const O_NOFOLLOW: i32 = 0o400000;
    const O_CLOEXEC: i32 = 0o2000000;
    let pinned = fs::OpenOptions::new()
        .read(true)
        .custom_flags(O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC)
        .open(directory)
        .map_err(|source| RegistrationError::Io {
            operation: "open",
            path: directory.to_owned(),
            source,
        })?;
    let opened = pinned.metadata().map_err(|source| RegistrationError::Io {
        operation: "inspect",
        path: directory.to_owned(),
        source,
    })?;
    if !opened.is_dir() || opened.dev() != expected.dev() || opened.ino() != expected.ino() {
        return Err(RegistrationError::UnsafeLocation {
            path: directory.to_owned(),
        });
    }
    Ok(pinned)
}

/// Opens `name` relative to a pinned directory, addressed through
/// `/proc/self/fd`, so the containing directory is the pinned object even
/// if its path is renamed or replaced after pinning.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn open_in_pinned_directory(
    pinned_directory: &fs::File,
    name: &std::ffi::OsStr,
) -> std::io::Result<fs::File> {
    use std::os::unix::io::AsRawFd;

    let path = PathBuf::from(format!("/proc/self/fd/{}", pinned_directory.as_raw_fd())).join(name);
    open_private(&path)
}
/// Verifies the ACL of the opened record and of its containing directory on
/// Windows. Unix has no ACL stage; its mode is checked before the open
/// and rechecked on the opened file.
#[cfg(windows)]
fn require_private_record(file: &fs::File, directory: &Path) -> Result<(), RegistrationError> {
    acl::require_private_file(file, "file")?;
    acl::require_private(directory, "directory")
}

#[cfg(unix)]
fn require_private_record(_file: &fs::File, _directory: &Path) -> Result<(), RegistrationError> {
    // Unix has no ACL stage; the mode is rechecked on the opened file.
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn require_private_record(_file: &fs::File, _directory: &Path) -> Result<(), RegistrationError> {
    Ok(())
}

/// Creates a temporary state root whose ACL grants only the current user,
/// SYSTEM and Administrators.
///
/// Tests that exercise registration discovery need a directory that satisfies
/// the Windows ACL policy; the ambient temp directory may inherit broader
/// grants (application containers, sandbox groups, another local user).
#[cfg(test)]
pub(crate) fn private_temp_root() -> tempfile::TempDir {
    let root = tempfile::TempDir::new().expect("temporary directory should exist");
    #[cfg(windows)]
    restrict_to_current_user(root.path());
    root
}

#[cfg(all(test, windows))]
fn restrict_to_current_user(path: &Path) {
    use std::process::Command;

    let user = std::env::var("USERNAME").expect("Windows defines USERNAME");
    // Inheritable flags are valid on containers only; a file grant with them
    // silently leaves the DACL empty.
    let rights = if path.is_dir() { "(OI)(CI)F" } else { "F" };
    let status = Command::new("icacls")
        .arg(path)
        .arg("/inheritance:r")
        .arg("/grant:r")
        .arg(format!("{user}:{rights}"))
        .arg("/grant:r")
        .arg(format!("SYSTEM:{rights}"))
        .arg("/grant:r")
        .arg(format!("Administrators:{rights}"))
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .expect("icacls is available on Windows");
    assert!(
        status.success(),
        "could not make {} private; icacls exited with {status}",
        path.display()
    );
}

fn validate_token(
    field: &'static str,
    value: &str,
    limit: usize,
) -> Result<String, RegistrationError> {
    if value.is_empty() || value.len() > limit || !value.chars().all(|c| c.is_ascii_graphic()) {
        return Err(RegistrationError::InvalidField { field });
    }
    Ok(value.to_owned())
}

/// Passwords are printable ASCII including the space character, which
/// `is_ascii_graphic` excludes. Control characters and non-ASCII remain
/// rejected, matching the documented printable-ASCII bound.
fn validate_password(value: &str) -> Result<String, RegistrationError> {
    if value.is_empty()
        || value.len() > MAX_PASSWORD_BYTES
        || !value.chars().all(|c| c == ' ' || c.is_ascii_graphic())
    {
        return Err(RegistrationError::InvalidField { field: "password" });
    }
    Ok(value.to_owned())
}

fn validate_endpoint(value: &str) -> Result<Url, RegistrationError> {
    if value.is_empty() || value.len() > MAX_URL_BYTES {
        return Err(RegistrationError::InvalidField { field: "url" });
    }
    let mut url = Url::parse(value).map_err(|_| RegistrationError::UnsafeEndpoint {
        reason: "not an absolute URL",
    })?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(RegistrationError::UnsafeEndpoint {
            reason: "scheme is not HTTP or HTTPS",
        });
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(RegistrationError::UnsafeEndpoint {
            reason: "URL embeds user information",
        });
    }
    if url.fragment().is_some() {
        return Err(RegistrationError::UnsafeEndpoint {
            reason: "URL has a fragment",
        });
    }
    if url.query().is_some() {
        return Err(RegistrationError::UnsafeEndpoint {
            reason: "URL has a query",
        });
    }
    // The record names an origin, not a service-chosen subpath: calls
    // must stay at the root the service advertises.
    if !matches!(url.path(), "" | "/") {
        return Err(RegistrationError::UnsafeEndpoint {
            reason: "URL has a non-root path",
        });
    }
    if url.port().is_none() {
        return Err(RegistrationError::UnsafeEndpoint {
            reason: "URL has no explicit port",
        });
    }
    let loopback = match url.host() {
        Some(url::Host::Ipv4(address)) => address.is_loopback(),
        Some(url::Host::Ipv6(address)) => address.is_loopback(),
        Some(url::Host::Domain(name)) => name.eq_ignore_ascii_case("localhost"),
        None => false,
    };
    let unspecified = matches!(
        url.host_str()
            .unwrap_or_default()
            .trim_start_matches('[')
            .trim_end_matches(']'),
        "0.0.0.0" | "::"
    );
    if unspecified {
        // A service that listens on every interface registers the wildcard
        // address. Connecting to the loopback address on the same port is the
        // local-only interpretation of that record; never connect to the
        // wildcard itself. `set_host` requires brackets around IPv6 literals.
        let loopback = if url
            .host()
            .is_some_and(|host| matches!(host, url::Host::Ipv6(_)))
        {
            "[::1]"
        } else {
            "127.0.0.1"
        };
        url.set_host(Some(loopback))
            .map_err(|_| RegistrationError::UnsafeEndpoint {
                reason: "host is not loopback",
            })?;
        return Ok(url);
    }
    if !loopback {
        return Err(RegistrationError::UnsafeEndpoint {
            reason: "host is not loopback",
        });
    }
    Ok(url)
}

/// A registration record that cannot be trusted.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum RegistrationError {
    /// The record is not valid JSON matching the registration schema.
    #[error("the local service registration is not valid: {source}")]
    Malformed {
        /// Parser error.
        #[source]
        source: serde_json::Error,
    },
    /// The record exceeds the accepted size.
    #[error("the local service registration is {bytes} bytes; the limit is {limit}")]
    TooLarge {
        /// Observed size.
        bytes: u64,
        /// Maximum accepted size.
        limit: u64,
    },
    /// The file is not UTF-8.
    #[error("{path} is not UTF-8")]
    NotUtf8 {
        /// Rejected path.
        path: PathBuf,
    },
    /// A field is empty, oversized or contains unsafe characters.
    #[error("the local service registration has an invalid {field}")]
    InvalidField {
        /// Field name.
        field: &'static str,
    },
    /// The endpoint would send credentials somewhere other than loopback.
    #[error("the local service registration endpoint is unsafe: {reason}")]
    UnsafeEndpoint {
        /// Rejection reason.
        reason: &'static str,
    },
    /// The record is readable by another user.
    #[error("the local service registration has permissions {mode:o}; it must be private")]
    InsecurePermissions {
        /// Observed Unix mode.
        mode: u32,
    },
    /// The record or its directory has an access-control list that grants
    /// someone other than the current user, SYSTEM or Administrators.
    #[error("the local service registration {target} is not private: {reason}")]
    InsecureAcl {
        /// Which object failed, `file` or `directory`.
        target: &'static str,
        /// Why it failed.
        reason: String,
    },
    /// The record is not a regular file in a real directory.
    #[error("{path} is not a private regular file")]
    UnsafeLocation {
        /// Rejected path.
        path: PathBuf,
    },
    /// A filesystem operation failed.
    #[error("cannot {operation} {path}: {source}")]
    Io {
        /// Operation name.
        operation: &'static str,
        /// Path involved.
        path: PathBuf,
        /// Underlying error.
        #[source]
        source: std::io::Error,
    },
    /// No home or state directory is configured.
    #[error("the OpenCode state directory is not available in this environment")]
    StateDirectoryUnavailable,
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::Path;

    use super::{
        DiscoveredLocalService, RegistrationError, ServiceChannel, ServiceRegistration,
        ServiceRegistrationFile,
    };

    const VALID: &str = r#"{"id":"svc_1","version":"2.3.0","url":"http://127.0.0.1:4096","pid":4242,"password":"secret"}"#;

    fn parse(text: &str) -> ServiceRegistration {
        ServiceRegistration::parse(text).expect("record should parse")
    }

    fn write_record(root: &Path, channel: ServiceChannel, text: &str) {
        let directory = root.join("opencode");
        fs::create_dir_all(&directory).expect("state directory should be created");
        let path = directory.join(channel.file_name());
        fs::write(&path, text).expect("record should be written");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600))
                .expect("record permissions should be private");
        }
    }

    fn discover(root: &Path) -> Result<Option<DiscoveredLocalService>, RegistrationError> {
        ServiceRegistrationFile::new(root, ServiceChannel::Local).discover()
    }

    #[test]
    fn a_full_record_parses() {
        let registration = parse(VALID);

        assert_eq!(registration.id(), Some("svc_1"));
        assert_eq!(registration.version(), Some("2.3.0"));
        assert_eq!(registration.url().as_str(), "http://127.0.0.1:4096/");
        assert_eq!(registration.pid(), 4242);
        assert_eq!(
            registration
                .password()
                .expect("password should be present")
                .expose(),
            "secret"
        );
    }

    #[test]
    fn optional_fields_may_be_absent() {
        let registration = parse(r#"{"url":"http://localhost:4096","pid":1}"#);

        assert_eq!(registration.id(), None);
        assert_eq!(registration.version(), None);
        assert_eq!(registration.password(), None);
    }

    #[test]
    fn unknown_fields_are_ignored() {
        let registration =
            parse(r#"{"url":"http://localhost:4096","pid":1,"future":{"nested":true}}"#);

        assert_eq!(registration.pid(), 1);
    }

    #[test]
    fn malformed_json_is_rejected() {
        let error = ServiceRegistration::parse("{").expect_err("record should be rejected");

        assert!(matches!(error, RegistrationError::Malformed { .. }));
    }

    #[test]
    fn a_zero_pid_is_rejected() {
        let error = ServiceRegistration::parse(r#"{"url":"http://localhost:4096","pid":0}"#)
            .expect_err("record should be rejected");

        assert!(matches!(
            error,
            RegistrationError::InvalidField { field: "pid" }
        ));
    }

    #[test]
    fn control_characters_in_an_identifier_are_rejected() {
        let error =
            ServiceRegistration::parse(r#"{"id":"svc\n1","url":"http://localhost:4096","pid":1}"#)
                .expect_err("record should be rejected");

        assert!(matches!(
            error,
            RegistrationError::InvalidField { field: "id" }
        ));
    }

    #[test]
    fn control_characters_in_a_password_are_rejected() {
        let error = ServiceRegistration::parse(
            r#"{"url":"http://localhost:4096","pid":1,"password":"a\rb"}"#,
        )
        .expect_err("record should be rejected");

        assert!(matches!(
            error,
            RegistrationError::InvalidField { field: "password" }
        ));
    }

    #[test]
    fn a_password_containing_spaces_is_accepted() {
        let registration =
            parse(r#"{"url":"http://localhost:4096","pid":1,"password":"a correct horse"}"#);

        assert_eq!(
            registration
                .password()
                .expect("password should be present")
                .expose(),
            "a correct horse"
        );
    }

    #[test]
    fn a_space_in_an_identifier_is_still_rejected() {
        let error =
            ServiceRegistration::parse(r#"{"id":"svc 1","url":"http://localhost:4096","pid":1}"#)
                .expect_err("record should be rejected");

        assert!(matches!(
            error,
            RegistrationError::InvalidField { field: "id" }
        ));
    }
    #[test]
    fn an_empty_password_is_treated_as_no_authentication() {
        let registration = parse(r#"{"url":"http://localhost:4096","pid":1,"password":""}"#);

        assert!(registration.password().is_none());
    }

    #[test]
    fn non_loopback_endpoints_are_rejected() {
        for url in [
            "http://example.com:4096",
            "https://192.0.2.1:4096",
            "http://localhost.example:4096",
            "http://[2001:db8::1]:4096",
        ] {
            let text = format!(r#"{{"url":"{url}","pid":1}}"#);
            let error = ServiceRegistration::parse(&text).expect_err("record should be rejected");
            assert!(
                matches!(error, RegistrationError::UnsafeEndpoint { .. }),
                "expected unsafe endpoint for {url}, got {error:?}"
            );
        }
    }

    #[test]
    fn embedded_credentials_are_rejected() {
        let error =
            ServiceRegistration::parse(r#"{"url":"http://user:password@127.0.0.1:4096","pid":1}"#)
                .expect_err("record should be rejected");

        assert!(matches!(error, RegistrationError::UnsafeEndpoint { .. }));
    }

    #[test]
    fn fragments_and_queries_are_rejected() {
        for url in [
            "http://127.0.0.1:4096/#fragment",
            "http://127.0.0.1:4096/?token=value",
        ] {
            let text = format!(r#"{{"url":"{url}","pid":1}}"#);
            let error = ServiceRegistration::parse(&text).expect_err("record should be rejected");
            assert!(matches!(error, RegistrationError::UnsafeEndpoint { .. }));
        }
    }

    #[test]
    fn non_root_paths_are_rejected() {
        for url in [
            "http://127.0.0.1:4096/api",
            "http://127.0.0.1:4096/api/v2",
            "http://0.0.0.0:4096/service",
        ] {
            let text = format!(r#"{{"url":"{url}","pid":1}}"#);
            let error = ServiceRegistration::parse(&text).expect_err("record should be rejected");
            assert!(
                matches!(error, RegistrationError::UnsafeEndpoint { .. }),
                "expected unsafe endpoint for {url}, got {error:?}"
            );
        }
    }

    #[test]
    fn the_root_path_is_accepted() {
        let text = r#"{"url":"http://127.0.0.1:4096/","pid":1}"#;
        let registration = parse(text);
        assert_eq!(registration.url().as_str(), "http://127.0.0.1:4096/");
    }
    #[test]
    fn non_http_schemes_are_rejected() {
        let error = ServiceRegistration::parse(r#"{"url":"ftp://127.0.0.1:4096","pid":1}"#)
            .expect_err("record should be rejected");

        assert!(matches!(error, RegistrationError::UnsafeEndpoint { .. }));
    }

    #[test]
    fn an_explicit_port_is_required() {
        let error = ServiceRegistration::parse(r#"{"url":"http://localhost","pid":1}"#)
            .expect_err("record should be rejected");

        assert!(matches!(error, RegistrationError::UnsafeEndpoint { .. }));
    }

    #[test]
    fn loopback_spellings_are_accepted() {
        for url in [
            "http://127.0.0.1:4096",
            "http://127.5.5.5:4096",
            "http://localhost:4096",
            "http://LOCALHOST:4096",
            "http://[::1]:4096",
            "https://localhost:4096",
        ] {
            let text = format!(r#"{{"url":"{url}","pid":1}}"#);
            ServiceRegistration::parse(&text)
                .unwrap_or_else(|error| panic!("{url} should be accepted: {error:?}"));
        }
    }

    #[test]
    fn wildcard_bind_addresses_are_rewritten_to_loopback() {
        for (url, expected) in [
            ("http://0.0.0.0:28894", "http://127.0.0.1:28894/"),
            ("http://[::]:28894", "http://[::1]:28894/"),
        ] {
            let text = format!(r#"{{"url":"{url}","pid":1}}"#);
            let registration = ServiceRegistration::parse(&text)
                .unwrap_or_else(|error| panic!("{url} should be accepted: {error:?}"));
            assert_eq!(registration.url().as_str(), expected);
        }
    }

    #[test]
    fn the_candidate_path_follows_the_channel() {
        let root = Path::new("C:/state");
        let default = ServiceRegistrationFile::new(root, ServiceChannel::Default);
        let local = ServiceRegistrationFile::new(root, ServiceChannel::Local);

        assert_eq!(
            default.path(),
            Path::new("C:/state").join("opencode").join("service.json")
        );
        assert!(local
            .path()
            .ends_with(Path::new("opencode").join("service-local.json")));
    }

    #[test]
    fn discovery_prefers_the_released_channel_over_the_local_one() {
        let root = super::private_temp_root();
        write_record(
            root.path(),
            ServiceChannel::Local,
            r#"{"id":"svc_local","url":"http://127.0.0.1:4097","pid":2}"#,
        );
        write_record(root.path(), ServiceChannel::Default, VALID);

        let discovered = super::discover_first_registered(root.path())
            .expect("discovery should succeed")
            .expect("record should exist");

        assert_eq!(discovered.service().service_id(), Some("svc_1"));
        assert_eq!(discovered.service().endpoint(), "http://127.0.0.1:4096/");
    }

    #[test]
    fn discovery_falls_back_to_the_local_channel() {
        let root = super::private_temp_root();
        write_record(root.path(), ServiceChannel::Local, VALID);

        let discovered = super::discover_first_registered(root.path())
            .expect("discovery should succeed")
            .expect("record should exist");

        assert_eq!(discovered.service().service_id(), Some("svc_1"));
    }
    #[test]
    fn a_missing_registration_is_not_an_error() {
        let root = super::private_temp_root();

        assert!(discover(root.path())
            .expect("missing record should not fail")
            .is_none());
    }

    #[test]
    fn a_valid_record_discovers_the_installation_and_password() {
        let root = super::private_temp_root();
        write_record(root.path(), ServiceChannel::Local, VALID);

        let discovered = discover(root.path())
            .expect("record should be discovered")
            .expect("record should exist");
        assert_eq!(discovered.service().service_id(), Some("svc_1"));
        assert_eq!(discovered.service().endpoint(), "http://127.0.0.1:4096/");
        assert_eq!(discovered.service().pid(), 4242);
        assert_eq!(discovered.service().version(), Some("2.3.0"));
        assert_eq!(
            discovered.service().source(),
            &root_channel_source(root.path())
        );
        assert_eq!(
            discovered
                .password()
                .expect("password should be discovered")
                .expose(),
            "secret"
        );
    }

    #[test]
    fn discovery_without_an_identifier_is_allowed() {
        let root = super::private_temp_root();
        write_record(
            root.path(),
            ServiceChannel::Local,
            r#"{"url":"http://localhost:4096","pid":1}"#,
        );

        let discovered = discover(root.path())
            .expect("an identifier-less record is structurally valid")
            .expect("record should exist");
        assert_eq!(discovered.service().service_id(), None);
        assert_eq!(
            discovered.service().source(),
            &root_channel_source(root.path())
        );
    }

    fn root_channel_source(root: &Path) -> super::LocalRegistrationSource {
        ServiceRegistrationFile::new(root, ServiceChannel::Local).source()
    }

    #[test]
    fn an_oversized_record_is_rejected_before_parsing() {
        let root = super::private_temp_root();
        let body = format!(
            r#"{{"url":"http://localhost:4096","pid":1,"pad":"{}"}}"#,
            "a".repeat(20_000)
        );
        write_record(root.path(), ServiceChannel::Local, &body);

        let error = discover(root.path()).expect_err("record should be rejected");

        assert!(matches!(error, RegistrationError::TooLarge { .. }));
    }

    #[test]
    fn a_directory_in_place_of_a_record_is_rejected() {
        let root = super::private_temp_root();
        let directory = root.path().join("opencode").join("service-local.json");
        fs::create_dir_all(&directory).expect("directory should be created");

        let error = discover(root.path()).expect_err("record should be rejected");

        assert!(matches!(error, RegistrationError::UnsafeLocation { .. }));
    }

    #[cfg(windows)]
    #[test]
    fn a_symlinked_record_is_rejected() {
        let root = super::private_temp_root();
        let state = root.path().join("opencode");
        fs::create_dir_all(&state).expect("state directory should be created");
        let target = root.path().join("elsewhere.json");
        fs::write(&target, VALID).expect("target should be written");
        if std::os::windows::fs::symlink_file(&target, state.join("service-local.json")).is_err() {
            // Creating symlinks requires Developer Mode or elevation. The
            // check is still exercised where the platform permits it.
            return;
        }

        let error = discover(root.path()).expect_err("record should be rejected");

        assert!(matches!(error, RegistrationError::UnsafeLocation { .. }));
    }

    #[cfg(unix)]
    #[test]
    fn a_symlinked_record_is_rejected() {
        let root = super::private_temp_root();
        let state = root.path().join("opencode");
        fs::create_dir_all(&state).expect("state directory should be created");
        let target = root.path().join("elsewhere.json");
        fs::write(&target, VALID).expect("target should be written");
        std::os::unix::fs::symlink(&target, state.join("service-local.json"))
            .expect("symlink should be created");

        let error = discover(root.path()).expect_err("record should be rejected");

        assert!(matches!(error, RegistrationError::UnsafeLocation { .. }));
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn a_pinned_directory_still_opens_its_record_after_the_path_is_swapped() {
        use std::io::Read;

        let root = super::private_temp_root();
        let directory = root.path().join("opencode");
        fs::create_dir_all(&directory).expect("state directory should be created");
        let record = directory.join("service-local.json");
        fs::write(&record, VALID).expect("record should be written");
        let expected = fs::symlink_metadata(&directory).expect("directory metadata");
        let pinned = super::pin_directory(&directory, &expected).expect("directory should pin");

        // Swap the directory at its path for a different one. The pinned
        // descriptor still names the original directory object.
        let moved = root.path().join("moved");
        fs::rename(&directory, &moved).expect("directory should move");
        fs::create_dir(&directory).expect("replacement directory should be created");
        fs::write(directory.join("service-local.json"), "spoofed")
            .expect("spoof should be written");

        let mut file =
            super::open_in_pinned_directory(&pinned, record.file_name().expect("file name"))
                .expect("record should open through the pinned directory");
        let mut text = String::new();
        file.read_to_string(&mut text).expect("record should read");
        assert_eq!(text, VALID);

        assert!(matches!(
            super::pin_directory(&directory, &expected),
            Err(RegistrationError::UnsafeLocation { .. })
        ));
    }
    #[cfg(unix)]
    #[test]
    fn a_record_readable_by_other_users_is_rejected() {
        use std::os::unix::fs::PermissionsExt;

        let root = super::private_temp_root();
        write_record(root.path(), ServiceChannel::Local, VALID);
        let path = root.path().join("opencode").join("service-local.json");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644))
            .expect("permissions should be set");

        let error = discover(root.path()).expect_err("record should be rejected");

        assert!(matches!(
            error,
            RegistrationError::InsecurePermissions { .. }
        ));
    }

    #[cfg(unix)]
    #[test]
    fn the_post_open_mode_check_rejects_a_world_readable_file() {
        use std::os::unix::fs::PermissionsExt;

        let root = super::private_temp_root();
        let path = root.path().join("record.json");
        fs::write(&path, VALID).expect("record should be written");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644))
            .expect("permissions should be set");

        let opened = fs::File::open(&path).expect("record should open");
        let metadata = opened.metadata().expect("opened metadata");
        let error = super::require_private_permissions(&metadata)
            .expect_err("a world-readable opened file must be rejected");
        assert!(matches!(
            error,
            RegistrationError::InsecurePermissions { mode: 0o644 }
        ));
    }

    #[cfg(windows)]
    #[test]
    fn a_registration_file_with_a_permissive_acl_is_rejected() {
        let root = super::private_temp_root();
        write_record(root.path(), ServiceChannel::Local, VALID);
        let path = root.path().join("opencode").join("service-local.json");
        grant_everyone(&path, "M");

        let error = discover(root.path()).expect_err("permissive file must be rejected");

        match error {
            RegistrationError::InsecureAcl { target, reason } => {
                assert_eq!(target, "file");
                assert!(reason.contains("S-1-1-0"), "{reason}");
            }
            other => panic!("expected InsecureAcl, got {other:?}"),
        }
    }

    #[cfg(windows)]
    #[test]
    fn a_read_only_foreign_grant_is_not_tampering() {
        let root = super::private_temp_root();
        write_record(root.path(), ServiceChannel::Local, VALID);
        let path = root.path().join("opencode").join("service-local.json");
        grant_everyone(&path, "R");

        discover(root.path()).expect("a read-only grant cannot redirect the endpoint");
    }

    #[cfg(windows)]
    #[test]
    fn a_state_directory_with_a_permissive_acl_is_rejected() {
        let root = super::private_temp_root();
        write_record(root.path(), ServiceChannel::Local, VALID);
        let state = root.path().join("opencode");
        grant_everyone(&state, "(OI)(CI)M");
        // Re-privatize the file so only the directory remains unsafe; this
        // proves the directory is checked independently.
        super::restrict_to_current_user(&state.join(ServiceChannel::Local.file_name()));

        let error = discover(root.path()).expect_err("permissive directory must be rejected");

        match error {
            RegistrationError::InsecureAcl { target, reason } => {
                assert_eq!(target, "directory");
                assert!(reason.contains("S-1-1-0"), "{reason}");
            }
            other => panic!("expected InsecureAcl, got {other:?}"),
        }
    }

    #[test]
    fn relative_state_home_values_are_ignored() {
        // Regression for OC-13#5: relative XDG_STATE_HOME / HOME values
        // must never anchor discovery under the working directory,
        // the XDG convention says to ignore them outright.
        static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _guard = ENV_LOCK.lock().expect("env lock");
        let saved: Vec<(&str, Option<std::ffi::OsString>)> =
            ["XDG_STATE_HOME", "HOME", "USERPROFILE"]
                .iter()
                .map(|name| (*name, std::env::var_os(name)))
                .collect();
        let restore = |saved: &Vec<(&str, Option<std::ffi::OsString>)>| {
            for (name, value) in saved {
                match value {
                    Some(value) => std::env::set_var(name, value),
                    None => std::env::remove_var(name),
                }
            }
        };
        // Relative XDG with an absolute HOME falls back to HOME.
        std::env::set_var("XDG_STATE_HOME", "relative/state");
        std::env::set_var("HOME", "/home/tester");
        std::env::set_var("USERPROFILE", "/home/tester");
        assert_eq!(
            super::state_home().expect("absolute home fallback"),
            std::path::PathBuf::from("/home/tester")
                .join(".local")
                .join("state")
        );
        // Relative everywhere has no usable state home at all.
        std::env::set_var("HOME", "relative/home");
        std::env::set_var("USERPROFILE", "relative/home");
        assert!(matches!(
            super::state_home(),
            Err(RegistrationError::StateDirectoryUnavailable)
        ));
        // An absolute XDG_STATE_HOME still wins, as before.
        std::env::set_var("XDG_STATE_HOME", "/var/state");
        assert_eq!(
            super::state_home().expect("absolute xdg"),
            std::path::PathBuf::from("/var/state")
        );
        restore(&saved);
    }

    #[cfg(windows)]
    fn grant_everyone(path: &Path, rights: &str) {
        let status = std::process::Command::new("icacls")
            .arg(path)
            .arg("/grant")
            .arg(format!("Everyone:{rights}"))
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .expect("icacls is available on Windows");
        assert!(
            status.success(),
            "could not grant Everyone access to {}",
            path.display()
        );
    }
}
