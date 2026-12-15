//! The local OpenCode service: find the CLI, attach, and start only when the
//! attach policy permits it.
//!
//! This crate is the single place in the core that starts an OS process for
//! OpenCode. It is separate from `runtime` (a network actor that never starts
//! anything) and from every renderer. The decisions come from
//! [`profiles::plan_attach`] and [`profiles::after_probe`]; this crate only
//! carries them out.
//!
//! - [`cli`] finds an installed `opencode` (bounded `--version`, no disk
//!   crawl).
//! - [`ensure`] runs `opencode service start` / `restart` once, shared by
//!   concurrent callers, and verifies the result through the registration
//!   and `/api/info` PID, never through the command's output.
//! - [`attach_local`] runs the policy loop for a local request.
//!
//! Nothing here ever stops a service: OpenCode's service is shared by every
//! frontend, and leaving one only drops its connection.
//!
//! A separate process (Margarita, `sandcat-cli`, a test harness) calls
//! [`attach_local`] with its own store, secret store and permission; it needs
//! no desktop code. See `docs/reusing-the-core.md`, section 7.

pub mod cli;
pub mod ensure;

pub(crate) mod process;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use platform_api::LocalRegistrationSource;
use platform_api::SecretStore;
use platform_api::ServiceRegistrationFile;
use profiles::after_probe;
use profiles::local_state;
use profiles::plan_attach;
use profiles::probe;
use profiles::AttachRefusal;
use profiles::AttachRequest;
use profiles::AttachStep;
use profiles::BindingPolicy;
use profiles::CredentialPolicy;
use profiles::LocalState;
use profiles::ProfileError;
use profiles::ResolvedServer;
use profiles::StartPermission;
use storage_redb::Store;

use crate::ensure::EnsureCoordinator;
use crate::ensure::EnsureFailure;
use crate::ensure::EnsureRunner;

/// How long one probe may take.
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);
/// How long to wait for a service another frontend is starting.
const STARTING_WAIT: Duration = Duration::from_millis(500);
/// How many waits before a "starting" service counts as not running.
const STARTING_WAITS: u32 = 20;

/// Everything [`attach_local`] needs. No field is desktop-specific.
pub struct LocalAttach<'a> {
    /// The request; `ConnectSaved { local: false }` and `AttachUrl` are
    /// refused here because they belong to [`profiles::pair`].
    pub request: AttachRequest,
    /// Whether a process may be started.
    pub permission: StartPermission,
    /// The registration to read, normally the default channel's.
    pub source: LocalRegistrationSource,
    /// The profile database.
    pub store: &'a Store,
    /// The platform secret store.
    pub secrets: &'a dyn SecretStore,
    /// The installed CLI, when found. Needed only to start or restart.
    pub cli: Option<PathBuf>,
    /// Shared across the process so concurrent attaches start once.
    pub coordinator: &'a EnsureCoordinator,
    /// Runs the CLI. Production uses [`ensure::SystemEnsureRunner`].
    pub runner: Arc<dyn EnsureRunner>,
    /// Upper bound for the start or restart command.
    pub timeout: Duration,
}

/// A verified local connection.
#[derive(Debug)]
pub struct LocalAttached {
    /// Connection settings for a supervisor.
    pub resolved: ResolvedServer,
    /// Whether this call started or restarted the service.
    pub started: bool,
}

/// Why no local connection was made.
#[derive(Debug)]
pub enum LocalAttachError {
    /// The policy stopped; see the refusal.
    Refused(AttachRefusal),
    /// A start was permitted and needed but no CLI is installed.
    NoCli,
    /// The start or restart command failed or did not verify.
    Start(EnsureFailure),
    /// Binding or storage failed.
    Profile(ProfileError),
    /// The request is a remote one; use [`profiles::pair`].
    NotLocal,
}

impl std::fmt::Display for LocalAttachError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(AttachRefusal::NotRunningAndStartForbidden) => formatter.write_str(
                "no local OpenCode service is running, and starting one is not permitted",
            ),
            Self::Refused(AttachRefusal::RepairForbidden) => {
                formatter.write_str("restarting the local service is not permitted")
            }
            Self::Refused(AttachRefusal::StillNotRunning) => {
                formatter.write_str("the local OpenCode service did not become ready")
            }
            Self::Refused(AttachRefusal::Untrusted { reason }) => {
                write!(formatter, "the local registration cannot be used: {reason}")
            }
            Self::NoCli => formatter.write_str("the OpenCode CLI is not installed"),
            Self::Start(EnsureFailure::StartFailed { reason }) => {
                write!(formatter, "the service could not start: {reason}")
            }
            Self::Start(EnsureFailure::TimedOut) => {
                formatter.write_str("the start command timed out")
            }
            Self::Start(EnsureFailure::InvalidRegistration { reason }) => {
                write!(
                    formatter,
                    "the service started but did not verify: {reason}"
                )
            }
            Self::Profile(error) => write!(formatter, "{error}"),
            Self::NotLocal => formatter.write_str("that server is not a local service"),
        }
    }
}

impl std::error::Error for LocalAttachError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Start(failure) => Some(failure),
            Self::Profile(error) => Some(error),
            Self::Refused(_) | Self::NoCli | Self::NotLocal => None,
        }
    }
}

impl From<ProfileError> for LocalAttachError {
    fn from(error: ProfileError) -> Self {
        Self::Profile(error)
    }
}

/// Runs the attach policy for a local request.
pub async fn attach_local(attach: LocalAttach<'_>) -> Result<LocalAttached, LocalAttachError> {
    let request = &attach.request;
    let mut step = plan_attach(request, attach.permission);
    let mut started = false;
    let mut waits = 0;
    loop {
        step = match step {
            AttachStep::ConnectRemote => return Err(LocalAttachError::NotLocal),
            AttachStep::Refuse(refusal) => return Err(LocalAttachError::Refused(refusal)),
            AttachStep::ProbeLocal => {
                let state = local_state(
                    &probe(
                        &attach.source,
                        None,
                        CredentialPolicy::FromRegistration,
                        PROBE_TIMEOUT,
                    )
                    .await,
                );
                // After the wait budget, a "starting" record counts as stuck.
                let started = started || (state == LocalState::Starting && waits >= STARTING_WAITS);
                after_probe(request, attach.permission, &state, started)
            }
            AttachStep::WaitAndProbe => {
                waits += 1;
                tokio::time::sleep(STARTING_WAIT).await;
                AttachStep::ProbeLocal
            }
            AttachStep::StartLocal => {
                let cli = attach.cli.as_deref().ok_or(LocalAttachError::NoCli)?;
                started = true;
                let outcome = attach
                    .coordinator
                    .ensure(
                        cli,
                        attach.source.clone(),
                        attach.runner.clone(),
                        attach.timeout,
                    )
                    .await;
                match &*outcome {
                    Ok(_) => AttachStep::AttachLocal,
                    Err(failure) => return Err(LocalAttachError::Start(failure.clone())),
                }
            }
            AttachStep::RestartLocal => {
                let cli = attach.cli.as_deref().ok_or(LocalAttachError::NoCli)?;
                started = true;
                let outcome = attach
                    .coordinator
                    .restart(
                        cli,
                        attach.source.clone(),
                        attach.runner.clone(),
                        attach.timeout,
                    )
                    .await;
                match &*outcome {
                    Ok(_) => AttachStep::ProbeLocal,
                    // The restart command ran but nothing verified. Fall back
                    // through the normal probe so the policy, not this crate,
                    // decides that the service is still not running.
                    Err(EnsureFailure::InvalidRegistration { .. }) => AttachStep::ProbeLocal,
                    Err(failure) => return Err(LocalAttachError::Start(failure.clone())),
                }
            }
            AttachStep::AttachLocal => {
                return bind(&attach).map(|resolved| LocalAttached { resolved, started });
            }
        };
    }
}

fn bind(attach: &LocalAttach<'_>) -> Result<ResolvedServer, LocalAttachError> {
    let resolved = match &attach.request {
        AttachRequest::ConnectSaved { server, .. } => {
            profiles::resolve_stored_local(attach.store, attach.secrets, *server)?
        }
        _ => {
            let server = profiles::ensure_local_server_id(attach.store)?;
            profiles::resolve_local(
                attach.store,
                attach.secrets,
                &ServiceRegistrationFile::from_source(&attach.source),
                server,
                BindingPolicy::BindIfMissing,
            )?
        }
    }
    .ok_or(LocalAttachError::Refused(AttachRefusal::StillNotRunning))?;
    profiles::select_server(attach.store, resolved.server())?;
    Ok(resolved)
}

#[cfg(test)]
mod tests;
