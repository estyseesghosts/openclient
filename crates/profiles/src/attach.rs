//! What a client may do to reach a server: the attach/ensure policy.
//!
//! This module is pure. It decides, from what the caller asked for and what
//! it is allowed to do, which steps to take. It never starts a process or
//! makes a request. The steps are carried out by [`crate::pair`] (remote),
//! the `profiles` local functions (discovery, binding) and the
//! `local-service` crate (the only code that runs `opencode service start`).
//!
//! The rules, each covered by a test in `attach/tests.rs`:
//!
//! - **Attach is the default; starting is opt-in.** Only
//!   [`AttachRequest::EnsureLocal`] and [`AttachRequest::RepairLocal`] can
//!   start a process, and only with [`StartPermission::Allowed`]. A CLI's
//!   `--no-start-server` maps to [`StartPermission::Forbidden`], which never
//!   starts anything. This is Margarita's shell-first contract
//!   (`docs/07-cli-contract.md`) and OpenCode's split between attaching to a
//!   service and `opencode service start`.
//! - **A service that is already running is attached, never restarted.**
//!   `EnsureLocal` with a healthy registration attaches.
//! - **Remote never starts local.** `ConnectSaved` for a remote profile and
//!   `AttachUrl` never yield a start step, whatever the permission.
//! - **Leaving never stops.** There is no stop step. OpenCode's service is
//!   shared by every frontend; a client that exits only drops its connection.
//! - **Untrusted registrations stay untrusted.** A registration that is
//!   unsafe, names another PID, or belongs to a different installation is
//!   reported, not started over: starting would not fix it and could start a
//!   second service.

use identity::ServerId;

use crate::LocalProbe;

/// What the user or command line asked for.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AttachRequest {
    /// Reconnect a stored profile. `local` is the profile's kind.
    ConnectSaved {
        /// Stored profile.
        server: ServerId,
        /// Whether the profile is a local binding.
        local: bool,
    },
    /// Attach to an address. Never local discovery, even for loopback.
    AttachUrl,
    /// Attach to the local service if one is registered and healthy.
    DiscoverLocal,
    /// Attach to the local service, starting it if it is not running.
    EnsureLocal,
    /// Restart the local service, then attach. Explicit repair only.
    RepairLocal,
}

/// Whether this caller may start or restart a local process.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum StartPermission {
    /// Never start a process (`--no-start-server`, a headless tool's default).
    #[default]
    Forbidden,
    /// The user or mode permits a managed start.
    Allowed,
}

/// What a local probe found before any start.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LocalState {
    /// A validated registration answered with the registered PID.
    Healthy,
    /// No registration exists, or it names a service that is not answering.
    NotRunning,
    /// The registration describes a service that is still starting.
    Starting,
    /// The registration exists but cannot be trusted or used. Starting a
    /// service would not repair it.
    Untrusted {
        /// Safe explanation.
        reason: String,
    },
}

/// The next step. Callers loop: run the step, feed the result back.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AttachStep {
    /// Resolve the stored remote profile or the given URL ([`crate::pair`]).
    ConnectRemote,
    /// Probe the local registration and report a [`LocalState`].
    ProbeLocal,
    /// Bind and attach to the healthy local service.
    AttachLocal,
    /// Run `opencode service start` once (single-flight), then probe again.
    StartLocal,
    /// Run `opencode service restart`, then probe again.
    RestartLocal,
    /// Wait briefly and probe again; another frontend is starting it.
    WaitAndProbe,
    /// Stop and report.
    Refuse(AttachRefusal),
}

/// Why attaching stopped without a connection.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AttachRefusal {
    /// No service is running and this caller may not start one.
    NotRunningAndStartForbidden,
    /// Repair was asked for but this caller may not restart a process.
    RepairForbidden,
    /// A start was made and the service is still not healthy.
    StillNotRunning,
    /// The registration cannot be trusted; see the reason.
    Untrusted {
        /// Safe explanation.
        reason: String,
    },
}

/// The first step for a request.
#[must_use]
pub fn plan_attach(request: &AttachRequest, permission: StartPermission) -> AttachStep {
    match request {
        AttachRequest::ConnectSaved { local: false, .. } | AttachRequest::AttachUrl => {
            AttachStep::ConnectRemote
        }
        AttachRequest::ConnectSaved { local: true, .. }
        | AttachRequest::DiscoverLocal
        | AttachRequest::EnsureLocal => AttachStep::ProbeLocal,
        AttachRequest::RepairLocal => match permission {
            StartPermission::Allowed => AttachStep::RestartLocal,
            StartPermission::Forbidden => AttachStep::Refuse(AttachRefusal::RepairForbidden),
        },
    }
}

/// Whether this attempt has already run a start or restart.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PriorStart {
    /// No start or restart has run in this attempt.
    NotAttempted,
    /// A start or restart already ran in this attempt.
    Attempted,
}

/// The step after a probe.
///
/// `started` records whether this attempt already ran a start or restart; a
/// second start is never planned, so a broken service cannot loop.
#[must_use]
pub fn after_probe(
    request: &AttachRequest,
    permission: StartPermission,
    state: &LocalState,
    started: PriorStart,
) -> AttachStep {
    // Only an explicit ensure or repair may start a process. A plain
    // reconnect of a saved local profile attaches to what is running and
    // refuses when nothing is; starting one would turn every reconnect
    // into a service start.
    let may_start = permission == StartPermission::Allowed
        && matches!(
            request,
            AttachRequest::EnsureLocal | AttachRequest::RepairLocal
        );
    match state {
        LocalState::Healthy => AttachStep::AttachLocal,
        LocalState::Untrusted { reason } => AttachStep::Refuse(AttachRefusal::Untrusted {
            reason: reason.clone(),
        }),
        LocalState::Starting if started == PriorStart::NotAttempted => AttachStep::WaitAndProbe,
        LocalState::Starting | LocalState::NotRunning if started == PriorStart::Attempted => {
            AttachStep::Refuse(AttachRefusal::StillNotRunning)
        }
        LocalState::NotRunning | LocalState::Starting if may_start => AttachStep::StartLocal,
        LocalState::NotRunning | LocalState::Starting => {
            AttachStep::Refuse(AttachRefusal::NotRunningAndStartForbidden)
        }
    }
}

/// Classifies a probe for [`after_probe`].
///
/// A missing registration or a service that does not answer is
/// `NotRunning`: OpenCode's own `service start` replaces a stale record. A
/// PID mismatch, an unsafe or incompatible record, or a missing protected
/// credential is `Untrusted`: a start would not fix it.
#[must_use]
pub fn local_state(probe: &LocalProbe) -> LocalState {
    match probe {
        LocalProbe::Healthy { .. } => LocalState::Healthy,
        LocalProbe::NoRegistration | LocalProbe::NotResponding { .. } => LocalState::NotRunning,
        LocalProbe::Starting { .. } => LocalState::Starting,
        other => LocalState::Untrusted {
            reason: probe_reason(other),
        },
    }
}

/// A safe, displayable explanation of a probe outcome.
#[must_use]
pub fn probe_reason(probe: &LocalProbe) -> String {
    match probe {
        LocalProbe::NoRegistration => "no local service is registered".into(),
        LocalProbe::Starting { .. } => "the registration still describes a starting service".into(),
        LocalProbe::NotResponding { reason, .. } => format!("the service did not answer: {reason}"),
        LocalProbe::PidMismatch {
            registered_pid,
            reported_pid,
            ..
        } => format!(
            "the registration names PID {registered_pid} but the service reported {reported_pid}"
        ),
        LocalProbe::Incompatible { reason, .. } => {
            format!("the service does not speak the pinned protocol: {reason}")
        }
        LocalProbe::CredentialUnavailable { .. } => {
            "the registration requires a credential that is not available".into()
        }
        LocalProbe::UnsafeRegistration { reason, .. } => {
            format!("the registration is not safe to use: {reason}")
        }
        LocalProbe::Healthy { .. } => String::new(),
    }
}

#[cfg(test)]
mod tests;
