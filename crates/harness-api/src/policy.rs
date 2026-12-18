//! The permission policy a harness reports for one location.
//!
//! These are the harness's own settings. Reading them never changes them, and
//! a value this build does not recognize is [`ApprovalPolicy::Unknown`] or
//! [`SandboxPolicy::Unknown`] rather than a guessed default.

use serde::Deserialize;
use serde::Serialize;

/// The permission mode of one session, as the harness names it. Modes are
/// approval rules the harness applies, not a sandbox.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum PermissionMode {
    /// The harness asks when it judges a request needs one.
    Ask,
    /// The harness decides on its own and asks less often than `Ask`.
    Auto,
    /// Read-only: writes are refused without a prompt.
    Readonly,
    /// The harness never asks.
    Always,
}

impl PermissionMode {
    /// Every mode, in the order a person cycles through them.
    pub const ALL: [Self; 4] = [Self::Ask, Self::Auto, Self::Readonly, Self::Always];

    /// The harness's own spelling of this mode.
    #[must_use]
    pub const fn wire(self) -> &'static str {
        match self {
            Self::Ask => "ask",
            Self::Auto => "auto",
            Self::Readonly => "readonly",
            Self::Always => "always",
        }
    }

    /// Reads a harness spelling. A spelling this build does not name is `None`
    /// rather than a guessed mode.
    #[must_use]
    pub fn from_wire(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|mode| mode.wire() == value)
    }
}

/// How a harness asks a person before acting.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum ApprovalPolicy {
    /// Nothing runs without an explicit decision.
    Untrusted,
    /// The harness asks when it judges that a request needs one.
    OnRequest,
    /// The harness never asks.
    Never,
    /// A policy this build does not interpret; treat it conservatively.
    #[serde(other)]
    Unknown,
}

/// How a harness confines file and network access.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum SandboxPolicy {
    /// No filesystem writes.
    ReadOnly,
    /// Writes are confined to the workspace.
    WorkspaceWrite,
    /// No sandbox; the harness may act across the host.
    DangerFullAccess,
    /// A policy this build does not interpret; treat it conservatively.
    #[serde(other)]
    Unknown,
}

/// The effective policy a harness applies at one location.
///
/// `approval` and `sandbox` are reported separately because they are
/// independent settings; one being unknown must not hide the other.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[non_exhaustive]
pub struct PermissionPolicy {
    /// How the harness decides to ask.
    pub approval: ApprovalPolicy,
    /// How the harness confines execution.
    pub sandbox: SandboxPolicy,
}

impl PermissionPolicy {
    /// Builds a policy from its two independently reported parts.
    #[must_use]
    pub const fn new(approval: ApprovalPolicy, sandbox: SandboxPolicy) -> Self {
        Self { approval, sandbox }
    }
}

#[cfg(test)]
mod tests {
    use super::ApprovalPolicy;
    use super::PermissionPolicy;
    use super::SandboxPolicy;

    #[test]
    fn policy_parts_keep_their_wire_spelling_and_unknowns() {
        let policy =
            PermissionPolicy::new(ApprovalPolicy::OnRequest, SandboxPolicy::WorkspaceWrite);
        let json = serde_json::to_string(&policy).expect("serialize");
        assert_eq!(
            json,
            r#"{"approval":"on-request","sandbox":"workspace-write"}"#
        );
        assert_eq!(
            serde_json::from_str::<PermissionPolicy>(&json).expect("deserialize"),
            policy
        );
        let future = r#"{"approval":"when-asked","sandbox":"container"}"#;
        let unknown = serde_json::from_str::<PermissionPolicy>(future).expect("future policy");
        assert_eq!(unknown.approval, ApprovalPolicy::Unknown);
        assert_eq!(unknown.sandbox, SandboxPolicy::Unknown);
    }
}

#[cfg(test)]
mod permission_mode_tests {
    use super::PermissionMode;

    #[test]
    fn every_mode_round_trips_through_its_harness_spelling() {
        for mode in PermissionMode::ALL {
            assert_eq!(PermissionMode::from_wire(mode.wire()), Some(mode));
        }
        assert_eq!(PermissionMode::Readonly.wire(), "readonly");
    }

    #[test]
    fn an_unnamed_mode_is_not_guessed() {
        assert_eq!(PermissionMode::from_wire("full-access"), None);
        assert_eq!(PermissionMode::from_wire(""), None);
    }
}
