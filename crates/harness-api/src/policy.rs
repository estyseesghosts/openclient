//! The permission policy a harness reports for one location.
//!
//! These are the harness's own settings. Reading them never changes them, and
//! a value this build does not recognize is [`ApprovalPolicy::Unknown`] or
//! [`SandboxPolicy::Unknown`] rather than a guessed default.

use serde::Deserialize;
use serde::Serialize;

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
