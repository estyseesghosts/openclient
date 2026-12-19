//! Repository (VCS) read types from the pinned v2 server.
//!
//! Only the read routes are modelled: `vcs.get`, `vcs.status`, `vcs.base`,
//! `vcs.branch.list` and `vcs.diff`. `vcs.init` mutates the workspace and is
//! deliberately absent.
//!
//! Every response object keeps fields this build does not name in its
//! `extra` map, so a newer server can add one without failing the decode or
//! losing the value before the adapter sees it.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

/// `GET /api/vcs` data: the provider and branch state of one location.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct VcsInfo {
    /// Repository provider name, when the server reports one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    /// Current and default branch. Required by the pin.
    pub branch: VcsBranch,
    /// Fields this build does not name, preserved as reported.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Branch identity reported for a repository (`Vcs.Branch`).
///
/// Both names are optional: a detached head has no current branch, and a
/// repository without a configured default has none either. Absent is
/// unknown, never an empty name.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct VcsBranch {
    /// Checked-out branch, when there is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<String>,
    /// The repository's default branch, when reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<String>,
    /// Fields this build does not name, preserved as reported.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// One entry of `GET /api/vcs/status` (`Vcs.FileStatus`).
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct VcsFileStatus {
    /// Path relative to the repository root, in the server's spelling.
    pub file: String,
    /// Added line count.
    pub additions: u64,
    /// Deleted line count.
    pub deletions: u64,
    /// Change kind.
    pub status: VcsFileStatusKind,
    /// Fields this build does not name, preserved as reported.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Change kind of one working-tree file.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum VcsFileStatusKind {
    /// New file.
    Added,
    /// Removed file.
    Deleted,
    /// Existing file changed.
    Modified,
    /// A future kind this build does not interpret.
    #[serde(other)]
    Unknown,
}

/// `GET /api/vcs/base` data (`Vcs.Base`), when a base is known.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct VcsBase {
    /// Display name of the base.
    pub name: String,
    /// Revision the base names.
    #[serde(rename = "ref")]
    pub reference: String,
    /// How the server chose the base.
    pub source: VcsBaseSource,
    /// Fields this build does not name, preserved as reported.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// How the server chose a comparison base.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum VcsBaseSource {
    /// Recovered from the reflog.
    Reflog,
    /// The repository default.
    Default,
    /// A future source this build does not interpret.
    #[serde(other)]
    Unknown,
}

/// What `vcs.diff` compares (`Vcs.Mode`). Required by the route.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VcsMode {
    /// Uncommitted working-tree changes.
    Working,
    /// Changes against a branch.
    Branch,
    /// Changes already committed.
    Committed,
}

impl VcsMode {
    /// The wire spelling used as the `mode` query value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Working => "working",
            Self::Branch => "branch",
            Self::Committed => "committed",
        }
    }
}

/// Whether untracked entries are reported as files or folders
/// (`Vcs.Untracked`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VcsUntracked {
    /// One entry per untracked file.
    Files,
    /// One entry per untracked directory.
    Folders,
}

impl VcsUntracked {
    /// The wire spelling used as the `untracked` query value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Files => "files",
            Self::Folders => "folders",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::VcsBaseSource;
    use super::VcsFileStatus;
    use super::VcsFileStatusKind;
    use super::VcsInfo;

    #[test]
    fn unknown_branch_fields_are_preserved_not_dropped() {
        let info: VcsInfo = serde_json::from_value(serde_json::json!({
            "provider": "git",
            "branch": {
                "current": "main",
                "default": "main",
                "futureBranchField": { "kept": true }
            },
            "futureInfoField": 7
        }))
        .expect("a newer server field must not break the decode");
        assert_eq!(info.branch.current.as_deref(), Some("main"));
        assert_eq!(
            info.branch.extra["futureBranchField"],
            serde_json::json!({ "kept": true })
        );
        assert_eq!(info.extra["futureInfoField"], serde_json::json!(7));
    }

    #[test]
    fn an_unknown_file_status_and_base_source_stay_unknown() {
        let status: VcsFileStatus = serde_json::from_value(serde_json::json!({
            "file": "src/lib.rs", "additions": 1, "deletions": 2, "status": "copied"
        }))
        .expect("unknown status must not fail the entry");
        assert_eq!(status.status, VcsFileStatusKind::Unknown);
        let base: super::VcsBase = serde_json::from_value(serde_json::json!({
            "name": "main", "ref": "abc", "source": "future"
        }))
        .expect("unknown source must not fail the base");
        assert_eq!(base.source, VcsBaseSource::Unknown);
    }
}
