//! Provider-neutral repository (VCS) read models.
//!
//! Harnesses name branches, change kinds and comparison bases in their own
//! vocabulary. These types keep the meaning a frontend can render and
//! preserve every field they do not name in an `extra` map. An absent value
//! stays `None`: it is unknown, never an empty string or a zero.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

/// Repository state at one location: the provider and its branches.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct VcsInfo {
    /// Repository provider, when the harness reports one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    /// Current and default branch.
    pub branch: VcsBranch,
    /// Fields the neutral model does not name, preserved as reported.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Branch identity reported for a repository.
///
/// A detached head has no current branch and a repository without a
/// configured default has none either; both stay `None`.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct VcsBranch {
    /// Checked-out branch, when there is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<String>,
    /// The repository's default branch, when reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<String>,
    /// Fields the neutral model does not name, preserved as reported.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// One working-tree file status.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct VcsStatus {
    /// Path relative to the repository root, in the harness's spelling.
    pub file: String,
    /// Added line count.
    pub additions: u64,
    /// Deleted line count.
    pub deletions: u64,
    /// Change kind.
    pub status: VcsFileStatus,
    /// Fields the neutral model does not name, preserved as reported.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Change kind of one working-tree file.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum VcsFileStatus {
    /// New file.
    Added,
    /// Removed file.
    Deleted,
    /// Existing file changed.
    Modified,
    /// A kind this build does not interpret, or none reported.
    #[default]
    #[serde(other)]
    Unknown,
}

/// The comparison base a repository reports, when it has one.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct VcsBase {
    /// Display name of the base.
    pub name: String,
    /// Revision the base names.
    #[serde(rename = "ref")]
    pub reference: String,
    /// How the harness chose the base.
    pub source: VcsBaseSource,
    /// Fields the neutral model does not name, preserved as reported.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// How a harness chose a comparison base.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum VcsBaseSource {
    /// Recovered from the reflog.
    Reflog,
    /// The repository default.
    Default,
    /// A source this build does not interpret.
    #[default]
    #[serde(other)]
    Unknown,
}

/// What a repository diff compares.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VcsMode {
    /// Uncommitted working-tree changes.
    Working,
    /// Changes against a branch.
    Branch,
    /// Changes already committed.
    Committed,
}

/// Whether untracked entries are reported as files or folders.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VcsUntracked {
    /// One entry per untracked file.
    Files,
    /// One entry per untracked directory.
    Folders,
}

#[cfg(test)]
mod tests {
    use super::VcsInfo;
    use super::VcsStatus;
    use serde_json::json;

    #[test]
    fn unknown_branch_fields_round_trip_and_an_absent_branch_stays_absent() {
        let raw = json!({
            "branch": {
                "current": "main",
                "futureBranchField": {"kept": true}
            },
            "futureInfoField": "kept"
        });
        let info: VcsInfo =
            serde_json::from_value(raw).expect("a newer harness field must not break the read");
        assert_eq!(info.branch.current.as_deref(), Some("main"));
        assert_eq!(info.branch.default, None, "absent is not an empty name");
        assert_eq!(
            info.branch.extra["futureBranchField"],
            json!({"kept": true})
        );
        assert_eq!(info.extra["futureInfoField"], json!("kept"));

        let encoded = serde_json::to_value(&info).expect("encode");
        assert_eq!(
            encoded["branch"]["futureBranchField"],
            json!({"kept": true})
        );
        assert!(
            encoded["branch"].get("default").is_none(),
            "an absent name must not serialize as null"
        );
    }

    #[test]
    fn an_unknown_file_status_is_preserved_as_unknown() {
        let status: VcsStatus = serde_json::from_value(json!({
            "file": "src/lib.rs",
            "additions": 1,
            "deletions": 2,
            "status": "copied",
            "futureStatusField": 3
        }))
        .expect("unknown status must not fail the entry");
        assert_eq!(status.status, super::VcsFileStatus::Unknown);
        assert_eq!(status.extra["futureStatusField"], json!(3));
    }
}
