//! Typed project, location and worktree identity from the pinned contract.
//!
//! Project identity is server-owned. A display name or a normalized path is
//! never used as identity, and a server-reported path is kept in the server's
//! own spelling rather than interpreted on the client's operating system.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

/// Server-reported project timestamps.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ProjectTime {
    /// Creation time in milliseconds since the Unix epoch.
    pub created: u64,
    /// Last update time in milliseconds since the Unix epoch.
    pub updated: u64,
    /// Last active time in milliseconds since the Unix epoch.
    pub active: u64,
}

/// One authoritative project record.
///
/// Equality is structural but not total: a preserved unknown field may hold a
/// JSON number, which has no `Eq` implementation.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ProjectInfo {
    /// Server-owned project identity.
    pub id: String,
    /// Canonical directory as reported by the server.
    pub canonical: String,
    /// Optional display name.
    #[serde(default)]
    pub name: Option<String>,
    /// Server-reported timestamps.
    pub time: ProjectTime,
    /// Fields this build does not name, preserved exactly as reported so a
    /// newer server field survives a decode and re-encode.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// The project a validated location belongs to.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LocationProjectRef {
    /// Server-owned project identity.
    pub id: String,
    /// Directory in the server's spelling.
    pub directory: String,
    /// Canonical directory in the server's spelling.
    pub canonical: String,
}

/// Server-validated location information.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LocationPublicInfo {
    /// Directory in the server's spelling.
    pub directory: String,
    /// Owning project identity.
    pub project: LocationProjectRef,
}

/// A saved worktree directory.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct WorktreeDirectory {
    /// Absolute directory in the server's spelling.
    pub directory: String,
    /// Optional server-selected creation strategy.
    #[serde(default)]
    pub strategy: Option<String>,
    /// Fields this build does not name, preserved exactly as reported so a
    /// newer server field survives a decode and re-encode.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_project_keeps_server_identity_separate_from_its_name() {
        let raw = br#"{
            "id": "prj_1", "canonical": "C:/Work/Repo", "name": "Repo",
            "time": {"created": 1, "updated": 2, "active": 3}, "sandboxes": []
        }"#;
        let project: ProjectInfo = serde_json::from_slice(raw).expect("project");
        assert_eq!(project.id, "prj_1");
        assert_eq!(project.canonical, "C:/Work/Repo");
        assert_eq!(project.name.as_deref(), Some("Repo"));
        assert_eq!(
            project.extra["sandboxes"],
            serde_json::json!([]),
            "an unnamed field is preserved, not dropped"
        );
    }

    #[test]
    fn a_project_without_unknown_fields_has_an_empty_extra_map() {
        let raw = br#"{
            "id": "prj_1", "canonical": "/srv/repo",
            "time": {"created": 1, "updated": 2, "active": 3}
        }"#;
        let project: ProjectInfo = serde_json::from_slice(raw).expect("project");
        assert!(project.extra.is_empty());
        assert_eq!(project.name, None);
    }

    #[test]
    fn a_location_carries_the_project_identity() {
        let raw = br#"{
            "directory": "/srv/repo",
            "project": {"id": "prj_1", "directory": "/srv/repo", "canonical": "/srv/repo/.git"}
        }"#;
        let location: LocationPublicInfo = serde_json::from_slice(raw).expect("location");
        assert_eq!(location.project.id, "prj_1");
        assert_eq!(location.directory, "/srv/repo");
    }

    #[test]
    fn a_worktree_is_not_a_project() {
        let raw = br#"{
            "directory": "D:/Work/feature", "strategy": "clone",
            "futureWorktreeField": {"kept": true}
        }"#;
        let worktree: WorktreeDirectory = serde_json::from_slice(raw).expect("worktree");
        assert_eq!(worktree.directory, "D:/Work/feature");
        assert_eq!(worktree.strategy.as_deref(), Some("clone"));
        assert_eq!(
            worktree.extra["futureWorktreeField"],
            serde_json::json!({"kept": true}),
            "an unnamed worktree field is preserved, not dropped"
        );
        let encoded = serde_json::to_value(&worktree).expect("encode");
        assert_eq!(
            encoded["futureWorktreeField"],
            serde_json::json!({"kept": true}),
            "a preserved field must round-trip, not only decode"
        );
    }

    #[test]
    fn a_worktree_without_unknown_fields_has_an_empty_extra_map() {
        let raw = br#"{"directory": "/srv/repo-feature"}"#;
        let worktree: WorktreeDirectory = serde_json::from_slice(raw).expect("worktree");
        assert!(worktree.extra.is_empty());
        assert_eq!(worktree.strategy, None);
    }
}
