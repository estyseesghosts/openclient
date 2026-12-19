//! Provider-neutral project inventory.
//!
//! A project is identified by the server's own project id, never by a
//! directory-derived group. The canonical directory is kept in the server's
//! spelling, and every field this build does not name is preserved.

use std::collections::BTreeMap;

use identity::ProjectId;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

/// Server-reported project timestamps.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct ProjectTime {
    /// Creation time in milliseconds since the Unix epoch.
    #[serde(rename = "created")]
    pub created_ms: u64,
    /// Last update time in milliseconds since the Unix epoch.
    #[serde(rename = "updated")]
    pub updated_ms: u64,
    /// Last active time in milliseconds since the Unix epoch.
    #[serde(rename = "active")]
    pub active_ms: u64,
}

/// One authoritative project, as the server reports it.
///
/// The identity is the server's upstream project id. A caller that needs the
/// server too pairs this with the connection it came from, the way a session
/// record does.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ProjectInfo {
    /// Server-owned project identity.
    pub id: ProjectId,
    /// Canonical directory in the server's spelling.
    pub canonical: String,
    /// Optional display name.
    #[serde(default)]
    pub name: Option<String>,
    /// Server-reported timestamps.
    pub time: ProjectTime,
    /// Project fields the neutral model does not name, preserved as reported.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// One saved worktree directory belonging to a project.
///
/// The directory is kept in the server's spelling and is never interpreted on
/// the client's operating system. An absent strategy stays `None`: it is
/// unknown, never an empty string.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct Worktree {
    /// Absolute directory in the server's spelling.
    pub directory: String,
    /// Server-selected creation strategy, when reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy: Option<String>,
    /// Worktree fields the neutral model does not name, preserved as reported.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[cfg(test)]
mod tests {
    use super::ProjectInfo;
    use super::Worktree;
    use serde_json::json;

    #[test]
    fn an_unknown_project_field_survives_and_identity_is_the_server_id() {
        let raw = json!({
            "id": "prj_1",
            "canonical": "C:/Work/Repo",
            "name": "Repo",
            "time": {"created": 1, "updated": 2, "active": 3},
            "futureField": {"nested": true}
        });
        let project: ProjectInfo =
            serde_json::from_value(raw).expect("a newer server field must not break the model");
        assert_eq!(project.id.as_str(), "prj_1");
        assert_eq!(project.canonical, "C:/Work/Repo");
        assert_eq!(project.name.as_deref(), Some("Repo"));
        assert_eq!(project.time.active_ms, 3);
        assert_eq!(project.extra["futureField"], json!({"nested": true}));

        let encoded = serde_json::to_value(&project).expect("encode");
        assert_eq!(
            encoded["futureField"],
            json!({"nested": true}),
            "a preserved field must round-trip, not only decode"
        );
    }

    #[test]
    fn a_worktree_keeps_its_directory_and_unnamed_fields() {
        let raw = json!({
            "directory": "D:/Work/repo-feature",
            "strategy": "clone",
            "futureWorktreeField": {"kept": true}
        });
        let worktree: Worktree = serde_json::from_value(raw).expect("worktree");
        assert_eq!(worktree.directory, "D:/Work/repo-feature");
        assert_eq!(worktree.strategy.as_deref(), Some("clone"));
        assert_eq!(worktree.extra["futureWorktreeField"], json!({"kept": true}));

        let encoded = serde_json::to_value(&worktree).expect("encode");
        assert_eq!(encoded["futureWorktreeField"], json!({"kept": true}));
    }

    #[test]
    fn a_worktree_without_a_strategy_is_unknown_not_empty() {
        let worktree: Worktree =
            serde_json::from_value(json!({"directory": "/srv/repo"})).expect("worktree");
        assert_eq!(worktree.strategy, None);
        assert!(worktree.extra.is_empty());
    }
}
