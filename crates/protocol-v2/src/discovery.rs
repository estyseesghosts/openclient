//! Safe metadata projections for file references and automations.
//!
//! Reference sources are reduced to a tag; no remote URI is opened here.
//! Automation records keep only display metadata: instructions, state and last
//! output are deliberately not decoded into portable storage.

use serde::Deserialize;
use serde::Serialize;

/// Discriminant of a file reference's source.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct ReferenceSource {
    /// Source tag from the server, when present.
    #[serde(rename = "_tag", default)]
    pub tag: Option<String>,
}

/// One server-provided file reference for composer suggestions.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ReferenceInfo {
    /// Display name.
    pub name: String,
    /// Absolute path in the server's spelling.
    pub path: String,
    /// Source discriminant, without a remote URI payload.
    pub source: ReferenceSource,
}

/// Lifecycle state of a benign server automation.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum AutomationStatus {
    /// Enabled.
    Active,
    /// Temporarily paused.
    Paused,
    /// Finished.
    Done,
    /// A future state; never treated as active.
    #[serde(other)]
    Unknown,
}

/// Display-safe automation metadata.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct AutomationSummary {
    /// Server automation identity.
    pub id: String,
    /// Display name.
    #[serde(default)]
    pub name: Option<String>,
    /// Project scope, when exposed.
    #[serde(rename = "projectID", default)]
    pub project_id: Option<String>,
    /// Session scope, when exposed.
    #[serde(rename = "sessionID", default)]
    pub session_id: Option<String>,
    /// Directory scope, when exposed.
    #[serde(default)]
    pub directory: Option<String>,
    /// Current authoritative state.
    pub status: AutomationStatus,
    /// Next scheduled run, when exposed.
    #[serde(rename = "nextDueAt", default)]
    pub next_due_at: Option<f64>,
    /// Last run, when exposed.
    #[serde(rename = "lastRunAt", default)]
    pub last_run_at: Option<f64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reference_keeps_the_server_path_spelling() {
        let raw = br#"{
            "name": "main.rs", "path": "D:/repo/src/main.rs",
            "source": {"_tag": "Local", "uri": "file:///D:/repo/src/main.rs"}
        }"#;
        let reference: ReferenceInfo = serde_json::from_slice(raw).expect("reference");
        assert_eq!(reference.path, "D:/repo/src/main.rs");
        assert_eq!(reference.source.tag.as_deref(), Some("Local"));
        let rendered = serde_json::to_string(&reference).expect("encode");
        assert!(!rendered.contains("uri"), "a remote URI was retained");
    }

    #[test]
    fn an_automation_keeps_only_display_metadata() {
        let raw = br#"{
            "id": "auto_1", "name": "nightly", "projectID": "prj_1",
            "status": "paused", "nextDueAt": 123, "lastRunAt": 100,
            "action": {"type": "prompt", "prompt": "do something"},
            "state": {"secret": "value"}, "lastOutput": "secret output"
        }"#;
        let summary: AutomationSummary = serde_json::from_slice(raw).expect("automation");
        assert_eq!(summary.status, AutomationStatus::Paused);
        let rendered = serde_json::to_string(&summary).expect("encode");
        assert!(
            !rendered.contains("secret"),
            "instructions or output were retained"
        );
        assert!(!rendered.contains("prompt"), "instructions were retained");
    }

    #[test]
    fn an_unknown_automation_state_is_not_active() {
        let raw = br#"{"id":"auto_2","status":"future"}"#;
        let summary: AutomationSummary = serde_json::from_slice(raw).expect("automation");
        assert_eq!(summary.status, AutomationStatus::Unknown);
    }
}
