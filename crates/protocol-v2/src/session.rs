use identity::ProjectId;
use identity::SessionId;
use serde::Deserialize;
use serde::Serialize;

use crate::location::LocationPublicRef;
use crate::revert::RevertState;

/// One page of `GET /api/session` (`session.list`).
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SessionsPage {
    /// Session summaries in the server's requested order.
    pub data: Vec<SessionInfo>,
    /// Opaque page cursors.
    pub cursor: Cursors,
}

/// Opaque cursor pair used by list endpoints.
///
/// The strings are passed back verbatim. They are not parsed, sorted or used
/// as identity (`docs/redb.md`).
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Cursors {
    /// Previous page cursor, when one exists.
    #[serde(default)]
    pub previous: Option<String>,
    /// Next page cursor, when one exists.
    #[serde(default)]
    pub next: Option<String>,
}

/// Session summary returned by OpenCode v2.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SessionInfo {
    /// Upstream session identifier.
    pub id: SessionId,
    /// Parent session when this is a subagent session.
    #[serde(rename = "parentID", default)]
    pub parent_id: Option<SessionId>,
    /// Server project identifier. Not globally meaningful.
    #[serde(rename = "projectID")]
    pub project_id: ProjectId,
    /// Selected agent, when the server reports one.
    #[serde(default)]
    pub agent: Option<String>,
    /// Selected model, when the server reports one.
    #[serde(default)]
    pub model: Option<ModelRef>,
    /// Accumulated cost in US dollars.
    pub cost: f64,
    /// Accumulated token usage.
    pub tokens: TokenUsage,
    /// Terminal outcome of the last execution, when settled.
    #[serde(default)]
    pub outcome: Option<SessionOutcome>,
    /// Session timestamps.
    pub time: SessionTime,
    /// Display title. Presentation only.
    #[serde(default)]
    pub title: Option<String>,
    /// Server-relative location subpath.
    #[serde(default)]
    pub subpath: Option<String>,
    /// Current location binding.
    pub location: LocationPublicRef,
    /// Staged, uncommitted revert, when one exists.
    #[serde(default)]
    pub revert: Option<RevertState>,
}

/// Session outcome reported by the server.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum SessionOutcome {
    /// The last execution succeeded.
    Succeeded,
    /// The last execution failed.
    Failed,
    /// The last execution was interrupted.
    Interrupted,
    /// A forward-compatible outcome unknown to this client.
    #[serde(other)]
    Unknown,
}

/// Session timestamps reported by OpenCode v2.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SessionTime {
    /// Creation time, milliseconds since the Unix epoch.
    pub created: f64,
    /// Last update time, milliseconds since the Unix epoch.
    pub updated: f64,
    /// When the session became busy.
    #[serde(default)]
    pub busy: Option<f64>,
    /// When the session became idle.
    #[serde(default)]
    pub idle: Option<f64>,
    /// When the session was last viewed.
    #[serde(default)]
    pub viewed: Option<f64>,
    /// When the session was archived.
    #[serde(default)]
    pub archived: Option<f64>,
}

/// Selected model on a session.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ModelRef {
    /// Model identifier within the provider.
    pub id: String,
    /// Provider identifier.
    #[serde(rename = "providerID")]
    pub provider_id: String,
    /// Provider-specific variant, when selected.
    #[serde(default)]
    pub variant: Option<String>,
}

/// Token usage reported by OpenCode v2.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct TokenUsage {
    /// Input tokens. Required by the pinned contract: an absent count is
    /// a decode error, so `{}` never masquerades as explicit zeros.
    pub input: f64,
    /// Output tokens. Required by the pinned contract.
    pub output: f64,
    /// Reasoning tokens. Required by the pinned contract.
    pub reasoning: f64,
    /// Cache statistics. Required by the pinned contract.
    pub cache: TokenCache,
}

/// Prompt-cache token statistics.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct TokenCache {
    /// Tokens read from cache. Required by the pinned contract.
    pub read: f64,
    /// Tokens written to cache. Required by the pinned contract.
    pub write: f64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_summary_decodes_and_preserves_identity() {
        let page: SessionsPage = serde_json::from_str(
            r#"{
              "data": [{
                "id": "ses_1",
                "parentID": "ses_0",
                "projectID": "prj_1",
                "agent": "build",
                "model": {"id": "claude", "providerID": "anthropic"},
                "cost": 0.25,
                "tokens": {"input": 10, "output": 5, "reasoning": 2, "cache": {"read": 1, "write": 3}},
                "outcome": "succeeded",
                "time": {"created": 1.0, "updated": 2.0},
                "title": "Fix the build",
                "location": {"directory": "/srv/repo"}
              }],
              "cursor": {"next": "cursor-2", "previous": null}
            }"#,
        )
        .expect("decode sessions page");

        assert_eq!(page.data.len(), 1);
        assert_eq!(page.data[0].id.as_str(), "ses_1");
        assert_eq!(page.data[0].location.directory.as_str(), "/srv/repo");
        assert_eq!(page.cursor.next.as_deref(), Some("cursor-2"));
    }

    #[test]
    fn absent_token_counts_are_decode_errors_not_zeros() {
        assert!(serde_json::from_str::<TokenUsage>("{}").is_err());
        assert!(
            serde_json::from_str::<TokenUsage>(r#"{"input": 1, "output": 2, "reasoning": 3}"#)
                .is_err()
        );
        assert!(serde_json::from_str::<TokenUsage>(
            r#"{"input": 1, "output": 2, "reasoning": 3, "cache": {"read": 4}}"#
        )
        .is_err());
        let usage: TokenUsage = serde_json::from_str(
            r#"{"input": 1, "output": 2, "reasoning": 3, "cache": {"read": 4, "write": 5}}"#,
        )
        .expect("explicit counts decode");
        assert_eq!(usage.cache.write, 5.0);
    }

    #[test]
    fn unknown_outcomes_do_not_fail_decoding() {
        let outcome: SessionOutcome =
            serde_json::from_str("\"paused\"").expect("decode future outcome");

        assert_eq!(outcome, SessionOutcome::Unknown);
    }
}
