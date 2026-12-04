//! Typed snapshot of the sessions running in one server process.
//!
//! Absence from this snapshot means idle at that instant. It is not proof of a
//! later event and not evidence that a permission or job was removed.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde::Serialize;

/// The running state reported for one session.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum SessionActiveKind {
    /// The server reports this session as running.
    #[serde(rename = "running")]
    Running,
    /// A future state; never treated as running.
    #[serde(other)]
    Unknown,
}

/// One entry of the active-session map.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SessionActive {
    /// State as of this snapshot.
    #[serde(rename = "type")]
    pub kind: SessionActiveKind,
}

/// `GET /api/session/active` response body.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct ActiveSessions {
    /// Upstream session IDs that were running at the snapshot instant.
    #[serde(default)]
    pub data: BTreeMap<String, SessionActive>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unknown_state_is_not_running() {
        let active: SessionActive = serde_json::from_str(r#"{"type":"future"}"#).expect("decode");
        assert_eq!(active.kind, SessionActiveKind::Unknown);
    }

    #[test]
    fn an_active_snapshot_keeps_only_declared_keys() {
        let raw = br#"{"data":{"ses_one":{"type":"running"},"ses_two":{"type":"future"}}}"#;
        let snapshot: ActiveSessions = serde_json::from_slice(raw).expect("decode");
        assert_eq!(snapshot.data.len(), 2);
        assert_eq!(snapshot.data["ses_one"].kind, SessionActiveKind::Running);
        assert_eq!(snapshot.data["ses_two"].kind, SessionActiveKind::Unknown);
    }
}
