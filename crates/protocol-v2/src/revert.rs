//! Staged session revert wire types (`session.revert.*`).

use identity::MessageId;
use serde::Deserialize;
use serde::Serialize;

use crate::diff::FileDiff;

/// The server's staged revert boundary (`Session.Revert`).
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct RevertState {
    /// Boundary message.
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
    /// Server snapshot taken before the first stage, when it could take one.
    /// Without it the server cannot restore files on clear.
    #[serde(default)]
    pub snapshot: Option<String>,
    /// Files the stage changed, relative to the pre-stage snapshot.
    #[serde(default)]
    pub files: Vec<FileDiff>,
}

#[cfg(test)]
mod tests {
    use super::RevertState;

    #[test]
    fn a_stage_without_a_snapshot_stays_distinguishable() {
        let state: RevertState =
            serde_json::from_str(r#"{"messageID":"msg_1"}"#).expect("minimal revert");
        assert!(state.snapshot.is_none());
        assert!(state.files.is_empty());
    }

    #[test]
    fn a_stage_without_a_boundary_is_rejected() {
        assert!(serde_json::from_str::<RevertState>(r#"{"snapshot":"abc"}"#).is_err());
    }
}
