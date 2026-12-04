//! Session compaction wire types (`session.compact`, `session.compaction.*`).

use identity::MessageId;
use identity::SessionId;
use serde::Deserialize;
use serde::Serialize;

use crate::interaction::Delivery;
use crate::interaction::InboxTime;

/// Durable inbox item returned by `POST /api/session/{id}/compact`.
///
/// This acknowledges admission of a compaction request. It does not report
/// that compaction ran, succeeded or reduced the context.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct InboxCompaction {
    /// Inbox item identity; later events name it as `inputID`.
    pub id: MessageId,
    /// Owning session.
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    /// Admission timestamp.
    pub time: InboxTime,
    /// Delivery mode. The server steers compaction by default.
    pub delivery: Delivery,
}

/// Lifecycle of one compaction message.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CompactionStatus {
    /// The summary is being produced.
    Running,
    /// The context was replaced by the summary.
    Completed,
    /// Compaction failed; the context was not replaced.
    Failed,
    /// A status this build does not interpret.
    #[default]
    #[serde(other)]
    Unknown,
}

/// What requested a compaction.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CompactionReason {
    /// The server compacted on its own.
    Auto,
    /// A client asked.
    Manual,
    /// A reason this build does not interpret.
    #[default]
    #[serde(other)]
    Unknown,
}

#[cfg(test)]
mod tests {
    use super::CompactionStatus;
    use super::InboxCompaction;
    use crate::interaction::Delivery;

    #[test]
    fn the_admission_item_decodes_with_its_delivery() {
        let item: InboxCompaction = serde_json::from_str(
            r#"{"id":"msg_c","sessionID":"ses_1","time":{"created":1},
                "type":"compaction","payload":{},"delivery":"steer"}"#,
        )
        .expect("compaction inbox item");
        assert_eq!(item.delivery, Delivery::Steer);
    }

    #[test]
    fn an_acknowledgement_without_identity_is_rejected() {
        let raw = r#"{"sessionID":"ses_1","time":{"created":1},"delivery":"steer"}"#;
        assert!(serde_json::from_str::<InboxCompaction>(raw).is_err());
    }

    #[test]
    fn a_future_status_is_not_mistaken_for_completion() {
        let status: CompactionStatus = serde_json::from_str("\"cancelled\"").expect("status");
        assert_eq!(status, CompactionStatus::Unknown);
    }
}
