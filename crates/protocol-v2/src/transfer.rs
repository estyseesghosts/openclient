//! Session transfer, log and statistics wire types.
//!
//! These mirror the pinned snapshot's `SessionTransfer.Data`,
//! `SessionLogItem` and `SessionStats.Info` schemas. Transfer documents are
//! deliberately lossless: the session summary and every message row stay raw
//! so an export can be imported again without dropping a field this build
//! does not name. Typed decoding is opt-in through accessors.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use crate::event::DurableEventInfo;
use crate::location::LocationPublicRef;
use crate::session::ModelRef;
use crate::session::SessionInfo;
use crate::session::TokenUsage;

/// `SessionTransfer.Data`: one projected session transcript.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SessionTransferData {
    /// Session summary, preserved exactly as the server sent it.
    pub info: Value,
    /// Message rows, preserved exactly as the server sent them.
    pub messages: Vec<Value>,
    /// Envelope fields this build does not name, kept verbatim.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

impl SessionTransferData {
    /// Decodes the preserved summary as the pinned session shape.
    ///
    /// # Errors
    ///
    /// Returns the serde error when `info` does not match `Session.Info`.
    pub fn session_info(&self) -> Result<SessionInfo, serde_json::Error> {
        serde_json::from_value(self.info.clone())
    }
}

/// Body of `experimental.session.import`.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SessionImportRequest {
    /// Session summary, sent back exactly as exported.
    pub info: Value,
    /// Message rows, sent back exactly as exported.
    pub messages: Vec<Value>,
    /// Target location. `None` omits the field instead of sending null, so an
    /// absent location stays distinct from an explicit one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<LocationPublicRef>,
}

/// One durable session log item, as carried by an SSE `data:` field.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SessionLogItem {
    /// Event identity, when the item carries one.
    #[serde(default)]
    pub id: Option<String>,
    /// Event kind, for example `session.created` or `log.synced`.
    #[serde(rename = "type")]
    pub kind: String,
    /// Durable metadata on a session event.
    #[serde(default)]
    pub durable: Option<DurableEventInfo>,
    /// Aggregate identity on the `log.synced` marker.
    #[serde(rename = "aggregateID", default)]
    pub aggregate_id: Option<String>,
    /// Aggregate sequence on the `log.synced` marker.
    #[serde(default)]
    pub seq: Option<u64>,
    /// Event body, kept raw.
    #[serde(default)]
    pub data: Value,
    /// Fields this build does not name, kept verbatim.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

impl SessionLogItem {
    /// The aggregate sequence this item advances to, from either shape.
    #[must_use]
    pub fn sequence(&self) -> Option<u64> {
        self.durable
            .as_ref()
            .map(|durable| durable.seq)
            .or(self.seq)
    }

    /// The aggregate identity this item belongs to, from either shape.
    #[must_use]
    pub fn aggregate(&self) -> Option<&str> {
        self.durable
            .as_ref()
            .map(|durable| durable.aggregate_id.as_str())
            .or(self.aggregate_id.as_deref())
    }
}

/// How much tool usage `experimental.session.stats` reports.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionStatsToolMode {
    /// No tool figures.
    None,
    /// Aggregate totals only.
    Summary,
    /// Totals and per-tool rows.
    Detail,
}

impl SessionStatsToolMode {
    /// The query spelling the pinned route accepts.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Summary => "summary",
            Self::Detail => "detail",
        }
    }
}

/// Tool figures in a statistics answer.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "mode", rename_all = "lowercase")]
pub enum SessionStatsTools {
    /// No tool figures.
    None,
    /// Aggregate totals.
    Summary {
        /// Call counts.
        totals: SessionToolTotals,
    },
    /// Totals and per-tool rows.
    Detail {
        /// Call counts.
        totals: SessionToolTotals,
        /// One row per tool.
        usage: Vec<SessionToolUsage>,
    },
    /// A mode this build does not interpret.
    #[serde(other)]
    Unknown,
}

/// Call counts for all tools.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SessionToolTotals {
    /// Calls seen.
    pub calls: u64,
    /// Calls that succeeded.
    pub succeeded: u64,
    /// Calls that failed.
    pub failed: u64,
    /// Calls with no terminal state.
    pub unfinished: u64,
}

/// Call counts for one tool.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SessionToolUsage {
    /// Tool name.
    pub name: String,
    /// Calls seen.
    pub calls: u64,
    /// Calls that succeeded.
    pub succeeded: u64,
    /// Calls that failed.
    pub failed: u64,
    /// Calls with no terminal state.
    pub unfinished: u64,
    /// Median duration in milliseconds, when reported.
    #[serde(rename = "durationP50", default)]
    pub duration_p50: Option<f64>,
}

/// One day's step count.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SessionStatsActivity {
    /// Calendar date in the requested time zone.
    pub date: String,
    /// Steps recorded that day.
    pub steps: u64,
}

/// Usage attributed to one model.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SessionStatsModelUsage {
    /// Model reference.
    pub model: ModelRef,
    /// Steps run on it.
    pub steps: u64,
    /// Tokens it consumed.
    pub tokens: TokenUsage,
    /// Cost in US dollars.
    pub cost: f64,
}

/// The half-open time range a statistics answer covers.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
pub struct SessionStatsRange {
    /// Start, Unix milliseconds, inclusive.
    pub from: f64,
    /// End, Unix milliseconds, exclusive.
    pub to: f64,
}

/// `SessionStats.Info`: aggregate session activity for one range.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SessionStatsInfo {
    /// Covered range.
    pub range: SessionStatsRange,
    /// Sessions counted.
    pub sessions: u64,
    /// Subagent sessions counted.
    pub subagents: u64,
    /// Prompts counted.
    pub prompts: u64,
    /// Steps counted.
    pub steps: u64,
    /// Token totals.
    pub tokens: TokenUsage,
    /// Cost in US dollars.
    pub cost: f64,
    /// Tool figures.
    pub tools: SessionStatsTools,
    /// Days with activity.
    #[serde(rename = "activeDays")]
    pub active_days: u64,
    /// Consecutive active days.
    pub streak: u64,
    /// Per-day activity.
    pub activity: Vec<SessionStatsActivity>,
    /// Per-model usage.
    pub models: Vec<SessionStatsModelUsage>,
    /// Fields this build does not name, kept verbatim.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_transfer_summary_decodes_without_losing_the_document() {
        let raw = json!({
            "info": {"id": "ses_1", "projectID": "prj_1", "futureInfoField": 1},
            "messages": [{"type": "user", "futureMessageField": true}],
            "futureTransferField": "kept"
        });
        let transfer: SessionTransferData = serde_json::from_value(raw).expect("transfer");
        assert_eq!(transfer.messages.len(), 1);
        assert_eq!(transfer.extra["futureTransferField"], json!("kept"));
        let encoded = serde_json::to_value(&transfer).expect("encode");
        assert_eq!(
            encoded["info"]["futureInfoField"],
            json!(1),
            "the raw summary survives a round trip"
        );
        assert_eq!(encoded["messages"][0]["futureMessageField"], json!(true));
        assert_eq!(encoded["futureTransferField"], json!("kept"));
    }

    #[test]
    fn an_import_without_a_location_omits_the_field() {
        let request = SessionImportRequest {
            info: json!({"id": "ses_1"}),
            messages: Vec::new(),
            location: None,
        };
        let encoded = serde_json::to_value(&request).expect("encode");
        assert!(encoded.get("location").is_none(), "absent, not null");
        let with_location = SessionImportRequest {
            location: Some(LocationPublicRef {
                directory: identity::LocationKey::try_new("/srv/repo").expect("location"),
            }),
            ..request
        };
        let encoded = serde_json::to_value(&with_location).expect("encode");
        assert_eq!(encoded["location"]["directory"], json!("/srv/repo"));
    }

    #[test]
    fn a_log_item_reads_its_sequence_from_either_shape() {
        let durable: SessionLogItem = serde_json::from_value(json!({
            "id": "evt_1",
            "type": "session.created",
            "durable": {"aggregateID": "ses_1", "seq": 4, "version": 1},
            "data": {"sessionID": "ses_1"},
            "futureLogField": {"kept": true}
        }))
        .expect("durable item");
        assert_eq!(durable.sequence(), Some(4));
        assert_eq!(durable.aggregate(), Some("ses_1"));
        assert_eq!(durable.extra["futureLogField"], json!({"kept": true}));

        let synced: SessionLogItem = serde_json::from_value(json!({
            "type": "log.synced",
            "aggregateID": "ses_1",
            "seq": 9
        }))
        .expect("synced marker");
        assert_eq!(synced.sequence(), Some(9));
        assert_eq!(synced.aggregate(), Some("ses_1"));
        assert_eq!(synced.data, Value::Null, "an absent body stays null");
    }

    #[test]
    fn stats_keep_absent_numbers_absent_and_empty_lists_empty() {
        let minimal: SessionStatsInfo = serde_json::from_value(json!({
            "range": {"from": 1.0, "to": 2.0},
            "sessions": 1, "subagents": 0, "prompts": 2, "steps": 3,
            "tokens": {"input": 1, "output": 2, "reasoning": 0, "cache": {"read": 0, "write": 0}},
            "cost": 0.0,
            "tools": {"mode": "none"},
            "activeDays": 1, "streak": 1,
            "activity": [], "models": []
        }))
        .expect("minimal stats");
        assert!(minimal.activity.is_empty());
        assert!(minimal.models.is_empty());
        assert_eq!(minimal.tools, SessionStatsTools::None);
        assert!(minimal.extra.is_empty());

        let detailed: SessionStatsInfo = serde_json::from_value(json!({
            "range": {"from": 1.0, "to": 2.0},
            "sessions": 1, "subagents": 0, "prompts": 2, "steps": 3,
            "tokens": {"input": 1, "output": 2, "reasoning": 0, "cache": {"read": 0, "write": 0}},
            "cost": 0.0,
            "tools": {"mode": "detail",
                "totals": {"calls": 2, "succeeded": 1, "failed": 0, "unfinished": 1},
                "usage": [{"name": "bash", "calls": 2, "succeeded": 1, "failed": 0, "unfinished": 1}]},
            "activeDays": 1, "streak": 1,
            "activity": [{"date": "2026-12-19", "steps": 3}],
            "models": [{"model": {"id": "m", "providerID": "p"}, "steps": 3,
                "tokens": {"input": 1, "output": 2, "reasoning": 0, "cache": {"read": 0, "write": 0}},
                "cost": 0.5}],
            "futureStatsField": true
        }))
        .expect("detailed stats");
        let SessionStatsTools::Detail { usage, .. } = detailed.tools else {
            panic!("detail mode");
        };
        assert_eq!(usage[0].duration_p50, None, "an absent median stays absent");
        assert_eq!(detailed.models[0].cost, 0.5);
        assert_eq!(detailed.extra["futureStatsField"], json!(true));
    }
}
