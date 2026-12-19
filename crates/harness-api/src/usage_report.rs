//! Provider-neutral usage limit reports.
//!
//! Harnesses report usage in their own units and with their own names. This
//! module keeps the meaning common to all of them and preserves every field it
//! does not name. An absent figure stays `None`: it is unknown, never zero.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

/// A usage limits report for one location.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct UsageReport {
    /// Location the report describes, in the harness's own spelling.
    ///
    /// `None` when the harness has no location-scoped limits, as Codex does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    /// Accounts or workspaces the harness groups its meters under.
    #[serde(default)]
    pub accounts: Vec<UsageAccount>,
    /// Report fields the neutral model does not name, preserved as reported.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// One account or workspace of a usage report.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct UsageAccount {
    /// Identifier the harness reports for this account.
    ///
    /// `None` when the harness names no account, as Codex does; that is not
    /// an empty identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Display name, when reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Usage page or endpoint URL, when reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_url: Option<String>,
    /// Allowance windows and budgets of this account.
    #[serde(default)]
    pub meters: Vec<UsageMeter>,
    /// Account fields the neutral model does not name, preserved as reported.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// One usage window or budget of an account.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct UsageMeter {
    /// What the meter measures: a window name such as `rolling`, `weekly`,
    /// `monthly` or `budget`, or whatever the harness calls it.
    pub kind: String,
    /// Label for one meter within its kind, when the harness names one (a
    /// budget identifier, for example).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Window length in minutes, when the harness states it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_minutes: Option<u64>,
    /// Share of the allowance used, from 0 to 100.
    ///
    /// `None` means the harness reported no percentage, as a budget in
    /// amounts does; it is not zero.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used_percent: Option<f64>,
    /// Whether the harness refuses requests until the window resets.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limited: Option<bool>,
    /// Reset instant in seconds since the Unix epoch, when reported.
    ///
    /// Harnesses that report milliseconds are divided by 1000; fractional
    /// seconds survive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<f64>,
    /// Meter fields the neutral model does not name, preserved as reported.
    #[serde(default, flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[cfg(test)]
mod tests {
    use super::UsageReport;
    use serde_json::json;

    #[test]
    fn unknown_fields_round_trip_and_an_absent_percent_stays_absent() {
        let raw = json!({
            "location": "/work",
            "accounts": [{
                "id": "acct_1",
                "accountFuture": 7,
                "meters": [{
                    "kind": "rolling",
                    "futureMeter": {"nested": true}
                }]
            }],
            "reportFuture": "kept"
        });
        let report: UsageReport =
            serde_json::from_value(raw).expect("a newer harness field must not break the report");
        let meter = &report.accounts[0].meters[0];
        assert_eq!(meter.used_percent, None, "absent is not zero");
        assert_eq!(meter.limited, None);
        assert_eq!(meter.extra["futureMeter"], json!({"nested": true}));
        assert_eq!(report.accounts[0].extra["accountFuture"], json!(7));
        assert_eq!(report.extra["reportFuture"], json!("kept"));

        let encoded = serde_json::to_value(&report).expect("encode");
        assert_eq!(
            encoded["accounts"][0]["meters"][0]["futureMeter"],
            json!({"nested": true})
        );
        assert!(
            encoded["accounts"][0]["meters"][0]
                .get("used_percent")
                .is_none(),
            "an absent figure must not serialize as null or zero"
        );
    }
}
