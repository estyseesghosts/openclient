//! Bounded diagnostic reports with best-effort redaction.
//!
//! A report contains an allowlisted event code, fingerprinted identifiers and
//! a redacted summary. It carries no prompt bodies by design and scrubs
//! recognized credential shapes, but redaction is best-effort: a shapeless
//! prose secret can survive (see redact_text in the redaction module),
//! so a report is not proof that no secret remains. Use
//! [`DiagnosticReport::to_json`] to write one to disk or
//! include it in a support bundle.

use std::collections::BTreeMap;

use serde_json::json;
use serde_json::Value;

use crate::redaction::fingerprint;
use crate::redaction::redact_text;

/// One diagnostic event.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DiagnosticReport {
    code: &'static str,
    occurred_at_ms: u64,
    message: String,
    identifiers: BTreeMap<String, String>,
}

impl DiagnosticReport {
    /// Builds a report from an allowlisted code and untrusted message.
    #[must_use]
    pub fn new(code: &'static str, occurred_at_ms: u64, message: &str) -> Self {
        Self {
            code,
            occurred_at_ms,
            message: redact_text(message),
            identifiers: BTreeMap::new(),
        }
    }

    /// Adds a fingerprinted identifier under an allowlisted key.
    ///
    /// The raw value is hashed and never retained. The fingerprint is only a
    /// pseudonym, though: it is an unsalted hash, so a guessable low-entropy
    /// value can be recovered by hashing candidates. Treat fingerprints as
    /// linkable correlations, not anonymized identifiers.
    pub fn add_identifier(&mut self, key: &'static str, value: &str) {
        self.identifiers.insert(key.to_owned(), fingerprint(value));
    }

    /// Event code.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        self.code
    }

    /// Redacted summary.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Serializes only the allowlisted fields.
    #[must_use]
    pub fn to_json(&self) -> Value {
        let mut identifiers = serde_json::Map::new();
        for (key, value) in &self.identifiers {
            identifiers.insert(key.clone(), Value::String(value.clone()));
        }
        json!({
            "schema_version": 1,
            "code": self.code,
            "occurred_at_ms": self.occurred_at_ms,
            "message": self.message,
            "identifiers": Value::Object(identifiers),
        })
    }
}

/// Builds a report for a caught panic payload without retaining the payload.
#[must_use]
pub fn panic_report(occurred_at_ms: u64, payload: &str) -> DiagnosticReport {
    DiagnosticReport::new("panic", occurred_at_ms, payload)
}

#[cfg(test)]
mod tests {
    use super::panic_report;
    use super::DiagnosticReport;

    #[test]
    fn a_report_never_contains_the_raw_message() {
        let report = panic_report(
            42,
            "panic at src/app.rs: authentication password=hunter2 Bearer abcdefghijklmnopqrstuv",
        );
        let encoded = report.to_json().to_string();
        assert!(!encoded.contains("hunter2"));
        assert!(!encoded.contains("abcdefghijklmnopqrstuv"));
        assert_eq!(report.code(), "panic");
    }

    #[test]
    fn a_panic_report_redacts_a_standalone_jwt() {
        let jwt = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIiwibmFtZSI6IkpvaG4gRG9lIiwiaWF0IjoxNTE2MjM5MDIyfQ.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c";
        let report = panic_report(7, &format!("panic: leaked {jwt} at src/app.rs"));
        let encoded = report.to_json().to_string();
        assert!(!encoded.contains(jwt));
        assert!(!encoded.contains("SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c"));
    }

    #[test]
    fn identifiers_are_fingerprinted() {
        let mut report = DiagnosticReport::new("storage_commit_failed", 1, "disk full");
        report.add_identifier("server", "srv_top_secret");
        let encoded = report.to_json().to_string();
        assert!(!encoded.contains("srv_top_secret"));
        assert!(encoded.contains("fp:"));
    }

    #[test]
    fn report_fields_are_allowlisted() {
        let report = DiagnosticReport::new("offline", 7, "server unavailable");
        let value = report.to_json();
        let object = value.as_object().expect("report is an object");
        assert_eq!(object.len(), 5);
        assert!(object.contains_key("schema_version"));
        assert!(!object.contains_key("extra"));
    }
}
