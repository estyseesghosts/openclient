//! Best-effort secret-redacted settings export.
//!
//! Credentials live in the OS secure store and are deliberately absent from
//! redb. This export carries only preferences and server *aliases*: URLs are
//! stripped of userinfo, and raw identities are pseudonymized with unsalted
//! fingerprints. Pseudonymized is not anonymized: a low-entropy or guessable
//! identity can be recovered by hashing candidates, so a backup can still
//! correlate servers whose identities an adversary knows or can guess.

use std::collections::BTreeMap;

use serde_json::json;
use serde_json::Value;

use crate::redaction::fingerprint;
use crate::redaction::redact_json;
use crate::redaction::redact_text;

/// Schema written by this exporter.
pub const EXPORT_SCHEMA_VERSION: u32 = 1;

/// Non-secret server metadata included in an export.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServerSummary {
    /// Locally generated server identity.
    pub id: String,
    /// User-visible alias, never an identity.
    pub alias: String,
    /// Endpoint URL with any userinfo removed.
    pub endpoint: String,
}

/// Builds a portable settings document.
///
/// Preference keys are allowlisted by the caller as ordinary user settings,
/// but allowlisting is not trusted here: the whole preferences object goes
/// through JSON redaction, so deny-listed keys (a legacy `password`
/// preference, say) are dropped rather than exported with their values, and
/// retained keys and values are both redacted as text. A legacy preference
/// that once held a token is best-effort only: deny-listed names are
/// dropped and recognized secret shapes are scrubbed, but a shapeless
/// secret under an innocent name can still pass through (see redact_text
/// in the redaction module).
#[must_use]
pub fn export_settings(
    exported_at_ms: u64,
    preferences: &BTreeMap<String, String>,
    servers: &[ServerSummary],
) -> Value {
    let raw_preferences = Value::Object(
        preferences
            .iter()
            .map(|(key, value)| (redact_text(key), Value::String(value.clone())))
            .collect::<serde_json::Map<String, Value>>(),
    );
    let clean_preferences = match redact_json(&raw_preferences) {
        Value::Object(map) => map,
        _ => serde_json::Map::new(),
    };

    let exported_servers: Vec<Value> = servers
        .iter()
        .map(|server| {
            json!({
                "id": fingerprint(&server.id),
                "alias": redact_text(&server.alias),
                "endpoint": redact_text(&server.endpoint),
            })
        })
        .collect();

    json!({
        "schema_version": EXPORT_SCHEMA_VERSION,
        "exported_at_ms": exported_at_ms,
        "preferences": Value::Object(clean_preferences),
        "servers": exported_servers,
    })
}

#[cfg(test)]
mod tests {
    use super::export_settings;
    use super::ServerSummary;
    use std::collections::BTreeMap;

    #[test]
    fn export_contains_no_credentials_or_raw_identities() {
        let mut preferences = BTreeMap::new();
        preferences.insert("theme".to_owned(), "aqua-light".to_owned());
        preferences.insert(
            "legacy_token".to_owned(),
            "sk-12345678901234567890".to_owned(),
        );
        let servers = vec![ServerSummary {
            id: "srv_very_private".to_owned(),
            alias: "Home".to_owned(),
            endpoint: "https://opencode:hunter2@example.test:4096".to_owned(),
        }];
        let encoded = export_settings(1, &preferences, &servers).to_string();
        assert!(!encoded.contains("hunter2"));
        assert!(!encoded.contains("sk-12345678901234567890"));
        assert!(!encoded.contains("srv_very_private"));
        assert!(encoded.contains("aqua-light"));
        assert!(encoded.contains("example.test:4096"));
    }

    #[test]
    fn denied_name_preference_keys_are_dropped_with_their_values() {
        let mut preferences = BTreeMap::new();
        preferences.insert("password".to_owned(), "hunter2".to_owned());
        preferences.insert("api_key".to_owned(), "hunter2".to_owned());
        preferences.insert("theme".to_owned(), "aqua-light".to_owned());
        let encoded = export_settings(1, &preferences, &[]).to_string();
        assert!(!encoded.contains("hunter2"), "{encoded}");
        assert!(!encoded.contains("password"), "{encoded}");
        assert!(!encoded.contains("api_key"), "{encoded}");
        assert!(encoded.contains("aqua-light"), "{encoded}");
    }

    #[test]
    fn export_is_deterministic_for_the_same_inputs() {
        let mut preferences = BTreeMap::new();
        preferences.insert("theme".to_owned(), "geist-black".to_owned());
        let servers = vec![ServerSummary {
            id: "srv_a".to_owned(),
            alias: "A".to_owned(),
            endpoint: "http://127.0.0.1:4096".to_owned(),
        }];
        assert_eq!(
            export_settings(99, &preferences, &servers),
            export_settings(99, &preferences, &servers)
        );
    }
}
