//! Secret-free settings export.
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
/// Preference keys are allowlisted by the caller as ordinary user settings;
/// values still pass through JSON redaction, so a legacy preference that once
/// held a token cannot leak into the file.
#[must_use]
pub fn export_settings(
    exported_at_ms: u64,
    preferences: &BTreeMap<String, String>,
    servers: &[ServerSummary],
) -> Value {
    let mut clean_preferences = serde_json::Map::new();
    for (key, value) in preferences {
        let cleaned = redact_json(&Value::String(value.clone()));
        clean_preferences.insert(key.clone(), cleaned);
    }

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
