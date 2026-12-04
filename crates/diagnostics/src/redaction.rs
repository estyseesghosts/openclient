//! Redaction primitives for diagnostics and exported settings.
//!
//! Server output, rendered text and panic payloads are untrusted. Nothing in
//! this module tries to guess whether a value is sensitive: known secret
//! shapes and deny-listed field names are removed unconditionally, and every
//! retained string is bounded before it reaches a report or a file.

use std::fmt::Write;

use serde_json::Map;
use serde_json::Value;
use sha2::Digest;
use sha2::Sha256;

/// Replacement marker retained in exported text.
pub const REDACTED: &str = "[redacted]";

/// Maximum characters kept from one untrusted string.
const MAX_TEXT_CHARS: usize = 512;

/// Deny-listed field names. Matching ignores case, `-` and `_`.
const DENIED_KEYS: [&str; 18] = [
    "password",
    "credential",
    "credentials",
    "secret",
    "token",
    "accesstoken",
    "refreshtoken",
    "apikey",
    "authorization",
    "authheader",
    "pairingcode",
    "privatekey",
    "sessiontoken",
    "cookie",
    "prompt",
    "promptbody",
    "tooloutput",
    "shelloutput",
];

fn normalize_key(key: &str) -> String {
    key.chars()
        .filter(|character| *character != '_' && *character != '-')
        .flat_map(char::to_lowercase)
        .collect()
}

fn is_denied(key: &str) -> bool {
    let normalized = normalize_key(key);
    DENIED_KEYS.iter().any(|denied| {
        normalized == *denied || normalized.ends_with(denied) || normalized.starts_with(denied)
    })
}

/// Removes terminal escapes and bounds an untrusted string.
fn strip_controls(input: &str) -> String {
    let mut output = String::with_capacity(input.len().min(MAX_TEXT_CHARS));
    let mut chars = input.chars().peekable();
    let mut kept = 0;
    while let Some(character) = chars.next() {
        if kept >= MAX_TEXT_CHARS {
            break;
        }
        if character == '\u{1b}' {
            match chars.next() {
                Some('[') => {
                    for byte in chars.by_ref() {
                        if ('\u{40}'..='\u{7e}').contains(&byte) {
                            break;
                        }
                    }
                }
                Some(']') => {
                    while let Some(byte) = chars.next() {
                        if byte == '\u{7}' {
                            break;
                        }
                        if byte == '\u{1b}' && chars.peek() == Some(&'\\') {
                            chars.next();
                            break;
                        }
                    }
                }
                Some(_) => {}
                None => break,
            }
            continue;
        }
        if character == '\n' || character == '\t' || !character.is_control() {
            output.push(character);
            kept += 1;
        }
    }
    if kept >= MAX_TEXT_CHARS {
        output.push('\u{2026}');
    }
    output
}

/// Removes URL userinfo from a string.
fn remove_userinfo(input: &str) -> String {
    let mut output = input.to_owned();
    let mut search_from = 0;
    while let Some(scheme) = output[search_from..].find("://") {
        let scheme_end = search_from + scheme + 3;
        let authority_start = scheme_end;
        let authority_end = output[scheme_end..]
            .find(['/', '?', '#'])
            .map_or(output.len(), |offset| scheme_end + offset);
        let authority = &output[authority_start..authority_end];
        if let Some(at) = authority.rfind('@') {
            output.replace_range(authority_start..authority_start + at + 1, REDACTED);
            search_from = authority_start + REDACTED.len();
        } else {
            search_from = authority_end;
        }
    }
    output
}

/// Redacts one untrusted string.
///
/// Applied to panic payloads, error text and any string copied into an
/// exported document. The result is safe to log and bounded in size.
#[must_use]
pub fn redact_text(input: &str) -> String {
    let cleaned = remove_userinfo(&strip_controls(input));
    let words: Vec<&str> = cleaned.split_whitespace().collect();
    let mut output = String::with_capacity(cleaned.len());
    let mut index = 0;
    let mut hide_next = false;
    while index < words.len() {
        let word = words[index];
        let lowered = word.to_ascii_lowercase();
        let mut replaced = false;

        if hide_next {
            output.push_str(REDACTED);
            hide_next = matches!(lowered.as_str(), "basic" | "bearer");
            replaced = true;
        } else if lowered.starts_with("authorization:")
            || lowered.starts_with("password:")
            || lowered.starts_with("token:")
            || lowered.starts_with("secret:")
        {
            let colon = word.find(':').map_or(word.len(), |at| at + 1);
            output.push_str(&word[..colon]);
            output.push_str(REDACTED);
            hide_next = true;
            replaced = true;
        } else if matches!(lowered.as_str(), "bearer" | "basic") {
            output.push_str(REDACTED);
            hide_next = true;
            replaced = true;
        } else if let Some((key, _)) = word.split_once('=') {
            if is_denied(key) {
                output.push_str(key);
                output.push('=');
                output.push_str(REDACTED);
                replaced = true;
            }
        }

        if !replaced {
            if looks_like_token(word) {
                output.push_str(REDACTED);
            } else {
                output.push_str(word);
            }
        }
        index += 1;
        if index < words.len() {
            output.push(' ');
        }
    }
    output
}

fn looks_like_token(word: &str) -> bool {
    let core = word.trim_matches(|character: char| {
        matches!(character, ',' | ';' | ')' | '(' | '"' | '\'' | '.' | ':')
    });
    if core.len() < 20
        || !core.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_' || byte == b'.'
        })
    {
        return false;
    }
    core.starts_with("ghp_")
        || core.starts_with("sk-")
        || core.starts_with("xox")
        || core.starts_with("AKIA")
        || core.contains("..") && core.split('.').count() == 3
}

/// Fingerprints an identifier for correlation without persisting the raw ID.
#[must_use]
pub fn fingerprint(value: &str) -> String {
    let digest = Sha256::digest(value.as_bytes());
    let mut encoded = String::with_capacity(4 + 16);
    encoded.push_str("fp:");
    for byte in digest.iter().take(8) {
        let _ = write!(&mut encoded, "{byte:02x}");
    }
    encoded
}

/// Recursively redacts an untrusted JSON value for export or diagnostics.
#[must_use]
pub fn redact_json(value: &Value) -> Value {
    match value {
        Value::Object(object) => {
            let mut clean = Map::new();
            for (key, child) in object {
                if is_denied(key) {
                    continue;
                }
                clean.insert(key.clone(), redact_json(child));
            }
            Value::Object(clean)
        }
        Value::Array(items) => Value::Array(items.iter().map(redact_json).collect()),
        Value::String(text) => Value::String(redact_text(text)),
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::fingerprint;
    use super::redact_json;
    use super::redact_text;
    use serde_json::json;

    #[test]
    fn basic_and_bearer_credentials_are_removed() {
        let text = "Authorization: Basic abcdefghijklmnopqrstuvwxyz Bearer sk-12345678901234567890";
        let redacted = redact_text(text);
        assert!(!redacted.contains("abcdefghijklmnopqrstuvwxyz"));
        assert!(!redacted.contains("sk-12345678901234567890"));
        assert!(redacted.contains("[redacted]"));
    }

    #[test]
    fn url_userinfo_is_removed_but_the_host_survives() {
        let redacted = redact_text("connect https://opencode:swordfish@example.test:4096/api now");
        assert!(!redacted.contains("swordfish"));
        assert!(!redacted.contains("opencode:"));
        assert!(redacted.contains("example.test:4096"));
    }

    #[test]
    fn deny_listed_fields_are_dropped_recursively() {
        let value = json!({
            "theme": "aqua-light",
            "nested": {"api_key": "abc", "server": {"password": "hunter2", "alias": "home"}},
            "items": [{"token": "xyz", "label": "ok"}]
        });
        let clean = redact_json(&value);
        assert_eq!(clean["theme"], "aqua-light");
        assert_eq!(clean["nested"]["server"]["alias"], "home");
        assert!(clean["nested"].get("api_key").is_none());
        assert!(clean["nested"]["server"].get("password").is_none());
        assert!(clean["items"][0].get("token").is_none());
    }

    #[test]
    fn terminal_escapes_and_huge_text_are_bounded() {
        let text = format!("\u{1b}]0;title\u{7}{}", "x".repeat(2_000));
        let redacted = redact_text(&text);
        assert!(!redacted.contains("title"));
        assert!(redacted.chars().count() <= 513);
    }

    #[test]
    fn fingerprints_are_stable_and_do_not_contain_the_input() {
        let first = fingerprint("ses_super_secret");
        let second = fingerprint("ses_super_secret");
        assert_eq!(first, second);
        assert!(!first.contains("super_secret"));
        assert_ne!(first, fingerprint("ses_other"));
    }
}
