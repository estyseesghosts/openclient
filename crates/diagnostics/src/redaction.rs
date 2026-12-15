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
        if normalized == *denied || normalized.ends_with(denied) {
            return true;
        }
        // Compounds such as secretKey or passwordHash carry the sensitive
        // word as a prefix. A same-prefix word whose remainder is not a known
        // suffix (tokenCount, tokenizer, secretary) is not a secret field.
        normalized
            .strip_prefix(denied)
            .is_some_and(|remainder| matches!(remainder, "hash" | "key" | "value"))
    })
}

/// Removes terminal escapes and bounds an untrusted string.
fn strip_controls(input: &str) -> String {
    let mut output = String::with_capacity(input.len().min(MAX_TEXT_CHARS));
    let mut chars = input.chars().peekable();
    let mut kept = 0;
    let mut truncated = false;
    while let Some(character) = chars.next() {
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
            if kept >= MAX_TEXT_CHARS {
                truncated = true;
                break;
            }
            output.push(character);
            kept += 1;
        }
    }
    if truncated {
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
/// This is a best-effort scrub, not a guarantee that the result is safe to
/// log. It removes terminal escapes and URL userinfo, bounds the length,
/// preserves the input's whitespace (including newlines and tabs, so
/// multiline panic text stays multiline), and replaces recognized secret
/// shapes: credential values after a deny-listed key followed by a colon
/// or equals sign (spaced or not), bare Bearer/Basic scheme credentials,
/// values of deny-listed key=value pairs, and token-looking words (known
/// prefixes and JWT-shaped strings). Shapeless prose secrets it cannot
/// recognize do pass through unchanged: in 'password is hunter2' nothing
/// marks 'hunter2' as the credential (the word 'is' is not an equals sign
/// or a colon), so it survives. Callers must not treat this output as
/// proof that no secret remains.
#[must_use]
pub fn redact_text(input: &str) -> String {
    let cleaned = remove_userinfo(&strip_controls(input));
    let mut output = String::with_capacity(cleaned.len());
    let mut hide_next = false;
    let mut rest = cleaned.as_str();
    while !rest.is_empty() {
        let trimmed = rest.trim_start();
        output.push_str(&rest[..rest.len() - trimmed.len()]);
        if trimmed.is_empty() {
            break;
        }
        let word_end = trimmed
            .find(|character: char| character.is_whitespace())
            .unwrap_or(trimmed.len());
        let word = &trimmed[..word_end];
        rest = &trimmed[word_end..];
        let lowered = word.to_ascii_lowercase();
        let mut replaced = false;

        // The whitespace-separated token after this word, used to spot the
        // spaced forms (`password = hunter2`, `api_key : hunter2`).
        let next_word = {
            let after = rest.trim_start();
            let end = after
                .find(|character: char| character.is_whitespace())
                .unwrap_or(after.len());
            &after[..end]
        };
        let next_is_separator = next_word == "=" || next_word == ":";

        if hide_next && (is_punctuation_only(word) || word == ":" || word == "=") {
            output.push_str(word);
            replaced = true;
        } else if hide_next && word.starts_with('=') {
            output.push('=');
            output.push_str(REDACTED);
            hide_next = false;
            replaced = true;
        } else if hide_next {
            output.push_str(REDACTED);
            hide_next = matches!(lowered.as_str(), "basic" | "bearer");
            replaced = true;
        } else if let Some((key, value)) = word.split_once(':') {
            // `key:value`, `key:` and `Bearer:`/`Basic:` forms. Only a
            // deny-listed key (or an auth scheme) hides its value; an
            // ordinary `host:port` word stays readable.
            let scheme = matches!(key.to_ascii_lowercase().as_str(), "bearer" | "basic");
            if scheme || is_denied(key) {
                output.push_str(&word[..word.len() - value.len()]);
                output.push_str(REDACTED);
                hide_next = value.is_empty();
                replaced = true;
            }
        } else if let Some((key, value)) = word.split_once('=') {
            if is_denied(key) {
                output.push_str(key);
                output.push('=');
                output.push_str(REDACTED);
                hide_next = value.is_empty();
                replaced = true;
            }
        } else if matches!(lowered.as_str(), "bearer" | "basic") {
            output.push_str(REDACTED);
            hide_next = true;
            replaced = true;
        } else if is_denied(word) && next_is_separator {
            // Spaced separator: keep the key and let the punctuation token
            // pass, then hide the value that follows it.
            output.push_str(word);
            hide_next = true;
            replaced = true;
        }

        if !replaced {
            if looks_like_token(word) {
                output.push_str(REDACTED);
            } else {
                output.push_str(word);
            }
        }
    }
    output
}

fn is_punctuation_only(word: &str) -> bool {
    !word.is_empty() && word.chars().all(|character| !character.is_alphanumeric())
}

fn looks_like_token(word: &str) -> bool {
    let core = word.trim_matches(|character: char| {
        matches!(character, ',' | ';' | ')' | '(' | '"' | '\'' | '.' | ':')
    });
    // JWTs get their own check first: a padded segment ends in '=', which
    // the plain charset gate below would reject outright.
    if is_jwt_like(core) {
        return true;
    }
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
        || is_jwt_like(core)
}

/// A real JWT is three base64url segments joined by single dots and its
/// first segment almost always starts with `eyJ` (the base64url of `{"`).
/// Requiring every segment to be at least 20 characters keeps ordinary
/// dotted words (host names, file names) from being redacted while catching
/// live tokens that arrive with no Bearer or token= context, but it misses
/// real JWTs whose payload or signature segment is short. For `eyJ`-led
/// tokens that prefix is already a strong signal, so the floor drops to 8
/// characters; the tradeoff is that a contrived dotted word starting with
/// `eyJ` may be redacted needlessly. Trailing '=' padding on a segment is
/// tolerated, as some encoders pad each segment.
fn is_jwt_like(core: &str) -> bool {
    let mut segments = core.split('.');
    let Some(first) = segments.next() else {
        return false;
    };
    let Some(second) = segments.next() else {
        return false;
    };
    let Some(third) = segments.next() else {
        return false;
    };
    if segments.next().is_some() {
        return false;
    }
    let minimum = if first.starts_with("eyJ") { 8 } else { 20 };
    [first, second, third].iter().all(|segment| {
        let unpadded = segment.trim_end_matches('=');
        segment.len() - unpadded.len() <= 2
            && unpadded.len() >= minimum
            && unpadded
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    })
}

/// Pseudonymizes an identifier for correlation without persisting the raw ID.
///
/// This is an unsalted hash truncated to 64 bits, so it is pseudonymized
/// rather than anonymized. A low-entropy or guessable identifier (a short
/// sequential server ID, say) can be recovered by hashing candidates, and
/// fingerprints of the same value correlate across exports. Treat them as
/// linkable pseudonyms, never as proof that the raw value is unknowable.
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
                clean.insert(redact_text(key), redact_json(child));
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
    fn standalone_jwt_with_single_dots_is_redacted() {
        let redacted = redact_text("leaked eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIiwibmFtZSI6IkpvaG4gRG9lIiwiaWF0IjoxNTE2MjM5MDIyfQ.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c in a panic");
        assert!(!redacted.contains("eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIiwibmFtZSI6IkpvaG4gRG9lIiwiaWF0IjoxNTE2MjM5MDIyfQ.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c"));
        assert!(!redacted.contains("SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c"));
        assert!(redacted.contains("[redacted]"));
    }

    #[test]
    fn ordinary_dotted_words_are_not_redacted_as_jwts() {
        let redacted = redact_text("visit www.example.test or open the file.name.txt");
        assert!(redacted.contains("www.example.test"));
        assert!(redacted.contains("file.name.txt"));
    }

    #[test]
    fn padded_jwt_is_redacted_but_padded_plain_word_is_not() {
        let padded = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9=.eyJzdWIiOiIxMjM0NTY3ODkwIiwibmFtZSI6IkpvaG4gRG9lIiwiaWF0IjoxNTE2MjM5MDIyfQ==.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c=";
        let redacted = redact_text(&format!("leaked {padded} in a panic"));
        assert!(!redacted.contains(padded));
        assert!(!redacted.contains("SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c="));
        assert!(redacted.contains("[redacted]"));
        // A random long word ending in '=' is not a JWT and stays readable.
        let plain = redact_text("a value of abcdefghijklmnopqrstuvwx= here");
        assert!(plain.contains("abcdefghijklmnopqrstuvwx="));
    }

    #[test]
    fn exactly_full_text_is_not_marked_truncated() {
        let text = "x".repeat(512);
        let redacted = redact_text(&text);
        assert_eq!(redacted, text);
        assert!(!redacted.contains('\u{2026}'));
        let over = redact_text(&"x".repeat(513));
        assert!(over.ends_with('\u{2026}'));
    }

    #[test]
    fn key_redaction_does_not_drop_same_prefix_fields() {
        let value = json!({
            "tokenCount": 42,
            "tokenizer": "bpe",
            "secretary": "ada",
            "legacy_token": "gone",
            "secretKey": "gone",
            "passwordHash": "gone"
        });
        let clean = redact_json(&value);
        assert_eq!(clean["tokenCount"], 42);
        assert_eq!(clean["tokenizer"], "bpe");
        assert_eq!(clean["secretary"], "ada");
        assert!(clean.get("legacy_token").is_none());
        assert!(clean.get("secretKey").is_none());
        assert!(clean.get("passwordHash").is_none());
    }

    #[test]
    fn punctuation_word_does_not_consume_the_bearer_shield() {
        let redacted = redact_text("Bearer , abcdefghijklmnopqrstuvwx");
        assert!(!redacted.contains("abcdefghijklmnopqrstuvwx"));
        assert!(redacted.contains(" , "));
    }

    #[test]
    fn multiline_text_keeps_its_line_breaks() {
        let redacted = redact_text("first line\nsecond\tline\nthird");
        assert_eq!(redacted, "first line\nsecond\tline\nthird");
    }

    #[test]
    fn short_segment_eyj_jwt_is_redacted() {
        let short = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.signaturepart123";
        let redacted = redact_text(&format!("leaked {short} here"));
        assert!(!redacted.contains(short), "{redacted}");
        assert!(redacted.contains("[redacted]"));
    }

    #[test]
    fn fingerprints_are_stable_and_do_not_contain_the_input() {
        let first = fingerprint("ses_super_secret");
        let second = fingerprint("ses_super_secret");
        assert_eq!(first, second);
        assert!(!first.contains("super_secret"));
        assert_ne!(first, fingerprint("ses_other"));
    }

    #[test]
    fn credential_key_colon_and_spaced_equals_forms_are_redacted() {
        for (input, secret) in [
            ("api_key: hunter2", "hunter2"),
            ("api_key:hunter2", "hunter2"),
            ("password = hunter2", "hunter2"),
            ("password= hunter2", "hunter2"),
            ("token: hunter2", "hunter2"),
            ("Bearer: hunter2", "hunter2"),
            ("Bearer:hunter2", "hunter2"),
            ("Basic: hunter2", "hunter2"),
            ("secret = hunter2 done", "hunter2"),
        ] {
            let redacted = redact_text(input);
            assert!(!redacted.contains(secret), "{input} -> {redacted}");
            assert!(redacted.contains("[redacted]"), "{input} -> {redacted}");
        }
        let plain = redact_text("the password policy and example.test:4096");
        assert!(plain.contains("password policy"), "{plain}");
        assert!(plain.contains("example.test:4096"), "{plain}");
    }

    #[test]
    fn hostile_json_keys_are_redacted_and_bounded() {
        let hostile = format!("theme\u{1b}[31m{}", "k".repeat(2_000));
        let value = serde_json::json!({ hostile.clone(): "aqua-light", "ok": "fine" });
        let clean = redact_json(&value);
        let encoded = clean.to_string();
        assert!(!encoded.contains(&"k".repeat(600)), "key was not bounded");
        assert!(!encoded.contains("\u{1b}"), "escape survived in a key");
        assert_eq!(clean["ok"], "fine");
        for key in clean.as_object().expect("object").keys() {
            assert!(key.chars().count() <= 513, "key too long");
        }
    }
}
