use protocol_v2::ApiErrorKind;
use reqwest::StatusCode;
use thiserror::Error;

/// A transport, authentication or protocol failure.
///
/// The error deliberately retains only a bounded, redacted diagnostic message.
/// Response bodies can contain prompts, file contents or tokens and are never
/// copied wholesale into an error or log (`PROJECT-RULES.md` 10).
///
/// Deliberate exception to the `#[non_exhaustive]` policy: this is an
/// all-public struct that workspace crates construct directly for
/// local validation failures, and `#[non_exhaustive]` on a struct
/// forbids literal construction outside this crate. The public fields
/// are the API; adding a field is a compile-checked change at every
/// construction site and at every read.
#[derive(Clone, Debug, Eq, Error, PartialEq)]
#[error("{kind:?}: {message}")]
pub struct TransportError {
    /// Semantic failure class.
    pub kind: ApiErrorKind,
    /// HTTP status, when a response was received.
    pub status: Option<u16>,
    /// Server error tag, when the body identified one.
    pub wire_tag: Option<String>,
    /// Bounded diagnostic text. Never contains credentials.
    pub message: String,
    /// Server-requested retry delay, when supplied.
    pub retry_after_ms: Option<u64>,
}

impl TransportError {
    /// Builds an error from an HTTP failure body.
    #[must_use]
    pub fn from_response(status: u16, wire_tag: Option<String>, message: &str) -> Self {
        let kind = ApiErrorKind::from_status(status, wire_tag.as_deref());
        Self {
            kind,
            status: Some(status),
            wire_tag,
            message: redact_and_bound(message),
            retry_after_ms: None,
        }
    }

    /// Builds an HTTP failure carrying a validated retry delay, when the
    /// server supplied a usable `Retry-After` value.
    #[must_use]
    pub fn from_response_with_retry_after(
        status: u16,
        wire_tag: Option<String>,
        message: &str,
        retry_after_ms: Option<u64>,
    ) -> Self {
        let mut error = Self::from_response(status, wire_tag, message);
        error.retry_after_ms = retry_after_ms;
        error
    }

    /// Builds a local timeout failure.
    #[must_use]
    pub fn timeout() -> Self {
        Self {
            kind: ApiErrorKind::Timeout,
            status: None,
            wire_tag: None,
            message: "request timed out".into(),
            retry_after_ms: None,
        }
    }

    /// Builds a local transport failure that has no HTTP response.
    #[must_use]
    pub fn transport(message: impl Into<String>) -> Self {
        Self {
            kind: ApiErrorKind::Transport,
            status: None,
            wire_tag: None,
            message: redact_and_bound(&message.into()),
            retry_after_ms: None,
        }
    }

    /// Builds a decoding failure.
    #[must_use]
    pub fn decode(message: impl Into<String>) -> Self {
        Self {
            kind: ApiErrorKind::Decode,
            status: None,
            wire_tag: None,
            message: redact_and_bound(&message.into()),
            retry_after_ms: None,
        }
    }

    /// Builds a decode failure for one streamed event payload.
    ///
    /// The marker is a local wire tag rather than a message comparison so a
    /// stream consumer can tell a bad event, which leaves the stream usable,
    /// from a framing or transport failure, which ends it.
    #[must_use]
    pub fn stream_payload_decode(message: impl Into<String>) -> Self {
        let mut error = Self::decode(message);
        error.wire_tag = Some("StreamPayloadDecode".into());
        error
    }

    /// Whether this failure rejected one streamed event payload while the
    /// stream itself stayed usable.
    #[must_use]
    pub fn is_stream_payload_decode(&self) -> bool {
        self.wire_tag.as_deref() == Some("StreamPayloadDecode")
    }

    /// Builds a failure for a response body that crossed the client budget.
    ///
    /// The marker is a local wire tag rather than a message comparison so
    /// callers can narrow a paged read without matching diagnostic text.
    #[must_use]
    pub fn response_too_large() -> Self {
        Self {
            kind: ApiErrorKind::Decode,
            status: None,
            wire_tag: Some("ResponseTooLarge".into()),
            message: "response exceeds size budget".into(),
            retry_after_ms: None,
        }
    }

    /// Whether this failure means the body crossed the configured budget.
    #[must_use]
    pub fn is_response_too_large(&self) -> bool {
        self.wire_tag.as_deref() == Some("ResponseTooLarge")
    }

    /// Builds a cancellation error.
    #[must_use]
    pub fn cancelled() -> Self {
        Self {
            kind: ApiErrorKind::Cancelled,
            status: None,
            wire_tag: None,
            message: "request cancelled locally".into(),
            retry_after_ms: None,
        }
    }

    /// Builds an ownership/epoch rejection raised before dispatch.
    #[must_use]
    pub fn stale_target(reason: impl Into<String>) -> Self {
        Self {
            kind: ApiErrorKind::Conflict,
            status: None,
            wire_tag: Some("StaleTarget".into()),
            message: redact_and_bound(&reason.into()),
            retry_after_ms: None,
        }
    }

    /// Maps a `reqwest` failure without including request headers or URLs
    /// carrying secrets.
    #[must_use]
    pub fn from_reqwest(error: &reqwest::Error) -> Self {
        let message = if error.is_timeout() {
            "request timed out".to_string()
        } else if error.is_connect() {
            "connection failed".to_string()
        } else if error.is_body() || error.is_decode() {
            "response could not be read".to_string()
        } else {
            "request failed".to_string()
        };
        let kind = if error.is_timeout() {
            ApiErrorKind::Timeout
        } else if error.is_connect() {
            ApiErrorKind::Transport
        } else if error.is_body() || error.is_decode() {
            ApiErrorKind::Decode
        } else {
            ApiErrorKind::Transport
        };
        Self {
            kind,
            status: error.status().map(|status| status.as_u16()),
            wire_tag: None,
            message,
            retry_after_ms: None,
        }
    }
}

/// Longest delay a server-supplied `Retry-After` may request. The header
/// is untrusted wire data; an absurd far-future date must not produce an
/// absurd sleep in a caller that honours it.
const MAX_RETRY_AFTER_MS: u64 = 300_000;

/// Parses a `Retry-After` header value into milliseconds.
///
/// Accepts the delta-seconds form directly and the IMF-fixdate HTTP-date
/// form (converted against the current time; a date in the past is an
/// immediate retry). Anything else yields `None` rather than a guessed
/// delay, so callers fall back to their own backoff policy.
#[must_use]
pub fn parse_retry_after_ms(value: &str) -> Option<u64> {
    let value = value.trim();
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(seconds.saturating_mul(1000).min(MAX_RETRY_AFTER_MS));
    }
    let now_seconds = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_secs();
    parse_retry_after_http_date_ms(value, now_seconds)
}

fn parse_retry_after_http_date_ms(value: &str, now_seconds: u64) -> Option<u64> {
    // IMF-fixdate: "Sun, 06 Nov 1994 08:49:37 GMT". The weekday carries no
    // information the date does not, so it is not validated.
    let (_, rest) = value.split_once(", ")?;
    let mut parts = rest.split_whitespace();
    let day: u64 = parts.next()?.parse().ok()?;
    let month = month_number(parts.next()?)?;
    let year: i64 = parts.next()?.parse().ok()?;
    // An HTTP-date year is four digits. Anything outside that range is
    // not a date a clock can name, and the day arithmetic below would
    // overflow on it, so reject it before any multiplication.
    if !(0..=9999).contains(&year) {
        return None;
    }
    let time = parts.next()?;
    if parts.next() != Some("GMT") || parts.next().is_some() {
        return None;
    }
    let mut time_parts = time.split(':');
    let hour: u64 = time_parts.next()?.parse().ok()?;
    let minute: u64 = time_parts.next()?.parse().ok()?;
    let second: u64 = time_parts.next()?.parse().ok()?;
    if time_parts.next().is_some() || hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    let days = days_from_civil(year, month, day)?;
    let target = days
        .checked_mul(86_400)?
        .checked_add((hour * 3600 + minute * 60 + second) as i64)?;
    let delay_seconds = target.saturating_sub(now_seconds as i64).max(0) as u64;
    Some(delay_seconds.saturating_mul(1000).min(MAX_RETRY_AFTER_MS))
}

fn month_number(name: &str) -> Option<u64> {
    match name {
        "Jan" => Some(1),
        "Feb" => Some(2),
        "Mar" => Some(3),
        "Apr" => Some(4),
        "May" => Some(5),
        "Jun" => Some(6),
        "Jul" => Some(7),
        "Aug" => Some(8),
        "Sep" => Some(9),
        "Oct" => Some(10),
        "Nov" => Some(11),
        "Dec" => Some(12),
        _ => None,
    }
}

/// Days since the Unix epoch for a civil date (Howard Hinnant's algorithm).
fn days_from_civil(year: i64, month: u64, day: u64) -> Option<i64> {
    if !(1..=12).contains(&month) || day == 0 || day > 31 {
        return None;
    }
    let year = if month <= 2 {
        year.checked_sub(1)?
    } else {
        year
    };
    let era = if year >= 0 {
        year
    } else {
        year.checked_sub(399)?
    } / 400;
    let year_of_era = year.checked_sub(era.checked_mul(400)?)?;
    let month_prime = (month + 9) % 12;
    let day_of_year = ((153 * month_prime + 2) / 5 + day - 1) as i64;
    let day_of_era = year_of_era
        .checked_mul(365)?
        .checked_add(year_of_era / 4)?
        .checked_sub(year_of_era / 100)?
        .checked_add(day_of_year)?;
    era.checked_mul(146_097)?
        .checked_add(day_of_era)?
        .checked_sub(719_468)
}

fn redact_and_bound(message: &str) -> String {
    const MAX_DIAGNOSTIC_CHARS: usize = 512;
    let redacted = redact(message);
    let mut sanitized = String::with_capacity(redacted.len());
    let mut previous_space = false;
    for character in redacted.chars() {
        let character = if character.is_control() {
            ' '
        } else {
            character
        };
        if character == ' ' {
            if previous_space || sanitized.is_empty() {
                continue;
            }
            previous_space = true;
        } else {
            previous_space = false;
        }
        sanitized.push(character);
    }
    let sanitized = sanitized.trim_end();
    let mut bounded: String = sanitized.chars().take(MAX_DIAGNOSTIC_CHARS).collect();
    if sanitized.chars().count() > MAX_DIAGNOSTIC_CHARS {
        bounded.push('…');
    }
    bounded
}

/// Fixed diagnostic text for a remote wire error.
///
/// Server-provided messages are untrusted: they can echo prompts, tokens or
/// credentials. Transport errors expose only a category derived from the tag,
/// never the remote text.
pub(crate) fn safe_server_message(tag: Option<&str>, status: u16) -> String {
    match tag {
        Some("UnauthorizedError") => "unauthorized".into(),
        Some("ForbiddenError") => "forbidden".into(),
        Some("SessionNotFoundError") => "session not found".into(),
        Some("MessageNotFoundError") => "message not found".into(),
        Some("LocationNotFoundError") => "location not found".into(),
        Some("InvalidRequestError") => "invalid request".into(),
        Some("AlreadySettledError") => "request already settled".into(),
        Some("SessionBusyError") => "session busy".into(),
        Some("ConflictError") => "conflict".into(),
        Some("UnknownError") => "server error".into(),
        _ => StatusCode::from_u16(status)
            .ok()
            .and_then(|code| code.canonical_reason())
            .unwrap_or("request failed")
            .to_ascii_lowercase(),
    }
}

fn redact(message: &str) -> String {
    let message = redact_url_userinfo(message);
    let message = redact_auth_schemes(&message);
    let message = redact_known_tokens(&message);
    redact_key_values(&message)
}

fn redact_url_userinfo(message: &str) -> String {
    let mut output = String::with_capacity(message.len());
    let mut rest = message;
    while let Some(scheme) = rest.find("://") {
        let authority_start = scheme + 3;
        output.push_str(&rest[..authority_start]);
        rest = &rest[authority_start..];
        let end = rest.find(['@', '/', '?', '#', ' ']).unwrap_or(rest.len());
        if rest.as_bytes().get(end) == Some(&b'@') {
            output.push_str("[redacted]@");
            rest = &rest[end + 1..];
        } else {
            output.push_str(&rest[..end]);
            rest = &rest[end..];
        }
    }
    output.push_str(rest);
    output
}

fn redact_auth_schemes(message: &str) -> String {
    let mut output = String::with_capacity(message.len());
    let mut rest = message;
    loop {
        let lower = rest.to_ascii_lowercase();
        let bearer = lower.find("bearer ");
        let basic = lower.find("basic ");
        let matched = match (bearer, basic) {
            (Some(b), Some(c)) if b <= c => Some((b, 7)),
            (Some(_), Some(c)) => Some((c, 6)),
            (Some(b), None) => Some((b, 7)),
            (None, Some(c)) => Some((c, 6)),
            (None, None) => None,
        };
        let Some((start, scheme_len)) = matched else {
            output.push_str(rest);
            break;
        };
        output.push_str(&rest[..start]);
        output.push_str(&rest[start..start + scheme_len]);
        let value_start = start + scheme_len;
        let value_len = rest[value_start..]
            .find(|character: char| {
                character.is_whitespace()
                    || matches!(character, '"' | '\'' | ',' | '}' | ']' | ')' | '\n')
            })
            .unwrap_or(rest.len() - value_start);
        output.push_str("[redacted]");
        rest = &rest[value_start + value_len..];
    }
    output
}

fn redact_known_tokens(message: &str) -> String {
    let mut output = String::with_capacity(message.len());
    for token in message.split_inclusive(char::is_whitespace) {
        let trimmed = token.trim_end_matches(char::is_whitespace);
        let suffix = &token[trimmed.len()..];
        let core = trimmed.trim_matches(|character: char| {
            matches!(
                character,
                '"' | '\'' | '(' | ')' | '[' | ']' | '{' | '}' | ',' | ';'
            )
        });
        let prefix_len = trimmed.find(core).unwrap_or(0);
        let suffix_quotes = &trimmed[prefix_len + core.len()..];
        if is_known_token(core) {
            output.push_str(&trimmed[..prefix_len]);
            output.push_str("[redacted]");
            output.push_str(suffix_quotes);
        } else {
            output.push_str(trimmed);
        }
        output.push_str(suffix);
    }
    output
}

fn is_known_token(token: &str) -> bool {
    if token.len() < 8 {
        return false;
    }
    if token.starts_with("eyJ") && token.matches('.').count() == 2 {
        return true;
    }
    if (token.starts_with("AKIA") || token.starts_with("ASIA"))
        && token.len() == 20
        && token[4..]
            .chars()
            .all(|character| character.is_ascii_uppercase() || character.is_ascii_digit())
    {
        return true;
    }
    [
        "sk-",
        "sk_live_",
        "sk_test_",
        "pk_live_",
        "rk_live_",
        "ghp_",
        "gho_",
        "ghu_",
        "ghs_",
        "github_pat_",
        "xoxb-",
        "xoxp-",
        "xoxa-",
        "xoxr-",
        "xoxs-",
    ]
    .iter()
    .any(|prefix| token.starts_with(prefix))
}

fn redact_key_values(message: &str) -> String {
    const KEYS: [&str; 10] = [
        "password",
        "passwd",
        "secret",
        "token",
        "api_key",
        "apikey",
        "access_key",
        "authorization",
        "credential",
        "auth",
    ];
    let lower = message.to_ascii_lowercase();
    let mut output = String::with_capacity(message.len());
    let mut cursor = 0;
    while cursor < message.len() {
        let mut matched = None;
        for key in KEYS {
            if let Some(offset) = lower[cursor..].find(key) {
                let start = cursor + offset;
                let before_ok = start == 0
                    || !message[..start]
                        .chars()
                        .next_back()
                        .is_some_and(|character| character.is_alphanumeric() || character == '_');
                if before_ok {
                    matched = Some((start, key.len()));
                    break;
                }
            }
        }
        let Some((start, key_len)) = matched else {
            output.push_str(&message[cursor..]);
            break;
        };
        let mut index = start + key_len;
        let bytes = message.as_bytes();
        while index < bytes.len() && matches!(bytes[index], b' ' | b'\t' | b'"' | b'\'') {
            index += 1;
        }
        if index >= bytes.len() || !matches!(bytes[index], b'=' | b':') {
            output.push_str(&message[cursor..start + key_len]);
            cursor = start + key_len;
            continue;
        }
        index += 1;
        while index < bytes.len() && matches!(bytes[index], b' ' | b'\t' | b'"' | b'\'' | b'=') {
            index += 1;
        }
        output.push_str(&message[cursor..index]);
        let value_start = index;
        while index < bytes.len()
            && !matches!(
                bytes[index],
                b' ' | b'\t' | b'\n' | b'\r' | b'"' | b'\'' | b',' | b'}' | b']' | b')'
            )
        {
            index += 1;
        }
        let _ = value_start;
        output.push_str("[redacted]");
        cursor = index;
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_after_seconds_and_http_dates_parse_to_milliseconds() {
        assert_eq!(parse_retry_after_ms("2"), Some(2000));
        assert_eq!(parse_retry_after_ms(" 0 "), Some(0));
        assert_eq!(parse_retry_after_ms("soon"), None);
        let now = 784_111_777; // Sun, 06 Nov 1994 08:49:37 GMT
        assert_eq!(
            parse_retry_after_http_date_ms("Sun, 06 Nov 1994 08:49:37 GMT", now),
            Some(0)
        );
        assert_eq!(
            parse_retry_after_http_date_ms("Sun, 06 Nov 1994 08:50:37 GMT", now),
            Some(60_000)
        );
        assert_eq!(
            parse_retry_after_http_date_ms("Sun, 06 Nov 1994 08:49:37 PST", now),
            None
        );
        let error = TransportError::from_response_with_retry_after(
            429,
            None,
            "slow down",
            parse_retry_after_ms("3"),
        );
        assert_eq!(error.retry_after_ms, Some(3000));
    }

    #[test]
    fn an_absurd_retry_after_neither_panics_nor_exceeds_the_cap() {
        // A 12-digit year from a hostile header overflowed i64 in the
        // day arithmetic: panic in debug, wrap in release.
        assert_eq!(
            parse_retry_after_http_date_ms("Sun, 06 Nov 1000000000000 08:49:37 GMT", 0),
            None
        );
        // A far-future but representable date is capped, not absurd.
        assert_eq!(
            parse_retry_after_http_date_ms("Sun, 06 Nov 9999 08:49:37 GMT", 0),
            Some(MAX_RETRY_AFTER_MS)
        );
        assert_eq!(parse_retry_after_ms("9999999999"), Some(MAX_RETRY_AFTER_MS));
    }

    #[test]
    fn diagnostic_text_is_bounded() {
        let error = TransportError::from_response(500, None, &"x".repeat(4096));

        assert!(error.message.chars().count() <= 513);
    }

    #[test]
    fn an_oversized_response_is_marked_without_matching_diagnostic_text() {
        let native = TransportError::response_too_large();
        assert!(native.is_response_too_large());

        let lookalike = TransportError::decode("response exceeds size budget");
        assert!(!lookalike.is_response_too_large());
    }

    #[test]
    fn status_classification_survives_transport_errors() {
        let error = TransportError::from_response(401, None, "no");

        assert_eq!(error.kind, ApiErrorKind::Unauthorized);
        assert_eq!(error.status, Some(401));
    }

    #[test]
    fn bearer_tokens_and_url_userinfo_are_removed() {
        let error = TransportError::decode(
            "failed Bearer sk_live_abcdef123456 for https://user:hunter2@example.test/repo",
        );
        assert!(!error.message.contains("sk_live_abcdef123456"));
        assert!(!error.message.contains("hunter2"));
        assert!(error.message.contains("Bearer [redacted]"));
        assert!(error
            .message
            .contains("https://[redacted]@example.test/repo"));
    }

    #[test]
    fn key_value_secrets_and_common_prefixes_are_removed() {
        let error = TransportError::decode(
            "password=hunter2 token: abcdef123 api_key='sk_test_999' ghp_abcdefghijklmnop",
        );
        assert!(!error.message.contains("hunter2"));
        assert!(!error.message.contains("abcdef123"));
        assert!(!error.message.contains("sk_test_999"));
        assert!(!error.message.contains("ghp_abcdefghijklmnop"));
        assert!(error.message.contains("[redacted]"));
    }

    #[test]
    fn basic_auth_jwts_and_aws_keys_are_removed() {
        let error = TransportError::decode(
            "Basic YWJjOmRlZg== token eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.signature AKIAABCDEFGHIJKLMNOP",
        );
        assert!(!error.message.contains("YWJjOmRlZg=="));
        assert!(!error.message.contains("eyJhbGciOiJIUzI1NiJ9"));
        assert!(!error.message.contains("AKIAABCDEFGHIJKLMNOP"));
    }

    #[test]
    fn multiline_diagnostics_are_flattened_and_bounded() {
        let error = TransportError::decode(format!(
            "first line\nsecond\tline\r\n{}",
            "safe words ".repeat(200)
        ));
        assert!(!error.message.contains('\n'));
        assert!(!error.message.contains('\t'));
        assert!(!error.message.contains('\r'));
        assert!(error.message.chars().count() <= 513);
    }

    #[test]
    fn copied_diagnostics_stay_redacted() {
        let error =
            TransportError::from_response(500, None, "request failed with password=hunter2");
        let display = format!("{error}");
        let debug = format!("{error:?}");
        assert!(!display.contains("hunter2"));
        assert!(!debug.contains("hunter2"));
        assert!(display.contains("[redacted]"));
    }

    #[test]
    fn remote_error_categories_never_copy_the_server_message() {
        let message = safe_server_message(Some("UnknownError"), 500);
        assert_eq!(message, "server error");
        assert!(!message.contains("secret"));
        assert_eq!(
            safe_server_message(Some("InvalidRequestError"), 400),
            "invalid request"
        );
    }
}
