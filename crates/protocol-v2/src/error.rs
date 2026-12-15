use serde::Deserialize;
use serde::Serialize;
use thiserror::Error;

/// Classification of a failed API call.
///
/// The taxonomy is deliberately semantic rather than a raw status code:
/// presentation must distinguish offline, unauthorized, incompatible, missing,
/// busy and stale state (`docs/interface-design.md`).
///
/// Deliberate exception to the `#[non_exhaustive]` policy: this is a
/// closed, pinned taxonomy that consumers match exhaustively to
/// translate every kind. `#[non_exhaustive]` would force a wildcard
/// arm at each site, silently reclassifying any future kind instead of
/// failing to compile until it is translated. New kinds arrive only
/// with a new pin, which is where the exhaustive sites get updated.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ApiErrorKind {
    /// Request was rejected as malformed before any server effect.
    InvalidRequest,
    /// The credential was missing, expired or rejected.
    Unauthorized,
    /// The credential is valid but the operation is not permitted.
    Forbidden,
    /// The target session, message or form does not exist.
    NotFound,
    /// The server rejected the operation because state changed concurrently.
    Conflict,
    /// The server is busy and the operation may be retryable after inspection.
    Busy,
    /// The server speaks an incompatible contract or lacks an operation.
    Incompatible,
    /// Network transport failed before a response was received.
    Transport,
    /// A response body did not match the pinned contract.
    Decode,
    /// The caller cancelled locally. This does not prove remote cancellation.
    Cancelled,
    /// The request exceeded its operation budget.
    Timeout,
    /// The server reported an internal failure.
    ServerFailure,
    /// The server reported a failure without a more specific classification.
    Unknown,
}

impl ApiErrorKind {
    /// Classifies an HTTP status plus a parsed wire error tag.
    ///
    /// `409` maps to [`ApiErrorKind::Conflict`]; `503` is `ServerFailure` unless
    /// the body identifies a busy state.
    #[must_use]
    pub fn from_status(status: u16, wire_tag: Option<&str>) -> Self {
        if wire_tag == Some("AlreadySettledError") || wire_tag == Some("ConflictError") {
            return Self::Conflict;
        }
        if wire_tag == Some("SessionBusyError") {
            return Self::Busy;
        }
        match status {
            400 => Self::InvalidRequest,
            401 => Self::Unauthorized,
            403 => Self::Forbidden,
            404 => Self::NotFound,
            409 => Self::Conflict,
            422 => Self::InvalidRequest,
            429 => Self::Busy,
            500..=599 => Self::ServerFailure,
            _ => Self::Unknown,
        }
    }

    /// Whether a mutating request may have taken effect despite the failure.
    ///
    /// Only an explicit protocol rejection proves non-admission. Transport
    /// failures, timeouts, cancellations, unreadable responses and server-side
    /// failures leave the outcome unknown: a 500 can follow a committed write,
    /// so callers must reconcile authoritative state instead of resending.
    #[must_use]
    pub const fn admission_unknown(self) -> bool {
        matches!(
            self,
            Self::Transport
                | Self::Timeout
                | Self::ServerFailure
                | Self::Decode
                | Self::Cancelled
                | Self::Unknown
        )
    }

    /// Whether the failure is likely transient for read-only requests.
    #[must_use]
    pub const fn retryable_read(self) -> bool {
        matches!(
            self,
            Self::Transport | Self::Timeout | Self::ServerFailure | Self::Busy
        )
    }
}

/// The encoded error body used by the v2 HTTP API.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct WireError {
    #[serde(rename = "_tag")]
    pub tag: Option<String>,
    pub message: Option<String>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

impl WireError {
    /// Extracts a diagnostic message without echoing arbitrary response bodies.
    #[must_use]
    pub fn diagnostic(&self) -> Option<&str> {
        self.message.as_deref()
    }
}

/// A structured error attached to a failed assistant turn or tool call.
///
/// The server may include a response body; callers render it as bounded,
/// selectable text and never interpret it as HTML or Markdown.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct StructuredError {
    /// Error family.
    #[serde(rename = "type")]
    pub kind: String,
    /// Human-readable message.
    pub message: String,
    /// HTTP status when the error came from a provider call.
    #[serde(default)]
    pub status: Option<u16>,
    /// Provider response details.
    #[serde(default)]
    pub response: Option<ProviderResponse>,
    /// Suggested retry delay.
    #[serde(rename = "retryAfterMs", default)]
    pub retry_after_ms: Option<u64>,
}

/// Provider response body retained with a structured error.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ProviderResponse {
    /// Raw response body, treated as untrusted text.
    pub body: String,
}

/// A wire decoding failure that points at the offending field.
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum DecodeError {
    /// The payload was not valid JSON.
    #[error("invalid JSON: {0}")]
    Json(String),
    /// A required field was absent or had an unexpected shape.
    #[error("missing or invalid field {field}: {reason}")]
    Field {
        /// Field path, for diagnostics.
        field: String,
        /// What was expected.
        reason: String,
    },
    /// An upstream identifier failed structural validation.
    #[error("invalid upstream identifier in {field}: {reason}")]
    Identifier {
        /// Field path.
        field: String,
        /// Validation failure.
        reason: String,
    },
}

impl From<serde_json::Error> for DecodeError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conflicts_are_not_success() {
        assert_eq!(
            ApiErrorKind::from_status(409, Some("ConflictError")),
            ApiErrorKind::Conflict
        );
        assert_eq!(ApiErrorKind::from_status(409, None), ApiErrorKind::Conflict);
    }

    #[test]
    fn busy_and_unauthorized_are_distinct() {
        assert_eq!(
            ApiErrorKind::from_status(409, Some("SessionBusyError")),
            ApiErrorKind::Busy
        );
        assert_eq!(
            ApiErrorKind::from_status(401, None),
            ApiErrorKind::Unauthorized
        );
        assert_ne!(
            ApiErrorKind::from_status(401, None),
            ApiErrorKind::from_status(404, None)
        );
    }

    #[test]
    fn mutating_transport_failures_are_admission_unknown() {
        assert!(ApiErrorKind::Transport.admission_unknown());
        assert!(ApiErrorKind::Timeout.admission_unknown());
        assert!(ApiErrorKind::ServerFailure.admission_unknown());
        assert!(ApiErrorKind::Decode.admission_unknown());
        assert!(ApiErrorKind::Cancelled.admission_unknown());
        assert!(ApiErrorKind::Unknown.admission_unknown());
        assert!(!ApiErrorKind::Conflict.admission_unknown());
        assert!(!ApiErrorKind::Unauthorized.admission_unknown());
        assert!(!ApiErrorKind::InvalidRequest.admission_unknown());
        assert!(!ApiErrorKind::Busy.admission_unknown());
    }

    #[test]
    fn wire_error_tolerates_extra_fields() {
        let error: WireError = serde_json::from_str(
            r#"{"_tag":"SessionNotFoundError","sessionID":"ses_1","message":"gone"}"#,
        )
        .expect("decode wire error");

        assert_eq!(error.tag.as_deref(), Some("SessionNotFoundError"));
        assert_eq!(error.diagnostic(), Some("gone"));
    }
}
