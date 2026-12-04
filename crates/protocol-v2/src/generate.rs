//! Wire types for the transient one-shot generation route.
//!
//! `POST /api/session/{sessionID}/generate` answers from the session context
//! without admitting a turn. Its usage counts toward the session totals, so
//! the caller must reconcile it against usage events instead of adding it a
//! second time.

use serde::Deserialize;
use serde::Serialize;

use crate::TokenUsage;

/// Response envelope of `session.generate`.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct GenerateResponse {
    /// Generated payload.
    pub data: GeneratedText,
}

/// A transient generated answer and its authoritative usage.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct GeneratedText {
    /// Answer text. It is not a conversation message.
    pub text: String,
    /// Token usage counted toward the session.
    pub tokens: TokenUsage,
    /// Cost in US dollars.
    pub cost: f64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pinned_generate_response_decodes() {
        let raw = br#"{
            "data": {
                "text": "A short answer.",
                "tokens": {"input": 4, "output": 9, "reasoning": 0,
                           "cache": {"read": 0, "write": 0}},
                "cost": 0.00125
            }
        }"#;
        let response: GenerateResponse =
            serde_json::from_slice(raw).expect("decode pinned generate response");
        assert_eq!(response.data.text, "A short answer.");
        assert_eq!(response.data.tokens.output, 9.0);
        assert_eq!(response.data.cost, 0.00125);
    }

    #[test]
    fn a_malformed_generate_response_is_rejected() {
        let raw = br#"{"data": {"text": "no usage"}}"#;
        assert!(serde_json::from_slice::<GenerateResponse>(raw).is_err());
    }

    #[test]
    fn an_unknown_field_does_not_break_decoding() {
        let raw = br#"{
            "data": {
                "text": "ok",
                "tokens": {"input": 0, "output": 0, "reasoning": 0,
                           "cache": {"read": 0, "write": 0}},
                "cost": 0.0,
                "futureField": true
            }
        }"#;
        assert!(serde_json::from_slice::<GenerateResponse>(raw).is_ok());
    }
}
