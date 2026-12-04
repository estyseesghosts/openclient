//! Secret byte holders shared by the transport and platform layers.
//!
//! A secret must not appear in logs, error messages, snapshots or debug
//! output. [`SecretString`] is the only accepted carrier: its `Debug` is
//! redacted, and its buffer is zeroed when it is dropped. Callers reveal it
//! only at the point where a credential is attached to a request.

use std::fmt;

use zeroize::Zeroizing;

/// A string whose contents never render through `Debug`.
#[derive(Clone, Eq, PartialEq)]
pub struct SecretString(Zeroizing<String>);

impl SecretString {
    /// Wraps a secret.
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(Zeroizing::new(value.into()))
    }

    /// Reveals the secret. Callers must not log or persist the result.
    #[must_use]
    pub fn expose(&self) -> &str {
        self.0.as_str()
    }

    /// Whether the secret is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Length of the secret in bytes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SecretString([redacted])")
    }
}

impl From<String> for SecretString {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

impl From<&str> for SecretString {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

#[cfg(test)]
mod tests {
    use super::SecretString;

    #[test]
    fn debug_output_does_not_contain_the_secret() {
        let secret = SecretString::new("super-secret-token");
        let rendered = format!("{secret:?}");

        assert!(!rendered.contains("super-secret-token"));
        assert!(rendered.contains("redacted"));
    }

    #[test]
    fn the_secret_is_revealed_only_on_request() {
        let secret = SecretString::from("abc123");

        assert_eq!(secret.expose(), "abc123");
        assert_eq!(secret.len(), 6);
        assert!(!secret.is_empty());
    }
}
