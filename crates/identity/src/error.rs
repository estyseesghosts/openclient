use thiserror::Error;

/// A malformed identifier or target.
///
/// Errors are structural only. They never echo a credential or an
/// authorization header; upstream identifiers are safe to include in
/// diagnostics.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum IdentityError {
    /// A required identifier component was empty.
    #[error("{kind} must not be empty")]
    Empty {
        /// Human-readable identifier kind.
        kind: &'static str,
    },
    /// An identifier contained a control character, including NUL.
    #[error("{kind} contains a control character")]
    ControlCharacter {
        /// Human-readable identifier kind.
        kind: &'static str,
    },
    /// A monotonic counter could not advance past its maximum value.
    #[error("{kind} has overflowed")]
    Overflow {
        /// Human-readable identifier kind.
        kind: &'static str,
    },
    /// An identifier exceeded its defensive length bound.
    #[error("{kind} is longer than {max} bytes")]
    TooLong {
        /// Human-readable identifier kind.
        kind: &'static str,
        /// Maximum accepted byte length.
        max: usize,
    },
}
