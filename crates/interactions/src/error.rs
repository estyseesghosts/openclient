use thiserror::Error;

/// Interaction validation/ownership failure.
///
/// This enum grows as validation and ownership rules are added; external
/// exhaustive matches would silently become wrong, so it is non-exhaustive.
#[derive(Clone, Debug, Error, Eq, PartialEq)]
#[non_exhaustive]
pub enum InteractionError {
    /// The interaction is no longer pending.
    #[error("interaction is not pending")]
    NotFound,
    /// The cached interaction came from a replaced connection generation.
    #[error("interaction is stale")]
    Stale,
    /// The target names a different session.
    #[error("interaction belongs to a different session")]
    WrongSession,
    /// The target's epoch or binding no longer match.
    #[error("target epoch or binding is stale")]
    StaleTarget,
    /// A second answer was attempted before the first resolved.
    #[error("an answer is already in flight")]
    AlreadyAnswering,
    /// The request does not accept this reply.
    #[error("the request does not accept this reply")]
    UnsupportedReply,
    /// Visibility cannot be evaluated from the declared schema.
    #[error("form field {key} has an invalid visibility condition")]
    InvalidCondition {
        /// Field with the invalid condition.
        key: String,
    },
    /// The form requires an external action this editor cannot acknowledge.
    #[error("form field {key} requires an external action in the upstream client")]
    ExternalAction {
        /// Field requiring external action.
        key: String,
    },
    /// A required field was not answered.
    #[error("required form field {key} is missing or empty")]
    MissingField {
        /// Field key.
        key: String,
    },
    /// A supplied value did not match the declared JSON type.
    #[error("form field {key} must be {expected}")]
    WrongType {
        /// Field key.
        key: String,
        /// Declared JSON type description.
        expected: String,
    },
    /// A multiselect value named an option the form did not declare.
    #[error("form field {key} has an unknown option {option}")]
    InvalidOption {
        /// Field key.
        key: String,
        /// Rejected option value.
        option: String,
    },
    /// The answer contains a key the form did not declare.
    #[error("form field {key} was not declared by the server")]
    UnknownField {
        /// Field key.
        key: String,
    },
    /// This client cannot validate the required field kind.
    #[error("required form field {key} has unsupported kind {kind}")]
    UnsupportedFieldKind {
        /// Field key.
        key: String,
        /// Server-declared kind.
        kind: String,
    },
    /// A form declared the same field key twice.
    #[error("form field {key} is declared more than once")]
    DuplicateField {
        /// Field key declared more than once.
        key: String,
    },
    /// The form payload does not match the key it was opened under.
    #[error("form does not match its key")]
    WrongForm,
    /// The server rejected the answer. Carries the runtime's safe diagnostic
    /// text; presentation only displays it, it never classifies by matching it.
    #[error("{reason}")]
    Rejected {
        /// Safe, already-redacted diagnostic from the typed reply outcome.
        reason: String,
    },
}
