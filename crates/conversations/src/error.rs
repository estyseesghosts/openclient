use harness_api::ItemId;
use identity::SessionKey;
use thiserror::Error;

#[derive(Clone, Debug, Error, Eq, PartialEq)]
#[non_exhaustive]
pub enum ConversationError {
    #[error("event session {actual} does not belong to {expected}")]
    WrongSession {
        expected: SessionKey,
        actual: SessionKey,
    },
    #[error("unknown item {0:?}")]
    UnknownMessage(Box<ItemId>),
    #[error("unknown tool call {0}")]
    UnknownToolCall(String),
    #[error("{0:?} is not an assistant item")]
    NotAssistant(Box<ItemId>),
    #[error("item carries a conflicting message identity")]
    ConflictingMessage,
    #[error("tool call {id} received an event that does not fit its state")]
    ToolStateOutOfOrder { id: String },
    #[error("content ordinal {ordinal} has an inconsistent part kind")]
    InconsistentPart { ordinal: usize },
    #[error("content ordinal is too large")]
    OrdinalTooLarge,
    #[error("content ordinal {ordinal} skips past {current} known parts")]
    SparsePartGap { ordinal: usize, current: usize },
    #[error("internal conversation index is inconsistent")]
    InternalIndex,
    #[error("snapshot ticket predates retained removal history; request a new snapshot")]
    StaleSnapshot,
    #[error(
        "seen-event history overflowed; reconciliation is required before further streamed appends"
    )]
    SeenHistoryOverflow,
    #[error("streamed content exceeds the {limit}-byte limit")]
    ContentTooLarge {
        /// Byte limit that was crossed.
        limit: usize,
    },
}
