//! Canonical conversation state.
//!
//! Each [`ConversationStore`] owns exactly one qualified session. It accepts
//! server pages and incremental events, deduplicates by upstream message ID and
//! event ID, and refuses to apply an event from another session. A delayed
//! snapshot may not overwrite a message that was mutated after the snapshot
//! request began; the store reports that situation instead of silently losing
//! the newer data.
//!
//! Ordering is server order. The client never sorts by wall-clock time.

mod error;
mod event;
mod snapshot;
mod store;
mod tool;
mod types;

pub use error::ConversationError;
pub use store::ConversationStore;
pub use types::ConversationRevision;
pub use types::EventOutcome;
pub use types::IgnoreReason;
pub use types::SnapshotOutcome;
pub use types::SnapshotTicket;
pub use types::StoreChanges;
pub use types::MAX_PARTS_PER_MESSAGE;
pub use types::MAX_PART_GAP;
pub use types::MAX_STREAMED_ENTRY_BYTES;
pub use types::MAX_STREAMED_PART_BYTES;

#[cfg(test)]
mod tests;
