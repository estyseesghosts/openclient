use harness_api::ItemId;

pub(crate) const SEEN_EVENT_HISTORY: usize = 4096;
/// Maximum accepted assistant content parts per message.
pub const MAX_PARTS_PER_MESSAGE: usize = 1_024;
/// Largest ordinal gap tolerated when earlier part events were lost.
pub const MAX_PART_GAP: usize = 16;
/// Largest accumulated byte size of one streamed text part or tool input.
/// A part that crosses this bound is rejected and left unseen, so the
/// event can be redelivered or replaced wholesale by reconciliation
/// instead of growing the in-memory store without limit.
pub const MAX_STREAMED_PART_BYTES: usize = 4 * 1024 * 1024;
/// Largest total streamed text and tool-input bytes retained for one
/// entry across all of its parts.
pub const MAX_STREAMED_ENTRY_BYTES: usize = 16 * 1024 * 1024;
/// Monotonic revision of one conversation store.
#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub struct ConversationRevision(pub(crate) u64);

impl ConversationRevision {
    /// The empty conversation revision.
    pub const INITIAL: Self = Self(0);

    /// Returns the numeric revision.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// A snapshot request marker.
///
/// Create it before issuing the HTTP read, then pass it to
/// [`crate::ConversationStore::apply_snapshot`]. Events applied between those points
/// raise the store revision and protect newer messages from the snapshot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SnapshotTicket {
    pub(crate) revision: ConversationRevision,
}

impl SnapshotTicket {
    /// Returns the revision observed when the ticket was created.
    #[must_use]
    pub const fn revision(self) -> ConversationRevision {
        self.revision
    }
}

/// Result of applying an authoritative page.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SnapshotOutcome {
    /// The snapshot replaced the conversation.
    Applied,
    /// The snapshot was merged, but at least one newer event was preserved.
    MergedWithNewerLocalState,
}

/// Result of applying one event.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EventOutcome {
    /// The event changed the store.
    Changed {
        /// New store revision.
        revision: ConversationRevision,
    },
    /// The event was valid but did not belong to transcript content.
    Ignored(IgnoreReason),
}

/// Why an event was ignored.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IgnoreReason {
    /// The event ID was already observed.
    Duplicate,
    /// The event belongs to a different session.
    OtherSession,
    /// The event family does not mutate this store.
    NotTranscriptContent,
    /// The referenced message or tool call could not be applied safely.
    Inconsistent,
    /// An unknown event family.
    Unknown,
}

/// Additive effect log between drains.
///
/// A missing entry would leave a stale projected row, so every canonical
/// mutation records its own effect. Ordering changes set `moved`; a bulk
/// replacement sets `full_rebuild`.
#[non_exhaustive]
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StoreChanges {
    /// Messages whose canonical content changed since the last drain.
    pub updated: Vec<ItemId>,
    /// Messages whose position in the store changed.
    pub moved: Vec<ItemId>,
    /// A change the log cannot express; the reader must walk the store.
    pub full_rebuild: bool,
}

impl StoreChanges {
    /// Whether the log recorded no effect.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.updated.is_empty() && self.moved.is_empty() && !self.full_rebuild
    }
}
