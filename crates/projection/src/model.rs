use std::fmt;

use crate::tools::DiffPreview;
use crate::tools::ToolChild;
use harness_api::ItemId;
use harness_api::MessageId;
use harness_api::ObservedModel;
use identity::MessageKey;
use identity::PartKey;
use identity::SessionKey;

/// Maximum characters rendered inline for a tool or shell body. Full available
/// output belongs to the separate bounded inspector.
pub const INLINE_PREVIEW_CHARS: usize = 4_096;

/// Stable transcript item identity.
///
/// The encoded value is derived only from qualified message/part identity, not
/// from list position. Recycled renderer rows therefore cannot inherit an item
/// target by accident.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct TranscriptItemId(String);

impl TranscriptItemId {
    /// Borrows the encoded identity.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Takes ownership of the encoded identity.
    #[must_use]
    pub fn into_string(self) -> String {
        self.0
    }

    pub(crate) fn message(message: &MessageKey, suffix: &str) -> Self {
        Self(format!("{message}/{suffix}"))
    }

    pub(crate) fn part(part: &PartKey) -> Self {
        Self(part.to_string())
    }

    // Preserve existing OpenCode row encodings when the item and message are
    // the same native identity. Other items use a distinct serialized namespace
    // so a turn-qualified item cannot collide with a message from another turn.
    pub(crate) fn entry(item: &ItemId, message: Option<&MessageId>, suffix: &str) -> Self {
        let prefix = entry_prefix(item, message);
        Self(format!("{prefix}/{suffix}"))
    }

    pub(crate) fn entry_part(item: &ItemId, message: Option<&MessageId>, suffix: &str) -> Self {
        let prefix = entry_prefix(item, message);
        Self(format!("{prefix}:{suffix}"))
    }

    pub(crate) fn entry_tool(item: &ItemId, message: Option<&MessageId>, tool: &str) -> Self {
        let prefix = entry_prefix(item, message);
        Self(format!("{prefix}/tool/{tool}"))
    }

    /// Stable identity for the folded activity row that starts at `first`.
    #[must_use]
    pub fn group(first: &Self) -> Self {
        Self(format!("{}/group", first.0))
    }

    /// Stable identity for one changed file inside a call: the call's own
    /// identity plus the file's position in the report.
    #[must_use]
    pub fn change(call: &Self, file: usize) -> Self {
        Self(format!("{}/change/{file}", call.0))
    }

    /// Builds an identity from an already-encoded value, for tests and
    /// diagnostics. It does not validate the encoding.
    #[doc(hidden)]
    #[must_use]
    pub fn from_encoded(value: impl Into<String>) -> Self {
        Self(value.into())
    }
}

fn entry_prefix(item: &ItemId, message: Option<&MessageId>) -> String {
    if item.turn().is_none()
        && message.is_some_and(|message| message.native() == item.native())
        && !item.native().contains([':', '/'])
        && !item.session().session().as_str().contains([':', '/'])
    {
        return format!("{}:{}", item.session(), item.native());
    }
    // Serialized identities are unambiguous even when native IDs contain slashes
    // or colons, and do not reinterpret a missing message as a made-up message.
    let encoded = serde_json::to_string(item).expect("item identities are serializable");
    format!("@item/{}:{encoded}", encoded.len())
}

impl TranscriptItem {
    /// The server message behind this row, in the shared key spelling.
    ///
    /// `None` means either that the row has no message, or that its native
    /// message id is unusable as an identity id (empty, over-length, or
    /// containing a control character); the two cases are indistinguishable
    /// here, so callers needing that distinction must validate the native
    /// id themselves.
    #[must_use]
    pub fn message_key(&self) -> Option<identity::MessageKey> {
        self.message
            .as_ref()
            .and_then(|message| identity::MessageId::try_new(message.native()).ok())
            .map(|message| identity::MessageKey::new(self.session.clone(), message))
    }

    /// A client-local user-text row for an echo the server does not persist
    /// (for example a `/goal` confirmation).
    ///
    /// `key` names the row within `session`, so the same key always yields the
    /// same identity. The row is never sent to the server and carries no message
    /// id. Fails when `key` cannot form a valid item identity.
    ///
    /// # Errors
    ///
    /// Returns [`harness_api::ItemIdError`] if `key` cannot form a valid item identity.
    pub fn local_user_text(
        session: &SessionKey,
        key: &str,
        text: &str,
    ) -> Result<Self, harness_api::ItemIdError> {
        let item = ItemId::try_new(session.clone(), None, format!("local-{key}"))?;
        Ok(Self {
            id: TranscriptItemId(format!("local/{key}")),
            session: session.clone(),
            message: None,
            item,
            kind: ItemKind::UserText,
            content_rev: 0,
            heading: String::new(),
            body: text.to_owned(),
            status: ItemStatus::None,
            has_full_content: false,
            truncated: false,
            shell_id: None,
            model: None,
            children: Vec::new(),
            diffs: Vec::new(),
            created_ms: None,
            duration_ms: None,
            exit_code: None,
            shell_end: None,
            marker: None,
            background: None,
            level: None,
        })
    }
}

impl fmt::Display for TranscriptItemId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Semantic item family.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ItemKind {
    /// User-authored text.
    UserText,
    /// Assistant answer text.
    AssistantText,
    /// Reasoning text, never merged into the answer.
    Reasoning,
    /// Tool invocation.
    Tool,
    /// Folded run of consecutive successful tool calls.
    ToolGroup,
    /// Server-owned shell execution.
    Shell,
    /// System or synthetic message.
    System,
    /// Skill activation marker.
    Skill,
    /// Context compaction marker.
    Compaction,
    /// Model/agent/location switch marker.
    Marker,
}

/// Item status shown without requiring expansion.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ItemStatus {
    /// No lifecycle status applies.
    None,
    /// Tool or shell is running.
    Running,
    /// Tool or shell completed.
    Completed,
    /// Tool or shell failed.
    Failed,
    /// A shell hit its time limit. Not a failure, and never animated.
    TimedOut,
    /// The harness reported a state this client does not understand.
    Unknown,
    /// The content is a compact timeline marker.
    Marker,
}

/// One semantic transcript row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TranscriptItem {
    /// Stable identity.
    pub id: TranscriptItemId,
    /// Owning session.
    pub session: SessionKey,
    /// Canonical message this row belongs to.
    ///
    /// `None` only for rows that aggregate several messages or have no
    /// upstream message. Copy and navigation use this to group prose by
    /// message instead of guessing from list position.
    pub message: Option<MessageId>,
    /// Canonical item from which this row was projected.
    pub item: ItemId,
    /// Item family.
    pub kind: ItemKind,
    /// Content fingerprint. Changes only when this item's rendered content
    /// changes; used to avoid touching unrelated rows.
    pub content_rev: u64,
    /// Short heading, for example a tool name or shell command.
    pub heading: String,
    /// Inline body. Bounded for tool/shell content.
    pub body: String,
    /// Status.
    pub status: ItemStatus,
    /// Whether a full inspector is available for the underlying content.
    pub has_full_content: bool,
    /// Whether the inline body is a truncation of available content.
    pub truncated: bool,
    /// Server-owned shell identifier, for [`ItemKind::Shell`] rows.
    ///
    /// This is deliberately not an identity: two servers may reuse the same
    /// shell string. It only lets the desktop request the shell's output page.
    pub shell_id: Option<String>,
    /// Assistant model that produced this row, when it belongs to an answer.
    pub model: Option<ObservedModel>,
    /// Folded tool children, for [`ItemKind::ToolGroup`].
    pub children: Vec<ToolChild>,
    /// Parsed edit patches, one per changed file, for a standalone tool row or a one-child group.
    pub diffs: Vec<DiffPreview>,
    /// Server message creation time in epoch milliseconds, when known. Used
    /// only for the speaker strip's help tag; never for ordering.
    pub created_ms: Option<i64>,
    /// Measured shell execution time, only when both server timestamps are
    /// finite and correctly ordered. Never guessed from output text.
    pub duration_ms: Option<u64>,
    /// Clearly parseable numeric shell exit status, when the server supplied
    /// one. `None` means "unknown", never "zero".
    pub exit_code: Option<i32>,
    /// How a server shell ended, for shell rows only. A timeout says nothing
    /// about whether the process still runs in the background; only the
    /// server's job list can say that.
    pub shell_end: Option<ShellEnd>,
    /// Compact-visible marker kind: an interruption or cancellation
    /// for [`ItemKind::Marker`] rows, or a background-result notice
    /// for [`ItemKind::System`] rows. `Some` rows are shown in
    /// Compact as well as Detailed; `None` rows stay detailed-only
    /// scaffolding in presentation.
    pub marker: Option<MarkerKind>,
    /// Typed background-result payload, for a background-result notice row
    /// (the same rows that carry [`MarkerKind::BackgroundResult`]).
    pub background: Option<harness_api::BackgroundResult>,
    /// Severity of a system notice row, as the server typed it. `None` for every
    /// other kind of row, and for a system row whose server sent no level.
    pub level: Option<harness_api::NoticeSeverity>,
}

/// What a compact-visible marker means.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MarkerKind {
    /// The user interrupted the turn.
    Interrupted,
    /// The turn was cancelled before it ran to completion.
    Cancelled,
    /// A background-result completion notice: a finished background
    /// agent's answer delivered as synthetic harness input, not user
    /// prose. Carried on `System` rows, shown in Compact like an
    /// interruption.
    BackgroundResult,
}

/// How a server shell stopped being a foreground shell.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShellEnd {
    /// The process exited; see `exit_code`.
    Exited,
    /// The foreground wait timed out. The process may still be running as a
    /// background job.
    TimedOut,
    /// The process was killed.
    Killed,
}

/// A change set produced by [`crate::Projection::refresh`].
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ChangeSet {
    /// New items, in transcript order.
    pub inserted: Vec<TranscriptItemId>,
    /// Existing items whose content changed.
    pub updated: Vec<TranscriptItemId>,
    /// Items no longer present.
    pub removed: Vec<TranscriptItemId>,
    /// Existing identities whose relative order changed. A reorder is a
    /// structural change, not a content update; it advances the projection
    /// revision even when every `content_rev` is unchanged.
    pub reordered: bool,
    /// Projection revision after the refresh.
    pub revision: u64,
}

impl ChangeSet {
    /// Returns true when no item changed.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.inserted.is_empty()
            && self.updated.is_empty()
            && self.removed.is_empty()
            && !self.reordered
    }
}

#[cfg(test)]
mod identity_tests {
    use harness_api::ItemId;
    use harness_api::MessageId;
    use harness_api::TurnId;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::TranscriptItemId;

    #[test]
    fn turn_qualified_items_have_distinct_rows_and_legacy_messages_keep_their_encoding() {
        let session = SessionKey::new(
            ServerId::new(),
            SessionId::try_new("ses_1").expect("session"),
        );
        let message = MessageId::try_new(session.clone(), "msg_1").expect("message");
        let legacy = ItemId::try_new(session.clone(), None, "msg_1").expect("item");
        assert_eq!(
            TranscriptItemId::entry_part(&legacy, Some(&message), "text/0").as_str(),
            format!("{session}:msg_1:text/0")
        );
        let turn_a = TurnId::try_new(session.clone(), "a").expect("turn");
        let turn_b = TurnId::try_new(session.clone(), "b").expect("turn");
        let item_a = ItemId::try_new(session.clone(), Some(turn_a), "shared").expect("item");
        let item_b = ItemId::try_new(session, Some(turn_b), "shared").expect("item");
        assert_ne!(
            TranscriptItemId::entry_part(&item_a, None, "text/0"),
            TranscriptItemId::entry_part(&item_b, None, "text/0")
        );
    }
}

#[cfg(test)]
mod local_item_tests {
    use super::ItemKind;
    use super::TranscriptItem;
    use identity::SessionKey;

    #[test]
    fn local_user_text_is_a_stable_user_row_without_a_message() {
        let session = SessionKey::new(
            identity::ServerId::new(),
            identity::SessionId::try_new("ses_local").expect("session id"),
        );
        let first = TranscriptItem::local_user_text(&session, "goal-set-1", "Goal set: ship it")
            .expect("valid key");
        let again = TranscriptItem::local_user_text(&session, "goal-set-1", "Goal set: ship it")
            .expect("valid key");
        assert_eq!(first.kind, ItemKind::UserText);
        assert_eq!(first.body, "Goal set: ship it");
        assert_eq!(first.message, None);
        assert_eq!(first.id, again.id, "the same key names the same row");
        assert_eq!(first, again);
    }
}
