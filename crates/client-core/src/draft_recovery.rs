//! What a client puts back into a composer from storage, and whose draft it
//! is.
//!
//! The server owns what was admitted. Each client owns its unsent drafts in
//! local storage, under a [`DraftScope`]: the server-qualified session plus
//! the [`DraftOrigin`] that typed it, so one reader clearing its composer
//! never removes another reader's draft of the same session. Cursor, focus
//! and selection are per reader and are never stored here.
//!
//! [`decide_recovery`] is the single restore policy. It never resends: a
//! prompt whose admission was never proven comes back for review, and one the
//! transcript already shows is reported confirmed so its record can be
//! settled. Attachment bytes are never stored, only descriptors, so a
//! restored draft names what to attach again.

use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;

use identity::ServerId;
use identity::SessionKey;
use storage_redb::AttachmentDescriptor;
use storage_redb::DraftRecord;
use storage_redb::SubmissionRecord;

use crate::admission::ComposerContent;

/// The stable name of a non-desktop reader.
///
/// The name must be non-empty and carry no control characters, because it is
/// baked into the storage key. The field is private and the only constructor
/// is the validating one in this module, so a `DraftOrigin::Reader` cannot
/// be built with an unchecked name from outside it.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct DraftReaderName(String);

impl DraftReaderName {
    fn new(name: String) -> Option<Self> {
        if name.is_empty() || name.chars().any(char::is_control) {
            None
        } else {
            Some(Self(name))
        }
    }

    /// The validated reader name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for DraftReaderName {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Which client typed a draft.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum DraftOrigin {
    /// The desktop application. Its scope is the bare session ID, which is
    /// what earlier releases stored, so existing drafts are kept.
    Desktop,
    /// Another reader, named stably across restarts (for example
    /// `"margarita"` or `"cli"`), so that its drafts come back after one.
    Reader(DraftReaderName),
}

impl DraftOrigin {
    /// A named reader. The name must be non-empty and carry no control
    /// characters, because it is baked into the storage key.
    #[must_use]
    pub fn reader(name: impl Into<String>) -> Option<Self> {
        DraftReaderName::new(name.into()).map(Self::Reader)
    }

    /// The validated name of a named reader, when this origin is one.
    #[must_use]
    pub const fn reader_name(&self) -> Option<&DraftReaderName> {
        match self {
            Self::Reader(name) => Some(name),
            Self::Desktop => None,
        }
    }
}

/// Where one reader's draft of one session is stored.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct DraftScope {
    session: SessionKey,
    origin: DraftOrigin,
}

impl DraftScope {
    /// One reader's draft of one session.
    #[must_use]
    pub const fn new(session: SessionKey, origin: DraftOrigin) -> Self {
        Self { session, origin }
    }

    /// The session.
    #[must_use]
    pub const fn session(&self) -> &SessionKey {
        &self.session
    }

    /// The server the storage key is qualified by. A session ID reused on
    /// another server is a different key.
    #[must_use]
    pub fn server(&self) -> ServerId {
        self.session.server()
    }

    /// The storage scope within that server.
    ///
    /// Desktop keeps the bare session ID earlier releases stored. A reader
    /// key is length-prefixed behind a unit separator, a character a
    /// session ID can never carry (IDs reject control characters), so no
    /// reader key can equal a desktop key or another reader's key even
    /// when session IDs and reader names both contain '@' or ':'.
    #[must_use]
    pub fn key(&self) -> String {
        let session = self.session.session().as_str();
        match &self.origin {
            DraftOrigin::Desktop => session.to_owned(),
            DraftOrigin::Reader(name) => {
                format!("\u{1f}{}:{name}:{session}", name.as_str().len())
            }
        }
    }

    /// Recalls an undispatched local queue entry into this reader's durable
    /// draft. The captured scope is independent of subsequent navigation.
    ///
    /// # Errors
    ///
    /// Returns [`runtime::RuntimeError`] if the runtime fails to recall the entry. A scope mismatch is reported as [`runtime::QueueRecallOutcome::Unavailable`] instead.
    pub async fn recall_local_queue_entry(
        &self,
        handle: &runtime::ServerHandle,
        target: identity::OperationTarget,
        id: u64,
        entry_revision: u64,
    ) -> Result<runtime::QueueRecallOutcome, runtime::RuntimeError> {
        if target.session() != self.session() {
            return Ok(runtime::QueueRecallOutcome::Unavailable(
                "the draft and queue belong to different sessions".into(),
            ));
        }
        handle
            .recall_local_queue(target, self.key(), id, entry_revision)
            .await
    }
}

/// The composer as it stood when a storage read began.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ComposerCapture {
    /// The session the composer was showing.
    pub session: SessionKey,
    /// Its edit generation.
    pub generation: u64,
    /// A fingerprint of its content.
    pub content: u64,
}

impl ComposerCapture {
    /// Captures a composer.
    #[must_use]
    pub fn new(session: SessionKey, generation: u64, content: &impl Hash) -> Self {
        Self {
            session,
            generation,
            content: fingerprint(content),
        }
    }
}

fn fingerprint(content: &impl Hash) -> u64 {
    let mut hasher = DefaultHasher::new();
    content.hash(&mut hasher);
    hasher.finish()
}

/// What to do with a stored draft once its read completes.
#[derive(Clone, Debug, PartialEq)]
pub enum Recovery {
    /// Load the unsent draft.
    Restore(DraftRecord),
    /// The transcript already shows this prompt; settle its record.
    AlreadyConfirmed(SubmissionRecord),
    /// Admission was never proven. Show it with a warning; never resend.
    RequiresReview(SubmissionRecord),
    /// The reader moved or typed while the read ran; leave the composer.
    KeepCurrent,
    /// Nothing is stored.
    Nothing,
}

impl Recovery {
    /// The attachments the reader must add again, by name.
    #[must_use]
    pub fn reattach(&self) -> Vec<&str> {
        let descriptors: &[AttachmentDescriptor] = match self {
            Self::Restore(draft) => &draft.attachments,
            Self::RequiresReview(submission) => &submission.attachments,
            _ => &[],
        };
        descriptors.iter().map(|item| item.name.as_str()).collect()
    }
}

/// What a storage read found for one scope.
#[derive(Clone, Debug, Default)]
pub struct StoredComposer {
    /// The unsent draft, if any.
    pub draft: Option<DraftRecord>,
    /// Unsettled submissions, oldest first.
    pub submissions: Vec<SubmissionRecord>,
}

/// Chooses what to put in a composer after a storage read.
///
/// * `captured` is the composer when the read began and `now` when it ended;
///   any difference (another session shown, an edit, other content) keeps
///   the composer as it is, so an edit made while recovery loads is not lost.
/// * `awaiting` lists the revisions whose requests are still running in this
///   process; those are not orphans.
/// * `confirmed` says whether the transcript shows a submission as admitted.
///
/// Unsent typing wins over an unconfirmed send.
pub fn decide_recovery(
    stored: StoredComposer,
    captured: &ComposerCapture,
    now: &ComposerCapture,
    composer_empty: ComposerContent,
    awaiting: &[u64],
    mut confirmed: impl FnMut(&SubmissionRecord) -> bool,
) -> Recovery {
    if captured != now || composer_empty == ComposerContent::HasText {
        return Recovery::KeepCurrent;
    }
    if let Some(draft) = stored.draft.filter(|draft| !draft.removed) {
        return Recovery::Restore(draft);
    }
    let Some(orphan) = stored
        .submissions
        .into_iter()
        .find(|submission| !awaiting.contains(&submission.revision))
    else {
        return Recovery::Nothing;
    };
    if confirmed(&orphan) {
        Recovery::AlreadyConfirmed(orphan)
    } else {
        Recovery::RequiresReview(orphan)
    }
}

/// Whether text that came back from an external editor may replace the
/// composer. It may only when the composer is exactly as it was handed out;
/// otherwise the text is kept aside for its own session, never applied to
/// another conversation.
#[must_use]
pub fn editor_result_applies(captured: &ComposerCapture, now: &ComposerCapture) -> bool {
    captured == now
}

#[cfg(test)]
mod tests;

/// Whether a session's loaded transcript shows `submission` as admitted: a
/// user message in that session with the same text, created no earlier
/// than the send itself. An item without a time never counts. Allowing a
/// clock-skew grace before the send would be unsafe: a repeated identical
/// prompt sent moments earlier satisfies text-and-window matching just as
/// well, and settling on it discards the review copy of a prompt the
/// server may never have admitted. Matching strictly costs a false
/// negative when the server clock trails this one, which lands in review
/// instead of being silently dropped.
#[must_use]
pub fn shown_in_transcript(
    session: &SessionKey,
    submission: &SubmissionRecord,
    items: &[std::sync::Arc<projection::TranscriptItem>],
) -> bool {
    items.iter().any(|item| {
        item.kind == projection::ItemKind::UserText
            && &item.session == session
            && !item.truncated
            && item.body.trim() == submission.text.trim()
            && item
                .created_ms
                .is_some_and(|created| created >= submission.updated_ms)
    })
}
