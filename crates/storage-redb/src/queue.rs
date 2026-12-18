//! The client-owned prompt queue of one session, for harnesses without a
//! server queue.
//!
//! Every transition runs inside one write transaction, so a dispatch claim and
//! an edit of the same entry cannot both succeed. An entry is marked
//! [`QueuedState::Submitting`] and committed before anything is sent: a crash
//! at any later point leaves an entry that is never sent again on its own.

use serde::Deserialize;
use serde::Serialize;

/// Durable result of transferring an entry to a reader's draft.
pub type QueueRecall = Result<(QueueRecord, crate::DraftRecord), QueueRefusal>;

/// Entries one session may hold that have not been delivered.
pub const QUEUE_LIMIT: usize = 20;
/// Bytes of text one queued prompt may hold.
pub const QUEUE_TEXT_LIMIT: usize = 256 * 1024;
/// File references one queued prompt may hold.
pub const QUEUE_FILE_LIMIT: usize = 16;
/// Delivered entries kept so history can be matched by identity.
const DELIVERED_KEPT: usize = 5;

/// A file referenced by location. Inline bytes are never queued.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct QueuedFile {
    /// A `file:` reference the harness resolves at dispatch.
    pub uri: String,
    /// Display name.
    #[serde(default)]
    pub name: Option<String>,
    /// Start, end and text of the `@` mention that produced it.
    #[serde(default)]
    pub mention: Option<(u64, u64, String)>,
}

/// Where one queued prompt stands.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum QueuedState {
    /// Not dispatched; it may be edited, moved or removed.
    Queued,
    /// Claimed for dispatch; the outcome is not yet known.
    Submitting,
    /// It may or may not have reached the harness. It is never sent again.
    Unknown,
    /// The harness refused it. Resuming or editing queues it again.
    Failed(String),
    /// The harness accepted it under this message identity.
    Delivered(String),
}

/// One queued prompt.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct QueuedPrompt {
    /// Identity within this queue; never reused.
    pub id: u64,
    /// Bumped by each edit.
    pub revision: u64,
    /// Dispatch state.
    pub state: QueuedState,
    /// Authored text.
    pub text: String,
    /// Referenced files.
    #[serde(default)]
    pub files: Vec<QueuedFile>,
}

/// Why nothing is dispatched until a person resumes.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum QueuePause {
    /// A turn failed or a prompt was refused.
    Failed,
    /// A turn was interrupted.
    Interrupted,
    /// A dispatch has no known outcome.
    Uncertain,
    /// Nobody has resumed it since the client started, reconnected or the
    /// account changed.
    NotResumed,
}

/// One session's queue.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct QueueRecord {
    /// Bumped by every committed change.
    pub revision: u64,
    /// The next entry identity.
    #[serde(default)]
    next: u64,
    /// Set while dispatch is stopped.
    pub paused: Option<QueuePause>,
    /// Entries in dispatch order, delivered ones first.
    pub entries: Vec<QueuedPrompt>,
}

/// How a claimed entry was answered.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueueSettlement {
    /// Accepted under this message identity.
    Delivered(String),
    /// Definitely not sent because a turn is running; it stays queued.
    Busy,
    /// Definitely refused.
    Refused(String),
    /// No known outcome.
    Unknown,
}

/// One transition.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueueChange {
    /// Append a prompt.
    Add {
        /// Authored text.
        text: String,
        /// Referenced files.
        files: Vec<QueuedFile>,
    },
    /// Replace the text of an undispatched entry.
    Edit {
        /// Entry.
        id: u64,
        /// Revision the person was editing.
        revision: u64,
        /// New text.
        text: String,
    },
    /// Drop an entry that is not being sent. Dropping an unknown entry records
    /// that the person reviewed it.
    Remove {
        /// Entry.
        id: u64,
        /// Revision the person saw.
        revision: u64,
    },
    /// Cancels an undelivered selection, retaining acknowledged history.
    CancelPending { id: u64, revision: u64 },
    /// Swap an undispatched entry with its undispatched neighbor.
    Move {
        /// Entry.
        id: u64,
        /// Towards the front.
        earlier: bool,
    },
    /// Swaps an entry only if the caller still sees the same queue order.
    MoveAtRevision {
        id: u64,
        queue_revision: u64,
        earlier: bool,
    },
    /// Clear the pause and queue refused entries again.
    Resume,
    /// Stop dispatching.
    Pause(QueuePause),
    /// Mark the front entry as being sent.
    Claim,
    /// Record the answer for a claimed entry.
    Settle {
        /// Entry.
        id: u64,
        /// Answer.
        settlement: QueueSettlement,
    },
    /// Turn claims left by an earlier run or connection into unknown ones.
    Recover,
}

/// Why a transition changed nothing.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum QueueRefusal {
    /// The queue is full.
    #[error("the queue is full")]
    Full,
    /// The prompt is empty or too large.
    #[error("the prompt is empty or too large to queue")]
    Size,
    /// A file is not a durable reference.
    #[error("only files referenced by path can be queued; attach other files when sending")]
    Attachment,
    /// The entry is gone, changed or already dispatched.
    #[error("that queued prompt changed or was already sent")]
    Stale,
    /// An unknown entry has to be reviewed first.
    #[error("check the history and remove the prompt with an unknown outcome first")]
    Unreviewed,
    /// Recall would replace a draft the reader already has.
    #[error("the reader already has a draft for this session")]
    DraftOccupied,
    /// An older recall must not replace a more recent draft removal.
    #[error("the reader's draft changed before recall")]
    DraftChanged,
}

impl QueueRecord {
    pub(crate) fn recall(&mut self, id: u64, revision: u64) -> Result<QueuedPrompt, QueueRefusal> {
        let index = self.position(id)?;
        let entry = &self.entries[index];
        if entry.revision != revision
            || !matches!(entry.state, QueuedState::Queued | QueuedState::Failed(_))
        {
            return Err(QueueRefusal::Stale);
        }
        let entry = self.entries.remove(index);
        self.revision += 1;
        if self.pending().next().is_none() {
            self.paused = None;
        }
        Ok(entry)
    }
    /// Entries not yet delivered, in order.
    pub fn pending(&self) -> impl Iterator<Item = &QueuedPrompt> {
        self.entries
            .iter()
            .filter(|entry| !matches!(entry.state, QueuedState::Delivered(_)))
    }

    /// The claimed entry, when one is being sent.
    #[must_use]
    pub fn claimed(&self) -> Option<&QueuedPrompt> {
        self.entries
            .iter()
            .find(|entry| entry.state == QueuedState::Submitting)
    }

    /// Applies one transition. A refusal leaves the record unchanged.
    ///
    /// # Errors
    ///
    /// Returns the [`QueueRefusal`] that rejects the change, such as a stale entry or an entry that is not queued. A refusal leaves the record unchanged.
    pub fn apply(&mut self, change: QueueChange) -> Result<(), QueueRefusal> {
        let before = self.clone();
        self.transition(change)?;
        if *self != before {
            self.revision += 1;
        }
        Ok(())
    }

    fn position(&self, id: u64) -> Result<usize, QueueRefusal> {
        self.entries
            .iter()
            .position(|entry| entry.id == id)
            .ok_or(QueueRefusal::Stale)
    }

    fn move_pending(&mut self, id: u64, earlier: bool) -> Result<(), QueueRefusal> {
        let index = self.position(id)?;
        let other = if earlier {
            index.checked_sub(1)
        } else {
            Some(index + 1)
        };
        let queued = |index: usize| {
            self.entries
                .get(index)
                .is_some_and(|entry| entry.state == QueuedState::Queued)
        };
        match other {
            Some(other) if queued(index) && queued(other) => {
                self.entries.swap(index, other);
                Ok(())
            }
            _ => Err(QueueRefusal::Stale),
        }
    }

    fn transition(&mut self, change: QueueChange) -> Result<(), QueueRefusal> {
        match change {
            QueueChange::Add { text, files } => {
                check_text(&text)?;
                if files.len() > QUEUE_FILE_LIMIT
                    || files.iter().any(|file| !file.uri.starts_with("file:"))
                {
                    return Err(QueueRefusal::Attachment);
                }
                if self.pending().count() >= QUEUE_LIMIT {
                    return Err(QueueRefusal::Full);
                }
                self.next += 1;
                self.entries.push(QueuedPrompt {
                    id: self.next,
                    revision: 1,
                    state: QueuedState::Queued,
                    text,
                    files,
                });
            }
            QueueChange::Edit { id, revision, text } => {
                check_text(&text)?;
                let index = self.position(id)?;
                let entry = &mut self.entries[index];
                let editable = matches!(entry.state, QueuedState::Queued | QueuedState::Failed(_));
                if entry.revision != revision || !editable {
                    return Err(QueueRefusal::Stale);
                }
                // Mention spans describe the old text.
                for file in &mut entry.files {
                    file.mention = None;
                }
                entry.text = text;
                entry.revision += 1;
                entry.state = QueuedState::Queued;
            }
            removal @ (QueueChange::Remove { id, revision }
            | QueueChange::CancelPending { id, revision }) => {
                let index = self.position(id)?;
                let entry = &self.entries[index];
                if entry.revision != revision
                    || entry.state == QueuedState::Submitting
                    || (matches!(removal, QueueChange::CancelPending { .. })
                        && matches!(entry.state, QueuedState::Delivered(_)))
                {
                    return Err(QueueRefusal::Stale);
                }
                self.entries.remove(index);
                if self.pending().next().is_none() {
                    self.paused = None;
                }
            }
            QueueChange::Move { id, earlier } => {
                self.move_pending(id, earlier)?;
            }
            QueueChange::MoveAtRevision {
                id,
                queue_revision,
                earlier,
            } => {
                if self.revision != queue_revision {
                    return Err(QueueRefusal::Stale);
                }
                self.move_pending(id, earlier)?;
            }
            QueueChange::Resume => {
                if self
                    .entries
                    .iter()
                    .any(|entry| entry.state == QueuedState::Unknown)
                {
                    return Err(QueueRefusal::Unreviewed);
                }
                for entry in &mut self.entries {
                    if matches!(entry.state, QueuedState::Failed(_)) {
                        entry.state = QueuedState::Queued;
                    }
                }
                self.paused = None;
            }
            QueueChange::Pause(reason) => {
                // An unknown outcome is the more important thing to say.
                if self.pending().next().is_some() && self.paused != Some(QueuePause::Uncertain) {
                    self.paused = Some(reason);
                }
            }
            QueueChange::Claim => {
                if self.paused.is_some() {
                    return Ok(());
                }
                if let Some(entry) = self
                    .entries
                    .iter_mut()
                    .find(|entry| !matches!(entry.state, QueuedState::Delivered(_)))
                {
                    if entry.state == QueuedState::Queued {
                        entry.state = QueuedState::Submitting;
                    }
                }
            }
            QueueChange::Settle { id, settlement } => {
                let index = self.position(id)?;
                if self.entries[index].state != QueuedState::Submitting {
                    return Err(QueueRefusal::Stale);
                }
                match settlement {
                    QueueSettlement::Delivered(message) => {
                        let entry = &mut self.entries[index];
                        entry.state = QueuedState::Delivered(message);
                        entry.text.clear();
                        entry.files.clear();
                        self.trim_delivered();
                    }
                    QueueSettlement::Busy => self.entries[index].state = QueuedState::Queued,
                    QueueSettlement::Refused(reason) => {
                        self.entries[index].state = QueuedState::Failed(reason);
                        self.paused = Some(QueuePause::Failed);
                    }
                    QueueSettlement::Unknown => {
                        self.entries[index].state = QueuedState::Unknown;
                        self.paused = Some(QueuePause::Uncertain);
                    }
                }
            }
            QueueChange::Recover => {
                for entry in &mut self.entries {
                    if entry.state == QueuedState::Submitting {
                        entry.state = QueuedState::Unknown;
                        self.paused = Some(QueuePause::Uncertain);
                    }
                }
            }
        }
        Ok(())
    }

    fn trim_delivered(&mut self) {
        let delivered = self.entries.len() - self.pending().count();
        let mut excess = delivered.saturating_sub(DELIVERED_KEPT);
        self.entries.retain(|entry| {
            let drop = excess > 0 && matches!(entry.state, QueuedState::Delivered(_));
            excess -= usize::from(drop);
            !drop
        });
    }
}

fn check_text(text: &str) -> Result<(), QueueRefusal> {
    if text.trim().is_empty() || text.len() > QUEUE_TEXT_LIMIT {
        return Err(QueueRefusal::Size);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn add(queue: &mut QueueRecord, text: &str) {
        queue
            .apply(QueueChange::Add {
                text: text.into(),
                files: Vec::new(),
            })
            .unwrap();
    }

    #[test]
    fn cancel_from_a_queued_selection_never_erases_a_settled_delivery() {
        let mut queue = QueueRecord::default();
        add(&mut queue, "prompt");
        let selection = queue.entries[0].clone();
        queue
            .apply(QueueChange::Claim)
            .expect("claim pending entry");
        queue
            .apply(QueueChange::Settle {
                id: selection.id,
                settlement: QueueSettlement::Delivered("message".into()),
            })
            .expect("record canonical delivery");
        assert_eq!(
            queue.apply(QueueChange::CancelPending {
                id: selection.id,
                revision: selection.revision,
            }),
            Err(QueueRefusal::Stale)
        );
        assert!(matches!(queue.entries[0].state, QueuedState::Delivered(_)));
    }

    #[test]
    fn a_stale_reorder_cannot_move_a_prompt_past_a_different_neighbor() {
        let mut queue = QueueRecord::default();
        add(&mut queue, "first");
        add(&mut queue, "second");
        add(&mut queue, "third");
        let seen = queue.revision;
        let id = queue.entries[1].id;
        queue
            .apply(QueueChange::Move { id, earlier: true })
            .expect("another reader reorders the queue");
        let before = queue.clone();
        assert_eq!(
            queue.apply(QueueChange::MoveAtRevision {
                id,
                queue_revision: seen,
                earlier: false,
            }),
            Err(QueueRefusal::Stale)
        );
        assert_eq!(queue, before);
        queue
            .apply(QueueChange::MoveAtRevision {
                id,
                queue_revision: before.revision,
                earlier: false,
            })
            .expect("the current queue can be reordered");
        assert_eq!(queue.entries[1].id, id);
    }

    #[test]
    fn a_claimed_entry_cannot_be_edited_or_removed() {
        let mut queue = QueueRecord::default();
        add(&mut queue, "same");
        add(&mut queue, "same");
        queue.apply(QueueChange::Claim).unwrap();
        let claimed = queue.claimed().unwrap().clone();
        assert_eq!(
            queue.apply(QueueChange::Edit {
                id: claimed.id,
                revision: claimed.revision,
                text: "late".into()
            }),
            Err(QueueRefusal::Stale)
        );
        assert_eq!(
            queue.apply(QueueChange::Remove {
                id: claimed.id,
                revision: claimed.revision
            }),
            Err(QueueRefusal::Stale)
        );
        // Only one entry is ever claimed, even among identical prompts.
        queue.apply(QueueChange::Claim).unwrap();
        assert_eq!(queue.pending().count(), 2);
        assert_eq!(queue.claimed().unwrap().id, claimed.id);
    }

    #[test]
    fn an_unknown_dispatch_is_never_claimed_again() {
        let mut queue = QueueRecord::default();
        add(&mut queue, "one");
        add(&mut queue, "two");
        queue.apply(QueueChange::Claim).unwrap();
        queue.apply(QueueChange::Recover).unwrap();
        assert_eq!(queue.paused, Some(QueuePause::Uncertain));
        assert_eq!(
            queue.apply(QueueChange::Resume),
            Err(QueueRefusal::Unreviewed)
        );
        queue.apply(QueueChange::Claim).unwrap();
        assert!(queue.claimed().is_none());
        queue
            .apply(QueueChange::Remove { id: 1, revision: 1 })
            .unwrap();
        queue.apply(QueueChange::Resume).unwrap();
        queue.apply(QueueChange::Claim).unwrap();
        assert_eq!(queue.claimed().unwrap().id, 2);
    }

    #[test]
    fn limits_and_inline_files_are_refused() {
        let mut queue = QueueRecord::default();
        let inline = QueueChange::Add {
            text: "x".into(),
            files: vec![QueuedFile {
                uri: "data:text/plain,secret".into(),
                name: None,
                mention: None,
            }],
        };
        assert_eq!(queue.apply(inline), Err(QueueRefusal::Attachment));
        for _ in 0..QUEUE_LIMIT {
            add(&mut queue, "x");
        }
        assert_eq!(
            queue.apply(QueueChange::Add {
                text: "x".into(),
                files: Vec::new()
            }),
            Err(QueueRefusal::Full)
        );
    }
}
