//! Qualified projection and actions for the two prompt queue authorities.

use harness_api::Delivery;
use harness_api::Feature;
use identity::MessageId;
use identity::OperationTarget;
use identity::SessionKey;
use storage_redb::QueuePause;
use storage_redb::QueuedState;

use crate::snapshot::Capability;
use crate::ClientQueue;
use crate::InboxMutationOutcome;
use crate::InboxOutcome;
use crate::QueueRecallOutcome;
use crate::QueueRequest;
use crate::RuntimeError;
use crate::ServerHandle;

/// Which system owns the queued entries.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueueAuthority {
    ServerInbox,
    DurableLocal,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum EntryId {
    Inbox(MessageId),
    Local {
        id: u64,
        revision: u64,
        queue_revision: u64,
    },
}

/// A queue entry captured against a session, connection and binding.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueueEntryTarget {
    session: OperationTarget,
    entry: EntryId,
}

impl QueueEntryTarget {
    /// The session that owns the entry.
    #[must_use]
    pub const fn owner(&self) -> &SessionKey {
        self.session.session()
    }

    /// Which authority can act on the entry.
    #[must_use]
    pub const fn authority(&self) -> QueueAuthority {
        match self.entry {
            EntryId::Inbox(_) => QueueAuthority::ServerInbox,
            EntryId::Local { .. } => QueueAuthority::DurableLocal,
        }
    }
}

/// What the authority knows about this entry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueueEntryState {
    Queued,
    Dispatching,
    Paused(QueuePause),
    Unknown,
    Failed(String),
    Settled,
}

/// Actions listed on an entry when the queue was read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueueActionKind {
    Cancel,
    Edit,
    Recall,
    MoveEarlier,
    MoveLater,
    Steer,
    Queue,
}

/// One presentation-ready entry, with a captured action target.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueueEntry {
    pub target: QueueEntryTarget,
    pub state: QueueEntryState,
    pub text: String,
    pub attachments: Vec<Option<String>>,
    pub delivery: Delivery,
    pub allowed_actions: Vec<QueueActionKind>,
}

/// Result of reading the queue for one exact session.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PromptQueueRead {
    Loaded {
        authority: QueueAuthority,
        entries: Vec<QueueEntry>,
        paused: Option<QueuePause>,
    },
    Loading,
    Unavailable(String),
}

/// An explicit mutation of one captured entry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueueEntryAction {
    Cancel,
    Edit(String),
    Recall { draft_scope: String },
    MoveEarlier,
    MoveLater,
    SetDelivery(Delivery),
}

/// The existing authority-specific settlement behind a shared entry action.
#[derive(Debug)]
pub enum QueueActionOutcome {
    Inbox(InboxMutationOutcome),
    Local(Result<(), String>),
    Recalled(QueueRecallOutcome),
    Unsupported,
}

impl ServerHandle {
    /// Reads just the authority selected by the connected harness.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn read_prompt_queue(
        &self,
        target: OperationTarget,
    ) -> Result<PromptQueueRead, RuntimeError> {
        if self.snapshot().capabilities.state(Feature::Inbox) == Capability::Unsupported {
            return Ok(
                match self.queue(target.clone(), QueueRequest::Read).await? {
                    Ok(queue) => local_queue(&target, &queue),
                    Err(reason) => PromptQueueRead::Unavailable(reason),
                },
            );
        }
        Ok(match self.load_inbox(target.clone()).await? {
            InboxOutcome::Loaded { items } => {
                if items
                    .iter()
                    .any(|item| &item.session_id != target.session().session())
                {
                    return Ok(PromptQueueRead::Unavailable(
                        "the inbox contained a prompt from another session".into(),
                    ));
                }
                PromptQueueRead::Loaded {
                    authority: QueueAuthority::ServerInbox,
                    entries: items
                        .into_iter()
                        .map(|item| QueueEntry {
                            target: QueueEntryTarget {
                                session: target.clone(),
                                entry: EntryId::Inbox(item.id),
                            },
                            state: QueueEntryState::Queued,
                            text: item.payload.text,
                            attachments: item
                                .payload
                                .files
                                .into_iter()
                                .map(|file| file.name)
                                .collect(),
                            delivery: item.delivery,
                            allowed_actions: vec![
                                QueueActionKind::Cancel,
                                match item.delivery {
                                    Delivery::Queue => QueueActionKind::Steer,
                                    Delivery::Steer => QueueActionKind::Queue,
                                },
                            ],
                        })
                        .collect(),
                    paused: None,
                }
            }
            InboxOutcome::Loading => PromptQueueRead::Loading,
            InboxOutcome::Unavailable { reason } => PromptQueueRead::Unavailable(reason),
        })
    }

    /// Applies a captured operation to its own authority and session.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::SupervisorStopped`] if the supervisor stops before it accepts the command or before it replies.
    pub async fn act_on_prompt_queue(
        &self,
        target: QueueEntryTarget,
        action: QueueEntryAction,
    ) -> Result<QueueActionOutcome, RuntimeError> {
        let session = target.session;
        let request = match (target.entry, action) {
            (EntryId::Inbox(id), QueueEntryAction::Cancel) => {
                return self
                    .cancel_inbox(session, id)
                    .await
                    .map(QueueActionOutcome::Inbox);
            }
            (EntryId::Inbox(id), QueueEntryAction::SetDelivery(delivery)) => {
                return self
                    .update_inbox_delivery(session, id, delivery)
                    .await
                    .map(QueueActionOutcome::Inbox);
            }
            (EntryId::Local { id, revision, .. }, QueueEntryAction::Cancel) => {
                QueueRequest::CancelPending { id, revision }
            }
            (EntryId::Local { id, revision, .. }, QueueEntryAction::Edit(text)) => {
                QueueRequest::Edit { id, revision, text }
            }
            (EntryId::Local { id, revision, .. }, QueueEntryAction::Recall { draft_scope }) => {
                return self
                    .recall_local_queue(session, draft_scope, id, revision)
                    .await
                    .map(QueueActionOutcome::Recalled);
            }
            (
                EntryId::Local {
                    id, queue_revision, ..
                },
                action @ (QueueEntryAction::MoveEarlier | QueueEntryAction::MoveLater),
            ) => QueueRequest::MoveAtRevision {
                id,
                queue_revision,
                earlier: action == QueueEntryAction::MoveEarlier,
            },
            _ => return Ok(QueueActionOutcome::Unsupported),
        };
        Ok(QueueActionOutcome::Local(
            self.queue(session, request).await?.map(|_| ()),
        ))
    }
}

fn local_queue(target: &OperationTarget, queue: &ClientQueue) -> PromptQueueRead {
    let queued_at = |index: usize| {
        queue
            .record
            .entries
            .get(index)
            .is_some_and(|entry| entry.state == QueuedState::Queued)
    };
    let entries = queue
        .record
        .entries
        .iter()
        .enumerate()
        .map(|(index, entry)| {
            let mut allowed_actions = Vec::new();
            let state = match &entry.state {
                QueuedState::Queued => {
                    allowed_actions.extend([
                        QueueActionKind::Cancel,
                        QueueActionKind::Edit,
                        QueueActionKind::Recall,
                    ]);
                    if index.checked_sub(1).is_some_and(queued_at) {
                        allowed_actions.push(QueueActionKind::MoveEarlier);
                    }
                    if queued_at(index + 1) {
                        allowed_actions.push(QueueActionKind::MoveLater);
                    }
                    queue
                        .paused
                        .map_or(QueueEntryState::Queued, QueueEntryState::Paused)
                }
                QueuedState::Submitting => QueueEntryState::Dispatching,
                QueuedState::Failed(reason) => {
                    allowed_actions.extend([
                        QueueActionKind::Cancel,
                        QueueActionKind::Edit,
                        QueueActionKind::Recall,
                    ]);
                    QueueEntryState::Failed(reason.clone())
                }
                QueuedState::Unknown => {
                    allowed_actions.push(QueueActionKind::Cancel);
                    QueueEntryState::Unknown
                }
                QueuedState::Delivered(_) => QueueEntryState::Settled,
            };
            QueueEntry {
                target: QueueEntryTarget {
                    session: target.clone(),
                    entry: EntryId::Local {
                        id: entry.id,
                        revision: entry.revision,
                        queue_revision: queue.record.revision,
                    },
                },
                state,
                text: entry.text.clone(),
                attachments: entry.files.iter().map(|file| file.name.clone()).collect(),
                delivery: Delivery::Queue,
                allowed_actions,
            }
        })
        .collect();
    PromptQueueRead::Loaded {
        authority: QueueAuthority::DurableLocal,
        entries,
        paused: queue.paused,
    }
}
