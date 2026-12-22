//! Compaction requests and what the server has proved about them.
//!
//! An accepted request is only a durable inbox item. Running, completed and
//! failed are reported separately by events or by canonical messages, and a
//! gap that hides them leaves the state unknown rather than assumed.

use std::collections::HashMap;

use harness_api::BackendError;
use harness_api::CompactionStatus;
use harness_api::Connection;
use harness_api::EntryContent;
use harness_api::ErrorKind;
use harness_api::HistoryRecord;
use harness_api::InboxCompaction;
use harness_api::ServerChange;
use identity::ConnectionEpoch;
use identity::MessageId;
use identity::MessageKey;
use identity::OperationTarget;
use identity::SessionKey;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use super::requests::CallerSettlement;
use super::Actor;
use super::Completion;
use super::Input;
use crate::commands::CommandOutcome;
use crate::snapshot::CompactionPhase;

#[derive(Clone, Debug)]
struct Tracked {
    phase: CompactionPhase,
    /// The inbox item, once the server named it. Its message reuses the id.
    input: Option<MessageId>,
    /// The request that asked for this compaction, while its outcome is
    /// still only `Requested`, so a dead task can be reaped by identity.
    request: Option<super::RequestId>,
    /// Summary text streamed while this compaction runs. It is progress only,
    /// bounded to its newest bytes, and it resets whenever the phase changes.
    progress: String,
}

/// Newest summary bytes kept for one running compaction.
const MAX_PROGRESS_BYTES: usize = 16 * 1024;

/// Drops the oldest bytes so `progress` fits [`MAX_PROGRESS_BYTES`], moving
/// forward to a char boundary so the tail stays valid UTF-8.
fn keep_newest_progress(progress: &mut String) {
    if progress.len() <= MAX_PROGRESS_BYTES {
        return;
    }
    let mut start = progress.len() - MAX_PROGRESS_BYTES;
    while !progress.is_char_boundary(start) {
        start += 1;
    }
    progress.drain(..start);
}

/// The latest compaction known for each session.
#[derive(Debug, Default)]
pub(super) struct Compactions {
    sessions: HashMap<SessionKey, Tracked>,
}

impl Compactions {
    pub(super) fn phase(&self, session: &SessionKey) -> Option<CompactionPhase> {
        self.sessions
            .get(session)
            .map(|tracked| tracked.phase.clone())
    }

    pub(super) fn forget(&mut self, session: &SessionKey) {
        self.sessions.remove(session);
    }

    /// Appends streamed summary text to the session's running compaction.
    /// Progress for a compaction the server has not reported yet starts it as
    /// running. Progress after an outcome is stale and changes nothing. Returns
    /// whether a compaction was started, which changes the published phase.
    pub(super) fn append_progress(&mut self, session: SessionKey, text: &str) -> bool {
        match self.sessions.get_mut(&session) {
            Some(tracked) if tracked.phase == CompactionPhase::Running => {
                tracked.progress.push_str(text);
                keep_newest_progress(&mut tracked.progress);
                false
            }
            Some(_) => false,
            None => {
                let mut progress = text.to_owned();
                keep_newest_progress(&mut progress);
                self.sessions.insert(
                    session,
                    Tracked {
                        phase: CompactionPhase::Running,
                        input: None,
                        request: None,
                        progress,
                    },
                );
                true
            }
        }
    }

    #[cfg(test)]
    fn progress(&self, session: &SessionKey) -> Option<&str> {
        self.sessions
            .get(session)
            .map(|tracked| tracked.progress.as_str())
    }

    fn outstanding(&self, session: &SessionKey) -> bool {
        matches!(
            self.phase(session),
            Some(CompactionPhase::Requested | CompactionPhase::Running)
        )
    }

    fn set(&mut self, session: SessionKey, phase: CompactionPhase, input: Option<MessageId>) {
        let Some(existing) = self.sessions.get(&session) else {
            self.sessions.insert(
                session,
                Tracked {
                    phase,
                    input,
                    request: None,
                    progress: String::new(),
                },
            );
            return;
        };
        let input = input.or_else(|| existing.input.clone());
        let request = (phase == CompactionPhase::Requested)
            .then_some(existing.request)
            .flatten();
        let progress = if existing.phase == phase {
            existing.progress.clone()
        } else {
            String::new()
        };
        self.sessions.insert(
            session,
            Tracked {
                phase,
                input,
                request,
                progress,
            },
        );
    }

    /// A turn ending while a compaction still reads as running means its
    /// outcome was missed. Move it to unknown so a fresh request is admitted,
    /// and return the input the evidence read should look for.
    fn settle_running_after_idle(&mut self, session: &SessionKey) -> Option<Option<MessageId>> {
        let tracked = self.sessions.get_mut(session)?;
        if tracked.phase != CompactionPhase::Running {
            return None;
        }
        tracked.phase = CompactionPhase::Unknown;
        tracked.request = None;
        tracked.progress.clear();
        Some(tracked.input.clone())
    }

    fn begin_request(&mut self, session: SessionKey, request: super::RequestId) {
        self.sessions.insert(
            session,
            Tracked {
                phase: CompactionPhase::Requested,
                input: None,
                request: Some(request),
                progress: String::new(),
            },
        );
    }

    /// Moves a dead task's still-`Requested` compaction to `Unknown`, where
    /// the evidence read can resolve it.
    pub(super) fn reap_request(&mut self, request: super::RequestId) -> bool {
        let mut reaped = false;
        for tracked in self.sessions.values_mut() {
            if tracked.request == Some(request) && tracked.phase == CompactionPhase::Requested {
                tracked.phase = CompactionPhase::Unknown;
                tracked.request = None;
                reaped = true;
            }
        }
        reaped
    }

    /// Whether the tracked request still owns this session. A completion
    /// from a request an event has superseded must not mutate state.
    fn names(&self, session: &SessionKey, request: super::RequestId) -> bool {
        self.sessions
            .get(session)
            .is_some_and(|tracked| tracked.request == Some(request))
    }

    /// Whether the request is still waiting for its acknowledgement, with no
    /// event having reported anything newer.
    fn awaiting_acknowledgement(&self, session: &SessionKey) -> bool {
        self.sessions.get(session).is_some_and(|tracked| {
            tracked.input.is_none() && tracked.phase == CompactionPhase::Requested
        })
    }

    /// A new connection cannot have seen what happened in between.
    fn lose_sight(&mut self) -> Vec<(SessionKey, Option<MessageId>)> {
        let mut unsettled = Vec::new();
        for (session, tracked) in &mut self.sessions {
            if matches!(
                tracked.phase,
                CompactionPhase::Requested | CompactionPhase::Running | CompactionPhase::Unknown
            ) {
                tracked.phase = CompactionPhase::Unknown;
                unsettled.push((session.clone(), tracked.input.clone()));
            }
        }
        unsettled
    }
}

/// What a re-read of one session proved.
pub(super) enum CompactionEvidence {
    /// Still waiting in the inbox.
    Pending(MessageId),
    /// The request's own message and its status.
    Recorded(CompactionStatus, Option<String>),
    /// Nothing names the request.
    Absent,
}

async fn read_evidence(
    client: &dyn Connection,
    session: &SessionKey,
    input: Option<MessageId>,
) -> Result<CompactionEvidence, BackendError> {
    let pending = client.inbox().pending_compactions(session).await?;
    if let Some(item) = pending
        .iter()
        .find(|item| input.as_ref().is_none_or(|input| &item.id == input))
    {
        return Ok(CompactionEvidence::Pending(item.id.clone()));
    }
    let Some(input) = input else {
        return Ok(CompactionEvidence::Absent);
    };
    match client
        .message(&MessageKey::new(session.clone(), input))
        .await
    {
        Ok(HistoryRecord::Entry(entry)) => Ok(match entry.content {
            EntryContent::Compaction(compaction) => CompactionEvidence::Recorded(
                compaction.status,
                compaction.error.map(|error| error.message),
            ),
            _ => CompactionEvidence::Absent,
        }),
        Ok(HistoryRecord::Diagnostic(_)) => Ok(CompactionEvidence::Absent),
        Err(error) if error.kind == ErrorKind::NotFound || error.status == Some(404) => {
            Ok(CompactionEvidence::Absent)
        }
        Err(error) => Err(error),
    }
}

impl Actor {
    pub(super) fn compact(
        &mut self,
        target: OperationTarget,
        completion: oneshot::Sender<CommandOutcome>,
    ) {
        if let Some(block) = self.feature_block(&target, harness_api::Feature::Compaction) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::Stale {
                reason: block.message().to_owned(),
            }));
            return;
        }
        let session = target.session().clone();
        if self.compactions.outstanding(&session) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::NotAdmitted {
                reason: "A compaction is already pending or running.".into(),
            }));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::Rejected {
                reason: "offline; compaction was not requested".into(),
            }));
            return;
        };
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::LocalOverload {
                reason: "the local control queue is full; compaction was not requested".into(),
            }));
            return;
        };
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            CommandOutcome::NotAdmitted {
                reason: "compaction was cancelled before dispatch".into(),
            },
            CommandOutcome::Unknown {
                reason: "connection changed before the compaction request was known".into(),
            },
        );
        self.compactions.begin_request(session.clone(), id);
        self.spawn_scenario_request(id, slot, async move {
            // The inbox, not local memory, says whether one already waits:
            // another client may have asked.
            let result =
                match super::bounded_request(client.inbox().pending_compactions(&session)).await {
                    Ok(pending) if !pending.is_empty() => Ok(CompactionRequest::AlreadyPending(
                        pending.into_iter().next().map(|item| item.id),
                    )),
                    Ok(_) => {
                        settle.mark_dispatched();
                        super::bounded_request(client.inbox().compact(&target))
                            .await
                            .map(CompactionRequest::Queued)
                    }
                    // The read failed, so nothing was sent.
                    Err(error) => Ok(CompactionRequest::NotSent(error.message)),
                };
            Completion::Compact {
                request: id,
                epoch,
                session,
                completion: settle.take_sender(),
                result,
            }
        });
        self.publish();
    }

    pub(super) async fn complete_compact(
        &mut self,
        completion: Completion,
        inputs: &mut mpsc::Receiver<Input>,
    ) {
        let Completion::Compact {
            request,
            epoch,
            session,
            completion,
            result,
        } = completion
        else {
            unreachable!("complete_compact received another completion");
        };
        let awaiting = self.compactions.awaiting_acknowledgement(&session);
        let current = self.compactions.names(&session, request);
        let mut reconcile = false;
        let outcome = if epoch != self.connection.epoch {
            CommandOutcome::Unknown {
                reason: "connection changed before the compaction request was known".into(),
            }
        } else {
            match result {
                Ok(CompactionRequest::Queued(item)) => {
                    if awaiting {
                        self.compactions.set(
                            session.clone(),
                            CompactionPhase::Requested,
                            Some(item.id),
                        );
                    }
                    CommandOutcome::Succeeded
                }
                Ok(CompactionRequest::AlreadyPending(input)) => {
                    if awaiting {
                        self.compactions
                            .set(session.clone(), CompactionPhase::Requested, input);
                    }
                    CommandOutcome::NotAdmitted {
                        reason: "A compaction is already pending.".into(),
                    }
                }
                Ok(CompactionRequest::NotSent(reason)) => {
                    if current {
                        self.compactions.forget(&session);
                    }
                    CommandOutcome::NotAdmitted { reason }
                }
                Err(error) if error.kind.admission_unknown() => {
                    if awaiting {
                        self.compactions
                            .set(session.clone(), CompactionPhase::Unknown, None);
                        reconcile = true;
                    }
                    CommandOutcome::Unknown {
                        reason: format!(
                            "compaction request result is unknown ({}); not resending",
                            error.message
                        ),
                    }
                }
                Err(error) => {
                    if current {
                        self.compactions.forget(&session);
                    }
                    CommandOutcome::Rejected {
                        reason: error.message,
                    }
                }
            }
        };
        if reconcile {
            // Re-reading includes this compaction.
            self.refresh(inputs).await;
        }
        self.publish();
        // The requester may have stopped waiting; a lost reply is not an error.
        drop(completion.send(outcome));
    }

    /// Applies a `session.compaction.*` or inbox cancellation event.
    pub(super) async fn apply_compaction_event(
        &mut self,
        event: &ServerChange,
        inputs: &mut mpsc::Receiver<Input>,
    ) {
        let server = self.config.server;
        let key = |session: &identity::SessionId| SessionKey::new(server, session.clone());
        let (session, phase, input) = match event {
            ServerChange::CompactionStarted { session, input } => {
                (key(session), CompactionPhase::Running, input.clone())
            }
            ServerChange::CompactionEnded { session } => {
                (key(session), CompactionPhase::Completed, None)
            }
            ServerChange::CompactionFailed {
                session,
                reason,
                input,
            } => (
                key(session),
                CompactionPhase::Failed {
                    reason: reason.clone(),
                },
                input.clone(),
            ),
            ServerChange::InboxCancelled {
                session,
                input: cancelled,
            } => {
                let session = key(session);
                if self
                    .compactions
                    .sessions
                    .get(&session)
                    .is_some_and(|tracked| tracked.input.as_ref() == Some(cancelled))
                {
                    self.compactions.forget(&session);
                    self.publish();
                }
                return;
            }
            _ => return,
        };
        self.compactions.set(session.clone(), phase, input);
        self.publish();
        // The events carry no message identity, so the transcript is re-read.
        if self.sessions.active_key.as_ref() == Some(&session) {
            self.reload_active(inputs).await;
        }
    }

    /// Re-reads every compaction whose outcome a connection gap may hide.
    pub(super) fn reconcile_compactions(&mut self) {
        if !self.supports(harness_api::Feature::Compaction) {
            return;
        }
        for (session, input) in self.compactions.lose_sight() {
            self.request_compaction_evidence(session, input);
        }
    }

    /// A finished turn cannot still be compacting: if the phase still reads
    /// Running, its outcome was missed, so mark it unknown and re-read.
    pub(super) fn settle_compaction_after_idle(&mut self, session: &SessionKey) {
        let Some(input) = self.compactions.settle_running_after_idle(session) else {
            return;
        };
        self.publish();
        self.request_compaction_evidence(session.clone(), input);
    }

    fn request_compaction_evidence(&mut self, session: SessionKey, input: Option<MessageId>) {
        let Some(client) = self.connection.client.clone() else {
            return;
        };
        let epoch: ConnectionEpoch = self.connection.epoch;
        let id = self.next_request();
        self.spawn_bulk_request(id, async move {
            let result =
                super::bounded_request(read_evidence(client.as_ref(), &session, input)).await;
            Completion::CompactionEvidence {
                epoch,
                session,
                result,
            }
        });
    }

    pub(super) fn complete_compaction_evidence(&mut self, completion: Completion) {
        let Completion::CompactionEvidence {
            epoch,
            session,
            result,
        } = completion
        else {
            unreachable!("complete_compaction_evidence received another completion");
        };
        // Only an unknown state is resolved here: a live event that arrived
        // first is newer than this read.
        if epoch != self.connection.epoch
            || self.compactions.phase(&session) != Some(CompactionPhase::Unknown)
        {
            return;
        }
        match result {
            Ok(CompactionEvidence::Pending(input)) => {
                self.compactions
                    .set(session, CompactionPhase::Requested, Some(input));
            }
            Ok(CompactionEvidence::Recorded(status, reason)) => {
                let phase = match status {
                    CompactionStatus::Running => CompactionPhase::Running,
                    CompactionStatus::Completed => CompactionPhase::Completed,
                    CompactionStatus::Failed => CompactionPhase::Failed {
                        reason: reason.unwrap_or_else(|| "the server gave no reason".into()),
                    },
                    CompactionStatus::Unknown => CompactionPhase::Unknown,
                };
                self.compactions.set(session, phase, None);
            }
            Ok(CompactionEvidence::Absent) => {
                self.compactions.forget(&session);
            }
            Err(error) => self.connection.last_error = Some(error.message),
        }
        self.publish();
    }
}

/// How one request attempt ended.
pub(super) enum CompactionRequest {
    Queued(InboxCompaction),
    AlreadyPending(Option<MessageId>),
    NotSent(String),
}

#[cfg(test)]
mod tests {
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use identity::MessageId;

    use super::{Compactions, MAX_PROGRESS_BYTES};
    use crate::snapshot::CompactionPhase;

    #[test]
    fn compaction_progress_is_kept_bounded_and_reset_by_the_outcome() {
        let key = SessionKey::new(
            ServerId::new(),
            SessionId::try_new("ses_progress").expect("session id"),
        );
        let mut compactions = Compactions::default();
        assert!(compactions.append_progress(key.clone(), "summ"));
        assert!(!compactions.append_progress(key.clone(), "ary"));
        assert_eq!(compactions.progress(&key), Some("summary"));
        let long = "x".repeat(MAX_PROGRESS_BYTES * 2);
        compactions.append_progress(key.clone(), &long);
        assert_eq!(
            compactions.progress(&key).map(str::len),
            Some(MAX_PROGRESS_BYTES)
        );
        compactions.set(key.clone(), CompactionPhase::Completed, None);
        assert_eq!(compactions.progress(&key), Some(""));
        // Progress after the outcome is stale: nothing is stored.
        assert!(!compactions.append_progress(key.clone(), "late"));
        assert_eq!(compactions.progress(&key), Some(""));
    }

    #[test]
    fn a_running_compaction_settles_to_unknown_when_the_turn_ends() {
        let key = SessionKey::new(
            ServerId::new(),
            SessionId::try_new("ses_idle_running").expect("session id"),
        );
        let input = MessageId::try_new("msg_compaction").expect("message id");
        let mut compactions = Compactions::default();
        compactions.set(key.clone(), CompactionPhase::Running, Some(input.clone()));
        assert!(compactions.outstanding(&key));
        assert_eq!(
            compactions.settle_running_after_idle(&key),
            Some(Some(input))
        );
        assert_eq!(compactions.phase(&key), Some(CompactionPhase::Unknown));
        // Unknown is not outstanding, so a new compaction request is admitted.
        assert!(!compactions.outstanding(&key));
    }

    #[test]
    fn a_requested_compaction_stays_outstanding_when_the_turn_ends() {
        let key = SessionKey::new(
            ServerId::new(),
            SessionId::try_new("ses_idle_requested").expect("session id"),
        );
        let request = super::super::requests::RequestId(9);
        let mut compactions = Compactions::default();
        compactions.begin_request(key.clone(), request);
        assert_eq!(compactions.settle_running_after_idle(&key), None);
        assert_eq!(compactions.phase(&key), Some(CompactionPhase::Requested));
        assert!(compactions.outstanding(&key));
    }

    #[test]
    fn only_the_named_request_owns_the_session_until_an_event_supersedes_it() {
        let server = ServerId::new();
        let key = SessionKey::new(
            server,
            SessionId::try_new("ses_compact").expect("session id"),
        );
        let request = super::super::requests::RequestId(7);
        let mut compactions = Compactions::default();
        compactions.begin_request(key.clone(), request);
        assert!(compactions.names(&key, request));
        assert!(!compactions.names(&key, super::super::requests::RequestId(3)));
        // A CompactionStarted event supersedes the request: its late
        // completion must no longer be treated as current.
        compactions.set(key.clone(), CompactionPhase::Running, None);
        assert!(!compactions.names(&key, request));
        assert_eq!(compactions.phase(&key), Some(CompactionPhase::Running));
    }
}
