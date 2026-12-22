//! Staged reverts: stage, commit and clear.
//!
//! `stage` is a mutation: the server restores files before anything is
//! committed. A request whose result is unknown is never sent again; the
//! session is re-read instead, and further steps stay blocked until a read
//! has shown what the server holds.

use std::collections::HashMap;

use harness_api::BackendError;
use harness_api::RevertState;
use identity::ConnectionEpoch;
use identity::OperationTarget;
use identity::SessionKey;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use super::requests::CallerSettlement;
use super::Actor;
use super::Completion;
use super::Input;
use crate::commands::CommandOutcome;
use crate::commands::RevertAction;
use crate::commands::RevertOutcome;
use crate::snapshot::RevertPhase;
use crate::snapshot::SessionActivity;

/// One session's revert phase and the request carrying it, when in flight.
#[derive(Debug)]
struct RevertEntry {
    phase: RevertPhase,
    request: Option<super::RequestId>,
}

/// Requests in flight or needing attention, by session.
#[derive(Debug, Default)]
pub(super) struct Reverts {
    sessions: HashMap<SessionKey, RevertEntry>,
}

impl Reverts {
    pub(super) fn phase(&self, session: &SessionKey) -> Option<RevertPhase> {
        self.sessions.get(session).map(|entry| entry.phase.clone())
    }

    pub(super) fn forget(&mut self, session: &SessionKey) {
        self.sessions.remove(session);
    }

    /// Whether the entry for this session still names the given request.
    /// A completion that fails this check is stale: a newer step owns the
    /// session, and the stale result must not mutate its state.
    fn names(&self, session: &SessionKey, request: super::RequestId) -> bool {
        self.sessions
            .get(session)
            .is_some_and(|entry| entry.request == Some(request))
    }

    fn in_flight(&self, session: &SessionKey) -> bool {
        matches!(
            self.sessions.get(session).map(|entry| &entry.phase),
            Some(RevertPhase::Staging | RevertPhase::Committing | RevertPhase::Clearing)
        )
    }

    /// Moves every in-flight phase to `Unknown`.
    ///
    /// Aborting the request tasks means no completion will ever arrive for
    /// these phases, so leaving them in flight would refuse every later
    /// revert for the session until deletion or restart. `Unknown` keeps the
    /// doubt visible (and blocking) until a refresh reconciles it.
    pub(super) fn abort_in_flight(&mut self, reason: &str) {
        for entry in self.sessions.values_mut() {
            if matches!(
                entry.phase,
                RevertPhase::Staging | RevertPhase::Committing | RevertPhase::Clearing
            ) {
                entry.phase = RevertPhase::Unknown {
                    reason: reason.to_owned(),
                };
                entry.request = None;
            }
        }
    }

    /// Moves one dead task's in-flight phase to `Unknown`.
    pub(super) fn reap_request(&mut self, request: super::RequestId, reason: &str) -> bool {
        let mut reaped = false;
        for entry in self.sessions.values_mut() {
            if entry.request == Some(request)
                && matches!(
                    entry.phase,
                    RevertPhase::Staging | RevertPhase::Committing | RevertPhase::Clearing
                )
            {
                entry.phase = RevertPhase::Unknown {
                    reason: reason.to_owned(),
                };
                entry.request = None;
                reaped = true;
            }
        }
        reaped
    }

    /// A fresh session list shows what the server holds, so a settled doubt or
    /// failure no longer applies.
    pub(super) fn reconciled(&mut self) {
        self.sessions.retain(|_, entry| {
            matches!(
                entry.phase,
                RevertPhase::Staging | RevertPhase::Committing | RevertPhase::Clearing
            )
        });
    }
}

impl Actor {
    /// Why this step may not be sent now.
    fn revert_refusal(&self, session: &SessionKey, action: &RevertAction) -> Option<&'static str> {
        if self.reverts.in_flight(session) {
            return Some("A revert step is already in progress.");
        }
        if matches!(
            self.reverts.phase(session),
            Some(RevertPhase::Unknown { .. })
        ) {
            return Some("The last revert step is unconfirmed. Refresh before continuing.");
        }
        let Some(summary) = self
            .sessions
            .all
            .iter()
            .find(|summary| &summary.key == session)
        else {
            return Some("The session is not available.");
        };
        match action {
            RevertAction::Stage { .. } if summary.activity != SessionActivity::Idle => {
                Some("Wait until the session is idle before staging a revert.")
            }
            RevertAction::Commit { boundary, .. } => match &summary.revert {
                None => Some("No revert is staged."),
                Some(staged) if &staged.message_id != boundary => {
                    Some("The staged boundary changed. Review it again.")
                }
                Some(_) if summary.activity != SessionActivity::Idle => {
                    Some("Wait until the session is idle before committing.")
                }
                Some(_) => None,
            },
            RevertAction::Clear if summary.revert.is_none() => Some("No revert is staged."),
            RevertAction::Stage { .. } | RevertAction::Clear => None,
        }
    }

    pub(super) fn revert(
        &mut self,
        target: OperationTarget,
        action: RevertAction,
        completion: oneshot::Sender<RevertOutcome>,
    ) {
        if let Some(block) = self.feature_block(&target, harness_api::Feature::Rewind) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(RevertOutcome::new(CommandOutcome::Stale {
                reason: block.message().to_owned(),
            })));
            return;
        }
        let session = target.session().clone();
        if let Some(reason) = self.revert_refusal(&session, &action) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(
                completion.send(RevertOutcome::new(CommandOutcome::NotAdmitted {
                    reason: reason.into(),
                })),
            );
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(
                completion.send(RevertOutcome::new(CommandOutcome::Rejected {
                    reason: "offline; nothing was sent".into(),
                })),
            );
            return;
        };
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(
                completion.send(RevertOutcome::new(CommandOutcome::LocalOverload {
                    reason: "the local control queue is full; nothing was sent".into(),
                })),
            );
            return;
        };
        let phase = match &action {
            RevertAction::Stage { .. } => RevertPhase::Staging,
            RevertAction::Commit { .. } => RevertPhase::Committing,
            RevertAction::Clear => RevertPhase::Clearing,
        };
        let epoch = self.connection.epoch;
        let id = self.next_request();
        self.reverts.sessions.insert(
            session.clone(),
            RevertEntry {
                phase,
                request: Some(id),
            },
        );
        let mut settle = CallerSettlement::new(
            completion,
            RevertOutcome::new(CommandOutcome::NotAdmitted {
                reason: "the revert step was cancelled before dispatch".into(),
            }),
            RevertOutcome::new(CommandOutcome::Unknown {
                reason: "connection changed before the revert step was known".into(),
            }),
        );
        self.spawn_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result = match &action {
                RevertAction::Stage { boundary, options } => super::bounded_request(
                    client
                        .rewind()
                        .stage_with_options(&target, boundary, *options),
                )
                .await
                .map(|state| (Some(state), None)),
                RevertAction::Commit { options, .. } => match options {
                    Some(options) => super::bounded_request(
                        client.rewind().commit_with_options(&target, *options),
                    )
                    .await
                    .map(|forked| (None, forked)),
                    None => super::bounded_request(client.rewind().commit(&target))
                        .await
                        .map(|forked| (None, forked)),
                },
                RevertAction::Clear => super::bounded_request(client.rewind().clear(&target))
                    .await
                    .map(|()| (None, None)),
            };
            Completion::Revert {
                request: id,
                epoch,
                session,
                action,
                completion: settle.take_sender(),
                result,
            }
        });
        self.publish();
    }

    fn set_staged(&mut self, session: &SessionKey, staged: Option<RevertState>) {
        if let Some(summary) = self
            .sessions
            .all
            .iter_mut()
            .find(|summary| &summary.key == session)
        {
            summary.revert = staged;
        }
    }

    /// Starts the reconciliation read after an uncertain revert step.
    ///
    /// The read is a tracked request so the actor keeps serving every other
    /// session while it runs. The caller's `Unknown` outcome is settled only
    /// after the read settles (or the request is cancelled), never earlier.
    fn spawn_revert_reread(
        &mut self,
        session: SessionKey,
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<RevertOutcome>,
        outcome: RevertOutcome,
    ) {
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(outcome));
            return;
        };
        let id = self.next_request();
        let mut settle = CallerSettlement::new(completion, outcome.clone(), outcome.clone());
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result =
                match tokio::time::timeout(super::ACTOR_NETWORK_TIMEOUT, client.session(&session))
                    .await
                {
                    Ok(Ok(info)) => Ok(info.revert),
                    Ok(Err(error)) => Err(error),
                    Err(_) => Err(BackendError::new(
                        harness_api::ErrorKind::Timeout,
                        "reading the session after an uncertain revert timed out",
                    )),
                };
            let completion = settle.take_sender();
            Completion::RevertReread {
                epoch,
                session,
                completion,
                outcome,
                result,
            }
        });
    }

    /// Applies one revert reconciliation read and settles its caller.
    pub(super) fn complete_revert_reread(&mut self, completion: Completion) {
        let Completion::RevertReread {
            epoch,
            session,
            completion,
            outcome,
            result,
        } = completion
        else {
            unreachable!("complete_revert_reread received another completion");
        };
        if epoch == self.connection.epoch {
            if let Ok(staged) = result {
                // Only an entry still waiting on this read may be updated; a
                // refresh that reconciled the doubt let a newer step start.
                if matches!(
                    self.reverts.phase(&session),
                    Some(RevertPhase::Unknown { .. })
                ) {
                    self.set_staged(&session, staged);
                }
            }
        }
        self.publish();
        // The requester may have stopped waiting; a lost reply is not an error.
        drop(completion.send(outcome));
    }

    pub(super) async fn complete_revert(
        &mut self,
        completion: Completion,
        inputs: &mut mpsc::Receiver<Input>,
    ) {
        let Completion::Revert {
            request,
            epoch,
            session,
            action,
            completion,
            result,
        } = completion
        else {
            unreachable!("complete_revert received another completion");
        };
        // A completion queued before a reconnect can arrive after a newer
        // revert has started for this session. Only the request the entry
        // still names may mutate revert state; a stale caller still receives
        // its typed outcome, but the live step is never clobbered.
        let current = self.reverts.names(&session, request);
        let outcome = if epoch != self.connection.epoch {
            let reason = "connection changed before the revert step was known".to_owned();
            if current {
                self.reverts.sessions.insert(
                    session,
                    RevertEntry {
                        phase: RevertPhase::Unknown {
                            reason: reason.clone(),
                        },
                        request: None,
                    },
                );
            }
            RevertOutcome::new(CommandOutcome::Unknown { reason })
        } else {
            match result {
                Ok((staged, forked)) => {
                    if current {
                        self.reverts.forget(&session);
                        self.set_staged(&session, staged);
                        if matches!(action, RevertAction::Commit { .. }) {
                            self.reload_active(inputs).await;
                        }
                    }
                    // The source session stays live; the fork is a new session
                    // in this server's catalog, so the list must learn of it.
                    let forked = forked.map(|id| SessionKey::new(self.config.server, id));
                    if current && forked.is_some() {
                        self.refresh_sessions();
                    }
                    RevertOutcome {
                        command: CommandOutcome::Succeeded,
                        forked,
                        conflicts: Vec::new(),
                    }
                }
                Err(error) => {
                    // A conflict keeps its blocking files typed on the
                    // outcome, ahead of the display reason, so the
                    // caller can retry this commit with force. The
                    // backend keeps the stage, so the retry still
                    // finds it staged.
                    let conflicts = error.conflicts.clone();
                    let mut outcome =
                        RevertOutcome::new(self.revert_failed(&session, &error, current));
                    outcome.conflicts = conflicts;
                    if current
                        && self.revert_reread_needed(&error)
                        && self.connection.client.is_some()
                    {
                        let epoch = self.connection.epoch;
                        self.spawn_revert_reread(session, epoch, completion, outcome);
                        return;
                    }
                    outcome
                }
            }
        };
        self.publish();
        // The requester may have stopped waiting; a lost reply is not an error.
        drop(completion.send(outcome));
    }

    /// Whether this failure is uncertain enough to need a reconciliation read.
    fn revert_reread_needed(&self, error: &BackendError) -> bool {
        // The server may have restored some files before failing, so a server
        // error is as uncertain as a lost reply.
        error.kind.admission_unknown() || error.status.is_some_and(|status| status >= 500)
    }

    fn revert_failed(
        &mut self,
        session: &SessionKey,
        error: &BackendError,
        current: bool,
    ) -> CommandOutcome {
        if self.revert_reread_needed(error) {
            let reason = format!(
                "The result is unknown ({}). Files may have changed.",
                error.message
            );
            if current {
                self.reverts.sessions.insert(
                    session.clone(),
                    RevertEntry {
                        phase: RevertPhase::Unknown {
                            reason: reason.clone(),
                        },
                        request: None,
                    },
                );
            }
            CommandOutcome::Unknown { reason }
        } else {
            if current {
                self.reverts.sessions.insert(
                    session.clone(),
                    RevertEntry {
                        phase: RevertPhase::Failed {
                            reason: error.message.clone(),
                        },
                        request: None,
                    },
                );
            }
            CommandOutcome::Rejected {
                reason: error.message.clone(),
            }
        }
    }

    /// Applies `session.revert.*` to the session it names.
    pub(super) async fn apply_revert_event(
        &mut self,
        session: &identity::SessionId,
        staged: Option<RevertState>,
        committed: CommitState,
        inputs: &mut mpsc::Receiver<Input>,
    ) {
        let committed = committed == CommitState::Committed;
        let key = SessionKey::new(self.config.server, session.clone());
        self.set_staged(&key, staged);
        if committed && self.conversation.view().is_some_and(|view| view.key == key) {
            self.reload_active(inputs).await;
        }
        self.publish();
    }
}

#[cfg(test)]
mod tests {
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::Reverts;
    use crate::snapshot::RevertPhase;

    #[test]
    fn aborted_revert_leaves_the_in_flight_phase_as_unknown() {
        let server = ServerId::new();
        let key = SessionKey::new(
            server,
            SessionId::try_new("ses_revert").expect("session id"),
        );
        let mut reverts = Reverts::default();
        for phase in [
            RevertPhase::Staging,
            RevertPhase::Committing,
            RevertPhase::Clearing,
        ] {
            reverts.sessions.insert(
                key.clone(),
                super::RevertEntry {
                    phase,
                    request: None,
                },
            );
            reverts.abort_in_flight("connection changed");
            assert!(
                matches!(reverts.phase(&key), Some(RevertPhase::Unknown { .. })),
                "an aborted step must not stay in flight"
            );
            // A refresh reconciles the doubt away, so the next revert is
            // not refused forever.
            reverts.reconciled();
            assert_eq!(reverts.phase(&key), None);
        }
    }

    #[test]
    fn only_the_named_request_is_current() {
        use super::super::requests::RequestId;

        let server = ServerId::new();
        let key = SessionKey::new(
            server,
            SessionId::try_new("ses_revert").expect("session id"),
        );
        let mut reverts = Reverts::default();
        reverts.sessions.insert(
            key.clone(),
            super::RevertEntry {
                phase: RevertPhase::Committing,
                request: Some(RequestId(9)),
            },
        );
        assert!(reverts.names(&key, RequestId(9)));
        assert!(
            !reverts.names(&key, RequestId(3)),
            "a completion from before the live step must not be current"
        );
        assert!(!reverts.names(
            &SessionKey::new(server, SessionId::try_new("ses_other").expect("session id")),
            RequestId(9)
        ));
    }
}

/// Whether a revert event is committed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CommitState {
    Committed,
    Pending,
}
