//! `!` shell commands and the server's background-job list.
//!
//! A command is sent once. A lost reply is unknown and never resent; only the
//! job list, read from the server, may say that something is still running.

use harness_api::BackendError;
use harness_api::JobInfo;
use identity::ConnectionEpoch;
use identity::OperationTarget;
use identity::SessionKey;
use tokio::sync::oneshot;

use super::requests::CallerSettlement;
use super::Actor;
use super::Completion;
use crate::commands::CommandOutcome;
use crate::snapshot::JobsState;

/// Delay before re-reading jobs after a tool call, because the server may
/// register the job just after the call event.
const DEFERRED_PROBE: std::time::Duration = std::time::Duration::from_millis(400);

/// Job readings of the sessions observed on this connection.
///
/// Reads are coalesced per session: at most one is in flight, and a trigger
/// while one is in flight schedules exactly one more. At most one deferred
/// probe is pending per session.
#[derive(Debug, Default)]
pub(super) struct Jobs {
    sessions: std::collections::HashMap<SessionKey, JobsState>,
    /// The read in flight per session, by request id, so a dead task's
    /// reservation can be reaped by identity.
    pub(super) in_flight: std::collections::HashMap<SessionKey, super::RequestId>,
    again: std::collections::HashSet<SessionKey>,
    probes: std::collections::HashSet<SessionKey>,
}

impl Jobs {
    /// What is published. Away from a ready connection, an earlier answer is
    /// only what was last seen.
    pub(super) fn state(&self, session: &SessionKey, ready: Readiness) -> JobsState {
        let ready = ready == Readiness::Ready;
        match self.sessions.get(session) {
            Some(JobsState::Confirmed(jobs)) if !ready => JobsState::Stale(jobs.clone()),
            Some(state) => state.clone(),
            None => JobsState::Unavailable,
        }
    }

    pub(super) fn forget(&mut self, session: &SessionKey) {
        self.sessions.remove(session);
        self.in_flight.remove(session);
        self.again.remove(session);
        self.probes.remove(session);
    }

    /// Drops in-flight and deferred reads of a replaced connection. Readings
    /// stay, published as stale until read again.
    pub(super) fn forget_connection(&mut self) {
        self.in_flight.clear();
        self.again.clear();
        self.probes.clear();
    }
}

impl Actor {
    /// Whether some reader observes the session, so its jobs are worth reading.
    pub(super) fn jobs_observed(&self, session: &SessionKey) -> bool {
        self.sessions.active_key.as_ref() == Some(session)
            || self.conversation.view_for(session).is_some()
    }

    /// Re-reads an observed session's jobs after a lifecycle event.
    pub(super) fn note_job_event(&mut self, session: &SessionKey) {
        if self.jobs_observed(session) {
            self.request_jobs(session.clone());
        }
        // A watched parent's job answers decide which children are running;
        // re-reading its (already running) jobs keeps the watch current.
        if self.children.parent.as_ref() == Some(session) {
            self.request_jobs(session.clone());
        }
        // A watched child's own lifecycle event (tool finished, idle) is
        // where its job ending shows up first; re-read the parent's list.
        if self.children.watched.contains(session) {
            if let Some(parent) = self.children.parent.clone() {
                self.request_jobs(parent);
            }
        }
    }

    /// Schedules one bounded re-read after a tool call, for a job the server
    /// may register just after the call.
    pub(super) fn probe_jobs_later(&mut self, session: &SessionKey) {
        if !self.jobs_observed(session) || !self.jobs.probes.insert(session.clone()) {
            return;
        }
        let epoch = self.connection.epoch;
        let session = session.clone();
        let id = self.next_request();
        // The delay is not network work, so it must not hold a bulk permit
        // while sleeping; internal requests own no network pool.
        self.spawn_internal_request(id, async move {
            tokio::time::sleep(DEFERRED_PROBE).await;
            Completion::JobsProbe { epoch, session }
        });
    }

    pub(super) fn complete_jobs_probe(&mut self, epoch: ConnectionEpoch, session: &SessionKey) {
        if epoch != self.connection.epoch || !self.jobs.probes.remove(session) {
            return;
        }
        self.note_job_event(session);
    }

    pub(super) fn request_jobs(&mut self, session: SessionKey) {
        if !self.supports(harness_api::Feature::Jobs) {
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            return;
        };
        if self.jobs.in_flight.contains_key(&session) {
            self.jobs.again.insert(session);
            return;
        }
        let epoch = self.connection.epoch;
        let id = self.next_request();
        self.jobs.in_flight.insert(session.clone(), id);
        self.spawn_bulk_request(id, async move {
            let result = client.jobs().list(&session).await;
            Completion::Jobs {
                epoch,
                session,
                result,
            }
        });
    }

    pub(super) fn complete_jobs(
        &mut self,
        epoch: ConnectionEpoch,
        session: SessionKey,
        result: Result<Vec<JobInfo>, BackendError>,
    ) {
        if epoch != self.connection.epoch {
            return;
        }
        if self.jobs.in_flight.remove(&session).is_none() {
            // The session was deleted while the read was in flight.
            return;
        }
        if self.jobs.again.remove(&session) {
            // A newer trigger arrived while this read was in flight; its answer
            // supersedes this one. Discard it and read again now: installing
            // the stale answer would briefly (or, with no follow-up publish,
            // permanently in the child-activity signature) resurrect jobs
            // the server has already finished.
            self.request_jobs(session.clone());
            self.publish();
            return;
        }
        match result {
            Ok(jobs) => {
                self.jobs
                    .sessions
                    .insert(session, JobsState::Confirmed(jobs));
            }
            Err(error) => {
                // An older server has no job list; say so rather than guess.
                let state = match self.jobs.sessions.remove(&session) {
                    _ if error.status == Some(404) => JobsState::Unsupported,
                    Some(JobsState::Confirmed(jobs) | JobsState::Stale(jobs)) => {
                        JobsState::Stale(jobs)
                    }
                    Some(JobsState::Unsupported) => JobsState::Unsupported,
                    _ => JobsState::Unavailable,
                };
                self.jobs.sessions.insert(session, state);
            }
        }
        self.publish_child_watch();
        self.publish();
    }

    /// Only informs wording; creation still leaves the choice to the server.
    pub(super) fn default_model(
        &mut self,
        directory: String,
        completion: oneshot::Sender<Result<Option<harness_api::ModelInfo>, String>>,
    ) {
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline; the default model is unavailable".into())));
            return;
        };
        let id = self.next_request();
        self.spawn_bulk_request(id, async move {
            let result = client.catalogs().default_model(&directory).await;
            Completion::DefaultModel { completion, result }
        });
    }

    /// A read for completion; the caller discards answers it no longer needs.
    pub(super) fn find_files(
        &mut self,
        directory: String,
        query: String,
        completion: oneshot::Sender<Result<Vec<harness_api::FsEntry>, String>>,
    ) {
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline".into())));
            return;
        };
        let id = self.next_request();
        self.spawn_bulk_request(id, async move {
            let result = client.inspection().find_files(&directory, &query, 20).await;
            Completion::Files { completion, result }
        });
    }

    pub(super) fn run_shell(
        &mut self,
        target: OperationTarget,
        command: String,
        completion: oneshot::Sender<CommandOutcome>,
    ) {
        if let Some(block) = self.feature_block(&target, harness_api::Feature::Shell) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::Stale {
                reason: block.message().to_owned(),
            }));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::Rejected {
                reason: "offline; the command was not sent".into(),
            }));
            return;
        };
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::LocalOverload {
                reason: "the local control queue is full; the command was not sent".into(),
            }));
            return;
        };
        let session = target.session().clone();
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            CommandOutcome::NotAdmitted {
                reason: "the command was cancelled before dispatch".into(),
            },
            CommandOutcome::Unknown {
                reason: "connection changed; the command may have run".into(),
            },
        );
        self.spawn_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result = client.jobs().run_shell(&target, &command).await;
            Completion::Shell {
                epoch,
                session,
                completion: settle.take_sender(),
                result,
            }
        });
    }

    pub(super) fn complete_shell(
        &mut self,
        epoch: ConnectionEpoch,
        session: SessionKey,
        completion: oneshot::Sender<CommandOutcome>,
        result: Result<(), BackendError>,
    ) {
        let outcome = if epoch != self.connection.epoch {
            CommandOutcome::Unknown {
                reason: "connection changed; the command may have run".into(),
            }
        } else {
            self.request_jobs(session);
            match result {
                Ok(()) => CommandOutcome::Succeeded,
                Err(error) if error.kind.admission_unknown() => CommandOutcome::Unknown {
                    reason: format!(
                        "No reply to the shell command ({}). It may have run or still be \
                         running; it was not sent again.",
                        error.message
                    ),
                },
                Err(error) => CommandOutcome::Rejected {
                    reason: error.message,
                },
            }
        };
        self.publish();
        // The requester may have stopped waiting; a lost reply is not an error.
        drop(completion.send(outcome));
    }
}

/// Whether the shell state is ready.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Readiness {
    Ready,
    NotReady,
}
