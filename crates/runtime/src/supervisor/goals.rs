//! Native goal readback and session-scoped updates.

use std::collections::HashMap;

use harness_api::BackendError;
use harness_api::GoalState;
use harness_api::NativeGoal;
use harness_api::NativeGoalAction;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::OperationTarget;
use identity::SessionKey;
use tokio::sync::oneshot;

use super::Actor;
use super::CallerSettlement;
use super::Completion;
use crate::commands::CommandOutcome;
use crate::snapshot::NativeGoalState;

#[derive(Debug)]
struct Entry {
    /// The newest read or event; an older completion no longer applies.
    ticket: u64,
    state: NativeGoalState,
    /// The last answer the server gave.
    verified: Option<Option<NativeGoal>>,
    mutation_epoch: Option<ConnectionEpoch>,
    /// The request carrying the mutation, so a dead task can be reaped.
    mutation_request: Option<super::RequestId>,
}

/// Goal readings by session.
#[derive(Debug, Default)]
pub(super) struct Goals {
    sessions: HashMap<SessionKey, Entry>,
    ticket: u64,
}

impl Goals {
    pub(super) fn state(&self, session: &SessionKey) -> NativeGoalState {
        self.sessions
            .get(session)
            .map_or(NativeGoalState::Unknown, |entry| entry.state.clone())
    }

    pub(super) fn forget(&mut self, session: &SessionKey) {
        self.sessions.remove(session);
    }

    fn entry(&mut self, session: SessionKey) -> &mut Entry {
        self.ticket = self.ticket.wrapping_add(1);
        let ticket = self.ticket;
        let entry = self.sessions.entry(session).or_insert(Entry {
            ticket,
            state: NativeGoalState::Unknown,
            verified: None,
            mutation_epoch: None,
            mutation_request: None,
        });
        entry.ticket = ticket;
        entry
    }

    fn begin_read(&mut self, session: SessionKey) -> u64 {
        let entry = self.entry(session);
        if entry.verified.is_none() {
            entry.state = NativeGoalState::Loading;
        }
        entry.ticket
    }

    /// Adopts an answer from the server.
    fn verify(&mut self, session: SessionKey, goal: Option<NativeGoal>) {
        let entry = self.entry(session);
        entry.verified = Some(goal.clone());
        entry.state = match goal {
            Some(NativeGoal::Rounds(goal)) => NativeGoalState::Verified(goal),
            Some(goal) => NativeGoalState::VerifiedTokenGoal(goal),
            None => NativeGoalState::None,
        };
    }

    fn fail(&mut self, session: &SessionKey, reason: String) {
        if let Some(entry) = self.sessions.get_mut(session) {
            entry.state = match entry.verified.clone().flatten() {
                Some(NativeGoal::Rounds(goal)) => NativeGoalState::Unavailable {
                    last_verified: Some(goal),
                    reason,
                },
                Some(goal) => NativeGoalState::TokenGoalUnavailable {
                    last_verified: goal,
                    reason,
                },
                None => NativeGoalState::Unavailable {
                    last_verified: None,
                    reason,
                },
            };
        }
    }

    /// Releases a mutation reservation whose task died unsettled.
    pub(super) fn reap_request(&mut self, request: super::RequestId) -> bool {
        let mut reaped = false;
        for entry in self.sessions.values_mut() {
            if entry.mutation_request == Some(request) {
                entry.mutation_epoch = None;
                entry.mutation_request = None;
                reaped = true;
            }
        }
        reaped
    }

    fn is_current(&self, session: &SessionKey, ticket: u64) -> bool {
        self.sessions
            .get(session)
            .is_some_and(|entry| entry.ticket == ticket)
    }

    fn is_mutating(&self, session: &SessionKey, epoch: ConnectionEpoch) -> bool {
        self.sessions
            .get(session)
            .is_some_and(|entry| entry.mutation_epoch == Some(epoch))
    }
}

impl Actor {
    pub(super) fn change_native_goal(
        &mut self,
        target: OperationTarget,
        action: NativeGoalAction,
        completion: oneshot::Sender<CommandOutcome>,
    ) {
        if let Some(block) = self.feature_block(&target, harness_api::Feature::Goals) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::Stale {
                reason: block.message().to_owned(),
            }));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::NotAdmitted {
                reason: "offline".into(),
            }));
            return;
        };
        let epoch = self.connection.epoch;
        if self.goals.is_mutating(target.session(), epoch) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::NotAdmitted {
                reason: "a goal change is already in flight for this session".into(),
            }));
            return;
        }
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::LocalOverload {
                reason: "the local control queue is full".into(),
            }));
            return;
        };
        let entry = self.goals.entry(target.session().clone());
        entry.mutation_epoch = Some(epoch);
        let ticket = entry.ticket;
        let mut settle = CallerSettlement::new(
            completion,
            CommandOutcome::NotAdmitted {
                reason: "the goal action was cancelled before dispatch".into(),
            },
            CommandOutcome::Unknown {
                reason: "connection changed before the goal action settled".into(),
            },
        );
        let id = self.next_request();
        if let Some(entry) = self.goals.sessions.get_mut(target.session()) {
            entry.mutation_request = Some(id);
        }
        self.spawn_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result =
                super::bounded_request(client.inspection().change_native_goal(&target, &action))
                    .await;
            Completion::NativeGoalMutation {
                target,
                ticket,
                completion: settle.take_sender(),
                result,
            }
        });
    }

    pub(super) fn complete_native_goal_mutation(
        &mut self,
        target: &OperationTarget,
        ticket: u64,
        completion: oneshot::Sender<CommandOutcome>,
        result: Result<Option<NativeGoal>, BackendError>,
    ) {
        let session = target.session();
        let epoch = target.expected_connection();
        if let Some(entry) = self
            .goals
            .sessions
            .get_mut(session)
            .filter(|entry| entry.mutation_epoch == Some(epoch))
        {
            entry.mutation_epoch = None;
            entry.mutation_request = None;
        }
        if self.action_block(target).is_some() {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::Unknown {
                reason: "the goal target changed before confirmation".into(),
            }));
            return;
        }
        let outcome = match result {
            Ok(goal) => {
                if self.goals.is_current(session, ticket) {
                    self.goals.verify(session.clone(), goal);
                }
                CommandOutcome::Succeeded
            }
            Err(error) if error.kind.admission_unknown() => {
                if self.goals.is_current(session, ticket) {
                    self.goals.fail(session, error.message.clone());
                }
                self.request_goal(session.clone());
                CommandOutcome::Unknown {
                    reason: error.message,
                }
            }
            Err(error) => CommandOutcome::Rejected {
                reason: error.message,
            },
        };
        self.publish();
        // The requester may have stopped waiting; a lost reply is not an error.
        drop(completion.send(outcome));
    }

    /// Reads one session's goal at its own location.
    pub(super) fn request_goal(&mut self, session: SessionKey) {
        if !self.supports(harness_api::Feature::Goals)
            || self.goals.is_mutating(&session, self.connection.epoch)
        {
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            return;
        };
        let Some(directory) = self
            .sessions
            .all
            .iter()
            .find(|summary| summary.key == session)
            .map(|summary| summary.location.clone())
        else {
            return;
        };
        let ticket = self.goals.begin_read(session.clone());
        let epoch = self.connection.epoch;
        let binding = self.binding_for(&session);
        let id = self.next_request();
        self.spawn_bulk_request(id, async move {
            let result =
                super::bounded_request(client.inspection().native_goal(&session, &directory)).await;
            Completion::Goal {
                epoch,
                binding,
                session,
                ticket,
                result,
            }
        });
    }

    pub(super) fn complete_goal(
        &mut self,
        epoch: ConnectionEpoch,
        binding: BindingRevision,
        session: SessionKey,
        ticket: u64,
        result: Result<Option<NativeGoal>, BackendError>,
    ) {
        if epoch != self.connection.epoch
            || binding != self.binding_for(&session)
            || !self.goals.is_current(&session, ticket)
        {
            return;
        }
        match result {
            Ok(goal) => self.goals.verify(session, goal),
            Err(error) => self.goals.fail(&session, error.message),
        }
        self.publish();
    }

    /// Applies `rpc.opencode.goal.changed` to the session it names.
    pub(super) fn apply_goal_change(
        &mut self,
        session: &identity::SessionId,
        goal: Option<GoalState>,
    ) {
        self.apply_native_goal_change(session, goal.map(NativeGoal::Rounds));
    }

    pub(super) fn apply_native_goal_change(
        &mut self,
        session: &identity::SessionId,
        goal: Option<NativeGoal>,
    ) {
        let key = SessionKey::new(self.config.server, session.clone());
        self.goals.verify(key, goal);
        self.publish();
    }
}

#[cfg(test)]
mod tests {
    use harness_api::NativeGoal;
    use harness_api::NativeGoalStatus;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::Goals;
    use crate::snapshot::NativeGoalState;

    #[test]
    fn goal_events_invalidate_only_their_own_sessions_reads() {
        let server = ServerId::new();
        let root = SessionKey::new(server, SessionId::try_new("root").expect("root id"));
        let child = SessionKey::new(server, SessionId::try_new("child").expect("child id"));
        let mut goals = Goals::default();
        let root_read = goals.begin_read(root.clone());
        let child_read = goals.begin_read(child.clone());
        let goal = NativeGoal::Tokens {
            objective: "Verify the update".into(),
            status: NativeGoalStatus::Paused,
            token_budget: Some(200),
            tokens_used: 42,
            time_used_seconds: 3,
            created_at: 10,
            updated_at: 11,
        };
        goals.verify(child.clone(), Some(goal.clone()));
        assert!(goals.is_current(&root, root_read));
        assert!(!goals.is_current(&child, child_read));
        assert_eq!(goals.state(&root), NativeGoalState::Loading);
        assert_eq!(
            goals.state(&child),
            NativeGoalState::VerifiedTokenGoal(goal)
        );
    }
}
