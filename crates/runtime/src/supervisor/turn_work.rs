//! The latest plan and file changes per session.
//!
//! Only live events carry these; they are not part of stored history. A newer
//! turn replaces the older one's, so nothing is attributed to the wrong turn.

use std::collections::VecDeque;
use std::sync::Arc;

use identity::SessionKey;

use crate::snapshot::TurnWork;

/// Sessions retained, least recently updated dropped first.
const RETAINED: usize = 16;

#[derive(Default)]
pub(super) struct TurnWorks {
    /// Least recently updated first.
    entries: VecDeque<(SessionKey, Arc<TurnWork>)>,
}

impl TurnWorks {
    pub(super) fn get(&self, session: &SessionKey) -> Option<Arc<TurnWork>> {
        self.entries
            .iter()
            .find(|(key, _)| key == session)
            .map(|(_, work)| Arc::clone(work))
    }

    pub(super) fn update(
        &mut self,
        session: SessionKey,
        turn: &str,
        change: impl FnOnce(&mut TurnWork),
    ) {
        let mut work = self
            .entries
            .iter()
            .position(|(key, _)| key == &session)
            .and_then(|index| self.entries.remove(index))
            .map(|(_, work)| work)
            .filter(|work| work.turn == turn)
            .unwrap_or_else(|| {
                Arc::new(TurnWork {
                    turn: turn.to_owned(),
                    ..TurnWork::default()
                })
            });
        change(Arc::make_mut(&mut work));
        if self.entries.len() >= RETAINED {
            self.entries.pop_front();
        }
        self.entries.push_back((session, work));
    }

    pub(super) fn forget(&mut self, session: &SessionKey) {
        self.entries.retain(|(key, _)| key != session);
    }
}

#[cfg(test)]
mod tests {
    use harness_api::PlanStep;
    use harness_api::PlanStepStatus;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::TurnWorks;
    use super::RETAINED;

    fn session(native: &str) -> SessionKey {
        SessionKey::new(
            ServerId::new(),
            SessionId::try_new(native).expect("session id"),
        )
    }

    fn step(text: &str, status: PlanStepStatus) -> PlanStep {
        PlanStep {
            text: text.to_owned(),
            status,
        }
    }

    #[test]
    fn a_turn_plan_is_exposed_with_its_explanation_and_steps() {
        let mut works = TurnWorks::default();
        let key = session("ses_plan");
        works.update(key.clone(), "turn_1", |work| {
            work.explanation = Some("why it changed".into());
            work.plan = vec![
                step("read", PlanStepStatus::Completed),
                step("write", PlanStepStatus::InProgress),
                step("test", PlanStepStatus::Pending),
            ];
        });
        let work = works.get(&key).expect("the plan is retained");
        assert_eq!(work.turn, "turn_1");
        assert_eq!(work.explanation.as_deref(), Some("why it changed"));
        let statuses: Vec<PlanStepStatus> = work.plan.iter().map(|step| step.status).collect();
        assert_eq!(
            statuses,
            [
                PlanStepStatus::Completed,
                PlanStepStatus::InProgress,
                PlanStepStatus::Pending
            ]
        );
    }

    #[test]
    fn a_newer_turn_replaces_the_older_plan() {
        let mut works = TurnWorks::default();
        let key = session("ses_plan");
        works.update(key.clone(), "turn_1", |work| {
            work.plan = vec![step("old", PlanStepStatus::Pending)];
        });
        works.update(key.clone(), "turn_2", |work| {
            work.plan = vec![step("new", PlanStepStatus::Completed)];
        });
        let work = works.get(&key).expect("the plan is retained");
        assert_eq!(work.turn, "turn_2");
        assert_eq!(work.plan, [step("new", PlanStepStatus::Completed)]);
    }

    #[test]
    fn retention_keeps_the_sixteen_most_recently_updated_sessions() {
        let mut works = TurnWorks::default();
        let keys: Vec<SessionKey> = (0..RETAINED)
            .map(|index| session(&format!("ses_{index}")))
            .collect();
        for key in &keys {
            works.update(key.clone(), "turn", |work| {
                work.plan = vec![step("x", PlanStepStatus::Pending)];
            });
        }
        // Touching the oldest makes it the most recent, so the next insert
        // drops the second session instead of the first.
        works.update(keys[0].clone(), "turn_2", |work| {
            work.plan = vec![step("touched", PlanStepStatus::InProgress)];
        });
        let extra = session("ses_extra");
        works.update(extra.clone(), "turn", |work| {
            work.plan = vec![step("x", PlanStepStatus::Pending)];
        });
        assert!(works.get(&keys[0]).is_some());
        assert_eq!(
            works.get(&keys[1]),
            None,
            "the least recent session is dropped"
        );
        assert!(works.get(&extra).is_some());
        assert_eq!(works.entries.len(), RETAINED);
    }

    #[test]
    fn forget_removes_only_the_named_session() {
        let mut works = TurnWorks::default();
        let first = session("ses_first");
        let second = session("ses_second");
        works.update(first.clone(), "turn", |work| work.plan = Vec::new());
        works.update(second.clone(), "turn", |work| work.plan = Vec::new());
        works.forget(&first);
        assert_eq!(works.get(&first), None);
        assert!(works.get(&second).is_some());
    }
}
