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
