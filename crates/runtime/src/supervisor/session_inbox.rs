//! Bounded, session-qualified inbox state.
//!
//! A queue is not loaded just because no items are displayed. Each retained
//! session remembers whether its inbox is unread, loading, authoritative for the
//! current connection/binding, stale, or unavailable. Duplicate reads for the
//! same generation are coalesced, and a response from an older ticket is
//! rejected rather than overwriting the newer state.

use std::collections::HashMap;
use std::sync::Arc;

use harness_api::Delivery;
use harness_api::InboxUser;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::MessageId;
use identity::SessionKey;

use crate::snapshot::InboxState;

/// How many non-active inboxes are retained for reuse.
///
/// Long transcripts are the expensive state and are never retained here. This
/// cap only bounds the small queue snapshots a reader may have inspected.
pub(super) const RETAINED_INBOXES: usize = 8;

/// One retained inbox snapshot and its freshness.
#[derive(Debug)]
struct InboxEntry {
    epoch: ConnectionEpoch,
    binding: BindingRevision,
    /// Identity of the newest read. A completion must match it exactly.
    ticket: u64,
    /// The request carrying the newest read, so a dead task's `Loading`
    /// state can be reaped by identity.
    request: Option<super::RequestId>,
    state: InboxState,
    items: Arc<[InboxUser]>,
    last_used: u64,
}

/// What a caller should do after asking to load one inbox.
pub(super) enum InboxStart {
    /// An authoritative read for this exact generation is already in flight.
    Pending,
    /// Current authoritative items are already loaded.
    Ready(Arc<[InboxUser]>),
    /// Dispatch a read carrying this ticket.
    Dispatch { ticket: u64 },
}

/// Result of settling one inbox read.
pub(super) enum InboxFinish {
    /// The read matched its ticket and became authoritative.
    Loaded { items: Arc<[InboxUser]> },
    /// The read matched its ticket but the server refused it.
    Failed { error: harness_api::BackendError },
    /// A newer read, binding or connection replaced this one.
    Superseded,
}

/// Retained inbox snapshots keyed by exact session.
#[derive(Debug, Default)]
pub(super) struct InboxStates {
    entries: HashMap<SessionKey, InboxEntry>,
    clock: u64,
    ticket: u64,
}

impl InboxStates {
    /// Returns one retained entry for resource publication.
    pub(super) fn entry(&self, key: &SessionKey) -> Option<(InboxState, usize)> {
        self.entries
            .get(key)
            .map(|entry| (entry.state, entry.items.len()))
    }

    /// Returns the retained items for one session.
    pub(super) fn items(&self, key: &SessionKey) -> Arc<[InboxUser]> {
        self.entries
            .get(key)
            .map_or_else(|| Arc::from(Vec::new()), |entry| entry.items.clone())
    }

    /// Starts or reuses one authoritative read.
    ///
    /// A `Loaded` entry for the same epoch and binding is reused without a
    /// network request. A `Loading` entry coalesces the duplicate. Any other
    /// state dispatches under a fresh ticket.
    pub(super) fn start(
        &mut self,
        key: &SessionKey,
        epoch: ConnectionEpoch,
        binding: BindingRevision,
    ) -> InboxStart {
        self.clock = self.clock.wrapping_add(1);
        let now = self.clock;
        if let Some(entry) = self.entries.get_mut(key) {
            entry.last_used = now;
            if entry.epoch == epoch && entry.binding == binding {
                match entry.state {
                    InboxState::Loading => return InboxStart::Pending,
                    InboxState::Loaded => return InboxStart::Ready(entry.items.clone()),
                    InboxState::NotLoaded | InboxState::Stale | InboxState::Unavailable => {}
                }
            } else {
                // A response for another generation is not display state.
                entry.items = Arc::from(Vec::new());
            }
        }

        self.ticket = self.ticket.wrapping_add(1);
        let ticket = self.ticket;
        let entry = self
            .entries
            .entry(key.clone())
            .or_insert_with(|| InboxEntry {
                epoch,
                binding,
                ticket,
                request: None,
                state: InboxState::NotLoaded,
                items: Arc::from(Vec::new()),
                last_used: now,
            });
        entry.epoch = epoch;
        entry.binding = binding;
        entry.ticket = ticket;
        entry.state = InboxState::Loading;
        entry.last_used = now;
        self.evict(key);
        InboxStart::Dispatch { ticket }
    }

    /// Applies one read if it still matches the newest ticket and generation.
    pub(super) fn finish(
        &mut self,
        key: &SessionKey,
        epoch: ConnectionEpoch,
        ticket: u64,
        binding: BindingRevision,
        result: Result<Vec<InboxUser>, harness_api::BackendError>,
    ) -> InboxFinish {
        let Some(entry) = self.entries.get_mut(key) else {
            return InboxFinish::Superseded;
        };
        if entry.epoch != epoch || entry.binding != binding || entry.ticket != ticket {
            return InboxFinish::Superseded;
        }
        entry.request = None;
        match result {
            Ok(items) => {
                entry.items = Arc::from(items);
                entry.state = InboxState::Loaded;
                InboxFinish::Loaded {
                    items: entry.items.clone(),
                }
            }
            Err(error) => {
                entry.state = InboxState::Unavailable;
                InboxFinish::Failed { error }
            }
        }
    }

    /// Records which request carries the newest read.
    pub(super) fn set_request(&mut self, key: &SessionKey, request: super::RequestId) {
        if let Some(entry) = self.entries.get_mut(key) {
            entry.request = Some(request);
        }
    }

    /// Settles a dead task's read as stale, leaving other reads alone.
    pub(super) fn reap_request(&mut self, request: super::RequestId) -> bool {
        let mut reaped = false;
        for entry in self.entries.values_mut() {
            if entry.request == Some(request) && entry.state == InboxState::Loading {
                entry.state = InboxState::Stale;
                entry.request = None;
                self.ticket = self.ticket.wrapping_add(1);
                entry.ticket = self.ticket;
                reaped = true;
            }
        }
        reaped
    }

    /// Invalidates the newest read for one session.
    ///
    /// The retained items stay available for a renderer that deliberately shows
    /// a stale list, but the state says they are not authoritative.
    pub(super) fn invalidate(&mut self, key: &SessionKey) {
        self.bump(key, InboxState::Stale);
    }

    /// Marks every retained inbox from a replaced generation as unread.
    pub(super) fn invalidate_epoch(&mut self, epoch: ConnectionEpoch) {
        for entry in self.entries.values_mut() {
            if entry.epoch != epoch {
                entry.epoch = epoch;
                entry.items = Arc::from(Vec::new());
                entry.state = InboxState::NotLoaded;
                self.ticket = self.ticket.wrapping_add(1);
                entry.ticket = self.ticket;
            }
        }
    }

    /// Settles an aborted read as stale so a late response cannot apply.
    pub(super) fn abort_loading(&mut self, epoch: ConnectionEpoch) {
        for entry in self.entries.values_mut() {
            if entry.epoch == epoch && entry.state == InboxState::Loading {
                entry.state = InboxState::Stale;
                entry.request = None;
                self.ticket = self.ticket.wrapping_add(1);
                entry.ticket = self.ticket;
            }
        }
    }

    /// Applies a delivery mutation to a retained snapshot.
    ///
    /// Returns `true` when the visible list changed. An unread queue stays
    /// unread; the mutation is not treated as an authoritative empty list.
    pub(super) fn apply_delivery(
        &mut self,
        key: &SessionKey,
        inbox_id: &MessageId,
        delivery: Option<Delivery>,
    ) -> bool {
        let Some(entry) = self.entries.get_mut(key) else {
            return false;
        };
        if !matches!(entry.state, InboxState::Loaded | InboxState::Stale) {
            return false;
        }
        let mut items = entry.items.to_vec();
        match delivery {
            Some(delivery) => {
                let Some(item) = items.iter_mut().find(|item| &item.id == inbox_id) else {
                    return false;
                };
                if item.delivery == delivery {
                    return false;
                }
                item.delivery = delivery;
            }
            None => {
                let before = items.len();
                items.retain(|item| &item.id != inbox_id);
                if items.len() == before {
                    return false;
                }
            }
        }
        entry.items = Arc::from(items);
        true
    }

    /// Removes one session's retained state entirely.
    pub(super) fn retire(&mut self, key: &SessionKey) {
        self.entries.remove(key);
    }

    fn bump(&mut self, key: &SessionKey, state: InboxState) {
        self.ticket = self.ticket.wrapping_add(1);
        let ticket = self.ticket;
        if let Some(entry) = self.entries.get_mut(key) {
            entry.ticket = ticket;
            entry.state = state;
            entry.request = None;
        }
    }

    fn evict(&mut self, protected: &SessionKey) {
        while self.entries.len() > RETAINED_INBOXES {
            // Prefer a settled victim; only when every other entry is
            // loading evict the least recently used anyway, so the
            // documented bound is hard. An evicted loading entry settles
            // as Superseded when its read lands.
            let victim = self
                .entries
                .iter()
                .filter(|(key, entry)| *key != protected && entry.state != InboxState::Loading)
                .min_by_key(|(_, entry)| entry.last_used)
                .or_else(|| {
                    self.entries
                        .iter()
                        .filter(|(key, _)| *key != protected)
                        .min_by_key(|(_, entry)| entry.last_used)
                })
                .map(|(key, _)| key.clone());
            match victim {
                Some(victim) => {
                    self.entries.remove(&victim);
                }
                None => break,
            }
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
    }
}

#[cfg(test)]
mod tests {
    use harness_api::Delivery;
    use harness_api::InboxUser;
    use identity::BindingRevision;
    use identity::ConnectionEpoch;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::InboxFinish;
    use super::InboxStart;
    use super::InboxStates;
    use super::RETAINED_INBOXES;

    fn session(server: ServerId, name: &str) -> SessionKey {
        SessionKey::new(server, SessionId::try_new(name).expect("session id"))
    }

    fn item(session: &SessionKey, name: &str, delivery: &str) -> InboxUser {
        let wire: protocol_v2::InboxUser = serde_json::from_value(serde_json::json!({
            "id": name,
            "sessionID": session.session().as_str(),
            "time": {"created": 1.0},
            "payload": {"text": name, "files": []},
            "delivery": delivery
        }))
        .expect("inbox item");
        backend_opencode::inbox_user(&wire)
    }

    #[test]
    fn a_duplicate_read_is_coalesced_until_the_newest_ticket_settles() {
        let session = session(ServerId::new(), "ses_a");
        let epoch = ConnectionEpoch::new(1);
        let binding = BindingRevision::new(1);
        let mut states = InboxStates::default();

        let InboxStart::Dispatch { ticket } = states.start(&session, epoch, binding) else {
            panic!("the first read must dispatch");
        };
        assert!(matches!(
            states.start(&session, epoch, binding),
            InboxStart::Pending
        ));
        assert!(matches!(
            states.finish(
                &session,
                epoch,
                ticket.wrapping_add(1),
                binding,
                Ok(vec![item(&session, "m1", "queue")])
            ),
            InboxFinish::Superseded
        ));
        assert!(matches!(
            states.finish(
                &session,
                epoch,
                ticket,
                binding,
                Ok(vec![item(&session, "m1", "queue")])
            ),
            InboxFinish::Loaded { .. }
        ));
        assert!(matches!(
            states.start(&session, epoch, binding),
            InboxStart::Ready(_)
        ));
    }

    #[test]
    fn an_older_response_cannot_replace_a_newer_read() {
        let session = session(ServerId::new(), "ses_a");
        let epoch = ConnectionEpoch::new(1);
        let binding = BindingRevision::new(1);
        let mut states = InboxStates::default();

        let InboxStart::Dispatch { ticket: first } = states.start(&session, epoch, binding) else {
            panic!("first read");
        };
        states.invalidate(&session);
        let InboxStart::Dispatch { ticket: second } = states.start(&session, epoch, binding) else {
            panic!("second read");
        };
        assert!(matches!(
            states.finish(
                &session,
                epoch,
                first,
                binding,
                Ok(vec![item(&session, "old", "queue")])
            ),
            InboxFinish::Superseded
        ));
        assert!(matches!(
            states.finish(
                &session,
                epoch,
                second,
                binding,
                Ok(vec![item(&session, "new", "queue")])
            ),
            InboxFinish::Loaded { items }
                if items.len() == 1 && items[0].payload.text == "new"
        ));
    }

    #[test]
    fn a_binding_change_discards_old_items_and_refuses_the_old_ticket() {
        let session = session(ServerId::new(), "ses_a");
        let epoch = ConnectionEpoch::new(1);
        let mut states = InboxStates::default();
        let InboxStart::Dispatch { ticket } =
            states.start(&session, epoch, BindingRevision::new(1))
        else {
            panic!("first read");
        };
        states.finish(
            &session,
            epoch,
            ticket,
            BindingRevision::new(1),
            Ok(vec![item(&session, "m1", "queue")]),
        );

        let InboxStart::Dispatch { ticket: next } =
            states.start(&session, epoch, BindingRevision::new(2))
        else {
            panic!("the moved binding must read again");
        };
        assert!(matches!(
            states.finish(
                &session,
                epoch,
                ticket,
                BindingRevision::new(2),
                Ok(vec![item(&session, "stale", "queue")])
            ),
            InboxFinish::Superseded
        ));
        assert!(matches!(
            states.finish(
                &session,
                epoch,
                next,
                BindingRevision::new(2),
                Ok(vec![item(&session, "fresh", "queue")])
            ),
            InboxFinish::Loaded { items }
                if items.iter().all(|item| item.payload.text == "fresh")
        ));
    }

    #[test]
    fn a_replaced_connection_marks_every_retained_queue_unread() {
        let session = session(ServerId::new(), "ses_a");
        let mut states = InboxStates::default();
        let InboxStart::Dispatch { ticket } =
            states.start(&session, ConnectionEpoch::new(1), BindingRevision::new(1))
        else {
            panic!("read");
        };
        states.finish(
            &session,
            ConnectionEpoch::new(1),
            ticket,
            BindingRevision::new(1),
            Ok(vec![item(&session, "m1", "queue")]),
        );
        assert_eq!(
            states.entry(&session),
            Some((crate::snapshot::InboxState::Loaded, 1))
        );

        states.invalidate_epoch(ConnectionEpoch::new(2));
        assert_eq!(
            states.entry(&session),
            Some((crate::snapshot::InboxState::NotLoaded, 0)),
            "old-generation items must not remain authoritative"
        );
    }

    #[test]
    fn delivery_events_update_loaded_state_but_never_fake_an_empty_unread_queue() {
        let session = session(ServerId::new(), "ses_a");
        let epoch = ConnectionEpoch::new(1);
        let binding = BindingRevision::new(1);
        let mut states = InboxStates::default();
        assert!(
            !states.apply_delivery(&session, &item(&session, "m1", "queue").id, None),
            "an unread queue is not an authoritative empty list"
        );
        let InboxStart::Dispatch { ticket } = states.start(&session, epoch, binding) else {
            panic!("read");
        };
        let first = item(&session, "m1", "queue");
        states.finish(&session, epoch, ticket, binding, Ok(vec![first]));
        assert!(states.apply_delivery(&session, &item(&session, "m1", "queue").id, None));
        assert_eq!(
            states.entry(&session),
            Some((crate::snapshot::InboxState::Loaded, 0))
        );
    }

    #[test]
    fn retained_queues_are_bounded_and_deleted_sessions_are_retired() {
        let server = ServerId::new();
        let epoch = ConnectionEpoch::new(1);
        let binding = BindingRevision::new(1);
        let mut states = InboxStates::default();
        for index in 0..RETAINED_INBOXES + 4 {
            let session = session(server, &format!("ses_{index}"));
            let InboxStart::Dispatch { ticket } = states.start(&session, epoch, binding) else {
                panic!("new session read");
            };
            states.finish(
                &session,
                epoch,
                ticket,
                binding,
                Ok(vec![item(&session, "m1", "queue")]),
            );
        }
        assert_eq!(states.len(), RETAINED_INBOXES);
        let session = session(server, "ses_0");
        states.retire(&session);
        assert!(states.entry(&session).is_none());
    }

    #[test]
    fn a_delivery_mutation_never_marks_an_unread_queue_loaded() {
        let session = session(ServerId::new(), "ses_a");
        let mut states = InboxStates::default();
        assert!(!states.apply_delivery(
            &session,
            &item(&session, "m1", "queue").id,
            Some(Delivery::Steer)
        ));
        assert!(states.entry(&session).is_none());
    }

    #[test]
    fn the_inbox_bound_holds_even_when_every_entry_is_loading() {
        let mut states = InboxStates::default();
        let server = ServerId::new();
        let protected = session(server, "ses_newest");
        for index in 0..RETAINED_INBOXES + 4 {
            let key = session(server, &format!("ses_loading_{index}"));
            // start() dispatches a read, leaving the entry Loading.
            let _ = states.start(&key, ConnectionEpoch::INITIAL, BindingRevision::INITIAL);
        }
        let _ = states.start(
            &protected,
            ConnectionEpoch::INITIAL,
            BindingRevision::INITIAL,
        );
        assert_eq!(states.len(), RETAINED_INBOXES);
    }
}
