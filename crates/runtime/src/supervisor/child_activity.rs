//! Bounded opt-in watch on running child sessions (A8).
//!
//! `ServerHandle::watch_children(parent, enabled)` asks the supervisor to
//! keep a lightweight subscription to each child of `parent` that has a
//! running job, and to publish each one's newest running tool label, its
//! category and its tool-call count in `ServerSnapshot::child_activity`.
//!
//! Invariants:
//!
//! - At most [`MAX_WATCHED_CHILDREN`] children are subscribed at once; the
//!   bound counts against the same connection as the foreground session.
//! - A watched child holds a resident view leased by
//!   [`CHILD_VIEW_READER`] and reads only its newest history page; full child
//!   histories are never loaded for the watch.
//! - Opening a watched child (detail subscription or route selection)
//!   reuses the same resident view through the existing machinery, so no
//!   second subscription is created.
//! - Unsubscribing happens when the child's job ends, when the watch is
//!   disabled, or when the parent changes; finished children are not kept.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use identity::SessionKey;
use projection::ItemStatus;

use super::session_view::CHILD_VIEW_READER;
use super::shell::Readiness;
use super::Actor;
use crate::snapshot::ChildActivity;
use crate::snapshot::JobsState;

/// Most children subscribed for activity facts at once.
pub(super) const MAX_WATCHED_CHILDREN: usize = 8;

impl Actor {
    /// Turns the child watch for `parent` on or off.
    ///
    /// Enabling with a different parent than the current watch replaces it:
    /// the previous parent's subscriptions are released first. A parent from
    /// another server is refused rather than watched across servers.
    pub(super) fn set_child_watch(&mut self, parent: SessionKey, enabled: bool) {
        if parent.server() != self.config.server {
            return;
        }
        if !enabled {
            // Disabling a parent that is not the watched one must not tear
            // down the current watch; only the watched parent's disable
            // releases its subscriptions.
            if self.children.parent.as_ref() == Some(&parent) {
                self.children.parent = None;
                self.release_child_watch();
            }
            return;
        }
        if self.children.parent.as_ref() != Some(&parent) {
            self.release_child_watch();
            self.children.parent = Some(parent.clone());
        }
        self.refresh_child_watch();
        // The parent's job list may not have been read yet (the parent need
        // not be displayed); seed the first read so facts can appear.
        if self.children.parent.is_some() {
            self.request_jobs(parent);
        }
    }

    /// Releases every child subscription and clears published facts.
    ///
    /// Detail-subscription leases on the same views are untouched: a child
    /// the user opened stays subscribed on its own.
    fn release_child_watch(&mut self) {
        for key in std::mem::take(&mut self.children.watched) {
            self.conversation.release_lease(CHILD_VIEW_READER, &key);
        }
        self.children.activities.clear();
        let refreshed = std::sync::Arc::new(BTreeMap::new());
        if *self.publication.child_activity != *refreshed {
            self.publication.child_activity = refreshed;
        }
    }

    /// Reconciles subscriptions with the parent's running jobs and recomputes
    /// the published facts. Runs inside `publish()` and after job reads land.
    pub(super) fn refresh_child_watch(&mut self) {
        let Some(parent) = self.children.parent.clone() else {
            return;
        };
        let running = self.running_children(&parent);
        let running_set: BTreeSet<SessionKey> = running.iter().cloned().collect();

        // Unsubscribe children whose job ended (or who left the parent).
        let ended: Vec<SessionKey> = self
            .children
            .watched
            .iter()
            .filter(|key| !running_set.contains(*key))
            .cloned()
            .collect();
        for key in &ended {
            self.conversation.release_lease(CHILD_VIEW_READER, key);
            self.children.activities.remove(key);
        }
        self.children
            .watched
            .retain(|key| running_set.contains(key));

        // Subscribe to newly running children, up to the bound. Only the
        // newest history page is read; no older pages, ever.
        for key in &running {
            if self.children.watched.len() >= MAX_WATCHED_CHILDREN {
                break;
            }
            if self.children.watched.contains(key) {
                continue;
            }
            let binding = self.binding_for(key);
            let epoch = self.connection.epoch;
            // A fresh resident view (not merely ensured resident) so the
            // history-tail completion accepts its generation, without
            // selecting the child: acquiring would replace the active view
            // and every later publish would compute the displayed session's
            // state from the child.
            let view = self
                .conversation
                .ensure_resident_fresh(&key.clone(), epoch, binding);
            let needs_tail = !view.history_loaded || view.history_error.is_some();
            self.conversation.lease(CHILD_VIEW_READER, key);
            self.children.watched.push(key.clone());
            if needs_tail {
                self.request_history_tail(key.clone());
            }
        }

        self.recompute_child_activity();
    }

    /// Publishes child-watch updates after a parent job read lands, without
    /// depending on an unrelated `publish()` call site.
    pub(super) fn publish_child_watch(&mut self) {
        if self.children.parent.is_some() {
            self.refresh_child_watch();
        }
    }

    /// Children of `parent` with a running job, in catalog order, bounded.
    ///
    /// A child qualifies when the parent's confirmed job list names a running
    /// job whose `child_session_id` is the child. The catalog parent link is
    /// the fallback: without a usable job list there is nothing to watch,
    /// because an unknown job state must never read as running.
    fn running_children(&self, parent: &SessionKey) -> Vec<SessionKey> {
        let JobsState::Confirmed(jobs) = self.jobs.state(
            parent,
            if self.connection.status == crate::ConnectionStatus::Ready {
                Readiness::Ready
            } else {
                Readiness::NotReady
            },
        ) else {
            return Vec::new();
        };
        let running_ids: BTreeSet<&str> = jobs
            .iter()
            .filter(|job| job.status == "running")
            .filter_map(|job| job.child_session_id.as_deref())
            .collect();
        if running_ids.is_empty() {
            return Vec::new();
        }
        self.sessions
            .all
            .iter()
            .filter(|summary| summary.parent.as_ref() == Some(parent.session()))
            .filter(|summary| running_ids.contains(summary.key.session().as_str()))
            .map(|summary| summary.key.clone())
            .collect()
    }

    /// Recomputes facts from each watched child's resident view.
    ///
    /// The label rule mirrors Margarita's `running_activity`: newest running
    /// tool child wins, scanning items and children in reverse. Tool calls
    /// come from the child's loaded usage. A child whose view has not loaded
    /// yet publishes empty facts rather than disappearing, so the map's shape
    /// is stable while the tail read is in flight.
    fn recompute_child_activity(&mut self) {
        let mut next: BTreeMap<SessionKey, ChildActivity> = BTreeMap::new();
        for key in &self.children.watched {
            let mut activity = ChildActivity {
                session: key.clone(),
                label: None,
                category: None,
                tool_calls: 0,
            };
            if let Some(view) = self.conversation.view_for_mut(key) {
                activity.tool_calls = view.message_usage().activity.tool_calls;
                'scan: for item in view.items.iter().rev() {
                    for child in item.children.iter().rev() {
                        if child.status == ItemStatus::Running {
                            activity.label = Some(child.label.clone());
                            activity.category = Some(projection::ToolCategory::from(child.kind));
                            break 'scan;
                        }
                    }
                }
            }
            next.insert(key.clone(), activity);
        }
        self.children.activities = next;
        // Always sync: `activities` was mutated in place above (ended
        // children removed) before this comparison, so a change-only guard
        // here would leave finished children in the published map.
        self.publication.child_activity = std::sync::Arc::new(self.children.activities.clone());
    }
}
