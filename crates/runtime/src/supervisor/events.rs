//! Server event application: envelopes, queued drains and event identity.

use super::location_catalogs::CatalogKind;
use super::revert::CommitState;
use super::{Actor, CatalogField, Input};
use crate::snapshot::DiagnosticKind;
use crate::snapshot::ExecutionResult;
use crate::snapshot::Proof;
use crate::snapshot::SessionActivity;
use ::interactions::FormKey;
use ::interactions::PermissionKey;
use harness_api::ContentUpdate;
use harness_api::NoticeSeverity;
use harness_api::ServerChange;
use harness_api::ServerEvent;
use identity::SessionKey;
use tokio::sync::mpsc;
use tracing::debug;

/// What [`Actor::reconcile_session`] re-reads.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ReconcileScope {
    /// Only the transcript tail.
    Transcript,
    /// The transcript tail and the session's server inbox.
    TranscriptAndInbox,
}

/// Whether an observation stamped `observed_ms` is older than the
/// status this actor already stamped `stamped_ms`.
///
/// Only a stamped observation can be older: an unstamped carried
/// state (stamp 0, from a list) protects nothing, and an unstamped
/// incoming observation (0, from an event with no server time)
/// cannot prove an order, so it applies as before rather than
/// inventing one.
fn observation_is_stale(stamped_ms: i64, observed_ms: i64) -> bool {
    stamped_ms > 0 && observed_ms > 0 && observed_ms < stamped_ms
}

impl Actor {
    /// Applies one server-reported activity to the exact owned session.
    ///
    /// The catalog is the only status owner. An unknown session triggers one
    /// catalog refresh instead of guessing; an older event for a session we
    /// already observed is ignored.
    fn apply_session_activity(
        &mut self,
        session_id: &identity::SessionId,
        activity: SessionActivity,
        observed_ms: i64,
    ) {
        let key = SessionKey::new(self.config.server, session_id.clone());
        let Some(index) = self
            .sessions
            .all
            .iter()
            .position(|summary| summary.key == key)
        else {
            self.refresh_sessions();
            return;
        };
        if observation_is_stale(self.sessions.all[index].status_observed_ms, observed_ms) {
            return;
        }
        let busy = activity.is_working();
        let cleared = if busy {
            self.clear_inbox_error()
        } else {
            false
        };
        self.mark_session(&key, CatalogField::Activity);
        let summary = &mut self.sessions.all[index];
        let changed = summary.activity != activity || summary.busy != busy;
        if busy && !summary.busy {
            // New work: how the previous turn ended no longer describes the
            // session, and not every server reports how this one will.
            summary.last_execution = None;
        }
        summary.activity = activity;
        summary.busy = busy;
        // The busy instant is server-reported only: a busy observation
        // without a timestamp never invents one from the local clock, and
        // an idle observation leaves the last reported value in place.
        if busy && observed_ms > 0 && summary.busy_ms.is_none() {
            summary.busy_ms = Some(observed_ms as f64);
        }
        // An unstamped event (0) must not erase a stamped observation:
        // keeping the maximum preserves the stale protection.
        summary.status_observed_ms = summary.status_observed_ms.max(observed_ms);
        if !changed {
            // The observation is newer even when the visible value is not;
            // future list responses must see that this session was observed.
            if cleared {
                self.publish();
            }
            return;
        }
        self.publication.sessions_revision = self.publication.sessions_revision.wrapping_add(1);
        self.publish();
    }

    /// Applies one lifetime usage reading to the exact owned session.
    ///
    /// Usage is cumulative, so the whole reading replaces the previous one.
    /// A stamped event older than the newest applied reading is ignored; an
    /// unstamped event cannot prove an order and applies without erasing the
    /// stamp.
    fn apply_session_usage(
        &mut self,
        session_id: &identity::SessionId,
        cost: f64,
        tokens: harness_api::Usage,
        observed_ms: i64,
    ) {
        let key = SessionKey::new(self.config.server, session_id.clone());
        let Some(index) = self
            .sessions
            .all
            .iter()
            .position(|summary| summary.key == key)
        else {
            return;
        };
        let stamped_ms = self
            .sessions
            .usage_observed_ms
            .get(&key)
            .copied()
            .unwrap_or(0);
        if observation_is_stale(stamped_ms, observed_ms) {
            return;
        }
        self.mark_session(&key, CatalogField::Usage);
        let summary = &mut self.sessions.all[index];
        let changed = summary.cost != Some(cost) || summary.tokens != tokens;
        summary.cost = Some(cost);
        summary.tokens = tokens;
        let stamp = stamped_ms.max(observed_ms);
        if stamp > 0 {
            self.sessions.usage_observed_ms.insert(key, stamp);
        }
        if changed {
            self.publication.sessions_revision = self.publication.sessions_revision.wrapping_add(1);
            self.publish();
        }
    }

    /// Records the permission mode a session now runs under.
    fn apply_permission_mode(
        &mut self,
        session_id: &identity::SessionId,
        mode: harness_api::PermissionMode,
    ) {
        let key = SessionKey::new(self.config.server, session_id.clone());
        let Some(summary) = self
            .sessions
            .all
            .iter_mut()
            .find(|summary| summary.key == key)
        else {
            return;
        };
        if summary.permission_mode.replace(mode) != Some(mode) {
            self.publication.sessions_revision = self.publication.sessions_revision.wrapping_add(1);
            self.publish();
        }
    }

    /// Applies one execution phase to the exact owned session.
    fn apply_session_execution(
        &mut self,
        session_id: &identity::SessionId,
        phase: harness_api::ExecutionPhase,
        observed_ms: i64,
    ) {
        let key = SessionKey::new(self.config.server, session_id.clone());
        let Some(index) = self
            .sessions
            .all
            .iter()
            .position(|summary| summary.key == key)
        else {
            self.refresh_sessions();
            return;
        };
        // A stale terminal phase must not idle the session or pause
        // its queue over a newer status already applied.
        if observation_is_stale(self.sessions.all[index].status_observed_ms, observed_ms) {
            return;
        }
        let terminal = ExecutionResult::from_phase(phase);
        let cleared = if terminal.is_none() {
            self.clear_inbox_error()
        } else {
            false
        };
        self.mark_session(&key, CatalogField::Activity);
        let summary = &mut self.sessions.all[index];
        match terminal {
            Some(result) => {
                let changed = summary.last_execution != Some(result)
                    || summary.activity != SessionActivity::Idle;
                summary.last_execution = Some(result);
                summary.activity = SessionActivity::Idle;
                summary.busy = false;
                // An unstamped event (0) must not erase a stamped observation:
                // keeping the maximum preserves the stale protection.
                summary.status_observed_ms = summary.status_observed_ms.max(observed_ms);
                self.live.forget(&key);
                if changed {
                    self.publication.sessions_revision =
                        self.publication.sessions_revision.wrapping_add(1);
                    self.publish();
                }
                let stopped = match result {
                    ExecutionResult::Succeeded => None,
                    ExecutionResult::Failed | ExecutionResult::Unknown => {
                        Some(storage_redb::QueuePause::Failed)
                    }
                    ExecutionResult::Interrupted => Some(storage_redb::QueuePause::Interrupted),
                };
                self.queue_turn_ended(&key, stopped);
            }
            None => {
                let changed = summary.activity != SessionActivity::Busy;
                if !summary.busy {
                    summary.last_execution = None;
                }
                summary.activity = SessionActivity::Busy;
                summary.busy = true;
                if observed_ms > 0 && summary.busy_ms.is_none() {
                    summary.busy_ms = Some(observed_ms as f64);
                }
                // An unstamped event (0) must not erase a stamped observation:
                // keeping the maximum preserves the stale protection.
                summary.status_observed_ms = summary.status_observed_ms.max(observed_ms);
                if changed || cleared {
                    self.publication.sessions_revision =
                        self.publication.sessions_revision.wrapping_add(1);
                    self.publish();
                }
            }
        }
    }

    /// Records one benign diagnostic, keeping only the newest sixteen, and
    /// publishes the change. Diagnostics carry no user content, only the
    /// server's notice text or an event type name.
    fn push_diagnostic(&mut self, kind: DiagnosticKind, text: String, at_ms: i64) {
        self.publication.diagnostics_revision =
            self.publication.diagnostics_revision.wrapping_add(1);
        self.connection
            .diagnostics
            .push_back(crate::snapshot::Diagnostic { kind, text, at_ms });
        while self.connection.diagnostics.len() > 16 {
            self.connection.diagnostics.pop_front();
        }
        self.publish();
    }

    pub(super) async fn apply_server_event(
        &mut self,
        event: ServerEvent,
        inputs: &mut mpsc::Receiver<Input>,
    ) {
        // OC-13#13: producers build through the validating
        // constructors, and the supervisor re-checks at ingestion so
        // a literal-built or mismatched event can never be applied
        // to the wrong session.
        if let Err(error) = event.validate() {
            self.connection.last_error =
                Some(format!("inconsistent server event dropped: {error}"));
            self.publish();
            return;
        }
        let created_ms = event.created.map_or(0, |created| created as i64);
        if created_ms > self.connection.server_now_ms {
            self.connection.server_now_ms = created_ms;
        }
        if let ServerChange::Undecodable(error) = &event.change {
            self.connection.last_error = Some(format!("event decode failure: {error}"));
            self.refresh(inputs).await;
            return;
        }
        if let ServerChange::Notice { severity, text } = &event.change {
            // The server's own error is the connection's last error, shown
            // the way any failed request is. Info and warnings are benign
            // and stay out of the user's face as diagnostics.
            match severity {
                NoticeSeverity::Error => {
                    self.connection.last_error = Some(text.clone());
                    self.publish();
                }
                _ => self.push_diagnostic(DiagnosticKind::DaemonNotice, text.clone(), created_ms),
            }
            return;
        }
        if let ServerChange::SessionDiagnostic {
            session,
            diagnostic,
        } = &event.change
        {
            // A frame the adapter could not place belongs to one session's
            // transcript. Record it there when the session is loaded; with no
            // view, the connection's bounded list keeps the kind only.
            let key = SessionKey::new(self.config.server, session.clone());
            if let Some(view) = self.conversation.view_for_mut(&key) {
                view.store.record_diagnostics([diagnostic.clone()]);
                self.publish();
            } else {
                let text = format!("session diagnostic: {}", diagnostic.kind());
                self.push_diagnostic(DiagnosticKind::SessionDiagnostic, text, created_ms);
            }
            return;
        }
        if let ServerChange::Unknown(kind) = &event.change {
            // Benign: the server named an event this build does not
            // recognize. Record its type (never its payload, which can be
            // user content) as a bounded diagnostic for /status and logs;
            // it must not become a user-facing error in `last_error`.
            // One entry per kind per epoch: a burst of the same unknown
            // event diagnoses once, a new kind diagnoses again.
            if self.connection.diagnosed_kinds.insert(kind.clone()) {
                let text = if kind.is_empty() {
                    "unrecognized server event".to_owned()
                } else {
                    format!("unrecognized server event: {kind}")
                };
                self.push_diagnostic(DiagnosticKind::UnknownEvent, text, created_ms);
            }
            return;
        }

        // Transcript first: this event's live change folds after its own
        // transcript change, and a live publish may only show the live state
        // once the transcript has caught up (or the session is held).
        if let Some(content) = &event.content {
            self.apply_content_update(content);
        }

        // Job lifecycle: a finished step or tool, or idle, can end a job; a
        // tool call can start one the server lists a moment later.
        match &event.change {
            ServerChange::ToolCalled { session } => {
                // One immediate read and one deferred read, as Margarita does
                // (docs/26-job-state-lifecycle.md, "Job request timing").
                let key = SessionKey::new(self.config.server, session.clone());
                self.note_job_event(&key);
                self.probe_jobs_later(&key);
            }
            ServerChange::ToolFinished { session } | ServerChange::SessionIdle { session } => {
                let key = SessionKey::new(self.config.server, session.clone());
                self.note_job_event(&key);
            }
            _ => {}
        }

        match &event.change {
            ServerChange::PermissionAsked(request) => {
                if let Err(error) = request.validate() {
                    self.connection.last_error =
                        Some(format!("unanswerable permission request dropped: {error}"));
                    self.publish();
                    return;
                }
                let key = SessionKey::new(self.config.server, request.session_id.clone());
                let binding = self.binding_for(&key);
                self.note_pending_change(&key);
                drop(self.interactions.store.upsert_permission(
                    key,
                    self.connection.epoch,
                    binding,
                    request.clone(),
                ));
                self.publish();
            }
            ServerChange::PermissionReplied { session, request } => {
                let key = PermissionKey::new(
                    SessionKey::new(self.config.server, session.clone()),
                    request.clone(),
                );
                self.note_pending_change(key.session());
                self.interactions.store.remove_permission(&key);
                self.publish();
            }
            ServerChange::LocationFormsChanged { created } => {
                // A location-owned form carries no directory on the event. Do
                // not invent a session for it, or remove an arbitrary
                // location's form with the same id; re-list every location.
                if *created {
                    self.catalogs
                        .capabilities
                        .record(harness_api::Feature::LocationFormEvents, Proof::Proven);
                }
                self.interactions.live_changes += 1;
                if let Some(client) = self.connection.client.clone() {
                    self.spawn_location_pending(&client);
                }
                self.publish();
            }
            ServerChange::FormCreated(form) => {
                let key = SessionKey::new(self.config.server, form.session_id.clone());
                let binding = self.binding_for(&key);
                self.note_pending_change(&key);
                drop(self.interactions.store.upsert_form(
                    key,
                    self.connection.epoch,
                    binding,
                    form.clone(),
                ));
                self.publish();
            }
            ServerChange::FormReplied { session, form }
            | ServerChange::FormCancelled { session, form } => {
                let key = FormKey::new(
                    SessionKey::new(self.config.server, session.clone()),
                    form.clone(),
                );
                self.note_pending_change(key.session());
                self.interactions.store.remove_form(&key);
                self.publish();
            }
            ServerChange::InboxEnqueued { session } | ServerChange::InboxChanged { session } => {
                let key = SessionKey::new(self.config.server, session.clone());
                self.invalidate_inbox(&key);
                if self.sessions.active_key.as_ref() == Some(&key) {
                    if let Some(client) = self.connection.client.clone() {
                        self.request_inbox(client, key);
                    }
                }
                self.publish();
            }
            ServerChange::InboxDelivered {
                session: session_id,
                input: inbox_id,
            } => {
                let key = SessionKey::new(self.config.server, session_id.clone());
                let applied = self
                    .interactions
                    .inboxes
                    .apply_delivery(&key, inbox_id, None);
                if !applied {
                    self.invalidate_inbox(&key);
                }
                if self.sessions.active_key.as_ref() == Some(&key) {
                    self.publish_inbox();
                    // Delivery removes the queue row but carries no message
                    // body. Fetch the delivered message by identity so the
                    // reader sees their own prompt without waiting for the
                    // turn to end.
                    if let Some(client) = self.connection.client.clone() {
                        if let Some(view) = self.conversation.view_for_mut(&key) {
                            let after = view
                                .delivery_tail
                                .clone()
                                .or_else(|| view.store.last_message_id());
                            let ticket = view.store.snapshot_ticket();
                            view.delivery_tail =
                                harness_api::ItemId::try_new(key.clone(), None, inbox_id.as_str())
                                    .ok();
                            self.request_delivered_message(
                                client,
                                key,
                                inbox_id.clone(),
                                after,
                                ticket,
                            );
                        }
                    }
                }
                self.publish();
            }
            ServerChange::RevertStaged {
                session: session_id,
                revert,
            } => {
                self.apply_revert_event(
                    session_id,
                    Some(revert.clone()),
                    CommitState::Pending,
                    inputs,
                )
                .await;
            }
            ServerChange::RevertCleared {
                session: session_id,
            } => {
                self.apply_revert_event(session_id, None, CommitState::Pending, inputs)
                    .await;
            }
            ServerChange::RevertCommitted {
                session: session_id,
            } => {
                self.apply_revert_event(session_id, None, CommitState::Committed, inputs)
                    .await;
            }
            ServerChange::ShellChanged {
                session: session_id,
            } => {
                let key = SessionKey::new(self.config.server, session_id.clone());
                self.note_job_event(&key);
            }
            ServerChange::GoalChanged {
                session: session_id,
                goal,
            } => {
                self.apply_goal_change(session_id, goal.clone());
            }
            ServerChange::NativeGoalChanged { session, goal } => {
                self.apply_native_goal_change(session, goal.clone());
            }
            ServerChange::CompactionStarted { .. }
            | ServerChange::CompactionEnded { .. }
            | ServerChange::CompactionFailed { .. } => {
                self.apply_compaction_event(&event.change, inputs).await;
            }
            ServerChange::InboxCancelled {
                session: session_id,
                input: inbox_id,
            } => {
                self.apply_compaction_event(&event.change, inputs).await;
                let key = SessionKey::new(self.config.server, session_id.clone());
                let applied = self
                    .interactions
                    .inboxes
                    .apply_delivery(&key, inbox_id, None);
                if !applied {
                    self.invalidate_inbox(&key);
                }
                if self.sessions.active_key.as_ref() == Some(&key) {
                    self.publish_inbox();
                }
                self.publish();
            }
            ServerChange::InboxDeliveryChanged {
                session: session_id,
                input: inbox_id,
                delivery,
            } => {
                let key = SessionKey::new(self.config.server, session_id.clone());
                match *delivery {
                    Some(delivery) => {
                        let applied = self.interactions.inboxes.apply_delivery(
                            &key,
                            inbox_id,
                            Some(delivery),
                        );
                        if !applied {
                            self.invalidate_inbox(&key);
                        }
                    }
                    None => self.invalidate_inbox(&key),
                }
                if self.sessions.active_key.as_ref() == Some(&key) {
                    self.publish_inbox();
                }
                self.publish();
            }
            ServerChange::SessionStatus {
                session: session_id,
                status,
            } => {
                self.apply_session_activity(
                    session_id,
                    SessionActivity::from_status(status),
                    created_ms,
                );
            }
            ServerChange::SessionExecution {
                session: session_id,
                phase,
            } => {
                self.apply_session_execution(session_id, *phase, created_ms);
            }
            ServerChange::SessionCreated => {
                self.refresh_sessions();
                self.publish();
            }
            ServerChange::SessionDeleted {
                session: session_id,
            } => {
                let deleted = SessionKey::new(self.config.server, session_id.clone());
                self.mark_session(&deleted, CatalogField::Deletion);
                self.sessions.all.retain(|summary| summary.key != deleted);
                self.sessions.bindings.remove(&deleted);
                self.forget_deleted_children(&deleted);
                self.interactions.store.mark_session_stale(&deleted);
                self.ledger.forget(&deleted);
                self.retire_inbox(&deleted);
                self.compactions.forget(&deleted);
                self.goals.forget(&deleted);
                self.jobs.forget(&deleted);
                self.reverts.forget(&deleted);
                self.queues.forget(&deleted);
                self.sessions.usage_observed_ms.remove(&deleted);
                self.interactions.pending_reads.remove(&deleted);
                self.turn_work.forget(&deleted);
                self.live.forget(&deleted);
                if self.sessions.active_key.as_ref() == Some(&deleted) {
                    self.sessions.active_key = None;
                    self.conversation.release();
                    self.publish_inbox();
                    self.clear_background_intent();
                }
                self.abort_history(&deleted);
                self.clear_shell_session_state(&deleted);
                self.conversation.remove(&deleted);
                self.persist_sessions();
                self.publish();
            }
            ServerChange::SessionArchived {
                session: session_id,
                archived,
            } => {
                let key = SessionKey::new(self.config.server, session_id.clone());
                self.mark_session(&key, CatalogField::Archive);
                if let Some(summary) = self
                    .sessions
                    .all
                    .iter_mut()
                    .find(|summary| summary.key == key)
                {
                    summary.archived = *archived;
                } else {
                    self.refresh_sessions();
                }
                self.persist_sessions();
                self.publish();
            }
            ServerChange::SessionRenamed {
                session: session_id,
                title,
            } => {
                let key = SessionKey::new(self.config.server, session_id.clone());
                self.mark_session(&key, CatalogField::Title);
                if let Some(summary) = self
                    .sessions
                    .all
                    .iter_mut()
                    .find(|summary| summary.key == key)
                {
                    summary.title = title.clone();
                } else {
                    self.refresh_sessions();
                }
                self.persist_sessions();
                self.publish();
            }
            ServerChange::SessionMoved {
                session: session_id,
                project: project_id,
                directory,
            } => {
                let moved = SessionKey::new(self.config.server, session_id.clone());
                // The move changes only this session's project/location
                // binding. Pending actions for sibling sessions on the same
                // connection stay valid.
                self.mark_session(&moved, CatalogField::Binding);
                self.bump_binding(&moved);
                self.abort_history(&moved);
                if let Some(summary) = self
                    .sessions
                    .all
                    .iter_mut()
                    .find(|summary| summary.key == moved)
                {
                    summary.project_id = project_id.clone();
                    summary.location = directory.clone();
                } else {
                    self.refresh_sessions();
                }
                self.interactions.store.mark_session_stale(&moved);
                self.invalidate_inbox(&moved);
                self.persist_sessions();
                if self.sessions.active_key.as_ref() == Some(&moved) {
                    // Reconcile the moved conversation before accepting any
                    // location-sensitive mutation. `load_session` advances the
                    // binding again, so targets captured before the move stay
                    // stale even if the reader returns to the same route.
                    self.load_session(moved, inputs).await;
                } else if self.conversation.view_for(&moved).is_some() {
                    let binding = self.binding_for(&moved);
                    if let Some(view) = self.conversation.view_for_mut(&moved) {
                        view.binding = binding;
                        view.history_error =
                            Some("session moved; history needs reconciliation".into());
                    }
                    self.request_history_tail(moved);
                }
                self.publish();
            }
            ServerChange::SessionIdle {
                session: session_id,
            } => {
                self.apply_session_activity(session_id, SessionActivity::Idle, created_ms);
                let idle = SessionKey::new(self.config.server, session_id.clone());
                self.live.forget(&idle);
                if let Some(view) = self.conversation.view_for_mut(&idle) {
                    view.store.end_live_streams();
                }
                self.settle_compaction_after_idle(&idle);
                // An idle notification does not release the queue's hold:
                // Codex also sends it for thread/compacted and thread/reverted
                // during a running turn. Only a terminal execution ends it.
                self.dispatch_queued(&idle);
                if self
                    .sessions
                    .active_key
                    .as_ref()
                    .is_some_and(|active| active.session() == session_id)
                {
                    self.clear_background_intent();
                    self.reload_active(inputs).await;
                    self.flush_persisted();
                } else {
                    let key = SessionKey::new(self.config.server, session_id.clone());
                    if self.conversation.view_for(&key).is_some() {
                        self.request_history_tail(key);
                    }
                }
            }
            ServerChange::TurnPlan {
                session,
                turn,
                explanation,
                steps,
            } => {
                let key = SessionKey::new(self.config.server, session.clone());
                self.turn_work.update(key, turn, |work| {
                    work.explanation = explanation.clone();
                    work.plan = steps.clone();
                });
                self.publish();
            }
            ServerChange::TurnDiff {
                session,
                turn,
                diff,
            } => {
                let key = SessionKey::new(self.config.server, session.clone());
                self.turn_work
                    .update(key, turn, |work| work.diff = Some(diff.clone()));
                self.publish();
            }
            ServerChange::LiveTextDelta { session, .. }
            | ServerChange::LiveToolInputDelta { session, .. }
            | ServerChange::LiveToolOutput { session, .. }
            | ServerChange::LiveActivity { session, .. }
            | ServerChange::LiveTaskActivity { session, .. }
            | ServerChange::LiveStreamStarted { session, .. }
            | ServerChange::LiveStreamReset { session, .. }
            | ServerChange::CommandOutput { session, .. } => {
                let key = SessionKey::new(self.config.server, session.clone());
                if self.live.apply(key, &event.change) {
                    self.publish();
                }
            }
            // The turn ended with the core, and nothing else will say so.
            ServerChange::CoreExited {
                session,
                during_turn: true,
                ..
            } => {
                self.apply_session_execution(
                    session,
                    harness_api::ExecutionPhase::Failed,
                    created_ms,
                );
            }
            ServerChange::AccountChanged => {
                self.queues.disarm_all();
                self.publish();
            }
            ServerChange::Reload => {
                self.refresh(inputs).await;
            }
            ServerChange::CatalogChanged { kind, .. } => {
                // Catalogs are per location and the event names none: re-read
                // the kind for every cached location. A kind this build has no
                // catalog for is retained by the adapter and ignored here.
                let kind = match kind {
                    harness_api::CatalogChangeKind::Models => Some(CatalogKind::Models),
                    harness_api::CatalogChangeKind::Agents => Some(CatalogKind::Agents),
                    harness_api::CatalogChangeKind::Commands => Some(CatalogKind::Commands),
                    harness_api::CatalogChangeKind::Mcp => Some(CatalogKind::Mcp),
                    // The skill catalog is cached, so a change refreshes
                    // it. The Codex adapter also invalidates its own
                    // listing cache.
                    harness_api::CatalogChangeKind::Skills => Some(CatalogKind::Skills),
                    harness_api::CatalogChangeKind::Other(_) => None,
                };
                if let Some(kind) = kind {
                    self.refresh_catalog_kind(kind);
                }
            }
            ServerChange::UsageUpdated {
                session,
                cost,
                tokens,
            } => {
                self.apply_session_usage(session, *cost, *tokens, created_ms);
            }
            ServerChange::PermissionModeChanged { session, mode } => {
                self.apply_permission_mode(session, *mode);
            }
            // Only this message is stale: read it alone and fold it in. A
            // failed read falls back to the session's history refresh.
            ServerChange::MessageStale { session, message } => {
                let key = SessionKey::new(self.config.server, session.clone());
                self.request_message_read(key, message.clone());
            }
            // This session's messages changed without naming one message:
            // refresh only its transcript, never the whole server state.
            ServerChange::SessionMessagesStale { session } => {
                let key = SessionKey::new(self.config.server, session.clone());
                if self.conversation.view_for(&key).is_some() {
                    self.request_history_tail(key);
                } else {
                    self.ledger.mark_dirty(&key);
                }
                self.publish();
            }
            // Summary progress is kept on the session's compaction state. It
            // is not published yet: a new phase is the only visible change.
            ServerChange::CompactionProgress { session, text } => {
                let key = SessionKey::new(self.config.server, session.clone());
                if self.compactions.append_progress(key, text) {
                    self.publish();
                }
            }
            _ => {}
        }

        if let Some(session_id) = event.history_hint() {
            let key = SessionKey::new(self.config.server, session_id.clone());
            self.reconcile_history_hint(key);
        }
    }

    fn reconcile_history_hint(&mut self, key: SessionKey) {
        if !self.sessions.all.iter().any(|summary| summary.key == key) {
            if !self.sessions.refresh_pending {
                self.refresh_sessions();
            }
            return;
        }
        self.reconcile_session(key, ReconcileScope::Transcript);
    }

    /// Re-reads authoritative state for exactly one session.
    ///
    /// A resident view is marked stale and its tail is read now; an
    /// unresident one is marked dirty and read when a reader next acquires
    /// it. With [`ReconcileScope::TranscriptAndInbox`] the session's queue
    /// cache is invalidated and, when online, re-listed. No other session's
    /// view, inbox or selection is touched, and nothing is resent.
    pub(super) fn reconcile_session(&mut self, key: SessionKey, scope: ReconcileScope) {
        if scope == ReconcileScope::TranscriptAndInbox {
            self.invalidate_inbox(&key);
            if let Some(client) = self.connection.client.clone() {
                self.request_inbox(client, key.clone());
            }
        }
        if let Some(view) = self.conversation.view_for_mut(&key) {
            view.history_error = Some("server state requires history reconciliation".into());
            self.request_history_tail(key);
        } else {
            self.ledger.mark_dirty(&key);
        }
        self.publish();
    }

    /// Resumes held sessions once a catalog refresh has landed.
    ///
    /// Deferred updates replay in arrival order for each session the catalog
    /// now names. A replay that reaches a resident view releases the hold
    /// (its live state publishes again); one that finds no view holds the
    /// session until a history read. A session that lost an update waits
    /// for that read, which is requested here when a view exists.
    pub(super) fn resume_held_transcripts(&mut self) {
        for key in self.live.held_keys() {
            if !self.sessions.all.iter().any(|summary| summary.key == key) {
                continue;
            }
            if self.live.is_lost(&key) {
                self.reconcile_session(key, ReconcileScope::Transcript);
                continue;
            }
            let Some(held) = self.live.take_held(&key) else {
                continue;
            };
            for update in &held.deferred {
                self.apply_content_update(update);
            }
        }
    }

    /// Reduces a transcript event into its owning resident view.
    fn apply_content_update(&mut self, content: &ContentUpdate) {
        let key = SessionKey::new(self.config.server, content.session.clone());
        if !self.sessions.all.iter().any(|summary| summary.key == key) {
            // Coalesce unknown-owner events into the catalog read already in
            // progress; do not manufacture a session or retain arbitrary IDs.
            // The change is kept for replay when the catalog names the session,
            // and its live state is held until then.
            if !matches!(content.event, Ok(None)) {
                self.live.hold(&key, Some(content.clone()));
            }
            if !self.sessions.refresh_pending {
                self.refresh_sessions();
            }
            return;
        }
        let translated = match &content.event {
            Ok(Some(event)) => event,
            Ok(None) => return,
            Err(error) => {
                // Not the reader's problem: the read below repairs it, and
                // reports its own failure.
                debug!(%error, "conversation translation failed; reading history again");
                self.live.hold(&key, None);
                self.request_history_tail(key);
                return;
            }
        };
        let applied = self
            .conversation
            .view_for_mut(&key)
            .map(|view| view.store.apply_event(translated));
        let Some(applied) = applied else {
            self.live.hold(&key, None);
            self.ledger.mark_dirty(&key);
            self.publish();
            return;
        };
        match applied {
            Ok(conversations::EventOutcome::Changed { .. }) => {
                // A committed entry supersedes its live counterpart: the
                // live region must not keep stale reasoning or a finished
                // tool's tail until the turn ends.
                self.live.retire_committed(&key, translated.change());
                if self.requests.history_tails.contains_key(&key)
                    || self.requests.history_older.contains_key(&key)
                {
                    self.requests.history_dirty.insert(key.clone());
                }
                self.refresh_projection_for(&key);
                // An adapter whose entries are qualified by turn names them in
                // the change itself.
                if let Some(item) = translated.change().item() {
                    self.persist_message_for(&key, item);
                } else if let Ok(item) =
                    harness_api::ItemId::try_new(key.clone(), None, content.message.as_str())
                {
                    self.persist_message_for(&key, &item);
                }
                if self.sessions.active_key.as_ref() == Some(&key) {
                    self.note_shell_transition(&key);
                }
                self.publish();
            }
            Ok(conversations::EventOutcome::Ignored(_)) => {}
            Err(error) => {
                self.live.hold(&key, None);
                if self.requests.history_tails.contains_key(&key)
                    || self.requests.history_older.contains_key(&key)
                {
                    self.requests.history_dirty.insert(key.clone());
                }
                self.connection.last_error = Some(format!("conversation update rejected: {error}"));
                if let Some(view) = self.conversation.view_for_mut(&key) {
                    view.history_error = Some("conversation update rejected; reconciling".into());
                }
                self.request_history_tail(key);
                self.publish();
            }
        }
    }

    /// Applies events already queued before a history completion is merged.
    ///
    /// The request task and the SSE pump feed two channels; this drains the
    /// event channel first so a delta the page already contains is in the
    /// store when the snapshot ticket is compared. The event stays queued for
    /// its other effects, without the content: a live fragment has no native id
    /// to recognise it by, so applying it again would repeat its text.
    pub(super) fn absorb_queued_events(&mut self, inputs: &mut mpsc::Receiver<Input>) {
        while let Ok(mut input) = inputs.try_recv() {
            if let Input::Event { epoch, event } = &mut input {
                if *epoch == self.connection.epoch {
                    if let Some(session_id) = event.history_hint() {
                        let key = SessionKey::new(self.config.server, session_id.clone());
                        if self.requests.history_tails.contains_key(&key)
                            || self.requests.history_older.contains_key(&key)
                        {
                            self.requests.history_dirty.insert(key);
                        }
                    }
                    if let Some(content) = event.content.take() {
                        self.apply_content_update(&content);
                    }
                }
            }
            self.deferred_inputs.push_back(input);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::sessions::summary_from_info;
    use super::super::sessions::ListCompleteness;
    use super::super::Actor;
    use super::observation_is_stale;
    use crate::snapshot::Capabilities;
    use crate::snapshot::ConnectionStatus;
    use crate::snapshot::ExecutionResult;
    use crate::snapshot::ServerSnapshot;
    use crate::snapshot::SessionActivity;
    use crate::snapshot::SessionSummary;
    use harness_api::BackendError;
    use harness_api::Connection;
    use harness_api::Connector;
    use harness_api::ContentUpdate;
    use harness_api::ExecutionPhase;
    use harness_api::ServerChange;
    use harness_api::ServerEvent;
    use harness_api::SessionRecord;
    use harness_api::Usage;
    use identity::ConnectionEpoch;
    use identity::ProjectId;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use tokio::sync::mpsc;
    use tokio::sync::watch;

    /// A connector the test actor never dials: `Actor::new` only stores it.
    #[derive(Debug)]
    struct NeverConnector;

    impl Connector for NeverConnector {
        fn connect(
            &self,
            _server: ServerId,
            _epoch: ConnectionEpoch,
        ) -> Result<Arc<dyn Connection>, BackendError> {
            Err(BackendError::decode("test actor never connects"))
        }
    }

    fn busy_summary(server: ServerId, session: SessionId, stamped_ms: i64) -> SessionSummary {
        let mut summary = summary_from_info(
            server,
            SessionRecord {
                id: session,
                parent: None,
                project: ProjectId::try_new("prj_test").expect("project id"),
                agent: None,
                model: None,
                permission_policy: None,
                pending_agent: None,
                pending_model: None,
                cost: None,
                tokens: Usage::default(),
                outcome: None,
                title: None,
                directory: "/work".into(),
                revert: None,
                busy_ms: Some(150.0),
                idle_ms: None,
                updated_ms: 1.0,
                viewed: false,
                archived: false,
                status_detail: None,
            },
        );
        assert_eq!(summary.activity, SessionActivity::Busy);
        summary.status_observed_ms = stamped_ms;
        summary
    }

    /// An actor holding one busy session stamped at 200, with its
    /// client queue armed and held as a live dispatch leaves it.
    fn actor_with_busy_session() -> (Actor, SessionKey, SessionId) {
        let (actor, key, session, _completions, _advisories, _inputs) = actor_with_channels();
        (actor, key, session)
    }

    /// The same actor with its completion, advisory and input channels kept
    /// open.
    fn actor_with_channels() -> (
        Actor,
        SessionKey,
        SessionId,
        mpsc::Receiver<super::super::TrackedCompletion>,
        mpsc::Receiver<super::super::TrackedCompletion>,
        mpsc::Receiver<super::Input>,
    ) {
        let server = ServerId::new();
        let session = SessionId::try_new("ses_test").expect("session id");
        let key = SessionKey::new(server, session.clone());
        let initial = Arc::new(ServerSnapshot {
            server,
            epoch: ConnectionEpoch::INITIAL,
            status: ConnectionStatus::Connecting,
            version: None,
            server_now_ms: 0,
            sessions: Arc::from(Vec::new()),
            resources: Arc::from(Vec::new()),
            models: Arc::from(Vec::new()),
            agents: Arc::from(Vec::new()),
            commands: Arc::from(Vec::new()),
            mcp_servers: Arc::from(Vec::new()),
            location_catalogs: Arc::from(Vec::new()),
            capabilities: Capabilities::default(),
            prompt_policy: harness_api::PromptPolicy::default(),
            inbox: Arc::from(Vec::new()),
            queue: None,
            turn_work: None,
            live: None,
            live_revision: 0,
            active: None,
            revert_phase: None,
            jobs: Default::default(),
            goal: Default::default(),
            compaction: None,
            permissions: Arc::from(Vec::new()),
            forms: Arc::from(Vec::new()),
            location_forms: Arc::from(Vec::new()),
            shell_outputs: Arc::from(Vec::new()),
            last_error: None,
            diagnostics: Arc::from(Vec::new()),
            child_activity: BTreeMap::new(),
            transcript_revision: 0,
            sessions_revision: 0,
            resources_revision: 0,
            interactions_revision: 0,
            inbox_revision: 0,
            catalog_revision: 0,
            shell_output_revision: 0,
            connection_revision: 0,
            publication_revision: 0,
        });
        let (updates, _updates_rx) = watch::channel(initial);
        let (inputs, inputs_rx) = mpsc::channel(8);
        let (completions, completions_rx) = mpsc::channel(8);
        let (advisories, advisories_rx) = mpsc::channel(8);
        let config = super::super::SupervisorConfig {
            server,
            connection: super::super::ConnectionSpec {
                connector: Arc::new(NeverConnector),
            },
            initial_session: None,
            storage: None,
            residency: super::super::ResidencyBudget::default(),
        };
        let mut actor = Actor::new(
            config,
            updates,
            inputs,
            completions,
            advisories,
            Arc::new(super::super::RequestCounters::default()),
        );
        actor
            .sessions
            .all
            .push(busy_summary(server, session.clone(), 200));
        actor
            .queues
            .arm_and_hold_for_test(key.clone(), ConnectionEpoch::INITIAL);
        (
            actor,
            key,
            session,
            completions_rx,
            advisories_rx,
            inputs_rx,
        )
    }

    fn summary_for<'a>(actor: &'a Actor, key: &SessionKey) -> &'a SessionSummary {
        actor
            .sessions
            .all
            .iter()
            .find(|summary| &summary.key == key)
            .expect("test session")
    }

    /// A tool-output transcript change for `session` whose tool row is not
    /// in any loaded view, so the change is deferred to a history reload.
    fn deferred_tool_output(key: &SessionKey, session: &SessionId) -> ServerEvent {
        use harness_api::ConversationChange;
        use harness_api::ConversationEvent;
        use harness_api::ItemId;
        use harness_api::MessageId;
        use harness_api::ToolTarget;

        let message = MessageId::try_new(key.clone(), "msg_1").expect("message id");
        let item = ItemId::try_new(key.clone(), None, "item_1").expect("item id");
        let target = ToolTarget::new(item, message.clone(), "call_1".into()).expect("target");
        let change = ConversationChange::ToolOutputDelta {
            target,
            delta: "out".into(),
        };
        let translated = ConversationEvent::new(None, change).expect("conversation event");
        let content = ContentUpdate::new(
            session.clone(),
            identity::MessageId::try_new("msg_1").expect("message id"),
            harness_api::PartDelivery::Complete,
            Ok(Some(translated)),
        )
        .expect("content update");
        ServerEvent::new(
            None,
            ServerChange::LiveToolOutput {
                session: session.clone(),
                turn: Some("t-1".into()),
                tool_call_id: "call_1".into(),
                delta: "out".into(),
            },
            Some(content),
        )
        .expect("server event")
    }

    /// A live fragment has no native id, so nothing downstream can tell a
    /// second application from new text.
    #[tokio::test]
    async fn an_event_absorbed_before_a_history_page_applies_once() {
        use harness_api::ConversationChange;
        use harness_api::ConversationEvent;
        use harness_api::ItemId;
        use harness_api::MessageId;
        use harness_api::PartTarget;

        let (mut actor, key, session) = actor_with_busy_session();
        let epoch = actor.connection.epoch;
        let binding = actor.binding_for(&key);
        actor.conversation.ensure_resident(&key, epoch, binding);
        let (sender, mut inputs) = mpsc::channel(4);
        for text in ["hel", "lo"] {
            let change = ConversationChange::TextDelta {
                target: PartTarget::new(
                    ItemId::try_new(key.clone(), None, "msg_1").expect("item id"),
                    Some(MessageId::try_new(key.clone(), "msg_1").expect("message id")),
                    harness_api::PartId::try_new("msg_1/block/0").expect("part id"),
                    0,
                )
                .expect("target"),
                kind: harness_api::TextKind::Answer,
                delta: text.into(),
            };
            let content = ContentUpdate::new(
                session.clone(),
                identity::MessageId::try_new("msg_1").expect("message id"),
                harness_api::PartDelivery::Streamed,
                Ok(Some(
                    ConversationEvent::new(None, change).expect("conversation event"),
                )),
            )
            .expect("content update");
            let event = ServerEvent::new(None, ServerChange::Other, Some(content)).expect("event");
            sender
                .try_send(super::super::Input::Event {
                    epoch,
                    event: Box::new(event),
                })
                .expect("queue the event");
        }

        actor.absorb_queued_events(&mut inputs);
        while let Some(input) = actor.deferred_inputs.pop_front() {
            actor.handle_input(input, &mut inputs).await;
        }

        let view = actor.conversation.view_for(&key).expect("view");
        let texts: Vec<_> = view
            .store
            .messages()
            .filter_map(|entry| match &entry.content {
                harness_api::EntryContent::Assistant(assistant) => Some(assistant.parts.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(
            texts,
            [vec![harness_api::ContentPart::Text("hello".into())]]
        );
    }

    /// A connection that offers compaction and records requests.
    #[derive(Debug)]
    struct CompactionConnection;

    fn ready<'a, T: Send + 'a>(value: Result<T, BackendError>) -> harness_api::Pending<'a, T> {
        Box::pin(async move { value })
    }

    impl harness_api::SessionBackend for CompactionConnection {
        fn info(&self) -> harness_api::Pending<'_, harness_api::BackendInfo> {
            ready(Ok(harness_api::BackendInfo {
                version: "test".into(),
            }))
        }
        fn events(&self) -> harness_api::Pending<'_, Box<dyn harness_api::EventSource>> {
            ready(Err(BackendError::unsupported("events")))
        }
        fn list_sessions<'a>(
            &'a self,
            _filter: &'a harness_api::SessionFilter,
        ) -> harness_api::Pending<'a, harness_api::SessionPage> {
            ready(Err(BackendError::unsupported("sessions")))
        }
        fn session<'a>(
            &'a self,
            _session: &'a SessionKey,
        ) -> harness_api::Pending<'a, SessionRecord> {
            ready(Err(BackendError::unsupported("session")))
        }
        fn create_session<'a>(
            &'a self,
            _new: &'a harness_api::NewSession,
        ) -> harness_api::Pending<'a, SessionRecord> {
            ready(Err(BackendError::unsupported("create")))
        }
        fn history<'a>(
            &'a self,
            _session: &'a SessionKey,
            _query: &'a harness_api::HistoryQuery,
        ) -> harness_api::Pending<'a, harness_api::HistoryPage> {
            ready(Err(BackendError::unsupported("history")))
        }
        fn message<'a>(
            &'a self,
            _message: &'a identity::MessageKey,
        ) -> harness_api::Pending<'a, harness_api::HistoryRecord> {
            ready(Err(BackendError::unsupported("message")))
        }
        fn send_prompt<'a>(
            &'a self,
            _target: &'a identity::OperationTarget,
            _draft: &'a harness_api::PromptDraft,
        ) -> harness_api::Pending<'a, harness_api::InboxUser> {
            ready(Err(BackendError::unsupported("prompt")))
        }
        fn interrupt<'a>(&'a self, _session: &'a SessionKey) -> harness_api::Pending<'a, bool> {
            ready(Err(BackendError::unsupported("interrupt")))
        }
    }

    impl Connection for CompactionConnection {
        fn supports(&self, feature: harness_api::Feature) -> bool {
            feature == harness_api::Feature::Compaction
        }
        fn inbox(&self) -> &dyn harness_api::InboxBackend {
            self
        }
    }

    impl harness_api::InboxBackend for CompactionConnection {
        fn pending_compactions<'a>(
            &'a self,
            _session: &'a SessionKey,
        ) -> harness_api::Pending<'a, Vec<harness_api::InboxCompaction>> {
            ready(Ok(Vec::new()))
        }
        fn compact<'a>(
            &'a self,
            target: &'a identity::OperationTarget,
        ) -> harness_api::Pending<'a, harness_api::InboxCompaction> {
            ready(Ok(harness_api::InboxCompaction {
                id: identity::MessageId::try_new("msg_compact").expect("message id"),
                session_id: target.session().session().clone(),
                time: harness_api::InboxTime { created: 1.0 },
                delivery: harness_api::Delivery::Queue,
            }))
        }
    }

    /// A connection whose single-message read returns one fixed entry.
    #[derive(Debug)]
    struct MessageReadConnection {
        entry: harness_api::ConversationEntry,
        fail: bool,
        message_calls: Arc<std::sync::atomic::AtomicUsize>,
        history_calls: Arc<std::sync::atomic::AtomicUsize>,
        started: Arc<tokio::sync::Notify>,
        gate: Arc<tokio::sync::Semaphore>,
    }

    impl harness_api::SessionBackend for MessageReadConnection {
        fn info(&self) -> harness_api::Pending<'_, harness_api::BackendInfo> {
            ready(Err(BackendError::unsupported("info")))
        }
        fn events(&self) -> harness_api::Pending<'_, Box<dyn harness_api::EventSource>> {
            ready(Err(BackendError::unsupported("events")))
        }
        fn list_sessions<'a>(
            &'a self,
            _filter: &'a harness_api::SessionFilter,
        ) -> harness_api::Pending<'a, harness_api::SessionPage> {
            ready(Err(BackendError::unsupported("sessions")))
        }
        fn session<'a>(
            &'a self,
            _session: &'a SessionKey,
        ) -> harness_api::Pending<'a, SessionRecord> {
            ready(Err(BackendError::unsupported("session")))
        }
        fn create_session<'a>(
            &'a self,
            _new: &'a harness_api::NewSession,
        ) -> harness_api::Pending<'a, SessionRecord> {
            ready(Err(BackendError::unsupported("create")))
        }
        fn history<'a>(
            &'a self,
            _session: &'a SessionKey,
            _query: &'a harness_api::HistoryQuery,
        ) -> harness_api::Pending<'a, harness_api::HistoryPage> {
            self.history_calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            ready(Ok(harness_api::HistoryPage {
                records: Vec::new(),
                next: None,
            }))
        }
        fn message<'a>(
            &'a self,
            _message: &'a identity::MessageKey,
        ) -> harness_api::Pending<'a, harness_api::HistoryRecord> {
            self.message_calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.started.notify_one();
            let entry = self.entry.clone();
            let fail = self.fail;
            let gate = self.gate.clone();
            Box::pin(async move {
                let permit = gate.acquire().await.expect("test gate open");
                permit.forget();
                if fail {
                    Err(BackendError::new(
                        harness_api::ErrorKind::Transport,
                        "message read failed",
                    ))
                } else {
                    Ok(harness_api::HistoryRecord::Entry(Box::new(entry)))
                }
            })
        }
        fn send_prompt<'a>(
            &'a self,
            _target: &'a identity::OperationTarget,
            _draft: &'a harness_api::PromptDraft,
        ) -> harness_api::Pending<'a, harness_api::InboxUser> {
            ready(Err(BackendError::unsupported("prompt")))
        }
        fn interrupt<'a>(&'a self, _session: &'a SessionKey) -> harness_api::Pending<'a, bool> {
            ready(Err(BackendError::unsupported("interrupt")))
        }
    }

    impl Connection for MessageReadConnection {}

    fn assistant_entry(key: &SessionKey, id: &str, text: &str) -> harness_api::ConversationEntry {
        use harness_api::AssistantContent;
        use harness_api::ContentPart;
        use harness_api::ConversationEntry;
        use harness_api::ConversationTime;
        use harness_api::EntryContent;
        use harness_api::ItemId;
        use harness_api::MessageId;

        ConversationEntry::new(
            ItemId::try_new(key.clone(), None, id).expect("item id"),
            Some(MessageId::try_new(key.clone(), id).expect("message id")),
            ConversationTime {
                created: Some(1.0),
                ..ConversationTime::default()
            },
            EntryContent::Assistant(Box::new(AssistantContent {
                part_ids: Vec::new(),
                agent: None,
                model: None,
                parts: vec![ContentPart::Text(text.into())],
                finish: None,
                raw_finish: None,
                error: None,
                cost: None,
                usage: None,
            })),
        )
        .expect("entry")
    }

    fn message_connection(
        _key: &SessionKey,
        entry: harness_api::ConversationEntry,
        fail: bool,
        gate_permits: usize,
    ) -> (
        Arc<MessageReadConnection>,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<tokio::sync::Notify>,
    ) {
        let message_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let history_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let started = Arc::new(tokio::sync::Notify::new());
        let gate = Arc::new(tokio::sync::Semaphore::new(gate_permits));
        (
            Arc::new(MessageReadConnection {
                entry,
                fail,
                message_calls: Arc::clone(&message_calls),
                history_calls: Arc::clone(&history_calls),
                started: Arc::clone(&started),
                gate,
            }),
            message_calls,
            history_calls,
            started,
        )
    }

    fn compaction_event(change: ServerChange) -> ServerEvent {
        ServerEvent::new(None, change, None).expect("compaction event")
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_running_compaction_settled_by_idle_admits_a_new_request() {
        let (mut actor, key, session) = actor_with_busy_session();
        actor.connection.client = Some(Arc::new(CompactionConnection));
        let (_inputs_tx, mut inputs) = mpsc::channel(8);
        let target = identity::OperationTarget::new(
            key.clone(),
            actor.binding_for(&key),
            actor.connection.epoch,
        );
        let input = identity::MessageId::try_new("msg_compaction").expect("message id");
        actor
            .apply_server_event(
                compaction_event(ServerChange::CompactionStarted {
                    session: session.clone(),
                    input: Some(input),
                }),
                &mut inputs,
            )
            .await;
        assert_eq!(
            actor.compactions.phase(&key),
            Some(crate::snapshot::CompactionPhase::Running)
        );

        let (reply, mut refused) = tokio::sync::oneshot::channel();
        actor.compact(target.clone(), reply);
        assert!(matches!(
            refused.try_recv(),
            Ok(crate::commands::CommandOutcome::NotAdmitted { .. })
        ));

        actor
            .apply_server_event(
                compaction_event(ServerChange::SessionIdle {
                    session: session.clone(),
                }),
                &mut inputs,
            )
            .await;
        assert_eq!(
            actor.compactions.phase(&key),
            Some(crate::snapshot::CompactionPhase::Unknown)
        );

        let (reply, mut admitted) = tokio::sync::oneshot::channel();
        actor.compact(target, reply);
        assert!(
            admitted.try_recv().is_err(),
            "after the turn ends, the stale running phase must not refuse a new request"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_failed_outcome_after_idle_wins_over_unknown() {
        let (mut actor, key, session) = actor_with_busy_session();
        let (_inputs_tx, mut inputs) = mpsc::channel(8);
        actor
            .apply_server_event(
                compaction_event(ServerChange::CompactionStarted {
                    session: session.clone(),
                    input: None,
                }),
                &mut inputs,
            )
            .await;
        actor
            .apply_server_event(
                compaction_event(ServerChange::SessionIdle {
                    session: session.clone(),
                }),
                &mut inputs,
            )
            .await;
        assert_eq!(
            actor.compactions.phase(&key),
            Some(crate::snapshot::CompactionPhase::Unknown)
        );
        actor
            .apply_server_event(
                compaction_event(ServerChange::CompactionFailed {
                    session: session.clone(),
                    reason: "cancelled".into(),
                    input: None,
                }),
                &mut inputs,
            )
            .await;
        assert_eq!(
            actor.compactions.phase(&key),
            Some(crate::snapshot::CompactionPhase::Failed {
                reason: "cancelled".into()
            })
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_compaction_started_after_idle_sets_running_again() {
        let (mut actor, key, session) = actor_with_busy_session();
        let (_inputs_tx, mut inputs) = mpsc::channel(8);
        actor
            .apply_server_event(
                compaction_event(ServerChange::CompactionStarted {
                    session: session.clone(),
                    input: None,
                }),
                &mut inputs,
            )
            .await;
        actor
            .apply_server_event(
                compaction_event(ServerChange::SessionIdle {
                    session: session.clone(),
                }),
                &mut inputs,
            )
            .await;
        actor
            .apply_server_event(
                compaction_event(ServerChange::CompactionStarted {
                    session: session.clone(),
                    input: None,
                }),
                &mut inputs,
            )
            .await;
        assert_eq!(
            actor.compactions.phase(&key),
            Some(crate::snapshot::CompactionPhase::Running)
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn absent_compaction_evidence_clears_the_phase_instead_of_claiming_success() {
        let (mut actor, key, session) = actor_with_busy_session();
        let (_inputs_tx, mut inputs) = mpsc::channel(8);
        actor
            .apply_server_event(
                compaction_event(ServerChange::CompactionStarted {
                    session: session.clone(),
                    input: None,
                }),
                &mut inputs,
            )
            .await;
        actor
            .apply_server_event(
                compaction_event(ServerChange::SessionIdle {
                    session: session.clone(),
                }),
                &mut inputs,
            )
            .await;
        assert_eq!(
            actor.compactions.phase(&key),
            Some(crate::snapshot::CompactionPhase::Unknown)
        );
        actor.complete_compaction_evidence(
            super::super::messages::Completion::CompactionEvidence {
                epoch: actor.connection.epoch,
                session: key.clone(),
                result: Ok(super::super::compaction::CompactionEvidence::Absent),
            },
        );
        assert_eq!(
            actor.compactions.phase(&key),
            None,
            "evidence that names no compaction leaves no phase, not success"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_live_publish_never_shows_before_an_earlier_deferred_transcript_change() {
        let (mut actor, key, session) = actor_with_busy_session();
        actor.sessions.active_key = Some(key.clone());
        let published_rx = actor.publication.updates.subscribe();
        let (_inputs_tx, mut inputs) = mpsc::channel(8);

        // The output's transcript change is deferred (no resident view), so
        // the activity that follows it must not be published ahead of it.
        actor
            .apply_server_event(deferred_tool_output(&key, &session), &mut inputs)
            .await;
        let activity = ServerEvent::new(
            None,
            ServerChange::LiveActivity {
                session: session.clone(),
                turn: Some("t-1".into()),
                text: Some("running".into()),
            },
            None,
        )
        .expect("activity event");
        actor.apply_server_event(activity, &mut inputs).await;

        let published = published_rx.borrow().clone();
        assert!(
            published.live.is_none(),
            "live state for a session with a deferred transcript change must not publish: {:?}",
            published.live
        );
    }

    fn tool_target_for(key: &SessionKey) -> harness_api::ToolTarget {
        let item = harness_api::ItemId::try_new(key.clone(), None, "item_1").expect("item id");
        let message = harness_api::MessageId::try_new(key.clone(), "msg_1").expect("message id");
        harness_api::ToolTarget::new(item, message, "call_1".into()).expect("target")
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_held_session_replays_its_tool_output_when_the_refresh_lands() {
        use harness_api::ConversationChange;
        use harness_api::ConversationEvent;
        use harness_api::ServerChange;

        let (mut actor, key, session) = actor_with_busy_session();
        actor.sessions.active_key = Some(key.clone());
        actor.sessions.all.clear();
        actor.sessions.refresh_pending = true;
        let published = actor.publication.updates.subscribe();
        let (_inputs_tx, mut inputs) = mpsc::channel(8);

        // The catalog does not name the session yet, so the output is deferred.
        let output = deferred_tool_output(&key, &session);
        actor.apply_server_event(output, &mut inputs).await;
        let activity = ServerEvent::new(
            None,
            ServerChange::LiveActivity {
                session: session.clone(),
                turn: Some("t-1".into()),
                text: Some("running".into()),
            },
            None,
        )
        .expect("activity event");
        actor.apply_server_event(activity, &mut inputs).await;
        assert!(
            published.borrow().live.is_none(),
            "a held session's live state is withheld"
        );

        // The refresh lands with the session named and a resident view. The
        // view already has the tool row the deferred output belongs to.
        let binding = actor.binding_for(&key);
        let epoch = actor.connection.epoch;
        actor.conversation.acquire(key.clone(), epoch, binding);
        let started = ConversationEvent::new(
            None,
            ConversationChange::ToolInputStarted {
                target: tool_target_for(&key),
                name: "bash".into(),
                kind: harness_api::ToolKind::Shell,
            },
        )
        .expect("started event");
        let seed = ConversationEvent::new(
            None,
            ConversationChange::ToolCalled {
                target: tool_target_for(&key),
                input: harness_api::DataValue::Text("args".into()),
                executed: true,
            },
        )
        .expect("seed event");
        let view = actor.conversation.view_for_mut(&key).expect("view");
        view.store.apply_event(&started).expect("tool row");
        view.store.apply_event(&seed).expect("running tool");

        let listing = super::super::SessionListing {
            sessions: vec![busy_summary(key.server(), session.clone(), 200)],
            complete: true,
        };
        let started_generation = actor.sessions.generation;
        actor
            .complete_sessions(super::super::Completion::Sessions {
                epoch,
                started_generation,
                result: Ok(listing),
            })
            .await;

        let view = actor.conversation.view_for(&key).expect("view");
        let item = harness_api::ItemId::try_new(key.clone(), None, "item_1").expect("item id");
        let entry = view.store.message(&item).expect("tool entry");
        let harness_api::EntryContent::Assistant(assistant) = &entry.content else {
            panic!("assistant entry");
        };
        let output = assistant.parts.iter().find_map(|part| match part {
            harness_api::ContentPart::Tool(tool) => match &tool.state {
                harness_api::ToolState::Running { output, .. } => {
                    output.as_ref().map(|output| output.text.clone())
                }
                _ => None,
            },
            _ => None,
        });
        assert_eq!(
            output.as_deref(),
            Some("out"),
            "the deferred tool output replays into the view on the refresh"
        );
        assert!(
            !actor.live.is_held(&key),
            "the replayed transcript change releases the hold"
        );
        assert!(
            published.borrow().live.is_some(),
            "the refresh publishes the released live state"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_held_session_without_a_view_publishes_once_a_history_read_lands() {
        use crate::supervisor::history::MessagePageRead;

        let (mut actor, key, session) = actor_with_busy_session();
        actor.sessions.active_key = Some(key.clone());
        let published = actor.publication.updates.subscribe();
        let (_inputs_tx, mut inputs) = mpsc::channel(8);

        // No resident view: the output is dropped and only a history read for
        // the session restores the transcript.
        let output = deferred_tool_output(&key, &session);
        actor.apply_server_event(output, &mut inputs).await;
        let activity = ServerEvent::new(
            None,
            harness_api::ServerChange::LiveActivity {
                session: session.clone(),
                turn: Some("t-1".into()),
                text: Some("running".into()),
            },
            None,
        )
        .expect("activity event");
        actor.apply_server_event(activity, &mut inputs).await;
        assert!(actor.live.is_lost(&key));
        assert!(
            published.borrow().live.is_none(),
            "a session awaiting its history read publishes no live state"
        );

        // The view is acquired and its history tail lands with nothing newer
        // dirtied, so the merge covers the session and releases the hold.
        let binding = actor.binding_for(&key);
        let epoch = actor.connection.epoch;
        let generation = actor
            .conversation
            .acquire(key.clone(), epoch, binding)
            .generation;
        let id = actor.next_request();
        actor.requests.history_tails.insert(key.clone(), id);
        let ticket = actor
            .conversation
            .view_for(&key)
            .expect("view")
            .store
            .snapshot_ticket();
        actor.complete_history(
            id,
            super::super::Completion::HistoryTail {
                epoch,
                binding,
                session: key.clone(),
                generation,
                ticket,
                result: Ok(MessagePageRead::empty()),
            },
            &mut inputs,
        );
        assert!(
            !actor.live.is_held(&key),
            "the history merge releases the hold"
        );
        actor.publish();
        assert!(
            published.borrow().live.is_some(),
            "the history merge publishes the released live state"
        );
    }

    #[tokio::test]
    async fn a_core_that_dies_during_a_turn_fails_it() {
        let (_sender, mut inputs) = mpsc::channel(1);
        for (during_turn, expected) in [(true, Some(ExecutionResult::Failed)), (false, None)] {
            let (mut actor, key, session) = actor_with_busy_session();
            let event = ServerEvent::new(
                Some(300.0),
                ServerChange::CoreExited {
                    session,
                    exit_code: None,
                    signal: Some(9),
                    during_turn,
                },
                None,
            )
            .expect("event");
            actor.apply_server_event(event, &mut inputs).await;
            assert_eq!(summary_for(&actor, &key).last_execution, expected);

            // A later list from a server that does not report outcomes.
            let mut listed = summary_for(&actor, &key).clone();
            listed.last_execution = None;
            let later = u64::MAX;
            let merged =
                actor.reconcile_session_list(vec![listed], ListCompleteness::Complete, later);
            assert_eq!(merged[0].last_execution, expected);

            // The next turn starts clean, however it is announced.
            for announced_as_activity in [true, false] {
                actor.sessions.all = merged.clone();
                let session = key.session();
                if announced_as_activity {
                    actor.apply_session_activity(session, SessionActivity::Busy, 400);
                } else {
                    actor.apply_session_execution(session, ExecutionPhase::Started, 400);
                }
                assert_eq!(summary_for(&actor, &key).last_execution, None);
            }
        }
    }

    #[test]
    fn stale_activity_does_not_idle_a_newer_status_session() {
        let (mut actor, key, session) = actor_with_busy_session();
        actor.apply_session_activity(&session, SessionActivity::Idle, 100);
        let summary = summary_for(&actor, &key);
        assert_eq!(
            summary.activity,
            SessionActivity::Busy,
            "stale idle must not apply"
        );
        assert!(summary.busy);
        assert_eq!(summary.status_observed_ms, 200, "the newer stamp stands");
    }

    #[test]
    fn newer_activity_idles_the_session() {
        let (mut actor, key, session) = actor_with_busy_session();
        actor.apply_session_activity(&session, SessionActivity::Idle, 300);
        let summary = summary_for(&actor, &key);
        assert_eq!(summary.activity, SessionActivity::Idle);
        assert!(!summary.busy);
        assert_eq!(summary.status_observed_ms, 300);
    }

    #[test]
    fn stale_terminal_execution_does_not_idle_or_pause_the_queue() {
        let (mut actor, key, session) = actor_with_busy_session();
        actor.apply_session_execution(&session, ExecutionPhase::Failed, 100);
        let summary = summary_for(&actor, &key);
        assert_eq!(
            summary.activity,
            SessionActivity::Busy,
            "stale failure must not idle"
        );
        assert_eq!(summary.last_execution, None);
        assert_eq!(summary.status_observed_ms, 200, "the newer stamp stands");
        assert!(
            actor.queues.is_armed_for_test(&key),
            "queue must not be paused by a stale execution"
        );
        assert!(
            actor.queues.is_held_for_test(&key),
            "turn end must not be consumed by a stale execution"
        );
    }

    #[test]
    fn newer_terminal_execution_idles_and_pauses_the_queue() {
        let (mut actor, key, session) = actor_with_busy_session();
        actor.apply_session_execution(&session, ExecutionPhase::Failed, 300);
        let summary = summary_for(&actor, &key);
        assert_eq!(summary.activity, SessionActivity::Idle);
        assert_eq!(summary.last_execution, Some(ExecutionResult::Failed));
        assert_eq!(summary.status_observed_ms, 300);
        assert!(
            !actor.queues.is_armed_for_test(&key),
            "a newer failure pauses the queue (disarms it)"
        );
        assert!(
            !actor.queues.is_held_for_test(&key),
            "the turn end is consumed"
        );
    }

    #[test]
    fn unstamped_incoming_observations_apply_as_documented() {
        // An event with no server time (0) cannot prove it is older
        // than the stamp, so it applies: activity and execution both
        // land, but the earlier stamp survives so stale protection
        // against a later list entry remains.
        let (mut actor, key, session) = actor_with_busy_session();
        actor.apply_session_activity(&session, SessionActivity::Idle, 0);
        let summary = summary_for(&actor, &key);
        assert_eq!(
            summary.activity,
            SessionActivity::Idle,
            "unstamped idle applies"
        );
        assert_eq!(
            summary.status_observed_ms, 200,
            "an unstamped event must not erase the stamp"
        );

        let (mut actor, key, session) = actor_with_busy_session();
        actor.apply_session_execution(&session, ExecutionPhase::Failed, 0);
        let summary = summary_for(&actor, &key);
        assert_eq!(
            summary.activity,
            SessionActivity::Idle,
            "unstamped terminal execution applies"
        );
        assert_eq!(summary.last_execution, Some(ExecutionResult::Failed));
        assert_eq!(
            summary.status_observed_ms, 200,
            "an unstamped execution must not erase the stamp"
        );
        assert!(
            !actor.queues.is_armed_for_test(&key),
            "the queue turn end was consumed"
        );
    }

    #[test]
    fn observations_older_than_the_stamp_are_stale() {
        assert!(observation_is_stale(200, 100));
        assert!(observation_is_stale(200, 199));
    }

    #[test]
    fn same_instant_and_newer_observations_apply() {
        assert!(!observation_is_stale(200, 200));
        assert!(!observation_is_stale(200, 201));
    }

    #[test]
    fn incomplete_root_listing_keeps_known_roots() {
        let (mut actor, key, _session) = actor_with_busy_session();
        let kept = actor.reconcile_session_list(Vec::new(), ListCompleteness::Partial, 0);
        assert!(
            kept.iter().any(|summary| summary.key == key),
            "an incomplete listing must not drop known roots past the page cap"
        );
        let dropped = actor.reconcile_session_list(Vec::new(), ListCompleteness::Complete, 0);
        assert!(
            !dropped.iter().any(|summary| summary.key == key),
            "a complete listing that omits a root still drops it"
        );
    }

    #[tokio::test]
    async fn mutation_and_fork_refuse_sessions_absent_from_the_catalog() {
        use super::super::SessionMutationKind;
        use crate::commands::SessionMutationOutcome;
        use identity::BindingRevision;
        use identity::OperationTarget;

        let (mut actor, key, _session) = actor_with_busy_session();
        let absent = SessionKey::new(
            key.server(),
            SessionId::try_new("ses_absent").expect("session id"),
        );
        let target = OperationTarget::new(
            absent.clone(),
            BindingRevision::INITIAL,
            ConnectionEpoch::INITIAL,
        );
        let (sender, receiver) = tokio::sync::oneshot::channel();
        actor.session_mutation(
            target.clone(),
            SessionMutationKind::Rename,
            sender,
            Some("x".into()),
            None,
        );
        let outcome = receiver.await.expect("mutation outcome");
        assert!(
            matches!(outcome, SessionMutationOutcome::Failed { .. }),
            "absent-session mutation must fail closed, got {outcome:?}"
        );
        if let SessionMutationOutcome::Failed { reason } = outcome {
            assert!(
                reason.contains("no longer in the session list"),
                "reason: {reason}"
            );
        }

        let (sender, receiver) = tokio::sync::oneshot::channel();
        actor.fork_session(target, None, sender);
        let outcome = receiver.await.expect("fork outcome");
        assert!(matches!(outcome, SessionMutationOutcome::Failed { .. }));
        if let SessionMutationOutcome::Failed { reason } = outcome {
            assert!(
                reason.contains("no longer in the session list"),
                "reason: {reason}"
            );
        }
    }

    #[tokio::test]
    async fn a_proved_mutation_on_an_old_epoch_reports_its_outcome() {
        use super::super::Completion;
        use super::super::SessionMutationKind;
        use crate::commands::SessionMutationOutcome;

        let (mut actor, key, _session) = actor_with_busy_session();
        let (sender, receiver) = tokio::sync::oneshot::channel();
        actor.complete_session_mutation(Completion::SessionMutation {
            epoch: ConnectionEpoch::new(999),
            session: key,
            kind: SessionMutationKind::Rename,
            completion: sender,
            result: Box::new(Ok(None)),
        });
        let outcome = receiver.await.expect("mutation outcome");
        assert_eq!(outcome, SessionMutationOutcome::Succeeded);
    }

    #[test]
    fn terminal_binding_and_exhausted_request_ids_refuse_work() {
        use identity::BindingRevision;
        use identity::OperationTarget;

        let (mut actor, key, _session) = actor_with_busy_session();
        actor
            .sessions
            .bindings
            .insert(key.clone(), BindingRevision::new(u64::MAX));
        let target = OperationTarget::new(
            key.clone(),
            BindingRevision::new(u64::MAX),
            ConnectionEpoch::INITIAL,
        );
        assert!(
            actor.action_block(&target).is_some(),
            "a MAX binding is terminal and refuses mutations"
        );
        assert!(!actor.target_is_current(&target));

        actor.requests.request_seq = u64::MAX;
        let _ = actor.next_request();
        assert!(actor.requests_exhausted(), "overflow must stop id reuse");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn usage_event_updates_summary_and_older_usage_does_not_overwrite_newer() {
        let (mut actor, key, session) = actor_with_busy_session();
        let (_inputs_tx, mut inputs) = mpsc::channel(8);
        let usage_event = |created: f64, cost: f64, input: f64| {
            ServerEvent::new(
                Some(created),
                ServerChange::UsageUpdated {
                    session: session.clone(),
                    cost,
                    tokens: Usage {
                        input,
                        output: 0.0,
                        reasoning: 0.0,
                        cache_read: 0.0,
                        cache_write: 0.0,
                    },
                },
                None,
            )
            .expect("usage event")
        };
        actor
            .apply_server_event(usage_event(300.0, 1.5, 10.0), &mut inputs)
            .await;
        let summary = summary_for(&actor, &key);
        assert_eq!(summary.cost, Some(1.5));
        assert_eq!(summary.tokens.input, 10.0);

        actor
            .apply_server_event(usage_event(200.0, 9.0, 99.0), &mut inputs)
            .await;
        let summary = summary_for(&actor, &key);
        assert_eq!(
            summary.cost,
            Some(1.5),
            "older usage must not overwrite newer"
        );
        assert_eq!(summary.tokens.input, 10.0);

        actor
            .apply_server_event(usage_event(400.0, 2.0, 20.0), &mut inputs)
            .await;
        let summary = summary_for(&actor, &key);
        assert_eq!(summary.cost, Some(2.0));
        assert_eq!(summary.tokens.input, 20.0);

        // A session list started before the newest usage event must not
        // replace its cost or tokens with the older listed values.
        let mut stale = busy_summary(key.server(), session.clone(), 200);
        stale.cost = Some(0.1);
        stale.tokens = Usage::default();
        let merged = actor.reconcile_session_list(vec![stale], ListCompleteness::Complete, 0);
        assert_eq!(merged[0].cost, Some(2.0));
        assert_eq!(merged[0].tokens.input, 20.0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_reported_permission_mode_replaces_the_shown_one() {
        use harness_api::PermissionMode;

        let (mut actor, key, session) = actor_with_busy_session();
        let (_inputs_tx, mut inputs) = mpsc::channel(8);
        for mode in [PermissionMode::Auto, PermissionMode::Readonly] {
            let mut revisions = Vec::new();
            for _ in 0..2 {
                let event = ServerEvent::new(
                    None,
                    ServerChange::PermissionModeChanged {
                        session: session.clone(),
                        mode,
                    },
                    None,
                )
                .expect("mode event");
                actor.apply_server_event(event, &mut inputs).await;
                revisions.push(actor.publication.sessions_revision);
            }
            assert_eq!(summary_for(&actor, &key).permission_mode, Some(mode));
            assert_eq!(
                revisions[0], revisions[1],
                "a repeated report publishes nothing"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn session_messages_stale_refreshes_only_that_session_transcript() {
        let (mut actor, key, session, _completions, mut advisories, mut inputs) =
            actor_with_channels();
        let old = assistant_entry(&key, "msg_1", "old");
        let (client, _message_calls, history_calls, _started) =
            message_connection(&key, old, false, 100);
        actor.connection.client = Some(client);
        let epoch = actor.connection.epoch;
        let binding = actor.binding_for(&key);
        actor.conversation.ensure_resident(&key, epoch, binding);
        let event = ServerEvent::new(
            None,
            ServerChange::SessionMessagesStale {
                session: session.clone(),
            },
            None,
        )
        .expect("session messages event");
        actor.apply_server_event(event, &mut inputs).await;
        assert!(
            !actor.sessions.refresh_pending,
            "a durable tool call must not trigger a full server reload"
        );
        assert!(
            actor.requests.history_tails.contains_key(&key),
            "only the affected session's transcript is requested"
        );
        let tracked = advisories.recv().await.expect("history completion");
        assert_eq!(
            history_calls.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "the session transcript read ran"
        );
        drop(tracked);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn message_stale_reads_only_that_message_and_folds_it_in() {
        let (mut actor, key, session, _completions, mut advisories, mut inputs) =
            actor_with_channels();
        let old = assistant_entry(&key, "msg_1", "old");
        let new = assistant_entry(&key, "msg_1", "new");
        let (client, message_calls, history_calls, _started) =
            message_connection(&key, new, false, 100);
        actor.connection.client = Some(client);
        let epoch = actor.connection.epoch;
        let binding = actor.binding_for(&key);
        actor.conversation.ensure_resident(&key, epoch, binding);
        {
            let view = actor.conversation.view_for_mut(&key).expect("view");
            let ticket = view.store.snapshot_ticket();
            view.store
                .apply_snapshot(ticket, vec![old])
                .expect("seed message");
        }
        let event = ServerEvent::new(
            None,
            ServerChange::MessageStale {
                session: session.clone(),
                message: identity::MessageId::try_new("msg_1").expect("message id"),
            },
            None,
        )
        .expect("stale event");
        actor.apply_server_event(event, &mut inputs).await;
        let tracked = advisories.recv().await.expect("message completion");
        actor.handle_completion(tracked, &mut inputs).await;

        assert_eq!(
            message_calls.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "the single-message read is used"
        );
        assert_eq!(
            history_calls.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "no history tail is read on success"
        );
        let view = actor.conversation.view_for(&key).expect("view");
        let item = harness_api::ItemId::try_new(key.clone(), None, "msg_1").expect("item id");
        let entry = view.store.message(&item).expect("stale entry");
        let harness_api::EntryContent::Assistant(assistant) = &entry.content else {
            panic!("assistant entry");
        };
        assert_eq!(
            assistant.parts,
            vec![harness_api::ContentPart::Text("new".into())]
        );
        assert!(actor.requests.message_reads.is_empty());
        assert!(actor.requests.history_tails.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn repeated_message_stale_notices_coalesce_to_one_read_in_flight_and_one_after() {
        let (mut actor, key, session, _completions, mut advisories, mut inputs) =
            actor_with_channels();
        let old = assistant_entry(&key, "msg_1", "old");
        let new = assistant_entry(&key, "msg_1", "new");
        let (client, message_calls, _history_calls, started) =
            message_connection(&key, new, false, 0);
        let gate = Arc::clone(&client.gate);
        actor.connection.client = Some(client);
        let epoch = actor.connection.epoch;
        let binding = actor.binding_for(&key);
        actor.conversation.ensure_resident(&key, epoch, binding);
        {
            let view = actor.conversation.view_for_mut(&key).expect("view");
            let ticket = view.store.snapshot_ticket();
            view.store
                .apply_snapshot(ticket, vec![old])
                .expect("seed message");
        }
        let stale = || {
            ServerEvent::new(
                None,
                ServerChange::MessageStale {
                    session: session.clone(),
                    message: identity::MessageId::try_new("msg_1").expect("message id"),
                },
                None,
            )
            .expect("stale event")
        };
        for _ in 0..3 {
            actor.apply_server_event(stale(), &mut inputs).await;
        }
        started.notified().await;
        assert_eq!(
            message_calls.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "a burst of stale notices starts one read"
        );
        assert_eq!(actor.requests.message_reads.len(), 1);
        assert_eq!(actor.requests.message_reads_dirty.len(), 1);

        gate.add_permits(1);
        let tracked = advisories.recv().await.expect("first completion");
        actor.handle_completion(tracked, &mut inputs).await;
        started.notified().await;
        assert_eq!(
            message_calls.load(std::sync::atomic::Ordering::Relaxed),
            2,
            "exactly one follow-up read runs after the burst"
        );
        assert_eq!(actor.requests.message_reads.len(), 1);
        assert!(actor.requests.message_reads_dirty.is_empty());

        gate.add_permits(1);
        let tracked = advisories.recv().await.expect("second completion");
        actor.handle_completion(tracked, &mut inputs).await;
        assert_eq!(
            message_calls.load(std::sync::atomic::Ordering::Relaxed),
            2,
            "no further read follows the settled burst"
        );
        assert!(actor.requests.message_reads.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn failed_message_stale_read_falls_back_to_history_refresh() {
        let (mut actor, key, session, _completions, mut advisories, mut inputs) =
            actor_with_channels();
        let old = assistant_entry(&key, "msg_1", "old");
        let (client, message_calls, history_calls, _started) =
            message_connection(&key, old, true, 100);
        actor.connection.client = Some(client);
        let epoch = actor.connection.epoch;
        let binding = actor.binding_for(&key);
        actor.conversation.ensure_resident(&key, epoch, binding);
        {
            let view = actor.conversation.view_for_mut(&key).expect("view");
            let ticket = view.store.snapshot_ticket();
            view.store
                .apply_snapshot(ticket, vec![assistant_entry(&key, "msg_1", "old")])
                .expect("seed message");
        }
        let event = ServerEvent::new(
            None,
            ServerChange::MessageStale {
                session: session.clone(),
                message: identity::MessageId::try_new("msg_1").expect("message id"),
            },
            None,
        )
        .expect("stale event");
        actor.apply_server_event(event, &mut inputs).await;
        let tracked = advisories.recv().await.expect("message completion");
        actor.handle_completion(tracked, &mut inputs).await;
        assert_eq!(message_calls.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert!(
            actor.requests.history_tails.contains_key(&key),
            "a failed message read falls back to the history tail"
        );
        let tracked = advisories.recv().await.expect("history completion");
        assert_eq!(
            history_calls.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "the fallback actually reads history"
        );
        drop(tracked);
    }

    #[test]
    fn unstamped_states_carry_no_order_to_protect() {
        assert!(
            !observation_is_stale(0, 100),
            "list-derived state stamped 0 never blocks an event"
        );
        assert!(
            !observation_is_stale(200, 0),
            "an event with no server time cannot prove it is older"
        );
        assert!(!observation_is_stale(0, 0));
    }
}
