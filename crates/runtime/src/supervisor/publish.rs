//! Snapshot publication and projection refresh.

use std::collections::HashMap;
use std::sync::Arc;

use super::session_view::DETAIL_VIEW_READER;
use super::session_view::SHELL_VIEW_READER;

use super::shell::Readiness;
use super::{Actor, PublicationSignature};
use crate::snapshot::ActiveConversation;
use crate::snapshot::FormView;
use crate::snapshot::InboxState;
use crate::snapshot::LocationFormView;
use crate::snapshot::PermissionView;
use crate::snapshot::ServerSnapshot;
use crate::snapshot::SessionReadiness;
use crate::snapshot::SessionResource;
use crate::snapshot::TranscriptState;
use identity::OperationTarget;

impl Actor {
    pub(super) fn subscribe_session_view(
        &mut self,
        key: identity::SessionKey,
    ) -> Result<
        tokio::sync::watch::Receiver<Arc<crate::SessionViewSnapshot>>,
        crate::SessionViewError,
    > {
        if key.server() != self.config.server {
            return Err(crate::SessionViewError::ForeignServer);
        }
        if !self.sessions.all.iter().any(|summary| summary.key == key) {
            return Err(crate::SessionViewError::UnknownSession);
        }
        if let Some(sender) = self.publication.details.get(&key) {
            return Ok(sender.subscribe());
        }

        let binding = self.binding_for(&key);
        let epoch = self.connection.epoch;
        let dirty = self.ledger.is_dirty(&key);
        let view = self
            .conversation
            .ensure_resident(&key.clone(), epoch, binding);
        if dirty {
            view.history_error = Some("missed session events; history needs reconciliation".into());
        }
        let needs_history = !view.history_loaded || view.history_error.is_some();
        self.conversation.lease(DETAIL_VIEW_READER, &key);
        self.ledger.mark_materialized(&key);
        if needs_history {
            self.request_history_tail(key.clone());
        }
        self.request_jobs(key.clone());
        let resources = self.session_resources();
        let snapshot = self.detail_snapshot(&key, &resources, None);
        let (sender, receiver) = tokio::sync::watch::channel(Arc::new(snapshot));
        self.publication.details.insert(key, sender);
        self.publish();
        Ok(receiver)
    }

    /// Retires closed subscriptions and their leases without retaining readers.
    pub(super) fn reap_detail_subscriptions(&mut self) {
        let closed: Vec<_> = self
            .publication
            .details
            .iter()
            .filter(|(_, sender)| sender.receiver_count() == 0)
            .map(|(key, _)| key.clone())
            .collect();
        if closed.is_empty() {
            return;
        }
        for key in closed {
            self.publication.details.remove(&key);
            self.conversation.release_lease(DETAIL_VIEW_READER, &key);
            self.release_unwatched(&key);
        }
        // Publication enforces the budget and reports any resulting eviction.
        self.publish();
    }

    /// Tells the harness once nobody shows `key` any more.
    pub(super) fn release_unwatched(&self, key: &identity::SessionKey) {
        if self.sessions.active_key.as_ref() == Some(key)
            || self.conversation.leased_keys().contains(key)
        {
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            return;
        };
        let key = key.clone();
        tokio::spawn(async move {
            // Best effort: a session the harness keeps only stays attached.
            drop(client.release_session(&key).await);
        });
    }

    fn detail_snapshot(
        &mut self,
        key: &identity::SessionKey,
        resources: &[SessionResource],
        previous: Option<&crate::SessionViewSnapshot>,
    ) -> crate::SessionViewSnapshot {
        let mut resource = resources
            .iter()
            .find(|resource| &resource.key == key)
            .cloned();
        if let Some(resource) = &mut resource {
            if resource.transcript == TranscriptState::Materialized {
                resource.transcript = TranscriptState::Resident;
            }
        }
        let target = resource.as_ref().map(|_| {
            OperationTarget::new(key.clone(), self.binding_for(key), self.connection.epoch)
        });
        let view = self.conversation.view_for_mut(key);
        let (items, history_loaded, older_available, usage, responses, requires_reconciliation) =
            match view {
                Some(view) if resource.is_some() => {
                    let responses = view.response_index();
                    let usage = view.message_usage();
                    (
                        view.items.clone(),
                        view.history_loaded,
                        !view.history_complete && view.history_cursor.is_some(),
                        usage,
                        responses,
                        view.store.requires_reconciliation(),
                    )
                }
                _ => (
                    previous.map_or_else(projection::TranscriptRows::new, |old| {
                        if old.resource.is_none() {
                            old.items.clone()
                        } else {
                            projection::TranscriptRows::new()
                        }
                    }),
                    false,
                    false,
                    Arc::default(),
                    previous
                        .map(|old| old.responses.clone())
                        .unwrap_or_default(),
                    false,
                ),
            };
        let jobs = self.jobs.state(
            key,
            if self.connection.status == crate::ConnectionStatus::Ready {
                Readiness::Ready
            } else {
                Readiness::NotReady
            },
        );
        let live = resource.as_ref().and_then(|_| self.live.get(key));
        let transcript_changed = previous.is_none_or(|previous| !previous.items.same(&items));
        let changed = previous.is_none_or(|previous| {
            transcript_changed
                || previous.resource != resource
                || previous.target != target
                || previous.history_loaded != history_loaded
                || previous.older_available != older_available
                || !Arc::ptr_eq(&previous.usage, &usage)
                || previous.requires_reconciliation != requires_reconciliation
                || previous.jobs != jobs
                || previous.live != live
        });
        crate::SessionViewSnapshot {
            key: key.clone(),
            resource,
            target,
            items,
            history_loaded,
            older_available,
            usage,
            responses,
            requires_reconciliation,
            jobs,
            live,
            revision: previous.map_or(0, |old| old.revision.wrapping_add(u64::from(changed))),
            transcript_revision: previous.map_or(0, |old| {
                old.transcript_revision
                    .wrapping_add(u64::from(transcript_changed))
            }),
        }
    }

    fn publish_details(&mut self, resources: &[SessionResource]) {
        let keys: Vec<_> = self.publication.details.keys().cloned().collect();
        for key in keys {
            let Some(sender) = self.publication.details.get(&key).cloned() else {
                continue;
            };
            let previous = sender.borrow().clone();
            let next = self.detail_snapshot(&key, resources, Some(&previous));
            let deleted = next.resource.is_none();
            if next.revision != previous.revision {
                sender.send_replace(Arc::new(next));
            }
            if deleted {
                self.publication.details.remove(&key);
                self.conversation.release_lease(DETAIL_VIEW_READER, &key);
            }
        }
    }

    /// Refreshes the projection belonging to a qualified resident session.
    pub(super) fn refresh_projection_for(&mut self, key: &identity::SessionKey) {
        let changes = {
            let Some(view) = self.conversation.view_for_mut(key) else {
                return;
            };
            let Some(projection) = view.projection.as_mut() else {
                return;
            };
            let changes = view.store.drain_changes();
            projection.refresh_changes(&view.store, &changes)
        };
        if changes.is_empty() {
            return;
        }
        if let Some(view) = self.conversation.view_for_mut(key) {
            if let Some(projection) = view.projection.as_ref() {
                let rows = projection::TranscriptRows::reconcile(&view.items, projection.items());
                view.items = rows;
            }
        }
    }

    /// Applies the location's MCP names to the open projection.
    ///
    /// A changed catalog invalidates cached folded summaries, so this is a full
    /// projection rebuild rather than a per-row relabel.
    pub(super) fn apply_mcp_to_projection(&mut self) {
        let names: Vec<String> = self
            .catalogs
            .mcp_servers
            .iter()
            .filter(|server| server.status.is_connected())
            .map(|server| server.name.clone())
            .collect();
        let changed = {
            let Some(view) = self.conversation.view_mut() else {
                return;
            };
            let Some(projection) = view.projection.as_mut() else {
                return;
            };
            projection.set_mcp_servers(names.iter().map(String::as_str))
        };
        if !changed {
            return;
        }
        let Some(view) = self.conversation.view_mut() else {
            return;
        };
        let Some(projection) = view.projection.as_mut() else {
            return;
        };
        projection.refresh(&view.store);
        let rows = projection::TranscriptRows::reconcile(&view.items, projection.items());
        view.items = rows;
        self.publication.transcript_revision = self.publication.transcript_revision.wrapping_add(1);
    }

    /// Builds the lightweight ownership record for every catalog session.
    ///
    /// The records name only identity, binding, activity, queue freshness,
    /// pending-input counts, readiness and whether a detailed view is resident.
    /// They never contain message rows or rendered layout.
    fn session_resources(&self) -> Arc<[SessionResource]> {
        let active = self.conversation.view();
        let online = self.connection.client.is_some();
        let mut pending_by_session = HashMap::new();
        for permission in self.interactions.permissions.iter() {
            let (permissions, _) = pending_by_session
                .entry(permission.target.session())
                .or_insert((0, 0));
            *permissions += 1;
        }
        for form in self.interactions.forms.iter() {
            let (_, forms) = pending_by_session
                .entry(form.target.session())
                .or_insert((0, 0));
            *forms += 1;
        }
        let mut records = Vec::with_capacity(self.sessions.all.len());
        for summary in &self.sessions.all {
            let (inbox, queued) = match self.interactions.inboxes.entry(&summary.key) {
                Some((state, count)) => (
                    state,
                    matches!(state, InboxState::Loaded | InboxState::Stale).then_some(count),
                ),
                None => (InboxState::NotLoaded, None),
            };
            let (pending_permissions, pending_forms) = pending_by_session
                .get(&summary.key)
                .copied()
                .unwrap_or_default();
            let transcript = if let Some(view) = self.conversation.view_for(&summary.key) {
                if view.history_error.is_some()
                    || view.epoch != self.connection.epoch
                    || view.binding != self.binding_for(&summary.key)
                {
                    TranscriptState::Stale
                } else if !view.history_loaded {
                    TranscriptState::Loading
                } else if active.is_some_and(|active| active.key == summary.key) {
                    TranscriptState::Materialized
                } else {
                    TranscriptState::Resident
                }
            } else if self.ledger.was_materialized(&summary.key)
                && self.ledger.is_dirty(&summary.key)
            {
                TranscriptState::Stale
            } else if self.ledger.was_materialized(&summary.key) {
                TranscriptState::Released
            } else {
                TranscriptState::Summarized
            };
            let readiness = if !online {
                SessionReadiness::Offline
            } else if summary.binding != self.binding_for(&summary.key) {
                SessionReadiness::Stale
            } else {
                SessionReadiness::Ready
            };
            let requires_reconciliation = self
                .conversation
                .view_for(&summary.key)
                .is_some_and(|view| view.store.requires_reconciliation());
            let unresolved_work = pending_permissions > 0
                || pending_forms > 0
                || matches!(
                    inbox,
                    InboxState::Loading | InboxState::Stale | InboxState::Unavailable
                )
                || requires_reconciliation;
            records.push(SessionResource {
                key: summary.key.clone(),
                binding: summary.binding,
                activity: summary.activity.clone(),
                transcript,
                history_error: self
                    .conversation
                    .view_for(&summary.key)
                    .and_then(|view| view.history_error.clone()),
                inbox,
                queued,
                running_jobs: self.running_job_count(&summary.key),
                pending_permissions,
                pending_forms,
                pending_reads: self
                    .interactions
                    .pending_reads
                    .get(&summary.key)
                    .map(|reads| reads.status.clone())
                    .unwrap_or_default(),
                unresolved_work,
                readiness,
            });
        }
        Arc::from(records)
    }

    pub(super) fn publish(&mut self) {
        self.enforce_conversation_budget();

        // Transcript: only a new row sequence changes this revision. Releasing the
        // detailed view also removes the published transcript.
        let current_items = self.conversation.view().map(|view| view.items.clone());
        let transcript_changed = match (&self.publication.published_items, &current_items) {
            (None, None) => false,
            (Some(published), Some(current)) => !published.same(current),
            (Some(_), None) | (None, Some(_)) => true,
        };
        if transcript_changed {
            self.publication.transcript_revision =
                self.publication.transcript_revision.wrapping_add(1);
            self.publication.published_items = current_items;
        }

        // Model names are rendered inside transcript rows, so a changed
        // catalog is a transcript change.
        if let Some(views) = self.catalogs.locations.take_views() {
            if views.as_ref() != self.catalogs.locations_shared.as_ref() {
                self.catalogs.locations_shared = views;
                self.publication.catalog_revision =
                    self.publication.catalog_revision.wrapping_add(1);
            }
        }
        if self.catalogs.models.as_ref() != self.catalogs.models_shared.as_ref() {
            self.publication.transcript_revision =
                self.publication.transcript_revision.wrapping_add(1);
            self.publication.catalog_revision = self.publication.catalog_revision.wrapping_add(1);
            self.catalogs.models_shared = self.catalogs.models.clone();
        }
        if self.catalogs.agents.as_ref() != self.catalogs.agents_shared.as_ref() {
            self.publication.catalog_revision = self.publication.catalog_revision.wrapping_add(1);
            self.catalogs.agents_shared = self.catalogs.agents.clone();
        }
        if self.catalogs.commands.as_ref() != self.catalogs.commands_shared.as_ref() {
            self.publication.catalog_revision = self.publication.catalog_revision.wrapping_add(1);
            self.catalogs.commands_shared = self.catalogs.commands.clone();
        }
        if self.catalogs.mcp_servers.as_ref() != self.catalogs.mcp_shared.as_ref() {
            self.publication.catalog_revision = self.publication.catalog_revision.wrapping_add(1);
            self.catalogs.mcp_shared = self.catalogs.mcp_servers.clone();
        }

        // Session list: compare the data, not how often it was refreshed.
        if self.sessions.all.as_slice() != &*self.sessions.shared {
            self.publication.sessions_revision = self.publication.sessions_revision.wrapping_add(1);
            self.sessions.shared = Arc::from(self.sessions.all.clone());
        }

        // Live shell tails: a poll that advanced bytes but did not change the
        // visible newest lines must not wake the window.
        if self.shell.views.as_slice() != &*self.shell.views_shared {
            self.publication.shell_output_revision =
                self.publication.shell_output_revision.wrapping_add(1);
            self.shell.views_shared = Arc::from(self.shell.views.clone());
        }

        // Pending input: the interaction store bumps its own revision.
        let interaction_revision = self.interactions.store.revision();
        if interaction_revision != self.publication.last_interaction_revision {
            self.publication.last_interaction_revision = interaction_revision;
            // The store bumps its revision on any refresh, including an
            // identical authoritative re-list. Compare the visible content so a
            // no-op refresh does not publish.
            let permissions: Arc<[PermissionView]> = self
                .interactions
                .store
                .permissions()
                .map(|(key, pending)| PermissionView {
                    request: pending.request.clone(),
                    target: OperationTarget::new(
                        key.session().clone(),
                        pending.binding,
                        pending.epoch,
                    ),
                    stale: pending.freshness != ::interactions::Freshness::Current,
                })
                .collect::<Vec<_>>()
                .into();
            if permissions.as_ref() != self.interactions.permissions.as_ref() {
                self.interactions.permissions = permissions;
                self.publication.interactions_revision =
                    self.publication.interactions_revision.wrapping_add(1);
            }
            let forms: Arc<[FormView]> = self
                .interactions
                .store
                .forms()
                .map(|(key, pending)| FormView {
                    form: pending.form.clone(),
                    target: OperationTarget::new(
                        key.session().clone(),
                        pending.binding,
                        pending.epoch,
                    ),
                    stale: pending.freshness != ::interactions::Freshness::Current,
                })
                .collect::<Vec<_>>()
                .into();
            if forms.as_ref() != self.interactions.forms.as_ref() {
                self.interactions.forms = forms;
                self.publication.interactions_revision =
                    self.publication.interactions_revision.wrapping_add(1);
            }
            let location_forms: Arc<[LocationFormView]> = self
                .interactions
                .store
                .location_forms()
                .map(|(key, pending)| LocationFormView {
                    form: pending.form.clone(),
                    directory: key.directory().clone(),
                    target: identity::LocationTarget::new(
                        key.server(),
                        key.directory().clone(),
                        pending.epoch,
                    ),
                    stale: pending.freshness != ::interactions::Freshness::Current,
                })
                .collect::<Vec<_>>()
                .into();
            if location_forms.as_ref() != self.interactions.location_forms.as_ref() {
                self.interactions.location_forms = location_forms;
                self.publication.interactions_revision =
                    self.publication.interactions_revision.wrapping_add(1);
            }
        }

        // Per-session ownership records, independent of selection.
        let resources = self.session_resources();
        if resources.as_ref() != self.publication.resources_shared.as_ref() {
            self.publication.resources_shared = resources.clone();
            self.publication.resources_revision =
                self.publication.resources_revision.wrapping_add(1);
        }
        self.publish_details(&resources);

        // Connection presentation.
        let connection = (
            self.connection.status,
            self.connection.epoch.get(),
            self.connection.version.clone(),
            self.connection.last_error.clone(),
        );
        if self.publication.last_connection.as_ref() != Some(&connection) {
            self.publication.connection_revision =
                self.publication.connection_revision.wrapping_add(1);
            self.publication.last_connection = Some(connection);
        }

        // Child-activity watch: subscribe/unsubscribe to match the parent's
        // running jobs and recompute facts from the watched resident views.
        self.refresh_child_watch();

        // Externally-visible signature. If nothing the UI can observe changed,
        // do not allocate a snapshot or wake subscribers, even though an
        // internal helper called publish().
        let view = self.conversation.view();
        let requires_reconciliation = view.is_some_and(|view| view.store.requires_reconciliation());
        let history_loaded = view.is_some_and(|view| view.history_loaded);
        let older_available =
            view.is_some_and(|view| !view.history_complete && view.history_cursor.is_some());
        let compaction = self
            .sessions
            .active_key
            .as_ref()
            .and_then(|key| self.compactions.phase(key));
        let goal = self
            .sessions
            .active_key
            .as_ref()
            .map(|key| self.goals.state(key))
            .unwrap_or_default();
        let revert_phase = self
            .sessions
            .active_key
            .as_ref()
            .and_then(|key| self.reverts.phase(key));
        let staged = self.sessions.active_key.as_ref().and_then(|key| {
            self.sessions
                .all
                .iter()
                .find(|summary| &summary.key == key)
                .and_then(|summary| summary.revert.as_ref())
                .map(|staged| (staged.message_id.clone(), staged.files.len()))
        });
        let jobs = self
            .sessions
            .active_key
            .as_ref()
            .map(|key| {
                self.jobs.state(
                    key,
                    if self.connection.status == crate::ConnectionStatus::Ready {
                        Readiness::Ready
                    } else {
                        Readiness::NotReady
                    },
                )
            })
            .unwrap_or_default();
        let queue = self
            .sessions
            .active_key
            .as_ref()
            .and_then(|key| self.queues.view(key, self.connection.epoch));
        let turn_work = self
            .sessions
            .active_key
            .as_ref()
            .and_then(|key| self.turn_work.get(key));
        let live = self
            .sessions
            .active_key
            .as_ref()
            .and_then(|key| self.live.get(key));
        if self.publication.last_live != live {
            self.publication.live_revision = self.publication.live_revision.wrapping_add(1);
            self.publication.last_live = live.clone();
        }
        let capabilities = self
            .catalogs
            .capabilities
            .connected(self.connection.client.is_some());
        let signature = PublicationSignature {
            capabilities,
            prompt_policy: self.connection.prompt_policy,
            jobs: jobs.clone(),
            revert: (revert_phase.clone(), staged),
            goal: goal.clone(),
            compaction: compaction.clone(),
            transcript_revision: self.publication.transcript_revision,
            usage_revision: view.map(|view| view.store.usage_revision()),
            sessions_revision: self.publication.sessions_revision,
            resources_revision: self.publication.resources_revision,
            interactions_revision: self.publication.interactions_revision,
            inbox_revision: self.publication.inbox_revision,
            catalog_revision: self.publication.catalog_revision,
            shell_output_revision: self.publication.shell_output_revision,
            live_revision: self.publication.live_revision,
            connection_revision: self.publication.connection_revision,
            active_key: self.sessions.active_key.clone(),
            binding: self.active_binding(),
            epoch: self.connection.epoch,
            history_loaded,
            older_available,
            requires_reconciliation,
            queue: queue.clone(),
            turn_work: turn_work.clone(),
            live: live.clone(),
            diagnostics_revision: self.publication.diagnostics_revision,
            child_activity: self.publication.child_activity.clone(),
        };
        if self.publication.published_signature.as_ref() == Some(&signature) {
            return;
        }
        self.publication.published_signature = Some(signature);
        self.publication.publication_revision =
            self.publication.publication_revision.wrapping_add(1);
        let publication_revision = self.publication.publication_revision;

        let usage = self
            .conversation
            .view_mut()
            .map(super::session_view::ConversationView::message_usage);
        let active_responses = self
            .conversation
            .view_mut()
            .map(super::session_view::ConversationView::response_index);
        let active = self.sessions.active_key.as_ref().and_then(|key| {
            let view = self.conversation.view_for(key)?;
            if !view.history_loaded {
                return None;
            }
            Some(Arc::new(ActiveConversation {
                key: key.clone(),
                target: OperationTarget::new(
                    key.clone(),
                    self.active_binding(),
                    self.connection.epoch,
                ),
                items: view.items.clone(),
                older_available: !view.history_complete && view.history_cursor.is_some(),
                usage: usage.clone().unwrap_or_default(),
                responses: active_responses.clone().unwrap_or_default(),
                requires_reconciliation: view.store.requires_reconciliation(),
            }))
        });
        let snapshot = Arc::new(ServerSnapshot {
            server: self.config.server,
            epoch: self.connection.epoch,
            status: self.connection.status,
            version: self.connection.version.clone(),
            server_now_ms: self.connection.server_now_ms,
            sessions: self.sessions.shared.clone(),
            resources: self.publication.resources_shared.clone(),
            models: self.catalogs.models_shared.clone(),
            agents: self.catalogs.agents_shared.clone(),
            commands: self.catalogs.commands_shared.clone(),
            mcp_servers: self.catalogs.mcp_shared.clone(),
            location_catalogs: self.catalogs.locations_shared.clone(),
            capabilities,
            prompt_policy: self.connection.prompt_policy,
            compaction,
            goal,
            jobs,
            revert_phase,
            inbox: self.interactions.inbox.clone(),
            queue,
            live,
            live_revision: self.publication.live_revision,
            turn_work,
            active,
            permissions: self.interactions.permissions.clone(),
            forms: self.interactions.forms.clone(),
            location_forms: self.interactions.location_forms.clone(),
            shell_outputs: self.shell.views_shared.clone(),
            last_error: self.connection.last_error.clone(),
            diagnostics: self.connection.diagnostics.iter().cloned().collect(),
            child_activity: self.publication.child_activity.as_ref().clone(),
            transcript_revision: self.publication.transcript_revision,
            sessions_revision: self.publication.sessions_revision,
            resources_revision: self.publication.resources_revision,
            interactions_revision: self.publication.interactions_revision,
            inbox_revision: self.publication.inbox_revision,
            catalog_revision: self.publication.catalog_revision,
            shell_output_revision: self.publication.shell_output_revision,
            connection_revision: self.publication.connection_revision,
            publication_revision,
        });
        // The requester may have stopped waiting; a lost reply is not an error.
        drop(self.publication.updates.send(snapshot));
    }

    /// Accounts for caches owned outside each conversation view, pins views
    /// that still own shell polling state, and evicts the oldest unleased views
    /// when either configured budget is exceeded.
    pub(super) fn enforce_conversation_budget(&mut self) {
        let keys = self.conversation.resident_keys();
        for key in &keys {
            let diff_bytes = self
                .conversation
                .view_for(key)
                .map_or(0, |view| view.diff_cache.estimated_retained_bytes());
            let shell_bytes = self.shell.estimated_retained_bytes(key);
            let external_bytes = diff_bytes.saturating_add(shell_bytes);
            self.conversation.set_external_bytes(key, external_bytes);
            if shell_bytes > 0 {
                self.conversation.lease(SHELL_VIEW_READER, key);
            } else {
                self.conversation.release_lease(SHELL_VIEW_READER, key);
            }
        }

        let report = self.conversation.enforce_budget(self.config.residency);
        for key in &report.evicted {
            self.abort_history(key);
        }
        if !report.evicted.is_empty() || report.leased_over_budget {
            tracing::debug!(
                evicted_views = report.evicted.len(),
                resident_views = report.resident_views,
                estimated_retained_bytes = report.estimated_bytes,
                leased_over_budget = report.leased_over_budget,
                "conversation residency budget enforced"
            );
        }
    }
}
