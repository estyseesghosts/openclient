//! Session catalog refresh, mutation and child-session completions.

use super::{
    fetch_children, fetch_sessions, Actor, CallerSettlement, CatalogField, Completion,
    SessionMutationKind, ACTOR_NETWORK_TIMEOUT,
};
use crate::commands::ChildrenOutcome;
use crate::commands::CreateSessionOutcome;
use crate::commands::SessionMutationOutcome;
use crate::snapshot::Proof;
use crate::snapshot::SessionSummary;
use harness_api::BackendError;
use harness_api::ModelRef;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::MessageId;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionKey;
use tokio::sync::oneshot;

/// Converts one wire session into the presentation summary.
pub(super) fn summary_from_info(
    server: ServerId,
    session: harness_api::SessionRecord,
) -> SessionSummary {
    // A list response cannot prove a session is working when it carries no
    // busy/idle timestamp. Treat that as Unknown, not Idle: cached optimistic
    // state must not outlive the authoritative reconcile.
    let activity = match (session.busy_ms, session.idle_ms) {
        (Some(busy), Some(idle)) if busy > idle => crate::snapshot::SessionActivity::Busy,
        (Some(_), None) => crate::snapshot::SessionActivity::Busy,
        (_, Some(_)) => crate::snapshot::SessionActivity::Idle,
        (None, None) => crate::snapshot::SessionActivity::Unknown,
    };
    let permission_mode = session
        .status_detail
        .as_ref()
        .and_then(|detail| detail.permission_mode);
    let last_execution = session
        .outcome
        .map(crate::snapshot::ExecutionResult::from_outcome);
    SessionSummary {
        revert: session.revert,
        key: SessionKey::new(server, session.id),
        title: session
            .title
            .unwrap_or_else(|| "Untitled session".to_owned()),
        project_id: session.project,
        location: session.directory,
        parent: session.parent,
        updated_ms: session.updated_ms as i64,
        agent: session.agent,
        model: session.model,
        permission_policy: session.permission_policy,
        pending_agent: session.pending_agent,
        pending_model: session.pending_model,
        cost: session.cost,
        tokens: session.tokens,
        outcome: session.outcome,
        viewed: session.viewed,
        idle_ms: session.idle_ms,
        busy_ms: session.busy_ms,
        busy: activity.is_working(),
        activity,
        last_execution,
        status_observed_ms: 0,
        archived: session.archived,
        binding: BindingRevision::INITIAL,
        permission_mode,
    }
}

/// Whether an incoming list entry that reports work predates an idle event
/// already applied to `old`.
///
/// An idle event is stamped with the server's clock in `status_observed_ms`.
/// A busy list entry is only newer when its own busy instant is strictly
/// later than that stamp. An entry without a busy instant cannot prove it
/// is newer, so it does not replace the observed idle either. List-derived
/// state carries no stamp, so it never blocks a later list.
fn list_predates_idle(old: &SessionSummary, incoming: &SessionSummary) -> bool {
    if old.activity != crate::snapshot::SessionActivity::Idle
        || old.status_observed_ms <= 0
        || incoming.activity != crate::snapshot::SessionActivity::Busy
    {
        return false;
    }
    match incoming.busy_ms {
        Some(busy_ms) => busy_ms <= old.status_observed_ms as f64,
        None => true,
    }
}

impl Actor {
    pub(super) fn create_session(
        &mut self,
        expected_connection: ConnectionEpoch,
        directory: identity::LocationKey,
        (model, agent): (Option<ModelRef>, Option<String>),
        policy: Option<harness_api::PermissionPolicy>,
        title: Option<String>,
        completion: oneshot::Sender<CreateSessionOutcome>,
    ) {
        if expected_connection != self.connection.epoch {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CreateSessionOutcome::Rejected {
                reason: "the connection changed before session creation was dispatched".into(),
            }));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CreateSessionOutcome::Rejected {
                reason: "offline; a session cannot be created".into(),
            }));
            return;
        };
        // A requested model must be offered by this location's catalog, with
        // its variant; the server would otherwise substitute or bill another.
        if let Some(model) = &model {
            let checked = self
                .location_catalog(directory.as_str(), "model", |entry| &entry.models)
                .and_then(|models| {
                    harness_api::check_model(model, Some(&models)).map_err(|why| why.to_string())
                });
            if let Err(why) = checked {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(CreateSessionOutcome::Rejected {
                    reason: format!(
                        "{}/{} was not used: {why}; the session was not created",
                        model.provider_id, model.id
                    ),
                }));
                return;
            }
        }
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CreateSessionOutcome::LocalOverload {
                reason: "the local control queue is full; the session was not created".into(),
            }));
            return;
        };
        let mut settle = CallerSettlement::new(
            completion,
            CreateSessionOutcome::Rejected {
                reason: "session creation was cancelled before dispatch".into(),
            },
            CreateSessionOutcome::Unknown {
                reason: "connection changed before session creation was known".into(),
            },
        );
        self.spawn_durable_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result = client
                .create_session(&harness_api::NewSession {
                    directory,
                    model,
                    agent,
                    policy,
                    title,
                })
                .await;
            let completion = settle.take_sender();
            Completion::CreateSession {
                epoch,
                completion,
                result,
            }
        });
    }

    pub(super) fn list_children(
        &mut self,
        parent: SessionKey,
        filter: harness_api::SessionFilter,
        target: Option<OperationTarget>,
        completion: oneshot::Sender<ChildrenOutcome>,
    ) {
        let unavailable = |reason: &str| ChildrenOutcome::Unavailable {
            reason: reason.into(),
        };
        if parent.server() != self.config.server {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(unavailable("children belong to another server")));
            return;
        }
        if target.as_ref().is_some_and(|target| {
            target.expected_connection() != self.connection.epoch
                || target.expected_binding() != self.binding_for(target.session())
        }) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(unavailable("the parent session target is stale")));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(unavailable("offline; children cannot be listed")));
            return;
        };
        let server = self.config.server;
        let epoch = self.connection.epoch;
        let started_generation = self.sessions.generation;
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            ChildrenOutcome::Unavailable {
                reason: "the child list was cancelled before dispatch".into(),
            },
            ChildrenOutcome::Unavailable {
                reason: "connection changed before the children were read".into(),
            },
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result = fetch_children(client.as_ref(), server, &parent, &filter).await;
            let completion = settle.take_sender();
            Completion::Children {
                target,
                parent,
                epoch,
                started_generation,
                completion,
                result,
            }
        });
    }

    /// Reads one session's parent link. The answer carries the connection it
    /// was read on; nothing in the actor's state is changed by it.
    pub(super) fn session_parent(
        &mut self,
        session: SessionKey,
        completion: oneshot::Sender<crate::commands::ParentLookup>,
    ) {
        use crate::commands::ParentLookup;
        if session.server() != self.config.server {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(ParentLookup::ForeignServer));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(ParentLookup::Offline));
            return;
        };
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let mut settle =
            CallerSettlement::new(completion, ParentLookup::Replaced, ParentLookup::Replaced);
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(client.session(&session)).await;
            let completion = settle.take_sender();
            Completion::ParentLookup {
                epoch,
                completion,
                result,
            }
        });
    }

    pub(super) fn session_mutation(
        &mut self,
        target: OperationTarget,
        kind: SessionMutationKind,
        completion: oneshot::Sender<SessionMutationOutcome>,
        title: Option<String>,
        archived: Option<bool>,
    ) {
        let failed = |reason: &str| SessionMutationOutcome::Failed {
            reason: reason.into(),
        };
        if let Some(block) = self.feature_block(&target, harness_api::Feature::SessionEditing) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed(block.message())));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed("offline; the session was not changed")));
            return;
        };
        let epoch = self.connection.epoch;
        let session = target.session().clone();
        let id = self.next_request();
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(SessionMutationOutcome::LocalOverload {
                reason: "the local control queue is full; the session was not changed".into(),
            }));
            return;
        };
        let mut settle = CallerSettlement::new(
            completion,
            SessionMutationOutcome::Failed {
                reason: "the session mutation was cancelled before dispatch".into(),
            },
            SessionMutationOutcome::Unknown {
                reason: "connection changed before the session mutation was known".into(),
            },
        );
        self.spawn_durable_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result = match kind {
                SessionMutationKind::Rename => super::bounded_request(
                    client
                        .management()
                        .update_session(&target, title.as_deref(), None),
                )
                .await
                .map(|()| None),
                SessionMutationKind::Archive => super::bounded_request(
                    client.management().update_session(&target, None, archived),
                )
                .await
                .map(|()| None),
                SessionMutationKind::Delete => {
                    super::bounded_request(client.management().delete_session(&target))
                        .await
                        .map(|()| None)
                }
                SessionMutationKind::Fork
                | SessionMutationKind::Move
                | SessionMutationKind::RevertHistory
                | SessionMutationKind::Import => {
                    Err(BackendError::decode("this action uses a dedicated command"))
                }
            };
            let completion = settle.take_sender();
            Completion::SessionMutation {
                epoch,
                session,
                kind,
                completion,
                result: Box::new(result),
            }
        });
    }

    pub(super) fn usage_limits(
        &mut self,
        directory: String,
        completion: oneshot::Sender<Result<Option<harness_api::UsageReport>, String>>,
    ) {
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline; limits are unavailable".into())));
            return;
        };
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("the local control queue is full".into())));
            return;
        };
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            Err("the limits read was cancelled before dispatch".into()),
            Err("connection changed before the limits were read".into()),
        );
        self.spawn_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(client.inspection().usage_limits(&directory)).await;
            let completion = settle.take_sender();
            Completion::UsageLimits { completion, result }
        });
    }

    /// Reads the harness's own permission policy for one location. This is an
    /// inspection: nothing about the harness configuration is changed.
    pub(super) fn permission_policy(
        &mut self,
        directory: String,
        completion: oneshot::Sender<Result<harness_api::PermissionPolicy, String>>,
    ) {
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline; the policy is unavailable".into())));
            return;
        };
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            Err("the policy read was cancelled before dispatch".into()),
            Err("connection changed before the policy was read".into()),
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result =
                super::bounded_request(client.inspection().permission_policy(&directory)).await;
            let completion = settle.take_sender();
            Completion::PermissionPolicy { completion, result }
        });
    }

    pub(super) fn revert_history(
        &mut self,
        target: OperationTarget,
        before: MessageId,
        completion: oneshot::Sender<SessionMutationOutcome>,
    ) {
        let failed = |reason: &str| SessionMutationOutcome::Failed {
            reason: reason.into(),
        };
        if let Some(block) = self.feature_block(&target, harness_api::Feature::HistoryRevert) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed(block.message())));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed("offline; nothing was reverted")));
            return;
        };
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(SessionMutationOutcome::LocalOverload {
                reason: "the local control queue is full; nothing was reverted".into(),
            }));
            return;
        };
        let epoch = self.connection.epoch;
        let session = target.session().clone();
        // A queued prompt was written against the turns about to go.
        self.stop_queue(&session, storage_redb::QueuePause::Interrupted);
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            failed("the revert was cancelled before dispatch"),
            SessionMutationOutcome::Unknown {
                reason: "connection changed before the revert was known".into(),
            },
        );
        self.spawn_durable_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result =
                super::bounded_request(client.management().revert_history(&target, &before))
                    .await
                    .map(|()| None);
            let completion = settle.take_sender();
            Completion::SessionMutation {
                epoch,
                session,
                kind: SessionMutationKind::RevertHistory,
                completion,
                result: Box::new(result),
            }
        });
    }

    /// Discards everything held about a session's turns and reads them again.
    pub(super) fn reset_history(&mut self, session: &SessionKey) {
        self.abort_history(session);
        self.conversation.remove(session);
        self.turn_work.forget(session);
        self.live.forget(session);
        self.ledger.mark_dirty(session);
        if self.sessions.active_key.as_ref() == Some(session) {
            let binding = self.binding_for(session);
            self.conversation
                .acquire(session.clone(), self.connection.epoch, binding);
            self.ledger.mark_materialized(session);
            self.request_history_tail(session.clone());
        }
    }

    /// Imports one previously exported session.
    ///
    /// Only a server export can be imported; a client-side document is refused
    /// by the adapter with its own invalid-request error. This is a mutation,
    /// so a lost acknowledgement is reported as unknown and never resent.
    pub(super) fn import_session(
        &mut self,
        export: harness_api::SessionExport,
        location: Option<identity::LocationKey>,
        completion: oneshot::Sender<SessionMutationOutcome>,
    ) {
        let failed = |reason: &str| SessionMutationOutcome::Failed {
            reason: reason.into(),
        };
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed("offline; the session was not imported")));
            return;
        };
        if !client.supports(harness_api::Feature::SessionImport) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed(
                self.refusal("this server does not support session import"),
            )));
            return;
        }
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(SessionMutationOutcome::LocalOverload {
                reason: "the local control queue is full; the session was not imported".into(),
            }));
            return;
        };
        let epoch = self.connection.epoch;
        let session = SessionKey::new(self.config.server, export.session.id.clone());
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            failed("the import was cancelled before dispatch"),
            SessionMutationOutcome::Unknown {
                reason: "connection changed before the import was known".into(),
            },
        );
        self.spawn_durable_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(
                client
                    .management()
                    .import_session(&export, location.as_ref()),
            )
            .await
            .map(Some);
            let completion = settle.take_sender();
            Completion::SessionMutation {
                epoch,
                session,
                kind: SessionMutationKind::Import,
                completion,
                result: Box::new(result),
            }
        });
    }

    /// Reads one server export document from a path or text.
    ///
    /// Reading and parsing happen off the actor thread. A bad document is
    /// refused by [`Self::complete_import_document`] and never reaches the
    /// server.
    pub(super) fn import_session_document(
        &mut self,
        source: crate::import::SessionImportSource,
        location: Option<identity::LocationKey>,
        completion: oneshot::Sender<SessionMutationOutcome>,
    ) {
        let failed = |reason: &str| SessionMutationOutcome::Failed {
            reason: reason.into(),
        };
        if !self.supports(harness_api::Feature::SessionImport) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed(
                self.refusal("this server does not support session import"),
            )));
            return;
        }
        if self.connection.client.is_none() {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed("offline; the session was not imported")));
            return;
        }
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            SessionMutationOutcome::Failed {
                reason: "the import was cancelled before dispatch".into(),
            },
            SessionMutationOutcome::Unknown {
                reason: "connection changed before the import was known".into(),
            },
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result = match tokio::time::timeout(
                super::REQUEST_TIMEOUT,
                crate::import::read_document(&source),
            )
            .await
            {
                Ok(result) => result,
                Err(_) => Err("the request timed out".into()),
            };
            let completion = settle.take_sender();
            Completion::ImportDocument {
                location,
                completion,
                result,
            }
        });
    }

    /// Settles one document read, dispatching the import only when it parsed.
    pub(super) fn complete_import_document(
        &mut self,
        location: Option<identity::LocationKey>,
        completion: oneshot::Sender<SessionMutationOutcome>,
        result: Result<harness_api::SessionExportDocument, String>,
    ) {
        match result {
            Ok(document) => self.dispatch_import_document(document, location, completion),
            Err(reason) => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(SessionMutationOutcome::Failed { reason }));
            }
        }
    }

    /// Imports one parsed server export document.
    ///
    /// This is a mutation, so a lost acknowledgement is reported as unknown
    /// and never resent.
    fn dispatch_import_document(
        &mut self,
        document: harness_api::SessionExportDocument,
        location: Option<identity::LocationKey>,
        completion: oneshot::Sender<SessionMutationOutcome>,
    ) {
        let failed = |reason: &str| SessionMutationOutcome::Failed {
            reason: reason.into(),
        };
        let Some(session_id) = document.session_id() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed("the import document names no valid session")));
            return;
        };
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed("offline; the session was not imported")));
            return;
        };
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(SessionMutationOutcome::LocalOverload {
                reason: "the local control queue is full; the session was not imported".into(),
            }));
            return;
        };
        let epoch = self.connection.epoch;
        let session = SessionKey::new(self.config.server, session_id);
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            failed("the import was cancelled before dispatch"),
            SessionMutationOutcome::Unknown {
                reason: "connection changed before the import was known".into(),
            },
        );
        self.spawn_durable_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(
                client
                    .management()
                    .import_session_document(&document, location.as_ref()),
            )
            .await
            .map(Some);
            let completion = settle.take_sender();
            Completion::SessionMutation {
                epoch,
                session,
                kind: SessionMutationKind::Import,
                completion,
                result: Box::new(result),
            }
        });
    }

    pub(super) fn fork_session(
        &mut self,
        target: OperationTarget,
        before: Option<MessageId>,
        completion: oneshot::Sender<SessionMutationOutcome>,
    ) {
        let failed = |reason: &str| SessionMutationOutcome::Failed {
            reason: reason.into(),
        };
        if let Some(block) = self.feature_block(&target, harness_api::Feature::Fork) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed(block.message())));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed("offline; the session was not forked")));
            return;
        };
        let epoch = self.connection.epoch;
        let session = target.session().clone();
        let id = self.next_request();
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(SessionMutationOutcome::LocalOverload {
                reason: "the local control queue is full; the session was not forked".into(),
            }));
            return;
        };
        let mut settle = CallerSettlement::new(
            completion,
            SessionMutationOutcome::Failed {
                reason: "the fork was cancelled before dispatch".into(),
            },
            SessionMutationOutcome::Unknown {
                reason: "connection changed before the fork was known".into(),
            },
        );
        self.spawn_durable_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(
                client
                    .management()
                    .fork_session(target.session(), before.as_ref()),
            )
            .await
            .map(Some);
            let completion = settle.take_sender();
            Completion::SessionMutation {
                epoch,
                session,
                kind: SessionMutationKind::Fork,
                completion,
                result: Box::new(result),
            }
        });
    }

    /// Moves one session to another project directory.
    ///
    /// A session proved idle moves now. A working or unproven session queues
    /// the move, so the server delivers it at the next step boundary instead
    /// of changing the directory under a running turn.
    pub(super) fn move_session(
        &mut self,
        target: OperationTarget,
        destination: identity::LocationKey,
        completion: oneshot::Sender<SessionMutationOutcome>,
    ) {
        let failed = |reason: &str| SessionMutationOutcome::Failed {
            reason: reason.into(),
        };
        if let Some(block) = self.feature_block(&target, harness_api::Feature::SessionEditing) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed(block.message())));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed("offline; the session was not moved")));
            return;
        };
        let delivery = self.move_delivery(target.session());
        let epoch = self.connection.epoch;
        let session = target.session().clone();
        let id = self.next_request();
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(SessionMutationOutcome::LocalOverload {
                reason: "the local control queue is full; the session was not moved".into(),
            }));
            return;
        };
        let mut settle = CallerSettlement::new(
            completion,
            failed("the move was cancelled before dispatch"),
            SessionMutationOutcome::Unknown {
                reason: "connection changed before the move was known".into(),
            },
        );
        self.spawn_durable_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(client.management().move_session(
                &target,
                &destination,
                delivery,
            ))
            .await
            .map(|()| None);
            let completion = settle.take_sender();
            Completion::SessionMutation {
                epoch,
                session,
                kind: SessionMutationKind::Move,
                completion,
                result: Box::new(result),
            }
        });
    }

    /// The delivery boundary for a move: immediate only when the session is
    /// proved idle; working or unknown sessions queue the move so it lands at
    /// a step boundary.
    fn move_delivery(&self, session: &SessionKey) -> Option<harness_api::Delivery> {
        let idle = self.sessions.all.iter().any(|summary| {
            &summary.key == session && summary.activity == crate::snapshot::SessionActivity::Idle
        });
        if idle {
            None
        } else {
            Some(harness_api::Delivery::Queue)
        }
    }

    /// Starts a session-list refresh off the actor.
    ///
    /// One request may be in flight at a time. A caller that needs fresher
    /// data while it is pending asks for exactly one follow-up instead of
    /// spawning an equivalent request.
    pub(super) fn refresh_sessions(&mut self) {
        if self.sessions.refresh_pending {
            self.sessions.refresh_again = true;
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            return;
        };
        self.sessions.refresh_pending = true;
        let server = self.config.server;
        let epoch = self.connection.epoch;
        let started_generation = self.next_catalog_generation();
        let id = self.next_request();
        self.sessions.refresh_request = Some(id);
        // The listing keeps the catalog's current filter, so a follow-up
        // refresh after an event does not silently widen a filtered view.
        let filter = self.sessions.refresh_filter.clone();
        self.spawn_bulk_request(id, async move {
            let deadline = std::time::Instant::now() + ACTOR_NETWORK_TIMEOUT;
            let result = fetch_sessions(client.as_ref(), server, deadline, &filter).await;
            Completion::Sessions {
                epoch,
                started_generation,
                result,
            }
        });
    }

    /// Clears a pending catalog request after an abort or reconnect.
    pub(super) fn reset_catalog_refresh(&mut self) {
        self.sessions.refresh_pending = false;
        self.sessions.refresh_request = None;
        self.sessions.refresh_again = false;
    }

    /// Clears the pending flag when the list task named by the given id died
    /// without completing. Returns whether the dead task owned the pending
    /// refresh.
    pub(super) fn reap_dead_refresh(&mut self, id: super::RequestId) -> bool {
        self.sessions.reap_refresh(id)
    }

    /// The latest catalog generation, without advancing it. A read stamped
    /// with this value rejects only observations made after it began, and it
    /// does not invalidate concurrent catalog reads such as a child listing.
    /// Stamps a row's activity as observed at the current generation without
    /// advancing it. A bulk status read is not a catalog change, so it must not
    /// fail a child listing that is in flight; a later reconcile still keeps
    /// activity observed after its own read began.
    pub(super) fn stamp_activity_observed(&mut self, key: &SessionKey) {
        let generation = self.sessions.generation;
        self.sessions
            .observations
            .entry(key.clone())
            .or_default()
            .activity = generation;
    }

    pub(super) fn current_catalog_generation(&self) -> u64 {
        self.sessions.generation
    }

    pub(super) fn next_catalog_generation(&mut self) -> u64 {
        self.sessions.generation = self.sessions.generation.wrapping_add(1);
        self.sessions.generation
    }

    /// Applies one catalog generation to a session's field marks.
    pub(super) fn mark_session(&mut self, key: &SessionKey, field: CatalogField) -> u64 {
        let generation = self.next_catalog_generation();
        let observation = self.sessions.observations.entry(key.clone()).or_default();
        match field {
            CatalogField::Activity => observation.activity = generation,
            CatalogField::Binding => observation.binding = generation,
            CatalogField::Title => observation.title = generation,
            CatalogField::Archive => observation.archive = generation,
            CatalogField::Usage => observation.usage = generation,
            CatalogField::Deletion => observation.deletion = generation,
            CatalogField::Creation => observation.creation = generation,
        }
        generation
    }

    /// Forgets the known children of a deleted session, at any depth.
    ///
    /// The server cascades a delete to descendants, so a child whose parent
    /// is gone is a deletion, not an omission. Children are removed here
    /// instead of waiting for a refresh, which a root refresh cannot use to
    /// prove absence.
    pub(super) fn forget_deleted_children(&mut self, deleted: &SessionKey) {
        // A deleted child is itself a deletion. A deleted root keeps the
        // existing refresh path, so root reconcile is unchanged.
        let deleted_is_child = self
            .sessions
            .all
            .iter()
            .any(|summary| &summary.key == deleted && summary.parent.is_some());
        if deleted_is_child {
            self.mark_session(deleted, CatalogField::Deletion);
            self.sessions.bindings.remove(deleted);
            self.sessions.all.retain(|summary| &summary.key != deleted);
        }
        let mut pending = vec![deleted.session().clone()];
        while let Some(parent) = pending.pop() {
            let children: Vec<SessionKey> = self
                .sessions
                .all
                .iter()
                .filter(|summary| summary.parent.as_ref() == Some(&parent))
                .map(|summary| summary.key.clone())
                .collect();
            if children.is_empty() {
                continue;
            }
            for child in &children {
                self.mark_session(child, CatalogField::Deletion);
                self.sessions.bindings.remove(child);
                pending.push(child.session().clone());
            }
            self.sessions
                .all
                .retain(|summary| !children.contains(&summary.key));
        }
    }

    /// Merges a fetched catalog with newer local observations.
    ///
    /// A list response is authoritative only for fields that have not changed
    /// since the request began. Binding, title, archive state, activity and
    /// tombstones are preserved independently, so a move during a refresh does
    /// not roll back to the earlier directory and a rename does not resurrect
    /// an old title.
    pub(super) fn reconcile_session_list(
        &mut self,
        fetched: Vec<SessionSummary>,
        complete: ListCompleteness,
        started_generation: u64,
    ) -> Vec<SessionSummary> {
        let complete = complete == ListCompleteness::Complete;
        let mut merged = Vec::with_capacity(fetched.len());
        let mut returned = std::collections::HashSet::new();
        for mut incoming in fetched {
            let key = incoming.key.clone();
            returned.insert(key.clone());
            let observation = self
                .sessions
                .observations
                .get(&key)
                .copied()
                .unwrap_or_default();
            if observation.deletion > started_generation {
                continue;
            }
            if let Some(old) = self.sessions.all.iter().find(|summary| summary.key == key) {
                if observation.activity > started_generation || list_predates_idle(old, &incoming) {
                    incoming.activity = old.activity.clone();
                    incoming.busy = old.busy;
                    incoming.busy_ms = old.busy_ms;
                    incoming.idle_ms = old.idle_ms;
                    incoming.last_execution = old.last_execution;
                    incoming.status_observed_ms = old.status_observed_ms;
                } else if incoming.last_execution.is_none() && !incoming.busy && !old.busy {
                    // Not every server lists how the last turn ended. Silence
                    // about it does not undo the result its event reported.
                    incoming.last_execution = old.last_execution;
                }
                if observation.binding > started_generation {
                    incoming.project_id = old.project_id.clone();
                    incoming.location = old.location.clone();
                }
                if observation.title > started_generation {
                    incoming.title = old.title.clone();
                }
                if observation.archive > started_generation {
                    incoming.archived = old.archived;
                }
                if observation.usage > started_generation {
                    incoming.cost = old.cost;
                    incoming.tokens = old.tokens;
                }
            }
            incoming.binding = self
                .sessions
                .bindings
                .get(&key)
                .copied()
                .unwrap_or(BindingRevision::INITIAL);
            merged.push(incoming);
        }

        // A local creation completion may be newer than the response. Keep it
        // until a later list proves it is present.
        for old in &self.sessions.all {
            if returned.contains(&old.key) {
                continue;
            }
            let observation = self
                .sessions
                .observations
                .get(&old.key)
                .copied()
                .unwrap_or_default();
            if observation.creation > started_generation
                && observation.deletion <= started_generation
            {
                merged.insert(0, old.clone());
            } else if !complete && old.parent.is_none() && observation.deletion == 0 {
                // An incomplete root listing proves nothing about roots it
                // never reached, so keep previously known roots.
                let mut kept = old.clone();
                kept.binding = self
                    .sessions
                    .bindings
                    .get(&old.key)
                    .copied()
                    .unwrap_or(BindingRevision::INITIAL);
                merged.push(kept);
            } else if old.parent.is_some() && observation.deletion == 0 {
                // A root refresh cannot list children on every backend, so
                // its absence proves nothing. Only a deletion or a complete
                // child listing of the parent removes a child.
                let mut kept = old.clone();
                kept.binding = self
                    .sessions
                    .bindings
                    .get(&old.key)
                    .copied()
                    .unwrap_or(BindingRevision::INITIAL);
                merged.push(kept);
            }
        }

        // Observations folded into this response no longer need to be kept.
        // A newer tombstone remains until a later list supersedes it.
        self.sessions
            .observations
            .retain(|_, observation| observation.deletion > started_generation);
        let present: std::collections::HashSet<&SessionKey> =
            merged.iter().map(|summary| &summary.key).collect();
        self.sessions
            .usage_observed_ms
            .retain(|key, _| present.contains(key));
        merged
    }

    /// Applies a session-list refresh or session creation.
    pub(super) async fn complete_sessions(&mut self, completion: Completion) {
        match completion {
            Completion::Sessions {
                epoch,
                started_generation,
                result,
            } => {
                if epoch != self.connection.epoch {
                    // The replacement connection already reset the pending
                    // flag when it connected; clearing it here would discard
                    // the request that belongs to the new generation.
                    return;
                }
                self.sessions.refresh_pending = false;
                self.sessions.refresh_request = None;
                let refresh_again = std::mem::take(&mut self.sessions.refresh_again);
                match result {
                    Ok(listing) => {
                        self.sessions.all = self.reconcile_session_list(
                            listing.sessions,
                            if listing.complete {
                                ListCompleteness::Complete
                            } else {
                                ListCompleteness::Partial
                            },
                            started_generation,
                        );
                        // The list was actually replaced, so settled revert
                        // doubt no longer applies. Clearing it here, not in
                        // refresh(), keeps Unknown blocking when this read
                        // fails or never runs.
                        self.reverts.reconciled();
                        self.ledger
                            .retain(self.sessions.all.iter().map(|summary| summary.key.clone()));
                        self.persist_sessions();
                        self.resume_held_transcripts();
                        if let Some(active) = &self.sessions.active_key {
                            if let Some(location) = self
                                .sessions
                                .all
                                .iter()
                                .find(|summary| &summary.key == active)
                                .map(|summary| summary.location.clone())
                            {
                                self.refresh_models(location);
                            }
                        }
                        // A location-owned form can only be queried once the
                        // catalog names its location.
                        if let Some(client) = self.connection.client.clone() {
                            self.spawn_location_pending(&client);
                        }
                        self.refresh_mcp();
                        self.sweep_root_jobs();
                    }
                    Err(error) => self.connection.last_error = Some(error.message),
                }
                if refresh_again {
                    self.refresh_sessions();
                }
                self.publish();
            }
            Completion::CreateSession {
                epoch,
                completion,
                result,
            } => {
                if epoch != self.connection.epoch {
                    // A result from a replaced connection is historical. It may
                    // be reported to its caller, but it must not mutate the
                    // replacement generation's catalog, persistence or
                    // diagnostics.
                    let outcome = match result {
                        Ok(info) => CreateSessionOutcome::Created {
                            session: SessionKey::new(self.config.server, info.id),
                        },
                        Err(error) if error.kind.admission_unknown() => {
                            CreateSessionOutcome::Unknown {
                                reason: format!(
                                    "session creation is unknown ({}); the connection was replaced",
                                    error.message
                                ),
                            }
                        }
                        Err(error) => CreateSessionOutcome::Rejected {
                            reason: error.message,
                        },
                    };
                    // The requester may have stopped waiting; a lost reply is not an error.
                    drop(completion.send(outcome));
                    return;
                }

                let outcome = match result {
                    Ok(info) => {
                        let key = SessionKey::new(self.config.server, info.id.clone());
                        self.sessions.all.retain(|summary| summary.key != key);
                        self.sessions
                            .all
                            .insert(0, summary_from_info(self.config.server, info));
                        self.sessions.shared = self.sessions.all.clone().into();
                        self.mark_session(&key, CatalogField::Creation);
                        self.publication.sessions_revision =
                            self.publication.sessions_revision.wrapping_add(1);
                        self.connection.last_error = None;
                        self.persist_sessions();
                        CreateSessionOutcome::Created { session: key }
                    }
                    Err(error) if error.kind.admission_unknown() => {
                        // The session may exist without a returned identity.
                        // Return Unknown immediately and reconcile through the
                        // tracked catalog request, never by awaiting inside the
                        // actor's completion handler.
                        let reason = format!(
                            "session creation is unknown ({}); reconciling the session list",
                            error.message
                        );
                        self.connection.last_error = Some(reason.clone());
                        self.refresh_sessions();
                        CreateSessionOutcome::Unknown { reason }
                    }
                    Err(error) => {
                        self.connection.last_error = Some(error.message.clone());
                        CreateSessionOutcome::Rejected {
                            reason: error.message,
                        }
                    }
                };
                if matches!(&outcome, CreateSessionOutcome::Created { .. }) {
                    self.refresh_sessions();
                }
                self.publish();
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(outcome));
            }
            _ => unreachable!("complete_sessions received another completion"),
        }
    }

    /// Applies a rename, archive, fork or delete result.
    pub(super) fn complete_session_mutation(&mut self, completion: Completion) {
        match completion {
            Completion::SessionMutation {
                epoch,
                session,
                kind,
                completion,
                result,
            } => {
                let result = *result;
                if epoch != self.connection.epoch {
                    // A mutation result from a replaced connection is
                    // historical and must not touch the replacement
                    // generation's catalog or diagnostics, but an Ok is
                    // proof the mutation applied: report the proved
                    // outcome. Reserve Unknown for an uncertain error.
                    let outcome = match result {
                        Ok(info) => match kind {
                            SessionMutationKind::Fork => info.map_or_else(
                                || SessionMutationOutcome::Failed {
                                    reason: "the fork response carried no session".into(),
                                },
                                |info| SessionMutationOutcome::Forked {
                                    session: SessionKey::new(self.config.server, info.id),
                                },
                            ),
                            SessionMutationKind::Import => info.map_or_else(
                                || SessionMutationOutcome::Failed {
                                    reason: "the import response carried no session".into(),
                                },
                                |info| SessionMutationOutcome::Imported {
                                    session: SessionKey::new(self.config.server, info.id),
                                },
                            ),
                            _ => SessionMutationOutcome::Succeeded,
                        },
                        Err(error) if error.kind.admission_unknown() => {
                            SessionMutationOutcome::Unknown {
                                reason: format!("{}; the connection was replaced", error.message),
                            }
                        }
                        Err(error) => SessionMutationOutcome::Failed {
                            reason: error.message,
                        },
                    };
                    // The requester may have stopped waiting; a lost reply is not an error.
                    drop(completion.send(outcome));
                    return;
                }
                let outcome = match result {
                    Ok(info) => {
                        self.connection.last_error = None;
                        match kind {
                            SessionMutationKind::Delete => {
                                if self.sessions.active_key.as_ref() == Some(&session) {
                                    self.sessions.active_key = None;
                                    self.conversation.release();
                                    self.publish_inbox();
                                    self.clear_background_intent();
                                }
                                self.forget_deleted_children(&session);
                                self.abort_history(&session);
                                self.clear_shell_session_state(&session);
                                self.conversation.remove(&session);
                                self.ledger.forget(&session);
                                self.retire_inbox(&session);
                                self.refresh_sessions();
                                SessionMutationOutcome::Succeeded
                            }
                            SessionMutationKind::Fork => {
                                self.catalogs.capabilities.record(
                                    harness_api::Feature::Fork,
                                    if info.is_some() {
                                        Proof::Proven
                                    } else {
                                        Proof::Unproven
                                    },
                                );
                                self.refresh_sessions();
                                info.map_or_else(
                                    || SessionMutationOutcome::Failed {
                                        reason: "the fork response carried no session".into(),
                                    },
                                    |info| SessionMutationOutcome::Forked {
                                        session: SessionKey::new(self.config.server, info.id),
                                    },
                                )
                            }
                            SessionMutationKind::RevertHistory => {
                                self.reset_history(&session);
                                self.refresh_sessions();
                                SessionMutationOutcome::Succeeded
                            }
                            SessionMutationKind::Import => {
                                self.catalogs.capabilities.record(
                                    harness_api::Feature::SessionImport,
                                    if info.is_some() {
                                        Proof::Proven
                                    } else {
                                        Proof::Unproven
                                    },
                                );
                                self.refresh_sessions();
                                info.map_or_else(
                                    || SessionMutationOutcome::Failed {
                                        reason: "the import response carried no session".into(),
                                    },
                                    |info| SessionMutationOutcome::Imported {
                                        session: SessionKey::new(self.config.server, info.id),
                                    },
                                )
                            }
                            SessionMutationKind::Rename
                            | SessionMutationKind::Archive
                            | SessionMutationKind::Move => {
                                self.refresh_sessions();
                                SessionMutationOutcome::Succeeded
                            }
                        }
                    }
                    Err(error) => {
                        self.connection.last_error = Some(error.message.clone());
                        if error.kind.admission_unknown() {
                            // The mutation may have been applied. Reconcile the
                            // catalog rather than reporting a false rejection.
                            if kind == SessionMutationKind::RevertHistory {
                                self.reset_history(&session);
                            }
                            self.refresh_sessions();
                            SessionMutationOutcome::Unknown {
                                reason: error.message,
                            }
                        } else {
                            SessionMutationOutcome::Failed {
                                reason: error.message,
                            }
                        }
                    }
                };
                self.publish();
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(outcome));
            }
            _ => unreachable!("complete_session_mutation received another completion"),
        }
    }

    /// Applies a child interrupt, child list or export result.
    pub(super) fn complete_child_request(&mut self, completion: Completion) {
        match completion {
            Completion::InterruptChild { completion, result } => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(match result {
                    Ok(interrupted) if interrupted => Ok(()),
                    Ok(_) => Err("the child had no active execution".into()),
                    Err(error) => Err(error.message),
                }));
            }
            Completion::Children {
                target,
                parent,
                epoch,
                started_generation,
                completion,
                result,
            } => {
                if epoch != self.connection.epoch
                    || target.as_ref().is_some_and(|target| {
                        target.expected_binding() != self.binding_for(target.session())
                    })
                {
                    // The requester may have stopped waiting; a lost reply is not an error.
                    drop(completion.send(ChildrenOutcome::Unavailable {
                        reason: "the parent session target changed while loading children".into(),
                    }));
                    return;
                }
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(match result {
                    Ok(listing) => match self.admit_listed_children(&parent, listing, started_generation) {
                        Some(children) => ChildrenOutcome::Loaded { children },
                        None => ChildrenOutcome::Unavailable {
                            reason: "the session catalog changed while loading children; refresh the list".into(),
                        },
                    },
                    Err(error) => ChildrenOutcome::Unavailable {
                        reason: error.message,
                    },
                }));
            }
            Completion::Export { completion, result } => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(result));
            }
            Completion::ParentLookup {
                epoch,
                completion,
                result,
            } => {
                use crate::commands::ParentLookup;
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(if epoch != self.connection.epoch {
                    ParentLookup::Replaced
                } else {
                    match result {
                        Ok(info) => ParentLookup::Found {
                            epoch,
                            parent: info.parent,
                        },
                        Err(error) if error.status == Some(404) => ParentLookup::Missing { epoch },
                        Err(error) => ParentLookup::Failed {
                            reason: error.message,
                        },
                    }
                }));
            }
            _ => unreachable!("complete_child_request received another completion"),
        }
    }

    /// Admits a child listing of `parent` and returns the children it names.
    ///
    /// A complete listing that omits a known child of `parent` removes that
    /// child, but only when the catalog did not change while the listing was
    /// in flight. A truncated listing proves nothing about absence.
    fn admit_listed_children(
        &mut self,
        parent: &SessionKey,
        listing: super::ChildListing,
        started_generation: u64,
    ) -> Option<Vec<SessionSummary>> {
        let super::ChildListing {
            sessions: mut children,
            complete,
        } = listing;
        let known: std::collections::HashMap<_, _> = self
            .sessions
            .all
            .iter()
            .map(|summary| (&summary.key, summary))
            .collect();
        // An omitted child has no current fields to reconcile with. When the
        // catalog changed in flight, its absence may mean it was deleted.
        if self.sessions.generation != started_generation
            && children.iter().any(|child| !known.contains_key(&child.key))
        {
            return None;
        }
        let mut additions = Vec::new();
        for child in &mut children {
            if let Some(summary) = known.get(&child.key) {
                *child = (*summary).clone();
            } else {
                child.binding = self.binding_for(&child.key);
                additions.push(child.clone());
            }
        }
        // Keep the known catalog bounded even when repeatedly listing
        // children that are outside the top-level page window.
        let max_sessions = super::MAX_SESSION_PAGES * super::SESSION_PAGE_LIMIT as usize * 2;
        if !additions.is_empty()
            && additions.len() > max_sessions.saturating_sub(self.sessions.all.len())
        {
            return None;
        }
        let listed: std::collections::HashSet<&SessionKey> =
            children.iter().map(|child| &child.key).collect();
        let mut removed = false;
        if complete && self.sessions.generation == started_generation {
            let before = self.sessions.all.len();
            self.sessions.all.retain(|summary| {
                summary.parent.as_ref() != Some(parent.session()) || listed.contains(&summary.key)
            });
            removed = self.sessions.all.len() != before;
        }
        if !additions.is_empty() || removed {
            self.sessions.all.extend(additions);
            self.publish();
        }
        Some(children)
    }
}

#[cfg(test)]
mod tests {
    use super::list_predates_idle;
    use super::summary_from_info;
    use crate::snapshot::SessionActivity;
    use crate::snapshot::SessionSummary;
    use harness_api::ModelRef;
    use harness_api::SessionRecord;
    use harness_api::Usage;
    use identity::ProjectId;
    use identity::ServerId;
    use identity::SessionId;

    fn list_entry(busy_ms: Option<f64>, idle_ms: Option<f64>) -> SessionSummary {
        summary_from_info(
            ServerId::new(),
            SessionRecord {
                id: SessionId::try_new("ses_list").expect("session id"),
                parent: None,
                project: ProjectId::try_new("prj_list").expect("project id"),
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
                busy_ms,
                idle_ms,
                updated_ms: 1.0,
                viewed: false,
                archived: false,
                status_detail: None,
            },
        )
    }

    /// The summary the actor holds after an idle event stamped at `observed_ms`.
    fn observed_idle(observed_ms: i64) -> SessionSummary {
        let mut summary = list_entry(None, Some(1.0));
        summary.activity = SessionActivity::Idle;
        summary.busy = false;
        summary.status_observed_ms = observed_ms;
        summary
    }

    #[test]
    fn a_busy_list_entry_older_than_the_observed_idle_is_stale() {
        let idle = observed_idle(200);
        let stale = list_entry(Some(100.0), None);
        assert!(
            list_predates_idle(&idle, &stale),
            "a busy instant before the idle event must not resurrect Busy"
        );
    }

    #[test]
    fn a_busy_instant_at_the_idle_stamp_is_still_stale() {
        let idle = observed_idle(200);
        let same_instant = list_entry(Some(200.0), None);
        assert!(list_predates_idle(&idle, &same_instant));
    }

    #[test]
    fn a_later_busy_turn_replaces_the_observed_idle() {
        let idle = observed_idle(200);
        let newer = list_entry(Some(300.0), None);
        assert!(
            !list_predates_idle(&idle, &newer),
            "a turn that started after the idle is a real new turn"
        );
    }

    #[test]
    fn an_entry_without_timestamps_is_unknown_not_busy() {
        // summary_from_info maps (None, None) to Unknown, so a list entry
        // with no busy instant never reaches list_predates_idle as Busy.
        let idle = observed_idle(200);
        let unstamped = list_entry(None, None);
        assert_eq!(unstamped.activity, SessionActivity::Unknown);
        assert!(
            !list_predates_idle(&idle, &unstamped),
            "an Unknown unstamped entry cannot resurrect Busy"
        );
    }

    #[test]
    fn list_derived_idle_never_blocks_a_later_busy_list() {
        let from_list = list_entry(None, Some(1.0));
        let busy = list_entry(Some(100.0), None);
        assert!(
            !list_predates_idle(&from_list, &busy),
            "an unstamped list state carries no observation to protect"
        );
    }

    #[test]
    fn only_an_observed_idle_against_incoming_busy_is_protected() {
        let idle_incoming = list_entry(None, Some(500.0));
        assert!(!list_predates_idle(&observed_idle(200), &idle_incoming));

        let mut busy_observed = observed_idle(200);
        busy_observed.activity = SessionActivity::Busy;
        busy_observed.busy = true;
        let stale_busy = list_entry(Some(100.0), None);
        assert!(!list_predates_idle(&busy_observed, &stale_busy));
    }

    #[test]
    fn pending_switches_survive_into_the_summary() {
        let record = SessionRecord {
            id: SessionId::try_new("ses_pending").expect("session id"),
            parent: None,
            project: ProjectId::try_new("prj_pending").expect("project id"),
            agent: Some("build".to_owned()),
            model: Some(ModelRef {
                provider_id: "fake".to_owned(),
                id: "test-model".to_owned(),
                variant: None,
            }),
            permission_policy: None,
            pending_agent: Some("plan".to_owned()),
            pending_model: Some(ModelRef {
                provider_id: "fake".to_owned(),
                id: "test-model".to_owned(),
                variant: Some("cheap".to_owned()),
            }),
            cost: None,
            tokens: Usage::default(),
            outcome: None,
            title: None,
            directory: "/srv/repo".to_owned(),
            revert: None,
            busy_ms: None,
            idle_ms: Some(1.0),
            updated_ms: 1.0,
            viewed: false,
            archived: false,
            status_detail: None,
        };
        let summary = summary_from_info(ServerId::new(), record);
        assert_eq!(summary.agent.as_deref(), Some("build"));
        assert_eq!(summary.pending_agent.as_deref(), Some("plan"));
        let pending = summary.pending_model.expect("pending model in summary");
        assert_eq!(pending.provider_id, "fake");
        assert_eq!(pending.variant.as_deref(), Some("cheap"));
    }

    #[test]
    fn a_dead_refresh_task_clears_the_pending_flag_by_identity() {
        use std::collections::HashMap;
        use std::sync::Arc;

        use super::super::requests::RequestId;
        use super::super::SessionCatalog;
        use identity::BindingRevision;

        let mut catalog = SessionCatalog {
            all: Vec::new(),
            shared: Arc::from(Vec::new()),
            active_key: None,
            binding: BindingRevision::INITIAL,
            bindings: HashMap::new(),
            generation: 0,
            observations: HashMap::new(),
            usage_observed_ms: HashMap::new(),
            refresh_pending: true,
            refresh_request: Some(RequestId(7)),
            refresh_again: true,
            refresh_filter: harness_api::SessionFilter::default(),
        };
        assert!(
            !catalog.reap_refresh(RequestId(8)),
            "a sibling id owns nothing"
        );
        assert!(catalog.refresh_pending, "a sibling id must not clear it");
        assert!(catalog.reap_refresh(RequestId(7)), "the owning id reaps it");
        assert!(!catalog.refresh_pending);
        assert_eq!(catalog.refresh_request, None);
    }
}

/// Whether a session list is complete.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ListCompleteness {
    Complete,
    Partial,
}
