//! Session mutations and deferred action authority.

use crate::file_reference::DraftReferences;
use crate::file_reference::RefusedReference;
use crate::view_eligibility;
use crate::PreparedHistoryRevert;
use crate::PreparedJobCancel;
use crate::PreparedMarkView;
use crate::PreparedRevert;
use crate::PreparedRewind;
use crate::PreparedShell;
use crate::RewindReview;
use crate::ViewBlocked;
use crate::ViewCandidate;
use harness_api::Feature;
use harness_api::ModelRef;
use harness_api::PromptDraft;
use harness_api::RewindModel;
use harness_api::RewindOptions;
use identity::MessageId;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionKey;
use runtime::Capability;
use runtime::RevertAction;
use runtime::ServerHandle;

use super::ClientCoordinator;
use crate::action_origin::DraftActionOrigin;
use crate::history_choice::RewindRoute;
use crate::portable_actions::PreparedCompaction;
use crate::portable_actions::PreparedNamedCommand;
use crate::portable_actions::PreparedQueueMutation;
use crate::portable_actions::QueueMutation;
use crate::server_set::ActionBlocked;
use crate::session_actions::PreparedCreateSession;
use crate::session_actions::PreparedSessionMutation;
use crate::session_actions::SessionActionTarget;
use crate::session_actions::SessionMutation;
use identity::LocationKey;

impl<D> ClientCoordinator<D> {
    /// Prepares a named command against the intended session's server.
    ///
    /// The captured origin identifies the draft that a successful result may
    /// clear. The prompt-only `resume` field is not sent by named commands.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown. [`ActionBlocked::StaleRequest`] if the request no longer matches the session's current state.
    pub fn prepare_named_command(
        &mut self,
        session: &SessionKey,
        name: String,
        draft: PromptDraft,
    ) -> Result<PreparedNamedCommand, ActionBlocked> {
        let captured = self.capture_session_action(session)?;
        self.prepare_captured_named_command(captured, name, draft)
    }

    /// Prepares a named command against a previously displayed session binding.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown. [`ActionBlocked::StaleRequest`] if the request no longer matches the session's current state.
    pub fn prepare_captured_named_command(
        &mut self,
        captured: SessionActionTarget,
        name: String,
        draft: PromptDraft,
    ) -> Result<PreparedNamedCommand, ActionBlocked> {
        let session = captured.session().clone();
        let (target, handle) = self.validate_session_action(captured)?;
        let draft_generation = self.drafts.generation(&session);
        let origin = DraftActionOrigin {
            session,
            epoch: target.expected_connection(),
            draft_generation,
        };
        let operation = self.actions.issue();
        Ok(PreparedNamedCommand::new(
            operation, target, origin, name, draft, handle,
        ))
    }

    /// Prepares a compaction of the intended session.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown. [`ActionBlocked::StaleRequest`] if the request no longer matches the session's current state.
    pub fn prepare_compaction(
        &mut self,
        session: &SessionKey,
    ) -> Result<PreparedCompaction, ActionBlocked> {
        let captured = self.capture_session_action(session)?;
        let (target, handle) = self.validate_session_action(captured)?;
        let operation = self.actions.issue();
        Ok(PreparedCompaction::new(
            operation,
            session.clone(),
            target,
            handle,
        ))
    }

    /// Captures one shell command for the session's own server.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown. [`ActionBlocked::StaleRequest`] if the request no longer matches the session's current state.
    pub fn prepare_shell(
        &mut self,
        session: &SessionKey,
        command: String,
    ) -> Result<PreparedShell, ActionBlocked> {
        let captured = self.capture_session_action(session)?;
        let (target, handle) = self.validate_session_action(captured)?;
        let operation = self.actions.issue();
        Ok(PreparedShell::new(
            operation,
            session.clone(),
            target,
            command,
            handle,
        ))
    }

    /// Builds the server references for every `@` in a draft, under the
    /// mention dialect the session's harness reported.
    ///
    /// A plain-text harness extracts nothing: no URI and no UTF-16 span
    /// is built, and the caller sends the typed text unchanged. An
    /// unattached server falls back to the fail-closed default policy,
    /// which is likewise plain text. Callers holding an explicit policy
    /// keep using `draft_references_with_policy` directly.
    ///
    /// # Errors
    ///
    /// Returns the boxed [`RefusedReference`] for the first reference in `text` that cannot be sent, such as a span that does not map to UTF-16 offsets.
    pub fn draft_references(
        &self,
        session: &SessionKey,
        text: &str,
        directory: &str,
        agents: &std::collections::HashSet<String>,
    ) -> Result<DraftReferences, Box<RefusedReference>> {
        let policy = self.prompt_policy(session).unwrap_or_default();
        crate::file_reference::draft_references_with_policy(text, directory, agents, policy)
    }

    /// Prepares the rewind of the boundary the reader confirmed, under
    /// the model the session's harness reported.
    ///
    /// Staged-files and fork-checkpoint both go through
    /// [`Self::prepare_revert_stage`]: staging is the backend resolving
    /// what commit will do (for fork-checkpoint, the boundary's
    /// checkpoint), and only the later commit rewrites anything. A
    /// plain session fork is not prepared here, because it copies
    /// history without restoring files. A history-revert harness
    /// prepares the history drop instead. `None` when the harness
    /// reports no rewind model, when the server is not attached, or
    /// when `boundary` is no longer the review's selection. The
    /// backend-staged path additionally requires the shown preview, as
    /// before; the history drop has no staged state to preview against.
    pub fn prepare_rewind(
        &mut self,
        review: &RewindReview,
        boundary: MessageId,
    ) -> Option<Result<PreparedRewind, ActionBlocked>> {
        self.prepare_rewind_with_options(review, boundary, RewindOptions::default())
    }

    /// Prepares that rewind under explicit RewindOptions: a
    /// conversation-only stage forks without restoring files, so the
    /// choice is recorded at stage time instead of being rebuilt at
    /// commit (or worked around with a plain fork).
    pub fn prepare_rewind_with_options(
        &mut self,
        review: &RewindReview,
        boundary: MessageId,
        options: RewindOptions,
    ) -> Option<Result<PreparedRewind, ActionBlocked>> {
        let session = review.session().clone();
        let model = self.rewind_model(&session)?;
        let selected = review
            .selected()
            .is_some_and(|selected| selected.message == boundary);
        if !selected {
            return None;
        }
        match RewindRoute::from_model(model) {
            RewindRoute::None => None,
            RewindRoute::Staged | RewindRoute::ForkCheckpoint => self
                .prepare_revert_stage_with_options(review, boundary, model, options)
                .map(|checked| checked.map(PreparedRewind::Staged)),
            RewindRoute::HistoryRevert => {
                Some(self.prepare_history_revert(review.session(), boundary, model))
            }
        }
    }

    /// Prepares a history revert of the boundary the reader confirmed.
    ///
    /// Only the reported history-revert model prepares one, and only
    /// while the harness offers `Feature::HistoryRevert`; anything else
    /// is refused here rather than sent to a harness that cannot do it.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown. [`ActionBlocked::StaleRequest`] if the request no longer matches the session's current state. [`ActionBlocked::UnsupportedFeature`] if the harness does not support history revert.
    pub fn prepare_history_revert(
        &mut self,
        session: &SessionKey,
        boundary: MessageId,
        model: RewindModel,
    ) -> Result<PreparedRewind, ActionBlocked> {
        if !matches!(model, RewindModel::HistoryRevert) {
            return Err(ActionBlocked::UnsupportedFeature {
                session: session.clone(),
                feature: Feature::HistoryRevert,
            });
        }
        let captured = self.capture_session_action(session)?;
        let (target, handle) = self.validate_session_action(captured)?;
        require_feature(&handle, session, Feature::HistoryRevert)?;
        let operation = self.actions.issue();
        Ok(PreparedRewind::HistoryRevert(PreparedHistoryRevert::new(
            operation,
            session.clone(),
            target,
            boundary,
            handle,
        )))
    }

    /// Prepares a stage of the boundary the reader confirmed.
    ///
    /// The confirmation is harness dialect and is captured by the caller
    /// (OpenCode's is `backend_opencode::StagedConfirmation`), but
    /// preparation re-checks it here rather than trusting the caller:
    /// `None` when the harness' reported rewind `model` does not go
    /// through the backend stage/commit mechanism, when the selected
    /// boundary's preview has not been shown, or when `boundary` is no
    /// longer the review's selection. Only a confirmation that still
    /// describes what was shown may stage, and only on a backend-staged
    /// harness (staged-files or fork-checkpoint), even one that also
    /// reports `Feature::Rewind`.
    pub fn prepare_revert_stage(
        &mut self,
        review: &RewindReview,
        boundary: MessageId,
        model: RewindModel,
    ) -> Option<Result<PreparedRevert, ActionBlocked>> {
        self.prepare_revert_stage_with_options(review, boundary, model, RewindOptions::default())
    }

    /// Prepares a stage under explicit RewindOptions, recorded
    /// with the stage so a later plain commit keeps the files mode.
    pub fn prepare_revert_stage_with_options(
        &mut self,
        review: &RewindReview,
        boundary: MessageId,
        model: RewindModel,
        options: RewindOptions,
    ) -> Option<Result<PreparedRevert, ActionBlocked>> {
        let still_holds = RewindRoute::from_model(model).uses_backend_stage()
            && review.preview_shown()
            && review
                .selected()
                .is_some_and(|selected| selected.message == boundary);
        still_holds.then(|| {
            self.prepare_revert(
                review.session(),
                RevertAction::Stage { boundary, options },
                model,
            )
        })
    }

    /// Prepares a commit of the staged boundary the reader was shown, or a
    /// clear. Stages go through [`Self::prepare_revert_stage`]. Both
    /// refuse on a harness whose reported rewind `model` does not go
    /// through the backend stage/commit mechanism: there is no staged
    /// state to commit or clear there.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown.
    pub fn prepare_revert_commit(
        &mut self,
        session: &SessionKey,
        boundary: MessageId,
        model: RewindModel,
    ) -> Result<PreparedRevert, ActionBlocked> {
        self.prepare_revert(
            session,
            RevertAction::Commit {
                boundary,
                options: None,
            },
            model,
        )
    }

    /// Prepares a commit under explicit RewindOptions: force
    /// retries a commit that stopped on conflicting files, and a
    /// conversation-only choice forks without restoring. The outcome
    /// of a conflicting commit names the blocking files typed, so
    /// this retry never parses them out of a reason string.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown.
    pub fn prepare_revert_commit_with_options(
        &mut self,
        session: &SessionKey,
        boundary: MessageId,
        model: RewindModel,
        options: RewindOptions,
    ) -> Result<PreparedRevert, ActionBlocked> {
        self.prepare_revert(
            session,
            RevertAction::Commit {
                boundary,
                options: Some(options),
            },
            model,
        )
    }

    /// Prepares cancellation of the staged revert.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown.
    pub fn prepare_revert_clear(
        &mut self,
        session: &SessionKey,
        model: RewindModel,
    ) -> Result<PreparedRevert, ActionBlocked> {
        self.prepare_revert(session, RevertAction::Clear, model)
    }

    /// Prepares a commit of the backend-staged boundary under the model
    /// the session's harness reported (for fork-checkpoint, the commit
    /// that forks and restores). An unattached server has no reported
    /// model and refuses rather than assuming a backend stage.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown.
    pub fn prepare_revert_commit_reported(
        &mut self,
        session: &SessionKey,
        boundary: MessageId,
    ) -> Result<PreparedRevert, ActionBlocked> {
        let model = self
            .rewind_model(session)
            .ok_or_else(|| ActionBlocked::ServerNotAttached(session.server()))?;
        self.prepare_revert_commit(session, boundary, model)
    }

    /// Prepares that commit under explicit RewindOptions and the
    /// model the session's harness reported.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown.
    pub fn prepare_revert_commit_reported_with_options(
        &mut self,
        session: &SessionKey,
        boundary: MessageId,
        options: RewindOptions,
    ) -> Result<PreparedRevert, ActionBlocked> {
        let model = self
            .rewind_model(session)
            .ok_or_else(|| ActionBlocked::ServerNotAttached(session.server()))?;
        self.prepare_revert_commit_with_options(session, boundary, model, options)
    }

    /// Prepares cancellation of the backend-staged revert under the
    /// reported model. An unattached server refuses rather than
    /// assuming a backend stage.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown.
    pub fn prepare_revert_clear_reported(
        &mut self,
        session: &SessionKey,
    ) -> Result<PreparedRevert, ActionBlocked> {
        let model = self
            .rewind_model(session)
            .ok_or_else(|| ActionBlocked::ServerNotAttached(session.server()))?;
        self.prepare_revert_clear(session, model)
    }

    fn prepare_revert(
        &mut self,
        session: &SessionKey,
        action: RevertAction,
        model: RewindModel,
    ) -> Result<PreparedRevert, ActionBlocked> {
        let captured = self.capture_session_action(session)?;
        let (target, handle) = self.validate_session_action(captured)?;
        require_feature(&handle, session, Feature::Rewind)?;
        let operation = self.actions.issue();
        PreparedRevert::new_gated(operation, session.clone(), target, action, handle, model)
            .ok_or_else(|| ActionBlocked::UnsupportedFeature {
                session: session.clone(),
                feature: Feature::Rewind,
            })
    }

    /// Prepares a read receipt for one idle transition the reader saw.
    ///
    /// An already-viewed or never-idle candidate is refused locally. The
    /// receipt is scoped to the captured connection and is never replayed.
    ///
    /// # Errors
    ///
    /// [`ViewBlocked::AlreadyViewed`] if the candidate was already viewed, [`ViewBlocked::NoIdleTransition`] if the server reported no finite idle transition, or [`ViewBlocked::Action`] wrapping the [`ActionBlocked`] from the session target.
    pub fn prepare_mark_view(
        &mut self,
        candidate: ViewCandidate,
    ) -> Result<PreparedMarkView, ViewBlocked> {
        let idle = view_eligibility(&candidate)?;
        let session = candidate.session;
        let captured = self
            .capture_session_action(&session)
            .map_err(ViewBlocked::Action)?;
        let (target, handle) = self
            .validate_session_action(captured)
            .map_err(ViewBlocked::Action)?;
        let operation = self.actions.issue();
        Ok(PreparedMarkView::new(
            operation, session, target, idle, handle,
        ))
    }

    /// Prepares an explicit cancel of one known background job.
    ///
    /// The job identity must come from the server's job inventory; the runtime
    /// revalidates the captured target before sending. A stale target cannot be
    /// silently retargeted to another session.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown. [`ActionBlocked::StaleRequest`] if the request no longer matches the session's current state.
    pub fn prepare_job_cancel(
        &mut self,
        session: &SessionKey,
        job_id: String,
    ) -> Result<PreparedJobCancel, ActionBlocked> {
        let captured = self.capture_session_action(session)?;
        let (target, handle) = self.validate_session_action(captured)?;
        let operation = self.actions.issue();
        Ok(PreparedJobCancel::new(
            operation,
            session.clone(),
            target,
            job_id,
            handle,
        ))
    }

    /// Prepares a mutation for an item in the intended session's durable inbox.
    ///
    /// The server remains authoritative about whether the item exists and can
    /// be changed. A stale target cannot be silently retargeted to a new route.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown.
    pub fn prepare_queue_mutation(
        &mut self,
        session: &SessionKey,
        mutation: QueueMutation,
    ) -> Result<PreparedQueueMutation, ActionBlocked> {
        let captured = self.capture_session_action(session)?;
        self.prepare_captured_queue_mutation(captured, mutation)
    }

    /// Prepares an inbox change against a previously displayed session binding.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown. [`ActionBlocked::StaleRequest`] if the request no longer matches the session's current state. [`ActionBlocked::UnsupportedFeature`] if the harness does not support the inbox.
    pub fn prepare_captured_queue_mutation(
        &mut self,
        captured: SessionActionTarget,
        mutation: QueueMutation,
    ) -> Result<PreparedQueueMutation, ActionBlocked> {
        let session = captured.session().clone();
        let (target, handle) = self.validate_session_action(captured)?;
        require_feature(&handle, &session, Feature::Inbox)?;
        let operation = self.actions.issue();
        Ok(PreparedQueueMutation::new(
            operation, session, target, mutation, handle,
        ))
    }

    /// Prepares creation on the named server and captures the selected route.
    ///
    /// The server remains responsible for classifying creation while offline or
    /// reconnecting. A successful creation only changes the visible route when
    /// its captured navigation intent is still eligible.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if `server` is not attached.
    pub fn prepare_create_session(
        &mut self,
        server: ServerId,
        directory: LocationKey,
        model: Option<ModelRef>,
        title: Option<String>,
    ) -> Result<PreparedCreateSession, ActionBlocked> {
        let handle = self
            .servers
            .handle(server)
            .cloned()
            .ok_or(ActionBlocked::ServerNotAttached(server))?;
        let epoch = handle.snapshot().epoch;
        let route = self.navigation.session().cloned();
        let intent = self.navigation.begin_action(server, route, epoch);
        let operation = self.actions.issue();
        Ok(PreparedCreateSession::new(
            operation, intent, directory, model, title, handle,
        ))
    }

    /// Captures a session binding for an action requiring later confirmation.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown.
    pub fn capture_session_action(
        &self,
        session: &SessionKey,
    ) -> Result<SessionActionTarget, ActionBlocked> {
        let target = self.servers.ready_action_target(session)?;
        let handle = self
            .servers
            .handle(session.server())
            .cloned()
            .ok_or(ActionBlocked::ServerNotAttached(session.server()))?;
        Ok(SessionActionTarget { target, handle })
    }

    /// Prepares a lifecycle change for the named session.
    ///
    /// Forking also captures the current route so the completion cannot steer a
    /// window after navigation or a connection replacement.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown.
    pub fn prepare_session_mutation(
        &mut self,
        session: &SessionKey,
        mutation: SessionMutation,
    ) -> Result<PreparedSessionMutation, ActionBlocked> {
        let captured = self.capture_session_action(session)?;
        self.prepare_captured_session_mutation(captured, mutation)
    }

    /// Prepares a deferred mutation only while its captured authority remains current.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown. [`ActionBlocked::StaleRequest`] if the request no longer matches the session's current state.
    pub fn prepare_captured_session_mutation(
        &mut self,
        captured: SessionActionTarget,
        mutation: SessionMutation,
    ) -> Result<PreparedSessionMutation, ActionBlocked> {
        let session = captured.session().clone();
        let (target, handle) = self.validate_session_action(captured)?;
        let intent = if matches!(&mutation, SessionMutation::Fork { .. }) {
            let route = self.navigation.session().cloned();
            Some(self.navigation.begin_action(
                session.server(),
                route,
                target.expected_connection(),
            ))
        } else {
            None
        };
        let operation = self.actions.issue();
        Ok(PreparedSessionMutation::new(
            operation, session, target, mutation, intent, handle,
        ))
    }

    fn validate_session_action(
        &self,
        captured: SessionActionTarget,
    ) -> Result<(OperationTarget, runtime::ServerHandle), ActionBlocked> {
        let session = captured.session().clone();
        let attached = self
            .servers
            .handle(session.server())
            .ok_or(ActionBlocked::ServerNotAttached(session.server()))?;
        let current_target = self.servers.ready_action_target(&session)?;
        if !attached.same_supervisor(&captured.handle) || current_target != captured.target {
            return Err(ActionBlocked::StaleRequest {
                session,
                reason: "the session changed while the action was awaiting confirmation".into(),
            });
        }
        Ok((captured.target, captured.handle))
    }
}

/// Refuses preparation when the session's harness explicitly does not
/// offer `feature`. Unknown capability state still prepares: the runtime
/// revalidates against the live connection before sending, so only a
/// declared absence is hidden here.
fn require_feature(
    handle: &ServerHandle,
    session: &SessionKey,
    feature: Feature,
) -> Result<(), ActionBlocked> {
    if handle.snapshot().capabilities.state(feature) == Capability::Unsupported {
        return Err(ActionBlocked::UnsupportedFeature {
            session: session.clone(),
            feature,
        });
    }
    Ok(())
}
