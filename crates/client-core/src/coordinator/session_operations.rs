//! Session mutations and deferred action authority.

use crate::view_eligibility;
use crate::PreparedJobCancel;
use crate::PreparedMarkView;
use crate::PreparedRevert;
use crate::PreparedShell;
use crate::ViewBlocked;
use crate::ViewCandidate;
use harness_api::Feature;
use harness_api::ModelRef;
use harness_api::PromptDraft;
use identity::MessageId;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionKey;
use runtime::Capability;
use runtime::RevertAction;
use runtime::ServerHandle;

use super::ClientCoordinator;
use crate::action_origin::DraftActionOrigin;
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

    /// Prepares a stage of the boundary the reader confirmed.
    ///
    /// The confirmation itself is harness dialect and is captured by the
    /// caller: a staged-files harness only hands over the session and
    /// boundary from a confirmation that still describes its shown
    /// preview (OpenCode's is `backend_opencode::StagedConfirmation`).
    /// Preparation still refuses outright when the connected harness
    /// does not offer staged rewind.
    pub fn prepare_revert_stage(
        &mut self,
        session: &SessionKey,
        boundary: MessageId,
    ) -> Result<PreparedRevert, ActionBlocked> {
        self.prepare_revert(session, RevertAction::Stage { boundary })
    }

    /// Prepares a commit of the staged boundary the reader was shown, or a
    /// clear. Stages go through [`Self::prepare_revert_stage`].
    pub fn prepare_revert_commit(
        &mut self,
        session: &SessionKey,
        boundary: MessageId,
    ) -> Result<PreparedRevert, ActionBlocked> {
        self.prepare_revert(session, RevertAction::Commit { boundary })
    }

    /// Prepares cancellation of the staged revert.
    pub fn prepare_revert_clear(
        &mut self,
        session: &SessionKey,
    ) -> Result<PreparedRevert, ActionBlocked> {
        self.prepare_revert(session, RevertAction::Clear)
    }

    fn prepare_revert(
        &mut self,
        session: &SessionKey,
        action: RevertAction,
    ) -> Result<PreparedRevert, ActionBlocked> {
        let captured = self.capture_session_action(session)?;
        let (target, handle) = self.validate_session_action(captured)?;
        require_feature(&handle, session, Feature::Rewind)?;
        let operation = self.actions.issue();
        Ok(PreparedRevert::new(
            operation,
            session.clone(),
            target,
            action,
            handle,
        ))
    }

    /// Prepares a read receipt for one idle transition the reader saw.
    ///
    /// An already-viewed or never-idle candidate is refused locally. The
    /// receipt is scoped to the captured connection and is never replayed.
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
    pub fn prepare_queue_mutation(
        &mut self,
        session: &SessionKey,
        mutation: QueueMutation,
    ) -> Result<PreparedQueueMutation, ActionBlocked> {
        let captured = self.capture_session_action(session)?;
        self.prepare_captured_queue_mutation(captured, mutation)
    }

    /// Prepares an inbox change against a previously displayed session binding.
    pub fn prepare_captured_queue_mutation(
        &mut self,
        captured: SessionActionTarget,
        mutation: QueueMutation,
    ) -> Result<PreparedQueueMutation, ActionBlocked> {
        let session = captured.session().clone();
        let (target, handle) = self.validate_session_action(captured)?;
        require_feature(&handle, &session, Feature::Inbox)?;
        let inbox_supported =
            handle.snapshot().capabilities.state(Feature::Inbox) != Capability::Unsupported;
        let operation = self.actions.issue();
        PreparedQueueMutation::new_gated(
            operation,
            session.clone(),
            target,
            mutation,
            handle,
            inbox_supported,
        )
        .ok_or(ActionBlocked::UnsupportedFeature {
            session,
            feature: Feature::Inbox,
        })
    }

    /// Prepares creation on the named server and captures the selected route.
    ///
    /// The server remains responsible for classifying creation while offline or
    /// reconnecting. A successful creation only changes the visible route when
    /// its captured navigation intent is still eligible.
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
    pub fn prepare_session_mutation(
        &mut self,
        session: &SessionKey,
        mutation: SessionMutation,
    ) -> Result<PreparedSessionMutation, ActionBlocked> {
        let captured = self.capture_session_action(session)?;
        self.prepare_captured_session_mutation(captured, mutation)
    }

    /// Prepares a deferred mutation only while its captured authority remains current.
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
