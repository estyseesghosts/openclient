//! The shared client coordinator.
//!
//! This is a narrow facade over focused coordinators; it does not own a second
//! catalog or re-implement their rules:
//!
//! - [`ServerSet`] resolves authoritative servers and sessions through runtime
//!   handles.
//! - [`ActionCoordinator`] issues operation identities and dispatches prepared
//!   actions.
//! - [`DraftCoordinator`] owns session-qualified drafts and prompt admission.
//! - [`NavigationCoordinator`] owns the selected route and stale-navigation
//!   policy.
//! - [`OverviewCoordinator`] projects published snapshots into the portable
//!   overview.
//!
//! `runtime` still sends OpenCode commands. `client-core` decides which
//! operation the user requested, whether it is valid against the intended
//! session, which draft it belongs to, and what application state changes when
//! it settles. Renderers own focus, layout and widgets.

mod command_intent;
mod session_operations;

pub use command_intent::command_catalog;

use std::sync::Arc;

use harness_api::AgentMode;
use harness_api::FormAnswer;
use harness_api::ModelRef;
use harness_api::PermissionReply;
use harness_api::PromptDraft;
use identity::LocationTarget;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionKey;
use interactions::FormKey;
use interactions::LocationFormKey;
use interactions::PermissionKey;
use runtime::FormView;
use runtime::LocationFormView;
use runtime::PermissionView;
use runtime::ServerSnapshot;
use runtime::SubmissionOutcome;

use crate::action_coordinator::ActionCoordinator;
use crate::action_coordinator::PreparedAgentSwitch;
use crate::action_coordinator::PreparedFormCancel;
use crate::action_coordinator::PreparedFormReply;
use crate::action_coordinator::PreparedInterrupt;
use crate::action_coordinator::PreparedLocationFormCancel;
use crate::action_coordinator::PreparedLocationFormReply;
use crate::action_coordinator::PreparedModelSwitch;
use crate::action_coordinator::PreparedPermissionReply;
use crate::action_coordinator::PreparedPrompt;
use crate::action_coordinator::PreparedSideQuestion;
use crate::admission::FinishedSubmission;
use crate::admission::PendingSubmission;
use crate::ancestry::request_ownership;
use crate::ancestry::RequestOwnership;
use crate::composer_action::ComposerAction;
use crate::dispatch_guard::Admission;
use crate::draft_coordinator::DraftCoordinator;
use crate::navigation::NavigationIntent;
use crate::navigation::RouteGeneration;
use crate::navigation_coordinator::NavigationCoordinator;
use crate::operation::OperationOutcome;
use crate::overview_coordinator::OverviewCoordinator;
use crate::selection::SessionSelection;
use crate::server_set::ActionBlocked;
use crate::server_set::ServerSet;
use std::fmt;

/// A prompt retired without a server outcome. Its draft is never restored or
/// resent automatically.
#[derive(Debug)]
pub struct RetiredPrompt<D> {
    /// The queued submission, including the recoverable draft.
    pub pending: PendingSubmission<D>,
    /// Whether the server may hold the prompt.
    pub admission: Admission,
}

impl<D> RetiredPrompt<D> {
    fn from_parts((pending, admission): (PendingSubmission<D>, Admission)) -> Self {
        Self { pending, admission }
    }
}

/// What happened to one prompt operation.
#[non_exhaustive]
#[derive(Debug)]
pub enum PromptSettlement<D> {
    /// The outcome settled the stored submission.
    Finished(FinishedSubmission<D>),
    /// A duplicate or cancelled outcome found no matching submission.
    Ignored,
}

#[cfg(test)]
mod tests {
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;
    use runtime::RuntimeError;
    use runtime::SubmissionId;
    use runtime::SubmissionOutcome;

    use super::ClientCoordinator;
    use super::PromptSettlement;
    use crate::admission::DraftDisposition;
    use crate::operation::OperationId;
    use crate::operation::OperationKind;
    use crate::operation::OperationOutcome;

    #[test]
    fn stopped_submission_preserves_its_draft_and_other_servers_pending_work() {
        let first = SessionKey::new(
            ServerId::new(),
            SessionId::try_new("ses_first").expect("session id"),
        );
        let second = SessionKey::new(
            ServerId::new(),
            SessionId::try_new("ses_second").expect("session id"),
        );
        let mut client = ClientCoordinator::new();
        client.drafts_mut().begin_submission(
            OperationId::new(1),
            first.clone(),
            "first draft".to_owned(),
        );
        client.drafts_mut().begin_submission(
            OperationId::new(2),
            second.clone(),
            "second draft".to_owned(),
        );

        let stopped = OperationOutcome::new(
            OperationId::new(1),
            OperationKind::Prompt,
            Some(first.clone()),
            Err(RuntimeError::SupervisorStopped),
        );
        let PromptSettlement::Finished(finished) = client.settle_prompt(stopped, None, true) else {
            panic!("stopped submission must return its draft");
        };
        assert_eq!(finished.pending.session, first);
        assert_eq!(finished.pending.draft, "first draft");
        assert_eq!(finished.disposition, DraftDisposition::Keep);
        assert_eq!(client.drafts().pending_len(), 1);

        let other = OperationOutcome::new(
            OperationId::new(2),
            OperationKind::Prompt,
            Some(second.clone()),
            Ok(SubmissionOutcome::Unknown {
                submission: SubmissionId::new(2),
                reason: "connection lost".to_owned(),
            }),
        );
        let PromptSettlement::Finished(finished) = client.settle_prompt(other, None, true) else {
            panic!("the other submission must remain pending");
        };
        assert_eq!(finished.pending.session, second);
        assert_eq!(finished.pending.draft, "second draft");
        assert_eq!(finished.disposition, DraftDisposition::Keep);
        assert_eq!(client.drafts().pending_len(), 0);
    }

    #[test]
    fn shutdown_forgets_ancestry_proofs() {
        use identity::ConnectionEpoch;

        let server = ServerId::new();
        let displayed =
            SessionKey::new(server, SessionId::try_new("ses_shown").expect("session id"));
        let request = SessionKey::new(server, SessionId::try_new("ses_child").expect("session id"));
        let mut client = ClientCoordinator::<String>::new();
        client.verified_ancestry.insert(
            (displayed, request),
            super::AncestryProof {
                epoch: ConnectionEpoch::new(1),
                supervisor_token: 1,
            },
        );
        client.shutdown();
        assert!(
            client.verified_ancestry.is_empty(),
            "a proof from the dead connection must not authorize a reused coordinator"
        );
    }

    #[test]
    fn a_stale_ancestry_check_does_not_evict_a_newer_proof() {
        use identity::ConnectionEpoch;

        use super::AncestryCheck;
        use runtime::ancestry::AncestryVerdict;

        let server = ServerId::new();
        let displayed =
            SessionKey::new(server, SessionId::try_new("ses_shown").expect("session id"));
        let request = SessionKey::new(server, SessionId::try_new("ses_child").expect("session id"));
        let key = (displayed.clone(), request.clone());
        let mut client = ClientCoordinator::<String>::new();
        client.supervisor_tokens.insert(server, 7);
        client.verified_ancestry.insert(
            key.clone(),
            super::AncestryProof {
                epoch: ConnectionEpoch::new(2),
                supervisor_token: 7,
            },
        );

        // An older check (epoch 1) finishing after the newer proof lands.
        let stale = AncestryCheck {
            displayed: displayed.clone(),
            request: request.clone(),
            epoch: ConnectionEpoch::new(1),
            supervisor_token: 7,
            verdict: AncestryVerdict::Verified { depth: 0 },
        };
        client.record_ancestry(&stale);
        assert_eq!(
            client.verified_ancestry.get(&key).map(|proof| proof.epoch),
            Some(ConnectionEpoch::new(2)),
            "the stale check must not evict the newer proof"
        );

        // A check on the proof's own epoch still refutes and evicts it.
        let current = AncestryCheck {
            displayed,
            request,
            epoch: ConnectionEpoch::new(2),
            supervisor_token: 7,
            verdict: AncestryVerdict::Unrelated(runtime::ancestry::UnrelatedReason::ReachedRoot),
        };
        client.record_ancestry(&current);
        assert!(!client.verified_ancestry.contains_key(&key));
    }

    #[test]
    fn an_unresolved_check_does_not_evict_a_verified_proof() {
        use identity::ConnectionEpoch;

        use super::AncestryCheck;
        use runtime::ancestry::AncestryVerdict;

        let server = ServerId::new();
        let displayed =
            SessionKey::new(server, SessionId::try_new("ses_shown").expect("session id"));
        let request = SessionKey::new(server, SessionId::try_new("ses_child").expect("session id"));
        let key = (displayed.clone(), request.clone());
        let mut client = ClientCoordinator::<String>::new();
        client.supervisor_tokens.insert(server, 7);
        client.verified_ancestry.insert(
            key.clone(),
            super::AncestryProof {
                epoch: ConnectionEpoch::new(2),
                supervisor_token: 7,
            },
        );

        // A concurrent second check on the same epoch and token that
        // times out must not destroy the proof the first one verified.
        let unresolved = AncestryCheck {
            displayed,
            request,
            epoch: ConnectionEpoch::new(2),
            supervisor_token: 7,
            verdict: AncestryVerdict::Unresolved(runtime::ancestry::UnresolvedReason::Saturated),
        };
        client.record_ancestry(&unresolved);
        assert_eq!(
            client.verified_ancestry.get(&key).map(|proof| proof.epoch),
            Some(ConnectionEpoch::new(2)),
            "an unresolved check must keep a verified proof"
        );
    }

    #[test]
    fn a_check_from_a_replaced_supervisor_cannot_land_on_its_replacement() {
        use identity::ConnectionEpoch;

        use super::AncestryCheck;
        use runtime::ancestry::AncestryVerdict;

        let server = ServerId::new();
        let displayed =
            SessionKey::new(server, SessionId::try_new("ses_shown").expect("session id"));
        let request = SessionKey::new(server, SessionId::try_new("ses_child").expect("session id"));
        let key = (displayed.clone(), request.clone());
        let mut client = ClientCoordinator::<String>::new();
        // The replacement supervisor is attached with token 8 and, having
        // restarted, is also on epoch 1. No attached snapshot exists in
        // this unit test, so epoch equality alone would have admitted
        // the dead supervisor's check; the token must refuse it.
        client.supervisor_tokens.insert(server, 8);
        let dead = AncestryCheck {
            displayed,
            request,
            epoch: ConnectionEpoch::new(1),
            supervisor_token: 7,
            verdict: AncestryVerdict::Verified { depth: 0 },
        };
        client.record_ancestry(&dead);
        assert!(
            !client.verified_ancestry.contains_key(&key),
            "a proof from the dead supervisor must not authorize a reply on its replacement"
        );

        // Nor may the dead supervisor's refutation evict a proof the
        // replacement recorded in the meantime.
        client.verified_ancestry.insert(
            key.clone(),
            super::AncestryProof {
                epoch: ConnectionEpoch::new(1),
                supervisor_token: 8,
            },
        );
        let dead_refutation = AncestryCheck {
            epoch: ConnectionEpoch::new(1),
            supervisor_token: 7,
            verdict: AncestryVerdict::Unrelated(runtime::ancestry::UnrelatedReason::ReachedRoot),
            ..dead.clone()
        };
        client.record_ancestry(&dead_refutation);
        assert!(
            client.verified_ancestry.contains_key(&key),
            "the dead supervisor must not evict the replacement's proof"
        );
    }
}

/// The shared application engine for one window or headless client.
#[derive(Default)]
pub struct ClientCoordinator<D> {
    servers: ServerSet,
    /// One ancestry verifier per attached supervisor, created on first use.
    verifiers: std::collections::HashMap<identity::ServerId, runtime::ancestry::AncestryVerifier>,
    /// Server-proven `(displayed, request)` descendant pairs, the
    /// connection epoch they were proven on, and the supervisor-instance
    /// token of the attachment that produced them. Epochs restart at 1 on
    /// a replacement supervisor, so the token is what separates a proof
    /// from the dead supervisor from one proven on its replacement.
    verified_ancestry: std::collections::HashMap<(SessionKey, SessionKey), AncestryProof>,
    /// Supervisor-instance token per attached server, minted on attach and
    /// on replacement. Zero is never minted, so a check captured before
    /// any attach fails closed.
    supervisor_tokens: std::collections::HashMap<identity::ServerId, u64>,
    next_supervisor_token: u64,
    actions: ActionCoordinator,
    drafts: DraftCoordinator<D>,
    navigation: NavigationCoordinator,
    overview: OverviewCoordinator,
}

impl<D> fmt::Debug for ClientCoordinator<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientCoordinator").finish_non_exhaustive()
    }
}

impl<D> ClientCoordinator<D> {
    /// Creates an empty coordinator.
    #[must_use]
    pub fn new() -> Self {
        Self {
            servers: ServerSet::new(),
            verifiers: std::collections::HashMap::new(),
            verified_ancestry: std::collections::HashMap::new(),
            supervisor_tokens: std::collections::HashMap::new(),
            next_supervisor_token: 0,
            actions: ActionCoordinator::new(),
            drafts: DraftCoordinator::new(),
            navigation: NavigationCoordinator::new(),
            overview: OverviewCoordinator::new(),
        }
    }

    /// Attaches one runtime server handle.
    ///
    /// Registration itself remains `runtime`'s job. Attaching reads the same
    /// published snapshot the runtime owns; it never copies the catalog.
    pub fn attach(&mut self, handle: runtime::ServerHandle) -> Option<runtime::ServerHandle> {
        let server = handle.server();
        let replacing = self
            .servers
            .handle(server)
            .is_some_and(|previous| !previous.same_supervisor(&handle));
        let previous = self.servers.attach(handle);
        if replacing {
            self.forget_ancestry(server);
            let token = self.fresh_supervisor_token();
            self.supervisor_tokens.insert(server, token);
            self.overview.invalidate_server(server);
            if self.navigation.server() == Some(server) {
                self.navigation.clear();
                self.navigation.select_server(server);
            }
        } else if !self.supervisor_tokens.contains_key(&server) {
            let token = self.fresh_supervisor_token();
            self.supervisor_tokens.insert(server, token);
        }
        self.refresh_overview();
        previous
    }

    /// Detaches one server without stopping its supervisor.
    ///
    /// A selected route on that server is cleared and the overview is refreshed.
    /// Drafts and in-flight operations remain available for their owners.
    pub fn detach(&mut self, server: ServerId) -> Option<runtime::ServerHandle> {
        let handle = self.servers.detach(server)?;
        self.forget_ancestry(server);
        if self.navigation.server() == Some(server) {
            self.navigation.clear();
        }
        self.overview.forget_locality(server);
        self.refresh_overview();
        Some(handle)
    }

    /// Proves or refutes that `request` is `displayed` or a descendant, using
    /// server reads for links the bounded catalog lacks.
    ///
    /// A `Verified` answer is recorded for the connection it was proven on,
    /// so a following `prepare_*` for that request succeeds; any other answer
    /// leaves the request unanswerable. The returned verifier future borrows
    /// nothing from the coordinator, so slow lookups never block other
    /// requests: call [`Self::record_ancestry`] with its result.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] when the server is not attached.
    pub fn verify_request_ancestry(
        &mut self,
        displayed: &SessionKey,
        request: &SessionKey,
    ) -> Result<impl std::future::Future<Output = AncestryCheck> + Send + 'static, ActionBlocked>
    {
        let server = displayed.server();
        let handle = self
            .servers
            .handle(server)
            .cloned()
            .ok_or(ActionBlocked::ServerNotAttached(server))?;
        let verifier = self
            .verifiers
            .entry(server)
            .or_insert_with(|| {
                runtime::ancestry::AncestryVerifier::new(
                    handle.clone(),
                    runtime::ancestry::VerifierLimits::default(),
                )
            })
            .clone();
        // Capture the supervisor-instance token and the epoch now, at call
        // time. Capturing either inside the future would let a check
        // started before a supervisor replacement be stamped with the
        // replacement's restarting epoch after its first poll.
        let supervisor_token = self.supervisor_tokens.get(&server).copied().unwrap_or(0);
        let epoch = handle.snapshot().epoch;
        let displayed = displayed.clone();
        let request = request.clone();
        Ok(async move {
            let verdict = verifier.verify(&displayed, &request).await;
            AncestryCheck {
                displayed,
                request,
                epoch,
                supervisor_token,
                verdict,
            }
        })
    }

    /// Records the result of [`Self::verify_request_ancestry`].
    ///
    /// Only a `Verified` result proven on the server's current connection is
    /// kept; it is dropped again when the connection or attachment changes.
    pub fn record_ancestry(&mut self, check: &AncestryCheck) {
        let server = check.displayed.server();
        let current = self.servers.snapshot(server).map(|snapshot| snapshot.epoch);
        // The check must have been started on the supervisor instance
        // attached now. A replacement supervisor restarts its epochs, so
        // epoch equality alone would let a proof from the dead
        // connection authorize a reply on its replacement.
        let same_supervisor = check.supervisor_token != 0
            && self.supervisor_tokens.get(&server) == Some(&check.supervisor_token);
        let key = (check.displayed.clone(), check.request.clone());
        let proof = AncestryProof {
            epoch: check.epoch,
            supervisor_token: check.supervisor_token,
        };
        if check.verdict.is_owned() && same_supervisor && current == Some(check.epoch) {
            self.verified_ancestry.insert(key, proof);
        } else if matches!(
            check.verdict,
            runtime::ancestry::AncestryVerdict::Unrelated(_)
        ) && self.verified_ancestry.get(&key) == Some(&proof)
        {
            // Only a definitive refutation on the check's own epoch and
            // supervisor may evict its proof. An unresolved check proves
            // nothing either way, so it keeps a proof an earlier check
            // already verified; epoch, token and supervisor replacement
            // still invalidate that proof. Two checks finishing out of
            // order must not let the older one delete a newer proof.
            self.verified_ancestry.remove(&key);
        }
    }

    fn fresh_supervisor_token(&mut self) -> u64 {
        // Never mint zero (the unattached sentinel). Wrapping past the
        // ceiling would take astronomically many replacements and is
        // unreachable in practice; skipping zero keeps the sentinel safe.
        self.next_supervisor_token = self.next_supervisor_token.wrapping_add(1);
        if self.next_supervisor_token == 0 {
            self.next_supervisor_token = 1;
        }
        self.next_supervisor_token
    }

    fn forget_ancestry(&mut self, server: identity::ServerId) {
        self.supervisor_tokens.remove(&server);
        self.verifiers.remove(&server);
        self.verified_ancestry
            .retain(|(displayed, _), _| displayed.server() != server);
    }

    /// Retires the prompts whose dispatch future was dropped.
    ///
    /// The coordinator is the only owner of outstanding submissions, so a
    /// dropped future stays queued until this or [`Self::shutdown`] runs.
    pub fn retire_dropped(&mut self) -> Vec<RetiredPrompt<D>> {
        let dropped = self.drafts.take_dropped();
        dropped.into_iter().map(RetiredPrompt::from_parts).collect()
    }

    /// Drops every attached handle and all client-owned selection/draft state,
    /// returning every prompt still outstanding so none disappears
    /// unclassified. Nothing is awaited.
    ///
    /// This never sends a command to OpenCode and never stops a supervisor or a
    /// running session. The owner of the supervisors decides their lifetime.
    pub fn shutdown(&mut self) -> Vec<RetiredPrompt<D>> {
        let outstanding = self.drafts.take_outstanding();
        // Ancestry state is keyed by connection epoch, which a reused
        // coordinator can see again on a new supervisor, so a proof (and the
        // dead handle behind its verifier) must not survive shutdown.
        self.verifiers.clear();
        self.verified_ancestry.clear();
        // Tokens are forgotten, but the mint counter is not reset: a check
        // captured before shutdown must never collide with a token minted
        // for a supervisor attached to a reused coordinator afterwards.
        self.supervisor_tokens.clear();
        self.servers.clear();
        self.navigation.clear();
        self.drafts.clear();
        self.overview = OverviewCoordinator::new();
        outstanding
            .into_iter()
            .map(RetiredPrompt::from_parts)
            .collect()
    }

    /// Attached servers.
    #[must_use]
    pub const fn servers(&self) -> &ServerSet {
        &self.servers
    }

    /// The selected route and navigation generations.
    #[must_use]
    pub const fn navigation(&self) -> &NavigationCoordinator {
        &self.navigation
    }

    /// Invalidates prior navigation intents after a frontend route transition.
    pub fn invalidate_navigation(&mut self) -> RouteGeneration {
        self.navigation.route_changed()
    }

    /// Session drafts and prompt admission.
    #[must_use]
    pub const fn drafts(&self) -> &DraftCoordinator<D> {
        &self.drafts
    }

    /// Mutable draft and admission state.
    pub fn drafts_mut(&mut self) -> &mut DraftCoordinator<D> {
        &mut self.drafts
    }

    /// The derived portable overview.
    #[must_use]
    pub const fn overview(&self) -> &OverviewCoordinator {
        &self.overview
    }

    /// Classifies an attached server for overview presentation.
    ///
    /// # Errors
    ///
    /// Returns [`ActionBlocked::ServerNotAttached`] if `server` is not attached.
    pub fn set_server_locality(
        &mut self,
        server: ServerId,
        locality: crate::overview::ServerLocality,
    ) -> Result<(), ActionBlocked> {
        if !self.servers.contains(server) {
            return Err(ActionBlocked::ServerNotAttached(server));
        }
        self.overview.set_locality(server, locality);
        self.refresh_overview();
        Ok(())
    }

    /// Rebuilds the overview from every attached server's latest snapshot.
    pub fn refresh_overview(&mut self) -> bool {
        let snapshots: Vec<Arc<ServerSnapshot>> = self.servers.snapshots().collect();
        self.overview.refresh(&snapshots)
    }

    /// The latest snapshot for one attached server.
    #[must_use]
    pub fn snapshot(&self, server: ServerId) -> Option<Arc<ServerSnapshot>> {
        self.servers.snapshot(server)
    }

    /// The latest snapshot for the selected server.
    #[must_use]
    pub fn selected_snapshot(&self) -> Option<Arc<ServerSnapshot>> {
        self.navigation
            .server()
            .and_then(|server| self.servers.snapshot(server))
    }

    /// The prompt policy the session's harness reported, from its latest
    /// published snapshot: attachment admission, mention dialect and
    /// rewind model. `None` when the server is not attached; a harness
    /// that reports nothing publishes the fail-closed default.
    #[must_use]
    pub fn prompt_policy(
        &self,
        session: &identity::SessionKey,
    ) -> Option<harness_api::PromptPolicy> {
        self.servers
            .snapshot(session.server())
            .map(|snapshot| snapshot.prompt_policy)
    }

    /// The prompt policy one attached server's harness reported.
    #[must_use]
    pub fn prompt_policy_for_server(
        &self,
        server: identity::ServerId,
    ) -> Option<harness_api::PromptPolicy> {
        self.servers
            .snapshot(server)
            .map(|snapshot| snapshot.prompt_policy)
    }

    /// How the session's harness rewinds, as it reported. `None` when the
    /// server is not attached.
    #[must_use]
    pub fn rewind_model(&self, session: &identity::SessionKey) -> Option<harness_api::RewindModel> {
        self.prompt_policy(session)
            .map(|policy| policy.rewind_model)
    }

    /// Selects one conversation without changing another server or session.
    ///
    /// # Errors
    ///
    /// Returns [`ActionBlocked::ServerNotAttached`] if the selection's server is not attached, or [`ActionBlocked::UnknownSession`] if the selection names a session the server does not know.
    pub fn select(
        &mut self,
        selection: SessionSelection,
    ) -> Result<RouteGeneration, ActionBlocked> {
        let server = selection.server();
        let handle = self
            .servers
            .handle(server)
            .ok_or(ActionBlocked::ServerNotAttached(server))?;
        let snapshot = handle.snapshot();
        if !snapshot
            .sessions
            .iter()
            .any(|summary| &summary.key == selection.session())
            && !snapshot
                .active
                .as_ref()
                .is_some_and(|active| &active.key == selection.session())
        {
            return Err(ActionBlocked::UnknownSession(selection.session().clone()));
        }
        Ok(self.navigation.select(selection))
    }

    /// Selects a server without selecting one of its conversations.
    ///
    /// # Errors
    ///
    /// Returns [`ActionBlocked::ServerNotAttached`] if `server` is not attached.
    pub fn select_server(&mut self, server: ServerId) -> Result<RouteGeneration, ActionBlocked> {
        if !self.servers.contains(server) {
            return Err(ActionBlocked::ServerNotAttached(server));
        }
        Ok(self.navigation.select_server(server))
    }

    /// Clears the selected server and conversation.
    pub fn clear_selection(&mut self) -> RouteGeneration {
        self.navigation.clear()
    }

    /// Resolves one session's authoritative target from its owning server.
    ///
    /// # Errors
    ///
    /// Returns [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, or [`ActionBlocked::UnknownSession`] if the session is unknown.
    pub fn action_target(&self, session: &SessionKey) -> Result<OperationTarget, ActionBlocked> {
        self.servers.ready_action_target(session)
    }

    /// Captures the current binding for session inspection, paging and tool control.
    ///
    /// # Errors
    ///
    /// Returns [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, or [`ActionBlocked::UnknownSession`] if the session is unknown.
    pub fn session_access(
        &self,
        session: &SessionKey,
    ) -> Result<crate::SessionAccess, ActionBlocked> {
        let handle = self
            .servers
            .handle(session.server())
            .cloned()
            .ok_or(ActionBlocked::ServerNotAttached(session.server()))?;
        let target = handle
            .snapshot()
            .active
            .as_ref()
            .filter(|active| &active.key == session)
            .map(|active| active.target.clone())
            .or_else(|| handle.action_target(session))
            .ok_or_else(|| ActionBlocked::UnknownSession(session.clone()))?;
        Ok(crate::SessionAccess::new(target, handle))
    }

    /// Records an effective route change for create/fork navigation.
    pub fn begin_navigation(
        &mut self,
        server: ServerId,
        route: Option<SessionKey>,
        epoch: identity::ConnectionEpoch,
    ) -> NavigationIntent {
        self.navigation.begin_action(server, route, epoch)
    }

    /// Whether a completed mutation may navigate the visible conversation.
    #[must_use]
    pub fn navigation_eligible(&self, intent: &NavigationIntent, result_server: ServerId) -> bool {
        self.servers
            .snapshot(result_server)
            .is_some_and(|snapshot| {
                self.navigation
                    .eligible(intent, result_server, snapshot.epoch)
            })
    }

    /// Prepares one prompt for dispatch.
    ///
    /// Validation uses the intended session's owning server, not the currently
    /// displayed conversation. The draft enters admission when dispatch is
    /// started, so abandoning preparation leaves no pending operation.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown.
    pub fn prepare_prompt(
        &mut self,
        session: &SessionKey,
        action: ComposerAction,
        draft: D,
        prompt: PromptDraft,
    ) -> Result<PreparedPrompt<'_, D>, ActionBlocked> {
        let target = self.servers.ready_action_target(session)?;
        let handle = self
            .servers
            .handle(session.server())
            .cloned()
            .ok_or(ActionBlocked::ServerNotAttached(session.server()))?;
        let operation = self.actions.issue();
        Ok(PreparedPrompt::new(
            operation,
            session.clone(),
            target,
            action,
            prompt,
            handle,
            (draft, &mut self.drafts),
        ))
    }

    /// Applies one prompt outcome to its stored draft.
    pub fn settle_prompt(
        &mut self,
        outcome: OperationOutcome<SubmissionOutcome>,
        current_session: Option<&SessionKey>,
        composer_empty: bool,
    ) -> PromptSettlement<D> {
        match outcome.result {
            Ok(submission) => {
                let finished = self.drafts.finish(
                    outcome.operation,
                    &submission,
                    current_session,
                    composer_empty,
                );
                match finished {
                    Some(finished) => PromptSettlement::Finished(finished),
                    None => PromptSettlement::Ignored,
                }
            }
            Err(_) => match self.drafts.finish_stopped(outcome.operation) {
                Some(finished) => PromptSettlement::Finished(finished),
                None => PromptSettlement::Ignored,
            },
        }
    }

    /// Prepares an interrupt for one session.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown.
    pub fn prepare_interrupt(
        &mut self,
        session: &SessionKey,
    ) -> Result<PreparedInterrupt, ActionBlocked> {
        let target = self.servers.ready_action_target(session)?;
        let handle = self
            .servers
            .handle(session.server())
            .cloned()
            .ok_or(ActionBlocked::ServerNotAttached(session.server()))?;
        let operation = self.actions.issue();
        Ok(PreparedInterrupt::new(
            operation,
            session.clone(),
            target,
            handle,
        ))
    }

    /// Prepares a transient side question for one session.
    ///
    /// The target is captured before dispatch; a later navigation cannot
    /// retarget the answer to another conversation.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown.
    pub fn prepare_side_question(
        &mut self,
        session: &SessionKey,
        question: &str,
    ) -> Result<PreparedSideQuestion, ActionBlocked> {
        let target = self.servers.ready_action_target(session)?;
        let handle = self
            .servers
            .handle(session.server())
            .cloned()
            .ok_or(ActionBlocked::ServerNotAttached(session.server()))?;
        let operation = self.actions.issue();
        Ok(PreparedSideQuestion::new(
            operation,
            session.clone(),
            target,
            question.trim().to_owned(),
            handle,
        ))
    }

    /// Prepares a permission reply for a request owned by the displayed session
    /// or one of its descendants.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown. [`ActionBlocked::StaleRequest`] if the request no longer matches the session's current state.
    pub fn prepare_permission_reply(
        &mut self,
        displayed: &SessionKey,
        permission: &PermissionView,
        reply: PermissionReply,
    ) -> Result<PreparedPermissionReply, ActionBlocked> {
        let session = permission.target.session().clone();
        self.ensure_owned_request(displayed, &session, permission.stale)?;
        let target = self.servers.ready_action_target(&session)?;
        if target != permission.target {
            return Err(ActionBlocked::StaleRequest {
                session,
                reason: "the permission's session binding has changed".into(),
            });
        }
        let handle = self
            .servers
            .handle(session.server())
            .cloned()
            .ok_or(ActionBlocked::ServerNotAttached(session.server()))?;
        let key = PermissionKey::new(session.clone(), permission.request.id.clone());
        let operation = self.actions.issue();
        Ok(PreparedPermissionReply::new(
            operation, session, key, target, reply, handle,
        ))
    }

    /// Prepares a form reply for a request owned by the displayed session or one
    /// of its descendants.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown. [`ActionBlocked::StaleRequest`] if the request no longer matches the session's current state.
    pub fn prepare_form_reply(
        &mut self,
        displayed: &SessionKey,
        form: &FormView,
        answer: FormAnswer,
    ) -> Result<PreparedFormReply, ActionBlocked> {
        let session = form.target.session().clone();
        self.ensure_owned_request(displayed, &session, form.stale)?;
        let target = self.servers.ready_action_target(&session)?;
        if target != form.target {
            return Err(ActionBlocked::StaleRequest {
                session,
                reason: "the form's session binding has changed".into(),
            });
        }
        let handle = self
            .servers
            .handle(session.server())
            .cloned()
            .ok_or(ActionBlocked::ServerNotAttached(session.server()))?;
        let key = FormKey::new(session.clone(), form.form.id.clone());
        let operation = self.actions.issue();
        Ok(PreparedFormReply::new(
            operation, session, key, target, answer, handle,
        ))
    }

    /// Prepares cancellation of a form owned by the displayed session or one of
    /// its descendants.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown. [`ActionBlocked::StaleRequest`] if the request no longer matches the session's current state.
    pub fn prepare_form_cancel(
        &mut self,
        displayed: &SessionKey,
        form: &FormView,
    ) -> Result<PreparedFormCancel, ActionBlocked> {
        let session = form.target.session().clone();
        self.ensure_owned_request(displayed, &session, form.stale)?;
        let target = self.servers.ready_action_target(&session)?;
        if target != form.target {
            return Err(ActionBlocked::StaleRequest {
                session,
                reason: "the form's session binding has changed".into(),
            });
        }
        let handle = self
            .servers
            .handle(session.server())
            .cloned()
            .ok_or(ActionBlocked::ServerNotAttached(session.server()))?;
        let key = FormKey::new(session.clone(), form.form.id.clone());
        let operation = self.actions.issue();
        Ok(PreparedFormCancel::new(
            operation, session, key, target, handle,
        ))
    }

    /// Prepares an answer to a location-owned form against the connection it
    /// was observed on.
    ///
    /// # Errors
    ///
    /// Returns [`ActionBlocked::StaleLocation`] if the form is no longer current on its connection, and the connection errors for the form's server, such as [`ActionBlocked::ServerNotAttached`].
    pub fn prepare_location_form_reply(
        &mut self,
        form: &LocationFormView,
        answer: FormAnswer,
    ) -> Result<PreparedLocationFormReply, ActionBlocked> {
        let (target, handle) = self.location_form_authority(form)?;
        let key = LocationFormKey::new(
            target.server(),
            form.directory.clone(),
            form.form.id.clone(),
        );
        let operation = self.actions.issue();
        Ok(PreparedLocationFormReply::new(
            operation, key, target, answer, handle,
        ))
    }

    /// Prepares cancellation of a location-owned form.
    ///
    /// # Errors
    ///
    /// Returns [`ActionBlocked::StaleLocation`] if the form is no longer current on its connection, and the connection errors for the form's server, such as [`ActionBlocked::ServerNotAttached`].
    pub fn prepare_location_form_cancel(
        &mut self,
        form: &LocationFormView,
    ) -> Result<PreparedLocationFormCancel, ActionBlocked> {
        let (target, handle) = self.location_form_authority(form)?;
        let key = LocationFormKey::new(
            target.server(),
            form.directory.clone(),
            form.form.id.clone(),
        );
        let operation = self.actions.issue();
        Ok(PreparedLocationFormCancel::new(
            operation, key, target, handle,
        ))
    }

    fn location_form_authority(
        &self,
        form: &LocationFormView,
    ) -> Result<(LocationTarget, runtime::ServerHandle), ActionBlocked> {
        let server = form.target.server();
        if form.stale {
            return Err(ActionBlocked::StaleLocation {
                server,
                reason: "the request was published by a replaced connection".into(),
            });
        }
        let snapshot = self
            .servers
            .snapshot(server)
            .ok_or(ActionBlocked::ServerNotAttached(server))?;
        match snapshot.status {
            runtime::ConnectionStatus::Connecting => {
                return Err(ActionBlocked::Connecting(server));
            }
            runtime::ConnectionStatus::Ready => {}
            _ => return Err(ActionBlocked::Offline(server)),
        }
        if form.target.expected_connection() != snapshot.epoch {
            return Err(ActionBlocked::StaleLocation {
                server,
                reason: "the connection changed after the request arrived".into(),
            });
        }
        if !snapshot
            .sessions
            .iter()
            .any(|summary| summary.location == form.directory.as_str())
        {
            return Err(ActionBlocked::StaleLocation {
                server,
                reason: "the location is no longer in the catalog".into(),
            });
        }
        let handle = self
            .servers
            .handle(server)
            .cloned()
            .ok_or(ActionBlocked::ServerNotAttached(server))?;
        Ok((
            LocationTarget::new(server, form.directory.clone(), snapshot.epoch),
            handle,
        ))
    }

    /// Prepares a model switch for one intended session.
    ///
    /// The choice is validated against the catalog for that session's location.
    /// When that catalog is not loaded, the result is an explicit
    /// [`ActionBlocked::CatalogUnavailable`] rather than a guess that uses the
    /// displayed conversation's catalog.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown. [`ActionBlocked::NotSelectable`] if the model cannot be selected in the session's current state.
    pub fn prepare_switch_model(
        &mut self,
        session: &SessionKey,
        model: ModelRef,
    ) -> Result<PreparedModelSwitch, ActionBlocked> {
        let target = self.servers.ready_action_target(session)?;
        let snapshot = self
            .servers
            .snapshot(session.server())
            .ok_or(ActionBlocked::ServerNotAttached(session.server()))?;
        let models = Self::location_catalog(session, &snapshot, |catalog| {
            catalog.models.loaded().map(<[_]>::to_vec)
        })?;
        let selectable = models.iter().any(|info| {
            info.enabled
                && info.model_id() == model.id
                && info.provider_id == model.provider_id
                && model
                    .variant
                    .as_ref()
                    .is_none_or(|variant| info.variants.iter().any(|known| &known.id == variant))
        });
        if !selectable {
            return Err(ActionBlocked::NotSelectable {
                session: session.clone(),
                reason: "the model is not selectable in this session's catalog".into(),
            });
        }
        let handle = self
            .servers
            .handle(session.server())
            .cloned()
            .ok_or(ActionBlocked::ServerNotAttached(session.server()))?;
        let operation = self.actions.issue();
        Ok(PreparedModelSwitch::new(
            operation,
            session.clone(),
            target,
            model,
            handle,
        ))
    }

    /// Prepares an agent switch for one intended session.
    ///
    /// # Errors
    ///
    /// [`ActionBlocked::ServerNotAttached`] if the session's server is not attached, [`ActionBlocked::Connecting`] or [`ActionBlocked::Offline`] while that server is not ready, [`ActionBlocked::NeedsReconciliation`] if the session must be reconciled first, or [`ActionBlocked::UnknownSession`] if the session is unknown. [`ActionBlocked::NotSelectable`] if the agent cannot be selected in the session's current state.
    pub fn prepare_switch_agent(
        &mut self,
        session: &SessionKey,
        agent: String,
    ) -> Result<PreparedAgentSwitch, ActionBlocked> {
        let target = self.servers.ready_action_target(session)?;
        let snapshot = self
            .servers
            .snapshot(session.server())
            .ok_or(ActionBlocked::ServerNotAttached(session.server()))?;
        let agents = Self::location_catalog(session, &snapshot, |catalog| {
            catalog.agents.loaded().map(<[_]>::to_vec)
        })?;
        let selectable = agents.iter().any(|info| {
            info.id == agent
                && !info.hidden
                && matches!(info.mode, AgentMode::Primary | AgentMode::All)
        });
        if !selectable {
            return Err(ActionBlocked::NotSelectable {
                session: session.clone(),
                reason: "the agent is not selectable in this session's catalog".into(),
            });
        }
        let handle = self
            .servers
            .handle(session.server())
            .cloned()
            .ok_or(ActionBlocked::ServerNotAttached(session.server()))?;
        let operation = self.actions.issue();
        Ok(PreparedAgentSwitch::new(
            operation,
            session.clone(),
            target,
            agent,
            handle,
        ))
    }

    fn ensure_owned_request(
        &self,
        displayed: &SessionKey,
        request: &SessionKey,
        stale: bool,
    ) -> Result<(), ActionBlocked> {
        if stale {
            return Err(ActionBlocked::StaleRequest {
                session: request.clone(),
                reason: "the request was published by a replaced connection".into(),
            });
        }
        if displayed.server() != request.server() {
            return Err(ActionBlocked::NotOwned {
                session: displayed.clone(),
                reason: "the request belongs to another server".into(),
            });
        }
        let snapshot = self
            .servers
            .snapshot(displayed.server())
            .ok_or(ActionBlocked::ServerNotAttached(displayed.server()))?;
        let ownership = request_ownership(displayed, &snapshot.sessions, request);
        if ownership.is_owned() {
            return Ok(());
        }
        if ownership.is_unknown() {
            let current_token = self.supervisor_tokens.get(&displayed.server()).copied();
            let proven = self
                .verified_ancestry
                .get(&(displayed.clone(), request.clone()))
                .is_some_and(|proof| {
                    proof.epoch == snapshot.epoch
                        && current_token.is_some()
                        && Some(proof.supervisor_token) == current_token
                });
            if proven {
                return Ok(());
            }
            return Err(ActionBlocked::AncestryUnverified {
                displayed: displayed.clone(),
                request: request.clone(),
            });
        }
        Err(ActionBlocked::NotOwned {
            session: displayed.clone(),
            reason: match ownership {
                RequestOwnership::Direct | RequestOwnership::Descendant { .. } => {
                    "the request belongs to the displayed session".to_owned()
                }
                RequestOwnership::ForeignServer => {
                    "the request belongs to another server".to_owned()
                }
                RequestOwnership::ForeignSession => {
                    "the request is not a descendant of the displayed session".to_owned()
                }
                RequestOwnership::Unknown { .. } => {
                    "the request's ancestry could not be established".to_owned()
                }
            },
        })
    }

    /// The loaded catalog of the session's own location. Another location's
    /// list, or one that is unread, loading or failed, is never substituted.
    fn location_catalog<T>(
        session: &SessionKey,
        snapshot: &ServerSnapshot,
        pick: impl Fn(&runtime::LocationCatalog) -> Option<Vec<T>>,
    ) -> Result<Vec<T>, ActionBlocked> {
        if !snapshot
            .sessions
            .iter()
            .any(|summary| &summary.key == session)
        {
            return Err(ActionBlocked::UnknownSession(session.clone()));
        }
        snapshot.catalog_for(session).and_then(pick).ok_or_else(|| {
            ActionBlocked::CatalogUnavailable {
                session: session.clone(),
                reason: "the catalog for this session's location is not loaded".into(),
            }
        })
    }
}

/// Result of one ClientCoordinator::verify_request_ancestry call.
///
/// The fields are private so a check cannot be forged or rewritten by a
/// caller: the only way to obtain one is
/// ClientCoordinator::verify_request_ancestry, which stamps it with the
/// supervisor-instance token captured at call time. Read the parts
/// through the accessors.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AncestryCheck {
    displayed: SessionKey,
    request: SessionKey,
    epoch: identity::ConnectionEpoch,
    supervisor_token: u64,
    verdict: runtime::ancestry::AncestryVerdict,
}

impl AncestryCheck {
    /// Displayed session.
    #[must_use]
    pub fn displayed(&self) -> &SessionKey {
        &self.displayed
    }

    /// Request owner.
    #[must_use]
    pub fn request(&self) -> &SessionKey {
        &self.request
    }

    /// Connection the verification started on.
    #[must_use]
    pub fn epoch(&self) -> identity::ConnectionEpoch {
        self.epoch
    }

    /// The verifier's answer.
    #[must_use]
    pub fn verdict(&self) -> &runtime::ancestry::AncestryVerdict {
        &self.verdict
    }
}

/// A recorded ancestry proof: the epoch it was proven on and the
/// supervisor-instance token of the attachment that produced it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct AncestryProof {
    epoch: identity::ConnectionEpoch,
    supervisor_token: u64,
}
