//! Prompt submission, steers, commands and interrupts.

use super::events::ReconcileScope;
use super::{Actor, BackgroundNextShell, CallerSettlement, Completion, SteerOrigin};
use crate::commands::CommandOutcome;
use crate::commands::SubmissionId;
use crate::commands::SubmissionOutcome;
use harness_api::Delivery;
use harness_api::PromptDraft;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionKey;
use tokio::sync::oneshot;

/// Why a prompt submission is refused before any network request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum PromptBlock {
    /// The target names another server.
    ForeignServer,
    /// The target's session is not in the authoritative catalog.
    UnknownSession,
    /// The connection epoch or binding revision changed.
    StaleTarget,
    /// The conversation must be reconciled before another mutation.
    NeedsReconciliation,
    /// No client is available.
    Offline,
}

impl PromptBlock {
    const fn message(self) -> &'static str {
        match self {
            Self::ForeignServer => "prompt target belongs to another server",
            Self::UnknownSession => "prompt target is no longer in the session list",
            Self::StaleTarget => "prompt target is stale; reselect the session",
            Self::NeedsReconciliation => {
                "conversation needs reconciliation; refresh before sending"
            }
            Self::Offline => "server is offline",
        }
    }
}

/// Decides whether one captured target may admit a prompt.
///
/// Ownership, catalog membership and freshness are checked before the
/// session's own reconciliation flag, so a foreign, deleted or stale target is
/// never excused by display state. The displayed conversation plays no part:
/// a prompt may be sent to B while A remains selected.
pub(super) fn prompt_block(
    server: ServerId,
    known: Knowledge,
    target: &OperationTarget,
    epoch: ConnectionEpoch,
    binding: BindingRevision,
    requires_reconciliation: Reconciliation,
    online: Connectivity,
) -> Option<PromptBlock> {
    let online = online == Connectivity::Online;
    let requires_reconciliation = requires_reconciliation == Reconciliation::Required;
    let known = known == Knowledge::Known;
    if target.session().server() != server {
        return Some(PromptBlock::ForeignServer);
    }
    if !known {
        return Some(PromptBlock::UnknownSession);
    }
    if target.expected_connection() != epoch || target.expected_binding() != binding {
        return Some(PromptBlock::StaleTarget);
    }
    if requires_reconciliation {
        return Some(PromptBlock::NeedsReconciliation);
    }
    if !online {
        return Some(PromptBlock::Offline);
    }
    None
}

impl Actor {
    pub(super) fn start_native_review(
        &mut self,
        target: OperationTarget,
        changes: harness_api::NativeReviewTarget,
        completion: oneshot::Sender<CommandOutcome>,
    ) {
        if let Some(block) = self.feature_block(&target, harness_api::Feature::NativeReview) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::Stale {
                reason: block.message().to_owned(),
            }));
            return;
        }
        if self.requires_reconciliation_for(target.session()) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::NotAdmitted {
                reason: "the session needs reconciliation before review can begin".into(),
            }));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::NotAdmitted {
                reason: "offline; the review was not started".into(),
            }));
            return;
        };
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::LocalOverload {
                reason: "the local control queue is full".into(),
            }));
            return;
        };
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            CommandOutcome::NotAdmitted {
                reason: "the review was cancelled before dispatch".into(),
            },
            CommandOutcome::Unknown {
                reason: "connection changed before the review was known".into(),
            },
        );
        self.spawn_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result = client.management().start_review(&target, &changes).await;
            Completion::CommandRun {
                goal_session: None,
                feature: harness_api::Feature::NativeReview,
                epoch,
                completion: settle.take_sender(),
                result,
            }
        });
    }

    /// Runs the post-admission steer sequence.
    ///
    /// Order is deliberate: the steer request already succeeded before this is
    /// called. Blocking work is re-read at this point, which catches a shell
    /// that started while the steer was in flight. If nothing is blocking, a
    /// one-shot intent backgrounds the next foreground shell in this run.
    ///
    /// Everything is read from the steered session's own resident view, so a
    /// steer to B backgrounds B's work while A stays displayed. Without a
    /// resident view there is no local evidence of blocking work; the intent
    /// is still armed and fires on the first shell row B's view observes.
    pub(super) fn after_steer_admitted(&mut self, session: SessionKey, armed_by: SteerOrigin) {
        if self
            .connection
            .client
            .as_ref()
            .is_some_and(|client| !client.backgrounds_tools_after_steer())
        {
            return;
        }
        let running = self.blocking_foreground_items(&session);
        if !running.is_empty() {
            self.request_background(session);
            return;
        }
        self.shell.background_next = Some(BackgroundNextShell {
            binding: self.binding_for(&session),
            session,
            epoch: self.connection.epoch,
            armed_by,
        });
        self.shell.transitions.arm(running);
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the command carries its full routing context; a parameter struct would only rename the same fields"
    )]
    pub(super) fn run_command(
        &mut self,
        target: OperationTarget,
        name: String,
        text: String,
        files: Vec<harness_api::PromptFileAttachment>,
        agents: Vec<harness_api::PromptAgentAttachment>,
        delivery: Option<Delivery>,
        completion: oneshot::Sender<CommandOutcome>,
    ) {
        if let Some(block) = self.feature_block(&target, harness_api::Feature::Commands) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::Stale {
                reason: block.message().to_owned(),
            }));
            return;
        }
        if name.trim().is_empty() {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::Rejected {
                reason: "the command name is empty".into(),
            }));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::Rejected {
                reason: "offline; the command was not run".into(),
            }));
            return;
        };
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::LocalOverload {
                reason: "the local control queue is full; the command was not dispatched".into(),
            }));
            return;
        };
        let mut settle = CallerSettlement::new(
            completion,
            CommandOutcome::NotAdmitted {
                reason: "the command was cancelled before dispatch".into(),
            },
            CommandOutcome::Unknown {
                reason: "connection changed before the command was known".into(),
            },
        );
        let goal_session = (name == "goal").then(|| target.session().clone());
        self.spawn_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result = client
                .management()
                .run_command(&target, &name, &text, &files, &agents, delivery)
                .await;
            let completion = settle.take_sender();
            Completion::CommandRun {
                goal_session,
                feature: harness_api::Feature::Commands,
                epoch,
                completion,
                result,
            }
        });
    }

    /// Applies a delivery or prompt-admission completion.
    pub(super) fn complete_submission(&mut self, completion: Completion) {
        match completion {
            Completion::DeliveredMessage {
                epoch,
                session,
                message,
                after,
                ticket,
                result,
            } => {
                let item =
                    harness_api::ItemId::try_new(session.clone(), None, message.as_str()).ok();
                if let Some(view) = self.conversation.view_for_mut(&session) {
                    if view.delivery_tail == item {
                        view.delivery_tail = None;
                    }
                }
                if epoch != self.connection.epoch {
                    return;
                }
                // The owner need not be displayed. A resident owner receives
                // the message directly; an unresident one is marked dirty and
                // reads it when a reader next acquires it.
                match result {
                    Ok(delivered) => {
                        let Some(view) = self.conversation.view_for_mut(&session) else {
                            self.ledger.mark_dirty(&session);
                            self.publish();
                            return;
                        };
                        let inserted = match delivered {
                            harness_api::HistoryRecord::Entry(entry) => view
                                .store
                                .insert_authoritative(ticket, *entry, after.as_ref()),
                            harness_api::HistoryRecord::Diagnostic(diagnostic) => {
                                view.store.record_diagnostics([diagnostic]);
                                Ok(false)
                            }
                        };
                        match inserted {
                            Ok(true) => {
                                self.refresh_projection_for(&session);
                                if let Some(item) = &item {
                                    self.persist_message_for(&session, item);
                                }
                                self.publish();
                            }
                            Ok(false) => {}
                            Err(error) => {
                                self.connection.last_error = Some(error.to_string());
                                self.reconcile_session(session, ReconcileScope::Transcript);
                            }
                        }
                    }
                    Err(error) => {
                        // A delivered message that cannot be read leaves a
                        // hole in the transcript; reconcile the owner's tail
                        // instead of waiting for the turn to end.
                        self.connection.last_error = Some(error.message.clone());
                        self.reconcile_session(session, ReconcileScope::Transcript);
                    }
                }
            }
            Completion::Prompt {
                epoch,
                session,
                submission,
                completion,
                result,
            } => {
                if epoch != self.connection.epoch {
                    // The requester may have stopped waiting; a lost reply is not an error.
                    drop(completion.send(SubmissionOutcome::Unknown {
                        submission,
                        reason: "connection changed before admission was known".into(),
                    }));
                    return;
                }
                let outcome = match result {
                    Ok(inbox) => {
                        self.connection.last_error = None;
                        self.connection.inbox_error = None;
                        // Task 6: only after the steer is admitted. A plain
                        // Send resolves to Steer on the wire, but it is only a
                        // steer when the session was already executing.
                        // An admitted prompt changes the session's queue, and
                        // a steer lands in the running turn. Re-read the
                        // authoritative inbox rather than guess its state.
                        self.invalidate_inbox(&session);
                        if self.sessions.active_key.as_ref() == Some(&session) {
                            if let Some(client) = self.connection.client.clone() {
                                self.request_inbox(client, session.clone());
                            }
                        }
                        let admitted_steer = inbox.delivery == Delivery::Steer
                            && self
                                .sessions
                                .all
                                .iter()
                                .any(|summary| summary.key == session && summary.busy);
                        if admitted_steer {
                            self.after_steer_admitted(session, SteerOrigin::Submission(submission));
                        }
                        SubmissionOutcome::Accepted { submission, inbox }
                    }
                    Err(error) if error.kind.admission_unknown() => {
                        let reason = format!(
                            "prompt admission is unknown ({}); reconciling instead of resending",
                            error.message
                        );
                        self.connection.last_error = Some(reason.clone());
                        // Only the addressed session can hold the prompt.
                        // Its inbox and transcript are re-read; nothing is
                        // resent, and the caller keeps the draft.
                        self.reconcile_session(session, ReconcileScope::TranscriptAndInbox);
                        SubmissionOutcome::Unknown { submission, reason }
                    }
                    Err(error) => {
                        let reason = format!("prompt was not admitted: {}", error.message);
                        self.connection.last_error = Some(reason.clone());
                        SubmissionOutcome::NotAdmitted { submission, reason }
                    }
                };
                self.publish();
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(outcome));
            }
            _ => unreachable!("complete_submission received another completion"),
        }
    }

    /// Applies an interrupt completion.
    pub(super) fn complete_interrupt(&mut self, completion: Completion) {
        match completion {
            Completion::Interrupt {
                epoch,
                session,
                result,
            } => {
                if epoch != self.connection.epoch {
                    return;
                }
                match result {
                    Ok(interrupted) => {
                        if interrupted && self.sessions.active_key.as_ref() == Some(&session) {
                            self.clear_background_intent();
                        }
                        self.connection.last_error = if interrupted {
                            None
                        } else {
                            Some("no active execution was interrupted".into())
                        };
                    }
                    Err(error) => self.connection.last_error = Some(error.message),
                }
                self.publish();
            }
            _ => unreachable!("complete_interrupt received another completion"),
        }
    }

    pub(super) fn send_prompt(
        &mut self,
        target: OperationTarget,
        draft: PromptDraft,
        completion: oneshot::Sender<SubmissionOutcome>,
    ) {
        let submission = SubmissionId::new(self.conversation.next_submission);
        self.conversation.next_submission = self.conversation.next_submission.saturating_add(1);
        let block = prompt_block(
            self.config.server,
            if self
                .sessions
                .all
                .iter()
                .any(|summary| &summary.key == target.session())
            {
                Knowledge::Known
            } else {
                Knowledge::Unknown
            },
            &target,
            self.connection.epoch,
            self.binding_for(target.session()),
            if self.requires_reconciliation_for(target.session()) {
                Reconciliation::Required
            } else {
                Reconciliation::NotRequired
            },
            if self.connection.client.is_some() {
                Connectivity::Online
            } else {
                Connectivity::Offline
            },
        );
        if let Some(block) = block {
            let reason = block.message().to_owned();
            self.connection.last_error = Some(reason.clone());
            self.publish();
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(SubmissionOutcome::NotAdmitted { submission, reason }));
            return;
        }
        let client = self
            .connection
            .client
            .clone()
            .expect("the prompt gate checked that a client exists");
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let Some(slot) = self.admit_scenario() else {
            let reason = "the local control queue is full; the prompt was not dispatched";
            self.connection.last_error = Some(reason.into());
            self.publish();
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(SubmissionOutcome::NotAdmitted {
                submission,
                reason: reason.into(),
            }));
            return;
        };
        let mut settle = CallerSettlement::new(
            completion,
            SubmissionOutcome::NotAdmitted {
                submission,
                reason: "the prompt was cancelled before dispatch".into(),
            },
            SubmissionOutcome::Unknown {
                submission,
                reason: "connection changed before admission was known".into(),
            },
        );
        let session = target.session().clone();
        self.spawn_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result = client.send_prompt(&target, &draft).await;
            let completion = settle.take_sender();
            Completion::Prompt {
                epoch,
                session,
                submission,
                completion,
                result,
            }
        });
    }

    pub(super) fn interrupt_child(
        &mut self,
        target: &OperationTarget,
        completion: oneshot::Sender<Result<(), String>>,
    ) {
        if target.session().server() != self.config.server {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("child belongs to another server".into())));
            return;
        }
        if target.expected_connection() != self.connection.epoch
            || target.expected_binding() != self.binding_for(target.session())
        {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err(
                "child target is stale; refresh the session list".into(),
            )));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline; the child was not interrupted".into())));
            return;
        };
        let session = target.session().clone();
        let id = self.next_request();
        let Some(slot) = self.admit_urgent() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err(
                "the local urgent queue is full; the child was not interrupted".into(),
            )));
            return;
        };
        let mut settle = CallerSettlement::new(
            completion,
            Err("the child interrupt was cancelled before dispatch".into()),
            Err("connection changed before the child interrupt was known".into()),
        );
        self.spawn_urgent_request(id, slot, async move {
            settle.mark_dispatched();
            let result = client.interrupt(&session).await;
            let completion = settle.take_sender();
            Completion::InterruptChild { completion, result }
        });
    }

    pub(super) fn interrupt(&mut self, target: &OperationTarget) {
        if target.session().server() != self.config.server {
            self.connection.last_error = Some("interrupt target belongs to another server".into());
            self.publish();
            return;
        }
        if let Some(block) = self.action_block(target) {
            self.connection.last_error = Some(block.message().to_owned());
            self.publish();
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            return;
        };
        let Some(slot) = self.admit_urgent() else {
            self.connection.last_error =
                Some("the local urgent queue is full; the interrupt was not dispatched".into());
            self.publish();
            return;
        };
        let epoch = self.connection.epoch;
        let session = target.session().clone();
        // Stopping the turn must not start the next queued one.
        self.stop_queue(&session, storage_redb::QueuePause::Interrupted);
        let id = self.next_request();
        self.spawn_urgent_request(id, slot, async move {
            let result = client.interrupt(&session).await;
            Completion::Interrupt {
                epoch,
                session,
                result,
            }
        });
    }
}

/// Whether the prompt's target is known to the catalog.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Knowledge {
    Known,
    Unknown,
}

/// Whether the prompt block needs reconciliation first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Reconciliation {
    Required,
    NotRequired,
}

/// Whether the connection is online.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Connectivity {
    Online,
    Offline,
}
