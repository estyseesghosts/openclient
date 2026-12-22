//! Reloading and restarting the backend service.
//!
//! These are not connection operations. A reconnect redials the running
//! service through the existing path in `connection.rs`; a reload asks the
//! service to re-read its configuration, and a restart replaces an owned
//! process. The supervisor owns no backend process itself: ownership is an
//! adapter property, reported by `ServiceBackend::owns_service`.

use harness_api::BackendError;
use harness_api::ServiceOperation;
use identity::ConnectionEpoch;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use super::Actor;
use super::CallerSettlement;
use super::Completion;
use super::Input;
use crate::commands::CommandOutcome;

impl Actor {
    /// Forwards one service operation to the adapter and settles its caller.
    ///
    /// Nothing is dispatched while offline, when the adapter does not publish
    /// the feature, or when a restart targets a service this client does not
    /// own. Each refusal names its reason instead of pretending the operation
    /// ran or falling back to a reconnect.
    pub(super) fn service_operation(
        &mut self,
        operation: ServiceOperation,
        completion: oneshot::Sender<CommandOutcome>,
    ) {
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::NotAdmitted {
                reason: "offline; the service operation was not sent".into(),
            }));
            return;
        };
        if !self.supports(operation.feature()) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::Rejected {
                reason: unavailable_reason(operation).into(),
            }));
            return;
        }
        if operation == ServiceOperation::Restart && !client.service().owns_service() {
            // A published restart on a service this client does not own would
            // still be a lie, and reconnecting would only redial the same
            // process under another name.
            drop(completion.send(CommandOutcome::Rejected {
                reason: unattached_restart_reason().into(),
            }));
            return;
        }
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(CommandOutcome::LocalOverload {
                reason:
                    "the local control queue is full; the service operation was not sent".into(),
            }));
            return;
        };
        let id = self.next_request();
        let epoch = self.connection.epoch;
        let mut settle = CallerSettlement::new(
            completion,
            CommandOutcome::NotAdmitted {
                reason: "the service operation was cancelled before dispatch".into(),
            },
            CommandOutcome::Unknown {
                reason: "connection changed; the service operation may have taken effect".into(),
            },
        );
        self.spawn_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result = match operation {
                ServiceOperation::Reload => {
                    super::bounded_request(client.service().reload_service()).await
                }
                ServiceOperation::Restart => {
                    super::bounded_request(client.service().restart_service()).await
                }
            };
            Completion::Service {
                epoch,
                operation,
                completion: settle.take_sender(),
                result,
            }
        });
    }

    /// Applies one service operation's result.
    ///
    /// A successful reload rebuilds the server's locations, so cached
    /// catalogs and pending interactions are reconciled from the server. A
    /// restart is entirely the adapter's; the supervisor only reports what it
    /// proved. An operation whose reply may be lost is `Unknown`, never a
    /// rejection.
    pub(super) async fn complete_service(
        &mut self,
        epoch: ConnectionEpoch,
        operation: ServiceOperation,
        completion: oneshot::Sender<CommandOutcome>,
        result: Result<(), BackendError>,
        inputs: &mut mpsc::Receiver<Input>,
    ) {
        let outcome = if epoch != self.connection.epoch {
            // The reply belongs to a replaced connection. The operation may
            // have taken effect there, so it is unknown, never a rejection.
            CommandOutcome::Unknown {
                reason: "connection changed; the service operation may have taken effect".into(),
            }
        } else {
            match result {
                Ok(()) => {
                    if operation == ServiceOperation::Reload {
                        self.refresh(inputs).await;
                    }
                    CommandOutcome::Succeeded
                }
                Err(error) if error.kind.admission_unknown() => CommandOutcome::Unknown {
                    reason: format!(
                        "no reply to the service operation ({}); it may have taken effect",
                        error.message
                    ),
                },
                Err(error) => CommandOutcome::Rejected {
                    reason: error.message,
                },
            }
        };
        self.publish();
        // The requester may have stopped waiting; a lost reply is not an error.
        drop(completion.send(outcome));
    }
}

/// Why an operation the backend does not publish cannot run.
fn unavailable_reason(operation: ServiceOperation) -> &'static str {
    match operation {
        ServiceOperation::Reload => {
            "this backend does not offer a configuration reload; nothing was changed"
        }
        ServiceOperation::Restart => unattached_restart_reason(),
    }
}

/// The refusal for a restart of a process this client did not start.
fn unattached_restart_reason() -> &'static str {
    "this backend is not owned by this client; restart it where it was started"
}
