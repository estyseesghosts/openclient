//! Connection lifecycle: connect, reconnect scheduling and the event pump.

use super::{fetch_sessions, AbortScope, Actor, Completion, Input, ACTOR_CONNECT_TIMEOUT};
use crate::snapshot::ConnectionStatus;
use crate::snapshot::SessionSummary;
use crate::snapshot::Support;
use harness_api::BackendError;
use harness_api::Connection;
use harness_api::ErrorKind;
use harness_api::EventSource;
use harness_api::PromptPolicy;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use tokio::sync::mpsc;

/// One completed connection sequence, handed back to the actor to install.
pub(super) struct Connected {
    pub(super) client: Arc<dyn Connection>,
    pub(super) events: Box<dyn EventSource>,
    pub(super) version: String,
    pub(super) prompt_policy: PromptPolicy,
    pub(super) sessions: Vec<SessionSummary>,
}

impl Actor {
    pub(super) fn connect(&mut self) {
        self.connection.status = ConnectionStatus::Connecting;
        self.connection.connecting = true;
        self.connection.prompt_policy = harness_api::PromptPolicy::default();
        for summary in &self.sessions.all {
            if self.ledger.was_materialized(&summary.key) {
                self.ledger.mark_dirty(&summary.key);
            }
        }
        for key in self.conversation.resident_keys() {
            if let Some(view) = self.conversation.view_for_mut(&key) {
                view.store.end_live_streams();
                view.history_error =
                    Some("connection changed; history needs reconciliation".into());
            }
        }
        self.publish();
        self.abort_pump();
        self.abort_requests(AbortScope::KeepDurable);
        // Poll cursors and in-flight markers belong to the replaced connection;
        // leaving them would skip every later poll for a still-running shell.
        self.shell.polls.clear();
        self.shell.in_flight.clear();
        self.shell.watch.clear();
        self.interactions
            .store
            .mark_epoch_stale(self.connection.epoch);
        // Lists confirmed on the old connection describe the old connection;
        // stale requests stay visible but no category is confirmed until it
        // is read again. Tickets and change counters keep advancing.
        for reads in self.interactions.pending_reads.values_mut() {
            reads.status = crate::snapshot::PendingReads::default();
        }
        self.clear_background_intent();
        self.reset_catalog_refresh();
        self.catalogs.locations.forget_connection();
        self.jobs.forget_connection();
        self.sessions.observations.clear();
        self.connection.epoch = self
            .connection
            .epoch
            .checked_next()
            .unwrap_or(ConnectionEpoch::new(u64::MAX));
        self.connection.diagnosed_kinds.clear();
        self.live.clear();
        self.interactions
            .inboxes
            .invalidate_epoch(self.connection.epoch);
        self.publish_inbox();

        // The connection sequence runs as a tracked request so a slow dial,
        // handshake, listing or stream open never freezes command, event and
        // completion handling for every session. The actor already advanced
        // its epoch, so any late event or answer from the old connection is
        // ignored by that epoch.
        self.connection.client = None;
        let connector = self.connection.spec.connector.clone();
        let server = self.config.server;
        let epoch = self.connection.epoch;
        let dial_permits = self.connection.dial_permits.clone();
        let filter = self.sessions.refresh_filter.clone();
        let id = self.next_request();
        self.spawn_internal_request(id, async move {
            let deadline = Instant::now() + ACTOR_CONNECT_TIMEOUT;
            let result = async {
                let client = Self::dial(dial_permits, connector, server, epoch, deadline).await?;
                let info = match tokio::time::timeout(
                    deadline.saturating_duration_since(Instant::now()),
                    client.info(),
                )
                .await
                {
                    Ok(result) => result?,
                    Err(_) => {
                        return Err(BackendError::new(
                            ErrorKind::Timeout,
                            "connecting timed out while reading server info",
                        ));
                    }
                };
                // The reported rewind and goal models win over the policy's
                // own fields, so an adapter reporting either accessor directly
                // (and not via `prompt_policy`) is still published faithfully.
                let prompt_policy = client
                    .prompt_policy()
                    .with_rewind_model(client.rewind_model())
                    .with_goal_model(client.goal_model());
                let listing = fetch_sessions(client.as_ref(), server, deadline, &filter).await?;
                let events = match tokio::time::timeout(
                    deadline.saturating_duration_since(Instant::now()),
                    client.events(),
                )
                .await
                {
                    Ok(result) => result?,
                    Err(_) => {
                        return Err(BackendError::new(
                            ErrorKind::Timeout,
                            "connecting timed out while opening the event stream",
                        ));
                    }
                };
                Ok(Connected {
                    client,
                    events,
                    version: info.version,
                    prompt_policy,
                    sessions: listing.sessions,
                })
            }
            .await;
            Completion::Connected { epoch, result }
        });
    }

    /// Installs one finished connection sequence, or records its failure.
    pub(super) async fn complete_connected(
        &mut self,
        epoch: ConnectionEpoch,
        result: Result<Connected, BackendError>,
        inputs: &mut mpsc::Receiver<Input>,
    ) {
        if epoch != self.connection.epoch {
            return;
        }
        self.connection.connecting = false;
        let connected = match result {
            Ok(connected) => connected,
            Err(error) => {
                self.handle_connect_failure(&error);
                return;
            }
        };
        self.connection.version = Some(connected.version);
        self.connection.prompt_policy = connected.prompt_policy;
        for feature in harness_api::FEATURES {
            self.catalogs.capabilities.declare(
                feature,
                if connected.client.supports(feature) {
                    Support::Supported
                } else {
                    Support::Unsupported
                },
            );
        }

        let mut sessions = connected.sessions;
        for summary in &mut sessions {
            summary.binding = self
                .sessions
                .bindings
                .get(&summary.key)
                .copied()
                .unwrap_or(BindingRevision::INITIAL);
        }
        self.sessions.all = sessions;
        self.persist_sessions();

        self.spawn_pump(connected.events);
        self.connection.client = Some(connected.client);
        self.connection.status = ConnectionStatus::Ready;
        self.connection.reconnect_attempt = 0;
        self.connection.last_error = None;
        self.connection.inbox_error = None;

        // The connect path installs the catalog directly, so the bulk status
        // reads that follow a session-list completion run here too: the
        // running-session list seeds activity for every row, the job list
        // seeds background state, and the periodic refresh keeps both current.
        self.refresh_status();
        self.reconcile_compactions();
        if let Some(key) = self.sessions.active_key.clone() {
            self.load_session(key, inputs).await;
        }
        // A stream gap affects every resident conversation. Catch each one up
        // without changing the compatibility route selected by the frontend.
        let resident = self.conversation.resident_keys();
        for key in resident {
            // A session somebody subscribed to is read even when the catalog
            // does not list it, as subscribing on a live connection does.
            let wanted = self.publication.details.contains_key(&key)
                || self.sessions.all.iter().any(|summary| summary.key == key);
            if self.sessions.active_key.as_ref() == Some(&key) || !wanted {
                continue;
            }
            let binding = self.binding_for(&key);
            if let Some(view) = self.conversation.view_for_mut(&key) {
                view.epoch = self.connection.epoch;
                view.binding = binding;
            }
            self.request_history_tail(key);
        }
        // The session list is already authoritative here; a location-owned
        // form cannot be requested before its location is known.
        if let Some(client) = self.connection.client.clone() {
            self.spawn_location_pending(&client);
        }
        // Every cached location was marked unloaded when the epoch advanced;
        // read them all again, not only the active one.
        self.refresh_cached_catalogs();
        self.refresh_mcp();
        self.publish();
    }

    /// Dials off the actor. The connector contract says no network
    /// request, but a Unix-socket dial can still block on a full listen
    /// backlog and cannot be aborted mid-call, so it runs on a blocking
    /// thread under the connect deadline instead of freezing the actor.
    ///
    /// A dial that times out cannot be aborted, so the blocking call
    /// continues in a detached task holding one dial permit. At most
    /// [`MAX_CONCURRENT_DIALS`] dials (live or abandoned) exist at once;
    /// beyond that a dial fails fast with a timeout rather than spawning
    /// another potentially permanent blocking-pool thread. Connectors
    /// should still self-timeout; this bound only limits accumulation.
    async fn dial(
        dial_permits: Arc<tokio::sync::Semaphore>,
        connector: Arc<dyn harness_api::Connector>,
        server: identity::ServerId,
        epoch: identity::ConnectionEpoch,
        deadline: Instant,
    ) -> Result<Arc<dyn Connection>, BackendError> {
        let permit = try_acquire_dial_permit(&dial_permits)?;
        let dial = tokio::spawn(async move {
            let _permit = permit;
            tokio::task::spawn_blocking(move || connector.connect(server, epoch)).await
        });
        let remaining = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(remaining, dial).await {
            Ok(Ok(Ok(result))) => result,
            Ok(Ok(Err(join_error))) | Ok(Err(join_error)) => Err(BackendError::new(
                ErrorKind::Transport,
                format!("connector task failed: {join_error}"),
            )),
            Err(_) => Err(BackendError::new(
                ErrorKind::Timeout,
                "connecting timed out while dialing the server",
            )),
        }
    }

    fn handle_connect_failure(&mut self, error: &BackendError) {
        self.connection.status = match error.kind {
            ErrorKind::Unauthorized => ConnectionStatus::Unauthorized,
            // Only an explicit incompatibility is terminal: the
            // peer answered the handshake and refused the protocol
            // this build speaks, so redialling cannot change that
            // answer. A decode failure is not that signal: a server
            // still booting can answer with an error page this build
            // cannot parse, and that answer changes once it is up,
            // so decode failures stay on the reconnect path below.
            ErrorKind::Incompatible => ConnectionStatus::Incompatible,
            _ => ConnectionStatus::Offline,
        };
        self.connection.last_error = Some(error.message.clone());
        if matches!(self.connection.status, ConnectionStatus::Offline) {
            self.schedule_reconnect();
        }
        self.publish();
    }

    fn schedule_reconnect(&mut self) {
        if self.connection.reconnect_pending {
            return;
        }
        self.connection.reconnect_pending = true;
        self.connection.reconnect_attempt = self.connection.reconnect_attempt.saturating_add(1);
        let base = 500_u64.saturating_mul(1 << self.connection.reconnect_attempt.min(5));
        let jitter = u64::from(fastrand::u32(0..500));
        let delay = Duration::from_millis(base + jitter)
            .min(self.connection.spec.connector.longest_reconnect_wait());
        let inputs = self.inputs.clone();
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(inputs.send(Input::Reconnect).await);
        });
    }

    fn spawn_pump(&mut self, stream: Box<dyn EventSource>) {
        self.abort_pump();
        let inputs = self.inputs.clone();
        let epoch = self.connection.epoch;
        self.connection.pump = Some(tokio::spawn(async move {
            let mut stream = stream;
            loop {
                match stream.next().await {
                    Some(Ok(event)) => {
                        if inputs
                            .send(Input::Event {
                                epoch,
                                event: Box::new(event),
                            })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Some(Err(error)) => {
                        // The requester may have stopped waiting; a lost reply is not an error.
                        drop(inputs.send(Input::PumpError { epoch, error }).await);
                        break;
                    }
                    None => break,
                }
            }
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(inputs.send(Input::StreamEnded { epoch }).await);
        }));
    }

    fn abort_pump(&mut self) {
        if let Some(pump) = self.connection.pump.take() {
            pump.abort();
        }
    }

    /// Clears an error left by a failed inbox read once a later inbox
    /// read succeeds or the session's next turn starts. A different
    /// error still applies and stays on `last_error`.
    pub(super) fn clear_inbox_error(&mut self) -> bool {
        let cleared = self.connection.inbox_error.is_some()
            && self.connection.last_error == self.connection.inbox_error;
        self.connection.inbox_error = None;
        if cleared {
            self.connection.last_error = None;
        }
        cleared
    }

    pub(super) fn mark_offline(&mut self) {
        self.connection.status = ConnectionStatus::Offline;
        for summary in &self.sessions.all {
            if self.ledger.was_materialized(&summary.key) {
                self.ledger.mark_dirty(&summary.key);
            }
        }
        for key in self.conversation.resident_keys() {
            if let Some(view) = self.conversation.view_for_mut(&key) {
                view.store.end_live_streams();
                view.history_error =
                    Some("event stream disconnected; history needs reconciliation".into());
            }
        }
        self.abort_pump();
        self.abort_requests(AbortScope::KeepDurable);
        self.shell.polls.clear();
        self.shell.in_flight.clear();
        self.shell.watch.clear();
        self.connection.client = None;
        // A one-shot shell intent cannot target a run on a dead connection.
        self.clear_background_intent();
        self.interactions
            .store
            .mark_epoch_stale(self.connection.epoch);
        self.interactions
            .inboxes
            .abort_loading(self.connection.epoch);
        self.publish_inbox();
        self.schedule_reconnect();
    }
}

/// Most concurrent dials per supervisor, counting abandoned ones whose
/// blocking connector call has not returned yet.
pub(super) const MAX_CONCURRENT_DIALS: usize = 4;

/// Takes one dial permit, or fails fast when the abandoned-dial bound is
/// already reached.
fn try_acquire_dial_permit(
    permits: &Arc<tokio::sync::Semaphore>,
) -> Result<tokio::sync::OwnedSemaphorePermit, BackendError> {
    permits.clone().try_acquire_owned().map_err(|_| {
        BackendError::new(
            ErrorKind::Timeout,
            "too many dials already in progress; not dialing again",
        )
    })
}

#[cfg(test)]
mod tests {
    use super::{try_acquire_dial_permit, MAX_CONCURRENT_DIALS};

    #[test]
    fn the_dial_permit_bound_fails_fast_once_exhausted() {
        let permits = std::sync::Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_DIALS));
        let mut held = Vec::new();
        for _ in 0..MAX_CONCURRENT_DIALS {
            held.push(try_acquire_dial_permit(&permits).expect("permit within the bound"));
        }
        let refused = try_acquire_dial_permit(&permits)
            .expect_err("one more dial must be refused at the bound");
        assert_eq!(refused.kind, harness_api::ErrorKind::Timeout);
        drop(held.pop());
        assert!(
            try_acquire_dial_permit(&permits).is_ok(),
            "a returned permit allows dialing again"
        );
    }
}
