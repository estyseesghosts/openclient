//! Connection lifecycle: connect, reconnect scheduling and the event pump.

use super::{fetch_sessions, AbortScope, Actor, Input, ACTOR_CONNECT_TIMEOUT};
use crate::snapshot::ConnectionStatus;
use harness_api::BackendError;
use harness_api::Connection;
use harness_api::ErrorKind;
use harness_api::EventSource;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use tokio::sync::mpsc;

impl Actor {
    pub(super) async fn connect(&mut self, inputs: &mut mpsc::Receiver<Input>) {
        self.connection.status = ConnectionStatus::Connecting;
        self.connection.prompt_policy = harness_api::PromptPolicy::default();
        for summary in &self.sessions.all {
            if self.ledger.was_materialized(&summary.key) {
                self.ledger.mark_dirty(&summary.key);
            }
        }
        for key in self.conversation.resident_keys() {
            if let Some(view) = self.conversation.view_for_mut(&key) {
                view.history_error =
                    Some("connection changed; history needs reconciliation".into());
            }
        }
        self.publish();
        self.abort_pump();
        self.abort_requests(AbortScope::KeepDurable);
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

        // The whole inline sequence shares one deadline: a slow server may
        // spend its per-call bound once, not once per step.
        let deadline = Instant::now() + ACTOR_CONNECT_TIMEOUT;
        let connector = self.connection.spec.connector.clone();
        let server = self.config.server;
        let epoch = self.connection.epoch;
        let client = match Self::dial(connector, server, epoch, deadline).await {
            Ok(client) => client,
            Err(error) => {
                // Surface the connector's real failure (for an
                // Amaretto profile, the dial error naming its socket)
                // and let its kind decide terminal vs. retry:
                // handle_connect_failure maps unauthorized and
                // incompatible failures to terminal statuses and
                // schedules reconnect-with-backoff for the rest.
                self.handle_connect_failure(&error);
                return;
            }
        };

        let info = match tokio::time::timeout(
            deadline.saturating_duration_since(Instant::now()),
            client.info(),
        )
        .await
        {
            Ok(Ok(info)) => info,
            Ok(Err(error)) => {
                self.handle_connect_failure(&error);
                return;
            }
            Err(_) => {
                let error = BackendError::new(
                    ErrorKind::Timeout,
                    "connecting timed out while reading server info",
                );
                self.handle_connect_failure(&error);
                return;
            }
        };
        self.connection.version = Some(info.version.clone());
        // The reported rewind and goal models win over the policy's own
        // fields, so an adapter reporting either accessor directly (and
        // not via `prompt_policy`) is still published faithfully.
        self.connection.prompt_policy = client
            .prompt_policy()
            .with_rewind_model(client.rewind_model())
            .with_goal_model(client.goal_model());
        for feature in harness_api::FEATURES {
            self.catalogs
                .capabilities
                .declare(feature, client.supports(feature));
        }

        match fetch_sessions(client.as_ref(), self.config.server, deadline).await {
            Ok(listing) => {
                let mut sessions = listing.sessions;
                for summary in &mut sessions {
                    summary.binding = self
                        .sessions
                        .bindings
                        .get(&summary.key)
                        .copied()
                        .unwrap_or(BindingRevision::INITIAL);
                }
                self.sessions.all = sessions;
            }
            Err(error) => {
                self.handle_connect_failure(&error);
                return;
            }
        }
        self.persist_sessions().await;

        let events = match tokio::time::timeout(
            deadline.saturating_duration_since(Instant::now()),
            client.events(),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(BackendError::new(
                ErrorKind::Timeout,
                "connecting timed out while opening the event stream",
            )),
        };
        match events {
            Ok(stream) => {
                self.spawn_pump(stream);
                self.connection.client = Some(client);
                self.connection.status = ConnectionStatus::Ready;
                self.connection.reconnect_attempt = 0;
                self.connection.last_error = None;
            }
            Err(error) => {
                self.handle_connect_failure(&error);
                return;
            }
        }

        self.reconcile_compactions();
        if let Some(key) = self.sessions.active_key.clone() {
            self.load_session(key, inputs).await;
        }
        // A stream gap affects every resident conversation. Catch each one up
        // without changing the compatibility route selected by the frontend.
        let resident = self.conversation.resident_keys();
        for key in resident {
            if self.sessions.active_key.as_ref() == Some(&key)
                || !self.sessions.all.iter().any(|summary| summary.key == key)
            {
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
            self.spawn_location_pending(client);
        }
        self.refresh_mcp();
        self.publish();
    }

    /// Dials off the actor. The connector contract says no network
    /// request, but a Unix-socket dial can still block on a full listen
    /// backlog and cannot be aborted mid-call, so it runs on a blocking
    /// thread under the connect deadline instead of freezing the actor.
    async fn dial(
        connector: Arc<dyn harness_api::Connector>,
        server: identity::ServerId,
        epoch: identity::ConnectionEpoch,
        deadline: Instant,
    ) -> Result<Arc<dyn Connection>, BackendError> {
        let dial = tokio::task::spawn_blocking(move || connector.connect(server, epoch));
        let remaining = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(remaining, dial).await {
            Ok(Ok(result)) => result,
            Ok(Err(join_error)) => Err(BackendError::new(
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
        let delay = Duration::from_millis((base + jitter).min(10_000));
        let inputs = self.inputs.clone();
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let _ = inputs.send(Input::Reconnect).await;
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
                        let _ = inputs.send(Input::PumpError { epoch, error }).await;
                        break;
                    }
                    None => break,
                }
            }
            let _ = inputs.send(Input::StreamEnded { epoch }).await;
        }));
    }

    fn abort_pump(&mut self) {
        if let Some(pump) = self.connection.pump.take() {
            pump.abort();
        }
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
