//! Actor execution loop, command dispatch and completion routing.

use super::requests::CompletionKind;
use super::{
    AbortScope, ActionBlock, Actor, CatalogState, ChildWatch, Completion, ConnectionState,
    ConversationState, HistoryOutcome, InboxStates, Input, InteractionState, PublicationState,
    RequestClass, RequestCounters, RequestId, RequestState, SessionCatalog, SessionLedger,
    SessionMutationKind, ShellState, ShellTransitionWatch, SupervisorConfig, TrackedCompletion,
    TrackedHandle,
};
use crate::commands::CommandOutcome;
use crate::commands::ServerCommand;
use crate::export::ReasoningInclusion;
use crate::snapshot::Capabilities;
use crate::snapshot::ConnectionStatus;
use crate::snapshot::PendingReadStatus;
use crate::snapshot::Proof;
use crate::snapshot::ServerSnapshot;
use ::interactions::InteractionStore;
use harness_api::BackendError;
use harness_api::Connection;
use harness_api::PermissionRequest;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::MessageKey;
use identity::OperationTarget;
use identity::SessionKey;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use tokio::sync::mpsc;
use tokio::sync::watch;
use tracing::debug;

impl Actor {
    pub(super) fn new(
        config: SupervisorConfig,
        updates: watch::Sender<Arc<ServerSnapshot>>,
        inputs: mpsc::Sender<Input>,
        completions: mpsc::Sender<TrackedCompletion>,
        advisories: mpsc::Sender<TrackedCompletion>,
        counters: Arc<RequestCounters>,
    ) -> Self {
        let active_key = config
            .initial_session
            .clone()
            .filter(|key| key.server() == config.server);
        let connection = config.connection.clone();
        Self {
            storage: config.storage.clone(),
            config,
            inputs,
            deferred_inputs: VecDeque::new(),
            waiting_commands: VecDeque::new(),
            connection: ConnectionState {
                spec: connection,
                epoch: ConnectionEpoch::INITIAL,
                status: ConnectionStatus::Connecting,
                version: None,
                prompt_policy: harness_api::PromptPolicy::default(),
                server_now_ms: 0,
                client: None,
                pump: None,
                reconnect_pending: false,
                connecting: false,
                reconnect_attempt: 0,
                last_error: None,
                inbox_error: None,
                dial_permits: Arc::new(tokio::sync::Semaphore::new(
                    super::connection::MAX_CONCURRENT_DIALS,
                )),
                diagnostics: VecDeque::new(),
                diagnosed_kinds: std::collections::HashSet::new(),
            },
            requests: RequestState {
                completions,
                advisories,
                budget: counters.budget.clone(),
                urgent_budget: counters.urgent_budget.clone(),
                scenario_budget: counters.scenario_budget.clone(),
                urgent_queue: counters.urgent_queue.clone(),
                scenario_queue: counters.scenario_queue.clone(),
                in_flight: HashMap::new(),
                request_seq: 0,
                request_seq_exhausted: false,
                history_tails: HashMap::new(),
                history_older: HashMap::new(),
                history_dirty: std::collections::HashSet::new(),
                history_retry_attempts: HashMap::new(),
                message_reads: HashMap::new(),
                message_reads_dirty: std::collections::HashSet::new(),
                counters,
            },
            sessions: SessionCatalog {
                all: Vec::new(),
                shared: Arc::from(Vec::new()),
                active_key,
                binding: BindingRevision::INITIAL,
                bindings: HashMap::new(),
                generation: 0,
                observations: HashMap::new(),
                usage_observed_ms: HashMap::new(),
                refresh_pending: false,
                refresh_request: None,
                refresh_again: false,
                refresh_filter: harness_api::SessionFilter::default(),
            },
            catalogs: CatalogState {
                models: Arc::from(Vec::new()),
                models_shared: Arc::from(Vec::new()),
                agents: Arc::from(Vec::new()),
                agents_shared: Arc::from(Vec::new()),
                commands: Arc::from(Vec::new()),
                commands_shared: Arc::from(Vec::new()),
                mcp_servers: Arc::from(Vec::new()),
                mcp_shared: Arc::from(Vec::new()),
                locations: super::location_catalogs::LocationCatalogs::default(),
                locations_shared: Arc::from(Vec::new()),
                refresh_budget: Arc::new(tokio::sync::Semaphore::new(
                    super::config::MAX_CONCURRENT_CATALOG_REFRESHES,
                )),
                capabilities: Capabilities::default(),
            },
            interactions: InteractionState {
                store: InteractionStore::new(),
                inboxes: InboxStates::default(),
                inbox: Arc::from(Vec::new()),
                permissions: Arc::from(Vec::new()),
                live_changes: 0,
                pending_reads: HashMap::new(),
                forms: Arc::from(Vec::new()),
                location_forms: Arc::from(Vec::new()),
                location_forms_requested: std::collections::BTreeMap::new(),
                location_forms_missing: std::collections::BTreeSet::new(),
                answering: HashMap::new(),
            },
            conversation: ConversationState::new(),
            ledger: SessionLedger::default(),
            compactions: Default::default(),
            goals: Default::default(),
            jobs: Default::default(),
            reverts: Default::default(),
            queues: Default::default(),
            turn_work: Default::default(),
            live: Default::default(),
            shell: ShellState {
                watch: HashMap::new(),
                polls: HashMap::new(),
                in_flight: HashMap::new(),
                views: Vec::new(),
                views_shared: Arc::from(Vec::new()),
                background_next: None,
                transitions: ShellTransitionWatch::default(),
            },
            publication: PublicationState {
                transcript_revision: 0,
                sessions_revision: 0,
                resources_revision: 0,
                interactions_revision: 0,
                inbox_revision: 0,
                catalog_revision: 0,
                connection_revision: 0,
                shell_output_revision: 0,
                live_revision: 0,
                diagnostics_revision: 0,
                last_live: None,
                last_interaction_revision: 0,
                publication_revision: 0,
                last_connection: None,
                published_items: None,
                resources_shared: Arc::from(Vec::new()),
                child_activity: Arc::from(std::collections::BTreeMap::new()),
                published_signature: None,
                updates,
                details: HashMap::new(),
            },
            children: ChildWatch::default(),
        }
    }

    pub(super) async fn run(
        mut self,
        mut commands: mpsc::Receiver<ServerCommand>,
        mut inputs: mpsc::Receiver<Input>,
        mut completions: mpsc::Receiver<TrackedCompletion>,
        mut advisories: mpsc::Receiver<TrackedCompletion>,
    ) {
        self.connect();
        let mut shell_tick = tokio::time::interval(Duration::from_millis(250));
        shell_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            // Inputs that arrived while a request was in flight are processed
            // before the next command, never dropped.
            while let Some(input) = self.deferred_inputs.pop_front() {
                self.handle_input(input, &mut inputs).await;
            }
            if !self.connection.connecting {
                if let Some(command) = self.waiting_commands.pop_front() {
                    if !self.handle_command(command, &mut inputs).await {
                        break;
                    }
                    continue;
                }
            }
            tokio::select! {
                command = commands.recv() => {
                    let Some(command) = command else {
                        break;
                    };
                    if self.must_wait_for_connection(&command) {
                        self.waiting_commands.push_back(command);
                        continue;
                    }
                    if !self.handle_command(command, &mut inputs).await {
                        break;
                    }
                }
                input = inputs.recv() => {
                    let Some(input) = input else {
                        break;
                    };
                    self.handle_input(input, &mut inputs).await;
                }
                completion = completions.recv() => {
                    let Some(completion) = completion else {
                        break;
                    };
                    self.requests
                        .counters
                        .completion_depth
                        .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                    self.handle_completion(completion, &mut inputs).await;
                }
                advisory = advisories.recv() => {
                    let Some(advisory) = advisory else {
                        break;
                    };
                    self.requests
                        .counters
                        .completion_depth
                        .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                    self.handle_completion(advisory, &mut inputs).await;
                }
                _ = shell_tick.tick() => {
                    self.reap_finished_requests();
                    self.reap_detail_subscriptions();
                    self.poll_shells();
                    self.status_tick();
                }
            }
        }
        // Settle completions that are already queued (and workers blocked
        // queueing theirs) with their typed outcomes instead of dropping
        // them: a dropped oneshot reads as `SupervisorStopped` to callers
        // that were promised the typed `Unknown`.
        self.drain_completions(&mut completions, &mut advisories, &mut inputs)
            .await;
        self.abort_requests(AbortScope::All);
        if let Some(pump) = self.connection.pump.take() {
            pump.abort();
        }
        self.connection.status = ConnectionStatus::Stopped;
        self.publish();
    }

    /// Whether a finished worker is blocked queueing its completion into a
    /// full channel. Such a worker has already taken its caller's sender,
    /// so aborting it would drop the typed outcome and read as stopped.
    pub(super) fn has_blocked_completion(&self) -> bool {
        self.requests
            .in_flight
            .values()
            .any(|tracked| tracked.settled.load(std::sync::atomic::Ordering::Acquire))
    }

    /// Handles every completion already queued at exit, waiting within a
    /// bounded budget for workers blocked on a full completion channel to
    /// enqueue theirs. Receiving frees a slot, so a blocked worker enqueues
    /// promptly once scheduled; the budget only bounds a pathological
    /// channel. Workers still running at the deadline are aborted next,
    /// while their settlement guard is still armed.
    async fn drain_completions(
        &mut self,
        completions: &mut mpsc::Receiver<TrackedCompletion>,
        advisories: &mut mpsc::Receiver<TrackedCompletion>,
        inputs: &mut mpsc::Receiver<Input>,
    ) {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let mut drained = false;
            while let Ok(tracked) = completions.try_recv() {
                drained = true;
                self.requests
                    .counters
                    .completion_depth
                    .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                self.handle_completion(tracked, inputs).await;
            }
            while let Ok(tracked) = advisories.try_recv() {
                drained = true;
                self.requests
                    .counters
                    .completion_depth
                    .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                self.handle_completion(tracked, inputs).await;
            }
            if drained {
                continue;
            }
            if !self.has_blocked_completion() {
                return;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return;
            }
            let next = tokio::time::timeout(remaining, async {
                tokio::select! {
                    tracked = completions.recv() => tracked,
                    tracked = advisories.recv() => tracked,
                }
            })
            .await;
            match next {
                Ok(Some(tracked)) => {
                    self.requests
                        .counters
                        .completion_depth
                        .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                    self.handle_completion(tracked, inputs).await;
                }
                // A closed channel means no worker can enqueue; a timeout
                // means the bounded budget is spent.
                _ => return,
            }
        }
    }

    pub(super) fn next_request(&mut self) -> RequestId {
        let id = RequestId(self.requests.request_seq);
        match self.requests.request_seq.checked_add(1) {
            Some(next) => self.requests.request_seq = next,
            None => self.requests.request_seq_exhausted = true,
        }
        id
    }

    /// Whether request ids are exhausted; new targeted work is refused
    /// rather than reusing an id and overwriting its reservation.
    pub(super) fn requests_exhausted(&self) -> bool {
        self.requests.request_seq_exhausted
    }

    /// Admits one urgent operation into the bounded local urgent queue.
    ///
    /// A `None` means the queue is full; the caller sends a typed local
    /// overload and nothing reaches the wire.
    pub(super) fn admit_urgent(&mut self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        let queue = self.requests.urgent_queue.clone();
        match queue.try_acquire_owned() {
            Ok(slot) => Some(slot),
            Err(_) => {
                self.requests
                    .counters
                    .local_overloads
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                None
            }
        }
    }

    /// Admits one scenario operation into the bounded local scenario queue.
    pub(super) fn admit_scenario(&mut self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        let queue = self.requests.scenario_queue.clone();
        match queue.try_acquire_owned() {
            Ok(slot) => Some(slot),
            Err(_) => {
                self.requests
                    .counters
                    .local_overloads
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                None
            }
        }
    }

    pub(super) fn spawn_urgent_request<F>(
        &mut self,
        id: RequestId,
        slot: tokio::sync::OwnedSemaphorePermit,
        future: F,
    ) where
        F: std::future::Future<Output = Completion> + Send + 'static,
    {
        self.spawn_request_in(id, RequestClass::Urgent, false, Some(slot), future);
    }

    pub(super) fn spawn_scenario_request<F>(
        &mut self,
        id: RequestId,
        slot: tokio::sync::OwnedSemaphorePermit,
        future: F,
    ) where
        F: std::future::Future<Output = Completion> + Send + 'static,
    {
        self.spawn_request_in(id, RequestClass::Scenario, false, Some(slot), future);
    }

    /// Spawns a scenario request whose completed result stays meaningful after
    /// its connection is replaced. The caller still receives a typed outcome;
    /// the completion handler decides whether that outcome may mutate state.
    pub(super) fn spawn_durable_scenario_request<F>(
        &mut self,
        id: RequestId,
        slot: tokio::sync::OwnedSemaphorePermit,
        future: F,
    ) where
        F: std::future::Future<Output = Completion> + Send + 'static,
    {
        self.spawn_request_in(id, RequestClass::Scenario, true, Some(slot), future);
    }

    /// Spawns a read that shares the per-server bulk network budget.
    ///
    /// The permit covers only the network future; it is released before the
    /// completion is queued, so a full advisory queue cannot hold a permit.
    pub(super) fn spawn_bulk_request<F>(&mut self, id: RequestId, future: F)
    where
        F: std::future::Future<Output = Completion> + Send + 'static,
    {
        self.spawn_request_in(id, RequestClass::Bulk, false, None, future);
    }

    /// Spawns internal work that owns no network permit.
    pub(super) fn spawn_internal_request<F>(&mut self, id: RequestId, future: F)
    where
        F: std::future::Future<Output = Completion> + Send + 'static,
    {
        self.spawn_request_in(id, RequestClass::Internal, false, None, future);
    }

    fn spawn_request_in<F>(
        &mut self,
        id: RequestId,
        class: RequestClass,
        durable: bool,
        slot: Option<tokio::sync::OwnedSemaphorePermit>,
        future: F,
    ) where
        F: std::future::Future<Output = Completion> + Send + 'static,
    {
        let completions = self.requests.completions.clone();
        let advisories = self.requests.advisories.clone();
        let counters = self.requests.counters.clone();
        let bulk_budget = self.requests.budget.clone();
        let urgent_budget = self.requests.urgent_budget.clone();
        let scenario_budget = self.requests.scenario_budget.clone();
        let settled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let task_settled = settled.clone();
        let handle = tokio::spawn(async move {
            let completion = if class == RequestClass::Bulk {
                // Released on acquire, or by drop when this task is aborted
                // while waiting and the acquire future never returns.
                let mut waiting = super::requests::WaitingGuard::new(counters.clone());
                let permit = bulk_budget.acquire().await;
                waiting.release();
                let Ok(permit) = permit else {
                    return;
                };
                let completion = future.await;
                drop(permit);
                completion
            } else if class == RequestClass::Internal {
                future.await
            } else {
                let budget = if class == RequestClass::Urgent {
                    urgent_budget
                } else {
                    scenario_budget
                };
                let permit = budget.acquire().await;
                // The local queue slot is held only while this task waits for
                // the class pool. Dropping the task also releases it.
                drop(slot);
                let Ok(permit) = permit else {
                    return;
                };
                let completion = future.await;
                drop(permit);
                completion
            };
            task_settled.store(true, std::sync::atomic::Ordering::Release);
            let tracked = TrackedCompletion {
                id,
                ready_at: Instant::now(),
                completion,
            };
            let advisory = tracked.completion.is_advisory();
            let sender = if advisory { &advisories } else { &completions };
            super::requests::queue_completion(
                sender,
                tracked,
                if advisory {
                    CompletionKind::Advisory
                } else {
                    CompletionKind::Authoritative
                },
                &counters,
            )
            .await;
        });
        self.requests.in_flight.insert(
            id,
            TrackedHandle {
                handle,
                settled,
                durable,
            },
        );
        self.requests
            .counters
            .issued
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.requests
            .counters
            .in_flight
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Removes one tracking entry and accounts for the retirement.
    ///
    /// Removing the `JoinHandle` never cancels a task: dropping the handle
    /// detaches it, and a detached task is exactly what an already-finished
    /// completion needs. Explicit cancellation always aborts before dropping.
    pub(super) fn retire_request(&mut self, id: RequestId) -> bool {
        let Some(tracked) = self.requests.in_flight.remove(&id) else {
            return false;
        };
        drop(tracked.handle);
        self.requests
            .counters
            .in_flight
            .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        self.requests
            .counters
            .retired
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        true
    }

    /// Drops finished handles whose completion may still be queued.
    ///
    /// A panicked or externally-aborted task never sends a completion. Running
    /// this on the supervisor's own tick bounds that leak instead of retaining
    /// the entry until reconnection or shutdown. A finished *history* task that
    /// did not settle clears the reservation so older history is not blocked
    /// forever by a panic.
    pub(super) fn reap_finished_requests(&mut self) {
        let finished: Vec<(RequestId, bool)> = self
            .requests
            .in_flight
            .iter()
            .filter(|(_, tracked)| tracked.handle.is_finished())
            .map(|(id, tracked)| {
                (
                    *id,
                    tracked.settled.load(std::sync::atomic::Ordering::Acquire),
                )
            })
            .collect();
        for (id, settled) in finished {
            if !settled {
                self.requests
                    .history_tails
                    .retain(|_, request| *request != id);
                let failed_older: Vec<SessionKey> = self
                    .requests
                    .history_older
                    .iter()
                    .filter_map(|(session, flight)| {
                        (flight.request == id).then_some(session.clone())
                    })
                    .collect();
                for session in failed_older {
                    if let Some(flight) = self.requests.history_older.remove(&session) {
                        if let Some(completion) = flight.completion {
                            // The requester may have stopped waiting; a lost reply is not an error.
                            drop(completion.send(HistoryOutcome::Unavailable {
                                reason: "the older history request failed before completion".into(),
                            }));
                        }
                        for waiter in flight.waiters {
                            // The requester may have stopped waiting; a lost reply is not an error.
                            drop(waiter.send(HistoryOutcome::Unavailable {
                                reason: "the older history request failed before completion".into(),
                            }));
                        }
                    }
                }
                if self.clear_dead_request(id) {
                    self.publish();
                }
            }
            self.retire_request(id);
        }
    }

    /// Clears every per-request reservation owned by a task that died
    /// without settling (a panicked adapter task), by request identity.
    ///
    /// Each structure records the request that claimed its slot, so only
    /// the dead task's entries are touched: a live sibling's reservation
    /// survives and its completion still applies. Returns whether anything
    /// was cleared.
    pub(super) fn clear_dead_request(&mut self, id: RequestId) -> bool {
        let mut cleared = false;
        // Shell polls in flight for this request.
        let shell_keys: Vec<(SessionKey, String)> = self
            .shell
            .in_flight
            .iter()
            .filter_map(|(key, request)| (*request == id).then_some(key.clone()))
            .collect();
        for key in &shell_keys {
            self.shell.in_flight.remove(key);
        }
        cleared |= !shell_keys.is_empty();
        // Job reads, inbox loads, catalog reads, goal mutations and
        // compaction requests claimed by this request.
        self.jobs.in_flight.retain(|_, request| *request != id);
        if self.jobs.running_in_flight == Some(id) {
            self.jobs.running_in_flight = None;
        }
        if self.jobs.all_jobs_in_flight == Some(id) {
            self.jobs.all_jobs_in_flight = None;
        }
        cleared |= self.interactions.inboxes.reap_request(id);
        cleared |= self.catalogs.locations.reap_request(id);
        cleared |= self.goals.reap_request(id);
        cleared |= self.compactions.reap_request(id);
        // A queue dispatch that died is no longer sending or holding its turn.
        cleared |= self.queues.reap_request(id);
        // Interaction replies: release the store's `answering` reservation.
        if let Some(answering) = self.interactions.answering.remove(&id) {
            match answering {
                super::AnsweringRequest::Permission(key, generation) => {
                    self.interactions
                        .store
                        .permission_answer_failed_if(&key, generation);
                }
                super::AnsweringRequest::Form(key, generation) => {
                    self.interactions
                        .store
                        .form_answer_failed_if(&key, generation);
                }
                super::AnsweringRequest::LocationForm(key, generation) => {
                    self.interactions
                        .store
                        .location_form_answer_failed_if(&key, generation);
                }
            }
            cleared = true;
        }
        // Pending-interaction reads and location-form reads in flight.
        for reads in self.interactions.pending_reads.values_mut() {
            if reads.in_flight == Some(id) {
                reads.in_flight = None;
                reads.again = false;
                cleared = true;
            }
        }
        let locations_before = self.interactions.location_forms_requested.len();
        self.interactions
            .location_forms_requested
            .retain(|_, request| *request != id);
        cleared |= self.interactions.location_forms_requested.len() != locations_before;
        // An in-flight revert whose task died becomes `Unknown`, never a
        // permanent refusal.
        cleared |= self
            .reverts
            .reap_request(id, "the revert step failed before its result was known");
        // A session-list task that died owns the pending-refresh flag; clear
        // it by identity and honor one latched follow-up with a fresh task.
        if self.reap_dead_refresh(id) {
            cleared = true;
            if std::mem::take(&mut self.sessions.refresh_again) {
                self.refresh_sessions();
            }
        }
        cleared
    }

    pub(super) fn abort_requests(&mut self, scope: AbortScope) {
        let keep: Vec<RequestId> = if scope == AbortScope::KeepDurable {
            self.requests
                .in_flight
                .iter()
                .filter(|(_, tracked)| tracked.durable)
                .map(|(id, _)| *id)
                .collect()
        } else {
            Vec::new()
        };
        let mut aborted = 0usize;
        for (id, tracked) in &self.requests.in_flight {
            if keep.contains(id) {
                continue;
            }
            tracked.handle.abort();
            aborted = aborted.saturating_add(1);
        }
        self.requests.in_flight.retain(|id, _| keep.contains(id));
        // Bulk tasks aborted while waiting release their waiting count when
        // their WaitingGuard drops with the cancelled future; durable
        // requests are control work and never hold a bulk permit. No reset
        // here: a stale reset would race those guards and new waits.
        self.requests
            .counters
            .in_flight
            .fetch_sub(aborted, std::sync::atomic::Ordering::Relaxed);
        self.requests
            .counters
            .retired
            .fetch_add(aborted as u64, std::sync::atomic::Ordering::Relaxed);
        self.requests.history_tails.clear();
        self.requests.message_reads.clear();
        self.requests.message_reads_dirty.clear();
        let older = std::mem::take(&mut self.requests.history_older);
        for flight in older.into_values() {
            if let Some(completion) = flight.completion {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(HistoryOutcome::Unavailable {
                    reason: "connection changed while loading older history".into(),
                }));
            }
            for waiter in flight.waiters {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(waiter.send(HistoryOutcome::Unavailable {
                    reason: "connection changed while loading older history".into(),
                }));
            }
        }
        self.requests.history_dirty.clear();
        self.requests.history_retry_attempts.clear();
        // Aborted tasks never deliver completions, so state that only a
        // completion could clear must be cleared here: an in-flight revert
        // becomes `Unknown` instead of wedging the session, and a location
        // whose form list was being read may be asked again.
        self.reverts
            .abort_in_flight("connection changed before the revert step was known");
        self.interactions.location_forms_requested.clear();
        self.interactions.location_forms_missing.clear();
        for reads in self.interactions.pending_reads.values_mut() {
            reads.in_flight = None;
            reads.again = false;
        }
        self.reset_catalog_refresh();
    }

    pub(super) fn abort_history(&mut self, session: &SessionKey) {
        let mut request_ids = Vec::new();
        if let Some(id) = self.requests.history_tails.remove(session) {
            request_ids.push(id);
        }
        if let Some(flight) = self.requests.history_older.remove(session) {
            request_ids.push(flight.request);
            if let Some(completion) = flight.completion {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(HistoryOutcome::Unavailable {
                    reason: "session changed while loading older history".into(),
                }));
            }
            for waiter in flight.waiters {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(waiter.send(HistoryOutcome::Unavailable {
                    reason: "session changed while loading older history".into(),
                }));
            }
        }
        self.requests.history_dirty.remove(session);
        self.requests.history_retry_attempts.remove(session);
        let stale_messages: Vec<MessageKey> = self
            .requests
            .message_reads
            .keys()
            .filter(|key| key.session() == session)
            .cloned()
            .collect();
        for key in stale_messages {
            if let Some(id) = self.requests.message_reads.remove(&key) {
                request_ids.push(id);
            }
        }
        self.requests
            .message_reads_dirty
            .retain(|key| key.session() != session);
        for id in request_ids {
            if let Some(tracked) = self.requests.in_flight.remove(&id) {
                tracked.handle.abort();
                self.requests
                    .counters
                    .in_flight
                    .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                self.requests
                    .counters
                    .retired
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }

    /// Whether a command needs the server and a connection attempt is still
    /// running. Such a command runs when the attempt settles, so it is refused
    /// only if the server really is out of reach.
    ///
    /// Opening and subscribing to a session work without a server and are read
    /// again once it connects. Past the bound a command runs, and is refused,
    /// at once: the wait must not hold back a shutdown.
    fn must_wait_for_connection(&self, command: &ServerCommand) -> bool {
        self.connection.connecting
            && self.waiting_commands.len() < super::config::MAX_WAITING_COMMANDS
            && !matches!(
                command,
                ServerCommand::Shutdown
                    | ServerCommand::ReplaceConnection { .. }
                    | ServerCommand::OpenSession(_)
                    | ServerCommand::SubscribeSession { .. }
            )
    }

    pub(super) async fn handle_command(
        &mut self,
        command: ServerCommand,
        inputs: &mut mpsc::Receiver<Input>,
    ) -> bool {
        match command {
            ServerCommand::Shutdown => return false,
            ServerCommand::ReplaceConnection { spec } => {
                self.connection.spec = spec;
                self.connect();
            }
            ServerCommand::ReloadService { completion } => {
                self.service_operation(harness_api::ServiceOperation::Reload, completion);
            }
            ServerCommand::RestartService { completion } => {
                self.service_operation(harness_api::ServiceOperation::Restart, completion);
            }
            ServerCommand::Refresh { filter } => {
                self.sessions.refresh_filter = filter;
                self.refresh(inputs).await;
            }
            ServerCommand::OpenSession(key) => {
                if key.server() != self.config.server {
                    self.connection.last_error =
                        Some("refused a session belonging to another server".into());
                    self.publish();
                } else {
                    self.load_session(key, inputs).await;
                }
            }
            ServerCommand::SubscribeSession {
                session,
                completion,
            } => {
                let result = self.subscribe_session_view(session);
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(result));
            }
            ServerCommand::WatchChildren { parent, enabled } => {
                self.set_child_watch(parent, enabled);
                self.publish();
            }
            ServerCommand::CreateSession {
                agent,
                expected_connection,
                directory,
                model,
                policy,
                title,
                completion,
            } => self.create_session(
                expected_connection,
                directory,
                (model, agent),
                policy,
                title,
                completion,
            ),
            ServerCommand::SendPrompt {
                target,
                draft,
                completion,
            } => {
                self.send_prompt(target, draft, completion);
            }
            ServerCommand::MarkViewed {
                target,
                idle,
                completion,
            } => self.mark_viewed(target, idle, completion),
            ServerCommand::CancelJob {
                target,
                job_id,
                completion,
            } => self.cancel_job(target, job_id, completion),
            ServerCommand::SideQuestion {
                target,
                question,
                completion,
            } => self.side_question(target, &question, completion),
            ServerCommand::Interrupt { target } => self.interrupt(&target),
            ServerCommand::Queue {
                target,
                request,
                completion,
            } => self.queue_request(&target, request, completion),
            ServerCommand::RecallLocalQueue {
                target,
                draft_scope,
                id,
                revision,
                completion,
            } => self.recall_local_queue(&target, draft_scope, id, revision, completion),
            ServerCommand::LoadOlderHistory { target, completion } => {
                self.load_older(&target, completion);
            }
            ServerCommand::RefreshSessionHistory { target, completion } => {
                let result = self.refresh_session_history(&target);
                // The requester may have stopped waiting; a lost reply is not an error.
                // The requester may have stopped waiting; a lost reply is not an error.
                let _ = completion.send(result);
            }
            ServerCommand::InspectItem {
                target,
                item,
                completion,
            } => self.inspect_item(&target, &item, completion),
            ServerCommand::ReplyPermission {
                key,
                target,
                reply,
                completion,
            } => self.reply_permission(&key, &target, reply, completion),
            ServerCommand::ReplyForm {
                key,
                target,
                answer,
                completion,
            } => self.reply_form(&key, &target, answer, completion),
            ServerCommand::ReplyLocationForm {
                key,
                target,
                answer,
                completion,
            } => self.reply_location_form(&key, &target, answer, completion),
            ServerCommand::CancelLocationForm {
                key,
                target,
                completion,
            } => self.cancel_location_form(&key, &target, completion),
            ServerCommand::CancelForm {
                key,
                target,
                completion,
            } => self.cancel_form(&key, &target, completion),
            ServerCommand::FormGet { key, completion } => self.form_get(&key, completion),
            ServerCommand::LoadInbox { target, completion } => {
                self.load_inbox(&target, completion);
            }
            ServerCommand::UpdateInboxDelivery {
                target,
                inbox_id,
                delivery,
                completion,
            } => self.mutate_inbox(target, inbox_id, Some(delivery), completion),
            ServerCommand::CancelInbox {
                target,
                inbox_id,
                completion,
            } => self.mutate_inbox(target, inbox_id, None, completion),
            ServerCommand::SwitchAgent {
                target,
                agent,
                completion,
            } => self.switch_agent(target, agent, completion),
            ServerCommand::SessionAction {
                target,
                action,
                completion,
            } => self.session_action(target, action, completion),
            ServerCommand::SwitchModel {
                target,
                model,
                completion,
            } => self.switch_model(target, model, completion),
            ServerCommand::SessionDiff {
                target,
                from,
                to,
                context,
                completion,
            } => self.session_diff(&target, from, to, context, completion),
            ServerCommand::ReadShellOutput {
                target,
                shell_id,
                cursor,
                limit,
                completion,
            } => self.read_shell_output(&target, shell_id, cursor, limit, completion),
            ServerCommand::ExportSession {
                target,
                destination,
                format,
                include_reasoning,
                completion,
            } => self.export_session(
                &target,
                destination,
                format,
                if include_reasoning {
                    ReasoningInclusion::Include
                } else {
                    ReasoningInclusion::Omit
                },
                completion,
            ),
            ServerCommand::SessionStats { query, completion } => {
                self.session_stats(&query, completion);
            }
            ServerCommand::SessionLog {
                session,
                after,
                mode,
                completion,
            } => self.session_log(session, after, mode, completion),
            ServerCommand::ImportSession {
                export,
                location,
                completion,
            } => self.import_session(*export, location, completion),
            ServerCommand::ListShells {
                directory,
                completion,
            } => self.list_shells(directory, completion),
            ServerCommand::ReadShell {
                directory,
                shell_id,
                completion,
            } => self.read_shell(directory, shell_id, completion),
            ServerCommand::VcsRead {
                directory,
                request,
                completion,
            } => self.vcs_read(directory, request, completion),
            ServerCommand::PermissionRules {
                directory,
                completion,
            } => self.permission_rules(directory, completion),
            ServerCommand::LoadCatalogs { location } => {
                self.load_location_catalogs(location.as_str());
                self.publish();
            }
            ServerCommand::McpResources {
                directory,
                completion,
            } => self.mcp_resources(directory, completion),
            ServerCommand::AddMcpServer {
                directory,
                config,
                completion,
            } => self.mcp_change(directory, super::mcp::McpChange::Add(config), completion),
            ServerCommand::RemoveMcpServer {
                directory,
                name,
                completion,
            } => self.mcp_change(directory, super::mcp::McpChange::Remove(name), completion),
            ServerCommand::ConnectMcpServer {
                directory,
                name,
                completion,
            } => self.mcp_change(directory, super::mcp::McpChange::Connect(name), completion),
            ServerCommand::DisconnectMcpServer {
                directory,
                name,
                completion,
            } => self.mcp_change(
                directory,
                super::mcp::McpChange::Disconnect(name),
                completion,
            ),
            ServerCommand::SkillFile {
                directory,
                skill,
                path,
                max_bytes,
                completion,
            } => self.skill_file(directory, skill, path, max_bytes, completion),
            ServerCommand::ActivateSkill {
                target,
                skill,
                resume,
                completion,
            } => self.activate_skill(target, skill, resume, completion),
            ServerCommand::SetSkillEnabled {
                directory,
                selector,
                enabled,
                completion,
            } => self.set_skill_enabled(directory, selector, enabled, completion),
            ServerCommand::SetSkillExtraRoots {
                directory,
                roots,
                completion,
            } => self.set_skill_extra_roots(directory, roots, completion),
            ServerCommand::SessionParent {
                session,
                completion,
            } => self.session_parent(session, completion),
            ServerCommand::ListChildren {
                parent,
                filter,
                completion,
            } => self.list_children(parent, filter, None, completion),
            ServerCommand::ListChildrenAt {
                target,
                filter,
                completion,
            } => self.list_children(target.session().clone(), filter, Some(target), completion),
            ServerCommand::InterruptChild { target, completion } => {
                self.interrupt_child(&target, completion)
            }
            ServerCommand::RenameSession {
                target,
                title,
                completion,
            } => self.session_mutation(
                target,
                SessionMutationKind::Rename,
                completion,
                Some(title),
                None,
            ),
            ServerCommand::ArchiveSession {
                target,
                archived,
                completion,
            } => self.session_mutation(
                target,
                SessionMutationKind::Archive,
                completion,
                None,
                Some(archived),
            ),
            ServerCommand::DeleteSession { target, completion } => {
                self.session_mutation(target, SessionMutationKind::Delete, completion, None, None)
            }
            ServerCommand::RevertHistory {
                target,
                before,
                completion,
            } => self.revert_history(target, before, completion),
            ServerCommand::UsageLimits {
                directory,
                completion,
            } => self.usage_limits(directory, completion),
            ServerCommand::PermissionPolicy {
                directory,
                completion,
            } => self.permission_policy(directory, completion),
            ServerCommand::ForkSession {
                target,
                before,
                completion,
            } => self.fork_session(target, before, completion),
            ServerCommand::MoveSession {
                target,
                destination,
                completion,
            } => self.move_session(target, destination, completion),
            ServerCommand::BackgroundTools { target, completion } => {
                self.background_tools(target, completion)
            }
            ServerCommand::Compact { target, completion } => self.compact(target, completion),
            ServerCommand::ChangeNativeGoal {
                target,
                action,
                completion,
            } => self.change_native_goal(target, action, completion),
            ServerCommand::StartNativeReview {
                target,
                changes,
                completion,
            } => self.start_native_review(target, changes, completion),
            ServerCommand::DefaultModel {
                directory,
                completion,
            } => self.default_model(directory, completion),
            ServerCommand::RemoveShell {
                target,
                shell_id,
                completion,
            } => self.remove_shell(&target, shell_id, completion),
            ServerCommand::FindFiles {
                directory,
                query,
                completion,
            } => self.find_files(directory, query, completion),
            ServerCommand::ListFiles {
                directory,
                path,
                completion,
            } => self.list_files(directory, path, completion),
            ServerCommand::ReadFile {
                directory,
                path,
                max_bytes,
                completion,
            } => self.read_file(directory, path, max_bytes, completion),
            ServerCommand::ImportSessionDocument {
                source,
                location,
                completion,
            } => self.import_session_document(source, location, completion),
            ServerCommand::Shell {
                target,
                command,
                completion,
            } => self.run_shell(target, command, completion),
            ServerCommand::Revert {
                target,
                action,
                completion,
            } => self.revert(target, action, completion),
            ServerCommand::RunCommand {
                target,
                name,
                text,
                files,
                agents,
                delivery,
                completion,
            } => self.run_command(target, name, text, files, agents, delivery, completion),
        }
        true
    }

    pub(super) async fn handle_input(&mut self, input: Input, inputs: &mut mpsc::Receiver<Input>) {
        match input {
            Input::Reconnect => {
                self.connection.reconnect_pending = false;
                // Another attempt may have started, or succeeded, while this
                // one waited out its delay. Dialling again would drop it.
                if self.connection.client.is_none() && !self.connection.connecting {
                    self.connect();
                }
            }
            Input::Event { epoch, event } => {
                if epoch != self.connection.epoch {
                    debug!(
                        server = %self.config.server,
                        "ignoring event from a replaced connection epoch"
                    );
                    return;
                }
                self.apply_server_event(*event, inputs).await;
            }
            Input::PumpError { epoch, error } => {
                if epoch != self.connection.epoch {
                    return;
                }
                self.connection.last_error = Some(error.message.clone());
                self.mark_offline();
                self.publish();
            }
            Input::StreamEnded { epoch } => {
                if epoch != self.connection.epoch {
                    return;
                }
                self.mark_offline();
                self.publish();
            }
        }
    }

    /// Lists one session's permissions and forms. Any session in the catalog
    /// may be read; the result applies to that session only.
    pub(super) fn spawn_pending(&mut self, client: Arc<dyn Connection>, session: SessionKey) {
        if !client.supports(harness_api::Feature::Interactions) {
            return;
        }
        let epoch = self.connection.epoch;
        let id = self.next_request();
        // Coalesce per session: a read is already running, so this request
        // is owed a follow-up (see `again`) rather than a second task queued
        // behind the bulk pool. The follow-up is spawned when the running
        // read settles in `complete_pending`. Claiming must precede the
        // ticket bump, or a coalesced request would invalidate the running
        // read it coalesced into.
        let claimed = {
            let reads = self
                .interactions
                .pending_reads
                .entry(session.clone())
                .or_default();
            reads.claim(id)
        };
        if !claimed {
            return;
        }
        let reads = self
            .interactions
            .pending_reads
            .entry(session.clone())
            .or_default();
        reads.ticket += 1;
        let ticket = reads.ticket;
        let observed_changes = reads.changes;
        self.spawn_bulk_request(id, async move {
            let permissions =
                super::bounded_request(client.interactions().permissions(&session)).await;
            let forms = super::bounded_request(client.interactions().forms(&session)).await;
            Completion::Pending {
                epoch,
                session,
                ticket,
                observed_changes,
                permissions,
                forms,
            }
        });
    }

    /// Requests the location-owned form list for every location in the
    /// catalog. A location already being queried is skipped.
    pub(super) fn spawn_location_pending(&mut self, client: &Arc<dyn Connection>) {
        if !client.supports(harness_api::Feature::LocationForms) {
            return;
        }
        let epoch = self.connection.epoch;
        let observed_changes = self.interactions.live_changes;
        let mut seen = std::collections::BTreeSet::new();
        let locations: Vec<identity::LocationKey> = self
            .sessions
            .all
            .iter()
            .filter_map(|summary| identity::LocationKey::try_new(summary.location.clone()).ok())
            .filter(|location| seen.insert(location.clone()))
            .collect();
        for directory in locations {
            if self
                .interactions
                .location_forms_requested
                .contains_key(directory.as_str())
                || self
                    .interactions
                    .location_forms_missing
                    .contains(directory.as_str())
            {
                continue;
            }
            let client = client.clone();
            let id = self.next_request();
            self.interactions
                .location_forms_requested
                .insert(directory.as_str().to_owned(), id);
            let requested = directory.clone();
            self.spawn_bulk_request(id, async move {
                let result = super::bounded_request(
                    client.interactions().location_forms(requested.as_str()),
                )
                .await;
                Completion::LocationForms {
                    epoch,
                    directory: requested,
                    observed_changes,
                    result,
                }
            });
        }
    }

    /// Applies one location-owned form list without touching another location.
    pub(super) fn apply_location_forms(
        &mut self,
        epoch: ConnectionEpoch,
        directory: &identity::LocationKey,
        observed_changes: u64,
        result: Result<Vec<harness_api::FormInfo>, BackendError>,
    ) {
        self.interactions
            .location_forms_requested
            .remove(directory.as_str());
        if epoch != self.connection.epoch {
            return;
        }
        let known = self
            .sessions
            .all
            .iter()
            .any(|summary| summary.location == directory.as_str());
        if !known {
            self.interactions
                .store
                .retain_location_forms(self.config.server, directory, &[]);
            self.publish();
            return;
        }
        match result {
            Ok(forms) => {
                self.catalogs
                    .capabilities
                    .record(harness_api::Feature::LocationForms, Proof::Proven);
                let keep: Vec<identity::FormId> =
                    forms.iter().map(|form| form.id.clone()).collect();
                for form in forms {
                    self.interactions.store.upsert_location_form(
                        self.config.server,
                        directory.clone(),
                        epoch,
                        form,
                    );
                }
                self.interactions
                    .store
                    .retain_location_forms(self.config.server, directory, &keep);
                if observed_changes != self.interactions.live_changes {
                    // A form arrived or settled while the list was in flight.
                    // The list cannot describe that change; ask once more.
                    if let Some(client) = self.connection.client.clone() {
                        self.spawn_location_pending(&client);
                    }
                }
            }
            Err(error) => {
                // Keep whatever was already observed. A failed optional route
                // is not evidence that the forms disappeared. A location the
                // server does not know has no forms to observe, so it is not
                // queried again on this connection.
                if error.kind == harness_api::ErrorKind::NotFound {
                    self.interactions
                        .location_forms_missing
                        .insert(directory.as_str().to_owned());
                }
            }
        }
        self.publish();
    }

    pub(super) async fn handle_completion(
        &mut self,
        tracked: TrackedCompletion,
        inputs: &mut mpsc::Receiver<Input>,
    ) {
        let TrackedCompletion {
            id,
            ready_at,
            completion,
        } = tracked;
        let dispatch_ns = ready_at.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        self.requests
            .counters
            .max_dispatch_ns
            .fetch_max(dispatch_ns, std::sync::atomic::Ordering::Relaxed);
        // Retire the handle before dispatch. Every capability handler may then
        // settle (or refuse) its payload without owning lifetime bookkeeping.
        // An aborted request whose completion raced cancellation simply finds
        // no entry; it must still dispatch so oneshot callers settle.
        self.retire_request(id);
        match completion {
            Completion::Connected { epoch, result } => {
                self.complete_connected(epoch, result, inputs).await;
            }
            completion @ Completion::CacheSequence { .. } => {
                self.complete_cache_sequence(completion, inputs).await;
            }
            completion @ Completion::RevertReread { .. } => {
                self.complete_revert_reread(completion);
            }
            completion @ (Completion::HistoryTail { .. }
            | Completion::HistoryOlder { .. }
            | Completion::HistoryRetry { .. }
            | Completion::HistoryOlderRetry { .. }) => {
                self.complete_history(id, completion, inputs);
            }
            completion @ Completion::StaleMessage { .. } => {
                self.complete_stale_message(id, completion);
            }
            Completion::Queue { session, done } => self.complete_queue(&session, *done),
            completion @ (Completion::DeliveredMessage { .. } | Completion::Prompt { .. }) => {
                self.complete_submission(completion);
            }
            completion @ Completion::MarkViewed { .. } => {
                self.complete_mark_viewed(completion);
            }
            completion @ Completion::CancelJob { .. } => {
                self.complete_cancel_job(completion);
            }
            completion @ Completion::SideQuestion { .. } => {
                self.complete_side_question(completion);
            }
            completion @ Completion::SteerBackground { .. } => {
                self.complete_steer_background(completion);
            }
            completion @ (Completion::InboxLoad { .. } | Completion::InboxMutation { .. }) => {
                self.complete_inbox(completion);
            }
            completion @ Completion::Interrupt { .. } => self.complete_interrupt(completion),
            completion @ Completion::Compact { .. } => {
                self.complete_compact(completion, inputs).await;
            }
            completion @ Completion::Revert { .. } => {
                self.complete_revert(completion, inputs).await;
            }
            Completion::RemoveShell { completion, result } => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(result.map_err(|error| error.message)));
            }
            Completion::Service {
                epoch,
                operation,
                completion,
                result,
            } => {
                self.complete_service(epoch, operation, completion, result, inputs)
                    .await;
            }
            Completion::UsageLimits { completion, result } => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(result.map_err(|error| error.message)));
            }
            Completion::PermissionPolicy { completion, result } => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(result.map_err(|error| error.message)));
            }
            Completion::DefaultModel { completion, result } => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(result.map_err(|error| error.message)));
            }
            Completion::Files { completion, result } => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(result.map_err(|error| error.message)));
            }
            Completion::ListFiles { completion, result } => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(result.map_err(|error| error.message)));
            }
            Completion::ReadFile { completion, result } => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(result.map_err(|error| error.message)));
            }
            Completion::FormGet { completion, result } => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(result.map_err(|error| error.message)));
            }
            Completion::ImportDocument {
                location,
                completion,
                result,
            } => self.complete_import_document(location, completion, result),
            Completion::Jobs {
                epoch,
                session,
                result,
            } => self.complete_jobs(epoch, session, result),
            Completion::JobsProbe { epoch, session } => self.complete_jobs_probe(epoch, &session),
            Completion::RunningSessions {
                epoch,
                started_generation,
                result,
            } => self.complete_running_sessions(epoch, started_generation, result),
            Completion::AllJobs { epoch, result } => self.complete_all_jobs(epoch, result),
            Completion::Shell {
                epoch,
                session,
                completion,
                result,
            } => self.complete_shell(epoch, session, completion, result),
            Completion::Goal {
                epoch,
                binding,
                session,
                ticket,
                result,
            } => self.complete_goal(epoch, binding, session, ticket, result),
            Completion::NativeGoalMutation {
                target,
                ticket,
                completion,
                result,
            } => self.complete_native_goal_mutation(&target, ticket, completion, result),
            completion @ Completion::CompactionEvidence { .. } => {
                self.complete_compaction_evidence(completion);
            }
            completion @ (Completion::PermissionReply { .. }
            | Completion::FormReply { .. }
            | Completion::LocationFormReply { .. }
            | Completion::LocationFormCancel { .. }
            | Completion::FormCancel { .. }) => {
                self.complete_interaction_reply(id, completion);
            }
            Completion::LocationForms {
                epoch,
                directory,
                observed_changes,
                result,
            } => self.apply_location_forms(epoch, &directory, observed_changes, result),
            Completion::McpCatalog {
                epoch,
                location,
                result,
            } => self.complete_mcp_catalog(epoch, &location, result),
            Completion::SkillsCatalog {
                epoch,
                location,
                result,
            } => self.complete_skills_catalog(epoch, &location, result),
            completion @ Completion::McpResources { .. } => self.complete_mcp_resources(completion),
            completion @ Completion::McpMutation { .. } => self.complete_mcp_mutation(completion),
            completion @ Completion::SkillFile { .. } => self.complete_skill_file(completion),
            completion @ Completion::SkillActivation { .. } => {
                self.complete_skill_activation(completion)
            }
            completion @ Completion::SkillWrite { .. } => self.complete_skill_write(completion),
            completion @ (Completion::Sessions { .. } | Completion::CreateSession { .. }) => {
                self.complete_sessions(completion).await;
            }
            completion @ (Completion::Models { .. }
            | Completion::Agents { .. }
            | Completion::CommandsCatalog { .. }) => {
                self.complete_catalogs(completion);
            }
            completion @ Completion::SessionDiff { .. } => self.complete_session_diff(completion),
            completion @ Completion::ShellOutput { .. } => {
                self.complete_shell_output(id, completion)
            }
            completion @ Completion::Inspection { .. } => self.complete_inspection(completion),
            completion @ (Completion::Background { .. } | Completion::CommandRun { .. }) => {
                self.complete_action(completion, inputs).await;
            }
            completion @ Completion::SessionMutation { .. } => {
                self.complete_session_mutation(completion);
            }
            Completion::SessionStats { completion, result } => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(result.map_err(|error| error.message)));
            }
            Completion::SessionLog { completion, result } => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(
                    completion.send(
                        result
                            .map(crate::commands::SessionLogHandle::new)
                            .map_err(|error| error.message),
                    ),
                );
            }
            Completion::PermissionRules { completion, result } => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(result.map_err(|error| error.message)));
            }
            Completion::VcsRead { completion, result } => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(result.map_err(|error| error.message)));
            }
            Completion::ListShells { completion, result } => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(result.map_err(|error| error.message)));
            }
            Completion::ReadShell { completion, result } => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(result.map_err(|error| error.message)));
            }
            Completion::FlushCache { session, result } => {
                self.complete_flush_cache(&session, result);
            }
            Completion::CacheSessions { diagnostic } => {
                if let Some(diagnostic) = diagnostic {
                    self.connection.last_error = Some(diagnostic);
                    self.publish();
                }
            }
            completion @ (Completion::InterruptChild { .. }
            | Completion::Children { .. }
            | Completion::ParentLookup { .. }
            | Completion::Export { .. }) => {
                self.complete_child_request(completion);
            }
            completion @ (Completion::SwitchAgent { .. }
            | Completion::SwitchModel { .. }
            | Completion::SessionAction { .. }) => {
                self.complete_switch(completion);
            }
            completion @ Completion::Pending { .. } => self.complete_pending(id, completion),
        }
    }

    /// Applies a background-tools or named-command action.
    pub(super) async fn complete_action(
        &mut self,
        completion: Completion,
        inputs: &mut mpsc::Receiver<Input>,
    ) {
        match completion {
            Completion::Background {
                epoch,
                completion,
                result,
            } => {
                if epoch != self.connection.epoch {
                    // The requester may have stopped waiting; a lost reply is not an error.
                    drop(
                        completion.send(Err("connection changed before the action settled".into())),
                    );
                    return;
                }
                match result {
                    Ok(()) => {
                        self.catalogs
                            .capabilities
                            .record(harness_api::Feature::BackgroundTools, Proof::Proven);
                        self.connection.last_error = None;
                        self.publish();
                        // The requester may have stopped waiting; a lost reply is not an error.
                        drop(completion.send(Ok(())));
                    }
                    Err(error) => {
                        self.connection.last_error = Some(error.message.clone());
                        self.publish();
                        // The requester may have stopped waiting; a lost reply is not an error.
                        drop(completion.send(Err(error.message)));
                    }
                }
            }
            Completion::CommandRun {
                goal_session,
                feature,
                epoch,
                completion,
                result,
            } => {
                let succeeded = epoch == self.connection.epoch && result.is_ok();
                let outcome = if epoch != self.connection.epoch {
                    // The request was already dispatched. A replaced connection
                    // destroyed the only proof of what the server did, so this
                    // is unknown admission, not a rejection.
                    let reason =
                        "connection changed before the command result was known".to_owned();
                    self.connection.last_error = Some(reason.clone());
                    self.refresh(inputs).await;
                    CommandOutcome::Unknown { reason }
                } else {
                    match result {
                        Ok(()) => {
                            self.catalogs.capabilities.record(feature, Proof::Proven);
                            self.connection.last_error = None;
                            CommandOutcome::Succeeded
                        }
                        Err(error) if error.kind.admission_unknown() => {
                            let reason = format!(
                                "command result is unknown ({}); reconciling instead of resending",
                                error.message
                            );
                            self.connection.last_error = Some(reason.clone());
                            self.refresh(inputs).await;
                            CommandOutcome::Unknown { reason }
                        }
                        Err(error) => {
                            self.connection.last_error = Some(error.message.clone());
                            CommandOutcome::Rejected {
                                reason: error.message,
                            }
                        }
                    }
                };
                if let Some(session) = goal_session.filter(|_| succeeded) {
                    self.request_goal(session);
                }
                self.publish();
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(outcome));
            }
            _ => unreachable!("complete_action received another completion"),
        }
    }

    /// Applies the authoritative pending-interaction overlay.
    pub(super) fn complete_pending(&mut self, id: RequestId, completion: Completion) {
        match completion {
            Completion::Pending {
                epoch,
                session,
                ticket,
                observed_changes,
                permissions,
                forms,
            } => {
                let Some(reads) = self.interactions.pending_reads.get_mut(&session) else {
                    return;
                };
                if ticket != reads.ticket {
                    // A newer read owns the slot; this stale completion must
                    // not release it.
                    return;
                }
                let owed = reads.settle(id);
                let changed = observed_changes != reads.changes;
                if epoch != self.connection.epoch
                    || !self
                        .sessions
                        .all
                        .iter()
                        .any(|summary| summary.key == session)
                {
                    return;
                }
                if changed {
                    // A newer event or reply overtook this read. Re-read rather
                    // than let the older list remove or resurrect a request.
                    if let Some(client) = self.connection.client.clone() {
                        self.spawn_pending(client, session);
                    }
                    return;
                }
                self.apply_pending(&session.clone(), permissions, forms);
                self.publish();
                if owed {
                    // A request arrived while this read was in flight; the
                    // list just applied may already be behind it.
                    if let Some(client) = self.connection.client.clone() {
                        self.spawn_pending(client, session);
                    }
                }
            }
            _ => unreachable!("complete_pending received another completion"),
        }
    }

    /// Records a pending-input change owned by one session, so a list read
    /// requested before it cannot remove or resurrect requests.
    pub(super) fn note_pending_change(&mut self, session: &SessionKey) {
        self.interactions.live_changes += 1;
        self.interactions
            .pending_reads
            .entry(session.clone())
            .or_default()
            .changes += 1;
    }

    pub(super) fn apply_pending(
        &mut self,
        session: &SessionKey,
        permissions: Result<Vec<PermissionRequest>, BackendError>,
        forms: Result<Vec<harness_api::FormInfo>, BackendError>,
    ) {
        let failed = |error: &BackendError| PendingReadStatus::Failed {
            status: error.status,
            message: error.message.clone(),
        };
        let permission_status = permissions
            .as_ref()
            .map_or_else(failed, |_| PendingReadStatus::Confirmed);
        let form_status = forms
            .as_ref()
            .map_or_else(failed, |_| PendingReadStatus::Confirmed);
        let reads = self
            .interactions
            .pending_reads
            .entry(session.clone())
            .or_default();
        reads.status.permissions = permission_status;
        reads.status.forms = form_status;
        let binding = self.binding_for(session);
        match permissions {
            Ok(permissions) => {
                let keep: Vec<_> = permissions
                    .iter()
                    .map(|request| request.id.clone())
                    .collect();
                for request in permissions {
                    drop(self.interactions.store.upsert_permission(
                        session.clone(),
                        self.connection.epoch,
                        binding,
                        request,
                    ));
                }
                self.interactions.store.retain_permissions(session, &keep);
            }
            Err(error) if error.status == Some(404) => {}
            Err(error) => self.connection.last_error = Some(error.message),
        }
        match forms {
            Ok(forms) => {
                let keep: Vec<_> = forms.iter().map(|form| form.id.clone()).collect();
                for form in forms {
                    drop(self.interactions.store.upsert_form(
                        session.clone(),
                        self.connection.epoch,
                        binding,
                        form,
                    ));
                }
                self.interactions.store.retain_forms(session, &keep);
            }
            Err(error) if error.status == Some(404) => {}
            Err(error) => self.connection.last_error = Some(error.message),
        }
    }

    pub(super) fn target_is_current(&self, target: &OperationTarget) -> bool {
        !self.requests_exhausted()
            && target.expected_binding().get() != u64::MAX
            && target.session().server() == self.config.server
            && target.expected_connection() == self.connection.epoch
            && target.expected_binding() == self.binding_for(target.session())
            && self
                .sessions
                .all
                .iter()
                .any(|summary| &summary.key == target.session())
    }

    /// Why a session-targeted action may not be dispatched.
    ///
    /// This is deliberately independent of which conversation is displayed.
    /// Ownership, catalog membership, connection generation and binding are
    /// server-operation authority; renderer selection is not.
    #[must_use]
    pub(super) fn action_block(&self, target: &OperationTarget) -> Option<ActionBlock> {
        if target.session().server() != self.config.server {
            return Some(ActionBlock::ForeignServer);
        }
        if !self
            .sessions
            .all
            .iter()
            .any(|summary| &summary.key == target.session())
        {
            return Some(ActionBlock::UnknownSession);
        }
        if target.expected_connection() != self.connection.epoch
            || target.expected_binding() != self.binding_for(target.session())
            || target.expected_binding().get() == u64::MAX
            || self.binding_for(target.session()).get() == u64::MAX
            || self.requests_exhausted()
        {
            return Some(ActionBlock::StaleTarget);
        }
        if self.connection.client.is_none() {
            return Some(ActionBlock::Offline);
        }
        None
    }

    /// [`Self::action_block`] for an action only some harnesses offer.
    pub(super) fn feature_block(
        &self,
        target: &OperationTarget,
        feature: harness_api::Feature,
    ) -> Option<ActionBlock> {
        self.action_block(target)
            .or_else(|| (!self.supports(feature)).then_some(ActionBlock::Unsupported))
    }

    /// Why an action was refused when [`Self::supports`] said no. Nothing is
    /// known about a server that is not connected, so that is what it says.
    pub(super) fn refusal(&self, unsupported: &'static str) -> &'static str {
        if self.connection.client.is_none() {
            ActionBlock::Offline.message()
        } else {
            unsupported
        }
    }

    /// Whether the connected harness offers a feature.
    pub(super) fn supports(&self, feature: harness_api::Feature) -> bool {
        self.connection
            .client
            .as_ref()
            .is_some_and(|client| client.supports(feature))
    }

    /// Current project/location binding of one session.
    pub(super) fn binding_for(&self, session: &SessionKey) -> BindingRevision {
        self.sessions
            .bindings
            .get(session)
            .copied()
            .unwrap_or(BindingRevision::INITIAL)
    }

    /// Binding of the open conversation, or `INITIAL` when none is open.
    pub(super) fn active_binding(&self) -> BindingRevision {
        self.sessions
            .active_key
            .as_ref()
            .map_or(BindingRevision::INITIAL, |key| self.binding_for(key))
    }

    /// Advances one session's binding and keeps the active projection in sync.
    ///
    /// `u64::MAX` is terminal: once reached it stays there and
    /// `action_block` refuses mutations against it, instead of letting
    /// a stale target carrying `MAX` stay current forever.
    pub(super) fn bump_binding(&mut self, session: &SessionKey) -> BindingRevision {
        let next = self
            .binding_for(session)
            .checked_next()
            .unwrap_or(BindingRevision::new(u64::MAX));
        self.sessions.bindings.insert(session.clone(), next);
        if let Some(summary) = self
            .sessions
            .all
            .iter_mut()
            .find(|summary| &summary.key == session)
        {
            summary.binding = next;
        }
        if self.sessions.active_key.as_ref() == Some(session) {
            self.sessions.binding = next;
        }
        next
    }
}
