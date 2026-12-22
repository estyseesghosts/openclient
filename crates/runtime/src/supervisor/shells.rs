//! Shell watching, polling and the published live tails.

use super::session_view::SHELL_VIEW_READER;
use super::{Actor, CallerSettlement, Completion, RequestId, SHELL_INSPECT_LIMIT};
use crate::commands::ShellOutputOutcome;
use crate::snapshot::ConnectionStatus;
use crate::snapshot::ShellOutputView;
use harness_api::EntryContent;
use harness_api::ShellStatus;
use identity::OperationTarget;
use identity::SessionKey;
use projection::ItemKind;
use projection::ItemStatus;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use tokio::sync::oneshot;

/// Poll clock and bounded rolling tail for one watched shell.
///
/// The key is the qualified session plus the server shell id. State lives in
/// the actor, never the window, so a render cannot start or duplicate polling.
#[derive(Debug)]
pub(super) struct ShellPoll {
    /// Absolute byte cursor of already-consumed output.
    cursor: u64,
    /// Retained tail appended from successive pages.
    tail: String,
    /// Visible newest-line snapshot used for change detection.
    visible: String,
    /// Last `size` reported by the server.
    size: u64,
    /// Last `truncated` flag reported by the server.
    truncated: bool,
    /// Earliest time of the next attempt.
    due: Instant,
    /// Current backoff interval.
    interval: Duration,
    /// When this poll was first retained, for bounded eviction of
    /// finished polls.
    inserted: Instant,
}

impl ShellPoll {
    fn new() -> Self {
        Self {
            cursor: 0,
            tail: String::new(),
            visible: String::new(),
            size: 0,
            truncated: false,
            due: Instant::now(),
            interval: Duration::from_millis(500),
            inserted: Instant::now(),
        }
    }

    /// Bytes allocated for the rolling tail and the separately retained view.
    pub(super) fn estimated_payload_bytes(&self) -> usize {
        self.tail.capacity().saturating_add(self.visible.capacity())
    }
}

/// Poll interval while output is moving.
const SHELL_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Maximum poll interval when the server reports no cursor movement.
const SHELL_POLL_MAX_INTERVAL: Duration = Duration::from_millis(4_000);

/// Bounded rolling tail retained for transcript presentation.
const SHELL_TAIL_BYTES: usize = 8_192;

/// Live poll page size.
const SHELL_POLL_LIMIT: u64 = 16 * 1024;

/// Most shells polled at once across every observed session. Further running
/// shells wait for a slot; none is polled per render.
const MAX_WATCHED_SHELLS: usize = 16;

/// Most finished-shell polls retained in observed sessions. Finished tails
/// stay visible up to this bound; the oldest finished poll is evicted first,
/// so a long-lived session cannot grow retained shell state without limit.
const MAX_RETAINED_SHELL_POLLS: usize = 64;

/// Evicts oldest finished (unwatched) polls until the retained bound holds.
/// Watched polls are never evicted here; they are bounded separately by
/// MAX_WATCHED_SHELLS.
fn bound_finished_polls(
    polls: &mut std::collections::HashMap<(SessionKey, String), ShellPoll>,
    watch: &std::collections::HashMap<(SessionKey, String), ()>,
) {
    while polls.len() > MAX_RETAINED_SHELL_POLLS {
        let victim = polls
            .iter()
            .filter(|(key, _)| !watch.contains_key(*key))
            .min_by_key(|(_, poll)| poll.inserted)
            .map(|(key, _)| key.clone());
        match victim {
            Some(victim) => {
                polls.remove(&victim);
            }
            None => break,
        }
    }
}

/// Trims a rolling tail at a UTF-8 boundary.
fn bound_shell_tail(tail: &mut String) {
    if tail.len() <= SHELL_TAIL_BYTES {
        return;
    }
    let mut start = tail.len() - SHELL_TAIL_BYTES;
    while start < tail.len() && !tail.is_char_boundary(start) {
        start += 1;
    }
    tail.drain(..start);
}

/// Newest complete lines used for the fixed-height live area.
///
/// An incomplete trailing line is not shown once at least one complete line
/// exists, so partial writes cannot make the block look finished.
fn visible_shell_tail(tail: &str) -> String {
    let complete = tail.ends_with('\n');
    let mut lines: Vec<&str> = tail.lines().collect();
    if !complete && lines.len() > 1 {
        lines.pop();
    }
    let start = lines.len().saturating_sub(3);
    lines[start..].join("\n")
}

/// Identity of one blocking foreground item, or `None` for rows that must not
/// count (subagents, completed tools, prose).
///
/// Server shell rows and running bash/exec tool rows are the blocking work
/// `session.background` moves. Subagent sessions are deliberately excluded:
/// OpenCode already treats them as background work.
fn blocking_foreground_key(item: &projection::TranscriptItem) -> Option<String> {
    if item.status != ItemStatus::Running {
        return None;
    }
    match item.kind {
        ItemKind::Shell => Some(
            item.shell_id
                .clone()
                .unwrap_or_else(|| item.id.as_str().to_owned()),
        ),
        ItemKind::Tool
            if ["bash", "shell", "exec", "command", "terminal"]
                .iter()
                .any(|name| item.heading.eq_ignore_ascii_case(name)) =>
        {
            Some(item.id.as_str().to_owned())
        }
        _ => None,
    }
}

impl Actor {
    /// Running foreground work in one session's resident view.
    pub(super) fn blocking_foreground_items(&self, session: &SessionKey) -> BTreeSet<String> {
        self.conversation
            .view_for(session)
            .map_or_else(BTreeSet::new, |view| {
                view.items
                    .iter()
                    .filter_map(|item| blocking_foreground_key(item.as_ref()))
                    .collect()
            })
    }

    /// One `session.background` call for the current target. Never a per-shell
    /// mutation, never a kill, never retried.
    pub(super) fn request_background(&mut self, session: SessionKey) {
        let Some(client) = self.connection.client.clone() else {
            return;
        };
        let binding = self.binding_for(&session);
        let target = OperationTarget::new(session, binding, self.connection.epoch);
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let Some(slot) = self.admit_scenario() else {
            self.connection.last_error =
                Some("the local control queue is full; tools were not backgrounded".into());
            return;
        };
        self.spawn_scenario_request(id, slot, async move {
            let result = super::bounded_request(client.jobs().background_tools(&target)).await;
            Completion::SteerBackground { epoch, result }
        });
    }

    /// Drops an intent that can no longer target its original run.
    pub(super) fn clear_background_intent(&mut self) {
        self.shell.background_next = None;
        self.shell.transitions.disarm();
    }

    /// Backgrounds the next foreground shell that starts in the run that armed
    /// the intent. Only a real running-shell transition fires; there is no poll.
    ///
    /// Only rows of the intent's own session are observed. Another session's
    /// shell neither fires nor clears the intent.
    pub(super) fn note_shell_transition(&mut self, session: &SessionKey) {
        let Some(intent) = self.shell.background_next.clone() else {
            return;
        };
        if &intent.session != session {
            return;
        }
        if intent.epoch != self.connection.epoch || intent.binding != self.binding_for(session) {
            self.clear_background_intent();
            return;
        }
        let running = self.blocking_foreground_items(session);
        let started = self.shell.transitions.observe(&running);
        if started {
            self.shell.background_next = None;
            self.request_background(intent.session);
        }
    }

    pub(super) fn background_tools(
        &mut self,
        target: OperationTarget,
        completion: oneshot::Sender<Result<(), String>>,
    ) {
        if let Some(block) = self.feature_block(&target, harness_api::Feature::BackgroundTools) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err(block.message().to_owned())));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline; tools were not backgrounded".into())));
            return;
        };
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err(
                "the local control queue is full; tools were not backgrounded".into(),
            )));
            return;
        };
        let mut settle = CallerSettlement::new(
            completion,
            Err("the background request was cancelled before dispatch".into()),
            Err("connection changed before the background request was known".into()),
        );
        self.spawn_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(client.jobs().background_tools(&target)).await;
            let completion = settle.take_sender();
            Completion::Background {
                epoch,
                completion,
                result,
            }
        });
    }

    /// Kills and removes one background shell (`DELETE /api/shell/{id}`).
    pub(super) fn remove_shell(
        &mut self,
        target: &OperationTarget,
        shell_id: String,
        completion: oneshot::Sender<Result<(), String>>,
    ) {
        if let Some(block) = self.feature_block(target, harness_api::Feature::Shell) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err(block.message().into())));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("server is offline".into())));
            return;
        };
        let session = target.session().clone();
        let directory = self.directory_for(&session);
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            Err("the shell removal was cancelled before dispatch".into()),
            Err("connection changed before the shell removal was known".into()),
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(client.jobs().remove_shell(
                &session,
                directory.as_deref(),
                &shell_id,
            ))
            .await;
            let completion = settle.take_sender();
            Completion::RemoveShell { completion, result }
        });
    }

    /// Lists the shells at one location.
    ///
    /// An empty list is a real answer, distinct from a harness that cannot
    /// report shells.
    pub(super) fn list_shells(
        &mut self,
        directory: String,
        completion: oneshot::Sender<Result<Vec<harness_api::ShellRecord>, String>>,
    ) {
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline; shells cannot be listed".into())));
            return;
        };
        if !client.supports(harness_api::Feature::ShellInventory) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(
                completion.send(Err(self
                    .refusal("this server does not support shell inventory")
                    .into())),
            );
            return;
        }
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            Err("the shell list was cancelled before dispatch".into()),
            Err("connection changed before the shells were listed".into()),
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(client.jobs().list_shells(&directory)).await;
            let completion = settle.take_sender();
            Completion::ListShells { completion, result }
        });
    }

    /// Reads one shell's final status and exit at a location.
    pub(super) fn read_shell(
        &mut self,
        directory: String,
        shell_id: String,
        completion: oneshot::Sender<Result<harness_api::ShellRecord, String>>,
    ) {
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline; the shell cannot be read".into())));
            return;
        };
        if !client.supports(harness_api::Feature::ShellInventory) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(
                completion.send(Err(self
                    .refusal("this server does not support shell inventory")
                    .into())),
            );
            return;
        }
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            Err("the shell read was cancelled before dispatch".into()),
            Err("connection changed before the shell was read".into()),
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(client.jobs().shell(&directory, &shell_id)).await;
            let completion = settle.take_sender();
            Completion::ReadShell { completion, result }
        });
    }

    /// Reads one requested page directly for the Output inspector.
    pub(super) fn read_shell_output(
        &mut self,
        target: &OperationTarget,
        shell_id: String,
        cursor: Option<u64>,
        limit: Option<u64>,
        completion: oneshot::Sender<ShellOutputOutcome>,
    ) {
        let unavailable = |reason: &str| ShellOutputOutcome::Unavailable {
            reason: reason.into(),
        };
        if let Some(block) = self.feature_block(target, harness_api::Feature::Shell) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(unavailable(block.message())));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(unavailable("server is offline")));
            return;
        };
        let key = (target.session().clone(), shell_id);
        self.shell.watch.insert(key.clone(), ());
        let directory = self.directory_for(&key.0);
        let epoch = self.connection.epoch;
        let start = cursor.unwrap_or(0);
        let request_limit = limit.or(Some(SHELL_INSPECT_LIMIT));
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            ShellOutputOutcome::Unavailable {
                reason: "the shell read was cancelled before dispatch".into(),
            },
            ShellOutputOutcome::Unavailable {
                reason: "connection changed before the shell read was known".into(),
            },
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(client.jobs().shell_output(
                &key.0,
                directory.as_deref(),
                &key.1,
                Some(start),
                request_limit,
            ))
            .await;
            let completion = settle.take_sender();
            Completion::ShellOutput {
                epoch,
                key,
                completion: Some(completion),
                cursor: start,
                result,
            }
        });
    }

    /// Starts one poll for each running shell of every observed session.
    ///
    /// Observed means displayed or leased by any reader. Watches are keyed by
    /// qualified session plus shell id, so navigating from A to B retires only
    /// watches no reader needs. Poll state lives here so a render can never
    /// start a second poll loop; at most [`MAX_WATCHED_SHELLS`] are watched.
    pub(super) fn poll_shells(&mut self) {
        if self.connection.client.is_none() || self.connection.status != ConnectionStatus::Ready {
            return;
        }
        let mut observed = self.conversation.leased_keys();
        if let Some(active) = self.sessions.active_key.clone() {
            observed.retain(|key| key != &active);
            observed.insert(0, active);
        }
        if observed.is_empty() {
            self.clear_shell_state();
            return;
        }
        let mut running = Vec::new();
        for session in &observed {
            let Some(view) = self.conversation.view_for(session) else {
                continue;
            };
            for message in view.store.messages() {
                let EntryContent::Shell { id, status, .. } = &message.content else {
                    continue;
                };
                if *status != ShellStatus::Running {
                    continue;
                }
                if running.len() == MAX_WATCHED_SHELLS {
                    break;
                }
                running.push((session.clone(), id.clone()));
            }
        }
        // A shell that exited, or whose session nobody observes, leaves no
        // poll behind. Final tails of observed sessions stay visible.
        let retired: Vec<RequestId> = self
            .shell
            .in_flight
            .iter()
            .filter_map(|(key, id)| (!observed.contains(&key.0)).then_some(*id))
            .collect();
        self.abort_shell_requests(retired);
        self.shell
            .in_flight
            .retain(|key, _| observed.contains(&key.0));
        self.shell.watch.retain(|key, _| running.contains(key));
        for key in &running {
            self.shell.watch.insert(key.clone(), ());
        }
        let before = self.shell.views.len();
        self.shell
            .views
            .retain(|view| observed.contains(&view.session));
        let views_retired = self.shell.views.len() != before;
        let watch = &self.shell.watch;
        self.shell
            .polls
            .retain(|key, _| watch.contains_key(key) || observed.contains(&key.0));
        for key in &running {
            self.shell
                .polls
                .entry(key.clone())
                .or_insert_with(ShellPoll::new);
        }
        bound_finished_polls(&mut self.shell.polls, &self.shell.watch);
        let now = Instant::now();
        let mut due = Vec::new();
        for key in &running {
            if self.shell.in_flight.contains_key(key) {
                continue;
            }
            let Some(poll) = self.shell.polls.get(key) else {
                continue;
            };
            if poll.due > now {
                continue;
            }
            due.push((key.clone(), poll.cursor));
        }
        for (key, cursor) in due {
            let Some(client) = self.connection.client.clone() else {
                break;
            };
            let directory = self.directory_for(&key.0);
            let epoch = self.connection.epoch;
            let id = self.next_request();
            self.shell.in_flight.insert(key.clone(), id);
            self.spawn_bulk_request(id, async move {
                let result = super::bounded_request(client.jobs().shell_output(
                    &key.0,
                    directory.as_deref(),
                    &key.1,
                    Some(cursor),
                    Some(SHELL_POLL_LIMIT),
                ))
                .await;
                Completion::ShellOutput {
                    epoch,
                    key,
                    completion: None,
                    cursor,
                    result,
                }
            });
        }
        if views_retired {
            self.publish();
        }
    }

    pub(super) fn clear_shell_state(&mut self) {
        let request_ids: Vec<RequestId> = self.shell.in_flight.values().copied().collect();
        self.abort_shell_requests(request_ids);
        self.shell.watch.clear();
        self.shell.polls.clear();
        self.shell.in_flight.clear();
        if !self.shell.views.is_empty() {
            self.shell.views.clear();
            self.shell.views_shared = Arc::from(Vec::new());
            // `publish` notices the changed slice and bumps the revision.
        }
    }

    /// Releases shell polling owned by a deleted session without disturbing
    /// another session's buffers or in-flight reads.
    pub(super) fn clear_shell_session_state(&mut self, session: &SessionKey) {
        let request_ids: Vec<RequestId> = self
            .shell
            .in_flight
            .iter()
            .filter_map(|((key, _), id)| (key == session).then_some(*id))
            .collect();
        self.abort_shell_requests(request_ids);
        self.shell.watch.retain(|(key, _), _| key != session);
        self.shell.polls.retain(|(key, _), _| key != session);
        self.shell.in_flight.retain(|(key, _), _| key != session);
        self.shell.views.retain(|view| &view.session != session);
        self.shell.views_shared = Arc::from(self.shell.views.clone());
        self.conversation.release_lease(SHELL_VIEW_READER, session);
    }

    fn abort_shell_requests(&mut self, request_ids: Vec<RequestId>) {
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

    /// Rebuilds deterministic published views from the poll cache.
    fn rebuild_shell_views(&mut self) {
        let mut views: Vec<ShellOutputView> = self
            .shell
            .polls
            .iter()
            .map(|(key, poll)| ShellOutputView {
                session: key.0.clone(),
                shell_id: key.1.clone(),
                tail: poll.tail.clone(),
                cursor: poll.cursor,
                size: poll.size,
                truncated: poll.truncated,
            })
            .collect();
        views.sort_by(|left, right| {
            left.session
                .server()
                .to_string()
                .cmp(&right.session.server().to_string())
                .then_with(|| {
                    left.session
                        .session()
                        .as_str()
                        .cmp(right.session.session().as_str())
                })
                .then_with(|| left.shell_id.cmp(&right.shell_id))
        });
        self.shell.views = views;
    }

    /// Applies the best-effort backgrounding result after an admitted steer.
    pub(super) fn complete_steer_background(&mut self, completion: Completion) {
        match completion {
            Completion::SteerBackground { epoch, result } => {
                if epoch != self.connection.epoch {
                    return;
                }
                if let Err(error) = result {
                    // A failed background call never undoes the admitted steer
                    // and is never retried. One bounded warning is enough.
                    self.connection.last_error = Some(format!(
                        "The steer was admitted, but foreground work stayed in the foreground: {}",
                        error.message
                    ));
                    self.publish();
                }
            }
            _ => unreachable!("complete_steer_background received another completion"),
        }
    }

    /// Applies a shell output page or one-off read.
    pub(super) fn complete_shell_output(&mut self, id: RequestId, completion: Completion) {
        match completion {
            Completion::ShellOutput {
                epoch,
                key,
                completion,
                cursor,
                result,
            } => {
                // A poll completion owns its in-flight entry only while the
                // stored request is still this request. A stale completion
                // from before a reconnect must neither delete the new poll's
                // entry nor append its page a second time, so polls that do
                // not match returns early below (after settling a one-off
                // caller, which polls never have).
                let is_current_poll = self.shell.in_flight.get(&key) == Some(&id);
                if completion.is_none() && !is_current_poll {
                    return;
                }
                if is_current_poll {
                    self.shell.in_flight.remove(&key);
                }
                if epoch != self.connection.epoch {
                    if let Some(completion) = completion {
                        // The requester may have stopped waiting; a lost reply is not an error.
                        drop(completion.send(ShellOutputOutcome::Unavailable {
                            reason: "connection changed while reading shell output".into(),
                        }));
                    }
                    return;
                }
                if let Some(completion) = completion {
                    let outcome = match result {
                        Ok(output) => ShellOutputOutcome::Loaded { output },
                        Err(error) => ShellOutputOutcome::Unavailable {
                            reason: error.message,
                        },
                    };
                    // The requester may have stopped waiting; a lost reply is not an error.
                    drop(completion.send(outcome));
                    return;
                }
                let now = Instant::now();
                let mut visible_changed = false;
                match result {
                    Ok(page) => {
                        // A page that starts behind the poll cursor was
                        // already consumed; applying it would move the
                        // cursor backwards and duplicate output.
                        if let Some(poll) = self
                            .shell
                            .polls
                            .get_mut(&key)
                            .filter(|poll| cursor >= poll.cursor)
                        {
                            if !page.text.is_empty() {
                                poll.tail.push_str(&page.text);
                                bound_shell_tail(&mut poll.tail);
                            }
                            poll.size = page.size;
                            poll.truncated = page.truncated;
                            let visible = visible_shell_tail(&poll.tail);
                            let advanced = page.cursor > cursor || !page.text.is_empty();
                            if advanced && visible != poll.visible {
                                poll.visible = visible;
                                visible_changed = true;
                            }
                            poll.cursor = page.cursor;
                            poll.interval = if advanced {
                                SHELL_POLL_INTERVAL
                            } else {
                                (poll.interval * 2).min(SHELL_POLL_MAX_INTERVAL)
                            };
                            poll.due = now + poll.interval;
                        }
                    }
                    Err(_) => {
                        if let Some(poll) = self.shell.polls.get_mut(&key) {
                            poll.interval = (poll.interval * 2).min(SHELL_POLL_MAX_INTERVAL);
                            poll.due = now + poll.interval;
                        }
                    }
                }
                if visible_changed {
                    self.rebuild_shell_views();
                    self.publish();
                } else {
                    self.enforce_conversation_budget();
                }
            }
            _ => unreachable!("complete_shell_output received another completion"),
        }
    }
}

#[cfg(test)]
mod retained_bytes_tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::super::ShellState;
    use super::super::ShellTransitionWatch;
    use super::ShellPoll;
    use crate::snapshot::ShellOutputView;

    #[test]
    fn shell_payloads_are_charged_only_to_their_qualified_session() {
        let first = SessionKey::new(
            ServerId::new(),
            SessionId::try_new("ses_shared").expect("session id"),
        );
        let second = SessionKey::new(
            ServerId::new(),
            SessionId::try_new("ses_shared").expect("session id"),
        );
        let mut state = ShellState {
            watch: HashMap::new(),
            polls: HashMap::new(),
            in_flight: HashMap::new(),
            views: Vec::new(),
            views_shared: Arc::from(Vec::new()),
            background_next: None,
            transitions: ShellTransitionWatch::default(),
        };
        let mut poll = ShellPoll::new();
        poll.tail = "x".repeat(8192);
        poll.visible = "y".repeat(4096);
        let payload_bytes = poll.estimated_payload_bytes();
        state.polls.insert((first.clone(), "shell".into()), poll);
        state.views.push(ShellOutputView {
            session: first.clone(),
            shell_id: "shell".into(),
            tail: "x".repeat(8192),
            cursor: 0,
            size: 0,
            truncated: false,
        });
        state.views_shared = Arc::from(state.views.clone());

        assert!(
            state.estimated_retained_bytes(&first) >= payload_bytes + 2 * 8192,
            "poll buffers and both published copies must contribute"
        );
        assert_eq!(state.estimated_retained_bytes(&second), 0);
    }
}

#[cfg(test)]
mod poll_bound_tests {
    use std::collections::HashMap;
    use std::time::{Duration, Instant};

    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::{bound_finished_polls, ShellPoll, MAX_RETAINED_SHELL_POLLS};

    #[test]
    fn oldest_finished_polls_are_evicted_first_and_watched_kept() {
        let server = ServerId::new();
        let session = SessionKey::new(server, SessionId::try_new("ses_a").expect("session id"));
        let mut polls: HashMap<(SessionKey, String), ShellPoll> = HashMap::new();
        let base = Instant::now();
        for index in 0..MAX_RETAINED_SHELL_POLLS + 4 {
            let mut poll = ShellPoll::new();
            poll.inserted = base + Duration::from_millis(index as u64);
            polls.insert((session.clone(), format!("sh_{index}")), poll);
        }
        let watched_name = format!("sh_{}", MAX_RETAINED_SHELL_POLLS + 3);
        let watched_key = (session.clone(), watched_name);
        let watch = HashMap::from([(watched_key.clone(), ())]);
        bound_finished_polls(&mut polls, &watch);
        assert_eq!(polls.len(), MAX_RETAINED_SHELL_POLLS);
        assert!(
            polls.contains_key(&watched_key),
            "watched poll must be kept"
        );
        assert!(
            !polls.contains_key(&(session.clone(), "sh_0".to_owned())),
            "oldest finished poll evicted first"
        );
    }
}

#[cfg(test)]
mod stale_poll_tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use harness_api::BackendError;
    use harness_api::Connection;
    use harness_api::Connector;
    use identity::ConnectionEpoch;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;
    use tokio::sync::mpsc;
    use tokio::sync::watch;

    use super::super::requests::RequestId;
    use super::super::Actor;
    use super::super::Completion;
    use super::ShellPoll;
    use crate::snapshot::Capabilities;
    use crate::snapshot::ConnectionStatus;
    use crate::snapshot::ServerSnapshot;

    #[derive(Debug)]
    struct NeverConnector;

    impl Connector for NeverConnector {
        fn connect(
            &self,
            _server: ServerId,
            _epoch: ConnectionEpoch,
        ) -> Result<Arc<dyn Connection>, BackendError> {
            Err(BackendError::decode("test actor never connects"))
        }
    }

    fn test_actor(server: ServerId) -> Actor {
        let initial = Arc::new(ServerSnapshot {
            server,
            epoch: ConnectionEpoch::INITIAL,
            status: ConnectionStatus::Connecting,
            version: None,
            server_now_ms: 0,
            sessions: Arc::from(Vec::new()),
            resources: Arc::from(Vec::new()),
            models: Arc::from(Vec::new()),
            agents: Arc::from(Vec::new()),
            commands: Arc::from(Vec::new()),
            mcp_servers: Arc::from(Vec::new()),
            location_catalogs: Arc::from(Vec::new()),
            capabilities: Capabilities::default(),
            prompt_policy: harness_api::PromptPolicy::default(),
            inbox: Arc::from(Vec::new()),
            queue: None,
            turn_work: None,
            live: None,
            live_revision: 0,
            active: None,
            revert_phase: None,
            jobs: Default::default(),
            goal: Default::default(),
            compaction: None,
            permissions: Arc::from(Vec::new()),
            forms: Arc::from(Vec::new()),
            location_forms: Arc::from(Vec::new()),
            shell_outputs: Arc::from(Vec::new()),
            last_error: None,
            diagnostics: Arc::from(Vec::new()),
            child_activity: BTreeMap::new(),
            transcript_revision: 0,
            sessions_revision: 0,
            resources_revision: 0,
            interactions_revision: 0,
            inbox_revision: 0,
            catalog_revision: 0,
            shell_output_revision: 0,
            connection_revision: 0,
            publication_revision: 0,
        });
        let (updates, _rx) = watch::channel(initial);
        let (inputs, _in_rx) = mpsc::channel(8);
        let (completions, _c_rx) = mpsc::channel(8);
        let (advisories, _a_rx) = mpsc::channel(8);
        let config = super::super::SupervisorConfig {
            server,
            connection: super::super::ConnectionSpec {
                connector: Arc::new(NeverConnector),
            },
            initial_session: None,
            storage: None,
            residency: super::super::ResidencyBudget::default(),
        };
        Actor::new(
            config,
            updates,
            inputs,
            completions,
            advisories,
            Arc::new(super::super::RequestCounters::default()),
        )
    }

    #[test]
    fn a_stale_poll_completion_keeps_the_new_polls_entry_and_page() {
        let server = ServerId::new();
        let session = SessionKey::new(server, SessionId::try_new("ses_shell").expect("session id"));
        let key = (session, "sh_1".to_owned());
        let mut actor = test_actor(server);
        let mut poll = ShellPoll::new();
        poll.cursor = 10;
        actor.shell.polls.insert(key.clone(), poll);
        actor.shell.in_flight.insert(key.clone(), RequestId(2));

        actor.complete_shell_output(
            RequestId(1),
            Completion::ShellOutput {
                epoch: ConnectionEpoch::INITIAL,
                key: key.clone(),
                completion: None,
                cursor: 0,
                result: Ok(harness_api::ShellOutput {
                    text: "duplicate".into(),
                    cursor: 19,
                    size: 19,
                    truncated: false,
                }),
            },
        );

        assert_eq!(
            actor.shell.in_flight.get(&key),
            Some(&RequestId(2)),
            "the stale completion must not delete the new poll's entry"
        );
        let poll = actor.shell.polls.get(&key).expect("poll retained");
        assert_eq!(poll.cursor, 10, "the stale page must not move the cursor");
        assert!(poll.tail.is_empty(), "the stale page must not append");
    }

    #[test]
    fn reaping_a_dead_request_clears_only_its_own_reservations() {
        let server = ServerId::new();
        let dead = SessionKey::new(server, SessionId::try_new("ses_dead").expect("session id"));
        let live = SessionKey::new(server, SessionId::try_new("ses_live").expect("session id"));
        let mut actor = test_actor(server);
        actor.jobs.in_flight.insert(dead.clone(), RequestId(7));
        actor.jobs.in_flight.insert(live.clone(), RequestId(8));
        let shell_key = (live.clone(), "sh_live".to_owned());
        actor
            .shell
            .in_flight
            .insert(shell_key.clone(), RequestId(8));
        let dead_shell = (dead.clone(), "sh_dead".to_owned());
        actor
            .shell
            .in_flight
            .insert(dead_shell.clone(), RequestId(7));

        assert!(actor.clear_dead_request(RequestId(7)));
        assert!(
            !actor.jobs.in_flight.contains_key(&dead),
            "the dead job read's reservation is cleared"
        );
        assert!(
            actor.jobs.in_flight.contains_key(&live),
            "a live sibling's reservation survives"
        );
        assert!(!actor.shell.in_flight.contains_key(&dead_shell));
        assert_eq!(actor.shell.in_flight.get(&shell_key), Some(&RequestId(8)));
        assert!(
            !actor.clear_dead_request(RequestId(7)),
            "reaping is idempotent"
        );
    }
}
