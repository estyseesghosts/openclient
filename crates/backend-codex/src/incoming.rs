//! Notifications and server requests, translated in wire order.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use harness_api::BackendError;
use harness_api::CatalogChangeKind;
use harness_api::ContentUpdateError;
use harness_api::ConversationChange;
use harness_api::ConversationEvent;
use harness_api::DataValue;
use harness_api::Diagnostic;
use harness_api::ErrorKind;
use harness_api::ExecutionPhase;
use harness_api::FormField;
use harness_api::FormInfo;
use harness_api::FormOption;
use harness_api::HistoryRecord;
use harness_api::PermissionReply;
use harness_api::PermissionRequest;
use harness_api::PlanStep;
use harness_api::PlanStepStatus;
use harness_api::ServerChange;
use harness_api::ServerEvent;
use harness_api::SessionStatus;
use harness_api::TextKind;
use harness_api::ToolTarget;
use harness_api::Usage;
use harness_api::{PartId, PartTarget};
use identity::FormId;
use identity::PermissionId;
use identity::SessionId;
use identity::SessionKey;
use serde_json::json;
use serde_json::Value;

use crate::items;
use crate::rpc::Handler;
use crate::state::Ask;
use crate::state::Inner;
use crate::state::OpenRequest;
use crate::state::Shared;
use crate::state::MAX_OPEN_REQUESTS;
use crate::wire::Account;
use crate::wire::FileChange;
use crate::wire::ThreadStatus;
use crate::wire::TokenCounts;
use crate::wire::Turn;
use crate::wire::TurnStatus;
use crate::NEEDS_EXTERNAL_SETUP;

/// Builds a ServerEvent through its validating constructor; a
/// session mismatch (an adapter bug, never trusted wire data alone)
/// degrades to the bare change with no content, so the supervisor
/// re-reads instead of applying mismatched content.
fn checked_server_event(
    created: Option<f64>,
    change: harness_api::ServerChange,
    content: Option<harness_api::ContentUpdate>,
) -> harness_api::ServerEvent {
    match harness_api::ServerEvent::new(created, change.clone(), content) {
        Ok(event) => event,
        Err(_) => harness_api::ServerEvent::new(created, change, None)
            .expect("a content-less event cannot mismatch"),
    }
}

/// Builds a ContentUpdate through its validating constructor; a
/// session mismatch degrades the event to a translation error, which
/// the supervisor answers with a history re-read (OC-13#13).
fn checked_content_update(
    session: identity::SessionId,
    message: identity::MessageId,
    streamed: bool,
    event: Result<Option<harness_api::ConversationEvent>, harness_api::ContentUpdateError>,
) -> harness_api::ContentUpdate {
    let delivery = if streamed {
        harness_api::PartDelivery::Streamed
    } else {
        harness_api::PartDelivery::Complete
    };
    match harness_api::ContentUpdate::new(session.clone(), message.clone(), delivery, event) {
        Ok(update) => update,
        Err(_) => harness_api::ContentUpdate::new(
            session,
            message,
            delivery,
            Err(harness_api::ContentUpdateError::new(
                "translated content belonged to another session",
            )),
        )
        .expect("an error event cannot mismatch"),
    }
}

/// Notifications that change nothing Sandcat shows.
const IGNORED: [&str; 9] = [
    "account/rateLimits/updated",
    "deprecationNotice",
    "item/commandExecution/terminalInteraction",
    "item/fileChange/outputDelta",
    "item/reasoning/summaryPartAdded",
    "item/reasoning/textDelta",
    "remoteControl/status/changed",
    "thread/settings/updated",
    "warning",
];

fn string<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}

/// Whether every named protocol-required field is a string.
fn has_strings(params: &Value, keys: &[&str]) -> bool {
    keys.iter().all(|key| string(params, key).is_some())
}

/// The most plan steps kept.
const MAX_PLAN_STEPS: usize = 100;

fn plan(session: SessionId, params: &Value) -> Option<ServerChange> {
    let steps = params
        .get("plan")?
        .as_array()?
        .iter()
        .take(MAX_PLAN_STEPS)
        .filter_map(|step| {
            let status = match string(step, "status")? {
                "completed" => PlanStepStatus::Completed,
                "inProgress" => PlanStepStatus::InProgress,
                _ => PlanStepStatus::Pending,
            };
            Some(PlanStep {
                text: items::bounded(string(step, "step")?.to_owned()),
                status,
            })
        })
        .collect();
    Some(ServerChange::TurnPlan {
        session,
        turn: string(params, "turnId")?.to_owned(),
        explanation: string(params, "explanation").map(|text| items::bounded(text.to_owned())),
        steps,
    })
}

fn change(change: ServerChange) -> ServerEvent {
    checked_server_event(None, change, None)
}

/// A transcript change for one item.
fn content(
    key: &SessionKey,
    place: &items::Place,
    streamed: bool,
    update: ConversationChange,
) -> Option<ServerEvent> {
    let message = identity::MessageId::try_new(place.message.native()).ok()?;
    Some(checked_server_event(
        None,
        ServerChange::Other,
        Some(checked_content_update(
            key.session().clone(),
            message,
            streamed,
            ConversationEvent::new(None, update)
                .map(Some)
                .map_err(|error| ContentUpdateError::new(error.to_string())),
        )),
    ))
}

fn entry_update(
    key: &SessionKey,
    record: HistoryRecord,
    wrap: fn(harness_api::ConversationEntry) -> ConversationChange,
) -> Option<ServerEvent> {
    let HistoryRecord::Entry(entry) = record else {
        return None;
    };
    let place = items::Place {
        item: entry.item().clone(),
        message: entry.message()?.clone(),
    };
    content(key, &place, false, wrap(*entry))
}

/// Names a streamed text part from Codex's own ids. An agent message or plan
/// is one part per item. A reasoning item carries one part per summary
/// section, so the section's `summaryIndex` joins the item id; without it two
/// sections of one item would share a part. The index is also the ordinal hint.
fn part_id(kind: TextKind, item: &str, summary_index: u64) -> Option<PartId> {
    let native = match kind {
        TextKind::Answer => item.to_owned(),
        TextKind::Reasoning => format!("{item}/summary/{summary_index}"),
    };
    PartId::try_new(native).ok()
}

fn text_delta(key: &SessionKey, params: &Value, kind: TextKind) -> Option<ServerEvent> {
    let item = string(params, "itemId")?;
    let place = items::place(key, string(params, "turnId")?, item)?;
    let ordinal = params
        .get("summaryIndex")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let part = part_id(kind, item, ordinal)?;
    let target = PartTarget::new(
        place.item.clone(),
        Some(place.message.clone()),
        part,
        ordinal,
    )
    .ok()?;
    let delta = string(params, "delta")?.to_owned();
    content(
        key,
        &place,
        true,
        ConversationChange::TextDelta {
            target,
            kind,
            delta,
        },
    )
}

fn tool_update(
    key: &SessionKey,
    params: &Value,
    update: impl FnOnce(ToolTarget) -> Option<ConversationChange>,
) -> Option<ServerEvent> {
    let native = string(params, "itemId")?;
    let place = items::place(key, string(params, "turnId")?, native)?;
    let target =
        ToolTarget::new(place.item.clone(), place.message.clone(), native.to_owned()).ok()?;
    content(key, &place, true, update(target)?)
}

pub(crate) fn usage(counts: TokenCounts) -> Usage {
    // Codex counts cached input inside input, and reasoning inside output.
    let cached = counts
        .cached_input_tokens
        .saturating_add(counts.cache_write_input_tokens);
    Usage {
        input: counts.input_tokens.saturating_sub(cached) as f64,
        output: counts
            .output_tokens
            .saturating_sub(counts.reasoning_output_tokens) as f64,
        reasoning: counts.reasoning_output_tokens as f64,
        cache_read: counts.cached_input_tokens as f64,
        cache_write: counts.cache_write_input_tokens as f64,
    }
}

/// File changes from one wire report, in report order.
fn file_changes(changes: &[Value]) -> Vec<harness_api::FileDiff> {
    changes
        .iter()
        .filter_map(|change| serde_json::from_value::<FileChange>(change.clone()).ok())
        .map(|change| items::file_diff(&change))
        .collect()
}

impl Shared {
    /// Reports one known notification whose payload does not decode, once per
    /// method, and asks for a refresh so the thread is re-read.
    fn malformed(&self, inner: &mut Inner, method: &str, session: &SessionId) {
        if inner.malformed_methods.len() >= 32 || !inner.malformed_methods.insert(method.to_owned())
        {
            return;
        }
        let bounded: String = method.chars().take(64).collect();
        if let Ok(diagnostic) = Diagnostic::new("codex.notification".into(), bounded, false) {
            inner.emit(change(ServerChange::SessionDiagnostic {
                session: session.clone(),
                diagnostic,
            }));
        }
        inner.emit(change(ServerChange::Reload));
    }

    fn file_patch(&self, inner: &mut Inner, key: &SessionKey, method: &str, params: &Value) {
        let (Some(turn), Some(id), Some(changes)) = (
            string(params, "turnId"),
            string(params, "itemId"),
            params.get("changes").and_then(Value::as_array),
        ) else {
            self.malformed(inner, method, key.session());
            return;
        };
        // A patch update is a real report even when its item is no longer
        // tracked, so it reaches the turn before the early return below.
        let files = file_changes(changes);
        inner
            .thread(key.session().as_str())
            .diffs
            .record_items(turn, id, &files);
        let slot = (key.session().to_string(), turn.to_owned(), id.to_owned());
        let Some(paths) = inner.changing.get_mut(&slot) else {
            return;
        };
        let raw = json!({
            "type": "fileChange",
            "id": id,
            "status": "inProgress",
            "changes": changes,
        });
        let Some(event) = items::item_record(key, turn, raw)
            .and_then(|record| entry_update(key, record, ConversationChange::EntryReplaced))
        else {
            return;
        };
        *paths = changes
            .iter()
            .filter_map(|change| string(change, "path").map(str::to_owned))
            .collect();
        inner.emit(event);
    }

    fn item(
        &self,
        inner: &mut Inner,
        key: &SessionKey,
        method: &str,
        params: &Value,
        completed: bool,
    ) {
        let (Some(turn), Some(raw)) = (
            string(params, "turnId"),
            params.get("item").filter(|item| item.is_object()),
        ) else {
            self.malformed(inner, method, key.session());
            return;
        };
        let kind = string(raw, "type").unwrap_or_default();
        let id = string(raw, "id").unwrap_or_default();
        let slot = (key.session().to_string(), turn.to_owned(), id.to_owned());
        if kind == "fileChange" {
            if completed {
                inner.changing.remove(&slot);
            } else if let Some(changes) = raw.get("changes").and_then(Value::as_array) {
                let paths = changes
                    .iter()
                    .filter_map(|change| string(change, "path").map(str::to_owned))
                    .collect();
                inner.changing.insert(slot, paths);
            }
            if let Some(changes) = raw.get("changes").and_then(Value::as_array) {
                let files = file_changes(changes);
                inner
                    .thread(key.session().as_str())
                    .diffs
                    .record_items(turn, id, &files);
            }
        }
        if kind == "contextCompaction" {
            let session = key.session().clone();
            inner.emit(change(if completed {
                ServerChange::CompactionEnded { session }
            } else {
                ServerChange::CompactionStarted {
                    session,
                    input: None,
                }
            }));
        }
        let Some(record) = items::item_record(key, turn, raw.clone()) else {
            return;
        };
        let wrap = if completed {
            ConversationChange::EntryReplaced
        } else {
            ConversationChange::EntryStarted
        };
        if let Some(event) = entry_update(key, record, wrap) {
            inner.emit(event);
        }
        let session = key.session().clone();
        if matches!(kind, "commandExecution" | "mcpToolCall" | "dynamicToolCall") {
            inner.emit(change(if completed {
                ServerChange::ToolFinished { session }
            } else {
                ServerChange::ToolCalled { session }
            }));
        }
    }

    fn turn(&self, inner: &mut Inner, key: &SessionKey, method: &str, params: &Value) {
        let Some(turn) = params
            .get("turn")
            .and_then(|turn| serde_json::from_value::<Turn>(turn.clone()).ok())
        else {
            self.malformed(inner, method, key.session());
            return;
        };
        let session = key.session().clone();
        let thread = inner.thread(session.as_str());
        thread.execution_revision += 1;
        if turn.status == TurnStatus::InProgress {
            if thread.finished.as_deref() == Some(turn.id.as_str()) {
                return;
            }
            thread.status = Some(ThreadStatus::Active);
            thread.active = Some(turn.id.clone());
            thread.started = Some(turn.id);
            inner.emit(change(ServerChange::SessionExecution {
                session,
                phase: ExecutionPhase::Started,
            }));
        } else {
            let newer_turn = thread.active.as_deref().is_some_and(|id| id != turn.id);
            if !newer_turn {
                thread.active = None;
                thread.status = Some(ThreadStatus::Idle);
            }
            thread.finished = Some(turn.id.clone());
            thread.provisional = None;
            // A finished turn with no report at all had no file changes.
            inner.thread(session.as_str()).diffs.record_end(&turn.id);
            inner.changing.retain(|(owner, active_turn, _), _| {
                owner != session.as_str() || active_turn != &turn.id
            });
            let phase = match turn.status {
                TurnStatus::Completed => ExecutionPhase::Succeeded,
                TurnStatus::Interrupted => ExecutionPhase::Interrupted,
                _ => ExecutionPhase::Failed,
            };
            if let Some(end) = items::turn_end(key, &turn) {
                let record = HistoryRecord::Entry(Box::new(end));
                if let Some(event) = entry_update(key, record, ConversationChange::EntryReplaced) {
                    inner.emit(event);
                }
            }
            if newer_turn {
                return;
            }
            inner.emit(change(ServerChange::SessionExecution {
                session: session.clone(),
                phase,
            }));
            // Reconciles the transcript with what Codex stored.
            inner.emit(change(ServerChange::SessionIdle { session }));
        }
        self.turns.send_modify(|count| *count += 1);
    }

    fn resolved(inner: &mut Inner, thread: &str, id: &Value) {
        let Some(key) = inner
            .requests
            .iter()
            .find(|(_, open)| open.thread == thread && &open.rpc == id)
            .map(|(key, _)| key.clone())
        else {
            return;
        };
        let Some(open) = inner.requests.remove(&key) else {
            return;
        };
        if let Some(resolution) = open.resolution {
            let _ = resolution.send(());
        }
        let event = match open.ask {
            Ask::Approval(request, _) | Ask::Grant(request, _) => ServerChange::PermissionReplied {
                session: request.session_id,
                request: request.id,
            },
            Ask::Questions(form) | Ask::Elicitation(form) => ServerChange::FormCancelled {
                session: form.session_id,
                form: form.id,
            },
        };
        inner.emit(change(event));
    }

    /// Re-reads readiness after Codex reports an account change.
    fn check_account(self: &Arc<Self>) {
        let Some(rpc) = self.rpc.get().cloned() else {
            return;
        };
        let shared = Arc::clone(self);
        tokio::spawn(async move {
            let answer = rpc
                .call(
                    "account/read",
                    json!({ "refreshToken": false }),
                    Duration::from_secs(30),
                )
                .await;
            let account = answer
                .ok()
                .and_then(|value| serde_json::from_value::<Account>(value).ok());
            if account
                .is_some_and(|account| account.requires_openai_auth && account.account.is_none())
            {
                shared.lock().close(BackendError::new(
                    ErrorKind::Unauthorized,
                    format!("{NEEDS_EXTERNAL_SETUP}: it is no longer signed in"),
                ));
            }
        });
    }

    fn apply(&self, method: &str, params: &Value) {
        // A skill catalog change names no session. It invalidates the
        // adapter's listing cache and is published as a catalog change, so an
        // owner that caches skills can re-read them.
        if method == "skills/changed" {
            self.skills_stale.store(true, Ordering::Release);
            let mut inner = self.lock();
            inner.emit(change(ServerChange::CatalogChanged {
                kind: CatalogChangeKind::Skills,
                server: None,
            }));
            return;
        }
        let mut inner = self.lock();
        let inner = &mut *inner;
        if method == "serverRequest/resolved" {
            if let (Some(thread), Some(id)) = (string(params, "threadId"), params.get("requestId"))
            {
                Self::resolved(inner, thread, id);
            }
            return;
        }
        let thread = string(params, "threadId")
            .or_else(|| params.get("thread").and_then(|thread| string(thread, "id")));
        let Some(session) = thread.and_then(|thread| SessionId::try_new(thread).ok()) else {
            self.unknown(inner, method);
            return;
        };
        let key = SessionKey::new(self.server, session.clone());
        let event = match method {
            "item/started" => return self.item(inner, &key, method, params, false),
            "item/completed" => return self.item(inner, &key, method, params, true),
            "item/fileChange/patchUpdated" => {
                return self.file_patch(inner, &key, method, params);
            }
            "turn/started" | "turn/completed" => return self.turn(inner, &key, method, params),
            "item/agentMessage/delta" | "item/plan/delta" => {
                if !has_strings(params, &["turnId", "itemId", "delta"]) {
                    self.malformed(inner, method, &session);
                } else if let Some(event) = text_delta(&key, params, TextKind::Answer) {
                    inner.emit(event);
                }
                return;
            }
            "item/reasoning/summaryTextDelta" => {
                if !has_strings(params, &["turnId", "itemId", "delta"]) {
                    self.malformed(inner, method, &session);
                } else if let Some(event) = text_delta(&key, params, TextKind::Reasoning) {
                    inner.emit(event);
                }
                return;
            }
            "item/mcpToolCall/progress" => {
                if !has_strings(params, &["turnId", "itemId", "message"]) {
                    self.malformed(inner, method, &session);
                } else if let Some(event) = tool_update(&key, params, |target| {
                    let message = items::bounded(string(params, "message")?.to_owned());
                    Some(ConversationChange::ToolProgress {
                        title: None,
                        target,
                        metadata: DataValue::Object(
                            [("progress".to_owned(), DataValue::Text(message))].into(),
                        ),
                        changes: Vec::new(),
                    })
                }) {
                    inner.emit(event);
                }
                return;
            }
            "item/commandExecution/outputDelta" => {
                if !has_strings(params, &["turnId", "itemId", "delta"]) {
                    self.malformed(inner, method, &session);
                } else if let Some(event) = tool_update(&key, params, |target| {
                    Some(ConversationChange::ToolOutputDelta {
                        target,
                        delta: items::bounded(string(params, "delta")?.to_owned()),
                    })
                }) {
                    inner.emit(event);
                }
                return;
            }
            "turn/plan/updated" => {
                let valid = string(params, "turnId").is_some()
                    && params
                        .get("plan")
                        .and_then(Value::as_array)
                        .is_some_and(|steps| {
                            steps.iter().all(|step| {
                                string(step, "step").is_some() && string(step, "status").is_some()
                            })
                        });
                if !valid {
                    self.malformed(inner, method, &session);
                    return;
                }
                match plan(session.clone(), params) {
                    Some(event) => event,
                    None => return,
                }
            }
            "turn/diff/updated" => {
                if !has_strings(params, &["turnId", "diff"]) {
                    self.malformed(inner, method, &session);
                    return;
                }
                let (Some(turn), Some(diff)) = (string(params, "turnId"), string(params, "diff"))
                else {
                    return;
                };
                // The daemon's aggregate is the turn's best report; an
                // unattributed body is kept in the event only.
                inner.thread(session.as_str()).diffs.record_live(turn, diff);
                ServerChange::TurnDiff {
                    session,
                    turn: turn.to_owned(),
                    diff: items::bounded(diff.to_owned()),
                }
            }
            "thread/goal/updated" => {
                let Some(goal) = params
                    .get("goal")
                    .and_then(|value| crate::goals::decode_update(session.as_str(), value).ok())
                else {
                    self.unknown(inner, method);
                    return;
                };
                ServerChange::NativeGoalChanged {
                    session,
                    goal: Some(goal),
                }
            }
            "thread/goal/cleared" => ServerChange::NativeGoalChanged {
                session,
                goal: None,
            },
            "thread/started" => ServerChange::SessionCreated,
            "thread/status/changed" => {
                let status = params
                    .get("status")
                    .and_then(|status| serde_json::from_value(status.clone()).ok());
                let thread = inner.thread(session.as_str());
                thread.execution_revision += 1;
                thread.status = status;
                let status = match status {
                    Some(ThreadStatus::Active) => SessionStatus::Busy,
                    Some(ThreadStatus::Idle) => {
                        thread.active = None;
                        SessionStatus::Idle
                    }
                    Some(ThreadStatus::NotLoaded) => {
                        thread.loaded = false;
                        thread.active = None;
                        return;
                    }
                    _ => SessionStatus::Unknown,
                };
                ServerChange::SessionStatus { session, status }
            }
            "thread/closed" => {
                let thread = inner.thread(session.as_str());
                thread.execution_revision += 1;
                thread.status = Some(ThreadStatus::NotLoaded);
                thread.loaded = false;
                thread.active = None;
                return;
            }
            "thread/archived" | "thread/unarchived" => {
                let archived = method == "thread/archived";
                inner.thread(session.as_str()).archived = archived;
                ServerChange::SessionArchived { session, archived }
            }
            "thread/deleted" => {
                inner.threads.remove(session.as_str());
                ServerChange::SessionDeleted { session }
            }
            "thread/name/updated" => match string(params, "threadName") {
                Some(title) => ServerChange::SessionRenamed {
                    session,
                    title: title.to_owned(),
                },
                None => ServerChange::SessionCreated,
            },
            "thread/reverted" | "thread/compacted" => ServerChange::SessionIdle { session },
            "thread/tokenUsage/updated" => {
                let total = params
                    .pointer("/tokenUsage/total")
                    .and_then(|total| serde_json::from_value(total.clone()).ok());
                match total {
                    Some(total) => {
                        inner.thread(session.as_str()).usage = Some(usage(total));
                    }
                    None => self.malformed(inner, method, &session),
                }
                return;
            }
            "error" => {
                if params.get("willRetry").and_then(Value::as_bool) != Some(true) {
                    // The failed turn reports the same error.
                    return;
                }
                let message = params
                    .pointer("/error/message")
                    .and_then(Value::as_str)
                    .unwrap_or("Codex is retrying")
                    .to_owned();
                ServerChange::SessionStatus {
                    session,
                    status: SessionStatus::Retry {
                        attempt: 0,
                        message,
                        next_ms: 0,
                    },
                }
            }
            _ => return self.unknown(inner, method),
        };
        inner.emit(change(event));
    }

    /// Reports each unrecognized method once, without its payload.
    fn unknown(&self, inner: &mut Inner, method: &str) {
        if IGNORED.contains(&method) || method == "account/updated" {
            return;
        }
        if inner.unknown_methods.len() < 32 && inner.unknown_methods.insert(method.to_owned()) {
            let bounded: String = method.chars().take(64).collect();
            inner.emit(change(ServerChange::Unknown(bounded)));
        }
    }

    /// Holds one server request for a person, or refuses it.
    fn open(&self, rpc: Value, method: &str, params: &Value) -> Option<()> {
        let thread = string(params, "threadId")?;
        let session = SessionId::try_new(thread).ok()?;
        let mut inner = self.lock();
        if inner.requests.len() >= MAX_OPEN_REQUESTS {
            return None;
        }
        let id = inner.next_request_id(self.epoch);
        let reason = string(params, "reason").map(str::to_owned);
        let permission = |action: &str, resources: Vec<String>| {
            PermissionRequest::new(
                PermissionId::try_new(&id).ok()?,
                session.clone(),
                action.to_owned(),
                resources.clone(),
                resources,
                reason.clone(),
                vec![
                    PermissionReply::Once,
                    PermissionReply::Always,
                    PermissionReply::Reject,
                ],
                // Codex `acceptForSession` remembers for the session.
                Some(harness_api::PermissionScope::Session),
            )
            .ok()
        };
        let ask = match method {
            "item/commandExecution/requestApproval" => {
                let mut resources: Vec<String> = string(params, "command")
                    .into_iter()
                    .map(str::to_owned)
                    .collect();
                if let Some(network) = params
                    .get("networkApprovalContext")
                    .filter(|v| !v.is_null())
                {
                    resources.push(format!("network: {network}"));
                }
                approval(permission("shell", resources)?, params)?
            }
            "item/fileChange/requestApproval" => {
                let slot = (
                    thread.to_owned(),
                    string(params, "turnId")?.to_owned(),
                    string(params, "itemId")?.to_owned(),
                );
                let mut resources = inner.changing.get(&slot).cloned().unwrap_or_default();
                if let Some(root) = string(params, "grantRoot") {
                    resources.push(format!("write access under {root}"));
                }
                approval(permission("edit", resources)?, params)?
            }
            "item/permissions/requestApproval" => {
                let profile = params.get("permissions")?.clone();
                let resources = profile
                    .as_object()?
                    .iter()
                    .filter(|(_, value)| !value.is_null())
                    .map(|(name, value)| format!("{name}: {value}"))
                    .collect();
                Ask::Grant(permission("permissions", resources)?, profile)
            }
            "item/tool/requestUserInput" => Ask::Questions(questions(&id, &session, params)?),
            "mcpServer/elicitation/request" => {
                Ask::Elicitation(elicitation(&id, &session, params)?)
            }
            _ => return None,
        };
        let event = match &ask {
            Ask::Approval(request, _) | Ask::Grant(request, _) => {
                ServerChange::PermissionAsked(request.clone())
            }
            Ask::Questions(form) | Ask::Elicitation(form) => {
                ServerChange::FormCreated(form.clone())
            }
        };
        inner.requests.insert(
            id,
            OpenRequest {
                rpc,
                thread: thread.to_owned(),
                ask,
                resolution: None,
            },
        );
        inner.emit(change(event));
        Some(())
    }
}

/// Narrows an approval to the decisions Codex offers. Offers Sandcat cannot
/// express, such as policy amendments, are not shown. `None` refuses a request
/// that offers nothing it can express.
fn approval(mut request: PermissionRequest, params: &Value) -> Option<Ask> {
    let Some(offered) = params.get("availableDecisions").and_then(Value::as_array) else {
        return Some(Ask::Approval(request, "decline"));
    };
    let offers = |word: &str| offered.iter().any(|value| value.as_str() == Some(word));
    // `cancel` also stops the turn; it rejects only when nothing gentler does.
    let reject = ["decline", "cancel"].into_iter().find(|word| offers(word));
    request.decisions.retain(|reply| match reply {
        PermissionReply::Once => offers("accept"),
        PermissionReply::Always => offers("acceptForSession"),
        PermissionReply::Reject => reject.is_some(),
        // Plan approvals are not Codex decisions; never offered here.
        PermissionReply::ApproveAuto | PermissionReply::ApproveAsk => false,
    });
    if request.decisions.is_empty() {
        return None;
    }
    if !request.decisions.contains(&PermissionReply::Always) {
        request.save.clear();
        request.remember_scope = None;
    }
    Some(Ask::Approval(request, reject.unwrap_or("decline")))
}

fn questions(id: &str, session: &SessionId, params: &Value) -> Option<FormInfo> {
    let questions = params.get("questions")?.as_array()?;
    let fields = questions
        .iter()
        .map(|question| {
            let open = question.get("isOther").and_then(Value::as_bool) == Some(true);
            let secret = question.get("isSecret").and_then(Value::as_bool) == Some(true);
            let choices: Vec<FormOption> = question
                .get("options")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(|option| {
                    let label = string(option, "label")?.to_owned();
                    Some(FormOption {
                        value: label.clone(),
                        label,
                        description: string(option, "description").map(str::to_owned),
                    })
                })
                .collect();
            // Without choices, typed text is the only possible answer.
            let custom = open || choices.is_empty();
            Some(FormField {
                key: string(question, "id")?.to_owned(),
                // Sandcat has no protected entry field, so a secret question
                // is one it cannot answer.
                kind: if secret { "secret" } else { "string" }.to_owned(),
                title: string(question, "header").map(str::to_owned),
                description: string(question, "question").map(str::to_owned),
                required: true,
                hidden: false,
                options: choices,
                multiline: false,
                when: Vec::new(),
                default: None,
                custom,
                url: None,
            })
        })
        .collect::<Option<Vec<_>>>()?;
    Some(FormInfo {
        id: FormId::try_new(id).ok()?,
        session_id: session.clone(),
        title: "Codex has a question".to_owned(),
        fields,
    })
}

fn elicitation(id: &str, session: &SessionId, params: &Value) -> Option<FormInfo> {
    // A URL elicitation needs a browser flow Sandcat does not run.
    let schema = params.get("requestedSchema")?;
    let required: Vec<&str> = schema
        .get("required")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    let option = |value: &Value| {
        let value = value.as_str()?.to_owned();
        Some(FormOption {
            label: value.clone(),
            value,
            description: None,
        })
    };
    let fields = schema
        .get("properties")?
        .as_object()?
        .iter()
        .map(|(key, field)| {
            let many = field.pointer("/items/enum").and_then(Value::as_array);
            let one = field.get("enum").and_then(Value::as_array);
            let kind = match string(field, "type") {
                Some("string") => "string",
                Some("number") => "number",
                Some("integer") => "integer",
                Some("boolean") => "boolean",
                Some("array") if many.is_some() => "multiselect",
                _ => "unsupported",
            };
            FormField {
                key: key.clone(),
                kind: kind.to_owned(),
                title: string(field, "title").map(str::to_owned),
                description: string(field, "description").map(str::to_owned),
                required: required.contains(&key.as_str()),
                hidden: false,
                options: many
                    .or(one)
                    .into_iter()
                    .flatten()
                    .filter_map(option)
                    .collect(),
                multiline: false,
                when: Vec::new(),
                default: None,
                custom: false,
                url: None,
            }
        })
        .collect();
    let server = string(params, "serverName")?;
    let message = string(params, "message").unwrap_or_default();
    Some(FormInfo {
        id: FormId::try_new(id).ok()?,
        session_id: session.clone(),
        title: format!("{server}: {message}"),
        fields,
    })
}

/// The handler the reader task calls.
pub(crate) struct Incoming(pub Arc<Shared>);

impl Handler for Incoming {
    fn notification(&self, method: &str, params: Value) {
        if method == "account/updated" {
            self.0.lock().emit(change(ServerChange::AccountChanged));
            self.0.check_account();
        }
        self.0.apply(method, &params);
    }

    fn request(&self, id: Value, method: &str, params: Value) -> Option<Result<Value, Value>> {
        match self.0.open(id, method, &params) {
            Some(()) => None,
            // An error is never an approval.
            None => Some(Err(json!({
                "code": -32601,
                "message": format!("Sandcat does not support {method}"),
            }))),
        }
    }

    fn closed(&self, reason: &str) {
        self.0
            .lock()
            .close(BackendError::new(ErrorKind::Transport, reason));
        self.0.turns.send_modify(|count| *count += 1);
    }
}

#[cfg(test)]
mod tests {
    use super::questions;
    use super::text_delta;
    use super::usage;
    use crate::wire::TokenCounts;
    use harness_api::ConversationChange;
    use harness_api::ServerEvent;
    use harness_api::TextKind;
    use identity::{ServerId, SessionId, SessionKey};

    #[test]
    fn usage_saturates_on_untrusted_counts() {
        let counts = TokenCounts {
            input_tokens: 10,
            cached_input_tokens: u64::MAX,
            cache_write_input_tokens: u64::MAX,
            output_tokens: 5,
            reasoning_output_tokens: 2,
        };
        let usage = usage(counts);
        assert_eq!(usage.input, 0.0);
        assert_eq!(usage.output, 3.0);
    }

    fn part_of(event: Option<ServerEvent>) -> String {
        let event = event.expect("a content event");
        let update = event.content.expect("a content update");
        let conversation = update
            .event
            .expect("a valid conversation event")
            .expect("a conversation event");
        match conversation.change() {
            ConversationChange::TextDelta { target, .. } => target.part().as_str().to_owned(),
            other => panic!("expected a text delta, got {other:?}"),
        }
    }

    #[test]
    fn streamed_text_is_named_by_codex_item_ids_not_positions() {
        let session = SessionId::try_new("thr_1").expect("valid session");
        let key = SessionKey::new(ServerId::new(), session);
        let delta = |item: &str, summary: Option<u64>| {
            let mut params = serde_json::json!({"turnId": "turn_1", "itemId": item, "delta": "x"});
            if let Some(index) = summary {
                params["summaryIndex"] = serde_json::json!(index);
            }
            params
        };
        assert_eq!(
            part_of(text_delta(&key, &delta("msg4", None), TextKind::Answer)),
            "msg4"
        );
        assert_eq!(
            part_of(text_delta(
                &key,
                &delta("rs4", Some(0)),
                TextKind::Reasoning
            )),
            "rs4/summary/0"
        );
        assert_eq!(
            part_of(text_delta(
                &key,
                &delta("rs4", Some(1)),
                TextKind::Reasoning
            )),
            "rs4/summary/1",
            "a later summary section keeps its own part when earlier ones are absent"
        );
    }

    #[test]
    fn a_question_keeps_its_choices_when_other_answers_are_allowed() {
        let session = SessionId::try_new("thr_1").expect("valid session");
        let form = questions(
            "7",
            &session,
            &serde_json::json!({"questions": [
                {"id": "db", "header": "Database", "question": "Which?", "isOther": true,
                 "options": [{"label": "Postgres", "description": "Big."}, {"label": "SQLite"}]},
                {"id": "env", "question": "Where?", "isOther": false,
                 "options": [{"label": "Local"}]},
                {"id": "name", "question": "Name?", "options": null},
            ]}),
        )
        .expect("valid questions");
        let summary: Vec<_> = form
            .fields
            .iter()
            .map(|field| (field.key.as_str(), field.options.len(), field.custom))
            .collect();
        assert_eq!(
            summary,
            [("db", 2, true), ("env", 1, false), ("name", 0, true)]
        );
        assert_eq!(form.fields[0].description.as_deref(), Some("Which?"));
        assert_eq!(
            form.fields[0].options[0].description.as_deref(),
            Some("Big.")
        );
    }
}
