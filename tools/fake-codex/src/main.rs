//! A scripted `codex app-server`. It keeps threads in memory, runs no model and
//! executes nothing.
//!
//! A turn echoes its input. These words change it: `ASK` requests a command
//! approval, `SLOW` leaves the turn running until it is steered or interrupted,
//! `STRANGE` sends a request no client supports, `PLAN` reports a plan and a diff,
//! `EDIT` reports a file change, `LIVEDIFF` sends an aggregated turn diff,
//! `EMPTYDIFF` reports an empty one and `CRASH` exits.
//!
//! `FAKE_CODEX_VERSION`, `FAKE_CODEX_SIGNED_OUT` and
//! `FAKE_CODEX_CUSTOM_PROVIDER` change the handshake.
//! `FAKE_CODEX_INIT_MALFORMED` empties the initialize result and
//! `FAKE_CODEX_ACCOUNT_FAILS` refuses `account/read`.
//! `FAKE_CODEX_THREAD_LIST_FAILS` refuses `thread/list` and
//! `FAKE_CODEX_THREAD_LIST_MALFORMED` answers it with a thread missing its
//! required fields.
//! `FAKE_CODEX_GOALS_UNSUPPORTED`, `FAKE_CODEX_REVIEW_UNSUPPORTED` and
//! `FAKE_CODEX_GOAL_MALFORMED` shape what the capability probes see.
//! `FAKE_CODEX_TURNS_LIST_UNSUPPORTED` makes `thread/turns/list` refuse an
//! empty thread with `-32601`, the legacy behavior some tests still pin.
//! `FAKE_CODEX_TURNS_LIST_UNMATERIALIZED` refuses it with `-32600` instead,
//! as Codex 0.179 does before a thread's first user message.
//! `FAKE_CODEX_MCP_EMPTY`, `FAKE_CODEX_MCP_FAILED`, `FAKE_CODEX_MCP_PAGED`
//! and `FAKE_CODEX_MCP_UNSUPPORTED` shape `mcpServerStatus/list`.

use std::collections::HashMap;
use std::io::BufRead;
use std::io::Write;
use std::sync::mpsc;
use std::time::Duration;

use serde_json::json;
use serde_json::Value;

struct Turn {
    id: String,
    status: &'static str,
    items: Vec<Value>,
}

struct Thread {
    id: String,
    cwd: String,
    name: Option<String>,
    archived: bool,
    turns: Vec<Turn>,
    /// Effective model, including the fake's default.
    model: Option<String>,
    /// Effective approval policy, in the daemon's spelling.
    approval: String,
    /// Effective sandbox tag, in the SandboxPolicy spelling.
    sandbox: String,
}

impl Thread {
    fn value(&self) -> Value {
        let active = self.turns.last().is_some_and(|t| t.status == "inProgress");
        json!({
            "id": self.id,
            "cwd": self.cwd,
            "name": self.name,
            "preview": "",
            "updatedAt": 1_700_000_000,
            "source": "appServer",
            "model": self.model,
            "status": { "type": if active { "active" } else { "idle" } },
        })
    }
}

/// The tagged SandboxPolicy object a start or resume response reports.
fn sandbox_policy(tag: &str) -> Value {
    match tag {
        "workspaceWrite" => json!({ "type": "workspaceWrite", "writableRoots": [],
            "networkAccess": false, "excludeTmpdirEnvVar": false, "excludeSlashTmp": false }),
        "dangerFullAccess" => json!({ "type": "dangerFullAccess" }),
        _ => json!({ "type": "readOnly", "networkAccess": false }),
    }
}

/// Normalizes a thread/start string mode or a turn/start policy tag.
fn sandbox_tag(value: &str) -> &'static str {
    match value {
        "workspace-write" | "workspaceWrite" => "workspaceWrite",
        "danger-full-access" | "dangerFullAccess" => "dangerFullAccess",
        _ => "readOnly",
    }
}

/// The thread/start or thread/resume response: the thread plus the
/// effective settings the real daemon reports beside it.
fn envelope(thread: &Thread) -> Value {
    json!({
        "thread": thread.value(),
        "model": thread.model,
        "modelProvider": "fake",
        "reasoningEffort": null,
        "approvalPolicy": thread.approval,
        "sandbox": sandbox_policy(&thread.sandbox),
    })
}

#[derive(Default)]
struct Server {
    threads: Vec<Thread>,
    goals: HashMap<String, Value>,
    next: u32,
    /// Server requests awaiting answers, by id: each entry keeps its
    /// own thread and purpose, so a second approval or tool request
    /// never overwrites the first (OC-08#5).
    waiting: Vec<(Value, String, &'static str)>,
    /// Threads whose review turns have been started and replied to but
    /// not yet completed, in start order. Completion is deferred to a
    /// later loop turn so a message queued on stdin (an interrupt, say)
    /// is handled first.
    pending_review: Vec<String>,
    /// The skill catalog, as `SkillMetadata` objects.
    skills: Vec<Value>,
    /// Extra roots the client set, reported back as one skill each.
    extra_roots: Vec<String>,
    /// How many listings asked to bypass the cache.
    skill_reloads: u32,
}

/// The catalog a fresh fake reports. One skill is enabled and one is not, and
/// each carries a field the adapter's neutral model does not name.
fn default_skills() -> Vec<Value> {
    vec![
        json!({
            "name": "review",
            "description": "Review the diff",
            "path": "/work/.codex/skills/review/SKILL.md",
            "scope": "repo",
            "enabled": true,
            "shortDescription": "Review",
            "pluginId": "guard@market",
            "futureSkillField": { "nested": true },
        }),
        json!({
            "name": "deploy",
            "description": "Ship the release",
            "path": "/work/.codex/skills/deploy/SKILL.md",
            "scope": "user",
            "enabled": false,
        }),
    ]
}

fn send(message: &Value) {
    let mut output = std::io::stdout().lock();
    // A closed pipe means the client is gone.
    if writeln!(output, "{message}")
        .and_then(|()| output.flush())
        .is_err()
    {
        std::process::exit(0);
    }
}

/// Appends one received message to `FAKE_CODEX_METHOD_LOG`, when set, so a
/// test can assert on every method a connection sent.
fn record_method(method: &str, params: &Value) {
    let Some(path) = std::env::var_os("FAKE_CODEX_METHOD_LOG") else {
        return;
    };
    let line = json!({ "method": method, "params": params });
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        drop(writeln!(file, "{line}"));
    }
}

fn notify(method: &str, params: &Value) {
    send(&json!({ "method": method, "params": params }));
}

fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value.get(key).and_then(Value::as_str).unwrap_or_default()
}

fn item_event(method: &str, thread: &str, turn: &str, item: &Value) {
    notify(
        method,
        &json!({ "threadId": thread, "turnId": turn, "item": item }),
    );
}

impl Server {
    fn id(&mut self, kind: &str) -> String {
        self.next += 1;
        // A test may pin the middle part so two children issue equal ids.
        let run =
            std::env::var("FAKE_CODEX_RUN").unwrap_or_else(|_| std::process::id().to_string());
        format!("{kind}-{run}-{}", self.next)
    }

    fn thread(&mut self, id: &str) -> Option<&mut Thread> {
        self.threads.iter_mut().find(|thread| thread.id == id)
    }

    /// Records an item in the running turn and reports both its edges.
    fn add(&mut self, thread: &str, item: Value) {
        let Some(turn) = self.thread(thread).and_then(|t| t.turns.last_mut()) else {
            return;
        };
        item_event("item/started", thread, &turn.id, &item);
        item_event("item/completed", thread, &turn.id, &item);
        turn.items.push(item);
    }

    fn say(&mut self, thread: &str, words: &str) {
        let id = self.id("item");
        let Some(turn) = self.thread(thread).and_then(|t| t.turns.last()) else {
            return;
        };
        let turn = turn.id.clone();
        let started = json!({ "type": "agentMessage", "id": id, "text": "" });
        item_event("item/started", thread, &turn, &started);
        for word in words.split_inclusive(' ') {
            notify(
                "item/agentMessage/delta",
                &json!({ "threadId": thread, "turnId": turn, "itemId": id, "delta": word }),
            );
        }
        let done = json!({ "type": "agentMessage", "id": id, "text": words,
            "phase": "final_answer" });
        item_event("item/completed", thread, &turn, &done);
        if let Some(turn) = self.thread(thread).and_then(|t| t.turns.last_mut()) {
            turn.items.push(done);
        }
    }

    fn finish(&mut self, thread: &str, status: &'static str) {
        self.pending_review.retain(|pending| pending != thread);
        let Some(turn) = self.thread(thread).and_then(|t| t.turns.last_mut()) else {
            return;
        };
        turn.status = status;
        notify(
            "turn/completed",
            &json!({ "threadId": thread,
                "turn": { "id": turn.id, "status": status, "completedAt": 1_700_000_001 } }),
        );
        notify(
            "thread/status/changed",
            &json!({ "threadId": thread, "status": { "type": "idle" } }),
        );
    }

    /// Completes a deferred review turn, unless a later message (an
    /// interrupt) already finished it.
    fn complete_pending_review(&mut self) {
        let pending = std::mem::take(&mut self.pending_review);
        for thread_id in pending {
            let active = self
                .thread(&thread_id)
                .and_then(|thread| thread.turns.last())
                .is_some_and(|turn| turn.status == "inProgress");
            if active {
                self.finish(&thread_id, "completed");
            }
        }
    }

    fn run(&mut self, thread: &str, params: &Value, applied: Option<&(String, String)>) -> Value {
        let words = params
            .pointer("/input/0/text")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let turn_id = self.id("turn");
        let user = json!({ "type": "userMessage", "id": self.id("item"),
            "clientId": params.get("clientUserMessageId"), "content": params.get("input") });
        let Some(target) = self.thread(thread) else {
            return Value::Null;
        };
        target.turns.push(Turn {
            id: turn_id.clone(),
            status: "inProgress",
            items: Vec::new(),
        });
        let turn = json!({ "id": turn_id, "status": "inProgress" });
        send(&json!({ "id": params.get("requestId"), "result": { "turn": turn } }));
        notify("turn/started", &json!({ "threadId": thread, "turn": turn }));
        self.add(thread, user);
        if words.contains("CRASH") {
            std::process::exit(3);
        } else if words.contains("ASK") {
            let id = json!(self.id("approval"));
            send(
                &json!({ "id": id, "method": "item/commandExecution/requestApproval",
                "params": { "threadId": thread, "turnId": turn_id, "itemId": "cmd",
                    "command": "rm -r build", "startedAtMs": 0,
                    "availableDecisions": ["accept", "cancel"] } }),
            );
            self.waiting.push((id, thread.to_owned(), "approval"));
        } else if words.contains("ACCOUNT") {
            notify("account/updated", &json!({ "authMode": "apikey" }));
            self.finish(thread, "completed");
        } else if words.contains("STRANGE") {
            let id = json!("strange-1");
            send(&json!({ "id": id, "method": "item/tool/call",
                "params": { "threadId": thread } }));
            self.waiting.push((id, thread.to_owned(), "strange"));
        } else if !words.contains("SLOW") {
            if words.contains("PLAN") {
                notify(
                    "turn/plan/updated",
                    &json!({ "threadId": thread, "turnId": turn_id, "explanation": null,
                        "plan": [{ "step": "look", "status": "inProgress" }] }),
                );
                notify(
                    "turn/diff/updated",
                    &json!({ "threadId": thread, "turnId": turn_id, "diff": "+one" }),
                );
            }
            if words.contains("EDIT") {
                // One unique path per turn, so a range test can count turns.
                let path = format!("src/{turn_id}.rs");
                let diff = format!("--- a/{path}\n+++ b/{path}\n@@ -1 +1 @@\n-old\n+new\n");
                let id = self.id("item");
                self.add(
                    thread,
                    json!({ "type": "fileChange", "id": id, "status": "completed",
                        "changes": [{ "path": path, "kind": { "type": "update" },
                            "diff": diff }] }),
                );
            }
            if words.contains("LIVEDIFF") {
                notify(
                    "turn/diff/updated",
                    &json!({ "threadId": thread, "turnId": turn_id,
                        "diff": "--- a/src/live.rs\n+++ b/src/live.rs\n@@ -1 +1 @@\n-before\n+after\n" }),
                );
            }
            if words.contains("EMPTYDIFF") {
                notify(
                    "turn/diff/updated",
                    &json!({ "threadId": thread, "turnId": turn_id, "diff": "" }),
                );
            }
            let mut echoed = format!("echo: {words}");
            if let Some((approval, sandbox)) = applied {
                // The request's per-turn override is visible in the answer,
                // so a client test can prove it reached the wire.
                echoed.push_str(&format!(" [approval={approval} sandbox={sandbox}]"));
            }
            self.say(thread, &echoed);
            self.finish(thread, "completed");
        }
        Value::Null
    }

    fn answered(&mut self, id: &Value, message: &Value) {
        let Some(position) = self
            .waiting
            .iter()
            .position(|(expected, _, _)| expected == id)
        else {
            return;
        };
        let (_, thread, purpose) = self.waiting.remove(position);
        if std::env::var_os("FAKE_CODEX_DROP_AFTER_REPLY").is_some() {
            notify(
                "serverRequest/resolved",
                &json!({ "threadId": "another-thread", "requestId": id }),
            );
            std::process::exit(0);
        }
        notify(
            "serverRequest/resolved",
            &json!({ "threadId": thread, "requestId": id }),
        );
        if purpose == "approval" {
            let decision = message
                .pointer("/result/decision")
                .and_then(Value::as_str)
                .unwrap_or("none");
            let status = if decision.starts_with("accept") {
                "completed"
            } else {
                "declined"
            };
            let id = self.id("item");
            self.add(
                &thread,
                json!({ "type": "commandExecution", "id": id, "command": "rm -r build",
                    "status": status }),
            );
            self.say(&thread, decision);
        } else {
            let code = message.pointer("/error/code").cloned();
            self.say(&thread, &format!("refused {}", json!(code)));
        }
        self.finish(&thread, "completed");
    }

    fn handle(&mut self, method: &str, mut params: Value, id: &Value) -> Result<Value, Value> {
        let thread_id = text(&params, "threadId").to_owned();
        let missing = || json!({ "code": -32600, "message": "thread not found" });
        let result = match method {
            "initialize" => {
                if std::env::var_os("FAKE_CODEX_INIT_MALFORMED").is_some() {
                    return Ok(json!({}));
                }
                let version =
                    std::env::var("FAKE_CODEX_VERSION").unwrap_or_else(|_| "0.168.0".to_owned());
                json!({ "userAgent": format!("sandcat/{version} (fake)") })
            }
            "account/read" => {
                if std::env::var_os("FAKE_CODEX_ACCOUNT_FAILS").is_some() {
                    return Err(json!({ "code": -32603, "message": "account read failed" }));
                }
                let signed_out = std::env::var_os("FAKE_CODEX_SIGNED_OUT").is_some();
                let account = (!signed_out).then(|| json!({ "type": "apiKey" }));
                let custom = std::env::var_os("FAKE_CODEX_CUSTOM_PROVIDER").is_some();
                let account = account.filter(|_| !custom);
                json!({ "account": account, "requiresOpenaiAuth": !custom })
            }
            "config/read" => {
                if std::env::var_os("FAKE_CODEX_CONFIG_MALFORMED").is_some() {
                    return Ok(json!({ "origins": {} }));
                }
                let approval = std::env::var("FAKE_CODEX_APPROVAL_POLICY")
                    .unwrap_or_else(|_| "on-request".to_owned());
                let sandbox = std::env::var("FAKE_CODEX_SANDBOX_MODE")
                    .unwrap_or_else(|_| "workspace-write".to_owned());
                json!({ "config": { "approval_policy": approval, "sandbox_mode": sandbox },
                    "origins": {} })
            }
            "model/list" => json!({ "data": [{ "id": "m", "model": "fake-model",
                "displayName": "Fake", "isDefault": true,
                "supportedReasoningEfforts": [{ "reasoningEffort": "low" }] }] }),
            "thread/start" => {
                let thread = Thread {
                    id: self.id("thread"),
                    cwd: text(&params, "cwd").to_owned(),
                    name: None,
                    archived: false,
                    turns: Vec::new(),
                    model: Some(
                        params
                            .get("model")
                            .and_then(Value::as_str)
                            .unwrap_or("fake-model")
                            .to_owned(),
                    ),
                    approval: params
                        .get("approvalPolicy")
                        .and_then(Value::as_str)
                        .unwrap_or("on-request")
                        .to_owned(),
                    sandbox: params
                        .get("sandbox")
                        .and_then(Value::as_str)
                        .map(sandbox_tag)
                        .unwrap_or("readOnly")
                        .to_owned(),
                };
                let value = envelope(&thread);
                self.threads.push(thread);
                notify("thread/started", &json!({ "thread": value["thread"] }));
                value
            }
            "thread/list" => {
                if std::env::var_os("FAKE_CODEX_THREAD_LIST_FAILS").is_some() {
                    return Err(json!({ "code": -32603, "message": "thread list failed" }));
                }
                if std::env::var_os("FAKE_CODEX_THREAD_LIST_MALFORMED").is_some() {
                    return Ok(json!({ "data": [{ "id": "thread-without-cwd" }],
                        "nextCursor": null }));
                }
                let archived = params.get("archived") == Some(&json!(true));
                if std::env::var_os("FAKE_CODEX_CHILD_CATALOG").is_some()
                    && params["sourceKinds"].is_array()
                    && !archived
                {
                    let parent = self.threads.first().ok_or_else(missing)?;
                    let mut child = parent.value();
                    child["source"] = json!({ "subAgent": "other" });
                    if text(&params, "cursor").is_empty() {
                        child["id"] = json!("unrelated-child");
                        child["parentThreadId"] = json!("unrelated-parent");
                        return Ok(json!({ "data": [child], "nextCursor": "next-child" }));
                    }
                    child["id"] = json!("fixture-child");
                    child["parentThreadId"] = json!(parent.id);
                    return Ok(json!({ "data": [child], "nextCursor": null }));
                }
                let data: Vec<_> = self
                    .threads
                    .iter()
                    .filter(|t| t.archived == archived)
                    .map(Thread::value)
                    .collect();
                json!({ "data": data, "nextCursor": null })
            }
            "thread/read" => {
                json!({ "thread": self.thread(&thread_id).ok_or_else(missing)?.value() })
            }
            "thread/resume" => envelope(self.thread(&thread_id).ok_or_else(missing)?),
            "thread/goal/get" => {
                if std::env::var_os("FAKE_CODEX_GOALS_UNSUPPORTED").is_some() {
                    return Err(json!({ "code": -32601,
                        "message": "thread/goal/get is not supported" }));
                }
                self.thread(&thread_id).ok_or_else(missing)?;
                if std::env::var_os("FAKE_CODEX_GOAL_MALFORMED").is_some() {
                    return Ok(json!({ "goal": { "threadId": thread_id } }));
                }
                json!({ "goal": self.goals.get(&thread_id) })
            }
            "thread/goal/set" | "thread/goal/clear" => {
                self.thread(&thread_id).ok_or_else(missing)?;
                if text(&params, "origin") != "user" {
                    return Err(json!({ "code": -32600, "message": "user origin required" }));
                }
                if method == "thread/goal/clear" {
                    let cleared = self.goals.remove(&thread_id).is_some();
                    if cleared {
                        notify("thread/goal/cleared", &json!({ "threadId": thread_id }));
                    }
                    json!({ "cleared": cleared })
                } else {
                    if let Some(objective) = params.get("objective") {
                        self.goals.insert(
                            thread_id.clone(),
                            json!({
                                "threadId": thread_id, "objective": objective, "status": "active",
                                "tokenBudget": params.get("tokenBudget"), "tokensUsed": 24,
                                "timeUsedSeconds": 3, "createdAt": 10, "updatedAt": 11
                            }),
                        );
                    }
                    let goal = self
                        .goals
                        .get_mut(&thread_id)
                        .ok_or_else(|| json!({ "code": -32600, "message": "goal not found" }))?;
                    if let Some(status) = params.get("status") {
                        goal["status"] = status.clone();
                    }
                    notify(
                        "thread/goal/updated",
                        &json!({ "threadId": thread_id, "goal": goal }),
                    );
                    json!({ "goal": goal })
                }
            }
            "thread/name/set" => {
                let name = text(&params, "name").to_owned();
                self.thread(&thread_id).ok_or_else(missing)?.name = Some(name.clone());
                notify(
                    "thread/name/updated",
                    &json!({ "threadId": thread_id, "threadName": name }),
                );
                json!({})
            }
            "thread/archive" | "thread/unarchive" => {
                self.thread(&thread_id).ok_or_else(missing)?.archived = method == "thread/archive";
                json!({})
            }
            "thread/delete" => {
                self.thread(&thread_id).ok_or_else(missing)?;
                self.threads.retain(|t| t.id != thread_id);
                self.goals.remove(&thread_id);
                self.waiting
                    .retain(|(_, waiting_thread, _)| waiting_thread != &thread_id);
                self.pending_review.retain(|pending| pending != &thread_id);
                json!({})
            }
            "thread/turns/list" => {
                if std::env::var_os("FAKE_CODEX_HIDE_TURNS").is_some() {
                    return Ok(json!({ "data": [], "nextCursor": null }));
                }
                let thread = self.thread(&thread_id).ok_or_else(missing)?;
                if thread.turns.is_empty() {
                    // An empty thread is an empty page, not an unsupported
                    // method. The knob keeps the legacy refusal available
                    // for tests that pin the backend fallback.
                    if std::env::var_os("FAKE_CODEX_TURNS_LIST_UNSUPPORTED").is_some() {
                        return Err(json!({ "code": -32601,
                            "message": "list_turns is not supported yet" }));
                    }
                    if std::env::var_os("FAKE_CODEX_TURNS_LIST_UNMATERIALIZED").is_some() {
                        let message = format!(
                            "thread {thread_id} is not materialized yet; \
                             thread/turns/list is unavailable before first user message"
                        );
                        return Err(json!({ "code": -32600, "message": message }));
                    }
                    return Ok(json!({ "data": [], "nextCursor": null }));
                }
                let mut data: Vec<_> = thread
                    .turns
                    .iter()
                    .map(|t| {
                        json!({ "id": t.id, "status": t.status, "items": t.items,
                        "completedAt": 1_700_000_001 })
                    })
                    .collect();
                if text(&params, "sortDirection") == "desc" {
                    data.reverse();
                }
                json!({ "data": data, "nextCursor": null })
            }
            "turn/start" => {
                // run writes its own reply, so an unknown thread must be
                // refused here; a silent Null would leave the client waiting.
                self.thread(&thread_id).ok_or_else(missing)?;
                if self
                    .thread(&thread_id)
                    .and_then(|thread| thread.turns.last())
                    .is_some_and(|turn| turn.status == "inProgress")
                {
                    return Err(json!({ "code": -32600, "message": "turn already active" }));
                }
                if let Some(params) = params.as_object_mut() {
                    params.insert("requestId".into(), id.clone());
                }
                let approval = params.get("approvalPolicy").and_then(Value::as_str);
                let sandbox = params
                    .pointer("/sandboxPolicy/type")
                    .and_then(Value::as_str);
                let applied = if approval.is_some() || sandbox.is_some() {
                    let thread = self.thread(&thread_id).ok_or_else(missing)?;
                    let before = (thread.approval.clone(), thread.sandbox.clone());
                    if let Some(approval) = approval {
                        thread.approval = approval.to_owned();
                    }
                    if let Some(sandbox) = sandbox {
                        thread.sandbox = sandbox_tag(sandbox).to_owned();
                    }
                    let after = (thread.approval.clone(), thread.sandbox.clone());
                    // Echo only a real change: re-sending the thread's own
                    // policy is still applied but adds no words.
                    (after != before).then_some(after)
                } else {
                    None
                };
                // Answers before its notifications, so it writes its own.
                self.run(&thread_id, &params, applied.as_ref())
            }
            "turn/steer" => {
                let expected = text(&params, "expectedTurnId").to_owned();
                let item = json!({ "type": "userMessage", "id": self.id("item"),
                    "clientId": params.get("clientUserMessageId"),
                    "content": params.get("input") });
                let turn = self
                    .thread(&thread_id)
                    .and_then(|t| t.turns.last())
                    .filter(|t| t.id == expected && t.status == "inProgress");
                if turn.is_none() {
                    return Err(json!({ "code": -32600, "message": "no matching active turn" }));
                }
                self.add(&thread_id, item);
                json!({ "turnId": expected })
            }
            "thread/revert" => {
                let before = text(&params, "beforeTurnId").to_owned();
                let thread = self.thread(&thread_id).ok_or_else(missing)?;
                let Some(at) = thread.turns.iter().position(|t| t.id == before) else {
                    return Err(json!({ "code": -32600, "message": "turn not found" }));
                };
                thread.turns.truncate(at);
                json!({})
            }
            "mcpServerStatus/list" => {
                if std::env::var_os("FAKE_CODEX_MCP_UNSUPPORTED").is_some() {
                    return Err(json!({ "code": -32601,
                        "message": "mcpServerStatus/list is not supported" }));
                }
                if std::env::var_os("FAKE_CODEX_MCP_EMPTY").is_some() {
                    return Ok(json!({ "data": [], "nextCursor": null }));
                }
                if std::env::var_os("FAKE_CODEX_MCP_FAILED").is_some() {
                    return Ok(json!({ "data": [{
                        "name": "broken", "authStatus": "unknown",
                        "runtimeStatus": "failed", "serverInfo": null,
                        "pluginId": null, "resources": [], "resourceTemplates": [],
                        "tools": {}, "toolsError": "the server crashed on startup"
                    }], "nextCursor": null }));
                }
                if std::env::var_os("FAKE_CODEX_MCP_PAGED").is_some() {
                    return Ok(match text(&params, "cursor") {
                        "" => json!({ "data": [{
                            "name": "first", "authStatus": "unsupported",
                            "runtimeStatus": "connected",
                            "serverInfo": { "name": "first", "version": "1" },
                            "resources": [], "resourceTemplates": [], "tools": {}
                        }], "nextCursor": "page-2" }),
                        "page-2" => json!({ "data": [{
                            "name": "second", "authStatus": "unsupported",
                            "runtimeStatus": "disabled", "serverInfo": null,
                            "resources": [], "resourceTemplates": [], "tools": {}
                        }], "nextCursor": null }),
                        _ => json!({ "data": [], "nextCursor": null }),
                    });
                }
                json!({ "data": [
                    {
                        "name": "files", "authStatus": "unsupported",
                        "runtimeStatus": "connected",
                        "serverInfo": { "name": "files", "title": "Files", "version": "1" },
                        "pluginId": "plugin-files",
                        "resources": [{ "name": "readme", "uri": "file:///readme" }],
                        "resourceTemplates": [
                            { "name": "by-id", "uriTemplate": "file:///{id}" }
                        ],
                        "tools": {}
                    },
                    {
                        "name": "github", "authStatus": "notLoggedIn",
                        "runtimeStatus": "authenticationRequired",
                        "serverInfo": null, "resources": [], "resourceTemplates": [],
                        "tools": {}
                    }
                ], "nextCursor": null })
            }
            "account/rateLimits/read" => json!({ "rateLimits": {
                "primary": { "usedPercent": 41.6, "windowDurationMins": 300,
                    "resetsAt": 1_700_000_000 },
                "secondary": null } }),
            "review/start" => {
                if std::env::var_os("FAKE_CODEX_REVIEW_UNSUPPORTED").is_some() {
                    return Err(json!({ "code": -32601,
                        "message": "review/start is not supported" }));
                }
                // Thread existence comes first: a missing thread with a bad
                // target is thread-not-found, not invalid-target.
                self.thread(&thread_id).ok_or_else(missing)?;
                let target = &params["target"];
                if text(&params, "delivery") != "inline" || text(target, "branch") == "missing" {
                    return Err(json!({ "code": -32602, "message": "invalid review target" }));
                }
                let turn = self.id("review");
                self.thread(&thread_id)
                    .ok_or_else(missing)?
                    .turns
                    .push(Turn {
                        id: turn.clone(),
                        status: "inProgress",
                        items: Vec::new(),
                    });
                let started = json!({ "id": turn, "status": "inProgress" });
                // A real review runs asynchronously. Answer with the started
                // turn first, then report its start, and complete it on a
                // later loop turn. Completing inline would put
                // turn/completed ahead of the reply on the wire, and
                // sleeping here would block the stdin loop and delay an
                // interrupt queued in that window; deferring lets the next
                // queued message land before completion.
                send(&json!({ "id": id, "result":
                    { "reviewThreadId": thread_id, "turn": started } }));
                notify(
                    "turn/started",
                    &json!({ "threadId": thread_id, "turn": started }),
                );
                if !self.pending_review.contains(&thread_id) {
                    self.pending_review.push(thread_id.clone());
                }
                Value::Null
            }
            "skills/list" => {
                if std::env::var_os("FAKE_CODEX_SKILLS_UNSUPPORTED").is_some() {
                    return Err(json!({ "code": -32601,
                        "message": "skills/list is not supported" }));
                }
                let cwd = params
                    .get("cwds")
                    .and_then(Value::as_array)
                    .and_then(|cwds| cwds.first())
                    .and_then(Value::as_str)
                    .unwrap_or("/work");
                let force = params.get("forceReload").and_then(Value::as_bool) == Some(true);
                let mut skills = self.skills.clone();
                if force {
                    // A marker the test can see, proving the request bypassed
                    // the cache instead of silently reusing it.
                    self.skill_reloads += 1;
                    skills.push(json!({
                        "name": format!("reload-marker-{}", self.skill_reloads),
                        "description": "forceReload reached the wire",
                        "enabled": true,
                    }));
                }
                for root in &self.extra_roots {
                    skills.push(json!({
                        "name": format!("root:{root}"),
                        "description": "from an extra root",
                        "path": format!("{root}/SKILL.md"),
                        "scope": "system",
                        "enabled": true,
                    }));
                }
                json!({ "data": [{
                    "cwd": cwd,
                    "skills": skills,
                    "errors": [{ "path": "/work/bad", "message": "unreadable" }],
                    "futureEntryField": 7,
                }] })
            }
            "skills/config/write" => {
                let enabled = params
                    .get("enabled")
                    .and_then(Value::as_bool)
                    .ok_or_else(|| {
                        json!({ "code": -32602,
                        "message": "enabled is required" })
                    })?;
                let name = params.get("name").and_then(Value::as_str);
                let path = params.get("path").and_then(Value::as_str);
                if name.is_some() == path.is_some() {
                    return Err(json!({ "code": -32602,
                        "message": "exactly one of name or path is required" }));
                }
                let mut found = false;
                for skill in &mut self.skills {
                    let matches = match (name, path) {
                        (Some(name), None) => skill["name"] == json!(name),
                        (None, Some(path)) => skill["path"] == json!(path),
                        _ => false,
                    };
                    if matches {
                        skill["enabled"] = json!(enabled);
                        found = true;
                    }
                }
                if !found {
                    return Err(json!({ "code": -32600, "message": "no such skill" }));
                }
                // The real watcher notices the configuration change.
                notify("skills/changed", &json!({}));
                json!({ "effectiveEnabled": enabled, "futureField": { "nested": true } })
            }
            "skills/extraRoots/set" => {
                let roots = params
                    .get("extraRoots")
                    .and_then(Value::as_array)
                    .ok_or_else(|| {
                        json!({ "code": -32602,
                        "message": "extraRoots is required" })
                    })?;
                let mut values = Vec::new();
                for root in roots {
                    let Some(root) = root.as_str() else {
                        return Err(json!({ "code": -32602,
                            "message": "extraRoots must be strings" }));
                    };
                    values.push(root.to_owned());
                }
                self.extra_roots = values;
                notify("skills/changed", &json!({}));
                json!({})
            }
            "turn/interrupt" => {
                let target = text(&params, "turnId");
                let matches = self
                    .thread(&thread_id)
                    .and_then(|thread| thread.turns.last())
                    .is_some_and(|turn| turn.id == target && turn.status == "inProgress");
                if !matches {
                    return Err(json!({ "code": -32600, "message": "no matching active turn" }));
                }
                self.finish(&thread_id, "interrupted");
                json!({})
            }
            _ => return Err(json!({ "code": -32601, "message": "unknown method" })),
        };
        Ok(result)
    }
}

/// Parses one stdin line. Invalid UTF-8 and non-JSON lines return `None`
/// so the caller can skip them and keep serving instead of exiting.
fn parse_line(bytes: &[u8]) -> Option<Value> {
    let text = std::str::from_utf8(bytes).ok()?;
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    serde_json::from_str(text).ok()
}

fn main() {
    if std::env::args().nth(1).as_deref() != Some("app-server") {
        std::process::exit(2);
    }
    let mut server = Server {
        skills: default_skills(),
        ..Server::default()
    };
    if std::env::var_os("FAKE_CODEX_EXISTING_TURN").is_some() {
        server.threads.push(Thread {
            id: "existing-thread".into(),
            cwd: "/another/project".into(),
            name: Some("Existing thread".into()),
            archived: false,
            turns: vec![Turn {
                id: "existing-turn".into(),
                status: "inProgress",
                items: Vec::new(),
            }],
            model: Some("fake-model".into()),
            approval: "on-request".into(),
            sandbox: "readOnly".into(),
        });
    }
    // A reader thread owns the blocking stdin read so the main loop can
    // time out while a review completion is pending: queued input is then
    // handled before the deferred completion, instead of the old sleep on
    // the stdin thread delaying it.
    let (sender, receiver) = mpsc::channel::<Vec<u8>>();
    std::thread::spawn(move || {
        let stdin = std::io::stdin();
        let mut lock = stdin.lock();
        loop {
            let mut buffer = Vec::new();
            match lock.read_until(b'\n', &mut buffer) {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    if sender.send(buffer).is_err() {
                        break;
                    }
                }
            }
        }
    });
    loop {
        let bytes = if !server.pending_review.is_empty() {
            match receiver.recv_timeout(Duration::from_millis(50)) {
                Ok(bytes) => bytes,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    server.complete_pending_review();
                    continue;
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        } else {
            match receiver.recv() {
                Ok(bytes) => bytes,
                Err(_) => break,
            }
        };
        // One malformed line must not kill the fake: skip it and keep
        // serving the next request.
        let Some(message) = parse_line(&bytes) else {
            continue;
        };
        if let Some(method) = message.get("method").and_then(Value::as_str) {
            let params = message.get("params").cloned().unwrap_or(Value::Null);
            record_method(method, &params);
        }
        let id = message.get("id").cloned();
        match (message.get("method").and_then(Value::as_str), id) {
            (Some(method), Some(id)) => {
                let params = message.get("params").cloned().unwrap_or(Value::Null);
                match server.handle(method, params, &id) {
                    Ok(Value::Null) => {}
                    Ok(result) => send(&json!({ "id": id, "result": result })),
                    Err(error) => send(&json!({ "id": id, "error": error })),
                }
            }
            (None, Some(id)) => server.answered(&id, &message),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{parse_line, Server};
    use serde_json::json;

    fn started_thread(server: &mut Server) -> String {
        let result = server
            .handle("thread/start", json!({ "cwd": "/tmp" }), &json!(1))
            .expect("start");
        result["thread"]["id"]
            .as_str()
            .expect("thread id")
            .to_owned()
    }

    #[test]
    fn malformed_lines_are_skipped_not_fatal() {
        assert!(parse_line(b"\xff\xfe not utf8").is_none());
        assert!(parse_line(b"not json").is_none());
        assert!(parse_line(b"").is_none());
        assert!(parse_line(b"{\"id\":1}\n").is_some());
    }

    #[test]
    fn empty_threads_appear_in_thread_list() {
        let mut server = Server::default();
        let thread = started_thread(&mut server);
        let listed = server
            .handle("thread/list", json!({}), &json!(2))
            .expect("list");
        assert_eq!(listed["data"][0]["id"], thread);
    }

    #[test]
    fn deleting_a_thread_drops_its_goal_and_waiting_state() {
        let mut server = Server::default();
        let thread = started_thread(&mut server);
        server
            .handle(
                "thread/goal/set",
                json!({ "threadId": thread, "origin": "user", "objective": "ship" }),
                &json!(2),
            )
            .expect("goal set");
        server.waiting = vec![(json!(9), thread.clone(), "approval")];
        server
            .handle("thread/delete", json!({ "threadId": thread }), &json!(3))
            .expect("delete");
        assert!(server.goals.is_empty());
        assert!(server.waiting.is_empty());
        assert!(server.pending_review.is_empty());
    }

    #[test]
    fn review_checks_thread_before_target_and_defers_completion() {
        let mut server = Server::default();
        // Missing thread plus bad target: thread-not-found wins.
        let refused = server.handle(
            "review/start",
            json!({ "threadId": "missing", "delivery": "bogus", "target": { "branch": "missing" } }),
            &json!(1),
        );
        let error = refused.expect_err("missing thread is refused");
        assert_eq!(error["code"], -32600, "{error}");

        let thread = started_thread(&mut server);
        // Existing thread plus bad target: invalid target.
        let refused = server.handle(
            "review/start",
            json!({ "threadId": thread, "delivery": "bogus", "target": {} }),
            &json!(2),
        );
        let error = refused.expect_err("bad target is refused");
        assert_eq!(error["code"], -32602, "{error}");
        assert!(server.pending_review.is_empty());

        // Valid review: replied by handle itself, completion deferred.
        let reply = server
            .handle(
                "review/start",
                json!({ "threadId": thread, "delivery": "inline", "target": { "type": "uncommittedChanges" } }),
                &json!(3),
            )
            .expect("review starts");
        assert!(reply.is_null());
        assert_eq!(server.pending_review.len(), 1);
        assert_eq!(server.pending_review[0], thread);
        let turn_id = server.threads[0]
            .turns
            .last()
            .expect("review turn")
            .id
            .clone();
        // An interrupt handled before the deferred completion wins.
        server
            .handle(
                "turn/interrupt",
                json!({ "threadId": thread, "turnId": turn_id }),
                &json!(4),
            )
            .expect("interrupt");
        server.complete_pending_review();
        assert_eq!(
            server.threads[0].turns.last().expect("turn").status,
            "interrupted"
        );
        assert!(server.pending_review.is_empty());
    }

    #[test]
    fn a_second_pending_request_never_overwrites_the_first() {
        // Regression (OC-08#5): two approvals in flight at once; the
        // first must still be answerable after the second arrived.
        let mut server = Server::default();
        let first_thread = started_thread(&mut server);
        let second_thread = started_thread(&mut server);
        for thread in [&first_thread, &second_thread] {
            server.run(
                thread,
                &json!({ "input": [{ "text": "ASK please" }], "requestId": 1 }),
                None,
            );
        }
        assert_eq!(server.waiting.len(), 2);
        let first_id = server.waiting[0].0.clone();
        server.answered(
            &first_id,
            &json!({ "id": first_id, "result": { "decision": "accept" } }),
        );
        assert_eq!(server.waiting.len(), 1);
        assert_eq!(server.waiting[0].1, second_thread);
    }

    #[test]
    fn deferred_reviews_all_complete_not_just_the_latest() {
        // Regression (OC-08#5): an overwritten review stayed inProgress.
        let mut server = Server::default();
        let first = started_thread(&mut server);
        let second = started_thread(&mut server);
        for (thread, id) in [(&first, 1), (&second, 2)] {
            server
                .handle(
                    "review/start",
                    json!({ "threadId": thread, "delivery": "inline", "target": { "type": "uncommittedChanges" } }),
                    &json!(id),
                )
                .expect("review starts");
        }
        assert_eq!(server.pending_review.len(), 2);
        server.complete_pending_review();
        assert!(server.pending_review.is_empty());
        for thread in server.threads.iter() {
            assert_eq!(
                thread.turns.last().expect("review turn").status,
                "completed",
                "{}",
                thread.id
            );
        }
    }
}
