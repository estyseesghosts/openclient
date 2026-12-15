//! A scripted `codex app-server`. It keeps threads in memory, runs no model and
//! executes nothing.
//!
//! A turn echoes its input. These words change it: `ASK` requests a command
//! approval, `SLOW` leaves the turn running until it is steered or interrupted,
//! `STRANGE` sends a request no client supports, `PLAN` reports a plan and a diff
//! and `CRASH` exits.
//!
//! `FAKE_CODEX_VERSION`, `FAKE_CODEX_SIGNED_OUT` and
//! `FAKE_CODEX_CUSTOM_PROVIDER` change the handshake.
//! `FAKE_CODEX_TURNS_LIST_UNSUPPORTED` makes `thread/turns/list` refuse an
//! empty thread with `-32601`, the legacy behavior some tests still pin.

use std::collections::HashMap;
use std::io::BufRead;
use std::io::Write;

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
            "status": { "type": if active { "active" } else { "idle" } },
        })
    }
}

#[derive(Default)]
struct Server {
    threads: Vec<Thread>,
    goals: HashMap<String, Value>,
    next: u32,
    /// The server request awaiting an answer: its id, thread and purpose.
    waiting: Option<(Value, String, &'static str)>,
}

fn send(message: Value) {
    let mut output = std::io::stdout().lock();
    // A closed pipe means the client is gone.
    if writeln!(output, "{message}")
        .and_then(|()| output.flush())
        .is_err()
    {
        std::process::exit(0);
    }
}

fn notify(method: &str, params: Value) {
    send(json!({ "method": method, "params": params }));
}

fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value.get(key).and_then(Value::as_str).unwrap_or_default()
}

fn item_event(method: &str, thread: &str, turn: &str, item: &Value) {
    notify(
        method,
        json!({ "threadId": thread, "turnId": turn, "item": item }),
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
                json!({ "threadId": thread, "turnId": turn, "itemId": id, "delta": word }),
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
        let Some(turn) = self.thread(thread).and_then(|t| t.turns.last_mut()) else {
            return;
        };
        turn.status = status;
        notify(
            "turn/completed",
            json!({ "threadId": thread,
                "turn": { "id": turn.id, "status": status, "completedAt": 1_700_000_001 } }),
        );
        notify(
            "thread/status/changed",
            json!({ "threadId": thread, "status": { "type": "idle" } }),
        );
    }

    fn run(&mut self, thread: &str, params: &Value) -> Value {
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
        send(json!({ "id": params.get("requestId"), "result": { "turn": turn } }));
        notify("turn/started", json!({ "threadId": thread, "turn": turn }));
        self.add(thread, user);
        if words.contains("CRASH") {
            std::process::exit(3);
        } else if words.contains("ASK") {
            let id = json!(self.id("approval"));
            send(
                json!({ "id": id, "method": "item/commandExecution/requestApproval",
                "params": { "threadId": thread, "turnId": turn_id, "itemId": "cmd",
                    "command": "rm -r build", "startedAtMs": 0,
                    "availableDecisions": ["accept", "cancel"] } }),
            );
            self.waiting = Some((id, thread.to_owned(), "approval"));
        } else if words.contains("ACCOUNT") {
            notify("account/updated", json!({ "authMode": "apikey" }));
            self.finish(thread, "completed");
        } else if words.contains("STRANGE") {
            let id = json!("strange-1");
            send(json!({ "id": id, "method": "item/tool/call",
                "params": { "threadId": thread } }));
            self.waiting = Some((id, thread.to_owned(), "strange"));
        } else if !words.contains("SLOW") {
            if words.contains("PLAN") {
                notify(
                    "turn/plan/updated",
                    json!({ "threadId": thread, "turnId": turn_id, "explanation": null,
                        "plan": [{ "step": "look", "status": "inProgress" }] }),
                );
                notify(
                    "turn/diff/updated",
                    json!({ "threadId": thread, "turnId": turn_id, "diff": "+one" }),
                );
            }
            self.say(thread, &format!("echo: {words}"));
            self.finish(thread, "completed");
        }
        Value::Null
    }

    fn answered(&mut self, id: &Value, message: &Value) {
        let Some((expected, thread, purpose)) = self.waiting.take() else {
            return;
        };
        if &expected != id {
            self.waiting = Some((expected, thread, purpose));
            return;
        }
        if std::env::var_os("FAKE_CODEX_DROP_AFTER_REPLY").is_some() {
            notify(
                "serverRequest/resolved",
                json!({ "threadId": "another-thread", "requestId": id }),
            );
            std::process::exit(0);
        }
        notify(
            "serverRequest/resolved",
            json!({ "threadId": thread, "requestId": id }),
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
                let version =
                    std::env::var("FAKE_CODEX_VERSION").unwrap_or_else(|_| "0.168.0".to_owned());
                json!({ "userAgent": format!("sandcat/{version} (fake)") })
            }
            "account/read" => {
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
                };
                let value = thread.value();
                self.threads.push(thread);
                notify("thread/started", json!({ "thread": value }));
                json!({ "thread": value })
            }
            "thread/list" => {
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
                    .filter(|t| t.archived == archived && !t.turns.is_empty())
                    .map(Thread::value)
                    .collect();
                json!({ "data": data, "nextCursor": null })
            }
            "thread/read" | "thread/resume" => {
                json!({ "thread": self.thread(&thread_id).ok_or_else(missing)?.value() })
            }
            "thread/goal/get" => {
                self.thread(&thread_id).ok_or_else(missing)?;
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
                        notify("thread/goal/cleared", json!({ "threadId": thread_id }));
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
                        json!({ "threadId": thread_id, "goal": goal }),
                    );
                    json!({ "goal": goal })
                }
            }
            "thread/name/set" => {
                let name = text(&params, "name").to_owned();
                self.thread(&thread_id).ok_or_else(missing)?.name = Some(name.clone());
                notify(
                    "thread/name/updated",
                    json!({ "threadId": thread_id, "threadName": name }),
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
                // Answers before its notifications, so it writes its own.
                self.run(&thread_id, &params)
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
            "account/rateLimits/read" => json!({ "rateLimits": {
                "primary": { "usedPercent": 41.6, "windowDurationMins": 300,
                    "resetsAt": 1_700_000_000 },
                "secondary": null } }),
            "review/start" => {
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
                // turn first, then report its start, and complete it only
                // after the answer has had time to land. Completing inline
                // would put turn/completed ahead of the reply on the wire,
                // and the backend would never mark the review turn active.
                send(json!({ "id": id, "result":
                    { "reviewThreadId": thread_id, "turn": started } }));
                notify(
                    "turn/started",
                    json!({ "threadId": thread_id, "turn": started }),
                );
                std::thread::sleep(std::time::Duration::from_millis(50));
                self.finish(&thread_id, "completed");
                Value::Null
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

fn main() {
    if std::env::args().nth(1).as_deref() != Some("app-server") {
        std::process::exit(2);
    }
    let mut server = Server::default();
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
        });
    }
    for line in std::io::stdin().lock().lines() {
        let Ok(line) = line else { break };
        let Ok(message) = serde_json::from_str::<Value>(&line) else {
            break;
        };
        let id = message.get("id").cloned();
        match (message.get("method").and_then(Value::as_str), id) {
            (Some(method), Some(id)) => {
                let params = message.get("params").cloned().unwrap_or(Value::Null);
                match server.handle(method, params, &id) {
                    Ok(Value::Null) => {}
                    Ok(result) => send(json!({ "id": id, "result": result })),
                    Err(error) => send(json!({ "id": id, "error": error })),
                }
            }
            (None, Some(id)) => server.answered(&id, &message),
            _ => {}
        }
    }
}
