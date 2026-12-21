use std::collections::HashMap;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::Path;
use axum::extract::Query;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::response::Response;
use axum::routing::delete;
use axum::routing::get;
use axum::routing::patch;
use axum::routing::post;
use axum::routing::put;
use axum::Json;
use axum::Router;
use base64::Engine;
use serde::Deserialize;
use serde_json::json;
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

/// A deterministic two-phase hold for message-page responses.
///
/// `entered` fires once the handler is about to wait; `release` supplies the
/// permits that let responses finish. Tests can therefore emit an SSE event
/// while the GET is provably in flight, without sleeping.
#[derive(Clone, Debug)]
pub struct MessageGate {
    /// Notified when a request reaches the gate.
    pub entered: Arc<tokio::sync::Notify>,
    /// Permits that release held responses.
    pub release: Arc<tokio::sync::Semaphore>,
}

impl Default for MessageGate {
    fn default() -> Self {
        Self {
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Semaphore::new(0)),
        }
    }
}

/// A scripted response-body fault for size-limit tests.
#[derive(Clone, Debug)]
pub enum ResponseFault {
    /// Chunked body larger than the budget, with no `Content-Length`.
    ChunkedOversize(usize),
    /// A small declared length with a larger actual body.
    FalseLength {
        /// Header value.
        declared: usize,
        /// Actual body size.
        actual: usize,
    },
    /// A body that never ends.
    Indefinite,
    /// An error status whose body is larger than the diagnostic budget.
    ErrorOversize(usize),
}

/// Configuration for one fake server instance.
/// Every instance has an independent state, address and (optional) credential,
/// so tests can deliberately give two servers identical session, message and
/// request IDs.
#[derive(Clone, Debug)]
pub struct FakeConfig {
    /// Server build version reported by `GET /api/info`.
    pub version: String,
    /// Password accepted as HTTP Basic auth. `None` disables authentication.
    pub password: Option<String>,
    /// One-use pairing codes `GET /auth/connect/{code}` redeems. Each issues
    /// a token, accepted afterwards as the Basic password, and is consumed.
    pub pairing_codes: Vec<String>,
    /// Session summaries returned by `GET /api/session`.
    pub sessions: Vec<Value>,
    /// Messages keyed by upstream session ID.
    pub messages: HashMap<String, Vec<Value>>,
    /// Permission requests keyed by upstream session ID.
    pub permissions: HashMap<String, Vec<Value>>,
    /// Saved permission rules returned by `GET /api/permission/saved`.
    pub saved_permissions: Vec<Value>,
    /// Forms keyed by upstream session ID.
    pub forms: HashMap<String, Vec<Value>>,
    /// Location-owned forms keyed by directory.
    pub location_forms: HashMap<String, Vec<Value>>,
    /// Directories whose location-owned form list answers 404, as OpenCode does for a stale project.
    pub dead_locations: Vec<String>,
    /// MCP servers reported by `GET /api/mcp`.
    pub mcp_servers: Vec<Value>,
    /// Whether `GET /api/experimental/usage/limits` reports a null allowance.
    pub usage_limits_null: bool,
    /// Not-yet-delivered inbox items keyed by upstream session ID.
    pub inbox: HashMap<String, Vec<Value>>,
    /// Chat-model catalog returned by `GET /api/model`.
    pub models: Vec<Value>,
    /// Agent catalog returned by `GET /api/agent`.
    pub agents: Vec<Value>,
    /// Project records returned by `GET /api/project`.
    pub projects: Vec<Value>,
    /// Saved worktree directories keyed by project id, returned by
    /// `GET /api/worktree`. An absent project answers an empty array.
    pub worktrees: HashMap<String, Vec<Value>>,
    /// Transfer documents keyed by session id, returned by
    /// `GET /api/experimental/session/{sessionID}/export`. An absent session
    /// answers 404.
    pub session_exports: HashMap<String, Value>,
    /// Statistics returned by `GET /api/experimental/session/stats`.
    /// `None` answers an all-zero range with no activity.
    pub session_stats: Option<Value>,
    /// Log items streamed by
    /// `GET /api/experimental/session/{sessionID}/log`, as raw item JSON.
    pub session_log_items: Vec<String>,
    /// Server-reported diffs keyed by session ID or `sessionID:fromMessageID`.
    pub diffs: HashMap<String, Vec<Value>>,
    /// If set, a diff read answers with this HTTP status.
    pub diffs_failure: Option<u16>,
    /// Repository info answered by `GET /api/vcs`.
    pub vcs_info: Value,
    /// Working-tree status entries answered by `GET /api/vcs/status`.
    pub vcs_status: Vec<Value>,
    /// Comparison base answered by `GET /api/vcs/base`; `None` answers null.
    pub vcs_base: Option<Value>,
    /// Branch names answered by `GET /api/vcs/branch`.
    pub vcs_branches: Vec<String>,
    /// Diff entries answered by `GET /api/vcs/diff`.
    pub vcs_diff: Vec<Value>,
    /// If set, every VCS read answers with this HTTP status.
    pub vcs_failure: Option<u16>,
    /// If set, a session move is recorded and then answers with this HTTP
    /// status, imitating an acknowledgement lost to a server failure.
    pub move_failure: Option<u16>,
    /// Named command catalog returned by `GET /api/command`.
    pub commands: Vec<Value>,
    /// Skill file bodies keyed by `<skillID>/<path>`, answered by
    /// `GET /api/experimental/skill/{skillID}/file/*`.
    pub skill_files: HashMap<String, Vec<u8>>,
    /// Skill summaries returned by `GET /api/skill`.
    pub skills: Vec<Value>,
    /// Gates `GET /api/skill` while a test watches an in-flight refresh.
    pub skill_list_gate: Option<MessageGate>,
    /// Shell records answered by `GET /api/shell`; `None` answers one
    /// disposable exited shell.
    pub shell_records: Option<Vec<Value>>,
    /// Retained shell output keyed by server shell id.
    pub shell_outputs: HashMap<String, String>,
    /// Shell ids whose retained output was cut, reported as truncated.
    pub shell_truncated: Vec<String>,
    /// Artificial delay before answering any request.
    pub request_delay: Option<Duration>,
    /// If set, `GET /api/info` fails with this status.
    pub info_failure: Option<u16>,
    /// If set, `GET /api/session/{id}/message` waits on this gate before
    /// answering. The lock is released first, so SSE and other endpoints stay
    /// usable while the request is held.
    pub messages_gate: Option<MessageGate>,
    /// If set, `GET /api/session/{id}/message` returns a chunked body larger
    /// than a small client budget whenever the requested page is at least this
    /// many messages. Narrower pages answer normally, which lets tests prove a
    /// bounded-tail retry without building a multi-megabyte fixture.
    pub messages_oversize_at_limit: Option<usize>,
    /// If set, `GET /api/session` returns this scripted body fault.
    pub list_fault: Option<ResponseFault>,
    /// If set, `GET /api/event` returns HTTP 500 with a body of this size.
    pub event_error_body: Option<usize>,
    /// If set, `POST /prompt` records admission and then waits on this gate
    /// before responding.
    pub prompt_gate: Option<MessageGate>,
    /// Like `prompt_gate`, but for one upstream session ID, so a test can
    /// release acknowledgements in a chosen order. Checked before
    /// `prompt_gate`.
    pub session_prompt_gates: HashMap<String, MessageGate>,
    /// HTTP statuses `GET /permission` answers with, by upstream session ID.
    /// Tests may change this through the shared state while the server runs.
    pub permissions_failures: HashMap<String, u16>,
    /// HTTP statuses `GET /form` answers with, by upstream session ID.
    pub forms_failures: HashMap<String, u16>,
    /// If set, `POST /api/experimental/session/import` records the attempt and
    /// fails with this status.
    pub import_failure: Option<u16>,
    /// Sessions answered by `GET /api/session/{id}` but omitted from the
    /// session list, imitating a bounded catalog page that lacks an ancestor.
    pub unlisted_sessions: Vec<Value>,
    /// Model catalogs by location directory; a location absent here gets
    /// `models`.
    pub location_models: HashMap<String, Vec<Value>>,
    /// Job lists by session ID; a session absent here gets one running shell
    /// job per entry of `shell_commands`.
    pub session_jobs: HashMap<String, Vec<Value>>,
    /// Session IDs the active-session list reports as running; `None` keeps
    /// the built-in pair.
    pub running_sessions: Option<Vec<String>>,
    /// Gates the job list for one session ID.
    pub session_job_gates: HashMap<String, MessageGate>,
    /// Answers the job list with 404, as a server without it does.
    pub jobs_unsupported: bool,
    /// Gates `GET /api/model` for one location directory.
    pub location_model_gates: HashMap<String, MessageGate>,
    /// If set, `GET /api/session/{id}` waits on this gate before answering.
    pub session_get_gate: Option<MessageGate>,
    /// If set, `GET /api/session/{id}/message` fails with this status.
    pub messages_failure: Option<u16>,
    /// Holds a configured message failure after capturing its status. The
    /// state lock is released while waiting, so events can arrive meanwhile.
    pub messages_failure_gate: Option<MessageGate>,
    /// Replaces the next cursor in successful message-page responses.
    pub messages_next_cursor_override: Option<String>,
    /// If set, `POST /prompt` drops the connection after recording admittance.
    pub drop_prompt_response: bool,
    /// If set, `POST /api/session/{id}/command` records the execution and then
    /// drops the connection before responding. This imitates a command that
    /// reached the server but whose acknowledgement was lost.
    pub drop_command_response: bool,
    /// If set, shell requests run but reply with a server timeout.
    pub drop_shell_reply: bool,
    /// Shell commands received.
    pub shell_commands: Vec<String>,
    /// If set, stage and clear change state but reply with a server error.
    pub fail_revert_reply: bool,
    /// Every revert step received, in order.
    pub revert_steps: Vec<String>,
    /// The `files` choice of every stage received, in order: `None`
    /// for commit and clear, which carry no body.
    pub revert_files: Vec<Option<bool>>,
    /// Staged boundary by upstream session id.
    pub staged: HashMap<String, String>,
    /// Goals by upstream session id, answered by `opencode.goal/get`.
    pub goals: HashMap<String, Value>,
    /// Applies advertised goal commands to the in-memory fixture goals.
    pub goal_commands: bool,
    /// If set, the goal RPC fails with a server error.
    pub goal_failure: bool,
    /// The first this-many command-catalog reads omit every command, as a
    /// fresh session can before OpenCode advertises its commands.
    pub stale_command_lists: usize,
    /// If set, `goal` command runs are answered with OpenCode's
    /// `NotFoundError` and are not admitted.
    pub goal_command_not_found: bool,
    /// If set, `POST /api/session/{id}/compact` queues the request and then
    /// drops the connection before responding.
    pub drop_compact_response: bool,
    /// If set, every request is rejected as unauthorized.
    pub auth_revoked: bool,
    /// If set, `GET /api/session` waits on this gate after taking its
    /// snapshot, so a test can inject a move/delete/status event while the
    /// response is in flight.
    pub sessions_gate: Option<MessageGate>,
    /// If set, `POST /api/session` waits on this gate after creating the
    /// session, so a reconnect can replace the connection before the result
    /// reaches the client.
    pub create_session_gate: Option<MessageGate>,
    /// If set, `POST /api/session` drops the connection after creating the
    /// session, imitating a lost acknowledgement.
    pub drop_create_response: bool,
    /// If set, `POST /api/session/{id}/interrupt` waits on this gate after
    /// taking the running snapshot.
    pub interrupt_gate: Option<MessageGate>,
    /// If set, `PATCH /api/session/{id}` waits on this gate after applying the
    /// update, so a reconnect can replace the connection before the result.
    pub update_session_gate: Option<MessageGate>,
    /// If set, `GET /api/session/{id}/permission` waits on this gate after
    /// taking its snapshot, so a test can emit a newer event while the stale
    /// list is in flight.
    pub permissions_gate: Option<MessageGate>,
    /// If set, a job cancel waits on this gate after being counted, so a
    /// reconnect can replace the connection before the acknowledgement.
    pub job_cancel_gate: Option<MessageGate>,
}

/// A durable event and the log watermark the log route streams by default.
fn default_log_items() -> Vec<String> {
    vec![
        json!({
            "id": "evt_log_1",
            "type": "session.created",
            "durable": {"aggregateID": "ses_shared", "seq": 1, "version": 1},
            "data": {"sessionID": "ses_shared"},
            "futureLogField": {"kept": true}
        })
        .to_string(),
        json!({"type": "log.synced", "aggregateID": "ses_shared", "seq": 1}).to_string(),
    ]
}

impl Default for FakeConfig {
    fn default() -> Self {
        Self {
            version: "2.3.0".into(),
            password: None,
            pairing_codes: Vec::new(),
            sessions: Vec::new(),
            messages: HashMap::new(),
            permissions: HashMap::new(),
            saved_permissions: Vec::new(),
            forms: HashMap::new(),
            location_forms: HashMap::new(),
            dead_locations: Vec::new(),
            mcp_servers: Vec::new(),
            usage_limits_null: false,
            inbox: HashMap::new(),
            models: Vec::new(),
            agents: Vec::new(),
            projects: vec![json!({
                "id": "prj_shared", "canonical": "C:/Work/repo", "name": "Repo",
                "time": {"created": 1, "updated": 2, "active": 3}, "sandboxes": []
            })],
            worktrees: HashMap::from([(
                "prj_shared".to_owned(),
                vec![json!({
                    "directory": "D:/Work/repo-feature", "strategy": "clone",
                    "futureWorktreeField": {"kept": true}
                })],
            )]),
            session_exports: HashMap::new(),
            session_stats: None,
            session_log_items: default_log_items(),
            diffs: HashMap::new(),
            diffs_failure: None,
            vcs_info: json!({
                "provider": "git",
                "branch": {
                    "current": "main",
                    "default": "main",
                    "futureBranchField": {"kept": true}
                },
                "futureInfoField": "kept"
            }),
            vcs_status: vec![json!({
                "file": "src/main.rs",
                "additions": 2,
                "deletions": 1,
                "status": "modified",
                "futureStatusField": true
            })],
            vcs_base: Some(json!({
                "name": "main", "ref": "abc123", "source": "default"
            })),
            vcs_branches: vec!["main".into(), "feature".into()],
            vcs_diff: vec![json!({
                "file": "src/main.rs",
                "patch": "@@ -1 +1 @@\n-old\n+new",
                "additions": 1,
                "deletions": 1,
                "status": "modified"
            })],
            vcs_failure: None,
            move_failure: None,
            commands: Vec::new(),
            skill_files: HashMap::from([(
                "sk_1/SKILL.md".to_owned(),
                b"# Review\n\nRead the diff before approving.\n".to_vec(),
            )]),
            skills: vec![json!({
                "id": "sk_1", "name": "review", "path": "/fake/SKILL.md", "content": ""
            })],
            skill_list_gate: None,
            shell_records: None,
            shell_outputs: HashMap::new(),
            shell_truncated: Vec::new(),
            request_delay: None,
            info_failure: None,
            prompt_gate: None,
            session_prompt_gates: HashMap::new(),
            permissions_failures: HashMap::new(),
            forms_failures: HashMap::new(),
            import_failure: None,
            unlisted_sessions: Vec::new(),
            location_models: HashMap::new(),
            session_jobs: HashMap::new(),
            running_sessions: None,
            session_job_gates: HashMap::new(),
            jobs_unsupported: false,
            location_model_gates: HashMap::new(),
            session_get_gate: None,
            messages_failure: None,
            messages_failure_gate: None,
            messages_next_cursor_override: None,
            messages_gate: None,
            messages_oversize_at_limit: None,
            list_fault: None,
            event_error_body: None,
            drop_prompt_response: false,
            drop_command_response: false,
            drop_compact_response: false,
            goals: HashMap::new(),
            goal_commands: false,
            goal_failure: false,
            stale_command_lists: 0,
            goal_command_not_found: false,
            fail_revert_reply: false,
            drop_shell_reply: false,
            shell_commands: Vec::new(),
            revert_steps: Vec::new(),
            revert_files: Vec::new(),
            staged: HashMap::new(),
            auth_revoked: false,
            sessions_gate: None,
            create_session_gate: None,
            drop_create_response: false,
            interrupt_gate: None,
            update_session_gate: None,
            permissions_gate: None,
            job_cancel_gate: None,
        }
    }
}

/// Maximum user/assistant exchanges `FakeConfig::long` will build.
pub const MAX_LONG_PAIRS: usize = 100_000;

impl FakeConfig {
    /// Seeds a long deterministic session for viewport and scroll checks.
    ///
    /// `pairs` is the number of user/assistant exchanges; the resulting
    /// transcript has twice that many messages.
    #[must_use]
    pub fn long(pairs: usize) -> Self {
        // Clamp so a hostile or fat-fingered count cannot overflow
        // `pairs * 2` or demand an unbounded allocation up front.
        let pairs = pairs.min(MAX_LONG_PAIRS);
        let session = json!({
            "id": "ses_long",
            "projectID": "prj_long",
            "agent": "build",
            "model": {"id": "claude-sonnet", "providerID": "anthropic"},
            "cost": 0.0,
            "tokens": {
                "input": 0, "output": 0, "reasoning": 0,
                "cache": {"read": 0, "write": 0}
            },
            "time": {"created": 1.0, "updated": (pairs * 2 + 1) as f64},
            "title": "Sandcat long session",
            "location": {"directory": "/srv/long"},
            "outcome": "succeeded"
        });
        let mut messages = Vec::with_capacity(pairs * 2);
        for index in 0..pairs {
            let created = (index * 2 + 1) as f64;
            messages.push(json!({
                "id": format!("msg_user_{index}"),
                "type": "user",
                "time": {"created": created},
                "text": format!("Question {index}: describe the next step in the long session.")
            }));
            messages.push(json!({
                "id": format!("msg_assistant_{index}"),
                "type": "assistant",
                "time": {"created": created + 1.0},
                "agent": "build",
                "model": {"id": "claude-sonnet", "providerID": "anthropic"},
                "content": [{
                    "type": "text",
                    "text": format!(
                        "Answer {index}: the deterministic fixture keeps this row \
                         deliberately long so wrapping and viewport anchoring are visible."
                    )
                }]
            }));
        }
        let mut messages_by_session = HashMap::new();
        messages_by_session.insert("ses_long".into(), messages);
        Self {
            sessions: vec![session],
            messages: messages_by_session,
            ..Self::default()
        }
    }

    /// The DESKTOP-HARNESS-2 visual acceptance workspace.
    ///
    /// One root session has three turns, a long answer with fenced code,
    /// reasoning, thirty tool calls (one failure and one edit), a running
    /// shell, two queued prompts, a permission on a running child and a form
    /// on an idle child. A second project holds sessions older than three days.
    #[must_use]
    pub fn acceptance(now_ms: i64) -> Self {
        let day = 24 * 60 * 60 * 1000;
        let accept = json!({
            "id": "ses_accept",
            "projectID": "prj_accept",
            "agent": "build",
            "model": {"id": "claude-sonnet", "providerID": "anthropic"},
            "cost": 0.42,
            "tokens": {"input": 84000, "output": 12000, "reasoning": 3000,
                       "cache": {"read": 1200, "write": 300}},
            "time": {"created": (now_ms - 3_600_000) as f64,
                     "updated": (now_ms - 60_000) as f64,
                     "viewed": (now_ms - 60_000) as f64},
            "title": "Fix the CI cache",
            "location": {"directory": "/home/terezi/workdir/acceptance"},
            "outcome": "succeeded"
        });
        let child_running = json!({
            "id": "ses_child_running",
            "parentID": "ses_accept",
            "projectID": "prj_accept",
            "agent": "build",
            "model": {"id": "claude-sonnet", "providerID": "anthropic"},
            "cost": 0.01,
            "tokens": {"input": 2000, "output": 200, "reasoning": 0,
                       "cache": {"read": 0, "write": 0}},
            "time": {"created": (now_ms - 900_000) as f64,
                     "updated": (now_ms - 30_000) as f64,
                     "busy": (now_ms - 30_000) as f64},
            "title": "Refresh the cache keys",
            "location": {"directory": "/home/terezi/workdir/acceptance"},
            "outcome": null
        });
        let child_idle = json!({
            "id": "ses_child_idle",
            "parentID": "ses_accept",
            "projectID": "prj_accept",
            "agent": "plan",
            "model": {"id": "claude-sonnet", "providerID": "anthropic"},
            "cost": 0.0,
            "tokens": {"input": 900, "output": 90, "reasoning": 0,
                       "cache": {"read": 0, "write": 0}},
            "time": {"created": (now_ms - 800_000) as f64,
                     "updated": (now_ms - 700_000) as f64,
                     "idle": (now_ms - 700_000) as f64},
            "title": "Review the workflow YAML",
            "location": {"directory": "/home/terezi/workdir/acceptance"},
            "outcome": "succeeded"
        });
        let old_one = json!({
            "id": "ses_old_one",
            "projectID": "prj_old",
            "agent": "build",
            "model": {"id": "claude-sonnet", "providerID": "anthropic"},
            "cost": 0.1,
            "tokens": {"input": 100, "output": 10, "reasoning": 0,
                       "cache": {"read": 0, "write": 0}},
            "time": {"created": (now_ms - 10 * day) as f64,
                     "updated": (now_ms - 10 * day) as f64},
            "title": "Old release checklist",
            "location": {"directory": "/home/terezi/workdir/old-project"},
            "outcome": "succeeded"
        });
        let old_two = json!({
            "id": "ses_old_two",
            "projectID": "prj_old",
            "agent": "build",
            "model": {"id": "claude-sonnet", "providerID": "anthropic"},
            "cost": 0.0,
            "tokens": {"input": 50, "output": 5, "reasoning": 0,
                       "cache": {"read": 0, "write": 0}},
            "time": {"created": (now_ms - 20 * day) as f64,
                     "updated": (now_ms - 20 * day) as f64},
            "title": "Ancient scratch session",
            "location": {"directory": "/home/terezi/workdir/old-project"},
            "outcome": "succeeded"
        });

        let mut tools = Vec::new();
        for index in 0..28 {
            tools.push(json!({
                "type": "tool",
                "id": format!("call_read_{index}"),
                "name": "read",
                "executed": true,
                "time": {"created": (now_ms - 3_000_000 + index as i64 * 1000) as f64,
                         "completed": (now_ms - 3_000_000 + index as i64 * 1000 + 400) as f64},
                "state": {"status": "completed",
                          "input": {"filePath": format!("crates/cache/src/part_{index}.rs")},
                          "content": [{"type": "text", "text": format!("part {index}")}]}
            }));
            if index == 13 {
                // The projector starts a new tool group after reasoning. Compact
                // presentation must still join the two reads into one routine row.
                tools.push(json!({
                    "type": "reasoning",
                    "text": "The first half of the crate is cached; inspect the rest before editing."
                }));
            }
        }
        tools.push(json!({
            "type": "tool", "id": "call_edit", "name": "edit", "executed": true,
            "time": {"created": (now_ms - 2_000_000) as f64,
                     "completed": (now_ms - 1_990_000) as f64},
            "state": {"status": "completed",
                      "input": {"filePath": "crates/cache/src/lib.rs",
                                "oldString": "let key = format!(\"{}\", id);",
                                "newString": "let key = format!(\"{}:{}\", id, version);"},
                      "content": [{"type": "text", "text": "edited"}]}
        }));
        tools.push(json!({
            "type": "tool", "id": "call_edit_again", "name": "edit", "executed": true,
            "time": {"created": (now_ms - 1_980_000) as f64,
                     "completed": (now_ms - 1_970_000) as f64},
            "state": {"status": "completed",
                      "input": {"filePath": "crates/cache/src/lib.rs",
                                "oldString": "let key = format!(\"{}:{}\", id, version);",
                                "newString": "let key = format!(\"{}:{}:{}\", id, version, attempt);"},
                      "content": [{"type": "text", "text": "edited again"}]}
        }));
        tools.push(json!({
            "type": "tool", "id": "call_edit_yaml", "name": "edit", "executed": true,
            "time": {"created": (now_ms - 1_960_000) as f64,
                     "completed": (now_ms - 1_950_000) as f64},
            "state": {"status": "completed",
                      "input": {"filePath": ".github/workflows/ci.yml",
                                "oldString": "key: cargo-${{ hashFiles('Cargo.lock') }}",
                                "newString": "key: cargo-${{ hashFiles('Cargo.lock') }}-${{ runner.os }}"},
                      "content": [{"type": "text", "text": "edited"}]}
        }));
        tools.push(json!({
            "type": "tool", "id": "call_fail", "name": "bash", "executed": true,
            "time": {"created": (now_ms - 1_900_000) as f64,
                     "completed": (now_ms - 1_899_000) as f64},
            "state": {"status": "error",
                      "input": {"command": "cargo test -p cache"},
                      "error": {"type": "tool", "message": "exit 1: cache::tests::roundtrip"}}
        }));
        let mut acceptance_content = vec![
            json!({"type": "reasoning", "text": "The workflow caches target/ but not the registry. I will inspect the lock, change the key, then run the focused test."}),
            json!({"type": "text", "text": "The cache key ignored the lockfile, so a dependency bump reused a stale target directory.\n\n```yaml\n- uses: actions/cache@v4\n  with:\n    key: cargo-${{ hashFiles('Cargo.lock') }}\n```\n\nThe focused test now passes."}),
        ];
        acceptance_content.extend(tools);
        let messages = vec![
            json!({"id": "msg_user_1", "type": "user",
                   "time": {"created": (now_ms - 7_200_000) as f64},
                   "text": "Fix the CI cache; the integration job keeps missing."}),
            json!({"id": "msg_assistant_1", "type": "assistant",
            "time": {"created": (now_ms - 7_000_000) as f64,
                     "completed": (now_ms - 1_800_000) as f64},
            "agent": "build",
            "model": {"id": "claude-sonnet", "providerID": "anthropic"},
            "finish": "stop",
            "content": acceptance_content}),
            json!({"id": "msg_user_2", "type": "user",
                   "time": {"created": (now_ms - 1_500_000) as f64},
                   "text": "Now tighten the retry loop."}),
            json!({"id": "msg_assistant_2", "type": "assistant",
                   "time": {"created": (now_ms - 1_400_000) as f64},
                   "agent": "build",
                   "model": {"id": "claude-sonnet", "providerID": "anthropic"},
                   "finish": "stop",
                   "content": [{"type": "text", "text": "Bounded the retry loop to five attempts with a jittered delay."}]}),
            json!({"id": "msg_user_3", "type": "user",
                   "time": {"created": (now_ms - 600_000) as f64},
                   "text": "Keep the watcher running while I review."}),
            json!({"id": "msg_shell_1", "type": "shell",
                   "time": {"created": (now_ms - 500_000) as f64},
                   "shellID": "sh_watch",
                   "command": "cargo watch -x 'test -p cache'",
                   "status": "running",
                   "output": {"output": "Compiling cache v0.1.0\n", "cursor": 24, "size": 24, "truncated": false}}),
            json!({"id": "msg_assistant_3", "type": "assistant",
            "time": {"created": (now_ms - 400_000) as f64},
            "agent": "build",
            "model": {"id": "claude-sonnet", "providerID": "anthropic"},
            "finish": "stop",
            "content": [
                {"type": "tool", "id": "call_edit_retry", "name": "edit", "executed": true,
                 "time": {"created": (now_ms - 420_000) as f64,
                          "completed": (now_ms - 410_000) as f64},
                 "state": {"status": "completed",
                           "input": {"filePath": "crates/cache/src/retry.rs",
                                     "oldString": "for _ in 0..3 {",
                                     "newString": "for _ in 0..5 {"},
                           "content": [{"type": "text", "text": "edited"}]}},
                {"type": "text", "text": "The watcher is running in the background; the Activity tab lists it from this session's tool events."}
            ]}),
            json!({"id": "msg_idle_1", "type": "idle",
                   "time": {"created": (now_ms - 300_000) as f64},
                   "outcome": "succeeded"}),
        ];
        let child_messages = vec![
            json!({"id": "msg_child_1", "type": "user",
                   "time": {"created": (now_ms - 900_000) as f64},
                   "text": "Refresh the cache keys and report."}),
            json!({"id": "msg_child_2", "type": "assistant",
                   "time": {"created": (now_ms - 800_000) as f64},
                   "agent": "build",
                   "model": {"id": "claude-sonnet", "providerID": "anthropic"},
                   "content": [{"type": "text", "text": "Still checking the generated keys."}]}),
        ];
        let idle_messages = vec![
            json!({"id": "msg_idle_child_1", "type": "user",
                   "time": {"created": (now_ms - 700_000) as f64},
                   "text": "Review the workflow YAML."}),
            json!({"id": "msg_idle_child_2", "type": "assistant",
                   "time": {"created": (now_ms - 650_000) as f64},
                   "agent": "plan",
                   "model": {"id": "claude-sonnet", "providerID": "anthropic"},
                   "content": [{"type": "text", "text": "The YAML is valid; one step can be cached."}]}),
        ];
        let mut messages_by_session = HashMap::new();
        messages_by_session.insert("ses_accept".into(), messages);
        messages_by_session.insert("ses_child_running".into(), child_messages);
        messages_by_session.insert("ses_child_idle".into(), idle_messages);
        let mut permissions = HashMap::new();
        permissions.insert("ses_child_running".into(), vec![json!({
            "id": "perm_1", "sessionID": "ses_child_running",
            "action": "shell", "resources": ["/home/terezi/workdir/acceptance/crates/cache/target"],
            "save": ["/home/terezi/workdir/acceptance/crates/cache/target/**"],
            "message": "Run cargo test in the acceptance project?"
        }), json!({
            "id": "perm_2", "sessionID": "ses_child_running",
            "action": "shell", "resources": ["/home/terezi/workdir/acceptance/crates/cache/target"],
            "save": [],
            "message": "Run the formatter? It cannot be remembered."
        })]);
        let mut forms = HashMap::new();
        forms.insert(
            "ses_child_idle".into(),
            vec![json!({
                "id": "form_1", "sessionID": "ses_child_idle",
                "title": "Which cache should the workflow keep?",
                "fields": [
                  {"key": "reason", "type": "string", "title": "Reason", "required": true},
                  {"key": "include_target", "type": "boolean", "title": "Cache target/"},
                  {"key": "scope", "type": "string", "title": "Scope", "required": true,
                   "options": [{"value": "lock", "label": "Lockfile"},
                                {"value": "all", "label": "Whole workspace"},
                                {"value": "none", "label": "No cache"}]},
                  {"key": "notes", "type": "multiselect", "title": "Notes",
                   "options": [{"value": "linux", "label": "Linux"},
                                {"value": "windows", "label": "Windows"},
                                {"value": "macos", "label": "macOS"}]}
                ]
            })],
        );
        let mut inbox = HashMap::new();
        inbox.insert(
            "ses_accept".into(),
            vec![
                json!({"id": "msg_queue_1", "sessionID": "ses_accept",
                   "time": {"created": (now_ms - 120_000) as f64}, "type": "user",
                   "delivery": "queue", "payload": {"text": "Also check the sccache fallback."}}),
                json!({"id": "msg_queue_2", "sessionID": "ses_accept",
                   "time": {"created": (now_ms - 110_000) as f64}, "type": "user",
                   "delivery": "queue", "payload": {"text": "Then update the release notes."}}),
            ],
        );
        let mut diffs = HashMap::new();
        diffs.insert("ses_accept".into(), vec![
            json!({"file": "crates/cache/src/lib.rs", "additions": 12, "deletions": 4,
                   "patch": "--- a/crates/cache/src/lib.rs\n+++ b/crates/cache/src/lib.rs\n@@ -1,4 +1,12 @@\n-use std::collections::HashMap;\n+use std::collections::{HashMap, HashSet};\n+use std::time::Duration;\n+\n+const ATTEMPTS: usize = 5;\n"}),
            json!({"file": ".github/workflows/ci.yml", "additions": 3, "deletions": 1,
                   "patch": "--- a/.github/workflows/ci.yml\n+++ b/.github/workflows/ci.yml\n@@ -20,2 +20,4 @@\n-    key: cargo-${{ hashFiles('Cargo.lock') }}\n+    key: cargo-${{ hashFiles('Cargo.lock') }}-${{ runner.os }}\n"}),
        ]);
        let models = vec![
            json!({"providerID": "anthropic", "modelID": "claude-sonnet", "name": "Claude Sonnet",
                  "enabled": true, "limit": {"context": 200000},
                  "variants": [{"id": "high"}, {"id": "low"}]}),
            json!({"providerID": "opencode-go", "modelID": "deepseek-v4.1-flash", "name": "DeepSeek V4.1 Flash",
                  "enabled": true, "limit": {"context": 128000}, "variants": []}),
            json!({"providerID": "opencode-go", "modelID": "deepseek-v4.1-flash", "name": "DeepSeek V4.1 Flash",
                  "enabled": true, "limit": {"context": 200000}, "variants": []}),
            json!({"providerID": "local", "modelID": "retired", "name": "Retired Model",
                  "enabled": false, "limit": {"context": 8000}, "variants": []}),
        ];
        let agents = vec![
            json!({"id": "build", "name": "Build", "mode": "primary", "hidden": false,
                   "description": "Implements changes"}),
            json!({"id": "plan", "name": "Plan", "mode": "primary", "hidden": false,
                   "description": "Reads and plans"}),
            json!({"id": "review", "name": "Review", "mode": "subagent", "hidden": false,
                   "description": "Reviews a change"}),
        ];
        let commands = vec![
            json!({"name": "init", "description": "Create the project instructions"}),
            json!({"name": "review", "description": "Review the current change"}),
        ];
        let mut shell_outputs = HashMap::new();
        shell_outputs.insert(
            "sh_watch".into(),
            "Compiling cache v0.1.0\nFinished dev profile in 1.2s\nRunning unittests src/lib.rs\n\
             running 14 tests\ntest cache::tests::roundtrip ... ok\n"
                .into(),
        );
        Self {
            sessions: vec![accept, child_running, child_idle, old_one, old_two],
            messages: messages_by_session,
            permissions,
            forms,
            inbox,
            models,
            agents,
            diffs,
            commands,
            shell_outputs,
            ..Self::default()
        }
    }

    /// Seeds a small deterministic demo workspace for manual desktop runs.
    ///
    /// The fixtures mirror the wire shapes in `fixtures/opencode-v2` and are
    /// not copied from a real user transcript.
    #[must_use]
    pub fn demo() -> Self {
        let session = json!({
            "id": "ses_demo",
            "projectID": "prj_demo",
            "agent": "build",
            "model": {"id": "claude-sonnet", "providerID": "anthropic"},
            "cost": 0.0,
            "tokens": {
                "input": 0, "output": 0, "reasoning": 0,
                "cache": {"read": 0, "write": 0}
            },
            "time": {"created": 1.0, "updated": 2.0},
            "title": "Sandcat demo session",
            "location": {"directory": "/srv/demo"},
            "outcome": "succeeded"
        });
        let messages = vec![
            json!({
                "id": "msg_user_1",
                "type": "user",
                "time": {"created": 1.0},
                "text": "Show me the fake server transcript."
            }),
            json!({
                "id": "msg_assistant_1",
                "type": "assistant",
                "time": {"created": 2.0, "completed": 4.0},
                "agent": "build",
                "model": {"id": "claude-sonnet", "providerID": "anthropic"},
                "finish": "stop",
                "content": [
                    {"type": "reasoning", "text": "The transcript needs a long row and a tool card."},
                    {"type": "text", "text": "The server is answering from a deterministic fixture."},
                    {"type": "tool", "id": "call_1", "name": "bash", "executed": true,
                     "time": {"created": 3.0, "completed": 4.0},
                     "state": {"status": "completed",
                       "input": {"command": "printf 'hello\\n'"},
                       "content": [{"type": "text", "text": "hello\n"}]}}
                ]
            }),
            json!({
                "id": "msg_idle_1",
                "type": "idle",
                "time": {"created": 4.0},
                "outcome": "succeeded"
            }),
        ];
        let mut messages_by_session = HashMap::new();
        messages_by_session.insert("ses_demo".to_string(), messages);
        Self {
            sessions: vec![session],
            messages: messages_by_session,
            ..Self::default()
        }
    }
}

/// Mutable fake-server state, inspectable by tests and demo launch scripts.
#[derive(Debug)]
pub struct StateData {
    /// Configuration retained for scripted behavior.
    pub config: FakeConfig,
    /// Frames broadcast to every current `/api/event` subscriber.
    pub event_bus: broadcast::Sender<String>,
    /// Prompts admitted through `POST /prompt`.
    pub admitted_prompts: Vec<Value>,
    /// Permission replies received, keyed by request ID.
    pub permission_replies: Vec<(String, String)>,
    /// Form replies received, keyed by form ID.
    pub form_replies: Vec<(String, Value)>,
    /// Location-owned form replies received as `(directory, form ID, answer)`.
    pub location_form_replies: Vec<(String, String, Value)>,
    /// Session-owned form cancellations received as `(session ID, form ID)`.
    pub form_cancels: Vec<(String, String)>,
    /// Location-owned form cancellations received as `(directory, form ID)`.
    pub location_form_cancels: Vec<(String, String)>,
    /// MCP server configurations received as `(directory, server name, config)`.
    pub mcp_add_requests: Vec<(String, String, Value)>,
    /// MCP server removals received as `(directory, server name)`.
    pub mcp_remove_requests: Vec<(String, String)>,
    /// MCP server connects received as `(directory, server name)`.
    pub mcp_connect_requests: Vec<(String, String)>,
    /// MCP server disconnects received as `(directory, server name)`.
    pub mcp_disconnect_requests: Vec<(String, String)>,
    /// Skill file reads received as `(directory, skill ID, path)`.
    pub skill_file_reads: Vec<(String, String, String)>,
    /// Skill activations received as `(session ID, request body)`.
    pub skill_activations: Vec<(String, Value)>,
    /// Skill-list reads received, counted on arrival before any gate.
    pub skill_list_reads: usize,
    /// Named command executions received.
    pub command_runs: Vec<Value>,
    /// Inbox reads received, in upstream session order.
    pub inbox_reads: Vec<String>,
    /// Message-page reads received, by upstream session ID, in arrival order.
    pub message_reads: Vec<String>,
    /// Session IDs of job-list reads, in arrival order.
    pub job_reads: Vec<String>,
    /// Directories of location-owned form-list reads, in arrival order.
    pub location_form_reads: Vec<String>,
    /// Session IDs of interrupt calls, in arrival order.
    pub interrupted_sessions: Vec<String>,
    /// Single-session reads received, by upstream session ID.
    pub session_reads: Vec<String>,
    /// Session-list requests received, counted on arrival before any gate.
    pub session_list_reads: usize,
    /// Compaction requests the server received.
    pub compact_requests: usize,
    /// Transient generation requests the server received.
    pub generate_requests: usize,
    /// Explicit job-cancel requests the server received.
    pub job_cancels: usize,
    /// Shell-output reads the server received, counted before any gate.
    pub shell_output_reads: usize,
    /// Session-move requests the server received.
    pub session_moves: usize,
    /// Every session move, as (destination directory, delivery).
    pub session_move_requests: Vec<(String, Option<String>)>,
    /// Automation pause/resume transitions the server received.
    pub automation_transitions: usize,
    /// Automation deletions the server received.
    pub automation_deletes: usize,
    /// Idle transition named by the last read receipt, when one was sent.
    pub last_view_idle: Option<f64>,
    /// Whether usage limits should answer null.
    pub usage_limits_null: bool,
    /// Tokens issued by pairing redemptions, accepted as Basic passwords.
    pub pairing_tokens: Vec<String>,
    /// Session-level background calls received.
    pub background_calls: usize,
    /// Upstream session IDs of the background calls, in arrival order.
    pub background_sessions: Vec<String>,
    /// Whether the last interrupt call found a "running" execution.
    pub running: bool,
    /// Sessions with a prompt admitted and not yet interrupted.
    pub running_sessions: Vec<String>,
    /// Monotonic counter for created session ids, seeded from the
    /// initial session count so the first created id keeps its
    /// historical `ses_created_<len+1>` spelling.
    pub created_counter: usize,
    /// Monotonic counter for forked session ids, seeded likewise.
    pub fork_counter: usize,
    /// Whether a prompt was admitted and its response deliberately lost.
    pub dropped_prompt_response: bool,
    /// Whether a named command ran and its response was deliberately lost.
    pub dropped_command_response: bool,
    /// Command-catalog reads served so far, for `stale_command_lists`.
    pub command_list_reads: usize,
    /// Whether the credential has been revoked for all subsequent requests.
    pub auth_revoked: bool,
    /// Configuration reloads the server received.
    pub location_reloads: usize,
    /// Query parameters of the last VCS read, in arrival order.
    pub vcs_last_query: Option<HashMap<String, String>>,
    /// Import bodies the server received, in arrival order.
    pub session_imports: Vec<Value>,
    /// Import requests attempted, including refused ones.
    pub session_import_attempts: usize,
    /// Session ids of export reads, in arrival order.
    pub session_export_reads: Vec<String>,
    /// Query parameters of the last statistics read.
    pub session_stats_query: Option<HashMap<String, String>>,
}

/// Shared handle to a running fake server.
#[derive(Clone)]
pub struct FakeServerState {
    inner: Arc<Mutex<StateData>>,
}

impl fmt::Debug for FakeServerState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FakeServerState").finish_non_exhaustive()
    }
}

const DISCONNECT_EVENT_STREAMS: &str = "\0fake-server-disconnect-streams";

impl FakeServerState {
    /// Closes the current event subscriptions while leaving the server running.
    pub async fn disconnect_event_streams(&self) {
        self.send_frame(DISCONNECT_EVENT_STREAMS.to_owned()).await;
    }

    /// Locks the mutable state.
    pub async fn lock(&self) -> tokio::sync::MutexGuard<'_, StateData> {
        self.inner.lock().await
    }

    /// Revokes the credential for all subsequent requests.
    pub async fn revoke_auth(&self) {
        self.inner.lock().await.auth_revoked = true;
    }

    /// Broadcasts one raw SSE frame.
    pub async fn send_frame(&self, frame: String) {
        let sender = {
            let state = self.inner.lock().await;
            state.event_bus.clone()
        };
        // No live subscriber is not an error: the frame is simply not delivered.
        drop(sender.send(frame));
    }

    /// Broadcasts one JSON event using the v2 envelope shape.
    ///
    /// # Errors
    ///
    /// Returns an error if the event cannot be serialized to JSON.
    pub async fn emit(&self, event: Value) -> Result<(), Box<serde_json::Error>> {
        let frame = Self::frame_for(&event)?;
        self.send_frame(frame).await;
        Ok(())
    }

    /// Broadcasts the same event several times to exercise idempotence.
    ///
    /// # Errors
    ///
    /// Returns an error if the event cannot be serialized to JSON.
    pub async fn emit_duplicated(
        &self,
        event: Value,
        copies: usize,
    ) -> Result<(), Box<serde_json::Error>> {
        let frame = Self::frame_for(&event)?;
        for _ in 0..copies {
            self.send_frame(frame.clone()).await;
        }
        Ok(())
    }

    /// Broadcasts a malformed frame that a client must reject safely.
    pub async fn emit_malformed(&self) {
        self.send_frame(
            "id: evt_malformed\nevent: message.part.updated\ndata: {not-json\n\n".to_owned(),
        )
        .await;
    }

    fn frame_for(event: &Value) -> Result<String, Box<serde_json::Error>> {
        let kind = event
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        let id = event.get("id").and_then(Value::as_str).map_or_else(
            || {
                static NEXT_FAKE_ID: std::sync::atomic::AtomicU64 =
                    std::sync::atomic::AtomicU64::new(0);
                format!(
                    "evt_fake_{}",
                    NEXT_FAKE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                )
            },
            str::to_owned,
        );
        // The generated id rides inside the payload too: the envelope
        // contract requires it there, not only on the SSE id line.
        let owned;
        let event = if event.get("id").is_none() {
            owned = {
                let mut copy = event.clone();
                if let Some(object) = copy.as_object_mut() {
                    object.insert("id".into(), json!(id));
                }
                copy
            };
            &owned
        } else {
            event
        };
        let data = serde_json::to_string(event).map_err(Box::new)?;
        Ok(format!("id: {id}\nevent: {kind}\ndata: {data}\n\n"))
    }
}

/// A started fake server.
pub struct FakeServer {
    address: SocketAddr,
    state: FakeServerState,
    task: JoinHandle<()>,
}

impl fmt::Debug for FakeServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FakeServer")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

impl FakeServer {
    /// Binds a loopback listener and serves until dropped or aborted.
    ///
    /// # Errors
    ///
    /// Returns an error if the loopback port cannot be bound or its
    /// local address cannot be read.
    pub async fn start(config: FakeConfig) -> io::Result<Self> {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let address = listener.local_addr()?;
        let (event_bus, _) = broadcast::channel(4096);
        let auth_revoked = config.auth_revoked;
        let usage_limits_null = config.usage_limits_null;
        let session_seed = config.sessions.len();
        let state = FakeServerState {
            inner: Arc::new(Mutex::new(StateData {
                config,
                event_bus,
                admitted_prompts: Vec::new(),
                permission_replies: Vec::new(),
                form_replies: Vec::new(),
                location_form_replies: Vec::new(),
                form_cancels: Vec::new(),
                location_form_cancels: Vec::new(),
                mcp_add_requests: Vec::new(),
                mcp_remove_requests: Vec::new(),
                mcp_connect_requests: Vec::new(),
                mcp_disconnect_requests: Vec::new(),
                skill_file_reads: Vec::new(),
                skill_activations: Vec::new(),
                skill_list_reads: 0,
                command_runs: Vec::new(),
                inbox_reads: Vec::new(),
                message_reads: Vec::new(),
                job_reads: Vec::new(),
                location_form_reads: Vec::new(),
                interrupted_sessions: Vec::new(),
                session_reads: Vec::new(),
                session_list_reads: 0,
                location_reloads: 0,
                compact_requests: 0,
                generate_requests: 0,
                job_cancels: 0,
                shell_output_reads: 0,
                session_moves: 0,
                session_move_requests: Vec::new(),
                automation_transitions: 0,
                automation_deletes: 0,
                last_view_idle: None,
                usage_limits_null,
                pairing_tokens: Vec::new(),
                background_calls: 0,
                background_sessions: Vec::new(),
                running: false,
                running_sessions: Vec::new(),
                created_counter: session_seed,
                fork_counter: session_seed,
                dropped_prompt_response: false,
                dropped_command_response: false,
                command_list_reads: 0,
                auth_revoked,
                vcs_last_query: None,
                session_imports: Vec::new(),
                session_import_attempts: 0,
                session_export_reads: Vec::new(),
                session_stats_query: None,
            })),
        };
        let app = router(state.clone(), address);
        let task = tokio::spawn(async move {
            drop(axum::serve(listener, app).await);
        });
        Ok(Self {
            address,
            state,
            task,
        })
    }

    /// The bound loopback address.
    #[must_use]
    pub const fn address(&self) -> SocketAddr {
        self.address
    }

    /// Base URL, usable only for a trusted-local/test plaintext endpoint.
    #[must_use]
    pub fn base_url(&self) -> String {
        format!("http://{}", self.address)
    }

    /// Shared state handle.
    #[must_use]
    pub fn state(&self) -> FakeServerState {
        self.state.clone()
    }

    /// Stops the server task.
    pub fn shutdown(self) {
        self.task.abort();
    }
}

impl Drop for FakeServer {
    /// Dropping the handle aborts the task: a detached `JoinHandle`
    /// would otherwise keep serving until process exit.
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn router(state: FakeServerState, address: SocketAddr) -> Router {
    Router::new()
        .route("/api/info", get(server_info))
        .route("/auth/connect/{code}", get(redeem_pairing))
        .route("/api/model", get(list_models))
        .route("/api/model/default", get(default_model))
        .route("/api/agent", get(list_agents))
        .route("/api/command", get(list_commands))
        .route("/api/mcp", get(list_mcp))
        .route(
            "/api/experimental/mcp/{server}",
            put(add_mcp_server).delete(remove_mcp_server),
        )
        .route(
            "/api/experimental/mcp/{server}/connect",
            post(connect_mcp_server),
        )
        .route(
            "/api/experimental/mcp/{server}/disconnect",
            post(disconnect_mcp_server),
        )
        .route("/api/form", get(list_location_forms))
        .route("/api/session", get(list_sessions).post(create_session))
        .route("/api/project", get(list_projects_route))
        .route("/api/permission/request", get(list_location_permissions))
        .route("/api/permission/saved", get(list_saved_permissions))
        .route("/api/location", get(get_location))
        .route("/api/location/reload", post(reload_location))
        .route("/api/worktree", get(list_worktrees_route))
        .route("/api/experimental/session/stats", get(session_stats_route))
        .route(
            "/api/experimental/session/import",
            post(import_session_route),
        )
        .route(
            "/api/experimental/session/{session_id}/export",
            get(export_session_route),
        )
        .route(
            "/api/experimental/session/{session_id}/log",
            get(session_log_route),
        )
        .route("/api/vcs", get(vcs_info_route))
        .route("/api/vcs/status", get(vcs_status_route))
        .route("/api/vcs/base", get(vcs_base_route))
        .route("/api/vcs/branch", get(vcs_branch_route))
        .route("/api/vcs/diff", get(vcs_diff_route))
        .route(
            "/api/session/{session_id}",
            get(get_session)
                .patch(update_session)
                .delete(delete_session),
        )
        .route("/api/session/{session_id}/fork", post(fork_session))
        .route("/api/session/{session_id}/view", post(view_session))
        .route("/api/session/{session_id}/move", post(move_session_route))
        .route("/api/session/{session_id}/message", get(list_messages))
        .route("/api/session/active", get(active_sessions))
        .route("/api/session/{session_id}/context", get(session_context))
        .route(
            "/api/session/{session_id}/message/{message_id}",
            get(get_message),
        )
        .route("/api/session/{session_id}/prompt", post(prompt))
        .route("/api/session/{session_id}/generate", post(generate))
        .route("/api/session/{session_id}/diff", get(session_diff))
        .route("/api/shell/{shell_id}/output", get(shell_output))
        .route("/api/shell", get(list_shells_route))
        .route("/api/shell/{shell_id}", get(get_shell_route))
        .route(
            "/api/experimental/job/{job_id}/cancel",
            post(cancel_job_route),
        )
        .route("/api/session/{session_id}/background", post(background))
        .route("/api/session/{session_id}/command", post(run_command))
        .route("/api/session/{session_id}/interrupt", post(interrupt))
        .route("/api/session/{session_id}/compact", post(compact))
        .route("/api/rpc/opencode.goal/get", post(get_goal))
        .route("/api/session/{session_id}/shell", post(run_shell))
        .route("/api/experimental/job", get(list_jobs))
        .route("/api/fs/find", get(find_files))
        .route("/api/fs/list", get(list_files_route))
        .route("/api/fs/read/{*path}", get(read_file_route))
        .route("/api/reference", get(list_references_route))
        .route("/api/experimental/automation", get(list_automations_route))
        .route(
            "/api/experimental/automation/{automation_id}",
            get(get_automation_route).delete(delete_automation_route),
        )
        .route(
            "/api/experimental/automation/{automation_id}/pause",
            post(pause_automation_route),
        )
        .route(
            "/api/experimental/automation/{automation_id}/resume",
            post(resume_automation_route),
        )
        .route("/api/provider/{provider_id}", get(get_provider))
        .route("/api/integration", get(list_integrations))
        .route("/api/integration/{integration_id}", get(get_integration))
        .route("/api/experimental/usage/limits", get(usage_limits))
        .route("/api/mcp/resource", get(mcp_resource_catalog))
        .route("/api/skill", get(list_skills))
        .route(
            "/api/experimental/skill/{skill_id}/file/{*path}",
            get(read_skill_file),
        )
        .route(
            "/api/experimental/session/{session_id}/skill",
            post(activate_skill),
        )
        .route("/api/agent/{agent_id}", get(get_agent))
        .route("/api/session/{session_id}/revert/stage", post(revert_stage))
        .route(
            "/api/session/{session_id}/revert/commit",
            post(revert_commit),
        )
        .route("/api/session/{session_id}/revert", delete(revert_clear))
        .route("/api/session/{session_id}/agent", post(switch_agent))
        .route("/api/session/{session_id}/model", post(switch_model))
        .route(
            "/api/session/{session_id}/permission",
            get(list_permissions),
        )
        .route(
            "/api/session/{session_id}/permission/{request_id}/reply",
            post(reply_permission),
        )
        .route("/api/session/{session_id}/form", get(list_forms))
        .route(
            "/api/session/{session_id}/form/{form_id}/reply",
            post(reply_form),
        )
        .route(
            "/api/session/{session_id}/form/{form_id}",
            get(get_form).delete(cancel_form),
        )
        .route("/api/session/{session_id}/inbox", get(list_inbox))
        .route(
            "/api/session/{session_id}/inbox/{inbox_id}",
            patch(update_inbox).delete(cancel_inbox),
        )
        .route("/api/event", get(events))
        .with_state((state, address))
}

async fn authorize(state: &StateData, headers: &HeaderMap) -> Result<(), Box<Response>> {
    if state.auth_revoked {
        return Err(Box::new(error_response(
            StatusCode::UNAUTHORIZED,
            "_tag",
            "UnauthorizedError",
        )));
    }
    let Some(expected) = &state.config.password else {
        return Ok(());
    };
    let header = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok());
    let basic = |password: &str| {
        let encoded =
            base64::engine::general_purpose::STANDARD.encode(format!("opencode:{password}"));
        format!("Basic {encoded}")
    };
    let accepted = std::iter::once(expected.as_str())
        .chain(state.pairing_tokens.iter().map(String::as_str))
        .any(|password| header == Some(basic(password).as_str()));
    if accepted {
        Ok(())
    } else {
        Err(Box::new(error_response(
            StatusCode::UNAUTHORIZED,
            "_tag",
            "UnauthorizedError",
        )))
    }
}

/// Sleeps outside the state lock, then reacquires it.
///
/// Artificial latency must not block SSE broadcast or other endpoints; the
/// delay is copied from the configuration before the guard is dropped.
async fn delay_and_relock<'a>(
    shared: &'a FakeServerState,
    state: tokio::sync::MutexGuard<'a, StateData>,
) -> tokio::sync::MutexGuard<'a, StateData> {
    let delay = state.config.request_delay;
    drop(state);
    if let Some(delay) = delay {
        tokio::time::sleep(delay).await;
    }
    shared.lock().await
}

/// `server.connect`: a JSON client gets a token for a valid, unused code;
/// the code is consumed either way it succeeds. As in OpenCode, an expired or
/// reused code is `401 UnauthorizedError`.
async fn redeem_pairing(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    Path(code): Path<String>,
) -> Response {
    let mut state = shared.lock().await;
    let Some(at) = state
        .config
        .pairing_codes
        .iter()
        .position(|known| known == &code)
    else {
        return error_response(StatusCode::UNAUTHORIZED, "_tag", "UnauthorizedError");
    };
    state.config.pairing_codes.remove(at);
    let token = format!("token-{code}");
    state.pairing_tokens.push(token.clone());
    Json(json!({ "token": token })).into_response()
}

async fn server_info(
    State((shared, address)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let state = delay_and_relock(&shared, state).await;
    if let Some(status) = state.config.info_failure {
        return error_response(
            StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            "_tag",
            "UnknownError",
        );
    }
    Json(json!({
        "version": state.config.version,
        "pid": std::process::id(),
        "hostname": "fake-opencode",
        "urls": [format!("http://{address}")],
        "paths": {"tmp": "/tmp/fake-opencode"},
        "capabilities": {"persistentPty": false}
    }))
    .into_response()
}

async fn list_models(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let state = delay_and_relock(&shared, state).await;
    let directory = query
        .get("location[directory]")
        .cloned()
        .unwrap_or_else(|| "/srv/repo".into());
    let models = state
        .config
        .location_models
        .get(&directory)
        .cloned()
        .unwrap_or_else(|| state.config.models.clone());
    if let Some(gate) = state.config.location_model_gates.get(&directory).cloned() {
        drop(state);
        gate.entered.notify_waiters();
        let _permit = gate.release.acquire().await;
    }
    Json(json!({
        "location": {"directory": directory},
        "data": models
    }))
    .into_response()
}

async fn list_agents(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let state = delay_and_relock(&shared, state).await;
    Json(json!({
        "location": {"directory": "/srv/repo"},
        "data": state.config.agents
    }))
    .into_response()
}

async fn list_commands(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    state.command_list_reads += 1;
    let data = if state.command_list_reads <= state.config.stale_command_lists {
        Vec::new()
    } else {
        state.config.commands.clone()
    };
    Json(json!({
        "location": {"directory": "/srv/repo"},
        "data": data
    }))
    .into_response()
}

async fn list_sessions(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<PageQuery>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    state.session_list_reads += 1;
    if let Some(fault) = state.config.list_fault.clone() {
        drop(state);
        return fault_response(&fault);
    }
    let mut sessions = state.config.sessions.clone();
    if let Some(parent) = query.parent.as_deref() {
        if parent == "null" {
            sessions.retain(|session| {
                session
                    .get("parentID")
                    .is_none_or(serde_json::Value::is_null)
            });
        } else {
            sessions.retain(|session| session["parentID"] == parent);
        }
    }
    // The real session listing defaults to 50, not 200.
    let (data, cursor) = page_of(sessions, &query, false, 50);
    let gate = state.config.sessions_gate.clone();
    drop(state);
    if let Some(gate) = gate {
        gate.entered.notify_waiters();
        let _permit = gate.release.acquire().await;
    }
    Json(json!({ "data": data, "cursor": cursor })).into_response()
}

async fn get_session(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    state.session_reads.push(session_id.clone());
    let found = find_session(&state, &session_id).or_else(|| {
        state
            .config
            .unlisted_sessions
            .iter()
            .find(|session| session.get("id").and_then(Value::as_str) == Some(session_id.as_str()))
            .cloned()
    });
    if let Some(gate) = state.config.session_get_gate.clone() {
        drop(state);
        gate.entered.notify_waiters();
        let _permit = gate.release.acquire().await;
    }
    match found {
        Some(session) => Json(json!({ "data": session })).into_response(),
        None => not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        ),
    }
}

#[derive(Deserialize)]
struct SessionUpdateBody {
    title: Option<String>,
    archived: Option<bool>,
}

async fn update_session(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    Json(body): Json<SessionUpdateBody>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    let Some(session) = state
        .config
        .sessions
        .iter_mut()
        .find(|session| session["id"] == session_id)
    else {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    };
    if let Some(title) = body.title {
        session["title"] = Value::String(title);
    }
    if let Some(archived) = body.archived {
        if archived {
            session["time"]["archived"] = json!(2.0);
        } else if let Some(time) = session.get_mut("time").and_then(Value::as_object_mut) {
            time.remove("archived");
        }
    }
    let response = session.clone();
    let gate = state.config.update_session_gate.clone();
    drop(state);
    if let Some(gate) = gate {
        gate.entered.notify_waiters();
        let _permit = gate.release.acquire().await;
    }
    Json(json!({ "data": response })).into_response()
}

async fn delete_session(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    state
        .config
        .sessions
        .retain(|session| session["id"] != session_id && session["parentID"] != session_id);
    StatusCode::NO_CONTENT.into_response()
}

#[derive(Deserialize, Default)]
struct ForkBody {
    #[serde(default)]
    before: Option<String>,
}

async fn fork_session(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    Json(body): Json<ForkBody>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    let Some(source) = find_session(&state, &session_id) else {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    };
    // The real fork copies the source history up to (not including)
    // the `before` message; an unknown boundary is a 404, matching
    // session.fork in the pinned spec.
    let source_messages = state
        .config
        .messages
        .get(&session_id)
        .cloned()
        .unwrap_or_default();
    let copied = match &body.before {
        Some(before) => match source_messages
            .iter()
            .position(|message| message.get("id").and_then(Value::as_str) == Some(before.as_str()))
        {
            Some(at) => source_messages[..at].to_vec(),
            None => return not_found("MessageNotFoundError", "messageID", before, &session_id),
        },
        None => source_messages,
    };
    let mut fork = source;
    state.fork_counter += 1;
    let id = format!("ses_fork_{}", state.fork_counter);
    fork["id"] = Value::String(id.clone());
    fork["parentID"] = Value::String(session_id);
    fork["title"] = Value::String(format!(
        "{} (fork)",
        fork["title"].as_str().unwrap_or("Session")
    ));
    state.config.sessions.push(fork.clone());
    state.config.messages.insert(id, copied);
    Json(json!({ "data": fork })).into_response()
}

async fn view_session(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    state.last_view_idle = body["idle"].as_f64();
    if let Some(session) = state
        .config
        .sessions
        .iter_mut()
        .find(|session| session["id"] == session_id)
    {
        session["time"]["viewed"] = json!(3.0);
        StatusCode::NO_CONTENT.into_response()
    } else {
        not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        )
    }
}

async fn background(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    state.background_calls += 1;
    state.background_sessions.push(session_id);
    StatusCode::NO_CONTENT.into_response()
}

async fn run_command(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    if state.config.goal_command_not_found && body["name"] == "goal" {
        return not_found("CommandNotFoundError", "name", "goal", &session_id);
    }
    if state.config.goal_commands && body["name"] == "goal" {
        let text = body["text"].as_str().unwrap_or_default();
        let goal_id = format!("fixture-goal-{}", state.command_runs.len());
        match text {
            "clear" => {
                state.config.goals.remove(&session_id);
            }
            "pause" | "resume" => {
                // The real plugin admits the command (204) and fails
                // inside execution when there is no goal; the backend
                // readback then reports the unconfirmed change. A bare
                // 400 here exercised a rejection the real server never
                // sends, so admit and leave the goal untouched.
                // Only the valid source state transitions, like the real
                // plugin: pause needs an active goal, resume a paused
                // one. Anything else (paused->paused, complete->active)
                // leaves the goal untouched so tests cannot falsely
                // confirm a no-op.
                if let Some(goal) = state.config.goals.get_mut(&session_id) {
                    let status = goal.get("status").and_then(Value::as_str);
                    match (text, status) {
                        ("pause", Some("active")) => goal["status"] = json!("paused"),
                        ("resume", Some("paused")) => goal["status"] = json!("active"),
                        _ => {}
                    }
                }
            }
            _ => {
                let objective = text
                    .strip_prefix('"')
                    .and_then(|quoted| quoted.strip_suffix('"'))
                    .unwrap_or(text);
                state.config.goals.insert(
                    session_id,
                    json!({
                        "id": goal_id, "objective": objective, "status": "active",
                        "rounds": 0, "maxRounds": 12
                    }),
                );
            }
        }
    }
    state.command_runs.push(body);
    let drop_response = state.config.drop_command_response;
    if drop_response {
        state.dropped_command_response = true;
    }
    drop(state);
    if drop_response {
        // The command already reached the server. A reset body is deliberately
        // not a definite HTTP rejection, so the client must classify it as an
        // unknown admission rather than a failure.
        let body = Body::from_stream(async_stream::stream! {
            yield Err::<bytes::Bytes, std::io::Error>(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "command response dropped after execution",
            ));
        });
        return Response::builder()
            .status(StatusCode::OK)
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(body)
            .unwrap_or_else(|_| Response::new(Body::empty()));
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn list_messages(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    Query(query): Query<PageQuery>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    state.message_reads.push(session_id.clone());
    if query.cursor.is_some() && query.order.is_some() {
        // The real server rejects the pair: the cursor already carries the
        // order and direction it was issued with.
        return error_response(StatusCode::BAD_REQUEST, "_tag", "InvalidCursorError");
    }
    if let Some(status) = state.config.messages_failure {
        let gate = state.config.messages_failure_gate.clone();
        drop(state);
        if let Some(gate) = gate {
            gate.entered.notify_waiters();
            let _permit = gate.release.acquire().await;
        }
        return error_response(
            StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            "_tag",
            "UnknownError",
        );
    }
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    if let Some(threshold) = state.config.messages_oversize_at_limit {
        let requested = query
            .limit
            .as_deref()
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(200);
        if requested >= threshold {
            drop(state);
            return fault_response(&ResponseFault::ChunkedOversize(64 * 1024));
        }
    }
    let mut messages = state
        .config
        .messages
        .get(&session_id)
        .cloned()
        .unwrap_or_default();
    if let Some(kind) = &query.kind {
        messages.retain(|message| {
            message
                .get("type")
                .and_then(Value::as_str)
                .is_some_and(|value| value == kind)
        });
    }
    let (data, mut cursor) = page_of(messages, &query, true, 50);
    if let Some(next) = &state.config.messages_next_cursor_override {
        cursor["next"] = Value::String(next.clone());
    }
    let gate = state.config.messages_gate.clone();
    drop(state);
    if let Some(gate) = gate {
        gate.entered.notify_waiters();
        let _permit = gate.release.acquire().await;
    }
    Json(json!({ "data": data, "cursor": cursor })).into_response()
}

async fn get_message(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path((session_id, message_id)): Path<(String, String)>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let state = delay_and_relock(&shared, state).await;
    let messages = state
        .config
        .messages
        .get(&session_id)
        .cloned()
        .unwrap_or_default();
    match messages
        .into_iter()
        .find(|message| message.get("id").and_then(Value::as_str) == Some(&message_id))
    {
        Some(message) => Json(json!({ "data": message })).into_response(),
        None => {
            let body = json!({
                "_tag": "MessageNotFoundError",
                "messageID": message_id,
                "message": "message not found"
            });
            (StatusCode::NOT_FOUND, Json(body)).into_response()
        }
    }
}

#[derive(Deserialize)]
struct PromptBody {
    text: String,
    #[serde(default)]
    delivery: Option<String>,
    #[serde(default)]
    files: Vec<Value>,
    #[serde(default)]
    agents: Vec<Value>,
    #[serde(default)]
    resume: Option<bool>,
    #[serde(default)]
    id: Option<String>,
}

#[derive(Deserialize)]
struct GenerateBody {
    prompt: String,
}

/// Transient one-shot generation. It never admits a turn or adds a message.
async fn generate(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    Json(body): Json<GenerateBody>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    state.generate_requests += 1;
    Json(json!({
        "data": {
            "text": format!("side answer to {}", body.prompt),
            "tokens": {
                "input": 3, "output": 5, "reasoning": 0,
                "cache": {"read": 0, "write": 0}
            },
            "cost": 0.00125
        }
    }))
    .into_response()
}

async fn prompt(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    Json(body): Json<PromptBody>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    if let Some(client_id) = &body.id {
        if let Some(existing) = state
            .admitted_prompts
            .iter()
            .find(|admitted| admitted.get("id").and_then(Value::as_str) == Some(client_id))
        {
            if existing.get("sessionID").and_then(Value::as_str) == Some(session_id.as_str()) {
                // Same-session retry of one client id: the original
                // admission stands, nothing is admitted twice.
                let existing = existing.clone();
                return Json(json!({ "data": existing })).into_response();
            }
            let conflict = json!({
                "_tag": "ConflictError",
                "id": client_id,
                "message": format!("ConflictError: prompt id {client_id} already admitted elsewhere")
            });
            return (StatusCode::CONFLICT, Json(conflict)).into_response();
        }
    }
    let inbox_id = body
        .id
        .clone()
        .unwrap_or_else(|| format!("msg_inbox_{}", state.admitted_prompts.len() + 1));
    let admitted = json!({
        "id": inbox_id,
        "sessionID": session_id,
        "time": {"created": 1.0},
        "type": "user",
        "payload": {
            "text": body.text,
            "files": body.files,
            "agents": body.agents,
            "resume": body.resume,
        },
        "delivery": body.delivery.unwrap_or_else(|| "queue".into())
    });
    state.admitted_prompts.push(admitted.clone());
    state
        .config
        .inbox
        .entry(session_id.clone())
        .or_default()
        .push(admitted.clone());
    let event = json!({
        "id": format!("evt_inbox_{}", state.admitted_prompts.len()),
        "type": "session.inbox.enqueued",
        "data": {
            "sessionID": session_id,
            "inboxID": inbox_id,
            "item": admitted
        }
    });
    let data = serde_json::to_string(&event).unwrap_or_default();
    let frame = format!(
        "id: evt_inbox_{}\nevent: session.inbox.enqueued\ndata: {data}\n\n",
        state.admitted_prompts.len()
    );
    drop(state.event_bus.send(frame));
    state.running = true;
    if !state.running_sessions.contains(&session_id) {
        state.running_sessions.push(session_id.clone());
    }
    let gate = state
        .config
        .session_prompt_gates
        .get(&session_id)
        .cloned()
        .or_else(|| state.config.prompt_gate.clone());
    if let Some(gate) = gate {
        let admitted = admitted.clone();
        drop(state);
        gate.entered.notify_waiters();
        let _permit = gate.release.acquire().await;
        return Json(json!({ "data": admitted })).into_response();
    }
    if state.config.drop_prompt_response {
        state.dropped_prompt_response = true;
        drop(state);
        // A real connection loss after commit: the response starts and then
        // the body fails, instead of sending an HTTP status the client could
        // mistake for a definite rejection.
        let body = Body::from_stream(async_stream::stream! {
            yield Err::<bytes::Bytes, std::io::Error>(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "prompt response dropped after commit",
            ));
        });
        return Response::builder()
            .status(StatusCode::OK)
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(body)
            .unwrap_or_else(|_| Response::new(Body::empty()));
    }
    Json(json!({ "data": admitted })).into_response()
}

async fn interrupt(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    state.interrupted_sessions.push(session_id.clone());
    // Per-session running state: a session that never prompted is not
    // interrupted just because another one is running. The bare
    // `running` bool remains as a legacy preset for tests that set it
    // directly with no per-session prompt on record.
    let legacy = state.running_sessions.is_empty() && state.running;
    let interrupted = legacy || state.running_sessions.contains(&session_id);
    state
        .running_sessions
        .retain(|running| running != &session_id);
    state.running = if legacy {
        false
    } else {
        !state.running_sessions.is_empty()
    };
    let gate = state.config.interrupt_gate.clone();
    drop(state);
    if let Some(gate) = gate {
        gate.entered.notify_waiters();
        let _permit = gate.release.acquire().await;
    }
    Json(json!({ "interrupted": interrupted })).into_response()
}

async fn revert_step(
    shared: FakeServerState,
    headers: HeaderMap,
    session: String,
    step: &str,
    boundary: Option<String>,
    files: Option<bool>,
) -> Response {
    let mut state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    if find_session(&state, &session).is_none() {
        return not_found("SessionNotFoundError", "sessionID", &session, &session);
    }
    state.config.revert_steps.push(step.to_owned());
    state.config.revert_files.push(files);
    match &boundary {
        Some(boundary) => state.config.staged.insert(session, boundary.clone()),
        None => state.config.staged.remove(&session),
    };
    let staged = state.config.staged.clone();
    for session in &mut state.config.sessions {
        let Some(id) = session["id"].as_str().map(str::to_owned) else {
            continue;
        };
        if let Some(object) = session.as_object_mut() {
            match staged.get(&id) {
                Some(boundary) => {
                    object.insert("revert".into(), json!({"messageID": boundary}));
                }
                None => {
                    object.remove("revert");
                }
            }
        }
    }
    if state.config.fail_revert_reply {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    match boundary {
        Some(boundary) => {
            Json(json!({"data": {"messageID": boundary, "snapshot": "snap_1", "files": []}}))
                .into_response()
        }
        None => StatusCode::NO_CONTENT.into_response(),
    }
}

async fn revert_stage(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let boundary = body["messageID"].as_str().map(str::to_owned);
    let files = body["files"].as_bool();
    revert_step(shared, headers, session, "stage", boundary, files).await
}

async fn revert_commit(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session): Path<String>,
) -> Response {
    revert_step(shared, headers, session, "commit", None, None).await
}

async fn revert_clear(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session): Path<String>,
) -> Response {
    revert_step(shared, headers, session, "clear", None, None).await
}

async fn run_shell(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let mut state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    let command = body["command"].as_str().unwrap_or_default().to_owned();
    state.config.shell_commands.push(command);
    if state.config.drop_shell_reply {
        return StatusCode::GATEWAY_TIMEOUT.into_response();
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn default_model(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    Json(json!({ "data": state.config.models.first() })).into_response()
}

async fn find_files(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    Json(json!({ "data": [{"path": "src/main.rs", "type": "file"}] })).into_response()
}

fn location_envelope(directory: &str, data: &Value) -> Response {
    Json(json!({
        "location": {"directory": directory},
        "data": data
    }))
    .into_response()
}

fn requested_directory(query: &HashMap<String, String>) -> &str {
    query
        .get("location[directory]")
        .map(String::as_str)
        .unwrap_or("/fake-location")
}

fn fake_automation(status: &str) -> Value {
    json!({
        "id": "auto_1", "name": "nightly", "projectID": "prj_shared",
        "status": status, "nextDueAt": 123, "lastRunAt": 100,
        "action": {"type": "prompt", "prompt": "do something"},
        "state": {"secret": "value"}
    })
}

async fn list_files_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    // The path `empty` answers with no entries so tests can prove an empty
    // listing is a real answer and not the unsupported sentinel.
    let entries = if query.get("path").map(String::as_str) == Some("empty") {
        json!([])
    } else {
        json!([
            {"path": "src/main.rs", "type": "file"},
            {"path": "src", "type": "directory"}
        ])
    };
    location_envelope(requested_directory(&query), &entries)
}

async fn read_file_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(path): Path<String>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    if path.is_empty() || path.contains("..") {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let body = format!("bytes of {path}");
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/octet-stream")
        .body(Body::from(body.into_bytes()))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn list_references_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    location_envelope(
        requested_directory(&query),
        &json!([{
            "name": "main.rs", "path": "D:/repo/src/main.rs",
            "source": {"_tag": "Local", "uri": "file:///D:/repo/src/main.rs"}
        }]),
    )
}

async fn list_automations_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    Json(json!({"data": [fake_automation("active")]})).into_response()
}

async fn get_automation_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(automation_id): Path<String>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    if automation_id != "auto_1" {
        return StatusCode::NOT_FOUND.into_response();
    }
    Json(json!({"data": fake_automation("active")})).into_response()
}

async fn pause_automation_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(automation_id): Path<String>,
) -> Response {
    let mut state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    if automation_id != "auto_1" {
        return StatusCode::NOT_FOUND.into_response();
    }
    state.automation_transitions += 1;
    Json(json!({"data": fake_automation("paused")})).into_response()
}

async fn resume_automation_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(automation_id): Path<String>,
) -> Response {
    let mut state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    if automation_id != "auto_1" {
        return StatusCode::NOT_FOUND.into_response();
    }
    state.automation_transitions += 1;
    Json(json!({"data": fake_automation("active")})).into_response()
}

async fn delete_automation_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(automation_id): Path<String>,
) -> Response {
    let mut state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    if automation_id != "auto_1" {
        return StatusCode::NOT_FOUND.into_response();
    }
    state.automation_deletes += 1;
    StatusCode::NO_CONTENT.into_response()
}

async fn list_location_permissions(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    location_envelope(
        requested_directory(&query),
        &json!([{
            "id": "per_1", "sessionID": "ses_shared",
            "action": "bash", "resources": ["echo disposable"]
        }]),
    )
}

async fn list_saved_permissions(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let project = query.get("projectID");
    let saved: Vec<&Value> = state
        .config
        .saved_permissions
        .iter()
        .filter(|entry| {
            project.is_none_or(|project| {
                entry.get("projectID").and_then(Value::as_str) == Some(project.as_str())
            })
        })
        .collect();
    Json(json!({ "data": saved })).into_response()
}

async fn list_projects_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    Json(state.config.projects.clone()).into_response()
}

async fn get_location(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    Json(json!({
        "directory": requested_directory(&query),
        "project": {
            "id": "prj_shared",
            "directory": requested_directory(&query),
            "canonical": "C:/Work/repo"
        }
    }))
    .into_response()
}

async fn reload_location(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
) -> Response {
    let mut state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    state.location_reloads += 1;
    StatusCode::NO_CONTENT.into_response()
}

async fn list_worktrees_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let project = query.get("projectID").map(String::as_str).unwrap_or("");
    let worktrees = state
        .config
        .worktrees
        .get(project)
        .cloned()
        .unwrap_or_default();
    Json(worktrees).into_response()
}

async fn export_session_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let mut state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    state.session_export_reads.push(session_id.clone());
    let Some(mut document) = state.config.session_exports.get(&session_id).cloned() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if query.get("sanitize").map(String::as_str) == Some("true") {
        if let Some(object) = document.as_object_mut() {
            object.insert("sanitized".into(), json!(true));
        }
    }
    Json(json!({ "data": document })).into_response()
}

async fn import_session_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let mut state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    state.session_import_attempts += 1;
    if let Some(status) = state.config.import_failure {
        return StatusCode::from_u16(status)
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
            .into_response();
    }
    let Some(info) = body.get("info").cloned() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    state.session_imports.push(body);
    Json(json!({ "data": info })).into_response()
}

async fn session_stats_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let mut state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    state.session_stats_query = Some(query);
    let stats = state.config.session_stats.clone().unwrap_or_else(|| {
        json!({
            "range": {"from": 0.0, "to": 0.0},
            "sessions": 0, "subagents": 0, "prompts": 0, "steps": 0,
            "tokens": {"input": 0, "output": 0, "reasoning": 0,
                "cache": {"read": 0, "write": 0}},
            "cost": 0.0,
            "tools": {"mode": "none"},
            "activeDays": 0, "streak": 0,
            "activity": [], "models": []
        })
    });
    Json(json!({ "data": stats })).into_response()
}

async fn session_log_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(_session_id): Path<String>,
) -> Response {
    let items = {
        let state = shared.lock().await;
        if let Err(response) = authorize(&state, &headers).await {
            return *response;
        }
        state.config.session_log_items.clone()
    };
    let mut body = String::new();
    for item in items {
        let kind = serde_json::from_str::<Value>(&item)
            .ok()
            .and_then(|value| value.get("type").and_then(Value::as_str).map(str::to_owned))
            .unwrap_or_else(|| "message".into());
        let encoded = Value::String(item).to_string();
        body.push_str(&format!("event: {kind}\ndata: {encoded}\n\n"));
    }
    Response::builder()
        .status(StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, "text/event-stream")
        .header(axum::http::header::CACHE_CONTROL, "no-cache")
        .body(Body::from(body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn vcs_info_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let mut state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    state.vcs_last_query = Some(query.clone());
    if let Some(status) = state.config.vcs_failure {
        return error_response(
            StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            "_tag",
            "UnknownError",
        );
    }
    let info = state.config.vcs_info.clone();
    location_envelope(requested_directory(&query), &info)
}

async fn vcs_status_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let mut state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    state.vcs_last_query = Some(query.clone());
    if let Some(status) = state.config.vcs_failure {
        return error_response(
            StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            "_tag",
            "UnknownError",
        );
    }
    let data = json!(state.config.vcs_status.clone());
    location_envelope(requested_directory(&query), &data)
}

async fn vcs_base_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let mut state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    state.vcs_last_query = Some(query.clone());
    if let Some(status) = state.config.vcs_failure {
        return error_response(
            StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            "_tag",
            "UnknownError",
        );
    }
    let data = state.config.vcs_base.clone().unwrap_or(Value::Null);
    location_envelope(requested_directory(&query), &data)
}

async fn vcs_branch_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let mut state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    state.vcs_last_query = Some(query.clone());
    if let Some(status) = state.config.vcs_failure {
        return error_response(
            StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            "_tag",
            "UnknownError",
        );
    }
    let mut branches = state.config.vcs_branches.clone();
    if let Some(search) = query.get("search") {
        branches.retain(|branch| branch.contains(search.as_str()));
    }
    if let Some(limit) = query
        .get("limit")
        .and_then(|value| value.parse::<usize>().ok())
    {
        branches.truncate(limit);
    }
    let data = json!(branches);
    location_envelope(requested_directory(&query), &data)
}

async fn vcs_diff_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let mut state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    // `mode` is required by the pinned route; a caller that drops it
    // must see the server's rejection, not a guessed default.
    if !query.contains_key("mode") {
        return error_response(StatusCode::BAD_REQUEST, "_tag", "InvalidRequestError");
    }
    state.vcs_last_query = Some(query.clone());
    if let Some(status) = state.config.vcs_failure {
        return error_response(
            StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            "_tag",
            "UnknownError",
        );
    }
    let data = json!(state.config.vcs_diff.clone());
    location_envelope(requested_directory(&query), &data)
}

async fn move_session_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let mut state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    let Some(directory) = body.get("directory").and_then(Value::as_str) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if directory.is_empty() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    state.session_moves += 1;
    let delivery = body
        .get("delivery")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    state
        .session_move_requests
        .push((directory.to_owned(), delivery));
    if let Some(status) = state.config.move_failure {
        return StatusCode::from_u16(status)
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
            .into_response();
    }
    StatusCode::OK.into_response()
}

async fn active_sessions(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    if let Some(running) = &state.config.running_sessions {
        let data: serde_json::Map<String, Value> = running
            .iter()
            .map(|id| (id.clone(), json!({"type": "running"})))
            .collect();
        return Json(json!({ "data": data })).into_response();
    }
    Json(json!({
        "data": {
            "ses_shared": {"type": "running"},
            "ses_future": {"type": "future"}
        }
    }))
    .into_response()
}

async fn session_context(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    let messages = state
        .config
        .messages
        .get(&session_id)
        .cloned()
        .unwrap_or_default();
    Json(json!({ "data": messages })).into_response()
}

fn fake_shell(shell_id: &str) -> Value {
    json!({
        "id": shell_id,
        "status": "exited",
        "command": "echo disposable",
        "cwd": "/work",
        "exit": 7,
        "shell": "cmd",
        "file": "",
        "metadata": {},
        "time": {"started": 0}
    })
}

async fn list_shells_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let shells = state
        .config
        .shell_records
        .clone()
        .unwrap_or_else(|| vec![fake_shell("sh_1")]);
    location_envelope(requested_directory(&query), &json!(shells))
}

async fn get_shell_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(shell_id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    location_envelope(requested_directory(&query), &fake_shell(&shell_id))
}

async fn cancel_job_route(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(job_id): Path<String>,
) -> Response {
    let mut state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    if job_id.is_empty() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    state.job_cancels += 1;
    let gate = state.config.job_cancel_gate.clone();
    drop(state);
    if let Some(gate) = gate {
        gate.entered.notify_one();
        let _permit = gate.release.acquire().await;
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn get_provider(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(provider_id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    location_envelope(
        requested_directory(&query),
        &json!({
            "id": provider_id, "name": "Disposable provider",
            "activation": "enabled", "package": "@opencode/mock"
        }),
    )
}

async fn list_integrations(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    location_envelope(
        requested_directory(&query),
        &json!([{"id": "int_1", "name": "Disposable integration",
                "methods": [], "connections": []}]),
    )
}

async fn get_integration(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(integration_id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    location_envelope(
        requested_directory(&query),
        &json!({"id": integration_id, "name": "Disposable integration"}),
    )
}

async fn usage_limits(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    if state.usage_limits_null {
        return location_envelope(requested_directory(&query), &Value::Null);
    }
    location_envelope(
        requested_directory(&query),
        &json!({
            "workspace": {
                "id": "ws_1", "name": "Example",
                "usageURL": "https://example.test/usage",
                "futureWorkspaceField": true
            },
            "go": {
                "rolling": {"percent": 10, "limited": false, "resetsAt": 0},
                "weekly": {"percent": 20, "limited": false, "resetsAt": 0},
                "monthly": {"percent": 30, "limited": true, "resetsAt": 0}
            },
            "budgets": [{
                "id": "budget_1", "limit": 100, "spent": 12.5,
                "scope": "each", "per": "set", "coverage": "all",
                "models": [], "vendors": [], "picked": true, "shared": false,
                "resetsAt": 0, "futureBudgetField": "kept"
            }],
            "futureTopLevel": {"kept": true}
        }),
    )
}

async fn mcp_resource_catalog(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    location_envelope(
        requested_directory(&query),
        &json!({
            "resources": [{"server": "s", "name": "r", "uri": "file:///r"}],
            "templates": [{"server": "s", "name": "t", "uriTemplate": "file:///{id}"}]
        }),
    )
}

async fn list_skills(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    state.skill_list_reads += 1;
    let skills = state.config.skills.clone();
    if let Some(gate) = state.config.skill_list_gate.clone() {
        drop(state);
        gate.entered.notify_waiters();
        let _permit = gate.release.acquire().await;
    }
    location_envelope(requested_directory(&query), &json!(skills))
}

async fn read_skill_file(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path((skill_id, path)): Path<(String, String)>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let mut state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    state.skill_file_reads.push((
        requested_directory(&query).to_owned(),
        skill_id.clone(),
        path.clone(),
    ));
    let key = format!("{skill_id}/{path}");
    let Some(bytes) = state.config.skill_files.get(&key) else {
        let body = json!({
            "_tag": "FileNotFoundError",
            "message": format!("FileNotFoundError: {key}"),
        });
        return (StatusCode::NOT_FOUND, Json(body)).into_response();
    };
    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
        bytes.clone(),
    )
        .into_response()
}

async fn activate_skill(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    state.skill_activations.push((session_id, body));
    StatusCode::NO_CONTENT.into_response()
}

async fn get_agent(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(agent_id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let agent = state
        .config
        .agents
        .iter()
        .find(|agent| agent["id"] == json!(agent_id))
        .cloned()
        .unwrap_or_else(|| json!({"id": agent_id, "name": agent_id, "mode": "primary"}));
    location_envelope(requested_directory(&query), &agent)
}

async fn list_jobs(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let mut state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let session = query.get("sessionID").cloned().unwrap_or_default();
    state.job_reads.push(session.clone());
    if let Some(gate) = state.config.session_job_gates.get(&session).cloned() {
        drop(state);
        gate.entered.notify_waiters();
        let _permit = gate.release.acquire().await;
        state = shared.lock().await;
    }
    if state.config.jobs_unsupported {
        return StatusCode::NOT_FOUND.into_response();
    }
    if !query.contains_key("sessionID") {
        // Unfiltered: every configured job, each naming its owning session.
        let mut owners: Vec<&String> = state.config.session_jobs.keys().collect();
        owners.sort();
        let mut all: Vec<Value> = Vec::new();
        for owner in owners {
            for job in &state.config.session_jobs[owner] {
                let mut job = job.clone();
                if job.get("sessionID").is_none() {
                    job["sessionID"] = json!(owner);
                }
                all.push(job);
            }
        }
        return Json(json!({ "data": all })).into_response();
    }
    if let Some(jobs) = state.config.session_jobs.get(&session) {
        let jobs: Vec<Value> = jobs
            .iter()
            .map(|job| {
                let mut job = job.clone();
                if job.get("sessionID").is_none() {
                    job["sessionID"] = json!(session);
                }
                job
            })
            .collect();
        return Json(json!({ "data": jobs })).into_response();
    }
    let jobs: Vec<Value> = state
        .config
        .shell_commands
        .iter()
        .enumerate()
        .map(|(index, command)| {
            json!({"id": format!("job_{index}"), "kind": "shell", "status": "running",
                "sessionID": session, "command": command})
        })
        .collect();
    Json(json!({ "data": jobs })).into_response()
}

async fn get_goal(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let state = delay_and_relock(&shared, state).await;
    if state.config.goal_failure {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let goal = body["input"]["sessionID"]
        .as_str()
        .and_then(|session| state.config.goals.get(session))
        .cloned()
        .unwrap_or(Value::Null);
    Json(json!({ "output": goal })).into_response()
}

async fn compact(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    state.compact_requests += 1;
    let item = json!({
        "id": format!("msg_compaction_{}", state.compact_requests),
        "sessionID": session_id,
        "time": {"created": 1.0},
        "type": "compaction",
        "payload": {},
        "delivery": "steer"
    });
    state
        .config
        .inbox
        .entry(session_id)
        .or_default()
        .push(item.clone());
    if state.config.drop_compact_response {
        let body = Body::from_stream(async_stream::stream! {
            yield Err::<bytes::Bytes, std::io::Error>(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "compaction response dropped after queueing",
            ));
        });
        return Response::builder()
            .status(StatusCode::OK)
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(body)
            .unwrap_or_else(|_| Response::new(Body::empty()));
    }
    Json(json!({ "data": item })).into_response()
}

async fn create_session(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    state.created_counter += 1;
    let index = state.created_counter;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |elapsed| elapsed.as_millis() as f64);
    let directory = body["location"]["directory"]
        .as_str()
        .unwrap_or("/srv/created")
        .to_owned();
    let session = json!({
        "id": format!("ses_created_{index}"),
        "projectID": "prj_created",
        "agent": "build",
        "model": body.get("model").cloned().unwrap_or(Value::Null),
        "cost": 0.0,
        "tokens": {"input": 0, "output": 0, "reasoning": 0,
                   "cache": {"read": 0, "write": 0}},
        "time": {"created": now, "updated": now},
        "title": body.get("title").and_then(Value::as_str).unwrap_or("New session"),
        "location": {"directory": directory},
        "outcome": null
    });
    state.config.sessions.insert(0, session.clone());
    let gate = state.config.create_session_gate.clone();
    let drop_response = state.config.drop_create_response;
    drop(state);
    if let Some(gate) = gate {
        gate.entered.notify_waiters();
        let _permit = gate.release.acquire().await;
    }
    if drop_response {
        let body = Body::from_stream(async_stream::stream! {
            yield Err::<bytes::Bytes, std::io::Error>(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "create response dropped after commit",
            ));
        });
        return Response::builder()
            .status(StatusCode::OK)
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(body)
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }
    Json(json!({ "data": session })).into_response()
}

async fn list_permissions(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let state = delay_and_relock(&shared, state).await;
    if let Some(&status) = state.config.permissions_failures.get(&session_id) {
        return scripted_failure(status);
    }
    let items = state
        .config
        .permissions
        .get(&session_id)
        .cloned()
        .unwrap_or_default();
    let gate = state.config.permissions_gate.clone();
    drop(state);
    if let Some(gate) = gate {
        gate.entered.notify_one();
        let _permit = gate.release.acquire().await;
    }
    Json(json!({ "data": items })).into_response()
}

#[derive(Deserialize)]
struct PermissionReplyBody {
    decision: String,
    #[serde(default)]
    message: Option<String>,
}

async fn reply_permission(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path((session_id, request_id)): Path<(String, String)>,
    Json(body): Json<PermissionReplyBody>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    drop(body.message);
    // A real server answers 404 once a request is no longer pending:
    // unknown and already-answered requests alike.
    let pending = state
        .config
        .permissions
        .get(&session_id)
        .is_some_and(|items| {
            items
                .iter()
                .any(|item| item.get("id").and_then(Value::as_str) == Some(request_id.as_str()))
        });
    if !pending {
        return not_found(
            "PermissionNotFoundError",
            "requestID",
            &request_id,
            &session_id,
        );
    }
    // A real server stops listing a request once it is answered.
    remove_by_id(&mut state.config.permissions, &session_id, &request_id);
    state.permission_replies.push((request_id, body.decision));
    StatusCode::NO_CONTENT.into_response()
}

fn remove_by_id(pending: &mut HashMap<String, Vec<Value>>, session: &str, id: &str) {
    if let Some(items) = pending.get_mut(session) {
        items.retain(|item| item.get("id").and_then(Value::as_str) != Some(id));
    }
}

/// The location an OpenCode client sends on a location-scoped request.
fn location_header(headers: &HeaderMap) -> Option<String> {
    headers
        .get("x-opencode-directory")
        .and_then(|value| value.to_str().ok())
        .map(percent_decode)
}

/// Addresses are percent-encoded on the wire so a Windows path stays one
/// header value.
fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            let hex = &value[index + 1..index + 3];
            if let Ok(byte) = u8::from_str_radix(hex, 16) {
                out.push(byte);
                index += 3;
                continue;
            }
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

async fn list_mcp(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let state = delay_and_relock(&shared, state).await;
    let directory = query
        .get("location[directory]")
        .or_else(|| query.get("location%5Bdirectory%5D"))
        .cloned()
        .unwrap_or_default();
    Json(json!({
        "location": {"directory": directory},
        "data": state.config.mcp_servers
    }))
    .into_response()
}

#[derive(Deserialize)]
struct McpAddBody {
    config: Value,
}

async fn add_mcp_server(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(server_name): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    Json(body): Json<McpAddBody>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    let directory = query
        .get("location[directory]")
        .or_else(|| query.get("location%5Bdirectory%5D"))
        .cloned()
        .unwrap_or_default();
    state
        .mcp_add_requests
        .push((directory, server_name.clone(), body.config));
    // The real route replaces an entry with the same name and connects it.
    state
        .config
        .mcp_servers
        .retain(|server| server.get("name").and_then(Value::as_str) != Some(server_name.as_str()));
    state.config.mcp_servers.push(json!({
        "name": server_name,
        "status": {"status": "connected"},
    }));
    StatusCode::NO_CONTENT.into_response()
}

async fn remove_mcp_server(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(server_name): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    let directory = query
        .get("location[directory]")
        .or_else(|| query.get("location%5Bdirectory%5D"))
        .cloned()
        .unwrap_or_default();
    state
        .mcp_remove_requests
        .push((directory, server_name.clone()));
    let Some(index) = state.config.mcp_servers.iter().position(|server| {
        server.get("name").and_then(Value::as_str) == Some(server_name.as_str())
    }) else {
        let body = json!({
            "_tag": "McpServerNotFoundError",
            "server": server_name,
            "message": format!("McpServerNotFoundError: {server_name}"),
        });
        return (StatusCode::NOT_FOUND, Json(body)).into_response();
    };
    state.config.mcp_servers.remove(index);
    StatusCode::NO_CONTENT.into_response()
}

/// Applies one runtime connection change to the fake MCP set.
///
/// The real route answers 404 for a name the location does not know, so the
/// fake does too, after recording the attempt.
fn set_mcp_connection(
    mcp_servers: &mut [Value],
    server_name: &str,
    status: &str,
) -> Option<Response> {
    let Some(server) = mcp_servers
        .iter_mut()
        .find(|server| server.get("name").and_then(Value::as_str) == Some(server_name))
    else {
        let body = json!({
            "_tag": "McpServerNotFoundError",
            "server": server_name,
            "message": format!("McpServerNotFoundError: {server_name}"),
        });
        return Some((StatusCode::NOT_FOUND, Json(body)).into_response());
    };
    *server = json!({
        "name": server_name,
        "status": {"status": status},
    });
    None
}

async fn connect_mcp_server(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(server_name): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    let directory = query
        .get("location[directory]")
        .or_else(|| query.get("location%5Bdirectory%5D"))
        .cloned()
        .unwrap_or_default();
    state
        .mcp_connect_requests
        .push((directory, server_name.clone()));
    if let Some(response) =
        set_mcp_connection(&mut state.config.mcp_servers, &server_name, "connected")
    {
        return response;
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn disconnect_mcp_server(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(server_name): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    let directory = query
        .get("location[directory]")
        .or_else(|| query.get("location%5Bdirectory%5D"))
        .cloned()
        .unwrap_or_default();
    state
        .mcp_disconnect_requests
        .push((directory, server_name.clone()));
    if let Some(response) =
        set_mcp_connection(&mut state.config.mcp_servers, &server_name, "disabled")
    {
        return response;
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn list_location_forms(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    let directory = query
        .get("location[directory]")
        .or_else(|| query.get("location%5Bdirectory%5D"))
        .cloned()
        .unwrap_or_default();
    state.location_form_reads.push(directory.clone());
    if state.config.dead_locations.contains(&directory) {
        drop(state);
        return not_found("LocationNotFoundError", "directory", &directory, &directory);
    }
    let items = state
        .config
        .location_forms
        .get(&directory)
        .cloned()
        .unwrap_or_default();
    Json(json!({
        "location": {"directory": directory},
        "data": items
    }))
    .into_response()
}

async fn list_forms(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let state = delay_and_relock(&shared, state).await;
    if let Some(&status) = state.config.forms_failures.get(&session_id) {
        return scripted_failure(status);
    }
    let items = state
        .config
        .forms
        .get(&session_id)
        .cloned()
        .unwrap_or_default();
    Json(json!({ "data": items })).into_response()
}

async fn get_form(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path((session_id, form_id)): Path<(String, String)>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let state = delay_and_relock(&shared, state).await;
    if let Some(&status) = state.config.forms_failures.get(&session_id) {
        return scripted_failure(status);
    }
    let form = state
        .config
        .forms
        .get(&session_id)
        .into_iter()
        .flatten()
        .find(|item| item.get("id").and_then(Value::as_str) == Some(form_id.as_str()));
    match form {
        Some(form) => Json(json!({ "data": form })).into_response(),
        None => not_found("FormNotFoundError", "id", &form_id, &session_id),
    }
}

#[derive(Deserialize)]
struct AgentSwitchBody {
    agent: String,
}

async fn switch_agent(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    Json(body): Json<AgentSwitchBody>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    if let Some(session) = state
        .config
        .sessions
        .iter_mut()
        .find(|session| session["id"] == session_id)
    {
        session["agent"] = Value::String(body.agent);
    }
    StatusCode::NO_CONTENT.into_response()
}

#[derive(Deserialize)]
struct ModelSwitchBody {
    model: Value,
}

async fn switch_model(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    Json(body): Json<ModelSwitchBody>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    if let Some(session) = state
        .config
        .sessions
        .iter_mut()
        .find(|session| session["id"] == session_id)
    {
        session["model"] = body.model;
    }
    StatusCode::NO_CONTENT.into_response()
}

#[derive(Deserialize, Default)]
struct DiffQuery {
    from: Option<String>,
    to: Option<String>,
    context: Option<String>,
}

async fn shell_output(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(shell_id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let mut state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    state.shell_output_reads += 1;
    let output = state.config.shell_outputs.get(&shell_id).cloned();
    let state = delay_and_relock(&shared, state).await;
    let Some(output) = output else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"tag": "ShellNotFoundError", "message": "shell not found"})),
        )
            .into_response();
    };
    let size = output.len();
    let mut start = query
        .get("cursor")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0)
        .min(size);
    while start < size && !output.is_char_boundary(start) {
        start += 1;
    }
    let limit = shell_limit(query.get("limit"));
    let mut end = start.saturating_add(limit).min(size);
    while end > start && !output.is_char_boundary(end) {
        end -= 1;
    }
    let directory = state
        .config
        .sessions
        .iter()
        .filter_map(|session| session.get("location"))
        .filter_map(|location| location.get("directory"))
        .find_map(Value::as_str)
        .unwrap_or("/srv/acceptance");
    Json(json!({
        "location": {"directory": directory},
        "data": {
            "output": &output[start..end],
            "cursor": end,
            "size": size,
            "truncated": state.config.shell_truncated.contains(&shell_id)
        }
    }))
    .into_response()
}

/// Trims each hunk to `context` unchanged lines around its changes,
/// recomputing the hunk header counts, as the real diff endpoint does.
fn apply_diff_context(patch: &str, context: usize) -> String {
    fn flush(
        out: &mut Vec<String>,
        header: &mut Option<(u64, u64, String)>,
        body: &mut Vec<String>,
        old_count: u64,
        new_count: u64,
    ) {
        if let Some((old_start, new_start, rest)) = header.take() {
            out.push(format!(
                "@@ -{old_start},{old_count} +{new_start},{new_count} @@{rest}"
            ));
            out.append(body);
        }
    }
    let mut out: Vec<String> = Vec::new();
    let mut header: Option<(u64, u64, String)> = None;
    let mut body: Vec<String> = Vec::new();
    let mut old_count = 0u64;
    let mut new_count = 0u64;
    let (mut pending, mut seen_change) = (Vec::<String>::new(), false);
    for line in patch.lines() {
        if let Some((old_start, new_start, rest)) = parse_hunk_header(line) {
            // Trailing context of the previous hunk: keep the first `context`.
            pending.truncate(context);
            old_count += pending.len() as u64;
            new_count += pending.len() as u64;
            body.append(&mut pending);
            flush(&mut out, &mut header, &mut body, old_count, new_count);
            old_count = 0;
            new_count = 0;
            seen_change = false;
            header = Some((old_start, new_start, rest));
            continue;
        }
        if header.is_none() {
            out.push(line.to_owned());
            continue;
        }
        if let Some(rest) = line.strip_prefix(' ') {
            let _ = rest;
            pending.push(line.to_owned());
            continue;
        }
        if line.starts_with('+') || line.starts_with('-') {
            if seen_change {
                // Middle run: keep up to `context` lines at each end.
                if pending.len() > 2 * context {
                    let tail: Vec<String> = pending.split_off(pending.len() - context);
                    pending.truncate(context);
                    pending.extend(tail);
                }
            } else {
                // Leading run: keep the last `context` lines.
                if pending.len() > context {
                    pending.drain(..pending.len() - context);
                }
                seen_change = true;
            }
            for kept in pending.drain(..) {
                body.push(kept);
                old_count += 1;
                new_count += 1;
            }
            body.push(line.to_owned());
            if line.starts_with('+') {
                new_count += 1;
            } else {
                old_count += 1;
            }
            continue;
        }
        // Other lines (for example the no-newline marker) ride along.
        // The drained context lines count toward both sides; the marker
        // line itself is neither an old nor a new line.
        old_count += pending.len() as u64;
        new_count += pending.len() as u64;
        body.append(&mut pending);
        body.push(line.to_owned());
    }
    pending.truncate(context);
    old_count += pending.len() as u64;
    new_count += pending.len() as u64;
    body.extend(pending);
    flush(&mut out, &mut header, &mut body, old_count, new_count);
    let mut result = out.join("\n");
    if patch.ends_with('\n') && !result.is_empty() {
        result.push('\n');
    }
    result
}

fn parse_hunk_header(line: &str) -> Option<(u64, u64, String)> {
    let mut segments = line.split("@@");
    if !segments.next()?.is_empty() {
        return None;
    }
    let inner = segments.next()?.trim();
    let rest = segments.next().unwrap_or("");
    let mut ranges = inner.split_whitespace();
    let old = ranges.next()?.strip_prefix('-')?;
    let old_start: u64 = old.split(',').next()?.parse().ok()?;
    let new = ranges.next()?.strip_prefix('+')?;
    let new_start: u64 = new.split(',').next()?.parse().ok()?;
    Some((old_start, new_start, rest.to_owned()))
}

async fn session_diff(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    Query(query): Query<DiffQuery>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let state = delay_and_relock(&shared, state).await;
    if let Some(status) = state.config.diffs_failure {
        return error_response(
            StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            "_tag",
            "UnknownError",
        );
    }
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    // The real server rejects boundaries that name no turn of this
    // session; a known turn with no recorded diff stays an empty 200.
    for boundary in [&query.from, &query.to].into_iter().flatten() {
        if !turn_is_known(&state.config, &session_id, boundary) {
            return not_found("MessageNotFoundError", "messageID", boundary, &session_id);
        }
    }
    // Keyed on the requested boundary: a miss is an empty diff, never
    // the session-wide one. The session-wide entry answers only a
    // request that names no boundary.
    let key = match (&query.from, &query.to) {
        (Some(from), Some(to)) => format!("{session_id}:{from}:{to}"),
        (Some(from), None) => format!("{session_id}:{from}"),
        (None, Some(to)) => format!("{session_id}::{to}"),
        (None, None) => session_id.clone(),
    };
    let mut items = state.config.diffs.get(&key).cloned().unwrap_or_default();
    if let Some(context) = query
        .context
        .as_deref()
        .and_then(|value| value.parse::<usize>().ok())
    {
        for item in &mut items {
            if let Some(patch) = item.get("patch").and_then(Value::as_str) {
                let patch = apply_diff_context(patch, context);
                item["patch"] = json!(patch);
            }
        }
    }
    Json(json!({ "data": items })).into_response()
}

async fn list_inbox(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    state.inbox_reads.push(session_id.clone());
    let items = state
        .config
        .inbox
        .get(&session_id)
        .cloned()
        .unwrap_or_default();
    Json(json!({ "data": items })).into_response()
}

#[derive(Deserialize)]
struct InboxDeliveryBody {
    delivery: String,
}

async fn update_inbox(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path((session_id, inbox_id)): Path<(String, String)>,
    Json(body): Json<InboxDeliveryBody>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    let Some(items) = state.config.inbox.get_mut(&session_id) else {
        return not_found("NotFoundError", "inboxID", &inbox_id, &inbox_id);
    };
    let Some(item) = items.iter_mut().find(|item| item["id"] == inbox_id) else {
        return not_found("NotFoundError", "inboxID", &inbox_id, &inbox_id);
    };
    item["delivery"] = Value::String(body.delivery);
    StatusCode::NO_CONTENT.into_response()
}

async fn cancel_inbox(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path((session_id, inbox_id)): Path<(String, String)>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    if let Some(items) = state.config.inbox.get_mut(&session_id) {
        items.retain(|item| item["id"] != inbox_id);
    }
    StatusCode::NO_CONTENT.into_response()
}

fn pending_form(items: &[Value], form_id: &str) -> bool {
    items
        .iter()
        .any(|item| item.get("id").and_then(Value::as_str) == Some(form_id))
}

fn form_already_settled(form_id: &str) -> Response {
    let body = json!({
        "_tag": "FormAlreadySettledError",
        "id": form_id,
        "message": format!("FormAlreadySettledError: {form_id}")
    });
    (StatusCode::CONFLICT, Json(body)).into_response()
}

#[derive(Deserialize)]
struct FormReplyBody {
    answer: Value,
}

async fn reply_form(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path((session_id, form_id)): Path<(String, String)>,
    Json(body): Json<FormReplyBody>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    if session_id == "global" {
        let Some(directory) = location_header(&headers) else {
            return error_response(
                StatusCode::BAD_REQUEST,
                "sessionID",
                "GlobalFormWithoutLocation",
            );
        };
        let pending = state
            .config
            .location_forms
            .get(&directory)
            .is_some_and(|items| pending_form(items, &form_id));
        if !pending {
            let settled = state
                .location_form_replies
                .iter()
                .any(|(dir, id, _)| dir == &directory && id == &form_id)
                || state
                    .location_form_cancels
                    .iter()
                    .any(|(dir, id)| dir == &directory && id == &form_id);
            return if settled {
                form_already_settled(&form_id)
            } else {
                not_found("FormNotFoundError", "id", &form_id, &session_id)
            };
        }
        if let Some(items) = state.config.location_forms.get_mut(&directory) {
            items.retain(|item| item.get("id").and_then(Value::as_str) != Some(&form_id));
        }
        state
            .location_form_replies
            .push((directory, form_id, body.answer));
        return StatusCode::NO_CONTENT.into_response();
    }
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    let pending = state
        .config
        .forms
        .get(&session_id)
        .is_some_and(|items| pending_form(items, &form_id));
    if !pending {
        let settled = state.form_replies.iter().any(|(id, _)| id == &form_id)
            || state
                .form_cancels
                .iter()
                .any(|(ses, id)| ses == &session_id && id == &form_id);
        return if settled {
            form_already_settled(&form_id)
        } else {
            not_found("FormNotFoundError", "id", &form_id, &session_id)
        };
    }
    remove_by_id(&mut state.config.forms, &session_id, &form_id);
    state.form_replies.push((form_id, body.answer));
    StatusCode::NO_CONTENT.into_response()
}

async fn cancel_form(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
    Path((session_id, form_id)): Path<(String, String)>,
) -> Response {
    let state = shared.lock().await;
    if let Err(response) = authorize(&state, &headers).await {
        return *response;
    }
    let mut state = delay_and_relock(&shared, state).await;
    if session_id == "global" {
        let Some(directory) = location_header(&headers) else {
            return error_response(
                StatusCode::BAD_REQUEST,
                "sessionID",
                "GlobalFormWithoutLocation",
            );
        };
        let pending = state
            .config
            .location_forms
            .get(&directory)
            .is_some_and(|items| pending_form(items, &form_id));
        if !pending {
            let settled = state
                .location_form_replies
                .iter()
                .any(|(dir, id, _)| dir == &directory && id == &form_id)
                || state
                    .location_form_cancels
                    .iter()
                    .any(|(dir, id)| dir == &directory && id == &form_id);
            return if settled {
                form_already_settled(&form_id)
            } else {
                not_found("FormNotFoundError", "id", &form_id, &session_id)
            };
        }
        if let Some(items) = state.config.location_forms.get_mut(&directory) {
            items.retain(|item| item.get("id").and_then(Value::as_str) != Some(&form_id));
        }
        state.location_form_cancels.push((directory, form_id));
        return StatusCode::NO_CONTENT.into_response();
    }
    if find_session(&state, &session_id).is_none() {
        return not_found(
            "SessionNotFoundError",
            "sessionID",
            &session_id,
            &session_id,
        );
    }
    let pending = state
        .config
        .forms
        .get(&session_id)
        .is_some_and(|items| pending_form(items, &form_id));
    if !pending {
        let settled = state.form_replies.iter().any(|(id, _)| id == &form_id)
            || state
                .form_cancels
                .iter()
                .any(|(ses, id)| ses == &session_id && id == &form_id);
        return if settled {
            form_already_settled(&form_id)
        } else {
            not_found("FormNotFoundError", "id", &form_id, &session_id)
        };
    }
    remove_by_id(&mut state.config.forms, &session_id, &form_id);
    state.form_cancels.push((session_id, form_id));
    StatusCode::NO_CONTENT.into_response()
}

async fn events(
    State((shared, _)): State<(FakeServerState, SocketAddr)>,
    headers: HeaderMap,
) -> Response {
    let mut receiver = {
        let state = shared.lock().await;
        if let Err(response) = authorize(&state, &headers).await {
            return *response;
        }
        if let Some(size) = state.config.event_error_body {
            return (StatusCode::INTERNAL_SERVER_ERROR, "x".repeat(size)).into_response();
        }
        state.event_bus.subscribe()
    };
    let connected = json!({
        "id": "evt_connected",
        "type": "server.connected",
        "created": std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0.0, |elapsed| elapsed.as_millis() as f64),
        "data": {}
    });
    let body = async_stream::stream! {
        yield Ok::<bytes::Bytes, std::convert::Infallible>(bytes::Bytes::from(format!(
            "event: server.connected\ndata: {connected}\n\n"
        )));
        loop {
            match receiver.recv().await {
                Ok(frame) if frame == DISCONNECT_EVENT_STREAMS => break,
                Ok(frame) => yield Ok(bytes::Bytes::from(frame)),
                Err(broadcast::error::RecvError::Lagged(_)) => break,
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    };
    Response::builder()
        .status(StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, "text/event-stream")
        .header(axum::http::header::CACHE_CONTROL, "no-cache")
        .body(Body::from_stream(body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn find_session(state: &StateData, session_id: &str) -> Option<Value> {
    state
        .config
        .sessions
        .iter()
        .find(|session| session.get("id").and_then(Value::as_str) == Some(session_id))
        .cloned()
}

fn fault_response(fault: &ResponseFault) -> Response {
    match fault {
        ResponseFault::ChunkedOversize(size) => {
            let total = *size;
            let body = async_stream::stream! {
                let chunk = bytes::Bytes::from(vec![b'x'; 1024]);
                let mut written = 0;
                while written < total {
                    written += chunk.len();
                    yield Ok::<bytes::Bytes, std::convert::Infallible>(chunk.clone());
                }
            };
            Response::builder()
                .status(StatusCode::OK)
                .header(axum::http::header::CONTENT_TYPE, "application/json")
                .body(Body::from_stream(body))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        ResponseFault::FalseLength { declared, actual } => Response::builder()
            .status(StatusCode::OK)
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .header(axum::http::header::CONTENT_LENGTH, *declared)
            .body(Body::from("x".repeat(*actual)))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()),
        ResponseFault::Indefinite => {
            let body = async_stream::stream! {
                loop {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    yield Ok::<bytes::Bytes, std::convert::Infallible>(bytes::Bytes::from_static(b"x"));
                }
            };
            Response::builder()
                .status(StatusCode::OK)
                .header(axum::http::header::CONTENT_TYPE, "application/json")
                .body(Body::from_stream(body))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        ResponseFault::ErrorOversize(size) => {
            (StatusCode::INTERNAL_SERVER_ERROR, "x".repeat(*size)).into_response()
        }
    }
}

fn error_response(status: StatusCode, field: &'static str, tag: &'static str) -> Response {
    let body = json!({ field: tag, "message": status.canonical_reason().unwrap_or("error") });
    (status, Json(body)).into_response()
}

fn not_found(tag: &'static str, field: &'static str, id: &str, session_id: &str) -> Response {
    let body = json!({
        "_tag": tag,
        field: id,
        "sessionID": session_id,
        "message": format!("{tag}: {id}")
    });
    (StatusCode::NOT_FOUND, Json(body)).into_response()
}

/// A diff boundary is known when it names a configured message of
/// the session or appears in a configured diff key for it
/// (sessionID:from:to). Anything else is rejected by the real
/// server with MessageNotFoundError.
fn turn_is_known(config: &FakeConfig, session_id: &str, boundary: &str) -> bool {
    let in_messages = config
        .messages
        .get(session_id)
        .into_iter()
        .flatten()
        .any(|message| message.get("id").and_then(Value::as_str) == Some(boundary));
    in_messages
        || config.diffs.keys().any(|key| {
            key.strip_prefix(session_id)
                .and_then(|rest| rest.strip_prefix(':'))
                .is_some_and(|segments| segments.split(':').any(|segment| segment == boundary))
        })
}

/// Shell page size: absent or unparseable means the fake's page
/// budget; zero or negative means an empty page, as on the real
/// endpoint. The limit is never clamped up to one byte.
fn shell_limit(raw: Option<&String>) -> usize {
    match raw.and_then(|value| value.parse::<i64>().ok()) {
        Some(limit) if limit > 0 => limit as usize,
        Some(_) => 0,
        None => 16 * 1024,
    }
}

#[derive(Deserialize, Default)]
struct PageQuery {
    limit: Option<String>,
    order: Option<String>,
    cursor: Option<String>,
    #[serde(rename = "type")]
    kind: Option<String>,
    #[serde(rename = "parentID")]
    parent: Option<String>,
}

/// Applies the fake server's opaque offset cursor and returns the page plus
/// its cursor pair. `asc` keeps configuration order; anything else is newest
/// first, matching the OpenCode default.
///
/// `cursor_on_last_page` reproduces the message endpoint, which encodes a
/// `next` cursor from the last row of every non-empty page even when the page
/// reached the end. Clients must not read a present cursor as "more rows".
fn page_of(
    items: Vec<Value>,
    query: &PageQuery,
    cursor_on_last_page: bool,
    default_limit: usize,
) -> (Vec<Value>, Value) {
    // No upper clamp: the real handlers take the requested limit as-is.
    let limit = query
        .limit
        .as_deref()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default_limit);
    let offset = query
        .cursor
        .as_deref()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);
    let mut ordered = items;
    if query.order.as_deref() != Some("asc") {
        ordered.reverse();
    }
    let total = ordered.len();
    let page: Vec<Value> = ordered.into_iter().skip(offset).take(limit).collect();
    let next_offset = offset.saturating_add(page.len());
    let next = ((cursor_on_last_page && !page.is_empty()) || next_offset < total)
        .then(|| json!(next_offset.to_string()));
    let previous = (offset > 0).then(|| json!(offset.saturating_sub(limit).to_string()));
    (page, json!({"previous": previous, "next": next}))
}

/// A scripted endpoint failure with the given HTTP status.
fn scripted_failure(status: u16) -> Response {
    let status = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    error_response(status, "_tag", "ScriptedFailure")
}

#[cfg(test)]
mod tests {
    use super::shell_limit;
    use super::turn_is_known;
    use crate::server::FakeConfig;

    #[test]
    fn shell_limit_zero_and_negative_are_empty_pages() {
        assert_eq!(shell_limit(Some(&"0".to_owned())), 0);
        assert_eq!(shell_limit(Some(&"-3".to_owned())), 0);
        assert_eq!(shell_limit(Some(&"7".to_owned())), 7);
        assert_eq!(shell_limit(None), 16 * 1024);
        assert_eq!(shell_limit(Some(&"bogus".to_owned())), 16 * 1024);
    }

    #[test]
    fn turn_is_known_from_messages_or_diff_keys_only() {
        let mut config = FakeConfig::default();
        config
            .messages
            .insert("ses_1".into(), vec![serde_json::json!({"id": "msg_user"})]);
        config.diffs.insert("ses_1:msg_a:msg_b".into(), vec![]);
        assert!(turn_is_known(&config, "ses_1", "msg_user"));
        assert!(turn_is_known(&config, "ses_1", "msg_a"));
        assert!(turn_is_known(&config, "ses_1", "msg_b"));
        assert!(!turn_is_known(&config, "ses_1", "msg_other"));
        assert!(!turn_is_known(&config, "ses_elsewhere", "msg_user"));
    }

    #[test]
    fn diff_context_counts_every_kept_context_line() {
        // Regression (OC-08#1): trailing/middle context lines were
        // appended to the body without incrementing the hunk counts.
        let patch = "@@ -1,9 +1,9 @@\n lead1\n lead2\n-old\n+new\n mid1\n mid2\n mid3\n-old2\n+new2\n tail1\n tail2\n";
        assert_eq!(
            super::apply_diff_context(patch, 1),
            "@@ -1,6 +1,6 @@\n lead2\n-old\n+new\n mid1\n mid3\n-old2\n+new2\n tail1\n"
        );
        assert_eq!(
            super::apply_diff_context(patch, 0),
            "@@ -1,2 +1,2 @@\n-old\n+new\n-old2\n+new2\n"
        );
        assert_eq!(super::apply_diff_context(patch, 9), patch);
    }

    fn two_session_config() -> FakeConfig {
        let mut config = FakeConfig {
            sessions: vec![
                serde_json::json!({"id": "ses_a", "title": "A"}),
                serde_json::json!({"id": "ses_b", "title": "B"}),
            ],
            ..FakeConfig::default()
        };
        config.messages.insert(
            "ses_a".to_owned(),
            vec![
                serde_json::json!({"id": "m1", "text": "one"}),
                serde_json::json!({"id": "m2", "text": "two"}),
                serde_json::json!({"id": "m3", "text": "three"}),
            ],
        );
        config
    }

    async fn body_text(response: axum::response::Response) -> String {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response body reads");
        String::from_utf8_lossy(&bytes).into_owned()
    }

    #[tokio::test]
    async fn project_inventory_returns_the_configured_projects() {
        let config = FakeConfig {
            projects: vec![
                serde_json::json!({
                    "id": "prj_a", "canonical": "/work/a", "name": "A",
                    "time": {"created": 1, "updated": 2, "active": 3},
                    "futureField": true
                }),
                serde_json::json!({
                    "id": "prj_b", "canonical": "/work/b",
                    "time": {"created": 4, "updated": 5, "active": 6}
                }),
            ],
            ..FakeConfig::default()
        };
        let server = super::FakeServer::start(config)
            .await
            .expect("fake server starts");
        let response = super::list_projects_route(
            axum::extract::State((server.state(), server.address())),
            axum::http::HeaderMap::new(),
        )
        .await;
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body: serde_json::Value =
            serde_json::from_str(&body_text(response).await).expect("project body");
        let projects = body.as_array().expect("project array");
        assert_eq!(projects.len(), 2);
        assert_eq!(projects[0]["id"], "prj_a");
        assert_eq!(projects[0]["futureField"], serde_json::json!(true));
        assert_eq!(projects[1]["id"], "prj_b");
    }

    #[tokio::test]
    async fn fork_copies_history_before_the_boundary() {
        // Regression (OC-08#8): forked sessions read back empty.
        let server = super::FakeServer::start(two_session_config())
            .await
            .expect("fake server starts");
        let state = server.state();
        let response = super::fork_session(
            axum::extract::State((state.clone(), server.address())),
            axum::http::HeaderMap::new(),
            axum::extract::Path("ses_a".to_owned()),
            axum::Json(super::ForkBody {
                before: Some("m3".to_owned()),
            }),
        )
        .await;
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        drop(body_text(response).await);
        let locked = state.lock().await;
        let copied = locked
            .config
            .messages
            .get("ses_fork_3")
            .expect("fork history copied");
        let ids: Vec<&str> = copied
            .iter()
            .filter_map(|message| message.get("id").and_then(serde_json::Value::as_str))
            .collect();
        assert_eq!(ids, ["m1", "m2"]);
    }

    #[tokio::test]
    async fn interrupt_only_reports_the_prompted_session() {
        // Regression (OC-08#9): one global running flag made any
        // session's interrupt report success.
        let server = super::FakeServer::start(two_session_config())
            .await
            .expect("fake server starts");
        let state = server.state();
        let prompted = super::prompt(
            axum::extract::State((state.clone(), server.address())),
            axum::http::HeaderMap::new(),
            axum::extract::Path("ses_a".to_owned()),
            axum::Json(super::PromptBody {
                text: "hi".to_owned(),
                delivery: None,
                files: Vec::new(),
                agents: Vec::new(),
                resume: None,
                id: None,
            }),
        )
        .await;
        assert_eq!(prompted.status(), axum::http::StatusCode::OK);
        drop(body_text(prompted).await);
        let wrong = super::interrupt(
            axum::extract::State((state.clone(), server.address())),
            axum::http::HeaderMap::new(),
            axum::extract::Path("ses_b".to_owned()),
        )
        .await;
        assert!(body_text(wrong).await.contains("\"interrupted\":false"));
        let right = super::interrupt(
            axum::extract::State((state.clone(), server.address())),
            axum::http::HeaderMap::new(),
            axum::extract::Path("ses_a".to_owned()),
        )
        .await;
        assert!(body_text(right).await.contains("\"interrupted\":true"));
    }

    #[tokio::test]
    async fn created_ids_stay_monotonic_after_a_delete() {
        // Regression (OC-08#4): ids derived from the list length were
        // reused after a session was deleted.
        let server = super::FakeServer::start(two_session_config())
            .await
            .expect("fake server starts");
        let state = server.state();
        let create = |title: &'static str| {
            let state = state.clone();
            let address = server.address();
            async move {
                super::create_session(
                    axum::extract::State((state, address)),
                    axum::http::HeaderMap::new(),
                    axum::Json(serde_json::json!({"title": title})),
                )
                .await
            }
        };
        let first = body_text(create("first").await).await;
        assert!(first.contains("ses_created_3"), "{first}");
        state.lock().await.config.sessions.retain(|session| {
            session.get("title").and_then(serde_json::Value::as_str) != Some("first")
        });
        let second = body_text(create("second").await).await;
        assert!(second.contains("ses_created_4"), "{second}");
    }

    #[tokio::test]
    async fn dropping_the_server_stops_the_task() {
        // Regression (OC-08#3): a bare JoinHandle detaches on drop.
        let server = super::FakeServer::start(two_session_config())
            .await
            .expect("fake server starts");
        let address = server.address();
        drop(server);
        for _ in 0..100 {
            if std::net::TcpStream::connect(address).is_err() {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("server still accepts connections after drop");
    }

    #[tokio::test]
    async fn revert_stage_unknown_session_is_not_found() {
        // Regression (OC-08#7): revert_step used to record the step
        // and answer success for a session that does not exist.
        let server = super::FakeServer::start(two_session_config())
            .await
            .expect("fake server starts");
        let state = server.state();
        let missing = super::revert_stage(
            axum::extract::State((state.clone(), server.address())),
            axum::http::HeaderMap::new(),
            axum::extract::Path("ses_missing".to_owned()),
            axum::Json(serde_json::json!({"messageID": "m1"})),
        )
        .await;
        assert_eq!(missing.status(), axum::http::StatusCode::NOT_FOUND);
        assert!(body_text(missing).await.contains("SessionNotFoundError"));
        assert!(state.lock().await.config.revert_steps.is_empty());
        let known = super::revert_stage(
            axum::extract::State((state.clone(), server.address())),
            axum::http::HeaderMap::new(),
            axum::extract::Path("ses_a".to_owned()),
            axum::Json(serde_json::json!({"messageID": "m1"})),
        )
        .await;
        assert_eq!(known.status(), axum::http::StatusCode::OK);
        drop(body_text(known).await);
        assert_eq!(state.lock().await.config.revert_steps, ["stage"]);
    }

    #[tokio::test]
    async fn run_shell_unknown_session_is_not_found() {
        // Regression (OC-08#7): run_shell never extracted the session
        // path, so a mistyped session still answered success.
        let server = super::FakeServer::start(two_session_config())
            .await
            .expect("fake server starts");
        let state = server.state();
        let missing = super::run_shell(
            axum::extract::State((state.clone(), server.address())),
            axum::http::HeaderMap::new(),
            axum::extract::Path("ses_missing".to_owned()),
            axum::Json(serde_json::json!({"command": "ls"})),
        )
        .await;
        assert_eq!(missing.status(), axum::http::StatusCode::NOT_FOUND);
        assert!(body_text(missing).await.contains("SessionNotFoundError"));
        assert!(state.lock().await.config.shell_commands.is_empty());
        let known = super::run_shell(
            axum::extract::State((state.clone(), server.address())),
            axum::http::HeaderMap::new(),
            axum::extract::Path("ses_a".to_owned()),
            axum::Json(serde_json::json!({"command": "ls"})),
        )
        .await;
        assert_eq!(known.status(), axum::http::StatusCode::NO_CONTENT);
        assert_eq!(state.lock().await.config.shell_commands, ["ls"]);
    }

    #[tokio::test]
    async fn list_inbox_unknown_session_is_not_found() {
        // Regression (OC-08#7): list_inbox returned an empty list for
        // a session that does not exist instead of a 404.
        let server = super::FakeServer::start(two_session_config())
            .await
            .expect("fake server starts");
        let state = server.state();
        let missing = super::list_inbox(
            axum::extract::State((state.clone(), server.address())),
            axum::http::HeaderMap::new(),
            axum::extract::Path("ses_missing".to_owned()),
        )
        .await;
        assert_eq!(missing.status(), axum::http::StatusCode::NOT_FOUND);
        assert!(body_text(missing).await.contains("SessionNotFoundError"));
        assert!(state.lock().await.inbox_reads.is_empty());
        let known = super::list_inbox(
            axum::extract::State((state.clone(), server.address())),
            axum::http::HeaderMap::new(),
            axum::extract::Path("ses_a".to_owned()),
        )
        .await;
        assert_eq!(known.status(), axum::http::StatusCode::OK);
        drop(body_text(known).await);
        assert_eq!(state.lock().await.inbox_reads, ["ses_a"]);
    }
}
