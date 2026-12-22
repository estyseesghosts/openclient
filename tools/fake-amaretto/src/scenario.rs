//! Scenario configuration for `FakeDaemon`.
//!
//! A scenario is plain data. It names the sessions the daemon starts
//! with, what an input round-trip replies, and which extra events
//! land between the user message and the assistant message. Tests
//! build one, hand it to the daemon, and then drive it further with
//! the broadcast helpers on `FakeDaemon`.

use amaretto_proto::client::AgentInfo;
use amaretto_proto::client::CommandInfo;
use amaretto_proto::client::CorePresence;
use amaretto_proto::client::GoalState as ProtoGoalState;
use amaretto_proto::client::JobInfo;
use amaretto_proto::client::McpServerInfo;
use amaretto_proto::client::ModelStatus;
use amaretto_proto::client::Prompt;
use amaretto_proto::client::ProviderStatus;
use amaretto_proto::client::QueueEntry;
use amaretto_proto::client::SessionCheckpointInfo;
use amaretto_proto::client::SessionDiffRes;
use amaretto_proto::client::SessionGoalRes;
use amaretto_proto::client::SessionMeta;
use amaretto_proto::client::SessionState;
use amaretto_proto::client::Status;
use amaretto_proto::client::TurnState;
use amaretto_proto::events::AssistantMessagePayload;
use amaretto_proto::events::Event;
use amaretto_proto::events::IrBlock;
use amaretto_proto::events::TurnEndedPayload;
use amaretto_proto::events::TurnStartedPayload;
use amaretto_proto::events::Usage;
use amaretto_proto::events::UserMessagePayload;
use amaretto_proto::live::LiveState;
use serde_json::Value;

/// Fixed timestamp used for events the daemon invents.
pub(crate) const FAKE_TS: &str = "2026-01-01T00:00:00.000Z";

/// What the daemon says back after a `session.input`.
#[derive(Debug, Clone, Default, PartialEq)]
pub enum InputReply {
    /// Reply with `echo: <input>`.
    #[default]
    Echo,
    /// Reply with this exact assistant text.
    Fixed(String),
    /// Append the events, leave the turn running, and send no
    /// assistant message. Pair with `session.interrupt` tests.
    Silent,
}

/// One extra event scripted into an input round-trip.
///
/// The daemon assigns the next seq and a deterministic timestamp
/// when the event lands, so a scenario never has to predict seqs
/// for events it did not author ahead of time.
#[derive(Debug, Clone, PartialEq)]
pub struct ScriptedEvent {
    /// Event kind, from the constants in `amaretto_proto::events`.
    pub kind: String,
    /// Kind-specific payload object.
    pub payload: Value,
}

impl ScriptedEvent {
    /// Scripts an event of `kind` carrying `payload`.
    #[must_use]
    pub fn new(kind: impl Into<String>, payload: Value) -> Self {
        Self {
            kind: kind.into(),
            payload,
        }
    }
}

/// The attach snapshot and starting state of one scripted session.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionScenario {
    /// Session metadata returned by list, create, attach and fork.
    pub meta: SessionMeta,
    /// Committed events, replayed in seq order on attach.
    pub events: Vec<Event>,
    /// Folded live state returned on attach.
    pub live: LiveState,
    /// Pending prompt returned on attach, if any.
    pub prompt: Option<Prompt>,
    /// Core and turn state returned on attach.
    pub state: SessionState,
    /// Last reported status returned on attach, if any.
    pub status: Option<Status>,
    /// Commands returned on attach.
    pub commands: Vec<CommandInfo>,
    /// Turn left open at startup, for interrupt scenarios. The id
    /// is what a later `session.interrupt` closes.
    pub active_turn: Option<String>,
    // --- ws-adapt-catalog section: catalog, goal, queue and
    // file-search scripting. Fields below belong to the catalog
    // surfaces workstream; operations fields live elsewhere.
    /// Agent definitions reported by `session.agents.list`.
    pub agents: Vec<AgentInfo>,
    /// MCP servers reported by `session.mcp.list`.
    pub mcp_servers: Vec<McpServerInfo>,
    /// Standing-goal snapshot reported by `session.goal.get` and
    /// mutated by the goal set/pause/resume/clear frames.
    pub goal: SessionGoalRes,
    /// Whether the goal plugin answers at all. When false the
    /// fake replies `unknown_type`, like a core without the
    /// plugin mounted, never a made-up goal.
    pub goal_mounted: bool,
    /// Whether the MCP plugin answers `session.mcp.list`. When
    /// false the fake replies `unknown_type`.
    pub mcp_mounted: bool,
    /// Queued steer and deferred entries reported by
    /// `session.queue.list`; `session.queue.cancel` removes
    /// one.
    pub queue: Vec<QueueEntry>,
    /// When true, queue requests reply with a `timeout` error
    /// instead of an answer, the shape the real daemon sends
    /// when the core does not answer a queue request in time.
    pub queue_times_out: bool,
    /// When true, queue requests reply with `core_unavailable` and
    /// the daemon's starting-core text, as it does before a core is
    /// ready to answer.
    pub queue_core_starting: bool,
    /// Root-relative paths `session.files.search` ranks.
    pub files: Vec<String>,
    // --- Operations section (diff, checkpoints, jobs, rewinding):
    // scripted replies for the frames the operations adapter speaks.
    /// Scripted `session.diff` reply; `None` answers `unavailable`,
    /// like a daemon with no checkpoints taken yet.
    pub diff: Option<SessionDiffRes>,
    /// Scripted `session.checkpoints.list` entries, newest first
    /// as the real daemon sends them.
    pub checkpoints: Vec<SessionCheckpointInfo>,
    /// Scripted `session.jobs.list` rows, in list order.
    pub jobs: Vec<JobInfo>,
    /// Scripted retained output per job id for `session.jobs.output`.
    pub job_outputs: std::collections::HashMap<String, String>,
    /// Files a scripted `session.checkpoint.rewind` reports as
    /// conflicts while `force` is false; empty forks cleanly.
    pub rewind_conflicts: Vec<String>,
    /// Conflicts a forked rewind still reports alongside its new
    /// session, the shape the real daemon sends when the restore
    /// races a changed file after the fork.
    pub rewind_forked_conflicts: Vec<String>,
    /// When true, the session-scoped agents frame answers
    /// `not_found` even though a session exists, so only the
    /// directory-keyed catalog frame can answer.
    pub session_agents_not_found: bool,
    /// Likewise for the session-scoped MCP frame.
    pub session_mcp_not_found: bool,
    /// When true, a fork of this session is born archived, so
    /// attaching the fork refuses busy: the shape a fork whose
    /// post-fork attach fails takes.
    pub fork_attach_refused: bool,
}

impl SessionScenario {
    /// A session with the given metadata and idle defaults.
    #[must_use]
    pub fn new(meta: SessionMeta) -> Self {
        Self {
            meta,
            events: Vec::new(),
            live: LiveState::default(),
            prompt: None,
            state: SessionState {
                core: CorePresence::Ready,
                turn: TurnState::Idle,
                compacting: false,
            },
            status: None,
            commands: Vec::new(),
            active_turn: None,
            agents: Vec::new(),
            mcp_servers: Vec::new(),
            goal: SessionGoalRes {
                text: None,
                state: ProtoGoalState::None,
                strikes: 0,
                max_strikes: 3,
            },
            goal_mounted: true,
            mcp_mounted: true,
            queue: Vec::new(),
            queue_times_out: false,
            queue_core_starting: false,
            files: Vec::new(),
            diff: None,
            checkpoints: Vec::new(),
            jobs: Vec::new(),
            job_outputs: std::collections::HashMap::new(),
            rewind_conflicts: Vec::new(),
            rewind_forked_conflicts: Vec::new(),
            session_agents_not_found: false,
            session_mcp_not_found: false,
            fork_attach_refused: false,
        }
    }

    /// Adds one committed event to the attach snapshot.
    #[must_use]
    pub fn event(mut self, event: Event) -> Self {
        self.events.push(event);
        self
    }

    /// Sets the folded live state returned on attach.
    #[must_use]
    pub fn live(mut self, live: LiveState) -> Self {
        self.live = live;
        self
    }

    /// Sets the pending prompt returned on attach.
    #[must_use]
    pub fn prompt(mut self, prompt: Prompt) -> Self {
        self.prompt = Some(prompt);
        self
    }

    /// Sets the core and turn state returned on attach.
    #[must_use]
    pub fn state(mut self, state: SessionState) -> Self {
        self.state = state;
        self
    }

    /// Sets the last reported status returned on attach.
    #[must_use]
    pub fn status(mut self, status: Status) -> Self {
        self.status = Some(status);
        self
    }

    /// Sets the commands returned on attach.
    #[must_use]
    pub fn commands(mut self, commands: Vec<CommandInfo>) -> Self {
        self.commands = commands;
        self
    }

    /// Scripts the `session.diff` reply for this session.
    #[must_use]
    pub fn diff(mut self, diff: SessionDiffRes) -> Self {
        self.diff = Some(diff);
        self
    }

    /// Adds one scripted checkpoint (list order is the caller's).
    #[must_use]
    pub fn checkpoint(mut self, checkpoint: SessionCheckpointInfo) -> Self {
        self.checkpoints.push(checkpoint);
        self
    }

    /// Adds one scripted background job.
    #[must_use]
    pub fn job(mut self, job: JobInfo) -> Self {
        self.jobs.push(job);
        self
    }

    /// Scripts retained output for one job id.
    #[must_use]
    pub fn job_output(mut self, id: impl Into<String>, text: impl Into<String>) -> Self {
        self.job_outputs.insert(id.into(), text.into());
        self
    }

    /// Scripts rewind conflicts: while `force` is false a rewind
    /// answers `conflicts_no_fork` naming these paths.
    #[must_use]
    pub fn rewind_conflicts(mut self, conflicts: Vec<String>) -> Self {
        self.rewind_conflicts = conflicts;
        self
    }

    /// Scripts a rewind that forks and still reports these
    /// conflicts beside the new session id.
    #[must_use]
    pub fn rewind_forked_conflicts(mut self, conflicts: Vec<String>) -> Self {
        self.rewind_forked_conflicts = conflicts;
        self
    }

    /// Scripts the session-scoped agents frame answering
    /// `not_found` for this session.
    #[must_use]
    pub fn session_agents_not_found(mut self) -> Self {
        self.session_agents_not_found = true;
        self
    }

    /// Scripts the session-scoped MCP frame answering
    /// `not_found` for this session.
    #[must_use]
    pub fn session_mcp_not_found(mut self) -> Self {
        self.session_mcp_not_found = true;
        self
    }

    /// Scripts forks of this session attaching as refused:
    /// the fork is born archived.
    #[must_use]
    pub fn fork_attach_refused(mut self) -> Self {
        self.fork_attach_refused = true;
        self
    }

    /// Leaves turn `turn_id` running, awaiting an interrupt.
    #[must_use]
    pub fn active_turn(mut self, turn_id: impl Into<String>) -> Self {
        self.active_turn = Some(turn_id.into());
        self.state.turn = TurnState::Running;
        self
    }

    // --- ws-adapt-catalog section: builders for the catalog,
    // goal, queue and file-search scripting above. ---

    /// Sets the agent definitions `session.agents.list` reports.
    #[must_use]
    pub fn agents(mut self, agents: Vec<AgentInfo>) -> Self {
        self.agents = agents;
        self
    }

    /// Sets the MCP servers `session.mcp.list` reports.
    #[must_use]
    pub fn mcp_servers(mut self, servers: Vec<McpServerInfo>) -> Self {
        self.mcp_servers = servers;
        self
    }

    /// Sets the standing goal `session.goal.get` starts from.
    #[must_use]
    pub fn goal(mut self, goal: SessionGoalRes) -> Self {
        self.goal = goal;
        self
    }

    /// Runs the goal plugin unmounted: every goal frame replies
    /// `unknown_type` instead of a goal snapshot.
    #[must_use]
    pub fn without_goal_plugin(mut self) -> Self {
        self.goal_mounted = false;
        self
    }

    /// Runs the MCP plugin unmounted: `session.mcp.list` replies
    /// `unknown_type` instead of a server list.
    #[must_use]
    pub fn without_mcp_plugin(mut self) -> Self {
        self.mcp_mounted = false;
        self
    }

    /// Sets the queue entries `session.queue.list` reports.
    #[must_use]
    pub fn queue(mut self, entries: Vec<QueueEntry>) -> Self {
        self.queue = entries;
        self
    }

    /// Makes queue requests fail with a `timeout` error reply.
    #[must_use]
    pub fn with_queue_timeout(mut self) -> Self {
        self.queue_times_out = true;
        self
    }

    /// Makes queue requests fail as they do while the core starts.
    #[must_use]
    pub fn with_core_starting(mut self) -> Self {
        self.queue_core_starting = true;
        self
    }

    /// Sets the paths `session.files.search` ranks.
    #[must_use]
    pub fn files(mut self, paths: Vec<String>) -> Self {
        self.files = paths;
        self
    }
}

/// Everything a `FakeDaemon` starts with.
#[derive(Debug, Clone, PartialEq)]
pub struct Scenario {
    /// Daemon description reported by the hello reply.
    pub daemon: String,
    /// Sessions the daemon starts with.
    pub sessions: Vec<SessionScenario>,
    /// Providers reported by `daemon.status`.
    pub providers: Vec<ProviderStatus>,
    /// Models reported by `daemon.status`.
    pub models: Vec<ModelStatus>,
    /// What `session.input` answers with.
    pub input_reply: InputReply,
    /// Extra events appended on every input, between the user
    /// message and the assistant reply, in order.
    pub input_events: Vec<ScriptedEvent>,
}

impl Default for Scenario {
    fn default() -> Self {
        Self {
            daemon: format!("amaretto-daemon/{}", amaretto_proto::VERSION),
            sessions: Vec::new(),
            providers: Vec::new(),
            models: Vec::new(),
            input_reply: InputReply::Echo,
            input_events: Vec::new(),
        }
    }
}

impl Scenario {
    /// Adds one scripted session.
    #[must_use]
    pub fn with_session(mut self, session: SessionScenario) -> Self {
        self.sessions.push(session);
        self
    }

    /// Adds one model to the `daemon.status` reply.
    #[must_use]
    pub fn with_model(mut self, model: ModelStatus) -> Self {
        self.models.push(model);
        self
    }

    /// Adds one provider to the `daemon.status` reply.
    #[must_use]
    pub fn with_provider(mut self, provider: ProviderStatus) -> Self {
        self.providers.push(provider);
        self
    }

    /// Sets what `session.input` answers with.
    #[must_use]
    pub fn with_input_reply(mut self, reply: InputReply) -> Self {
        self.input_reply = reply;
        self
    }

    /// Scripts one extra event into every input round-trip.
    #[must_use]
    pub fn with_input_event(mut self, event: ScriptedEvent) -> Self {
        self.input_events.push(event);
        self
    }

    /// Sets the daemon description reported by the hello reply.
    #[must_use]
    pub fn with_daemon(mut self, daemon: impl Into<String>) -> Self {
        self.daemon = daemon.into();
        self
    }
}

/// Metadata for a scripted session with deterministic timestamps.
///
/// The id is whatever the test wants (`"s-1"` is fine); the fake
/// never validates ULID shape.
#[must_use]
pub fn session_meta(id: &str) -> SessionMeta {
    SessionMeta {
        id: id.to_owned(),
        cwd: "/tmp/fake-amaretto".to_owned(),
        title: Some(format!("fake {id}")),
        created_at: FAKE_TS.to_owned(),
        updated_at: FAKE_TS.to_owned(),
        model: "fake/test-model".to_owned(),
        profile: "default".to_owned(),
        last_seq: 0,
        parent_id: None,
        kind: "main".to_owned(),
        label: None,
        forked_from: None,
        agent: None,
        worktree: None,
        wait: None,
        archived_at: None,
    }
}

/// A `user-message` event at `seq`.
#[must_use]
pub fn user_message_event(seq: i64, text: &str) -> Event {
    let payload = UserMessagePayload {
        content: vec![IrBlock::Text {
            text: text.to_owned(),
        }],
        steer: false,
        from_session: None,
        hop: None,
    };
    event(seq, amaretto_proto::events::USER_MESSAGE, payload)
}

/// An `assistant-message` event at `seq`.
#[must_use]
pub fn assistant_message_event(seq: i64, text: &str) -> Event {
    assistant_message_event_from(seq, "fake/test-model", text)
}

/// An `assistant-message` event at `seq` for one `provider/model`.
#[must_use]
pub fn assistant_message_event_from(seq: i64, model_ref: &str, text: &str) -> Event {
    let (provider, model) = model_ref.split_once('/').unwrap_or(("fake", model_ref));
    let payload = AssistantMessagePayload {
        provider: provider.to_owned(),
        model: model.to_owned(),
        message_id: None,
        content: vec![IrBlock::Text {
            text: text.to_owned(),
        }],
        stop_reason: "end_turn".to_owned(),
        usage: Usage::default(),
        interrupted: false,
        usage_raw: None,
        request_sha256: None,
        tail_sha256: None,
        request_blob: None,
    };
    event(seq, amaretto_proto::events::ASSISTANT_MESSAGE, payload)
}

/// A `turn-started` event at `seq`.
#[must_use]
pub fn turn_started_event(seq: i64, turn_id: &str) -> Event {
    let payload = TurnStartedPayload {
        turn_id: turn_id.to_owned(),
        trigger: "input".to_owned(),
        wait_id: None,
    };
    event(seq, amaretto_proto::events::TURN_STARTED, payload)
}

/// A `turn-ended` event at `seq` with one `reason`
/// (`end_turn`, `interrupted`, ...).
#[must_use]
pub fn turn_ended_event(seq: i64, turn_id: &str, reason: &str) -> Event {
    let payload = TurnEndedPayload {
        turn_id: turn_id.to_owned(),
        reason: reason.to_owned(),
        detail: None,
        wait: None,
    };
    event(seq, amaretto_proto::events::TURN_ENDED, payload)
}

/// A bare event at `seq` from a typed payload.
///
/// # Panics
///
/// Panics if the payload cannot be serialized to JSON. Scripted payloads
/// are plain data, so this does not happen for them.
#[must_use]
pub fn event<T: serde::Serialize>(seq: i64, kind: &str, payload: T) -> Event {
    Event {
        seq,
        ts: deterministic_ts(seq),
        kind: kind.to_owned(),
        payload: serde_json::to_value(payload)
            .expect("scripted payloads are plain data and must serialise"),
    }
}

/// Deterministic timestamp for an invented event: the fake epoch
/// plus `seq` seconds.
#[must_use]
pub fn deterministic_ts(seq: i64) -> String {
    let seconds = seq.rem_euclid(3600);
    format!("2026-01-01T00:{:02}:{:02}.000Z", seconds / 60, seconds % 60)
}

/// A script call started at seq.
#[must_use]
pub fn script_call_started_event(
    seq: i64,
    parent_call_id: &str,
    script_id: &str,
    call_id: &str,
    name: &str,
    summary: &str,
) -> Event {
    event(
        seq,
        amaretto_proto::events::SCRIPT_CALL_STARTED,
        amaretto_proto::events::ScriptCallStartedPayload {
            parent_call_id: parent_call_id.to_owned(),
            script_id: script_id.to_owned(),
            call_id: call_id.to_owned(),
            name: name.to_owned(),
            ui: amaretto_proto::events::ToolStartedUi {
                subject: None,
                description: None,
                title: name.to_owned(),
                summary: summary.to_owned(),
            },
        },
    )
}

/// A script call result at seq.
#[must_use]
pub fn script_call_result_event(
    seq: i64,
    parent_call_id: &str,
    script_id: &str,
    call_id: &str,
    name: &str,
    content: &str,
) -> Event {
    event(
        seq,
        amaretto_proto::events::SCRIPT_CALL_RESULT,
        amaretto_proto::events::ScriptCallResultPayload {
            parent_call_id: parent_call_id.to_owned(),
            script_id: script_id.to_owned(),
            call_id: call_id.to_owned(),
            name: name.to_owned(),
            is_error: false,
            content: content.to_owned(),
            synthetic: false,
            duration_ms: 1,
            ui: amaretto_proto::events::ToolResultUi {
                summary: "ok".to_owned(),
                body_kind: "none".to_owned(),
                body: String::new(),
                diff: Vec::new(),
                child_session: None,
                background: false,
            },
        },
    )
}

// --- Operations section: constructors for scripted replies. ---

/// A scripted checkpoint entry. `seq`/`turn_id` are the handles
/// `session.diff` and `session.checkpoint.rewind` accept.
#[must_use]
pub fn checkpoint_info(
    checkpoint_id: &str,
    turn_id: Option<&str>,
    seq: Option<i64>,
) -> SessionCheckpointInfo {
    SessionCheckpointInfo {
        checkpoint_id: checkpoint_id.to_owned(),
        tree: format!("tree-{checkpoint_id}"),
        commit: format!("commit-{checkpoint_id}"),
        reason: "turn".to_owned(),
        label: None,
        created_at: FAKE_TS.to_owned(),
        turn_id: turn_id.map(str::to_owned),
        seq,
    }
}

/// A scripted running shell job.
#[must_use]
pub fn running_shell_job(id: &str, command: &str) -> JobInfo {
    job(id, amaretto_proto::client::JobKind::Shell, command)
}

/// A scripted finished shell job with a clean exit.
#[must_use]
pub fn finished_shell_job(id: &str, command: &str) -> JobInfo {
    let mut job = running_shell_job(id, command);
    job.state = amaretto_proto::client::JobState::Finished;
    job.finished_at = Some(FAKE_TS.to_owned());
    job.exit = Some(amaretto_proto::client::JobExit {
        exit_code: Some(0),
        signal: None,
        timed_out: false,
        killed: false,
        dropped_bytes: 0,
        tail: String::new(),
    });
    job
}

/// A scripted job row with running defaults.
#[must_use]
pub fn job(id: &str, kind: amaretto_proto::client::JobKind, command: &str) -> JobInfo {
    JobInfo {
        id: id.to_owned(),
        kind,
        state: amaretto_proto::client::JobState::Running,
        command: command.to_owned(),
        argv: Vec::new(),
        name: None,
        cwd: "/tmp/fake-amaretto".to_owned(),
        pid: 4242,
        started_at: FAKE_TS.to_owned(),
        finished_at: None,
        exit: None,
    }
}

/// A tool result at seq.
#[must_use]
pub fn tool_result_event(seq: i64, tool_call_id: &str, name: &str, content: &str) -> Event {
    event(
        seq,
        amaretto_proto::events::TOOL_RESULT,
        amaretto_proto::events::ToolResultPayload {
            tool_call_id: tool_call_id.to_owned(),
            name: name.to_owned(),
            content: amaretto_proto::events::ToolResultContent::Text(content.to_owned()),
            is_error: false,
            blob: None,
            synthetic: false,
            duration_ms: 1,
            ui: amaretto_proto::events::ToolResultUi {
                summary: "ok".to_owned(),
                body_kind: "none".to_owned(),
                body: String::new(),
                diff: Vec::new(),
                child_session: None,
                background: false,
            },
        },
    )
}

/// A tool-approval prompt, as the daemon offers it on attach. Callers that
/// drive a client through the fake need no proto types of their own.
#[must_use]
pub fn approval_prompt(prompt_id: &str, title: &str) -> amaretto_proto::client::Prompt {
    amaretto_proto::client::Prompt {
        prompt_id: prompt_id.to_owned(),
        tool_call_id: "call".to_owned(),
        title: title.to_owned(),
        detail: "ls".to_owned(),
        choices: vec![
            amaretto_proto::events::PromptChoice {
                id: "approve_once".to_owned(),
                key: "y".to_owned(),
                label: "Allow once".to_owned(),
            },
            amaretto_proto::events::PromptChoice {
                id: "deny".to_owned(),
                key: "n".to_owned(),
                label: "Deny".to_owned(),
            },
        ],
        kind: amaretto_proto::client::PromptKind::Approval,
        allow_text: false,
        text_placeholder: None,
        timeout_s: None,
        via_child: None,
        questions: Vec::new(),
    }
}
