//! Operations surfaces: session editing, diffs, checkpoints and
//! rewind, background jobs and shells.
//!
//! Each mapping is deliberately literal. Amaretto answers these
//! operations with structured frames (`session.diff` hunks,
//! `session.checkpoints.list`, `session.jobs.list` and friends),
//! so the adapter translates fields instead of parsing the
//! rendered `/diff` view or any other human output. Where the
//! harness contract is narrower than the daemon frame, the loss
//! is named here rather than papered over:
//!
//! * `FileDiff.patch` is text, so structured hunks are rendered
//!   to a unified patch locally, from the frame's own line kinds
//!   and line numbers. Nothing is scraped.
//! * `JobBackend::cancel` names only a job id, while Amaretto
//!   jobs are addressed per session and job ids repeat across
//!   sessions (p1 in each). Listed jobs therefore carry a
//!   session-qualified id (session#job) and session_id, and
//!   cancel accepts that qualified form unambiguously. A bare
//!   id is still accepted for callers that hold one: the adapter
//!   remembers the set of sessions holding each running job;
//!   more than one holder is a conflict, never a guessed kill.
//!   Finished jobs are pruned when observed.
//! * Rewind is atomic on the daemon (fork plus restore in one
//!   frame, reported as `ForkCheckpoint`), so the staged
//!   stage/commit/clear split is held in the shared session
//!   cache (inherited across reconnect generations): stage
//!   resolves and remembers a checkpoint and a files mode,
//!   commit sends it, with force when the caller retries a
//!   conflict. A conversation-only commit plain-forks instead
//!   of sending the checkpoint frame, which always restores. A
//!   successful commit forks a new session; this connection
//!   attaches the fork (even if it never attached the source)
//!   and the daemon's `session.switch` notification surfaces as
//!   `SessionCreated`. The switch is a notification, not an
//!   invalidation: the source session stays live under its old
//!   key, by fork semantics.
//! * `remove_shell` maps to `session.shell.kill`. Amaretto has
//!   no forget-a-shell frame: the proto frame catalogue offers
//!   jobs list/output/kill/detach and shell run/kill only, with
//!   no forget, remove or purge frame to send, so a killed or
//!   finished shell stays listed as a finished job; there is
//!   no second list to erase it from and none is invented here.

use amaretto_proto::client::CorePresence;
use amaretto_proto::client::EmptyBody;
use amaretto_proto::client::JobExit;
use amaretto_proto::client::JobInfo as ProtoJobInfo;
use amaretto_proto::client::JobKind;
use amaretto_proto::client::JobState;
use amaretto_proto::client::SessionAgentSetReq;
use amaretto_proto::client::SessionAgentSetRes;
use amaretto_proto::client::SessionArchiveReq;
use amaretto_proto::client::SessionArchiveRes;
use amaretto_proto::client::SessionAttachRes;
use amaretto_proto::client::SessionCheckpointInfo as ProtoCheckpointInfo;
use amaretto_proto::client::SessionCheckpointRewindReq;
use amaretto_proto::client::SessionCheckpointRewindRes;
use amaretto_proto::client::SessionCheckpointsListReq;
use amaretto_proto::client::SessionCheckpointsListRes;
use amaretto_proto::client::SessionCommandReq;
use amaretto_proto::client::SessionDeleteReq;
use amaretto_proto::client::SessionDeleteRes;
use amaretto_proto::client::SessionDiffFile;
use amaretto_proto::client::SessionDiffLineKind;
use amaretto_proto::client::SessionForkReq;
use amaretto_proto::client::SessionForkRes;
use amaretto_proto::client::SessionJobsDetachReq;
use amaretto_proto::client::SessionJobsDetachRes;
use amaretto_proto::client::SessionJobsKillReq;
use amaretto_proto::client::SessionJobsKillRes;
use amaretto_proto::client::SessionJobsListReq;
use amaretto_proto::client::SessionJobsListRes;
use amaretto_proto::client::SessionJobsOutputReq;
use amaretto_proto::client::SessionJobsOutputRes;
use amaretto_proto::client::SessionListReq;
use amaretto_proto::client::SessionListRes;
use amaretto_proto::client::SessionMeta;
use amaretto_proto::client::SessionModelSetReq;
use amaretto_proto::client::SessionModelSetRes;
use amaretto_proto::client::SessionRenameReq;
use amaretto_proto::client::SessionShellKillRes;
use amaretto_proto::client::SessionShellRunReq;
use amaretto_proto::client::SessionShellRunRes;
use amaretto_proto::client::SessionState;
use amaretto_proto::client::SessionUnarchiveReq;
use amaretto_proto::client::SessionUnarchiveRes;
use amaretto_proto::client::TurnState;
use amaretto_proto::events::Event;
use amaretto_proto::events::TurnEndedPayload;
use harness_api::BackendError;
use harness_api::Delivery;
use harness_api::ErrorKind;
use harness_api::FileDiff;
use harness_api::FileStatus;
use harness_api::HistoryRecord;
use harness_api::JobBackend;
use harness_api::JobInfo;
use harness_api::ManagementBackend;
use harness_api::ModelRef;
use harness_api::Pending;
use harness_api::PromptAgentAttachment;
use harness_api::PromptFileAttachment;
use harness_api::RevertState;
use harness_api::RewindBackend;
use harness_api::RewindFiles;
use harness_api::RewindOptions;
use harness_api::SessionRecord;
use harness_api::ShellOutput;
use identity::MessageId;
use identity::OperationTarget;
use identity::SessionId;
use identity::SessionKey;
use serde_json::json;

/// Wire type of a fork request, which the proto crate does not name.
const SESSION_FORK: &str = "session.fork";

use crate::catalog;
use crate::connection::json_body;
use crate::connection::AmarettoConnection;
use crate::connection::HISTORY_REPLAY_LIMIT;
use crate::conversation;
use crate::transport::StagedRewind;

/// One checkpoint as `list_checkpoints` reports it: the daemon's
/// own fields, with its creation time parsed to milliseconds when
/// the timestamp parses and `0.0` when it does not (never a
/// guessed time).
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct CheckpointInfo {
    /// Checkpoint id, the handle `rewind_to_checkpoint` accepts.
    pub id: String,
    /// Why the checkpoint was taken.
    pub reason: String,
    /// Optional label.
    pub label: Option<String>,
    /// Creation time in milliseconds, or `0.0` when unparseable.
    pub created_ms: f64,
    /// Owning turn id, when the daemon recorded one.
    pub turn_id: Option<String>,
    /// Checkpoint event seq, when the daemon recorded one.
    pub seq: Option<i64>,
}

impl From<&ProtoCheckpointInfo> for CheckpointInfo {
    fn from(value: &ProtoCheckpointInfo) -> Self {
        Self {
            id: value.checkpoint_id.clone(),
            reason: value.reason.clone(),
            label: value.label.clone(),
            created_ms: conversation::parse_ts_ms(&value.created_at).unwrap_or(0.0),
            turn_id: value.turn_id.clone(),
            seq: value.seq,
        }
    }
}

/// What a checkpoint rewind did, stated plainly. Amaretto never
/// rewrites the source session: a rewind either forks a new
/// session and restores files (`new_session` present), or it
/// refuses without forking and names the conflicting files.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct RewindOutcome {
    /// The forked session, when one was created.
    pub new_session: Option<SessionRecord>,
    /// Conflicting paths. Empty on a clean fork; when a fork
    /// happened anyway, the paths ride beside `new_session`.
    pub conflicts: Vec<String>,
    /// Turn-boundary seq the fork used.
    pub fork_seq: i64,
    /// Checkpoint that was (or would have been) restored.
    pub restored_checkpoint: String,
    /// Checkpoint taken of the restored tree, when restore ran.
    pub new_checkpoint: Option<String>,
}

/// The seq of the history entry naming `message`, resolved from
/// a replay attach. A message outside the replay is not found
/// rather than guessed at.
pub(crate) fn message_seq_in(
    session: &SessionKey,
    attach: &SessionAttachRes,
    message: &MessageId,
) -> Result<i64, BackendError> {
    let decoded = conversation::decode_events(session, &attach.events);
    let wanted = message.as_str();
    decoded
        .iter()
        .find_map(|record| match &record.record {
            HistoryRecord::Entry(entry) => {
                let by_message = entry
                    .message()
                    .is_some_and(|found| found.native() == wanted);
                let by_item = entry.item().native() == wanted;
                by_message
                    .then_some(record.seq)
                    .or_else(|| by_item.then_some(record.seq))
            }
            HistoryRecord::Diagnostic(_) => None,
        })
        .ok_or_else(|| {
            BackendError::new(
                ErrorKind::NotFound,
                "amaretto has no such message in the replayed history",
            )
        })
}

/// Job lifecycle word for the harness contract, from the exit
/// the daemon recorded. A finished job with no recorded exit is
/// an error, never a completion.
fn job_status(state: JobState, exit: Option<&JobExit>) -> &'static str {
    match state {
        JobState::Running => "running",
        JobState::Finished => match exit {
            Some(exit) if exit.killed || exit.signal.is_some() => "cancelled",
            Some(exit) if exit.timed_out => "error",
            Some(exit) if exit.exit_code == Some(0) => "completed",
            _ => "error",
        },
    }
}

/// Separator of a session-qualified job id: session#job. Session
/// ids and daemon job ids (`p<n>`, or a numeric call id) never
/// contain #, so the split is unambiguous.
const JOB_ID_SEPARATOR: char = '#';

/// The session-qualified job id a listed job carries.
#[must_use]
pub(crate) fn qualified_job_id(session: &str, job: &str) -> String {
    format!("{session}{JOB_ID_SEPARATOR}{job}")
}

/// Splits a session-qualified job id into (session, bare job),
/// when both halves are non-empty.
fn split_qualified_job(id: &str) -> Option<(&str, &str)> {
    let (session, job) = id.split_once(JOB_ID_SEPARATOR)?;
    if session.is_empty() || job.is_empty() {
        None
    } else {
        Some((session, job))
    }
}

/// Translates one daemon job row for one session. The neutral id
/// is session-qualified because bare daemon ids repeat across
/// sessions; shell_id keeps the bare daemon id the shell frames
/// are addressed by, next to the owning session.
fn job_info(value: &ProtoJobInfo, session: &SessionId) -> JobInfo {
    let kind = match value.kind {
        JobKind::Shell => "shell",
        JobKind::Call => "call",
    };
    JobInfo {
        id: qualified_job_id(session.as_str(), &value.id),
        session_id: Some(session.clone()),
        kind: kind.to_owned(),
        status: job_status(value.state, value.exit.as_ref()).to_owned(),
        title: value.name.clone(),
        command: Some(value.command.clone()),
        description: None,
        shell_id: (value.kind == JobKind::Shell).then(|| value.id.clone()),
        child_session_id: None,
    }
}

/// Renders one file's structured hunks as a unified patch. This
/// is the inverse of parsing rendered text: every line, marker
/// and line number comes from the `session.diff` frame itself.
fn render_patch(file: &SessionDiffFile) -> String {
    let mut patch = String::new();
    for hunk in &file.hunks {
        patch.push_str(&format!(
            "@@ -{},{} +{},{} @@\n",
            hunk.old_start, hunk.old_lines, hunk.new_start, hunk.new_lines
        ));
        for line in &hunk.lines {
            let marker = match line.kind {
                SessionDiffLineKind::Context => ' ',
                SessionDiffLineKind::Added => '+',
                SessionDiffLineKind::Deleted => '-',
            };
            patch.push(marker);
            patch.push_str(&line.text);
            patch.push('\n');
        }
    }
    patch
}

/// Whether a `session.diff` reply carried every file or was cut short.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DiffCompleteness {
    Complete,
    Truncated,
}

/// Translates one `session.diff` file. Renames and type changes
/// have no word in the harness status enum, so they report
/// `Unknown` instead of claiming a plain modification.
pub(crate) fn file_diff(file: &SessionDiffFile, completeness: DiffCompleteness) -> FileDiff {
    use amaretto_proto::core::DiffStatus;
    let status = match file.status {
        DiffStatus::Added => FileStatus::Added,
        DiffStatus::Deleted => FileStatus::Deleted,
        DiffStatus::Modified => FileStatus::Modified,
        DiffStatus::Renamed | DiffStatus::TypeChanged => FileStatus::Unknown,
    };
    FileDiff {
        file: file.path.clone(),
        patch: if file.binary {
            String::new()
        } else {
            render_patch(file)
        },
        additions: file.additions,
        deletions: file.deletions,
        status,
        // When the daemon truncates, changed files may carry
        // only part of their hunks; the frame has no per-file
        // cut flag, so every non-binary file in a truncated
        // result reports `more` rather than claiming completeness.
        more: completeness == DiffCompleteness::Truncated && !file.binary,
    }
}

impl AmarettoConnection {
    /// The checkpoints of one session, newest first, as the
    /// daemon lists them. This harness contract has no
    /// checkpoint listing method, so the adapter offers it
    /// directly; `stage` resolves boundaries against the same
    /// list.
    pub fn list_checkpoints<'a>(
        &'a self,
        session: &'a SessionKey,
    ) -> Pending<'a, Vec<CheckpointInfo>> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            let checkpoints = self.fetch_checkpoints(&sid).await?;
            Ok(checkpoints.iter().map(CheckpointInfo::from).collect())
        })
    }

    /// Rewinds one session to `checkpoint_id` now, without
    /// staging. On success the outcome names the forked session;
    /// on conflicts it names the blocking files and nothing was
    /// forked or restored. The session switch is reflected in
    /// this connection's attachments, not hidden.
    pub fn rewind_to_checkpoint<'a>(
        &'a self,
        target: &'a OperationTarget,
        checkpoint_id: &'a str,
    ) -> Pending<'a, RewindOutcome> {
        Box::pin(async move {
            if checkpoint_id.trim().is_empty() {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "checkpoint id is empty",
                ));
            }
            let sid = self.own_target(target)?;
            self.rewind_inner(&sid, checkpoint_id, false).await
        })
    }

    /// The staged rewind `session()` and session lists report.
    /// It lives in the shared session cache, so a read after a
    /// reconnect still reports the stage and its mode.
    pub(crate) fn staged_revert(&self, sid: &str) -> Result<Option<RevertState>, BackendError> {
        // No transport yet means no stage can exist (stages are
        // recorded through a live transport), so that stays
        // Ok(None); a poisoned shared lock surfaces as Err.
        let Ok(transport) = self.transport() else {
            return Ok(None);
        };
        Ok(transport.staged_rewind(sid)?.map(|staged| RevertState {
            message_id: staged.boundary.clone(),
            snapshot: if staged.checkpoint_id.is_empty() {
                None
            } else {
                Some(staged.checkpoint_id.clone())
            },
            files: Vec::new(),
            files_mode: staged.files_mode,
        }))
    }

    async fn fetch_checkpoints(&self, sid: &str) -> Result<Vec<ProtoCheckpointInfo>, BackendError> {
        let transport = self.live_transport().await?;
        let body = serde_json::to_value(SessionCheckpointsListReq { limit: Some(500) })
            .map_err(|error| BackendError::decode(error.to_string()))?;
        let reply: SessionCheckpointsListRes = transport
            .request_typed(
                amaretto_proto::client::SESSION_CHECKPOINTS_LIST,
                Some(sid),
                body,
            )
            .await?;
        Ok(reply.checkpoints)
    }

    async fn fetch_jobs(
        &self,
        sid: &str,
        running_only: bool,
    ) -> Result<Vec<ProtoJobInfo>, BackendError> {
        let transport = self.live_transport().await?;
        let body = serde_json::to_value(SessionJobsListReq {
            kind: None,
            running_only,
        })
        .map_err(|error| BackendError::decode(error.to_string()))?;
        let reply: SessionJobsListRes = transport
            .request_typed(amaretto_proto::client::SESSION_JOBS_LIST, Some(sid), body)
            .await?;
        self.remember_jobs(sid, &reply.jobs);
        Ok(reply.jobs)
    }

    /// Records the sessions holding each running job. Finished
    /// jobs are pruned for this session: their ids keep
    /// recurring across sessions, and a stale finished entry
    /// would otherwise grow the map forever and shadow a later
    /// running job with the same id.
    fn remember_jobs(&self, sid: &str, jobs: &[ProtoJobInfo]) {
        if let Ok(mut map) = self.job_sessions.lock() {
            for job in jobs {
                match job.state {
                    JobState::Running => {
                        map.entry(job.id.clone())
                            .or_default()
                            .insert(sid.to_owned());
                    }
                    JobState::Finished => Self::forget_job_in(&mut map, &job.id, sid),
                }
            }
        }
    }

    fn forget_job_in(
        map: &mut std::collections::HashMap<String, std::collections::BTreeSet<String>>,
        job_id: &str,
        sid: &str,
    ) {
        if let Some(owners) = map.get_mut(job_id) {
            owners.remove(sid);
            if owners.is_empty() {
                map.remove(job_id);
            }
        }
    }

    fn forget_job(&self, job_id: &str, sid: &str) {
        if let Ok(mut map) = self.job_sessions.lock() {
            Self::forget_job_in(&mut map, job_id, sid);
        }
    }

    /// Detaches this connection from one session when attached,
    /// returning whether it detached. Archive and delete refuse
    /// while any client is attached, including this one, so the
    /// adapter detaches its own attachment first instead of
    /// failing every such call. A failed detach frame is an
    /// error and leaves the local attachment in place: the
    /// caller must not proceed as if detached.
    async fn detach_if_attached(&self, sid: &str) -> Result<bool, BackendError> {
        let was_attached = self
            .attached
            .lock()
            .map(|set| set.contains(sid))
            .unwrap_or(false);
        if !was_attached {
            return Ok(false);
        }
        let transport = self.live_transport().await?;
        drop(
            transport
                .request_typed::<serde_json::Value>(
                    amaretto_proto::client::SESSION_DETACH,
                    Some(sid),
                    json!({}),
                )
                .await?,
        );
        if let Ok(mut set) = self.attached.lock() {
            set.remove(sid);
        }
        Ok(true)
    }

    /// Re-attaches after an archive or delete refusal restored
    /// the pre-call state. Best effort: the refusal error is
    /// already being returned, and a failed re-attach must not
    /// mask it (the next read attaches again anyway).
    async fn reattach_if_detached(&self, sid: &str, was_detached: bool) {
        if was_detached {
            drop(self.attach(sid, 0).await);
        }
    }

    /// Sends one checkpoint rewind and translates the outcome,
    /// reflecting a fork in this connection's attachments and
    /// cache. Shared by `rewind_to_checkpoint` and staged commit.
    async fn rewind_inner(
        &self,
        sid: &str,
        checkpoint_id: &str,
        force: bool,
    ) -> Result<RewindOutcome, BackendError> {
        if checkpoint_id.trim().is_empty() {
            return Err(BackendError::new(
                ErrorKind::InvalidRequest,
                "checkpoint id is empty",
            ));
        }
        let transport = self.live_transport().await?;
        let body = serde_json::to_value(SessionCheckpointRewindReq {
            checkpoint_id: checkpoint_id.to_owned(),
            fork_seq: None,
            force,
        })
        .map_err(|error| BackendError::decode(error.to_string()))?;
        let reply: SessionCheckpointRewindRes = transport
            .request_typed(
                amaretto_proto::client::SESSION_CHECKPOINT_REWIND,
                Some(sid),
                body,
            )
            .await?;
        match reply.operation.as_str() {
            "forked_new_session" => {
                let Some(new_sid) = reply.new_sid.clone() else {
                    return Err(BackendError::decode(
                        "amaretto forked a rewind session but named none",
                    ));
                };
                if reply.source_sid != sid {
                    return Err(BackendError::decode(
                        "amaretto rewound a different session than addressed",
                    ));
                }
                // The switch is a notification, not an
                // invalidation: the source session stays live and
                // readable under its old key. This connection
                // nonetheless follows the fork. That now happens
                // unconditionally, even when this connection was
                // never attached to the source (a direct
                // `rewind_to_checkpoint`), so the fork is attached
                // and reported either way. An attach failure is
                // surfaced, not swallowed into a successful
                // outcome that names no session: the rewind did
                // fork, and the error says so.
                // The fork reply has landed, so any stage that
                // led here is spent before the attach below: a
                // failed attach must not leave a stage a retry
                // could commit into a second fork. (A direct
                // rewind has no stage; clearing is a no-op.)
                drop(transport.clear_staged_rewind(sid));
                if let Ok(mut set) = self.attached.lock() {
                    set.remove(sid);
                    set.insert(new_sid.clone());
                }
                let attach = self
                    .attach(&new_sid, 0)
                    .await
                    .map_err(|error| BackendError {
                        kind: error.kind,
                        status: error.status,
                        message: format!(
                            "rewind forked {new_sid} but attaching it failed: {}",
                            error.message
                        ),
                        too_large: error.too_large,
                        conflicts: Vec::new(),
                    })?;
                let new_session = Some(
                    catalog::session_record(
                        &attach.session,
                        attach.status.as_ref(),
                        Some(attach.state.turn),
                    )
                    .map_err(|error| BackendError {
                        kind: error.kind,
                        status: error.status,
                        message: format!(
                            "rewind forked {new_sid} but its record did not decode: {}",
                            error.message
                        ),
                        too_large: error.too_large,
                        conflicts: Vec::new(),
                    })?,
                );
                Ok(RewindOutcome {
                    new_session,
                    conflicts: reply.conflicts,
                    fork_seq: reply.fork_seq,
                    restored_checkpoint: reply.restored_checkpoint,
                    new_checkpoint: reply.new_checkpoint,
                })
            }
            "conflicts_no_fork" => {
                if reply.new_sid.is_some() {
                    return Err(BackendError::decode(
                        "amaretto reported rewind conflicts but also a new session",
                    ));
                }
                Ok(RewindOutcome {
                    new_session: None,
                    conflicts: reply.conflicts,
                    fork_seq: reply.fork_seq,
                    restored_checkpoint: reply.restored_checkpoint,
                    new_checkpoint: reply.new_checkpoint,
                })
            }
            other => Err(BackendError::decode(format!(
                "amaretto reported an unknown rewind operation {other:?}"
            ))),
        }
    }

    /// Records `agent` as the session's pending switch and returns
    /// the agent now in effect. Used by `switch_agent` and by the
    /// first message of a created session, whose creation-time
    /// agent is deferred to avoid booting a core inside create.
    /// Callers must hold `deferred_agents.switch_lock`: it
    /// serialises recorded switches so an older deferred choice
    /// can never be sent after a newer explicit one.
    pub(crate) async fn set_agent(&self, sid: &str, agent: &str) -> Result<String, BackendError> {
        if agent.trim().is_empty() {
            return Err(BackendError::new(
                ErrorKind::InvalidRequest,
                "the agent name must not be empty",
            ));
        }
        let reply: SessionAgentSetRes = self
            .session_typed(
                sid,
                amaretto_proto::client::SESSION_AGENT_SET,
                crate::connection::json_body(&SessionAgentSetReq {
                    name: agent.to_owned(),
                })?,
            )
            .await?;
        // The daemon's refusal for an unknown or subagent-only name
        // arrives as its own bad_request above. The switch is
        // recorded, so the reply names the agent in effect now and
        // the recorded target: the requested agent is either the
        // recorded one or already the active one. Anything else is
        // not the switch that was requested.
        if reply.pending_agent.as_deref() != Some(agent) && reply.agent != agent {
            return Err(BackendError::new(
                ErrorKind::Conflict,
                "amaretto recorded a different agent than the one requested",
            ));
        }
        Ok(reply.agent)
    }

    /// Kills one job in one session. An already-finished job is
    /// a typed success at the daemon, not an error.
    async fn kill_job(&self, sid: &str, job: &str) -> Result<(), BackendError> {
        let transport = self.live_transport().await?;
        let body = serde_json::to_value(SessionJobsKillReq { id: job.to_owned() })
            .map_err(|error| BackendError::decode(error.to_string()))?;
        drop(
            transport
                .request_typed::<SessionJobsKillRes>(
                    amaretto_proto::client::SESSION_JOBS_KILL,
                    Some(sid),
                    body,
                )
                .await?,
        );
        // The job is finished now (or already was): prune it so
        // the map only ever names running jobs.
        self.forget_job(job, sid);
        Ok(())
    }
}

/// Builds the slash-command line `session.command` carries. The core owns
/// what each command means; this checks only what the wire can express.
/// The daemon's `session.command` body is one `text` field starting with
/// `/`, so attachments have no place to go. Delivery travels in its own
/// field, and the core steers or queues the command.
fn command_line(
    name: &str,
    text: &str,
    files: &[PromptFileAttachment],
    agents: &[PromptAgentAttachment],
) -> Result<String, BackendError> {
    if name.is_empty() || name.starts_with('/') || name.chars().any(char::is_whitespace) {
        return Err(BackendError::new(
            ErrorKind::InvalidRequest,
            "the command name must be one word without a leading slash",
        ));
    }
    if !files.is_empty() || !agents.is_empty() {
        return Err(BackendError::unsupported(
            "attachments on amaretto server commands",
        ));
    }
    let arguments = text.trim();
    if arguments.is_empty() {
        Ok(format!("/{name}"))
    } else {
        Ok(format!("/{name} {arguments}"))
    }
}

impl AmarettoConnection {
    /// Sends one slash-command line to an owned session. A command is a
    /// user message too: a creation-time agent deferred to the first message
    /// applies ahead of it, and a refusal fails the command.
    async fn send_command_line(
        &self,
        sid: &str,
        line: String,
        delivery: Option<Delivery>,
    ) -> Result<(), BackendError> {
        self.apply_deferred_agent(sid).await?;
        // Steer goes to the core, which steers the command into the
        // running turn or queues it after the turn, like a prompt.
        let delivery = delivery.map(|delivery| match delivery {
            Delivery::Steer => amaretto_proto::client::QueueDelivery::Steer,
            Delivery::Queue => amaretto_proto::client::QueueDelivery::Queue,
        });
        let body = crate::connection::json_body(&SessionCommandReq {
            text: line,
            delivery,
        })?;
        // The reply is an empty success. The command's output arrives as
        // core events on the session, not in the reply.
        let _: EmptyBody = self
            .session_typed(sid, amaretto_proto::client::SESSION_COMMAND, body)
            .await?;
        Ok(())
    }
}

impl ManagementBackend for AmarettoConnection {
    fn switch_agent<'a>(&'a self, target: &'a OperationTarget, agent: &'a str) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            // An explicit switch supersedes a creation-time agent
            // still deferred for the first message. Holding the
            // switch lock across the round trip means a deferred
            // application racing this switch either already
            // recorded the older choice (and this switch records
            // over it) or waits, then finds the entry cleared
            // here and sends nothing stale.
            let _switch = self.deferred_agents.lock_switch().await?;
            let switched = self.set_agent(&sid, agent).await;
            if switched.is_ok() {
                self.deferred_agents.remove(&sid);
            }
            switched.map(|_| ())
        })
    }

    fn run_command<'a>(
        &'a self,
        target: &'a OperationTarget,
        name: &'a str,
        text: &'a str,
        files: &'a [PromptFileAttachment],
        agents: &'a [PromptAgentAttachment],
        delivery: Option<Delivery>,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            let line = command_line(name, text, files, agents)?;
            self.send_command_line(&sid, line, delivery).await
        })
    }

    fn undo_file_changes<'a>(&'a self, target: &'a OperationTarget, turns: u32) -> Pending<'a, ()> {
        Box::pin(async move {
            if turns == 0 {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "undo needs at least one turn",
                ));
            }
            let sid = self.own_target(target)?;
            // The daemon's `/undo N` reverts the file changes of the last N turns.
            self.send_command_line(&sid, format!("/undo {turns}"), None)
                .await
        })
    }

    fn redo_file_changes<'a>(&'a self, target: &'a OperationTarget) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            self.send_command_line(&sid, "/redo".to_owned(), None).await
        })
    }

    fn set_permission_mode<'a>(
        &'a self,
        target: &'a OperationTarget,
        mode: harness_api::PermissionMode,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            // `/permissions <mode>` sets the session's mode; the daemon's
            // status frame reports the mode in effect.
            self.send_command_line(&sid, format!("/permissions {}", mode.wire()), None)
                .await
        })
    }

    fn switch_model<'a>(
        &'a self,
        target: &'a OperationTarget,
        model: &'a ModelRef,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            // The wire form is provider/model#variant, the reference
            // the daemon validates against its own configuration.
            let reference = crate::catalog::wire_model_ref(model);
            if reference.trim().is_empty() {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "the model reference must not be empty",
                ));
            }
            let reply: SessionModelSetRes = self
                .session_typed(
                    &sid,
                    amaretto_proto::client::SESSION_MODEL_SET,
                    crate::connection::json_body(&SessionModelSetReq {
                        model: reference.clone(),
                    })?,
                )
                .await?;
            // The selection is recorded and applies with the next
            // user message, so the reply names either the recorded
            // reference or, when it equals the active one, the
            // active reference. Anything else is a different switch.
            if reply.pending_model.as_deref() != Some(reference.as_str())
                && reply.model != reference
            {
                return Err(BackendError::new(
                    ErrorKind::Conflict,
                    "amaretto recorded a different model than the one requested",
                ));
            }
            Ok(())
        })
    }

    fn export_session<'a>(
        &'a self,
        session: &'a SessionKey,
        _redaction: harness_api::ExportRedaction,
    ) -> Pending<'a, harness_api::SessionExport> {
        // The daemon has no export frame; the neutral conversation read from
        // history is exported client-side and labelled as such.
        Box::pin(harness_api::export_from_conversation(self, session))
    }

    fn update_session<'a>(
        &'a self,
        target: &'a OperationTarget,
        title: Option<&'a str>,
        archived: Option<bool>,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            if let Some(title) = title {
                let title = title.trim();
                if title.is_empty() || title.chars().count() > 200 {
                    return Err(BackendError::new(
                        ErrorKind::InvalidRequest,
                        "session title is empty or over 200 characters",
                    ));
                }
                let transport = self.live_transport().await?;
                let body = serde_json::to_value(SessionRenameReq {
                    title: title.to_owned(),
                })
                .map_err(|error| BackendError::decode(error.to_string()))?;
                drop(
                    transport
                        .request_typed::<amaretto_proto::client::SessionRenameRes>(
                            amaretto_proto::client::SESSION_RENAME,
                            Some(&sid),
                            body,
                        )
                        .await?,
                );
            }
            match archived {
                Some(true) => {
                    let detached = self.detach_if_attached(&sid).await?;
                    let archived = async {
                        let transport = self.live_transport().await?;
                        let body = serde_json::to_value(SessionArchiveReq {})
                            .map_err(|error| BackendError::decode(error.to_string()))?;
                        drop(
                            transport
                                .request_typed::<SessionArchiveRes>(
                                    amaretto_proto::client::SESSION_ARCHIVE,
                                    Some(&sid),
                                    body,
                                )
                                .await?,
                        );
                        Ok::<(), BackendError>(())
                    }
                    .await;
                    if let Err(error) = archived {
                        // The daemon refused (busy turn, another
                        // client attached): put our attachment
                        // back so live events do not silently stop.
                        self.reattach_if_detached(&sid, detached).await;
                        return Err(error);
                    }
                }
                Some(false) => {
                    let transport = self.live_transport().await?;
                    let body = serde_json::to_value(SessionUnarchiveReq {})
                        .map_err(|error| BackendError::decode(error.to_string()))?;
                    drop(
                        transport
                            .request_typed::<SessionUnarchiveRes>(
                                amaretto_proto::client::SESSION_UNARCHIVE,
                                Some(&sid),
                                body,
                            )
                            .await?,
                    );
                }
                None => {}
            }
            Ok(())
        })
    }

    fn delete_session<'a>(&'a self, target: &'a OperationTarget) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            let detached = self.detach_if_attached(&sid).await?;
            let deleted = async {
                let transport = self.live_transport().await?;
                let body = serde_json::to_value(SessionDeleteReq {})
                    .map_err(|error| BackendError::decode(error.to_string()))?;
                let reply: SessionDeleteRes = transport
                    .request_typed(amaretto_proto::client::SESSION_DELETE, Some(&sid), body)
                    .await?;
                if !reply.deleted || reply.sid != sid {
                    return Err(BackendError::decode(
                        "amaretto did not confirm deleting the addressed session",
                    ));
                }
                Ok::<(), BackendError>(())
            }
            .await;
            if let Err(error) = deleted {
                self.reattach_if_detached(&sid, detached).await;
                return Err(error);
            }
            if let Ok(mut map) = self.job_sessions.lock() {
                map.retain(|_, owners| {
                    owners.remove(sid.as_str());
                    !owners.is_empty()
                });
            }
            if let Ok(transport) = self.transport() {
                drop(transport.clear_staged_rewind(&sid));
            }
            self.deferred_agents.remove(&sid);
            self.forget_subagent(&sid);
            if let Ok(mut map) = self.compact_requests.lock() {
                map.retain(|_, request| request.sid != sid);
            }
            Ok(())
        })
    }

    fn fork_session<'a>(
        &'a self,
        session: &'a SessionKey,
        before: Option<&'a identity::MessageId>,
    ) -> Pending<'a, SessionRecord> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            // The daemon forks at a turn boundary: at_seq is the
            // last kept turn-ended seq, or null for the last one.
            // A before-message maps to the last boundary strictly
            // before it (0 when it is in the first turn), resolved
            // from a replay attach. A message outside the replay
            // is not found rather than forked at a guessed point.
            let at_seq = match before {
                None => None,
                Some(message) => {
                    let attach = self.attach(&sid, HISTORY_REPLAY_LIMIT).await?;
                    let target_seq = crate::operations::message_seq_in(session, &attach, message)?;
                    let boundary = attach
                        .events
                        .iter()
                        .filter(|event| {
                            event.kind == amaretto_proto::events::TURN_ENDED
                                && event.seq < target_seq
                        })
                        .map(|event| event.seq)
                        .max()
                        .unwrap_or(0);
                    Some(boundary)
                }
            };
            let transport = self.live_transport().await?;
            let body = serde_json::to_value(SessionForkReq {
                sid: sid.clone(),
                at_seq,
            })
            .map_err(|error| BackendError::decode(error.to_string()))?;
            // A non-boundary point is the daemon's explicit
            // bad_request and surfaces as InvalidRequest through the
            // transport mapping; it is never retried at a guessed seq.
            let reply: SessionForkRes = transport.request_typed(SESSION_FORK, None, body).await?;
            catalog::session_record(&reply.session, None, None)
        })
    }
}

/// Session kind the daemon gives a child (subagent) session.
const SUBAGENT_KIND: &str = "subagent";
/// Largest number of child sessions one job read lists, newest first.
const MAX_SUBAGENT_JOBS: u64 = 64;
/// Events replayed to read a child's last ended turn. That turn's
/// turn-ended event is the newest event of the turn, so it sits in the
/// tail of the replay unless the child has started a newer turn, and a
/// newer turn is reported as running instead.
const SUBAGENT_OUTCOME_REPLAY: u64 = 256;

/// Whether a child session is still doing work: its core is starting,
/// or its turn is running, waiting for an answer, or waiting on a
/// registered wait.
fn subagent_running(state: SessionState) -> bool {
    match state.core {
        CorePresence::Starting => true,
        CorePresence::Ready => state.turn != TurnState::Idle,
        CorePresence::NoCore | CorePresence::Exited => false,
    }
}

/// The reason the newest turn-ended event of a child's log gave.
fn last_turn_reason(events: &[Event]) -> Option<String> {
    events
        .iter()
        .rev()
        .find(|event| event.kind == amaretto_proto::events::TURN_ENDED)
        .and_then(|event| serde_json::from_value::<TurnEndedPayload>(event.payload.clone()).ok())
        .map(|payload| payload.reason)
}

/// Job lifecycle word for a child that is not running, from the reason
/// its last ended turn gave. A reason this build does not name stays
/// `unknown`; an outcome is never guessed.
fn subagent_outcome_status(reason: Option<&str>) -> &'static str {
    match reason {
        Some("end_turn") => "completed",
        Some("interrupted") => "cancelled",
        Some("error") => "error",
        _ => "unknown",
    }
}

/// One child session as a subagent job. The child's session id is the
/// job id and its qualified child target, and its label is the title.
fn subagent_job(meta: &SessionMeta, status: &str, parent: &SessionId) -> JobInfo {
    JobInfo {
        id: meta.id.clone(),
        session_id: Some(parent.clone()),
        kind: SUBAGENT_KIND.to_owned(),
        status: status.to_owned(),
        title: meta.label.clone().or_else(|| meta.title.clone()),
        command: None,
        description: None,
        shell_id: None,
        child_session_id: Some(meta.id.clone()),
    }
}

impl AmarettoConnection {
    /// Forgets one child everywhere it was remembered: the
    /// known-subagent set that id-only job cancels consult, its
    /// cached outcome, and its parent link.
    fn forget_subagent(&self, child: &str) {
        // Poison propagates: silently keeping a forgotten
        // child (or dropping the forget) is success-shaped
        // data from a broken lock.
        self.subagents
            .lock()
            .expect("subagents lock poisoned")
            .remove(child);
        self.subagent_outcomes
            .lock()
            .expect("subagent-outcomes lock poisoned")
            .remove(child);
        self.subagent_parents
            .lock()
            .expect("subagent-parents lock poisoned")
            .remove(child);
    }

    /// The subagent jobs of one parent session. The daemon's job list
    /// holds only shells and calls, so children come from the session
    /// list, which the daemon answers for a parent filter.
    async fn subagent_jobs(&self, parent: &SessionId) -> Result<Vec<JobInfo>, BackendError> {
        let transport = self.live_transport().await?;
        let body = json_body(&SessionListReq {
            cwd: None,
            limit: MAX_SUBAGENT_JOBS,
            parent: Some(parent.as_str().to_owned()),
            include_children: true,
            include_archived: false,
        })?;
        let reply: SessionListRes = transport
            .request_typed(amaretto_proto::client::SESSION_LIST, None, body)
            .await?;
        // A reply at the cap may be a truncated window: children
        // past it are unknown, not stale, so the prune below
        // must not forget them.
        let hit_cap = reply.sessions.len() as u64 >= MAX_SUBAGENT_JOBS;
        let mut jobs = Vec::new();
        let mut seen: Vec<String> = Vec::new();
        for meta in reply
            .sessions
            .iter()
            .filter(|meta| meta.kind == SUBAGENT_KIND)
        {
            let status = match self.subagent_status(&meta.id).await {
                Ok(status) => status,
                // Deleted between the list and the read: no longer a job,
                // and no longer remembered either.
                Err(error) if error.kind == ErrorKind::NotFound => {
                    self.forget_subagent(&meta.id);
                    continue;
                }
                Err(error) => return Err(error),
            };
            seen.push(meta.id.clone());
            if let Ok(mut set) = self.subagents.lock() {
                set.insert(meta.id.clone());
            }
            if let Ok(mut map) = self.subagent_parents.lock() {
                map.insert(meta.id.clone(), parent.as_str().to_owned());
            }
            jobs.push(subagent_job(meta, status, parent));
        }
        // Children of this parent that stopped appearing are
        // pruned everywhere, so the maps hold only live links.
        // Skipped when the reply hit the list cap (above).
        let stale: Vec<String> = if hit_cap {
            Vec::new()
        } else {
            // Poison is an error, not an empty stale list:
            // returning Ok(jobs) off a poisoned lock would
            // present an unpruned job memory as current.
            let parents = self.subagent_parents.lock().map_err(|_| {
                BackendError::new(ErrorKind::Transport, "amaretto connection lock poisoned")
            })?;
            parents
                .iter()
                .filter(|(child, owner)| owner.as_str() == parent.as_str() && !seen.contains(child))
                .map(|(child, _)| child.clone())
                .collect()
        };
        for child in stale {
            self.forget_subagent(&child);
        }
        Ok(jobs)
    }

    /// The lifecycle word of one child. A subscribed child's cached
    /// state is current, because the daemon pushes its state changes;
    /// an unsubscribed child is attached once, which subscribes it. The
    /// reason of an idle child's last turn is read from its own replayed
    /// log and reused while the child's seq is unchanged.
    async fn subagent_status(&self, child: &str) -> Result<&'static str, BackendError> {
        let transport = self.live_transport().await?;
        let subscribed = self.attached.lock().is_ok_and(|set| set.contains(child));
        if subscribed {
            if let Some(state) = transport
                .session_cache(child)?
                .and_then(|cache| cache.state)
            {
                if subagent_running(state) {
                    return Ok("running");
                }
                let cached = self
                    .subagent_outcomes
                    .lock()
                    .ok()
                    .and_then(|map| map.get(child).cloned());
                if let (Some(seq), Some((cached_seq, reason))) =
                    (transport.last_seen_seq(child)?, cached)
                {
                    if cached_seq == seq {
                        return Ok(subagent_outcome_status(reason.as_deref()));
                    }
                }
            }
        }
        let attach = self.attach(child, SUBAGENT_OUTCOME_REPLAY).await?;
        if subagent_running(attach.state) {
            return Ok("running");
        }
        let reason = last_turn_reason(&attach.events);
        let seq = transport
            .last_seen_seq(child)?
            .or_else(|| attach.events.iter().map(|event| event.seq).max());
        if let Some(seq) = seq {
            if let Ok(mut map) = self.subagent_outcomes.lock() {
                map.insert(child.to_owned(), (seq, reason.clone()));
            }
        }
        Ok(subagent_outcome_status(reason.as_deref()))
    }

    /// Interrupts one child session, which ends its running turn. The
    /// daemon answers with a turn-ended `interrupted` for that child.
    async fn interrupt_subagent(&self, child: &str) -> Result<(), BackendError> {
        let transport = self.live_transport().await?;
        drop(
            transport
                .request_typed::<serde_json::Value>(
                    amaretto_proto::client::SESSION_INTERRUPT,
                    Some(child),
                    json!({}),
                )
                .await?,
        );
        Ok(())
    }
}

impl JobBackend for AmarettoConnection {
    fn list<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, Vec<JobInfo>> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            let jobs = self.fetch_jobs(&sid, false).await?;
            let mut listed: Vec<JobInfo> = jobs
                .iter()
                .map(|job| job_info(job, session.session()))
                .collect();
            listed.extend(self.subagent_jobs(session.session()).await?);
            Ok(listed)
        })
    }

    fn cancel<'a>(&'a self, job: &'a str) -> Pending<'a, ()> {
        Box::pin(async move {
            if job.trim().is_empty() {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "job id is empty",
                ));
            }
            // A session-qualified id names its session, so the
            // kill is addressed there directly, however many other
            // sessions hold a job with the same bare id.
            if let Some((owner, bare)) = split_qualified_job(job) {
                if self.subagents.lock().is_ok_and(|set| set.contains(bare)) {
                    return self.interrupt_subagent(bare).await;
                }
                return self.kill_job(owner, bare).await;
            }
            // A subagent job is its child session: interrupting that
            // session ends the child's turn. Shell and call ids never
            // match a session id listed here.
            if self.subagents.lock().is_ok_and(|set| set.contains(job)) {
                return self.interrupt_subagent(job).await;
            }
            let known: Vec<String> = self
                .job_sessions
                .lock()
                .ok()
                .and_then(|map| map.get(job).map(|set| set.iter().cloned().collect()))
                .unwrap_or_default();
            match known.len() {
                1 => return self.kill_job(&known[0], job).await,
                // Job ids repeat across sessions (`p1` in each).
                // The contract names no session, so with two or
                // more holders there is no qualified target to
                // kill: refuse instead of guessing one.
                _ if known.len() > 1 => {
                    return Err(BackendError::new(
                        ErrorKind::Conflict,
                        format!("job {job:?} exists in more than one session on this connection"),
                    ));
                }
                _ => {}
            }
            let attached: Vec<String> = self
                .attached
                .lock()
                .map(|set| set.iter().cloned().collect())
                .unwrap_or_default();
            let mut hits: Vec<String> = Vec::new();
            for sid in attached {
                match self.fetch_jobs(&sid, false).await {
                    Ok(jobs) => {
                        if jobs.iter().any(|candidate| candidate.id == job) {
                            hits.push(sid);
                        }
                    }
                    // A deleted session has no jobs to probe, but
                    // a transport (or any other) failure to read a
                    // session is not evidence the job is absent:
                    // surface it instead of reporting NotFound.
                    Err(error) if error.kind == ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
            match hits.len() {
                0 => Err(BackendError::new(
                    ErrorKind::NotFound,
                    format!("unknown job {job:?} on this connection"),
                )),
                1 => self.kill_job(&hits[0], job).await,
                _ => Err(BackendError::new(
                    ErrorKind::Conflict,
                    format!("job {job:?} exists in more than one session on this connection"),
                )),
            }
        })
    }

    fn cancel_at<'a>(&'a self, target: &'a OperationTarget, job: &'a str) -> Pending<'a, ()> {
        Box::pin(async move {
            if job.trim().is_empty() {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "job id is empty",
                ));
            }
            let owner = self.own_target(target)?;
            if let Some((qualified_owner, bare)) = split_qualified_job(job) {
                if qualified_owner != owner {
                    return Err(BackendError::new(
                        ErrorKind::Conflict,
                        format!("job {job:?} belongs to a different session than the target"),
                    ));
                }
                if self.subagents.lock().is_ok_and(|set| set.contains(bare)) {
                    return self.interrupt_subagent(bare).await;
                }
                return self.kill_job(&owner, bare).await;
            }
            if self.subagents.lock().is_ok_and(|set| set.contains(job)) {
                return self.interrupt_subagent(job).await;
            }
            // Bare ids repeat across sessions, so the target names
            // the one session to address instead of guessing among
            // every holder on the connection.
            let jobs = self.fetch_jobs(&owner, false).await?;
            if jobs.iter().any(|candidate| candidate.id == job) {
                return self.kill_job(&owner, job).await;
            }
            Err(BackendError::new(
                ErrorKind::NotFound,
                format!("unknown job {job:?} in the target session"),
            ))
        })
    }

    fn background_tools<'a>(&'a self, target: &'a OperationTarget) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            let running = self.fetch_jobs(&sid, true).await?;
            let calls: Vec<String> = running
                .iter()
                .filter(|job| job.kind == JobKind::Call && job.state == JobState::Running)
                .map(|job| job.id.clone())
                .filter(|id| !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_digit()))
                .collect();
            for id in calls {
                let transport = self.live_transport().await?;
                let body = serde_json::to_value(SessionJobsDetachReq {
                    id: id.clone(),
                    name: None,
                })
                .map_err(|error| BackendError::decode(error.to_string()))?;
                let reply: SessionJobsDetachRes = transport
                    .request_typed(
                        amaretto_proto::client::SESSION_JOBS_DETACH,
                        Some(&sid),
                        body,
                    )
                    .await?;
                self.forget_job(&id, &sid);
                self.remember_jobs(&sid, std::slice::from_ref(&reply.job));
            }
            Ok(())
        })
    }

    fn run_shell<'a>(&'a self, target: &'a OperationTarget, command: &'a str) -> Pending<'a, ()> {
        Box::pin(async move {
            if command.trim().is_empty() {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "shell command is empty",
                ));
            }
            let sid = self.own_target(target)?;
            let transport = self.live_transport().await?;
            let body = serde_json::to_value(SessionShellRunReq {
                command: command.to_owned(),
                cwd: None,
                name: None,
                timeout_ms: 0,
            })
            .map_err(|error| BackendError::decode(error.to_string()))?;
            let reply: SessionShellRunRes = transport
                .request_typed(amaretto_proto::client::SESSION_SHELL_RUN, Some(&sid), body)
                .await?;
            self.remember_jobs(&sid, std::slice::from_ref(&reply.job));
            Ok(())
        })
    }

    fn shell_output<'a>(
        &'a self,
        session: &'a SessionKey,
        _directory: Option<&'a str>,
        shell: &'a str,
        cursor: Option<u64>,
        limit: Option<u64>,
    ) -> Pending<'a, ShellOutput> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            // Callers may hand back the listed (session-qualified)
            // id or the bare shell_id; the daemon frame takes bare.
            let shell = split_qualified_job(shell).map_or(shell, |(_, bare)| bare);
            let transport = self.live_transport().await?;
            let body = serde_json::to_value(SessionJobsOutputReq {
                id: shell.to_owned(),
                offset: cursor,
                limit,
                tail_bytes: 0,
            })
            .map_err(|error| BackendError::decode(error.to_string()))?;
            let reply: SessionJobsOutputRes = transport
                .request_typed(
                    amaretto_proto::client::SESSION_JOBS_OUTPUT,
                    Some(&sid),
                    body,
                )
                .await?;
            if reply.id != shell {
                return Err(BackendError::decode(
                    "amaretto returned output for a different job",
                ));
            }
            // The slice must start where asked: the requested
            // cursor, or dropped_before when the ring already
            // dropped past it. Serving a slice from another
            // offset as the requested window silently corrupts
            // the caller's stream.
            let expected_start = cursor.unwrap_or(0).max(reply.dropped_before);
            if reply.offset != expected_start {
                return Err(BackendError::decode(
                    "amaretto returned job output from a different offset than requested",
                ));
            }
            if reply.finished {
                self.forget_job(shell, &sid);
            }
            // The daemon reply carries no total, so a limited
            // read that stopped mid-output cannot know the
            // retained size: `size` is next_offset only when
            // this read reached the end of what is retained
            // (the job finished, no limit was asked, or fewer
            // bytes came back than the limit), and 0 while the
            // total is still past the page.
            // Compare bytes of the wire window, not the lossily
            // decoded string length: invalid UTF-8 decodes to
            // replacement characters of a different byte length.
            let window_bytes = reply.next_offset.saturating_sub(reply.offset);
            let reached_end = reply.finished || limit.is_none_or(|limit| window_bytes < limit);
            Ok(ShellOutput {
                text: reply.data,
                cursor: reply.next_offset,
                size: if reached_end { reply.next_offset } else { 0 },
                truncated: reply.dropped_before > 0,
            })
        })
    }

    fn remove_shell<'a>(
        &'a self,
        session: &'a SessionKey,
        _directory: Option<&'a str>,
        shell: &'a str,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            let shell = split_qualified_job(shell).map_or(shell, |(_, bare)| bare);
            let transport = self.live_transport().await?;
            let body = serde_json::to_value(SessionJobsKillReq {
                id: shell.to_owned(),
            })
            .map_err(|error| BackendError::decode(error.to_string()))?;
            drop(
                transport
                    .request_typed::<SessionShellKillRes>(
                        amaretto_proto::client::SESSION_SHELL_KILL,
                        Some(&sid),
                        body,
                    )
                    .await?,
            );
            self.forget_job(shell, &sid);
            Ok(())
        })
    }
}

impl AmarettoConnection {
    /// Stages a rewind and records it, with its mode, in the
    /// shared session cache. The cache is inherited across
    /// reconnect generations, so the stage (boundary, checkpoint
    /// and files mode) survives a reconnect; session reads report
    /// it from there.
    async fn stage_inner(
        &self,
        target: &OperationTarget,
        boundary: &MessageId,
        options: RewindOptions,
    ) -> Result<RevertState, BackendError> {
        let sid = self.own_target(target)?;
        let session = target.session().clone();
        let attach = self.attach(&sid, HISTORY_REPLAY_LIMIT).await?;
        let boundary_seq = message_seq_in(&session, &attach, boundary)?;
        let mut turn_id: Option<String> = None;
        let mut fork_seq: i64 = 0;
        for event in &attach.events {
            if event.seq > boundary_seq {
                break;
            }
            if event.kind == amaretto_proto::events::TURN_ENDED && event.seq < boundary_seq {
                fork_seq = event.seq;
            }
            if event.kind == amaretto_proto::events::TURN_STARTED {
                if let Some(id) = event
                    .payload
                    .get("turn_id")
                    .and_then(serde_json::Value::as_str)
                {
                    turn_id = Some(id.to_owned());
                }
            }
        }
        let checkpoints = self.fetch_checkpoints(&sid).await?;
        // Only a checkpoint taken in the boundary turn may back
        // this stage. A later turn's checkpoint is not a fallback:
        // silently restoring it would rewind past the boundary the
        // reader picked, to files that turn produced.
        let chosen = turn_id.as_deref().and_then(|turn| {
            checkpoints
                .iter()
                .filter(|cp| cp.turn_id.as_deref() == Some(turn))
                .min_by_key(|cp| cp.seq.unwrap_or(i64::MAX))
        });
        let checkpoint_id = match chosen {
            Some(chosen) => chosen.checkpoint_id.clone(),
            None if options.files == RewindFiles::ConversationOnly => String::new(),
            None => {
                return Err(BackendError::new(
                    ErrorKind::NotFound,
                    "amaretto has no checkpoint for the rewind boundary",
                ));
            }
        };
        let snapshot = if checkpoint_id.is_empty() {
            None
        } else {
            Some(checkpoint_id.clone())
        };
        let transport = self.live_transport().await?;
        transport.set_staged_rewind(
            &sid,
            StagedRewind {
                boundary: boundary.clone(),
                checkpoint_id,
                fork_seq,
                files_mode: options.files,
            },
        )?;
        Ok(RevertState {
            message_id: boundary.clone(),
            snapshot,
            files: Vec::new(),
            files_mode: options.files,
        })
    }

    /// Commits the staged rewind. `override` comes from
    /// `commit_with_options`; a plain `commit` passes `None` and
    /// the staged mode (recorded at stage time) applies.
    async fn commit_inner(
        &self,
        target: &OperationTarget,
        options_override: Option<RewindOptions>,
    ) -> Result<Option<identity::SessionId>, BackendError> {
        let sid = self.own_target(target)?;
        let transport = self.live_transport().await?;
        let staged = transport.staged_rewind(&sid)?.ok_or_else(|| {
            BackendError::new(ErrorKind::Conflict, "no staged rewind for this session")
        })?;
        // The files mode is chosen at stage time, when the reader
        // saw the boundary. A commit override may force, but a
        // files-mode flip is refused: restaging is how the mode
        // changes, so a caller habitually passing restoring(true)
        // cannot restore files over a conversation-only stage the
        // user picked, or drop files from a restoring stage.
        if let Some(options) = options_override {
            if options.files != staged.files_mode {
                return Err(BackendError::new(
                    ErrorKind::Conflict,
                    "the staged rewind's files mode differs from the commit options: restage the rewind to change whether files are restored",
                ));
            }
        }
        let files_mode = staged.files_mode;
        let force = options_override.is_some_and(|options| options.force);
        if files_mode == RewindFiles::ConversationOnly {
            let new_sid = match self.fork_conversation_only(&sid, staged.fork_seq).await {
                Ok(new_sid) => new_sid,
                Err(error) if error.kind.admission_unknown() => {
                    // The fork may have happened despite the lost
                    // ack. Consume the stage so no retry forks a
                    // second session (rule 6); the caller gets the
                    // admission-unknown error, not a silent retry.
                    drop(transport.clear_staged_rewind(&sid));
                    return Err(error);
                }
                Err(error) => return Err(error),
            };
            drop(transport.clear_staged_rewind(&sid));
            let new_session = identity::SessionId::try_new(new_sid)
                .map_err(|_| BackendError::decode("amaretto forked an invalid session id"))?;
            return Ok(Some(new_session));
        }
        if staged.checkpoint_id.trim().is_empty() {
            // Unreachable through the public API today: staging
            // only records an empty checkpoint for a
            // conversation-only stage (restoring stages refuse a
            // boundary with no checkpoint), the flip guard above
            // forbids committing such a stage as restoring, and a
            // conversation-only commit returned earlier. The guard
            // stays as an invariant check on staged state: if a
            // future staging path ever records a restoring stage
            // without a checkpoint, refuse before the wire instead
            // of sending an empty id. The stage is kept so the
            // caller can still commit it conversation-only or
            // clear and restage it.
            return Err(BackendError::new(
                ErrorKind::Conflict,
                "the staged rewind has no checkpoint to restore: it was staged conversation-only with none available; commit it conversation-only or restage it",
            ));
        }
        let outcome = match self.rewind_inner(&sid, &staged.checkpoint_id, force).await {
            Ok(outcome) => outcome,
            Err(error) if error.kind.admission_unknown() => {
                // The daemon may have forked and restored despite
                // the lost ack. Consume the stage so a retry here
                // cannot fork a second session (rule 6); the
                // admission-unknown outcome is reported as-is.
                // An explicit refusal (conflicts below) keeps the
                // stage for a force retry instead.
                drop(transport.clear_staged_rewind(&sid));
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        if outcome.new_session.is_none() && !outcome.conflicts.is_empty() {
            // Nothing was forked or restored and the stage is
            // kept: the caller can retry this commit with force.
            // The typed payload carries the paths exactly; only
            // the error's display message is bounded (inside
            // rewind_conflict), so a force retry never acts on
            // truncated names.
            return Err(BackendError::rewind_conflict(outcome.conflicts.clone()));
        }
        if let Some(forked_record) = outcome.new_session.as_ref() {
            if !outcome.conflicts.is_empty() {
                // The daemon forks only after its dry run passes, so
                // a forked-plus-conflicts outcome means the fork
                // already happened. Reporting it as a blocked rewind
                // would keep the stage and invite a force retry that
                // forks a second session. The stage is consumed; the
                // error names the forked session and carries the
                // conflicting paths typed.
                let forked = forked_record.id.as_str().to_owned();
                drop(transport.clear_staged_rewind(&sid));
                let mut error = BackendError::rewind_conflict(outcome.conflicts.clone());
                // Keep the fork id, but do not unbound the message:
                // rewind_conflict already truncated each display name
                // (untrusted wire paths), while error.conflicts keeps
                // the exact paths. Prefixing its bounded message
                // preserves both.
                error.message = format!("rewind forked session {forked}, but {}", error.message);
                return Err(error);
            }
        }
        drop(transport.clear_staged_rewind(&sid));
        Ok(outcome.new_session.map(|record| record.id))
    }

    /// Forks the conversation at a turn boundary without touching
    /// files: the daemon's plain fork, which is exactly the
    /// conversation-only rewind (the checkpoint frame always
    /// restores). Follows the fork like a checkpoint rewind does.
    async fn fork_conversation_only(
        &self,
        sid: &str,
        fork_seq: i64,
    ) -> Result<String, BackendError> {
        let transport = self.live_transport().await?;
        let body = serde_json::to_value(SessionForkReq {
            sid: sid.to_owned(),
            at_seq: Some(fork_seq),
        })
        .map_err(|error| BackendError::decode(error.to_string()))?;
        let reply: SessionForkRes = transport.request_typed(SESSION_FORK, None, body).await?;
        let new_sid = reply.session.id.clone();
        if new_sid == sid {
            return Err(BackendError::decode(
                "amaretto forked a conversation-only rewind into its source session",
            ));
        }
        // The fork exists now, so the stage is spent: consume it
        // before attaching the fork. Keeping it across a failed
        // attach would invite a retry that forks a second session.
        drop(transport.clear_staged_rewind(sid));
        if let Ok(mut set) = self.attached.lock() {
            set.remove(sid);
            set.insert(new_sid.clone());
        }
        self.attach(&new_sid, 0)
            .await
            .map_err(|error| BackendError {
                kind: error.kind,
                status: error.status,
                message: format!(
                    "rewind forked {new_sid} but attaching it failed: {}",
                    error.message
                ),
                too_large: error.too_large,
                conflicts: Vec::new(),
            })?;
        Ok(new_sid)
    }
}

impl RewindBackend for AmarettoConnection {
    fn stage<'a>(
        &'a self,
        target: &'a OperationTarget,
        boundary: &'a MessageId,
    ) -> Pending<'a, RevertState> {
        Box::pin(async move {
            self.stage_inner(target, boundary, RewindOptions::default())
                .await
        })
    }

    fn stage_with_options<'a>(
        &'a self,
        target: &'a OperationTarget,
        boundary: &'a MessageId,
        options: RewindOptions,
    ) -> Pending<'a, RevertState> {
        Box::pin(async move { self.stage_inner(target, boundary, options).await })
    }

    fn commit<'a>(
        &'a self,
        target: &'a OperationTarget,
    ) -> Pending<'a, Option<identity::SessionId>> {
        Box::pin(async move { self.commit_inner(target, None).await })
    }

    fn commit_with_options<'a>(
        &'a self,
        target: &'a OperationTarget,
        options: RewindOptions,
    ) -> Pending<'a, Option<identity::SessionId>> {
        Box::pin(async move { self.commit_inner(target, Some(options)).await })
    }

    fn clear<'a>(&'a self, target: &'a OperationTarget) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            let transport = self.live_transport().await?;
            if transport.staged_rewind(&sid)?.is_some() {
                transport.clear_staged_rewind(&sid)?;
                Ok(())
            } else {
                Err(BackendError::new(
                    ErrorKind::Conflict,
                    "no staged rewind for this session",
                ))
            }
        })
    }
}
#[cfg(test)]
mod unit {
    use super::*;
    use amaretto_proto::client::SessionDiffHunk;

    #[test]
    fn job_status_words_match_recorded_exits() {
        assert_eq!(job_status(JobState::Running, None), "running");
        let killed = JobExit {
            exit_code: None,
            signal: None,
            timed_out: false,
            killed: true,
            dropped_bytes: 0,
            tail: String::new(),
        };
        assert_eq!(job_status(JobState::Finished, Some(&killed)), "cancelled");
        assert_eq!(job_status(JobState::Finished, None), "error");
    }

    #[test]
    fn a_hunk_header_renders_from_the_frame() {
        let file = SessionDiffFile {
            path: "a.rs".to_owned(),
            status: amaretto_proto::core::DiffStatus::Modified,
            old_path: None,
            binary: false,
            additions: 1,
            deletions: 1,
            hunks: vec![SessionDiffHunk {
                old_start: 1,
                old_lines: 2,
                new_start: 1,
                new_lines: 2,
                lines: vec![
                    amaretto_proto::client::SessionDiffLine {
                        kind: SessionDiffLineKind::Deleted,
                        text: "old".to_owned(),
                        old_lineno: Some(1),
                        new_lineno: None,
                    },
                    amaretto_proto::client::SessionDiffLine {
                        kind: SessionDiffLineKind::Added,
                        text: "new".to_owned(),
                        old_lineno: None,
                        new_lineno: Some(1),
                    },
                ],
            }],
        };
        assert_eq!(render_patch(&file), "@@ -1,2 +1,2 @@\n-old\n+new\n");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn transfer_features_split_the_client_export_from_server_routes() {
        use fake_amaretto::session_meta;
        use fake_amaretto::FakeDaemon;
        use fake_amaretto::Scenario;
        use fake_amaretto::SessionScenario;
        use harness_api::Connection as _;
        use identity::ConnectionEpoch;
        use identity::ServerId;

        let daemon = FakeDaemon::start(
            Scenario::default().with_session(SessionScenario::new(session_meta("ses_support"))),
        )
        .await
        .expect("bind fake");
        let (name, stream) = crate::connector::handshake_async(daemon.socket_path())
            .await
            .expect("hello");
        let connection = AmarettoConnection::new(
            ServerId::new(),
            ConnectionEpoch::new(1),
            name,
            stream,
            Some(daemon.socket_path().to_path_buf()),
            std::sync::Arc::new(crate::connection::DeferredAgents::new()),
        );
        // No export, import, log or stats frame exists in the daemon
        // catalogue. Export is still offered as a labelled client-side
        // document built from neutral history; the rest are unsupported.
        assert!(connection.supports(harness_api::Feature::SessionExport));
        assert!(!connection.supports(harness_api::Feature::SessionImport));
        assert!(!connection.supports(harness_api::Feature::SessionLog));
        assert!(!connection.supports(harness_api::Feature::SessionStats));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn inherent_checkpoint_listing_and_direct_rewind() {
        use fake_amaretto::checkpoint_info;
        use fake_amaretto::session_meta;
        use fake_amaretto::turn_ended_event;
        use fake_amaretto::FakeDaemon;
        use fake_amaretto::Scenario;
        use fake_amaretto::SessionScenario;
        use identity::BindingRevision;
        use identity::ConnectionEpoch;
        use identity::OperationTarget;
        use identity::ServerId;

        let scenario = SessionScenario::new(session_meta("ses_direct"))
            .event(turn_ended_event(1, "t-1", "end_turn"))
            .checkpoint(checkpoint_info("cp-1", Some("t-1"), Some(1)))
            .rewind_conflicts(vec!["a.txt".to_owned()]);
        let daemon = FakeDaemon::start(Scenario::default().with_session(scenario))
            .await
            .expect("bind fake");
        let server = ServerId::new();
        let (name, stream) = crate::connector::handshake_async(daemon.socket_path())
            .await
            .expect("hello");
        let connection = AmarettoConnection::new(
            server,
            ConnectionEpoch::new(3),
            name,
            stream,
            Some(daemon.socket_path().to_path_buf()),
            std::sync::Arc::new(crate::connection::DeferredAgents::new()),
        );
        let session = SessionKey::new(
            server,
            identity::SessionId::try_new("ses_direct").expect("sid"),
        );
        let target = OperationTarget::new(
            session.clone(),
            BindingRevision::new(1),
            ConnectionEpoch::new(3),
        );

        let listed = connection.list_checkpoints(&session).await.expect("list");
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, "cp-1");
        assert_eq!(listed[0].turn_id.as_deref(), Some("t-1"));
        assert_eq!(listed[0].seq, Some(1));
        assert!(listed[0].created_ms > 0.0);

        // Conflicts come back as an outcome, not an error: nothing
        // was forked or restored.
        let outcome = connection
            .rewind_to_checkpoint(&target, "cp-1")
            .await
            .expect("conflicting rewind is an outcome");
        assert!(outcome.new_session.is_none());
        assert_eq!(outcome.conflicts, vec!["a.txt".to_owned()]);
        assert_eq!(outcome.restored_checkpoint, "cp-1");

        let missing = SessionKey::new(
            server,
            identity::SessionId::try_new("ses_missing").expect("sid"),
        );
        let error = connection
            .list_checkpoints(&missing)
            .await
            .expect_err("list missing session");
        assert_eq!(error.kind, ErrorKind::NotFound);

        let error = connection
            .rewind_to_checkpoint(&target, "cp-nope")
            .await
            .expect_err("rewind unknown checkpoint");
        assert_eq!(error.kind, ErrorKind::NotFound);

        let error = connection
            .rewind_to_checkpoint(&target, "  ")
            .await
            .expect_err("empty checkpoint id");
        assert_eq!(error.kind, ErrorKind::InvalidRequest);
        daemon.shutdown().await;
    }
}

#[cfg(all(test, unix))]
mod direct_rewind_tests {
    use super::*;
    use fake_amaretto::checkpoint_info;
    use fake_amaretto::session_meta;
    use fake_amaretto::turn_ended_event;
    use fake_amaretto::FakeDaemon;
    use fake_amaretto::Scenario;
    use fake_amaretto::SessionScenario;
    use harness_api::SessionBackend;
    use identity::BindingRevision;
    use identity::ConnectionEpoch;
    use identity::OperationTarget;
    use identity::ServerId;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn direct_rewind_without_prior_attach_attaches_the_fork() {
        let scenario = SessionScenario::new(session_meta("ses_direct"))
            .event(turn_ended_event(1, "t-1", "end_turn"))
            .checkpoint(checkpoint_info("cp-1", Some("t-1"), Some(1)));
        let daemon = FakeDaemon::start(Scenario::default().with_session(scenario))
            .await
            .expect("bind fake");
        let server = ServerId::new();
        let (name, stream) = crate::connector::handshake_async(daemon.socket_path())
            .await
            .expect("hello");
        let connection = AmarettoConnection::new(
            server,
            ConnectionEpoch::new(3),
            name,
            stream,
            Some(daemon.socket_path().to_path_buf()),
            std::sync::Arc::new(crate::connection::DeferredAgents::new()),
        );
        let source = SessionKey::new(
            server,
            identity::SessionId::try_new("ses_direct").expect("sid"),
        );
        let target = OperationTarget::new(
            source.clone(),
            BindingRevision::new(1),
            ConnectionEpoch::new(3),
        );

        // Never attached to the source: no session(), history or
        // stage ran before this. The fork must still be attached
        // and named in the outcome.
        let outcome = connection
            .rewind_to_checkpoint(&target, "cp-1")
            .await
            .expect("direct rewind");
        let forked = outcome.new_session.expect("fork attached and named");
        assert_ne!(forked.id.as_str(), "ses_direct");
        assert!(outcome.conflicts.is_empty());

        let fork_key = SessionKey::new(server, forked.id.clone());
        let record = connection.session(&fork_key).await.expect("fork readable");
        assert_eq!(record.id, forked.id);

        // The switch is a notification, not an invalidation: the
        // source session is still live under its old key.
        let record = connection
            .session(&source)
            .await
            .expect("source still live");
        assert_eq!(record.id.as_str(), "ses_direct");
        daemon.shutdown().await;
    }
}
