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
//!   jobs are addressed per session; the adapter remembers which
//!   session each listed job belonged to, and probes attached
//!   sessions when it does not know.
//! * Rewind is atomic on the daemon (fork plus restore in one
//!   frame, reported as `ForkCheckpoint`), so the staged
//!   stage/commit/clear split is held in adapter memory: stage
//!   resolves and remembers a checkpoint, commit sends it. A
//!   successful commit forks a new session; the adapter moves
//!   its attachment to the new session and the daemon's
//!   `session.switch` notification surfaces as `SessionCreated`.
//!   Neither is hidden behind the source session.
//! * `remove_shell` maps to `session.shell.kill`. Amaretto has
//!   no forget-a-shell frame, so a killed shell stays listed as
//!   a finished job; there is no second list to erase it from.

use amaretto_proto::client::JobExit;
use amaretto_proto::client::JobInfo as ProtoJobInfo;
use amaretto_proto::client::JobKind;
use amaretto_proto::client::JobState;
use amaretto_proto::client::SessionArchiveReq;
use amaretto_proto::client::SessionArchiveRes;
use amaretto_proto::client::SessionAttachRes;
use amaretto_proto::client::SessionCheckpointInfo as ProtoCheckpointInfo;
use amaretto_proto::client::SessionCheckpointRewindReq;
use amaretto_proto::client::SessionCheckpointRewindRes;
use amaretto_proto::client::SessionCheckpointsListReq;
use amaretto_proto::client::SessionCheckpointsListRes;
use amaretto_proto::client::SessionDeleteReq;
use amaretto_proto::client::SessionDeleteRes;
use amaretto_proto::client::SessionDiffFile;
use amaretto_proto::client::SessionDiffLineKind;
use amaretto_proto::client::SessionDiffReq;
use amaretto_proto::client::SessionDiffRes;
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
use amaretto_proto::client::SessionRenameReq;
use amaretto_proto::client::SessionShellKillRes;
use amaretto_proto::client::SessionShellRunReq;
use amaretto_proto::client::SessionShellRunRes;
use amaretto_proto::client::SessionUnarchiveReq;
use amaretto_proto::client::SessionUnarchiveRes;
use harness_api::BackendError;
use harness_api::ErrorKind;
use harness_api::FileDiff;
use harness_api::FileStatus;
use harness_api::HistoryRecord;
use harness_api::JobBackend;
use harness_api::JobInfo;
use harness_api::ManagementBackend;
use harness_api::Pending;
use harness_api::RevertState;
use harness_api::RewindBackend;
use harness_api::SessionRecord;
use harness_api::ShellOutput;
use identity::MessageId;
use identity::OperationTarget;
use identity::SessionKey;
use serde_json::json;

/// Wire type of a fork request, which the proto crate does not name.
const SESSION_FORK: &str = "session.fork";

use crate::catalog;
use crate::connection::AmarettoConnection;
use crate::connection::HISTORY_REPLAY_LIMIT;
use crate::conversation;

/// One checkpoint as `list_checkpoints` reports it: the daemon's
/// own fields, with its creation time parsed to milliseconds when
/// the timestamp parses and `0.0` when it does not (never a
/// guessed time).
#[derive(Clone, Debug, PartialEq)]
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
    /// Conflicting paths when nothing was forked or restored.
    pub conflicts: Vec<String>,
    /// Turn-boundary seq the fork used.
    pub fork_seq: i64,
    /// Checkpoint that was (or would have been) restored.
    pub restored_checkpoint: String,
    /// Checkpoint taken of the restored tree, when restore ran.
    pub new_checkpoint: Option<String>,
}

/// An adapter-side staged rewind: the boundary a reader picked
/// and the checkpoint commit will send.
#[derive(Clone, Debug)]
pub(crate) struct StagedRewind {
    pub(crate) boundary: MessageId,
    pub(crate) checkpoint_id: String,
}

/// Bounds daemon-supplied paths before they reach an error text.
fn bounded(text: &str) -> String {
    let mut end = text.len().min(512);
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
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

/// Translates one daemon job row.
fn job_info(value: &ProtoJobInfo) -> JobInfo {
    let kind = match value.kind {
        JobKind::Shell => "shell",
        JobKind::Call => "call",
    };
    JobInfo {
        id: value.id.clone(),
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

/// Translates one `session.diff` file. Renames and type changes
/// have no word in the harness status enum, so they report
/// `Unknown` instead of claiming a plain modification.
fn file_diff(file: &SessionDiffFile, truncated: bool) -> FileDiff {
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
        more: truncated && !file.binary && file.hunks.is_empty(),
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
            self.rewind_inner(&sid, checkpoint_id).await
        })
    }

    /// The staged rewind `session()` and session lists report.
    pub(crate) fn staged_revert(&self, sid: &str) -> Option<RevertState> {
        let guard = self.staged_rewinds.lock().ok()?;
        guard.get(sid).map(|staged| RevertState {
            message_id: staged.boundary.clone(),
            snapshot: Some(staged.checkpoint_id.clone()),
            files: Vec::new(),
        })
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

    fn remember_jobs(&self, sid: &str, jobs: &[ProtoJobInfo]) {
        if let Ok(mut map) = self.job_sessions.lock() {
            for job in jobs {
                map.insert(job.id.clone(), sid.to_owned());
            }
        }
    }

    fn forget_job(&self, job_id: &str) {
        if let Ok(mut map) = self.job_sessions.lock() {
            map.remove(job_id);
        }
    }

    /// Detaches this connection from one session when attached.
    /// Archive and delete refuse while any client is attached,
    /// including this one, so the adapter detaches its own
    /// attachment first instead of failing every such call.
    async fn detach_if_attached(&self, sid: &str) {
        let was_attached = self
            .attached
            .lock()
            .map(|mut set| set.remove(sid))
            .unwrap_or(false);
        if !was_attached {
            return;
        }
        if let Ok(transport) = self.live_transport().await {
            let _: Result<serde_json::Value, BackendError> = transport
                .request_typed(amaretto_proto::client::SESSION_DETACH, Some(sid), json!({}))
                .await;
        }
    }

    /// Sends one checkpoint rewind and translates the outcome,
    /// reflecting a fork in this connection's attachments and
    /// cache. Shared by `rewind_to_checkpoint` and staged commit.
    async fn rewind_inner(
        &self,
        sid: &str,
        checkpoint_id: &str,
    ) -> Result<RewindOutcome, BackendError> {
        let transport = self.live_transport().await?;
        let body = serde_json::to_value(SessionCheckpointRewindReq {
            checkpoint_id: checkpoint_id.to_owned(),
            fork_seq: None,
            force: false,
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
                let was_attached = self
                    .attached
                    .lock()
                    .map(|mut set| {
                        let was = set.remove(sid);
                        if was {
                            set.insert(new_sid.clone());
                        }
                        was
                    })
                    .unwrap_or(false);
                let new_session = if was_attached {
                    match self.attach(&new_sid, 0).await {
                        Ok(attach) => catalog::session_record(
                            &attach.session,
                            attach.status.as_ref(),
                            Some(attach.state.turn),
                        )
                        .ok(),
                        Err(_) => None,
                    }
                } else {
                    None
                };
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

    /// Kills one job in one session. An already-finished job is
    /// a typed success at the daemon, not an error.
    async fn kill_job(&self, sid: &str, job: &str) -> Result<(), BackendError> {
        let transport = self.live_transport().await?;
        let body = serde_json::to_value(SessionJobsKillReq { id: job.to_owned() })
            .map_err(|error| BackendError::decode(error.to_string()))?;
        let _: SessionJobsKillRes = transport
            .request_typed(amaretto_proto::client::SESSION_JOBS_KILL, Some(sid), body)
            .await?;
        Ok(())
    }
}

impl ManagementBackend for AmarettoConnection {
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
                let _: amaretto_proto::client::SessionRenameRes = transport
                    .request_typed(amaretto_proto::client::SESSION_RENAME, Some(&sid), body)
                    .await?;
            }
            match archived {
                Some(true) => {
                    self.detach_if_attached(&sid).await;
                    let transport = self.live_transport().await?;
                    let body = serde_json::to_value(SessionArchiveReq {})
                        .map_err(|error| BackendError::decode(error.to_string()))?;
                    let _: SessionArchiveRes = transport
                        .request_typed(amaretto_proto::client::SESSION_ARCHIVE, Some(&sid), body)
                        .await?;
                }
                Some(false) => {
                    let transport = self.live_transport().await?;
                    let body = serde_json::to_value(SessionUnarchiveReq {})
                        .map_err(|error| BackendError::decode(error.to_string()))?;
                    let _: SessionUnarchiveRes = transport
                        .request_typed(amaretto_proto::client::SESSION_UNARCHIVE, Some(&sid), body)
                        .await?;
                }
                None => {}
            }
            Ok(())
        })
    }

    fn delete_session<'a>(&'a self, target: &'a OperationTarget) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            self.detach_if_attached(&sid).await;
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
            if let Ok(mut map) = self.job_sessions.lock() {
                map.retain(|_, owner| owner != &sid);
            }
            if let Ok(mut map) = self.staged_rewinds.lock() {
                map.remove(&sid);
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
impl JobBackend for AmarettoConnection {
    fn list<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, Vec<JobInfo>> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            let jobs = self.fetch_jobs(&sid, false).await?;
            Ok(jobs.iter().map(job_info).collect())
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
            let known = self
                .job_sessions
                .lock()
                .ok()
                .and_then(|map| map.get(job).cloned());
            if let Some(sid) = known {
                return self.kill_job(&sid, job).await;
            }
            let attached: Vec<String> = self
                .attached
                .lock()
                .map(|set| set.iter().cloned().collect())
                .unwrap_or_default();
            let mut hits: Vec<String> = Vec::new();
            for sid in attached {
                if let Ok(jobs) = self.fetch_jobs(&sid, false).await {
                    if jobs.iter().any(|candidate| candidate.id == job) {
                        hits.push(sid);
                    }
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
                self.forget_job(&id);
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
            Ok(ShellOutput {
                text: reply.data,
                cursor: reply.next_offset,
                size: reply.next_offset,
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
            let transport = self.live_transport().await?;
            let body = serde_json::to_value(SessionJobsKillReq {
                id: shell.to_owned(),
            })
            .map_err(|error| BackendError::decode(error.to_string()))?;
            let _: SessionShellKillRes = transport
                .request_typed(amaretto_proto::client::SESSION_SHELL_KILL, Some(&sid), body)
                .await?;
            Ok(())
        })
    }
}

impl RewindBackend for AmarettoConnection {
    fn stage<'a>(
        &'a self,
        target: &'a OperationTarget,
        boundary: &'a MessageId,
    ) -> Pending<'a, RevertState> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            let session = target.session().clone();
            let attach = self.attach(&sid, HISTORY_REPLAY_LIMIT).await?;
            let boundary_seq = message_seq_in(&session, &attach, boundary)?;
            let mut turn_id: Option<String> = None;
            for event in &attach.events {
                if event.seq > boundary_seq {
                    break;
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
            let chosen = turn_id
                .as_deref()
                .and_then(|turn| {
                    checkpoints
                        .iter()
                        .filter(|cp| cp.turn_id.as_deref() == Some(turn))
                        .min_by_key(|cp| cp.seq.unwrap_or(i64::MAX))
                })
                .or_else(|| {
                    checkpoints
                        .iter()
                        .filter(|cp| cp.seq.is_some_and(|seq| seq >= boundary_seq))
                        .min_by_key(|cp| cp.seq.unwrap_or(i64::MAX))
                })
                .ok_or_else(|| {
                    BackendError::new(
                        ErrorKind::NotFound,
                        "amaretto has no checkpoint for the rewind boundary",
                    )
                })?;
            let checkpoint_id = chosen.checkpoint_id.clone();
            if let Ok(mut map) = self.staged_rewinds.lock() {
                map.insert(
                    sid,
                    StagedRewind {
                        boundary: boundary.clone(),
                        checkpoint_id: checkpoint_id.clone(),
                    },
                );
            }
            Ok(RevertState {
                message_id: boundary.clone(),
                snapshot: Some(checkpoint_id),
                files: Vec::new(),
            })
        })
    }

    fn commit<'a>(&'a self, target: &'a OperationTarget) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            let staged = self
                .staged_rewinds
                .lock()
                .ok()
                .and_then(|map| map.get(&sid).cloned())
                .ok_or_else(|| {
                    BackendError::new(ErrorKind::Conflict, "no staged rewind for this session")
                })?;
            let outcome = self.rewind_inner(&sid, &staged.checkpoint_id).await?;
            if !outcome.conflicts.is_empty() {
                let names: Vec<String> = outcome.conflicts.iter().map(|p| bounded(p)).collect();
                return Err(BackendError::new(
                    ErrorKind::Conflict,
                    format!("rewind conflicts with changed files: {}", names.join(", ")),
                ));
            }
            if let Ok(mut map) = self.staged_rewinds.lock() {
                map.remove(&sid);
            }
            Ok(())
        })
    }

    fn clear<'a>(&'a self, target: &'a OperationTarget) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            let removed = self
                .staged_rewinds
                .lock()
                .map(|mut map| map.remove(&sid).is_some())
                .unwrap_or(false);
            if removed {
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

impl harness_api::InspectionBackend for AmarettoConnection {
    fn diff<'a>(
        &'a self,
        session: &'a SessionKey,
        from: Option<&'a MessageId>,
        to: Option<&'a MessageId>,
        context: Option<u32>,
    ) -> Pending<'a, Vec<FileDiff>> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            let from_seq = match from {
                None => None,
                Some(message) => {
                    let attach = self.attach(&sid, HISTORY_REPLAY_LIMIT).await?;
                    Some(message_seq_in(session, &attach, message)?)
                }
            };
            let to_seq = match to {
                None => None,
                Some(message) => {
                    let attach = self.attach(&sid, HISTORY_REPLAY_LIMIT).await?;
                    Some(message_seq_in(session, &attach, message)?)
                }
            };
            let transport = self.live_transport().await?;
            let body = serde_json::to_value(SessionDiffReq {
                from_seq,
                to_seq,
                turn_id: None,
                from_checkpoint: None,
                to_checkpoint: None,
                paths: None,
                context_lines: context.map(u64::from),
            })
            .map_err(|error| BackendError::decode(error.to_string()))?;
            let reply: SessionDiffRes = transport
                .request_typed(amaretto_proto::client::SESSION_DIFF, Some(&sid), body)
                .await?;
            Ok(reply
                .files
                .iter()
                .map(|file| file_diff(file, reply.truncated))
                .collect())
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
        let (name, stream) = crate::handshake_async(daemon.socket_path())
            .await
            .expect("hello");
        let connection = AmarettoConnection::new(
            server,
            ConnectionEpoch::new(3),
            name,
            stream,
            Some(daemon.socket_path().to_path_buf()),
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
