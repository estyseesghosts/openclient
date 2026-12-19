//! Prompt attachments, delivery, goals, diffs and staged rewinds.
//!
//! Serialized spellings match what drafts and caches already hold.

use identity::MessageId;
use identity::SessionId;
use serde::Deserialize;
use serde::Serialize;

use crate::conversation::ShellStatus;

/// Delivery mode of a durably admitted prompt.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Delivery {
    /// Deliver immediately, steering the active turn.
    Steer,
    /// Queue behind the active turn.
    Queue,
}

/// One changed file reported for a turn or range.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct FileDiff {
    /// Server-relative path.
    pub file: String,
    /// Unified patch text, or the server's truncation marker text.
    pub patch: String,
    /// Added line count.
    pub additions: u64,
    /// Deleted line count.
    pub deletions: u64,
    /// Change kind. A missing status deserializes as [`FileStatus::Unknown`],
    /// never as a guessed `Modified`.
    #[serde(default = "FileStatus::unknown")]
    pub status: FileStatus,
    /// Whether the server truncated or omitted further changes.
    #[serde(default)]
    pub more: bool,
}

/// Change kind for one file.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum FileStatus {
    /// New file.
    Added,
    /// Removed file.
    Deleted,
    /// Existing file changed.
    Modified,
    /// A future status this client does not interpret.
    #[serde(other)]
    Unknown,
}

impl FileStatus {
    /// The serde default for a missing status: the change kind is not known,
    /// so it is reported as `Unknown` rather than assumed.
    #[must_use]
    pub const fn unknown() -> Self {
        Self::Unknown
    }
}

/// Server-owned goal state for one session.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct GoalState {
    /// Goal identity.
    pub id: String,
    /// Objective text.
    pub objective: String,
    /// Lifecycle status.
    pub status: GoalStatus,
    /// Why the goal last changed.
    #[serde(default)]
    pub reason: Option<String>,
    /// Continuations sent since the goal was set or resumed.
    pub rounds: u64,
    /// The server's round backstop.
    #[serde(rename = "maxRounds")]
    pub max_rounds: u64,
}

/// Goal lifecycle.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum GoalStatus {
    /// The server keeps working toward it.
    Active,
    /// Stopped until resumed.
    Paused,
    /// Judged met.
    Complete,
    /// A status this build does not interpret.
    #[serde(other)]
    Unknown,
}

/// A native goal with the measurement reported by its harness.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum NativeGoal {
    /// A goal reported with a continuation-round limit.
    Rounds(GoalState),
    /// A goal reported with token and time accounting.
    Tokens {
        objective: String,
        status: NativeGoalStatus,
        token_budget: Option<u64>,
        tokens_used: u64,
        time_used_seconds: u64,
        created_at: i64,
        updated_at: i64,
    },
}

/// Reported lifecycle of a token-accounted goal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum NativeGoalStatus {
    Active,
    Paused,
    Blocked,
    UsageLimited,
    BudgetLimited,
    Complete,
    Unknown,
}

/// Explicit user actions on a session's native goal.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum NativeGoalAction {
    /// Sets an objective and, when supplied, a token budget.
    Set {
        objective: String,
        token_budget: Option<u64>,
    },
    Pause,
    Resume,
    Clear,
}

/// A repository change selected for the harness's native review.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum NativeReviewTarget {
    /// The current working tree, including staged and untracked changes.
    UncommittedChanges,
    /// Changes from the named base branch.
    BaseBranch(String),
    /// Changes introduced by the identified commit.
    Commit(String),
}

/// Whether a rewind restores the working tree or only forks the
/// conversation at the boundary.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RewindFiles {
    /// Restore the checkpoint's files into the shared tree.
    #[default]
    Restore,
    /// Fork the conversation only; files stay as they are.
    ConversationOnly,
}

/// The server's staged revert boundary (`Session.Revert`).
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct RevertState {
    /// Boundary message.
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
    /// Server snapshot taken before the first stage, when it could take one.
    /// Without it the server cannot restore files on clear.
    #[serde(default)]
    pub snapshot: Option<String>,
    /// Files the stage changed, relative to the pre-stage snapshot.
    #[serde(default)]
    pub files: Vec<FileDiff>,
    /// Whether committing this stage restores files or only forks
    /// the conversation. Recorded at stage time so a session read
    /// after a reconnect reports the staged mode, not a guess.
    #[serde(default)]
    pub files_mode: RewindFiles,
}

/// One prompt file attachment.
///
/// `uri` is the reference the server resolves: a bounded `data:` URI for bytes
/// supplied by the client, or a server-side `file:`/media reference chosen
/// explicitly. `source` distinguishes inline bytes from a URI reference.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct PromptFileAttachment {
    /// Reference the server resolves.
    pub uri: String,
    /// Inline or URI source classification, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<PromptFileSource>,
    /// Display name, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Optional description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Position of a mention in the prompt text, when this attachment was
    /// produced by typing `@`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mention: Option<PromptMention>,
}

/// How a prompt file reference is sourced.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum PromptFileSource {
    /// Bytes are carried inline by the reference (normally a `data:` URI).
    Inline,
    /// The reference names an existing resource.
    Uri {
        /// The referenced URI.
        uri: String,
    },
}

/// One `@agent` mention in the prompt text.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PromptAgentAttachment {
    /// Agent name the server recognizes.
    pub name: String,
    /// Position of the mention in the prompt text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mention: Option<PromptMention>,
}

/// A span of prompt text consumed by a mention.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PromptMention {
    /// Start offset in character units expected by the server.
    pub start: u64,
    /// End offset.
    pub end: u64,
    /// Mention text exactly as typed.
    pub text: String,
}

/// A durably admitted prompt waiting to be delivered.
#[derive(Clone, Debug, PartialEq)]
pub struct InboxUser {
    /// Pending item identity.
    pub id: MessageId,
    /// Owning session.
    pub session_id: SessionId,
    /// Admission timestamps.
    pub time: InboxTime,
    /// Prompt content.
    pub payload: InboxUserPayload,
    /// How it will be delivered.
    pub delivery: Delivery,
}

/// When a pending item was admitted, in milliseconds.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct InboxTime {
    /// Admission time.
    pub created: f64,
}

/// The content of a pending prompt.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct InboxUserPayload {
    /// Prompt text.
    pub text: String,
    /// Attached files.
    pub files: Vec<InboxFile>,
}

/// One file attached to a pending prompt.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct InboxFile {
    /// Display name, when reported.
    pub name: Option<String>,
}

/// A queued request to compact a session.
#[derive(Clone, Debug, PartialEq)]
pub struct InboxCompaction {
    /// Pending item identity; later events name it as their input.
    pub id: MessageId,
    /// Owning session.
    pub session_id: SessionId,
    /// Admission timestamps.
    pub time: InboxTime,
    /// How it will be delivered.
    pub delivery: Delivery,
}

/// A prompt draft. Admission is explicit; a draft is not a sent message.
#[derive(Clone, Debug, Default)]
pub struct PromptDraft {
    /// Authored text.
    pub text: String,
    /// Delivery mode. `None` lets the harness apply its documented default.
    pub delivery: Option<Delivery>,
    /// Attachments the harness resolves.
    pub files: Vec<PromptFileAttachment>,
    /// Explicit `@agent` mentions; these do not switch the session agent.
    pub agents: Vec<PromptAgentAttachment>,
    /// Whether to resume the agent loop.
    pub resume: Option<bool>,
}

/// How a session's last execution ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionOutcome {
    /// Completed.
    Succeeded,
    /// Failed.
    Failed,
    /// Stopped before completing.
    Interrupted,
    /// An outcome this build does not interpret.
    Unknown,
}

/// One entry a file search returned.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub struct FsEntry {
    /// Path relative to the searched location, in the harness's spelling.
    pub path: String,
    /// `file` or `directory`.
    #[serde(rename = "type")]
    pub kind: String,
}

/// The bounded bytes of one remote file.
///
/// Content stays bytes. A caller that wants text decodes it itself and owns
/// the lossy or strict choice; the harness never guesses an encoding.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FsFileContent {
    /// Captured bytes, never larger than the caller's budget.
    pub bytes: Vec<u8>,
    /// Content type the harness reported, when present.
    pub content_type: Option<String>,
}

impl FsFileContent {
    /// Number of captured bytes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    /// Whether the file was empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }
}

/// Live background-work counts of a session, as reported.
/// Absent detail is represented by a missing SessionStatusDetail,
/// never by invented counts.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct BackgroundCounts {
    /// Running background shells.
    pub shells: u64,
    /// Running REPLs.
    pub repls: u64,
    /// Running child agents.
    pub agents: u64,
    /// MCP servers ready.
    pub mcp_ready: u64,
    /// MCP servers failed.
    pub mcp_failed: u64,
}

/// A registered wait of a session, as reported.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SessionWait {
    /// Wait identity.
    pub id: String,
    /// Human-readable wait summary.
    pub summary: String,
    /// Unix millisecond deadline, when the wait has one.
    pub deadline_ms: Option<i64>,
}

/// Whether checkpointing is available for a session.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum CheckpointAvailability {
    /// Checkpoints are taken.
    Enabled,
    /// Checkpointing is turned off.
    Disabled,
    /// Checkpointing was asked for but cannot run here.
    Unavailable,
    /// The server reported no word this build interprets, or none.
    #[default]
    Unknown,
}

/// The live status detail a server reports for one session,
/// beyond the durable record: what it is waiting on, its
/// standing-goal line, how much background work is live, the
/// cache usage of its last assistant message, and whether
/// checkpoints are available. Every field is a server-reported
/// fact; an absent detail struct means the server reported no
/// status at all, which is unknown rather than empty.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SessionStatusDetail {
    /// Registered wait, when the session is waiting on one.
    pub wait: Option<SessionWait>,
    /// One-line standing-goal summary, exactly as reported.
    pub goal_line: Option<String>,
    /// Live background-work counts.
    pub background: BackgroundCounts,
    /// Cache-read tokens of the last assistant message.
    pub cache_read_last: u64,
    /// Cache-creation tokens of the last assistant message.
    pub cache_write_last: u64,
    /// Checkpoint availability.
    pub checkpoints: CheckpointAvailability,
    /// Estimated current context tokens, when reported.
    pub context_tokens: Option<u64>,
    /// Usable context limit, when reported.
    pub context_limit: Option<u64>,
    /// The session's permission mode, when the harness reports one.
    pub permission_mode: Option<crate::PermissionMode>,
}

/// One background job of a session.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JobInfo {
    /// Job identity. A harness whose bare job ids repeat across
    /// sessions qualifies this with the owning session (see
    /// session_id), so cancelling by this id is unambiguous.
    pub id: String,
    /// Owning session, when the harness reports one. None for
    /// a harness whose job ids are already globally unique.
    pub session_id: Option<SessionId>,
    /// `shell`, `subagent` and others.
    pub kind: String,
    /// `running`, `completed`, `error` or `cancelled`.
    pub status: String,
    /// Display title.
    pub title: Option<String>,
    /// Shell command, for shell jobs.
    pub command: Option<String>,
    /// Subagent description.
    pub description: Option<String>,
    /// Shell this job runs, for shell jobs.
    pub shell_id: Option<String>,
    /// Child session this job runs, for subagent jobs.
    pub child_session_id: Option<String>,
}

/// One server-owned shell process, as the inventory reports it.
///
/// This is metadata only: the command line, its working directory, its
/// lifecycle status and its exit. Output is never embedded; it stays behind
/// the separate bounded shell-output read, so an inventory read cannot
/// emulate a terminal.
#[derive(Clone, Debug, PartialEq)]
pub struct ShellRecord {
    /// Server shell identifier.
    pub id: String,
    /// Lifecycle status.
    pub status: ShellStatus,
    /// Command line as executed by the server.
    pub command: String,
    /// Working directory in the server host's path syntax.
    pub cwd: Option<String>,
    /// Exit code, when the process ended with one.
    pub exit: Option<f64>,
}

#[cfg(test)]
mod tests {
    use super::PromptFileAttachment;

    #[test]
    fn unknown_fields_on_a_prompt_file_attachment_are_ignored_not_fatal() {
        let attachment: PromptFileAttachment = serde_json::from_value(serde_json::json!({
            "uri": "file:///tmp/x.png",
            "futureField": {"anything": true}
        }))
        .expect("a newer harness field must not break draft deserialization");
        assert_eq!(attachment.uri, "file:///tmp/x.png");
    }
}
