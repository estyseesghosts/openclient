//! Prompt attachments, delivery, goals, diffs and staged rewinds.
//!
//! Serialized spellings match what drafts and caches already hold.

use identity::MessageId;
use identity::SessionId;
use serde::Deserialize;
use serde::Serialize;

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
    /// Change kind.
    #[serde(default)]
    pub status: FileStatus,
    /// Whether the server truncated or omitted further changes.
    #[serde(default)]
    pub more: bool,
}

/// Change kind for one file.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum FileStatus {
    /// New file.
    Added,
    /// Removed file.
    Deleted,
    /// Existing file changed.
    #[default]
    Modified,
    /// A future status this client does not interpret.
    #[serde(other)]
    Unknown,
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
#[serde(deny_unknown_fields)]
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

/// One background job of a session.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JobInfo {
    /// Job identity.
    pub id: String,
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

/// One usage window of an account, as reported. Absent values are unknown,
/// not zero.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UsageLimit {
    /// Length of the window in minutes.
    pub window_minutes: Option<u64>,
    /// Share used, from 0 to 100.
    pub used_percent: u8,
    /// When it resets, in seconds since the epoch.
    pub resets_at: Option<i64>,
}
