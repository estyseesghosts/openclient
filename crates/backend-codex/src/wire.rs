//! The serde subset of the pinned app-server schema.
//!
//! Unknown members are ignored, optional members may be absent and an unknown
//! item type decodes as [`Item::Unknown`].

use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::Value;

/// The release the committed traces and schema were recorded from.
pub const SUPPORTED_VERSION: &str = "0.168.0";

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Initialized {
    pub user_agent: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Account {
    #[serde(default)]
    pub account: Option<Value>,
    pub requires_openai_auth: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Thread {
    pub id: String,
    pub cwd: String,
    #[serde(default)]
    pub preview: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub reasoning_effort: Option<String>,
    #[serde(default)]
    pub updated_at: i64,
    #[serde(default)]
    pub status: Option<ThreadStatus>,
    #[serde(default)]
    pub parent_thread_id: Option<String>,
    /// A string for person-started threads, an object for internal ones.
    #[serde(default)]
    pub source: Value,
    #[serde(default)]
    pub ephemeral: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(crate) enum ThreadStatus {
    NotLoaded,
    Idle,
    SystemError,
    Active,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ThreadEnvelope {
    pub thread: Thread,
    /// The model in effect, including the daemon default a null request got.
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub reasoning_effort: Option<String>,
    /// A string for the simple policies, an object for a granular one.
    #[serde(default)]
    pub approval_policy: Option<Value>,
    /// The tagged sandbox policy object.
    #[serde(default)]
    pub sandbox: Option<Value>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Page<T> {
    pub data: Vec<T>,
    #[serde(default)]
    pub next_cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Turn {
    pub id: String,
    #[serde(default)]
    pub items: Vec<Value>,
    #[serde(default)]
    pub status: TurnStatus,
    #[serde(default)]
    pub error: Option<TurnError>,
    /// Seconds since the Unix epoch.
    #[serde(default)]
    pub completed_at: Option<i64>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) enum TurnStatus {
    Completed,
    Interrupted,
    Failed,
    InProgress,
    #[default]
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Deserialize)]
pub(crate) struct TurnError {
    pub message: String,
}

/// The answer to one skills listing.
#[derive(Debug, Deserialize)]
pub(crate) struct SkillsListResponse {
    #[serde(default)]
    pub data: Vec<SkillsListEntry>,
}

/// One location's skill listing. Entry fields the neutral model does not
/// carry (the cwd, per-path load errors, future members) are ignored.
#[derive(Debug, Deserialize)]
pub(crate) struct SkillsListEntry {
    #[serde(default)]
    pub skills: Vec<SkillMetadata>,
}

/// One published skill's metadata, without its body.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SkillMetadata {
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub scope: Option<String>,
    /// Required by the pinned schema, but kept optional so an absent field is
    /// unknown rather than a guessed `false`.
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// The answer to one skill configuration write.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SkillsConfigWriteResponse {
    pub effective_enabled: bool,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Model {
    pub model: String,
    pub display_name: String,
    #[serde(default)]
    pub hidden: bool,
    #[serde(default)]
    pub is_default: bool,
    #[serde(default)]
    pub supported_reasoning_efforts: Vec<Effort>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Effort {
    pub reasoning_effort: String,
}

#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TokenCounts {
    #[serde(default)]
    pub input_tokens: u64,
    #[serde(default)]
    pub cached_input_tokens: u64,
    #[serde(default)]
    pub cache_write_input_tokens: u64,
    #[serde(default)]
    pub output_tokens: u64,
    #[serde(default)]
    pub reasoning_output_tokens: u64,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(crate) enum UserContent {
    Text {
        text: String,
    },
    Mention {
        name: String,
    },
    Skill {
        name: String,
    },
    #[serde(other)]
    Other,
}

#[derive(Debug, Deserialize)]
pub(crate) struct FileChange {
    pub path: String,
    #[serde(default)]
    pub diff: String,
    pub kind: ChangeKind,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(crate) enum ChangeKind {
    Add,
    Delete,
    Update,
    #[serde(other)]
    Unknown,
}

/// The members every item carries.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ItemHeader {
    pub id: String,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub started_at_ms: Option<f64>,
    #[serde(default)]
    pub completed_at_ms: Option<f64>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(crate) enum Item {
    #[serde(rename_all = "camelCase")]
    UserMessage {
        #[serde(default)]
        client_id: Option<String>,
        content: Vec<UserContent>,
    },
    AgentMessage {
        text: String,
        #[serde(default)]
        phase: Option<String>,
    },
    Plan {
        text: String,
    },
    Reasoning {
        #[serde(default)]
        summary: Vec<String>,
        #[serde(default)]
        content: Vec<String>,
    },
    #[serde(rename_all = "camelCase")]
    CommandExecution {
        command: String,
        #[serde(default)]
        cwd: Option<String>,
        status: String,
        #[serde(default)]
        aggregated_output: Option<String>,
        #[serde(default)]
        exit_code: Option<i64>,
    },
    FileChange {
        changes: Vec<FileChange>,
        status: String,
    },
    McpToolCall {
        server: String,
        tool: String,
        status: String,
        #[serde(default)]
        arguments: Value,
        #[serde(default)]
        result: Option<Value>,
        #[serde(default)]
        error: Option<TurnError>,
    },
    DynamicToolCall {
        tool: String,
        status: String,
        #[serde(default)]
        arguments: Value,
    },
    WebSearch {
        #[serde(default)]
        query: String,
    },
    ContextCompaction {},
    #[serde(other)]
    Unknown,
}
