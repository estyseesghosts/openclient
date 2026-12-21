//! Provider-neutral conversation data. Adapter boundaries retain provider values;
//! this module does not decode transport payloads or reconcile a transcript.

use std::collections::BTreeMap;

use identity::SessionKey;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;

use crate::identity::ItemId;
use crate::identity::MessageId;
use crate::identity::NativeEventId;
use crate::server_events::NoticeSeverity;
use crate::session_values::FileDiff;

/// A neutral tree for opaque provider data, such as tool input or attachments.
/// Consumers must not treat its fields as an application-level protocol.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub enum DataValue {
    Null,
    Boolean(bool),
    Signed(i64),
    Unsigned(u64),
    /// A finite JSON number. Non-finite values cannot round-trip
    /// through JSON (they serialize as null), so serialization
    /// rejects them instead of silently corrupting the value;
    /// adapters must only build this from finite numbers.
    #[serde(
        serialize_with = "serialize_finite_float",
        deserialize_with = "deserialize_finite_float"
    )]
    Float(f64),
    Text(String),
    Sequence(Vec<Self>),
    Object(BTreeMap<String, Self>),
}

fn serialize_finite_float<S: serde::Serializer>(
    value: &f64,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    if value.is_finite() {
        serializer.serialize_f64(*value)
    } else {
        Err(serde::ser::Error::custom(
            "non-finite floats are not valid DataValue::Float",
        ))
    }
}

fn deserialize_finite_float<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<f64, D::Error> {
    let value = f64::deserialize(deserializer)?;
    if value.is_finite() {
        Ok(value)
    } else {
        Err(serde::de::Error::custom(
            "non-finite floats are not valid DataValue::Float",
        ))
    }
}

/// A bounded diagnostic excerpt, not a transcript message.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Diagnostic {
    kind: String,
    excerpt: String,
    truncated: bool,
}

impl Diagnostic {
    /// Maximum UTF-8 bytes retained for each diagnostic field.
    pub const MAX_FIELD_BYTES: usize = 4096;

    /// Rejects oversized input; callers choose and mark a truncated excerpt.
    ///
    /// # Errors
    ///
    /// Returns [`DiagnosticTooLarge`] when `kind` or `excerpt` exceeds
    /// [`Self::MAX_FIELD_BYTES`].
    // xtask-allow(bool-parameter): `truncated` is the serialized `truncated` field of this diagnostic (derive Serialize)
    pub fn new(kind: String, excerpt: String, truncated: bool) -> Result<Self, DiagnosticTooLarge> {
        if kind.len() > Self::MAX_FIELD_BYTES || excerpt.len() > Self::MAX_FIELD_BYTES {
            return Err(DiagnosticTooLarge);
        }
        Ok(Self {
            kind,
            excerpt,
            truncated,
        })
    }

    #[must_use]
    pub fn kind(&self) -> &str {
        &self.kind
    }
    #[must_use]
    pub fn excerpt(&self) -> &str {
        &self.excerpt
    }
    #[must_use]
    pub const fn truncated(&self) -> bool {
        self.truncated
    }
}

/// An adapter supplied more diagnostic data than the configured limit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DiagnosticTooLarge;

impl std::fmt::Display for DiagnosticTooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("diagnostic exceeds the field limit")
    }
}
impl std::error::Error for DiagnosticTooLarge {}

impl<'de> Deserialize<'de> for Diagnostic {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Fields {
            kind: String,
            excerpt: String,
            truncated: bool,
        }
        let fields = Fields::deserialize(deserializer)?;
        Self::new(fields.kind, fields.excerpt, fields.truncated).map_err(serde::de::Error::custom)
    }
}

/// Original provider timestamps, in milliseconds since the Unix epoch.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct ConversationTime {
    pub created: Option<f64>,
    pub first_token: Option<f64>,
    pub streamed: Option<f64>,
    pub completed: Option<f64>,
    pub ran: Option<f64>,
}

/// An error attached to content, distinct from admission or transport failure.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ContentError {
    pub kind: String,
    pub message: String,
    pub status: Option<u16>,
    pub response_body: Option<String>,
    pub retry_after_ms: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct Usage {
    pub input: f64,
    pub output: f64,
    pub reasoning: f64,
    pub cache_read: f64,
    pub cache_write: f64,
}

/// Provider identifiers here retain all source spellings, including empty ones.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ObservedModel {
    pub provider: String,
    pub model: String,
    pub variant: Option<String>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ShellOutput {
    pub text: String,
    pub cursor: u64,
    pub size: u64,
    pub truncated: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum ShellStatus {
    Running,
    Exited,
    Timeout,
    Killed,
    Unknown,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum FinishReason {
    Stop,
    Length,
    ToolCalls,
    ContentFilter,
    Error,
    Unknown,
    Other,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum CompactionStatus {
    Running,
    Completed,
    Failed,
    Unknown,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum CompactionReason {
    Auto,
    Manual,
    Unknown,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum TurnOutcome {
    Succeeded,
    Failed,
    Interrupted,
    Unknown,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub enum ToolContent {
    Text(String),
    File {
        uri: String,
        mime: String,
        name: Option<String>,
    },
    Unknown(Option<Diagnostic>),
}

/// Output a tool has produced, as one typed field shared by every harness.
/// Running tools fill it from output deltas; a settled tool keeps what it
/// accumulated, so the output stays visible after the call finishes.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
pub struct ToolOutput {
    /// Output text accumulated so far, bounded by the store.
    pub text: String,
    /// True when the store cut `text` at its bound and later output was dropped.
    pub truncated: bool,
    /// True while the tool is still running and more output may arrive.
    pub streaming: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub enum ToolState {
    Streaming {
        input: String,
    },
    Running {
        input: DataValue,
        metadata: DataValue,
        #[serde(default)]
        output: Option<ToolOutput>,
    },
    Completed {
        input: DataValue,
        content: Vec<ToolContent>,
        metadata: DataValue,
        #[serde(default)]
        output: Option<ToolOutput>,
    },
    Error {
        input: DataValue,
        error: ContentError,
        content: Vec<ToolContent>,
        metadata: DataValue,
        #[serde(default)]
        output: Option<ToolOutput>,
    },
    Unknown(Option<Diagnostic>),
}

/// Harness-independent category of a tool call. Each backend adapter sets it
/// from its own tool vocabulary; consumers read it and never inspect `name`.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub enum ToolKind {
    /// Reads file or resource contents (for example `read`, `view`).
    Read,
    /// Searches or lists files or content (for example `grep`, `glob`, `ls`).
    Search,
    /// Modifies existing content in place (for example `edit`, `patch`).
    Edit,
    /// Writes a whole file, creating or overwriting it (for example `write`).
    Write,
    /// Runs a shell command (for example `bash`, `shell`).
    Shell,
    /// Fetches or searches the web (for example `webfetch`, `websearch`).
    Web,
    /// Starts or drives a sub-agent or delegated task (for example `task`).
    Delegate,
    /// Runs a script or code-mode program (for example `execute`).
    Code,
    /// Reads or updates the agent's todo or plan list.
    Todo,
    /// Any tool the adapter cannot place in another variant. Also the default
    /// for persisted data written before tool kinds existed.
    #[default]
    Other,
}

/// How a delegate launch ran, as the adapter read it from the harness. A
/// background launch returns as soon as the child starts, so the launch's own
/// state says nothing about the child's work; the child session is what a
/// later background result is keyed by.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct DelegateLaunch {
    /// The child session the launch started, when the harness reports one
    /// on the launch itself.
    pub child_session: Option<String>,
    /// Whether the launch returned while the child keeps running. A blocking
    /// launch is `false` and its tool state is the whole story.
    pub background: bool,
}

/// Input values the presentation shows for a tool call, typed at the adapter
/// boundary so rendering never reads a tool's raw input by key name.
///
/// Each field is the text the harness sent under that key. Presentation skips
/// empty values, in the order it always has.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct ToolInputTarget {
    pub path: Option<String>,
    pub file_path: Option<String>,
    pub file: Option<String>,
    pub file_name: Option<String>,
    pub pattern: Option<String>,
    pub query: Option<String>,
    pub description: Option<String>,
    pub patch_text: Option<String>,
    pub command: Option<String>,
    pub language: Option<String>,
    pub code: Option<String>,
    pub url: Option<String>,
    pub prompt: Option<String>,
    pub task: Option<String>,
    pub agent: Option<String>,
    pub name: Option<String>,
    pub id: Option<String>,
}

impl ToolInputTarget {
    /// Reads the presentation keys from a harness's tool input. A key that
    /// holds anything other than text stays unset.
    #[must_use]
    pub fn from_input(input: &DataValue) -> Self {
        Self {
            path: text_key(input, "path"),
            file_path: text_key(input, "filePath"),
            file: text_key(input, "file"),
            file_name: text_key(input, "fileName"),
            pattern: text_key(input, "pattern"),
            query: text_key(input, "query"),
            description: text_key(input, "description"),
            patch_text: text_key(input, "patchText"),
            command: text_key(input, "command"),
            language: text_key(input, "language"),
            code: text_key(input, "code"),
            url: text_key(input, "url"),
            prompt: text_key(input, "prompt"),
            task: text_key(input, "task"),
            agent: text_key(input, "agent"),
            name: text_key(input, "name"),
            id: text_key(input, "id"),
        }
    }

    /// The target for `state`. Running, completed and error states carry
    /// settled input. A streaming or unknown state yields an empty target,
    /// since presentation never read keys from those.
    #[must_use]
    pub fn from_state(state: &ToolState) -> Self {
        match state {
            ToolState::Running { input, .. }
            | ToolState::Completed { input, .. }
            | ToolState::Error { input, .. } => Self::from_input(input),
            ToolState::Streaming { .. } | ToolState::Unknown(_) => Self::default(),
        }
    }
}

fn text_key(input: &DataValue, key: &str) -> Option<String> {
    let DataValue::Object(values) = input else {
        return None;
    };
    match values.get(key)? {
        DataValue::Text(text) => Some(text.to_string()),
        _ => None,
    }
}

/// The tool id is scoped to its containing message, not globally unique.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ToolCall {
    pub id: String,
    /// Upstream tool name, kept for display and provenance. Do not classify
    /// behaviour from it; use `kind`.
    pub name: String,
    /// Typed category set by the backend adapter.
    #[serde(default)]
    pub kind: ToolKind,
    pub executed: bool,
    pub state: ToolState,
    pub time: ConversationTime,
    /// Calls made inside this call, in execution order. Code-mode
    /// (`execute`) scripts record the tool calls they made here; ordinary
    /// calls leave this empty. Missing on older persisted data.
    #[serde(default)]
    pub children: Vec<ToolCall>,
    /// File changes this call made, typed by the backend adapter from the
    /// server's own change report (opencode `metadata.files`, amaretto's
    /// structured result diff). Empty when the harness reported none; never
    /// synthesized from edit input. Missing on older persisted data.
    #[serde(default)]
    pub changes: Vec<FileDiff>,
    /// Input values presentation reads, filled by the adapter from this
    /// call's input. Missing on older persisted data.
    #[serde(default)]
    pub input_target: ToolInputTarget,
    /// Server-provided display title for the call. Set when the call settles
    /// from the harness result; `None` when the harness sends none.
    #[serde(default)]
    pub title: Option<String>,
    /// Server-provided one-line summary of the result. Set when the call
    /// settles; `None` when the harness sends none.
    #[serde(default)]
    pub summary: Option<String>,
    /// How a delegate launch ran. `None` for every other call, and for
    /// delegate calls from older persisted data.
    #[serde(default)]
    pub delegate: Option<DelegateLaunch>,
}

/// Vector order is native part order; no sorting by content kind is permitted.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub enum ContentPart {
    Text(String),
    Reasoning {
        text: String,
        created: Option<f64>,
        completed: Option<f64>,
    },
    Tool(Box<ToolCall>),
    Unknown(Option<Diagnostic>),
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct AssistantContent {
    pub agent: Option<String>,
    pub model: Option<ObservedModel>,
    pub parts: Vec<ContentPart>,
    /// Backend-minted identity of each entry in `parts`, in the same order.
    /// Empty when the backend cannot supply identities (old data, or a backend
    /// that never streamed these parts); the store then derives one from the
    /// per-kind position. When non-empty, its length equals `parts.len()`,
    /// which deserialization enforces.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub part_ids: Vec<PartId>,
    pub finish: Option<FinishReason>,
    pub raw_finish: Option<String>,
    pub error: Option<ContentError>,
    pub cost: Option<f64>,
    pub usage: Option<Usage>,
}

impl AssistantContent {
    /// The identity of each part, in order, for the entry that holds it. The
    /// backend's `part_ids` are used when they cover every part. Otherwise the
    /// identities are derived from kind and position: text and reasoning are
    /// `{message}/{kind}/{k}`, where k counts parts of that kind (how opencode
    /// numbers its streams), and tool and unknown parts are named by position.
    /// The message is its native id, or the item's when the entry has none.
    /// The derivation is the only one; the store and the projection both call it.
    #[must_use]
    pub fn part_identities<'a>(
        &'a self,
        item: &ItemId,
        message: Option<&MessageId>,
    ) -> std::borrow::Cow<'a, [PartId]> {
        if !self.part_ids.is_empty() && self.part_ids.len() == self.parts.len() {
            return std::borrow::Cow::Borrowed(&self.part_ids);
        }
        std::borrow::Cow::Owned(derived_part_ids(item, message, &self.parts))
    }
}

fn derived_part_ids(
    item: &ItemId,
    message: Option<&MessageId>,
    parts: &[ContentPart],
) -> Vec<PartId> {
    let owner = message.map_or_else(
        || item.native().to_owned(),
        |message| message.native().to_owned(),
    );
    let mut texts = 0_usize;
    let mut reasonings = 0_usize;
    parts
        .iter()
        .enumerate()
        .map(|(index, part)| {
            let native = match part {
                ContentPart::Text(_) => {
                    texts += 1;
                    format!("{owner}/text/{}", texts - 1)
                }
                ContentPart::Reasoning { .. } => {
                    reasonings += 1;
                    format!("{owner}/reasoning/{}", reasonings - 1)
                }
                ContentPart::Tool(_) => format!("{owner}/tool/{index}"),
                ContentPart::Unknown(_) => format!("{owner}/unknown/{index}"),
            };
            PartId::try_new(native)
                .or_else(|_| PartId::try_new(format!("part/{index}")))
                .expect("a short fixed part id is valid")
        })
        .collect()
}

/// Counts of working context restored by a completed compaction.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct CompactionRestored {
    pub files: u32,
    pub skills: u32,
}

impl CompactionRestored {
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.files == 0 && self.skills == 0
    }
}

const fn is_false(value: &bool) -> bool {
    !*value
}

/// Details of a native context compaction.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct CompactionContent {
    pub status: CompactionStatus,
    pub reason: CompactionReason,
    pub summary: Option<String>,
    pub error: Option<ContentError>,
    pub cost: Option<f64>,
    pub usage: Option<Usage>,
    /// Context size before the compaction, in tokens, when the harness reported it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens_before: Option<u64>,
    /// Estimated context size after the compaction, in tokens, when reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens_after: Option<u64>,
    /// Files and skills restored into the compacted context.
    #[serde(default, skip_serializing_if = "CompactionRestored::is_empty")]
    pub restored: CompactionRestored,
    /// The compaction was interrupted before it could finish.
    #[serde(default, skip_serializing_if = "is_false")]
    pub interrupted: bool,
    /// Harness fields with no typed home here, kept as provenance for an
    /// inspection view. No renderer reads this map, and no visible output may
    /// depend on it; a field that becomes visible needs a typed field instead.
    pub extra: BTreeMap<String, DataValue>,
}

/// Description stamped on a synthetic entry carrying a
/// background-result completion notice (a finished background
/// agent's answer delivered as harness input, not user prose).
/// Adapters stamp it when they create such an entry and projection
/// keys its typed marker off it, so the identity has exactly one
/// definition; rewording the literal is a deliberate, test-visible
/// change, never a silent divergence between producer and match.
pub const BACKGROUND_RESULT_DESCRIPTION: &str = "background result";

/// A background agent's result, typed by the adapter that reads the harness
/// notice. Consumers read these fields and never parse the notice text.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct BackgroundResult {
    /// The child agent's label, as the harness names it. Empty when the
    /// harness sent none.
    pub agent: String,
    /// The child's native session id, when the harness reports one.
    pub session: Option<String>,
    pub outcome: BackgroundOutcome,
    /// The child's answer or status text; `None` when the notice has none.
    pub summary: Option<String>,
}

/// Outcome of a background agent. `Running` is a progress report: the child
/// has not finished. `Unknown` carries a diagnostic naming the value the
/// adapter could not place.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum BackgroundOutcome {
    Succeeded,
    Failed,
    Cancelled,
    Running,
    Unknown(Option<Diagnostic>),
}

impl BackgroundOutcome {
    /// An outcome the adapter cannot place. The diagnostic names the field
    /// and a bounded excerpt of the raw value.
    #[must_use]
    pub fn unknown(field: &str, raw: &str) -> Self {
        let excerpt: String = raw.chars().take(256).collect();
        let truncated = excerpt.len() < raw.len();
        Self::Unknown(Diagnostic::new(format!("background {field}"), excerpt, truncated).ok())
    }
}

/// A harness-defined marker on a system entry. Renderers branch on this, never
/// on the display text.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum SystemMarker {
    Undo,
    Redo,
    Rewind,
    PlanProposed,
    CoreExited,
}

/// Semantic entry payload, including non-visible markers and inspectable unknowns.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub enum EntryContent {
    User {
        text: String,
        attachments: Vec<DataValue>,
    },
    Synthetic {
        text: String,
        description: Option<String>,
        /// The typed result of a background-result notice, read once by the
        /// adapter. `None` for every other synthetic entry.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        background: Option<BackgroundResult>,
    },
    System {
        /// Display text only. Meaning lives in `level` and `marker`.
        text: String,
        /// Severity the harness assigned, when it sent one.
        level: Option<NoticeSeverity>,
        /// The harness marker this notice stands for, when it names one.
        marker: Option<SystemMarker>,
    },
    Skill {
        id: String,
        name: String,
        text: String,
    },
    Shell {
        id: String,
        command: String,
        status: ShellStatus,
        exit: Option<DataValue>,
        output: Option<ShellOutput>,
    },
    Assistant(Box<AssistantContent>),
    Compaction(Box<CompactionContent>),
    Idle {
        outcome: TurnOutcome,
        error: Option<ContentError>,
    },
    AgentSelected {
        agent: String,
        previous: Option<String>,
    },
    ModelSelected,
    LocationSwitched,
    Unknown(Diagnostic),
}

/// Item identity is session-qualified and optionally turn-qualified. A native
/// message identity is retained when the harness exposes one.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ConversationEntry {
    item: ItemId,
    message: Option<MessageId>,
    pub time: ConversationTime,
    pub content: EntryContent,
}

impl ConversationEntry {
    /// Reject a message from a different session than the item.
    ///
    /// # Errors
    ///
    /// Returns [`ForeignMessage`] when `message` belongs to another session
    /// than `item`.
    pub fn new(
        item: ItemId,
        message: Option<MessageId>,
        time: ConversationTime,
        content: EntryContent,
    ) -> Result<Self, ForeignMessage> {
        if message
            .as_ref()
            .is_some_and(|message| message.session() != item.session())
        {
            return Err(ForeignMessage);
        }
        Ok(Self {
            item,
            message,
            time,
            content,
        })
    }
    #[must_use]
    pub const fn item(&self) -> &ItemId {
        &self.item
    }
    #[must_use]
    pub const fn message(&self) -> Option<&MessageId> {
        self.message.as_ref()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForeignMessage;
impl std::fmt::Display for ForeignMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("message belongs to another session")
    }
}
impl std::error::Error for ForeignMessage {}

impl<'de> Deserialize<'de> for ConversationEntry {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Fields {
            item: ItemId,
            message: Option<MessageId>,
            time: ConversationTime,
            content: EntryContent,
        }
        let fields = Fields::deserialize(deserializer)?;
        if let EntryContent::Assistant(content) = &fields.content {
            if !content.part_ids.is_empty() && content.part_ids.len() != content.parts.len() {
                return Err(serde::de::Error::custom(
                    "assistant part ids must be empty or match the parts one to one",
                ));
            }
        }
        Self::new(fields.item, fields.message, fields.time, fields.content)
            .map_err(serde::de::Error::custom)
    }
}

/// Opaque identity of one part within its item. Backends mint it from their
/// own native identity; consumers compare it and never parse it. Validated
/// like the other native ids: non-empty, at most 512 bytes, no control
/// characters.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct PartId(String);

impl PartId {
    /// Validates a backend-minted part identity without changing its spelling.
    ///
    /// # Errors
    ///
    /// Returns [`identity::IdentityError::Empty`] for an empty value,
    /// [`identity::IdentityError::TooLong`] above 512 bytes, and
    /// [`identity::IdentityError::ControlCharacter`] for a control character.
    pub fn try_new(native: impl Into<String>) -> Result<Self, identity::IdentityError> {
        let native = native.into();
        if native.is_empty() {
            return Err(identity::IdentityError::Empty { kind: "part" });
        }
        if native.len() > 512 {
            return Err(identity::IdentityError::TooLong {
                kind: "part",
                max: 512,
            });
        }
        if native.chars().any(char::is_control) {
            return Err(identity::IdentityError::ControlCharacter { kind: "part" });
        }
        Ok(Self(native))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for PartId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let native = String::deserialize(deserializer)?;
        Self::try_new(native).map_err(serde::de::Error::custom)
    }
}

/// A native part position belongs to the named item, not to a global transcript.
/// The part identity is the key; the ordinal is an ordering hint only.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct PartTarget {
    item: ItemId,
    message: Option<MessageId>,
    part: PartId,
    ordinal: u64,
}

impl PartTarget {
    /// Builds a part target, rejecting a message from another session.
    ///
    /// # Errors
    ///
    /// Returns [`ForeignMessage`] when `message` belongs to another session
    /// than `item`.
    pub fn new(
        item: ItemId,
        message: Option<MessageId>,
        part: PartId,
        ordinal: u64,
    ) -> Result<Self, ForeignMessage> {
        if message
            .as_ref()
            .is_some_and(|message| message.session() != item.session())
        {
            return Err(ForeignMessage);
        }
        Ok(Self {
            item,
            message,
            part,
            ordinal,
        })
    }
    #[must_use]
    pub const fn item(&self) -> &ItemId {
        &self.item
    }
    #[must_use]
    pub const fn message(&self) -> Option<&MessageId> {
        self.message.as_ref()
    }
    #[must_use]
    pub const fn part(&self) -> &PartId {
        &self.part
    }
    #[must_use]
    pub const fn ordinal(&self) -> u64 {
        self.ordinal
    }
}

impl<'de> Deserialize<'de> for PartTarget {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Fields {
            item: ItemId,
            message: Option<MessageId>,
            part: PartId,
            ordinal: u64,
        }
        let fields = Fields::deserialize(deserializer)?;
        Self::new(fields.item, fields.message, fields.part, fields.ordinal)
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum TextKind {
    Answer,
    Reasoning,
}

/// Native tool IDs are unique only within a message.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ToolTarget {
    item: ItemId,
    message: MessageId,
    native: String,
}

/// Failure to construct a [`ToolTarget`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ToolTargetError {
    /// The message belongs to another session than the item.
    ForeignMessage,
    /// The native tool id is empty, overlong, or control-bearing.
    InvalidNative(identity::IdentityError),
}

impl std::fmt::Display for ToolTargetError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ForeignMessage => f.write_str("tool target message belongs to another session"),
            Self::InvalidNative(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for ToolTargetError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidNative(error) => Some(error),
            Self::ForeignMessage => None,
        }
    }
}

impl ToolTarget {
    /// Validates the session match and the native tool id (non-empty,
    /// at most 512 bytes, no control characters), the same rules the
    /// other native ids enforce (OC-13#11).
    ///
    /// # Errors
    ///
    /// Returns [`ToolTargetError::ForeignMessage`] when `message` belongs to
    /// another session, and [`ToolTargetError::InvalidNative`] when `native`
    /// breaks the identity rules.
    pub fn new(item: ItemId, message: MessageId, native: String) -> Result<Self, ToolTargetError> {
        if message.session() != item.session() {
            return Err(ToolTargetError::ForeignMessage);
        }
        if native.is_empty() {
            return Err(ToolTargetError::InvalidNative(
                identity::IdentityError::Empty { kind: "tool" },
            ));
        }
        if native.len() > 512 {
            return Err(ToolTargetError::InvalidNative(
                identity::IdentityError::TooLong {
                    kind: "tool",
                    max: 512,
                },
            ));
        }
        if native.chars().any(char::is_control) {
            return Err(ToolTargetError::InvalidNative(
                identity::IdentityError::ControlCharacter { kind: "tool" },
            ));
        }
        Ok(Self {
            item,
            message,
            native,
        })
    }
    #[must_use]
    pub const fn item(&self) -> &ItemId {
        &self.item
    }
    #[must_use]
    pub const fn message(&self) -> &MessageId {
        &self.message
    }
    #[must_use]
    pub fn native(&self) -> &str {
        &self.native
    }
}

impl<'de> Deserialize<'de> for ToolTarget {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Fields {
            item: ItemId,
            message: MessageId,
            native: String,
        }
        let fields = Fields::deserialize(deserializer)?;
        Self::new(fields.item, fields.message, fields.native).map_err(serde::de::Error::custom)
    }
}

/// Typed changes are reconciled by a store; final text replaces accumulated text.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub enum ConversationChange {
    EntryStarted(ConversationEntry),
    EntryReplaced(ConversationEntry),
    EntryRemoved(ItemId),
    TextStarted {
        target: PartTarget,
        kind: TextKind,
    },
    TextDelta {
        target: PartTarget,
        kind: TextKind,
        delta: String,
    },
    TextFinalized {
        target: PartTarget,
        kind: TextKind,
        text: String,
    },
    ToolInputStarted {
        target: ToolTarget,
        name: String,
        /// Typed category the adapter assigned from its own tool vocabulary.
        /// Stored on the streamed `ToolCall` so consumers never classify
        /// `name`. Fixed for the life of the tool call.
        kind: ToolKind,
    },
    ToolInputDelta {
        target: ToolTarget,
        delta: String,
    },
    ToolInputFinalized {
        target: ToolTarget,
        text: String,
    },
    ToolCalled {
        target: ToolTarget,
        input: DataValue,
        executed: bool,
    },
    /// Running metadata for a tool, replacing the previous snapshot wholesale.
    /// `changes` is the typed file-change report decoded from the same
    /// metadata; a store applies it only while the tool is running. `title`
    /// is the server's display text, carried here so a settle can replace it
    /// without a new variant.
    ToolProgress {
        target: ToolTarget,
        metadata: DataValue,
        changes: Vec<FileDiff>,
        title: Option<String>,
    },
    /// The typed launch facts of a delegate call, sent once when its result
    /// settles. Replaces the call's launch facts; `None` clears them.
    /// Backends without a typed source never send it.
    ToolDelegate {
        target: ToolTarget,
        delegate: DelegateLaunch,
    },
    /// Output from a running tool. Its terminal result supplies canonical output.
    ToolOutputDelta {
        target: ToolTarget,
        delta: String,
    },
    /// `summary` is the server's one-line result text. `None` keeps the summary
    /// the tool already has, so a backend without one passes `None`.
    ToolSucceeded {
        target: ToolTarget,
        content: Vec<ToolContent>,
        executed: bool,
        summary: Option<String>,
    },
    /// `summary` follows the same rule as `ToolSucceeded`.
    ToolFailed {
        target: ToolTarget,
        error: ContentError,
        content: Vec<ToolContent>,
        executed: bool,
        summary: Option<String>,
    },
    /// Replaces, wholesale, the calls made inside the target call.
    ToolChildrenReplaced {
        target: ToolTarget,
        children: Vec<ToolCall>,
    },
    Diagnostic(Diagnostic),
}

/// Deduplication identity remains separate from domain revisions and read tickets.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ConversationEvent {
    native_event: Option<NativeEventId>,
    change: ConversationChange,
}

impl ConversationChange {
    /// The transcript entry this change edits, where it names one. Tool
    /// lifecycle changes address their entry through the message instead.
    #[must_use]
    pub fn item(&self) -> Option<&ItemId> {
        match self {
            Self::EntryStarted(entry) | Self::EntryReplaced(entry) => Some(entry.item()),
            Self::EntryRemoved(id) => Some(id),
            Self::TextStarted { target, .. }
            | Self::TextDelta { target, .. }
            | Self::TextFinalized { target, .. } => Some(&target.item),
            _ => None,
        }
    }

    pub(crate) fn session(&self) -> Option<&SessionKey> {
        match self {
            Self::EntryStarted(entry) | Self::EntryReplaced(entry) => Some(entry.item().session()),
            Self::EntryRemoved(id) => Some(id.session()),
            Self::TextStarted { target, .. }
            | Self::TextDelta { target, .. }
            | Self::TextFinalized { target, .. } => Some(target.item.session()),
            Self::ToolInputStarted { target, .. }
            | Self::ToolInputDelta { target, .. }
            | Self::ToolInputFinalized { target, .. }
            | Self::ToolCalled { target, .. }
            | Self::ToolProgress { target, .. }
            | Self::ToolDelegate { target, .. }
            | Self::ToolOutputDelta { target, .. }
            | Self::ToolSucceeded { target, .. }
            | Self::ToolFailed { target, .. }
            | Self::ToolChildrenReplaced { target, .. } => Some(target.message.session()),
            Self::Diagnostic(_) => None,
        }
    }
}

impl ConversationEvent {
    /// Reject mismatched deduplication and target identities.
    ///
    /// # Errors
    ///
    /// Returns [`ForeignEvent`] when the native event belongs to a different
    /// session than the change.
    pub fn new(
        native_event: Option<NativeEventId>,
        change: ConversationChange,
    ) -> Result<Self, ForeignEvent> {
        if let (Some(event), Some(session)) = (&native_event, change.session()) {
            if event.session() != session {
                return Err(ForeignEvent);
            }
        }
        Ok(Self {
            native_event,
            change,
        })
    }

    #[must_use]
    pub const fn native_event(&self) -> Option<&NativeEventId> {
        self.native_event.as_ref()
    }

    #[must_use]
    pub const fn change(&self) -> &ConversationChange {
        &self.change
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForeignEvent;
impl std::fmt::Display for ForeignEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("event belongs to another session")
    }
}
impl std::error::Error for ForeignEvent {}

impl<'de> Deserialize<'de> for ConversationEvent {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Fields {
            native_event: Option<NativeEventId>,
            change: ConversationChange,
        }
        let fields = Fields::deserialize(deserializer)?;
        Self::new(fields.native_event, fields.change).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::*;

    fn session() -> SessionKey {
        SessionKey::new(ServerId::new(), SessionId::try_new("same").unwrap())
    }

    #[test]
    fn old_compaction_record_decodes_with_default_new_fields() {
        let saved = serde_json::json!({
            "Compaction": {
                "status": "Completed",
                "reason": "Manual",
                "summary": null,
                "error": null,
                "cost": null,
                "usage": null,
                "extra": {}
            }
        });
        let content: EntryContent = serde_json::from_value(saved).unwrap();
        let EntryContent::Compaction(compaction) = content else {
            panic!("expected a compaction entry");
        };
        assert_eq!(compaction.tokens_before, None);
        assert_eq!(compaction.tokens_after, None);
        assert_eq!(compaction.restored, CompactionRestored::default());
        assert!(!compaction.interrupted);
    }

    #[test]
    fn boxed_compaction_preserves_existing_serialized_shape() {
        let saved = serde_json::json!({
            "Compaction": {
                "status": "Completed",
                "reason": "Manual",
                "summary": "summary",
                "error": null,
                "cost": null,
                "usage": null,
                "extra": {}
            }
        });
        let content: EntryContent = serde_json::from_value(saved.clone()).unwrap();
        assert!(
            matches!(&content, EntryContent::Compaction(value) if value.summary.as_deref() == Some("summary"))
        );
        assert_eq!(serde_json::to_value(content).unwrap(), saved);
        assert!(
            std::mem::size_of::<EntryContent>() < std::mem::size_of::<CompactionContent>(),
            "ordinary entries should not reserve space for a full compaction"
        );
    }

    #[test]
    fn entry_preserves_order_and_rejects_cross_session_message() {
        let first = session();
        let item = ItemId::try_new(first.clone(), None, "native").unwrap();
        let message = MessageId::try_new(first, "message").unwrap();
        let content = EntryContent::Assistant(Box::new(AssistantContent {
            part_ids: Vec::new(),
            agent: None,
            model: None,
            parts: vec![
                ContentPart::Reasoning {
                    text: "why".into(),
                    created: Some(1.5),
                    completed: None,
                },
                ContentPart::Text("answer".into()),
            ],
            finish: None,
            raw_finish: None,
            error: None,
            cost: None,
            usage: None,
        }));
        let entry = ConversationEntry::new(
            item.clone(),
            Some(message),
            ConversationTime::default(),
            content.clone(),
        )
        .unwrap();
        let encoded = serde_json::to_string(&entry).unwrap();
        assert_eq!(
            serde_json::from_str::<ConversationEntry>(&encoded).unwrap(),
            entry
        );
        let other = MessageId::try_new(session(), "message").unwrap();
        assert!(ConversationEntry::new(
            item.clone(),
            Some(other.clone()),
            ConversationTime::default(),
            content.clone()
        )
        .is_err());
        let value = serde_json::json!({"item": item, "message": other, "time": ConversationTime::default(), "content": content});
        assert!(serde_json::from_value::<ConversationEntry>(value).is_err());
    }

    #[test]
    fn diagnostic_bounds_are_enforced_on_read_and_construction() {
        let oversized = "x".repeat(Diagnostic::MAX_FIELD_BYTES + 1);
        assert!(Diagnostic::new("future".into(), oversized.clone(), true).is_err());
        let raw = serde_json::json!({"kind":"future", "excerpt":oversized, "truncated":true});
        assert!(serde_json::from_value::<Diagnostic>(raw).is_err());
        let valid = Diagnostic::new("future".into(), "excerpt".into(), true).unwrap();
        assert_eq!(
            serde_json::from_str::<Diagnostic>(&serde_json::to_string(&valid).unwrap()).unwrap(),
            valid
        );
    }

    #[test]
    fn event_scope_is_checked_during_construction_and_deserialization() {
        let event_id = NativeEventId::try_new(session(), "event").unwrap();
        let item = ItemId::try_new(session(), None, "item").unwrap();
        let change = ConversationChange::EntryRemoved(item);
        assert!(ConversationEvent::new(Some(event_id.clone()), change.clone()).is_err());
        let raw = serde_json::json!({"native_event": event_id, "change": change});
        assert!(serde_json::from_value::<ConversationEvent>(raw).is_err());
    }

    fn tool_call(id: &str, children: Vec<ToolCall>) -> ToolCall {
        ToolCall {
            delegate: None,
            input_target: Default::default(),
            title: None,
            summary: None,
            kind: ToolKind::Code,
            id: id.into(),
            name: "execute".into(),
            executed: true,
            state: ToolState::Running {
                input: DataValue::Null,
                metadata: DataValue::Null,
                output: None,
            },
            time: ConversationTime::default(),
            children,
            changes: Vec::new(),
        }
    }

    #[test]
    fn tool_call_without_children_deserializes_and_nested_order_round_trips() {
        let raw = serde_json::json!({
            "id": "parent",
            "name": "execute",
            "executed": true,
            "state": {"Running": {"input": "Null", "metadata": "Null"}},
            "time": {
                "created": null,
                "first_token": null,
                "streamed": null,
                "completed": null,
                "ran": null
            }
        });
        let loaded: ToolCall = serde_json::from_value(raw).unwrap();
        assert!(loaded.children.is_empty());

        let nested = tool_call(
            "parent",
            vec![
                tool_call("first", Vec::new()),
                tool_call("second", vec![tool_call("grandchild", Vec::new())]),
            ],
        );
        let encoded = serde_json::to_string(&nested).unwrap();
        let decoded: ToolCall = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, nested);
        let ids: Vec<&str> = decoded
            .children
            .iter()
            .map(|child| child.id.as_str())
            .collect();
        assert_eq!(ids, ["first", "second"]);
        assert_eq!(decoded.children[1].children[0].id, "grandchild");
    }

    #[test]
    fn non_finite_float_is_rejected_on_serialize() {
        // Regression for OC-13#10: NaN must not silently become Null.
        assert!(serde_json::to_string(&DataValue::Float(f64::NAN)).is_err());
        assert!(serde_json::to_string(&DataValue::Float(f64::INFINITY)).is_err());
        assert!(serde_json::to_string(&DataValue::Float(1.25))
            .expect("finite")
            .contains("1.25"));
    }

    #[test]
    fn tool_target_rejects_invalid_native_ids() {
        // Regression for OC-13#11.
        let key = session();
        let message = MessageId::try_new(key.clone(), "msg").expect("message");
        let item = ItemId::from_message(&message);
        for native in ["", "bad\tid", "x\nbad"] {
            assert!(
                ToolTarget::new(item.clone(), message.clone(), native.to_owned()).is_err(),
                "{native:?}"
            );
        }
        assert!(ToolTarget::new(item.clone(), message.clone(), "x".repeat(513)).is_err());
        assert!(ToolTarget::new(item, message, "call-1".to_owned()).is_ok());
        let wire = serde_json::json!({
            "item": ItemId::try_new(key.clone(), None, "item").expect("item"),
            "message": MessageId::try_new(key, "msg").expect("message"),
            "native": ""
        });
        assert!(serde_json::from_value::<ToolTarget>(wire).is_err());
    }

    #[test]
    fn opaque_data_preserves_numeric_kinds_and_nested_values() {
        let value = DataValue::Sequence(vec![
            DataValue::Signed(-1),
            DataValue::Unsigned(u64::MAX),
            DataValue::Float(1.25),
            DataValue::Object(BTreeMap::from([("key".into(), DataValue::Boolean(true))])),
        ]);
        let encoded = serde_json::to_string(&value).unwrap();
        assert_eq!(serde_json::from_str::<DataValue>(&encoded).unwrap(), value);
    }

    #[test]
    fn part_ids_are_validated_and_opaque() {
        assert_eq!(
            PartId::try_new(""),
            Err(identity::IdentityError::Empty { kind: "part" })
        );
        assert!(PartId::try_new("bad\nid").is_err());
        assert!(PartId::try_new("x".repeat(513)).is_err());
        let id = PartId::try_new("prt_native:0/text").expect("valid part id");
        assert_eq!(id.as_str(), "prt_native:0/text");
    }

    #[test]
    fn part_target_keeps_its_part_identity_through_serialization() {
        let shared = session();
        let item = ItemId::try_new(shared.clone(), None, "msg_1").expect("valid item");
        let message = MessageId::try_new(shared, "msg_1").expect("valid message");
        let target = PartTarget::new(
            item,
            Some(message),
            PartId::try_new("prt_a").expect("valid part id"),
            3,
        )
        .expect("same session");
        let encoded = serde_json::to_value(&target).expect("serializes");
        let decoded: PartTarget = serde_json::from_value(encoded.clone()).expect("round trips");
        assert_eq!(decoded.part().as_str(), "prt_a");
        assert_eq!(decoded.ordinal(), 3);
        let mut without_part = encoded;
        without_part.as_object_mut().expect("object").remove("part");
        assert!(serde_json::from_value::<PartTarget>(without_part).is_err());
    }

    fn assistant_entry(part_ids: Vec<PartId>) -> ConversationEntry {
        let shared = session();
        let item = ItemId::try_new(shared.clone(), None, "msg_1").expect("valid item");
        let message = MessageId::try_new(shared, "msg_1").expect("valid message");
        let content = AssistantContent {
            agent: None,
            model: None,
            parts: vec![
                ContentPart::Text("a".to_owned()),
                ContentPart::Text("b".to_owned()),
            ],
            finish: None,
            raw_finish: None,
            error: None,
            cost: None,
            usage: None,
            part_ids,
        };
        ConversationEntry::new(
            item,
            Some(message),
            ConversationTime::default(),
            EntryContent::Assistant(Box::new(content)),
        )
        .expect("same session")
    }

    #[test]
    fn committed_part_ids_round_trip_and_old_data_loads_without_them() {
        let ids = vec![
            PartId::try_new("msg_1/text/0").expect("valid part id"),
            PartId::try_new("msg_1/text/1").expect("valid part id"),
        ];
        let entry = assistant_entry(ids);
        let value = serde_json::to_value(&entry).expect("serializes");
        let decoded: ConversationEntry = serde_json::from_value(value.clone()).expect("decodes");
        assert_eq!(decoded, entry);

        let without = assistant_entry(Vec::new());
        let mut old = serde_json::to_value(&without).expect("serializes");
        assert!(
            old["content"]["Assistant"].get("part_ids").is_none(),
            "an empty list is not written, so old readers see the same shape"
        );
        old["content"]["Assistant"]["part_ids"] = serde_json::json!(["msg_1/text/0"]);
        assert!(serde_json::from_value::<ConversationEntry>(old.clone()).is_err());
        old["content"]["Assistant"]
            .as_object_mut()
            .expect("object")
            .remove("part_ids");
        let loaded: ConversationEntry = serde_json::from_value(old).expect("old data loads");
        assert!(matches!(
            loaded.content,
            EntryContent::Assistant(content) if content.part_ids.is_empty()
        ));
    }
}

#[cfg(test)]
mod input_target_tests {
    use std::collections::BTreeMap;

    use super::DataValue;
    use super::ToolInputTarget;
    use super::ToolState;

    fn text(value: &str) -> DataValue {
        DataValue::Text(value.to_owned())
    }

    #[test]
    fn reads_only_text_presentation_keys() {
        let mut values = BTreeMap::new();
        values.insert("filePath".to_owned(), text("src/lib.rs"));
        values.insert("command".to_owned(), DataValue::Signed(7));
        values.insert("pattern".to_owned(), text("needle"));
        values.insert("unrelated".to_owned(), text("kept out"));
        let target = ToolInputTarget::from_input(&DataValue::Object(values));
        assert_eq!(target.file_path.as_deref(), Some("src/lib.rs"));
        assert_eq!(target.pattern.as_deref(), Some("needle"));
        assert_eq!(target.command, None, "non-text values stay unset");
        assert_eq!(target.path, None);
    }

    #[test]
    fn a_streaming_state_has_no_settled_target() {
        let state = ToolState::Streaming {
            input: "{\"command\":\"x\"}".to_owned(),
        };
        assert_eq!(
            ToolInputTarget::from_state(&state),
            ToolInputTarget::default()
        );
    }
}
