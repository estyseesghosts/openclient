use harness_api::AgentInfo;
use harness_api::BackendError;
use harness_api::CommandInfo;
use harness_api::Delivery;
use harness_api::FileDiff;
use harness_api::InboxUser;
use harness_api::ModelInfo;
use harness_api::PermissionRequest;
use harness_api::ServerEvent;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::MessageId;
use identity::SessionKey;
use tokio::sync::oneshot;

use super::client_queue;
use super::compaction;
use super::connection::Connected;
use super::history::MessagePageRead;
use super::listing::ChildListing;
use super::listing::SessionListing;
use super::requests::RequestId;
use crate::commands::ChildrenOutcome;
use crate::commands::CommandOutcome;
use crate::commands::CreateSessionOutcome;
use crate::commands::DiffOutcome;
use crate::commands::HistoryOutcome;
use crate::commands::InboxMutationOutcome;
use crate::commands::InboxOutcome;
use crate::commands::InspectionOutcome;
use crate::commands::InteractionReplyOutcome;
use crate::commands::SessionMutationOutcome;
use crate::commands::ShellOutputOutcome;
use crate::commands::SubmissionId;
use crate::commands::SubmissionOutcome;
use ::interactions::FormKey;
use ::interactions::PermissionKey;

pub(super) enum Input {
    Event {
        epoch: ConnectionEpoch,
        event: Box<ServerEvent>,
    },
    PumpError {
        epoch: ConnectionEpoch,
        error: BackendError,
    },
    StreamEnded {
        epoch: ConnectionEpoch,
    },
    Reconnect,
}

impl Completion {
    /// Whether this result is a replaceable advisory update rather than an
    /// operation acknowledgement.
    ///
    /// Advisory completions use a separate bounded queue so a burst of history
    /// or shell-output results can apply backpressure to itself without ever
    /// delaying a prompt, mutation or permission reply.
    pub(super) fn is_advisory(&self) -> bool {
        matches!(
            self,
            Self::HistoryTail { .. }
                | Self::StaleMessage { .. }
                | Self::Sessions { .. }
                | Self::Models { .. }
                | Self::Agents { .. }
                | Self::CommandsCatalog { .. }
                | Self::ShellOutput { .. }
                | Self::Pending { .. }
                | Self::Interrupt { .. }
        )
    }
}

/// Session mutation the completion must classify.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum SessionMutationKind {
    Rename,
    Archive,
    Delete,
    Fork,
    Move,
    RevertHistory,
    Import,
}

/// A network result returned to the actor from a tracked task.
///
/// The actor is the only owner of canonical state; tasks never mutate it.
/// Every completion carries the epoch (and session where relevant) it was
/// issued under, so a late reply cannot apply to a replacement connection or
/// another conversation.
pub(super) enum Completion {
    /// One connection attempt finished off the actor loop.
    Connected {
        epoch: ConnectionEpoch,
        result: Result<Connected, BackendError>,
    },
    /// One storage cache-sequence read finished off the actor loop.
    CacheSequence {
        epoch: ConnectionEpoch,
        session: SessionKey,
        generation: identity::ViewGeneration,
        seed: u64,
        result: Result<u64, String>,
    },
    /// The reconciliation read after an uncertain revert step.
    RevertReread {
        epoch: ConnectionEpoch,
        session: SessionKey,
        completion: oneshot::Sender<crate::commands::RevertOutcome>,
        outcome: crate::commands::RevertOutcome,
        result: Result<Option<harness_api::RevertState>, BackendError>,
    },
    Service {
        epoch: ConnectionEpoch,
        operation: harness_api::ServiceOperation,
        completion: oneshot::Sender<crate::commands::CommandOutcome>,
        result: Result<(), BackendError>,
    },
    UsageLimits {
        completion: oneshot::Sender<Result<Option<harness_api::UsageReport>, String>>,
        result: Result<Option<harness_api::UsageReport>, BackendError>,
    },
    PermissionPolicy {
        completion: oneshot::Sender<Result<harness_api::PermissionPolicy, String>>,
        result: Result<harness_api::PermissionPolicy, BackendError>,
    },
    Queue {
        session: SessionKey,
        done: Box<client_queue::QueueDone>,
    },
    HistoryTail {
        epoch: ConnectionEpoch,
        binding: BindingRevision,
        session: SessionKey,
        generation: identity::ViewGeneration,
        ticket: conversations::SnapshotTicket,
        result: Result<MessagePageRead, BackendError>,
    },
    HistoryRetry {
        epoch: ConnectionEpoch,
        binding: BindingRevision,
        session: SessionKey,
        generation: identity::ViewGeneration,
        attempt: u8,
    },
    HistoryOlderRetry {
        epoch: ConnectionEpoch,
        binding: BindingRevision,
        session: SessionKey,
        generation: identity::ViewGeneration,
        cursor: String,
        attempt: u8,
    },
    HistoryOlder {
        epoch: ConnectionEpoch,
        binding: BindingRevision,
        session: SessionKey,
        generation: identity::ViewGeneration,
        cursor: String,
        ticket: conversations::SnapshotTicket,
        completion: Option<oneshot::Sender<HistoryOutcome>>,
        result: Result<MessagePageRead, BackendError>,
    },
    DeliveredMessage {
        epoch: ConnectionEpoch,
        session: SessionKey,
        message: MessageId,
        after: Option<harness_api::ItemId>,
        ticket: conversations::SnapshotTicket,
        result: Result<harness_api::HistoryRecord, BackendError>,
    },
    /// One stale message was read on its own to fold into a resident view.
    StaleMessage {
        epoch: ConnectionEpoch,
        binding: BindingRevision,
        session: SessionKey,
        generation: identity::ViewGeneration,
        message: MessageId,
        ticket: conversations::SnapshotTicket,
        result: Result<harness_api::HistoryRecord, BackendError>,
    },
    Prompt {
        epoch: ConnectionEpoch,
        /// The session the prompt was addressed to. An error carries no inbox
        /// object, so this is the only record of which session to reconcile.
        session: SessionKey,
        submission: SubmissionId,
        completion: oneshot::Sender<SubmissionOutcome>,
        result: Result<InboxUser, BackendError>,
    },
    /// One read receipt and its authoritative acknowledgement.
    MarkViewed {
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<crate::commands::MarkViewedOutcome>,
        result: Result<(), BackendError>,
    },
    /// One job-cancel request and its authoritative acknowledgement.
    CancelJob {
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<crate::commands::JobCancelOutcome>,
        result: Result<(), BackendError>,
    },
    /// A transient side question answered by the server.
    SideQuestion {
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<crate::commands::SideQuestionOutcome>,
        result: Result<harness_api::Generated, BackendError>,
    },
    /// Background call triggered after an admitted steer.
    SteerBackground {
        epoch: ConnectionEpoch,
        result: Result<(), BackendError>,
    },
    Interrupt {
        epoch: ConnectionEpoch,
        session: SessionKey,
        result: Result<bool, BackendError>,
    },
    PermissionReply {
        epoch: ConnectionEpoch,
        key: PermissionKey,
        /// Instance generation the answer was reserved against.
        generation: u64,
        result: Result<(), BackendError>,
        /// Typed outcome back to the caller.
        completion: oneshot::Sender<InteractionReplyOutcome>,
    },
    FormReply {
        epoch: ConnectionEpoch,
        key: FormKey,
        /// Instance generation the answer was reserved against.
        generation: u64,
        result: Result<(), BackendError>,
        /// Typed outcome back to the caller.
        completion: oneshot::Sender<InteractionReplyOutcome>,
    },
    Pending {
        epoch: ConnectionEpoch,
        session: SessionKey,
        /// The session's read ticket; a newer read supersedes this one.
        ticket: u64,
        /// The session's pending-input changes seen when the lists were
        /// requested.
        observed_changes: u64,
        permissions: Result<Vec<PermissionRequest>, BackendError>,
        forms: Result<Vec<harness_api::FormInfo>, BackendError>,
    },
    LocationForms {
        epoch: ConnectionEpoch,
        directory: identity::LocationKey,
        /// Live interaction changes seen when the list was requested.
        observed_changes: u64,
        result: Result<Vec<harness_api::FormInfo>, BackendError>,
    },
    LocationFormReply {
        epoch: ConnectionEpoch,
        key: ::interactions::LocationFormKey,
        generation: u64,
        result: Result<(), BackendError>,
        completion: oneshot::Sender<InteractionReplyOutcome>,
    },
    LocationFormCancel {
        epoch: ConnectionEpoch,
        key: ::interactions::LocationFormKey,
        generation: u64,
        result: Result<(), BackendError>,
        completion: oneshot::Sender<InteractionReplyOutcome>,
    },
    FormCancel {
        epoch: ConnectionEpoch,
        key: ::interactions::FormKey,
        generation: u64,
        result: Result<(), BackendError>,
        completion: oneshot::Sender<InteractionReplyOutcome>,
    },
    McpCatalog {
        epoch: ConnectionEpoch,
        location: String,
        result: Result<Vec<harness_api::McpServerInfo>, BackendError>,
    },
    SkillsCatalog {
        epoch: ConnectionEpoch,
        location: String,
        result: Result<Vec<harness_api::SkillSummary>, BackendError>,
    },
    McpResources {
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<Result<harness_api::McpResourceCatalog, String>>,
        result: Result<harness_api::McpResourceCatalog, BackendError>,
    },
    McpMutation {
        epoch: ConnectionEpoch,
        location: String,
        server: String,
        completion: oneshot::Sender<crate::commands::CommandOutcome>,
        result: Result<(), BackendError>,
    },
    SkillFile {
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<Result<harness_api::FsFileContent, String>>,
        result: Result<harness_api::FsFileContent, BackendError>,
    },
    SkillActivation {
        epoch: ConnectionEpoch,
        location: String,
        completion: oneshot::Sender<crate::commands::CommandOutcome>,
        result: Result<(), BackendError>,
    },
    SkillWrite {
        epoch: ConnectionEpoch,
        location: String,
        /// The skill or roots the write named, for a rejection message.
        subject: String,
        completion: oneshot::Sender<crate::commands::SkillWriteOutcome>,
        result: Result<Option<harness_api::SkillConfigOutcome>, BackendError>,
    },
    Sessions {
        epoch: ConnectionEpoch,
        /// Catalog generation when the list request began. Local observations
        /// newer than this survive the response.
        started_generation: u64,
        result: Result<SessionListing, BackendError>,
    },
    CreateSession {
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<CreateSessionOutcome>,
        result: Result<harness_api::SessionRecord, BackendError>,
    },
    Models {
        epoch: ConnectionEpoch,
        location: String,
        result: Result<Vec<ModelInfo>, BackendError>,
    },
    Agents {
        epoch: ConnectionEpoch,
        location: String,
        result: Result<Vec<AgentInfo>, BackendError>,
    },
    CommandsCatalog {
        epoch: ConnectionEpoch,
        location: String,
        result: Result<Vec<CommandInfo>, BackendError>,
    },
    Background {
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<Result<(), String>>,
        result: Result<(), BackendError>,
    },
    Compact {
        request: RequestId,
        epoch: ConnectionEpoch,
        session: SessionKey,
        completion: oneshot::Sender<CommandOutcome>,
        result: Result<compaction::CompactionRequest, BackendError>,
    },
    CompactionEvidence {
        epoch: ConnectionEpoch,
        session: SessionKey,
        result: Result<compaction::CompactionEvidence, BackendError>,
    },
    Revert {
        request: RequestId,
        epoch: ConnectionEpoch,
        session: SessionKey,
        action: crate::commands::RevertAction,
        completion: oneshot::Sender<crate::commands::RevertOutcome>,
        result: Result<
            (
                Option<harness_api::RevertState>,
                Option<identity::SessionId>,
            ),
            BackendError,
        >,
    },
    RemoveShell {
        completion: oneshot::Sender<Result<(), String>>,
        result: Result<(), BackendError>,
    },
    DefaultModel {
        completion: oneshot::Sender<Result<Option<harness_api::ModelInfo>, String>>,
        result: Result<Option<harness_api::ModelInfo>, BackendError>,
    },
    Files {
        completion: oneshot::Sender<Result<Vec<harness_api::FsEntry>, String>>,
        result: Result<Vec<harness_api::FsEntry>, BackendError>,
    },
    /// One directory listed at a location.
    ListFiles {
        completion: oneshot::Sender<Result<Vec<harness_api::FsEntry>, String>>,
        result: Result<Vec<harness_api::FsEntry>, BackendError>,
    },
    /// One bounded file read at a location.
    ReadFile {
        completion: oneshot::Sender<Result<harness_api::FsFileContent, String>>,
        result: Result<harness_api::FsFileContent, BackendError>,
    },
    /// One session import document, read and parsed off the actor thread.
    ImportDocument {
        location: Option<identity::LocationKey>,
        completion: oneshot::Sender<crate::commands::SessionMutationOutcome>,
        result: Result<harness_api::SessionExportDocument, String>,
    },
    /// One form read by identity.
    FormGet {
        completion: oneshot::Sender<Result<harness_api::FormInfo, String>>,
        result: Result<harness_api::FormInfo, BackendError>,
    },
    JobsProbe {
        epoch: ConnectionEpoch,
        session: SessionKey,
    },
    Jobs {
        epoch: ConnectionEpoch,
        session: SessionKey,
        result: Result<Vec<harness_api::JobInfo>, BackendError>,
    },
    /// The server's running-session list, read at `started_generation`.
    RunningSessions {
        epoch: ConnectionEpoch,
        started_generation: u64,
        result: Result<Vec<identity::SessionId>, BackendError>,
    },
    /// Every background job of the server.
    AllJobs {
        epoch: ConnectionEpoch,
        result: Result<Vec<harness_api::JobInfo>, BackendError>,
    },
    Shell {
        epoch: ConnectionEpoch,
        session: SessionKey,
        completion: oneshot::Sender<CommandOutcome>,
        result: Result<(), BackendError>,
    },
    Goal {
        epoch: ConnectionEpoch,
        binding: BindingRevision,
        session: SessionKey,
        ticket: u64,
        result: Result<Option<harness_api::NativeGoal>, BackendError>,
    },
    NativeGoalMutation {
        target: identity::OperationTarget,
        ticket: u64,
        completion: oneshot::Sender<CommandOutcome>,
        result: Result<Option<harness_api::NativeGoal>, BackendError>,
    },
    CommandRun {
        /// Set for the native goal command, whose effect is then re-read.
        goal_session: Option<SessionKey>,
        feature: harness_api::Feature,
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<CommandOutcome>,
        result: Result<(), BackendError>,
    },
    SwitchAgent {
        epoch: ConnectionEpoch,
        session: SessionKey,
        agent: String,
        completion: oneshot::Sender<Result<(), String>>,
        result: Result<(), BackendError>,
    },
    SessionAction {
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<Result<(), String>>,
        result: Result<(), BackendError>,
    },
    SwitchModel {
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<Result<(), String>>,
        result: Result<(), BackendError>,
    },
    InboxLoad {
        epoch: ConnectionEpoch,
        session: SessionKey,
        /// Ticket that uniquely identifies this read.
        ticket: u64,
        completion: oneshot::Sender<InboxOutcome>,
        result: Result<Vec<InboxUser>, BackendError>,
    },
    InboxMutation {
        epoch: ConnectionEpoch,
        session: SessionKey,
        inbox_id: MessageId,
        delivery: Option<Delivery>,
        completion: oneshot::Sender<InboxMutationOutcome>,
        result: Result<(), BackendError>,
    },
    SessionDiff {
        epoch: ConnectionEpoch,
        session: SessionKey,
        from: Option<MessageId>,
        to: Option<MessageId>,
        context: Option<u32>,
        completion: oneshot::Sender<DiffOutcome>,
        result: Result<Vec<FileDiff>, BackendError>,
    },
    ShellOutput {
        epoch: ConnectionEpoch,
        key: (SessionKey, String),
        completion: Option<oneshot::Sender<ShellOutputOutcome>>,
        /// `cursor` the request started from, used to detect a stalled poll.
        cursor: u64,
        result: Result<harness_api::ShellOutput, BackendError>,
    },
    Inspection {
        epoch: ConnectionEpoch,
        item: projection::TranscriptItemId,
        completion: oneshot::Sender<InspectionOutcome>,
        result: Result<harness_api::ShellOutput, BackendError>,
    },
    Export {
        completion: oneshot::Sender<crate::export::ExportOutcome>,
        result: crate::export::ExportOutcome,
    },
    Children {
        target: Option<identity::OperationTarget>,
        parent: SessionKey,
        epoch: ConnectionEpoch,
        started_generation: u64,
        completion: oneshot::Sender<ChildrenOutcome>,
        result: Result<ChildListing, BackendError>,
    },
    ParentLookup {
        epoch: ConnectionEpoch,
        completion: oneshot::Sender<crate::commands::ParentLookup>,
        result: Result<harness_api::SessionRecord, BackendError>,
    },
    InterruptChild {
        completion: oneshot::Sender<Result<(), String>>,
        result: Result<bool, BackendError>,
    },
    SessionMutation {
        epoch: ConnectionEpoch,
        session: SessionKey,
        kind: SessionMutationKind,
        completion: oneshot::Sender<SessionMutationOutcome>,
        result: Box<Result<Option<harness_api::SessionRecord>, BackendError>>,
    },
    /// Aggregate session activity for one range.
    SessionStats {
        completion: oneshot::Sender<Result<harness_api::SessionStats, String>>,
        result: Result<harness_api::SessionStats, BackendError>,
    },
    /// One opened session log source.
    SessionLog {
        completion: oneshot::Sender<Result<crate::commands::SessionLogHandle, String>>,
        result: Result<Box<dyn harness_api::SessionLogSource>, BackendError>,
    },
    /// The permission ruleset applied at one location.
    PermissionRules {
        completion: oneshot::Sender<Result<harness_api::PermissionRuleset, String>>,
        result: Result<harness_api::PermissionRuleset, BackendError>,
    },
    /// One VCS read at a location.
    VcsRead {
        completion: oneshot::Sender<Result<crate::commands::VcsReadOutcome, String>>,
        result: Result<crate::commands::VcsReadOutcome, BackendError>,
    },
    /// The shells listed at one location.
    ListShells {
        completion: oneshot::Sender<Result<Vec<harness_api::ShellRecord>, String>>,
        result: Result<Vec<harness_api::ShellRecord>, BackendError>,
    },
    /// One shell record read at a location.
    ReadShell {
        completion: oneshot::Sender<Result<harness_api::ShellRecord, String>>,
        result: Result<harness_api::ShellRecord, BackendError>,
    },
    /// A cache flush settled off the actor thread.
    FlushCache {
        session: SessionKey,
        result: Result<(), String>,
    },
    /// A session-cache offer settled off the actor thread.
    CacheSessions { diagnostic: Option<String> },
}
