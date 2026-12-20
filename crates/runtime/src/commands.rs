//! Commands accepted by a server supervisor.

use harness_api::Delivery;
use harness_api::FormAnswer;
use harness_api::InboxUser;
use harness_api::ModelRef;
use harness_api::PermissionReply;
use harness_api::PromptAgentAttachment;
use harness_api::PromptDraft;
use harness_api::PromptFileAttachment;
use harness_api::SessionFilter;
use identity::MessageId;
use identity::OperationTarget;
use identity::SessionKey;
use interactions::FormKey;
use interactions::PermissionKey;
use std::path::PathBuf;
use tokio::sync::oneshot;

use crate::export::ExportFormat;
use crate::export::ExportOutcome;
use crate::import::SessionImportSource;

/// Identity of one prompt submission attempt.
///
/// The desktop uses it to ignore a completion that arrives after the reader
/// has moved to another session or started a newer submission.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct SubmissionId(u64);

impl SubmissionId {
    /// Builds an identifier from the supervisor's monotonic counter.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Raw counter value, for logs and tests.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl std::fmt::Display for SubmissionId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "submission-{}", self.0)
    }
}

/// What the server proved about a prompt submission.
///
/// A channel send is not admission. `Accepted` means OpenCode returned a
/// durable inbox record, which is carried so presentation can show the reader
/// their own prompt immediately. `NotAdmitted` means the request provably never
/// took effect. `Unknown` means the outcome cannot be decided locally and the
/// caller must reconcile against authoritative state instead of resending.
#[derive(Clone, Debug, PartialEq)]
pub enum SubmissionOutcome {
    /// The server accepted the prompt and returned its durable inbox record.
    Accepted {
        /// Attempt identity.
        submission: SubmissionId,
        /// Server-owned inbox item, including its authoritative identity.
        inbox: InboxUser,
    },
    /// The request provably did not reach a durable inbox.
    NotAdmitted {
        /// Attempt identity.
        submission: SubmissionId,
        /// Why the prompt was not admitted.
        reason: String,
    },
    /// The request may or may not have been admitted.
    Unknown {
        /// Attempt identity.
        submission: SubmissionId,
        /// Diagnostic, safe to display.
        reason: String,
    },
}

impl SubmissionOutcome {
    /// Attempt identity, whatever the outcome.
    #[must_use]
    pub const fn submission(&self) -> SubmissionId {
        match self {
            Self::Accepted { submission, .. }
            | Self::NotAdmitted { submission, .. }
            | Self::Unknown { submission, .. } => *submission,
        }
    }

    /// The accepted inbox record, when admission was proved.
    #[must_use]
    pub fn accepted_inbox(&self) -> Option<&InboxUser> {
        match self {
            Self::Accepted { inbox, .. } => Some(inbox),
            Self::NotAdmitted { .. } | Self::Unknown { .. } => None,
        }
    }

    /// Whether the draft may be discarded.
    #[must_use]
    pub const fn is_accepted(&self) -> bool {
        matches!(self, Self::Accepted { .. })
    }
}

/// What the server proved about one read-receipt request.
///
/// A receipt names the idle transition the reader actually saw. It never
/// marks a newer idle state as read simply because an older view succeeded.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MarkViewedOutcome {
    /// The receipt was accepted for the named idle transition.
    Recorded,
    /// The session's connection or idle transition changed after the receipt
    /// was prepared.
    Stale,
    /// The request was refused before it could take effect.
    Rejected,
    /// The request may have reached the server, but the result was lost.
    Unknown,
}

/// What the server proved about one explicit job-cancel request.
///
/// A `204` means the request was accepted; a finished job may legitimately
/// no-op. This is never reported as a shell stop or a session interrupt.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JobCancelOutcome {
    /// The server accepted the cancel request.
    Accepted,
    /// The server refused the request before any effect.
    Rejected {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The request may have reached the server but the result was lost.
    Unknown {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The captured target or connection was no longer current.
    Stale {
        /// Safe diagnostic text.
        reason: String,
    },
}

/// What the server proved about one transient side question.
///
/// A successful answer is not a conversation message and never inserts one.
/// Its usage is authoritative for session accounting; a caller must reconcile
/// it with usage events instead of adding it twice.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq)]
pub enum SideQuestionOutcome {
    /// The server returned a transient answer.
    Answered {
        /// Ephemeral answer text.
        text: String,
        /// Token usage counted toward the session.
        tokens: harness_api::Usage,
        /// Cost in US dollars, when the harness reports one.
        cost: Option<f64>,
    },
    /// A local rule refused the request before dispatch.
    Refused {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The request may have reached the server, but its result was lost.
    Unknown {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The captured target or connection was no longer current.
    Stale {
        /// Safe diagnostic text.
        reason: String,
    },
}

/// What the server proved about one named-command run.
///
/// The wire operation is distinct from a prompt, but its local admission rules
/// are not: only `Succeeded` may dispose of the originating draft, and a lost
/// acknowledgement is `Unknown`, never a rejection. A `Stale` result means the
/// runtime refused the captured target before dispatch; nothing reached the
/// server.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CommandOutcome {
    /// The server accepted and completed the command request.
    Succeeded,
    /// The request provably did not take effect.
    Rejected {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The runtime refused the request before dispatch.
    NotAdmitted {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The local control queue was full; nothing reached the server.
    LocalOverload {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The request may have reached the server, but its result was lost.
    Unknown {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The captured target was no longer current, so nothing was sent.
    Stale {
        /// Safe diagnostic text.
        reason: String,
    },
}

impl CommandOutcome {
    /// Whether the server proved the command ran.
    #[must_use]
    pub const fn is_succeeded(&self) -> bool {
        matches!(self, Self::Succeeded)
    }

    /// Whether the outcome is indeterminate and authoritative reconciliation
    /// is required instead of a retry.
    #[must_use]
    pub const fn is_unknown(&self) -> bool {
        matches!(self, Self::Unknown { .. })
    }
}

/// What one skill configuration write settled as.
///
/// A write is a mutation: `Unknown` means it may have taken effect, so the
/// catalog is reconciled instead of resending it. `Applied` carries the
/// server's effective answer, which can differ from the request when a policy
/// overrides it.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SkillWriteOutcome {
    /// The server accepted the write.
    Applied {
        /// The server's answer for an enable write. `None` for a write that
        /// reports no state, such as replacing the extra roots.
        config: Option<harness_api::SkillConfigOutcome>,
    },
    /// The request provably did not take effect.
    Rejected {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The runtime refused the request before dispatch.
    NotAdmitted {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The local control queue was full; nothing reached the server.
    LocalOverload {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The request may have reached the server, but its result was lost.
    Unknown {
        /// Safe diagnostic text.
        reason: String,
    },
}

impl SkillWriteOutcome {
    /// Whether the outcome is indeterminate and authoritative reconciliation
    /// is required instead of a retry.
    #[must_use]
    pub const fn is_unknown(&self) -> bool {
        matches!(self, Self::Unknown { .. })
    }
}

/// What the server proved about one session creation.
///
/// A timeout is not a rejection: the session may exist without the client
/// having received its identity. `Unknown` therefore instructs the caller to
/// use the reconciled catalog rather than retry blindly.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CreateSessionOutcome {
    /// The server returned the new qualified session.
    Created {
        /// New session on the originating server.
        session: SessionKey,
    },
    /// The server refused creation.
    Rejected {
        /// Safe diagnostic text.
        reason: String,
    },
    /// Creation may have succeeded; the current catalog has been reconciled.
    Unknown {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The connection was replaced before the result could be known.
    Stale {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The local control queue was full; nothing reached the server.
    LocalOverload {
        /// Safe diagnostic text.
        reason: String,
    },
}

/// Result of loading one older history page.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HistoryOutcome {
    /// The page was merged.
    Loaded {
        /// Newly inserted messages (boundary duplicates are skipped).
        added: usize,
        /// Whether another older page exists.
        more: bool,
    },
    /// The server has no older page; the transcript already starts at the
    /// first message.
    Exhausted,
    /// No page could be loaded.
    Unavailable {
        /// Why the request was refused.
        reason: String,
    },
}

/// Admission of a request to refresh one resident session's history tail.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryRefreshOutcome {
    /// The read was scheduled, or a follow-up was requested for an existing read.
    /// Its result is published through the session view subscription.
    Scheduled,
    /// The target names another server.
    ForeignServer,
    /// The session is absent from this server's catalog.
    UnknownSession,
    /// The connection or session binding changed after the target was captured.
    StaleTarget,
    /// The server is offline.
    Offline,
    /// The session has no resident view; acquire a subscription first.
    NotResident,
}

/// Result of a full-content inspection request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum InspectionOutcome {
    /// Unbounded canonical text for the requested row.
    Content {
        /// The row the content belongs to.
        item: projection::TranscriptItemId,
        /// The server's bytes exactly, never annotated.
        text: String,
        /// How much of the source `text` holds.
        source: projection::copy::SourceCompleteness,
        /// Bytes the server retains for this source, when it reports them.
        retained_bytes: Option<u64>,
    },
    /// The row has no full-content contract or is no longer loaded.
    Unavailable {
        /// Why the request was refused.
        reason: String,
    },
}

/// Result of loading the active session's durable inbox.
#[derive(Clone, Debug, PartialEq)]
pub enum InboxOutcome {
    /// Authoritative not-yet-delivered user inputs, oldest first.
    Loaded {
        /// Server-reported items.
        items: Vec<InboxUser>,
    },
    /// A read for this exact connection and binding was already in flight.
    /// Nothing new was dispatched and no older result was presented as current.
    Loading,
    /// The inbox could not be read; the last published list stays visible.
    Unavailable {
        /// Why the request failed.
        reason: String,
    },
}

/// Result of changing or cancelling one inbox item.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum InboxMutationOutcome {
    /// The server accepted the mutation.
    Succeeded,
    /// The server rejected or the request never completed.
    Failed {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The request may have been applied, but its result was lost.
    Unknown {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The local control queue was full; nothing reached the server.
    LocalOverload {
        /// Safe diagnostic text.
        reason: String,
    },
}

/// Why an interaction reply could not be applied.
///
/// This is a semantic classification produced by the runtime from validation
/// and transport results. Presentation must never infer these states by
/// matching HTTP status codes or diagnostic strings.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InteractionReplyStale {
    /// The interaction is no longer pending (already settled or cancelled).
    NotFound,
    /// The cached interaction came from a replaced connection generation.
    StaleConnection,
    /// The target's epoch or binding no longer matched.
    StaleTarget,
    /// The interaction belongs to another server or session.
    WrongSession,
    /// A second answer was attempted before the first resolved.
    AlreadyAnswering,
    /// A newer instance replaced the request while the reply was in flight.
    Replaced,
}

/// What the server proved about one pending-interaction reply.
///
/// Both permission and form replies return this. The runtime remains the owner
/// of epoch/binding/request validation; presentation only disposes editor state
/// from this typed result or the authoritative pending-interaction snapshot.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum InteractionReplyOutcome {
    /// The server accepted the answer (or the request was already settled); the
    /// request is no longer actionable.
    Settled,
    /// The target, request or key was stale. A stale reply never closes or
    /// modifies a newer form that reused the same upstream identifier.
    Stale {
        /// Structured stale reason.
        reason: InteractionReplyStale,
    },
    /// The request could not be attempted because the server is unavailable.
    Unavailable {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The server rejected the answer with a safe structured reason.
    Rejected {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The reply may have reached the server, but its result was lost.
    Unknown {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The local urgent queue was full; nothing reached the server.
    LocalOverload {
        /// Safe diagnostic text.
        reason: String,
    },
}

/// Result of reading one shell output page.
#[derive(Clone, Debug, PartialEq)]
pub enum ShellOutputOutcome {
    /// One page of retained output at the requested byte cursor.
    Loaded {
        /// Server page, preserving `output`, `cursor`, `size` and `truncated`.
        output: harness_api::ShellOutput,
    },
    /// The page could not be read; nothing is fabricated locally.
    Unavailable {
        /// Safe diagnostic text.
        reason: String,
    },
}

/// Result of one server-reported session diff request.
#[derive(Clone, Debug, PartialEq)]
pub enum DiffOutcome {
    /// Changed files for the requested turn or range.
    Loaded {
        /// Server-reported files in server order.
        files: Vec<harness_api::FileDiff>,
    },
    /// The diff could not be read; nothing is fabricated locally.
    Unavailable {
        /// Safe diagnostic text.
        reason: String,
    },
}

/// Result of reading one session's parent link from the server.
///
/// Every answer that carries evidence names the connection it was read on, so
/// a cache can discard it when the connection is replaced.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParentLookup {
    /// The server returned the session.
    Found {
        /// Connection the read completed on.
        epoch: identity::ConnectionEpoch,
        /// The session's parent, or `None` for a root session.
        parent: Option<identity::SessionId>,
    },
    /// The server reported that the session does not exist.
    Missing {
        /// Connection the read completed on.
        epoch: identity::ConnectionEpoch,
    },
    /// The session belongs to another server.
    ForeignServer,
    /// No connection is available.
    Offline,
    /// The connection was replaced while the read was in flight.
    Replaced,
    /// The read failed; this is not evidence either way.
    Failed {
        /// Safe diagnostic text.
        reason: String,
    },
}

/// Result of listing one parent session's children.
#[derive(Clone, Debug, PartialEq)]
pub enum ChildrenOutcome {
    /// Authoritative child summaries.
    Loaded {
        /// Children in server order.
        children: Vec<crate::snapshot::SessionSummary>,
    },
    /// The list could not be read.
    Unavailable {
        /// Safe diagnostic text.
        reason: String,
    },
}

/// Result of a session lifecycle mutation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SessionMutationOutcome {
    /// The server accepted the mutation.
    Succeeded,
    /// A fork returned the new server-owned session.
    Forked {
        /// Qualified new session.
        session: SessionKey,
    },
    /// An import returned the new server-owned session.
    Imported {
        /// Qualified new session.
        session: SessionKey,
    },
    /// The mutation may have been applied but its result was lost.
    Unknown {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The server rejected or the request never took effect.
    Failed {
        /// Safe diagnostic text.
        reason: String,
    },
    /// The local control queue was full; nothing reached the server.
    LocalOverload {
        /// Safe diagnostic text.
        reason: String,
    },
}

/// One step of a revert.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RevertAction {
    /// Restore files to before this user message, reversibly.
    Stage {
        /// The user message.
        boundary: identity::MessageId,
        /// How the staged rewind will commit: whether it restores
        /// files or only forks the conversation. Recorded with the
        /// stage, so a plain commit after a reconnect keeps it.
        options: harness_api::RewindOptions,
    },
    /// Make the staged boundary permanent.
    Commit {
        /// The boundary the reader was shown.
        boundary: identity::MessageId,
        /// Explicit commit options, when the caller chooses them now:
        /// `force` overrides a conflict, and the files mode wins over
        /// the one recorded at stage time. `None` is a plain commit:
        /// the staged mode applies and conflicts are not forced.
        options: Option<harness_api::RewindOptions>,
    },
    /// Cancel the staged revert.
    Clear,
}

/// What one revert step settled as: its command outcome, and the session a
/// committed fork-checkpoint rewind created.
///
/// `forked` is set only when a commit forked the conversation. The source
/// session stays live under its own key, so the caller decides whether to
/// follow the fork.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RevertOutcome {
    /// The step's command outcome.
    pub command: CommandOutcome,
    /// The session the committed rewind forked, if any.
    pub forked: Option<SessionKey>,
    /// Files that blocked a rewind commit, in detection order.
    /// Empty unless the commit stopped on a conflict: the stage is
    /// kept, nothing was forked or restored, and the caller may
    /// retry the same commit with `force` instead of parsing the
    /// file names out of the outcome's reason.
    pub conflicts: Vec<String>,
}

impl RevertOutcome {
    /// A step that forked nothing and was blocked by no files.
    #[must_use]
    pub fn new(command: CommandOutcome) -> Self {
        Self {
            command,
            forked: None,
            conflicts: Vec::new(),
        }
    }
}

/// One request against a client-owned queue.
#[derive(Clone, Debug)]
pub enum QueueRequest {
    /// Load it.
    Read,
    /// Add a prompt. Acknowledged only once it is stored.
    Enqueue(harness_api::PromptDraft),
    /// Replace the text of an undispatched entry.
    Edit {
        /// Entry.
        id: u64,
        /// Revision being edited.
        revision: u64,
        /// New text.
        text: String,
    },
    /// Drop an entry that is not being sent.
    Remove {
        /// Entry.
        id: u64,
        /// Revision seen.
        revision: u64,
    },
    /// Cancels an undelivered selection, retaining acknowledged history.
    CancelPending { id: u64, revision: u64 },
    /// Reorder undispatched entries.
    Move {
        /// Entry.
        id: u64,
        /// Towards the front.
        earlier: bool,
    },
    /// Reorder only at the observed durable queue revision.
    MoveAtRevision {
        id: u64,
        queue_revision: u64,
        earlier: bool,
    },
    /// Let a stopped queue send again.
    Resume,
}

/// Result of recalling an entry from a client-owned queue.
#[derive(Debug)]
#[non_exhaustive]
pub enum QueueRecallOutcome {
    /// The draft and queue removal were committed together.
    Recalled(storage_redb::DraftRecord),
    /// The storage transaction refused the recall.
    Refused(storage_redb::QueueRefusal),
    /// The operation could not be completed locally.
    Unavailable(String),
}

/// One VCS read at a location.
#[derive(Clone, Debug, PartialEq)]
pub enum VcsReadRequest {
    /// Repository provider and branches.
    Info,
    /// Working-tree file status; an empty list is a clean repository.
    Status,
    /// The comparison base the harness chose, when it reports one.
    Base,
    /// Branch names, filtered and bounded by the server when asked.
    Branches {
        /// Server-side branch filter.
        search: Option<String>,
        /// Maximum branches the server returns.
        limit: Option<u32>,
    },
    /// A repository diff.
    Diff {
        /// What the diff compares.
        mode: harness_api::VcsMode,
        /// Branch or revision narrowing a branch comparison.
        base: Option<String>,
        /// Unchanged lines around each hunk.
        context: Option<u32>,
        /// How untracked entries are reported.
        untracked: Option<harness_api::VcsUntracked>,
    },
}

/// The answer to one VCS read.
#[derive(Clone, Debug, PartialEq)]
pub enum VcsReadOutcome {
    /// Repository provider and branches.
    Info(harness_api::VcsInfo),
    /// Working-tree file status.
    Status(Vec<harness_api::VcsStatus>),
    /// The comparison base, when the harness chose one.
    Base(Option<harness_api::VcsBase>),
    /// Branch names in server order.
    Branches(Vec<String>),
    /// Changed files in server order.
    Diff(Vec<harness_api::FileDiff>),
}

/// A pulled session log stream returned to its caller.
///
/// The owner drains the source, so a slow reader cannot block the server's
/// socket. Items arrive in server order; the stored log ending is `None`, a
/// clean end rather than an error.
pub struct SessionLogHandle {
    source: Box<dyn harness_api::SessionLogSource>,
}

impl SessionLogHandle {
    /// Wraps one backend log source.
    #[must_use]
    pub fn new(source: Box<dyn harness_api::SessionLogSource>) -> Self {
        Self { source }
    }

    /// Pulls the next item, or `None` once the stored log ends.
    pub async fn next(
        &mut self,
    ) -> Option<Result<harness_api::SessionLogItem, harness_api::BackendError>> {
        self.source.next().await
    }
}

impl std::fmt::Debug for SessionLogHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SessionLogHandle(..)")
    }
}

/// A UI-to-runtime command. Every conversation mutation carries a target
/// captured from the snapshot the user acted on.
#[derive(Debug)]
pub enum ServerCommand {
    /// Replace endpoint and credential, then reconnect under the same server.
    ReplaceConnection {
        /// New connection material from the local lifecycle manager.
        spec: crate::ConnectionSpec,
    },
    /// Ask the running backend service to re-read its configuration.
    ///
    /// This is not a reconnect: the connection and its generation stay the
    /// same. A backend without a documented reload route refuses instead of
    /// redialling.
    ReloadService {
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<CommandOutcome>,
    },
    /// Stop and start the backend service with the same configuration.
    ///
    /// Only a backend whose process this client owns can restart. An
    /// attached server refuses; reconnecting is a separate operation.
    RestartService {
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<CommandOutcome>,
    },
    /// Re-fetch the session list and pending interactions.
    Refresh {
        /// Filter applied to the session list. It replaces the filter of
        /// every later catalog refresh until another one is requested.
        filter: SessionFilter,
    },
    /// Open a session and fetch its authoritative page.
    OpenSession(SessionKey),
    /// Opt in to (or out of) bounded running-child activity facts for one
    /// parent session. While enabled, the supervisor keeps a lightweight
    /// subscription to each of the parent's children that has a running job
    /// (at most 8) and publishes their activity in
    /// `ServerSnapshot::child_activity`. Fire-and-forget: no reply is owed.
    WatchChildren {
        /// Parent session whose running children to watch.
        parent: SessionKey,
        /// Whether the watch is on.
        enabled: bool,
    },
    /// Subscribe to one resident session without changing the selected route.
    SubscribeSession {
        /// Qualified identity to acquire.
        session: SessionKey,
        /// The returned receiver owns a lease until all receivers are dropped.
        completion: oneshot::Sender<
            Result<
                tokio::sync::watch::Receiver<std::sync::Arc<crate::SessionViewSnapshot>>,
                crate::SessionViewError,
            >,
        >,
    },
    /// Create a session in one explicit project location.
    CreateSession {
        /// Agent to start with.
        agent: Option<String>,
        /// Connection generation that selected the server location.
        expected_connection: identity::ConnectionEpoch,
        /// Server location spelling.
        directory: identity::LocationKey,
        /// Optional model pin.
        model: Option<ModelRef>,
        /// Optional permission policy for the new session.
        policy: Option<harness_api::PermissionPolicy>,
        /// Presentation title; the server may replace it.
        title: Option<String>,
        /// Completion channel carrying the typed creation outcome; a dropped
        /// receiver is harmless.
        completion: oneshot::Sender<CreateSessionOutcome>,
    },
    /// Read or change the client-owned queue of a server without its own.
    Queue {
        /// Session whose queue this is.
        target: OperationTarget,
        /// What to do.
        request: QueueRequest,
        /// The queue after a committed change, or why nothing changed.
        completion: oneshot::Sender<Result<crate::ClientQueue, String>>,
    },
    /// Transfers an exact local queue entry into the captured reader's draft.
    RecallLocalQueue {
        /// Owning session and connection binding.
        target: OperationTarget,
        /// Draft scope for the reader and target session.
        draft_scope: String,
        /// Queue entry identity.
        id: u64,
        /// Captured entry revision.
        revision: u64,
        /// Durable result.
        completion: oneshot::Sender<QueueRecallOutcome>,
    },
    /// Read the account's usage limits at one location.
    UsageLimits {
        /// Location in the server's spelling.
        directory: String,
        /// The limits, or why they are unavailable.
        completion: oneshot::Sender<Result<Option<harness_api::UsageReport>, String>>,
    },
    /// Read the harness's effective permission policy at one location.
    PermissionPolicy {
        /// Location in the server's spelling.
        directory: String,
        /// The reported policy, or why it is unavailable.
        completion: oneshot::Sender<Result<harness_api::PermissionPolicy, String>>,
    },
    /// Drop later turns from a conversation. Files are not changed.
    RevertHistory {
        /// Session to revert.
        target: OperationTarget,
        /// First message to drop, with its whole turn.
        before: identity::MessageId,
        /// What the server did.
        completion: oneshot::Sender<SessionMutationOutcome>,
    },
    /// Durably admit a prompt and report what the server proved.
    SendPrompt {
        /// Target captured by the composer.
        target: OperationTarget,
        /// Draft to admit.
        draft: PromptDraft,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<SubmissionOutcome>,
    },
    /// Records that one idle transition was actually presented to a reader.
    MarkViewed {
        /// Target captured before dispatch.
        target: OperationTarget,
        /// The idle transition the reader saw.
        idle: f64,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<MarkViewedOutcome>,
    },
    /// Requests cancellation of one known background job.
    CancelJob {
        /// Target captured before dispatch.
        target: OperationTarget,
        /// Server-qualified job identity.
        job_id: String,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<JobCancelOutcome>,
    },
    /// Asks a transient side question without admitting a turn.
    SideQuestion {
        /// Target captured before the request was dispatched.
        target: OperationTarget,
        /// Question text, already trimmed by the caller.
        question: String,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<SideQuestionOutcome>,
    },
    /// Reads the server's default model at a location.
    DefaultModel {
        /// Location in the server's spelling.
        directory: String,
        /// Completion channel; `Ok(None)` when the server does not say,
        /// `Err` when the read failed.
        completion: oneshot::Sender<Result<Option<harness_api::ModelInfo>, String>>,
    },
    /// Searches the server's files under a location.
    FindFiles {
        /// Location in the server's spelling.
        directory: String,
        /// Fuzzy query.
        query: String,
        /// Completion channel.
        completion: oneshot::Sender<Result<Vec<harness_api::FsEntry>, String>>,
    },
    /// Lists one directory on the server.
    ///
    /// An empty list is a real answer: the directory has no entries. A
    /// harness that cannot list files refuses with its reason instead.
    ListFiles {
        /// Location in the server's spelling.
        directory: String,
        /// Path relative to the location, in the server's spelling.
        path: String,
        /// Completion channel.
        completion: oneshot::Sender<Result<Vec<harness_api::FsEntry>, String>>,
    },
    /// Reads one file on the server, bounded by `max_bytes`.
    ///
    /// An oversize file is an error, never a truncated read.
    ReadFile {
        /// Location in the server's spelling.
        directory: String,
        /// Path relative to the location, in the server's spelling.
        path: String,
        /// Most bytes to read.
        max_bytes: usize,
        /// Completion channel.
        completion: oneshot::Sender<Result<harness_api::FsFileContent, String>>,
    },
    /// Runs a shell command on the server.
    Shell {
        /// Target captured by the UI.
        target: OperationTarget,
        /// Command text without the leading `!`.
        command: String,
        /// Completion channel.
        completion: oneshot::Sender<CommandOutcome>,
    },
    /// Stages, commits or clears a revert.
    Revert {
        /// Target captured by the UI.
        target: OperationTarget,
        /// The step to perform.
        action: RevertAction,
        /// Completion channel.
        completion: oneshot::Sender<RevertOutcome>,
    },
    /// Queue a compaction of the targeted session.
    Compact {
        /// Target captured by the UI.
        target: OperationTarget,
        /// Completion channel. `Succeeded` means the request was accepted,
        /// not that compaction ran.
        completion: oneshot::Sender<CommandOutcome>,
    },
    /// Changes a native goal on the captured session.
    ChangeNativeGoal {
        target: OperationTarget,
        action: harness_api::NativeGoalAction,
        completion: oneshot::Sender<CommandOutcome>,
    },
    /// Starts a user-confirmed native review on the captured session.
    StartNativeReview {
        target: OperationTarget,
        changes: harness_api::NativeReviewTarget,
        completion: oneshot::Sender<CommandOutcome>,
    },
    /// Request interruption of the targeted execution.
    Interrupt {
        /// Target captured by the UI.
        target: OperationTarget,
    },
    /// Load one older page of the active conversation.
    LoadOlderHistory {
        /// Target captured by the UI.
        target: OperationTarget,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<HistoryOutcome>,
    },
    /// Request an authoritative tail read for one resident session.
    RefreshSessionHistory {
        /// Captured session binding and connection generation.
        target: OperationTarget,
        /// Acknowledges scheduling or a local refusal, not read completion.
        completion: oneshot::Sender<HistoryRefreshOutcome>,
    },
    /// Read the unbounded text for one tool or shell row.
    InspectItem {
        /// Target captured by the UI.
        target: OperationTarget,
        /// Stable qualified row identity.
        item: projection::TranscriptItemId,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<InspectionOutcome>,
    },
    /// Answer one permission.
    ReplyPermission {
        /// Qualified request.
        key: PermissionKey,
        /// Captured target.
        target: OperationTarget,
        /// Reply.
        reply: PermissionReply,
        /// Completion channel carrying the typed reply outcome; a dropped
        /// receiver is harmless.
        completion: oneshot::Sender<InteractionReplyOutcome>,
    },
    /// Answer one form.
    ReplyForm {
        /// Qualified form.
        key: FormKey,
        /// Captured target.
        target: OperationTarget,
        /// Validated answer.
        answer: FormAnswer,
        /// Completion channel carrying the typed reply outcome; a dropped
        /// receiver is harmless.
        completion: oneshot::Sender<InteractionReplyOutcome>,
    },
    /// Answer one form owned by a location.
    ReplyLocationForm {
        /// Qualified form.
        key: ::interactions::LocationFormKey,
        /// Captured target.
        target: identity::LocationTarget,
        /// Validated answer.
        answer: FormAnswer,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<InteractionReplyOutcome>,
    },
    /// Cancel one form owned by a location.
    CancelLocationForm {
        /// Qualified form.
        key: ::interactions::LocationFormKey,
        /// Captured target.
        target: identity::LocationTarget,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<InteractionReplyOutcome>,
    },
    /// Cancel one form owned by a session.
    CancelForm {
        /// Qualified form.
        key: FormKey,
        /// Captured target.
        target: OperationTarget,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<InteractionReplyOutcome>,
    },
    /// Read one form by identity.
    ///
    /// This is read only and never answers the form. A harness that cannot
    /// report one form by identity refuses with its reason.
    FormGet {
        /// Qualified form.
        key: FormKey,
        /// Completion channel; `Err` carries the failure reason.
        completion: oneshot::Sender<Result<harness_api::FormInfo, String>>,
    },
    /// Load the active session's durable inbox.
    LoadInbox {
        /// Target captured by the UI.
        target: OperationTarget,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<InboxOutcome>,
    },
    /// Change one inbox item's delivery mode.
    UpdateInboxDelivery {
        /// Target captured by the UI.
        target: OperationTarget,
        /// Inbox item identity.
        inbox_id: MessageId,
        /// New delivery mode.
        delivery: Delivery,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<InboxMutationOutcome>,
    },
    /// Cancel one undelivered inbox item.
    CancelInbox {
        /// Target captured by the UI.
        target: OperationTarget,
        /// Inbox item identity.
        inbox_id: MessageId,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<InboxMutationOutcome>,
    },
    /// Select the session's agent.
    SwitchAgent {
        /// Captured target.
        target: OperationTarget,
        /// Agent identifier from the server catalog.
        agent: String,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<Result<(), String>>,
    },
    /// Apply a typed session change the harness makes in place.
    SessionAction {
        /// Captured target.
        target: OperationTarget,
        /// The change to apply.
        action: SessionAction,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<Result<(), String>>,
    },
    /// Select the session's model and optional variant.
    SwitchModel {
        /// Captured target.
        target: OperationTarget,
        /// Server-advertised model reference.
        model: ModelRef,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<Result<(), String>>,
    },
    /// Read the server-reported diff for the open session.
    SessionDiff {
        /// Captured target.
        target: OperationTarget,
        /// User message that starts the range; `None` means the newest turn.
        from: Option<MessageId>,
        /// Later user message that ends the range.
        to: Option<MessageId>,
        /// Unchanged lines around each hunk.
        context: Option<u32>,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<DiffOutcome>,
    },
    /// Kill and remove one server-owned background shell. A running command
    /// ends as `killed`; an unknown shell is not an error.
    RemoveShell {
        /// Captured target; the supervisor resolves its location.
        target: OperationTarget,
        /// Server shell identifier.
        shell_id: String,
        /// Completion channel; `Err` carries the failure reason.
        completion: oneshot::Sender<Result<(), String>>,
    },
    /// Read one page of a server-owned shell's retained output.
    ReadShellOutput {
        /// Captured target; the supervisor resolves its location.
        target: OperationTarget,
        /// Server shell identifier, never bare across servers.
        shell_id: String,
        /// Absolute byte cursor; `None` starts at the beginning.
        cursor: Option<u64>,
        /// Maximum bytes to read.
        limit: Option<u64>,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<ShellOutputOutcome>,
    },
    /// Export the captured session to a local file.
    ExportSession {
        /// Captured target.
        target: OperationTarget,
        /// Local destination, never a server path.
        destination: PathBuf,
        /// Output format.
        format: ExportFormat,
        /// Whether reasoning text is included in Markdown.
        include_reasoning: bool,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<ExportOutcome>,
    },
    /// Reads aggregate session activity for one range.
    SessionStats {
        /// Range, project, time zone and tool detail to report.
        query: harness_api::StatsQuery,
        /// The server's answer, or why it is unavailable.
        completion: oneshot::Sender<Result<harness_api::SessionStats, String>>,
    },
    /// Opens one session's durable event log.
    SessionLog {
        /// Qualified session whose log is read.
        session: SessionKey,
        /// Exclusive sequence to start after; `None` starts at the beginning.
        after: Option<u64>,
        /// Stored tail or a stream that stays open for live items.
        mode: harness_api::SessionLogMode,
        /// The pulled source, or why it is unavailable.
        completion: oneshot::Sender<Result<SessionLogHandle, String>>,
    },
    /// Imports one previously exported session.
    ///
    /// Only a server export can be imported. The mutation is never retried
    /// automatically: a lost acknowledgement is reported as unknown.
    ImportSession {
        /// The export document to import.
        export: Box<harness_api::SessionExport>,
        /// Target directory overriding the document's own location.
        location: Option<identity::LocationKey>,
        /// What the server proved about the import.
        completion: oneshot::Sender<SessionMutationOutcome>,
    },
    /// Imports one server export document read from a path or text.
    ///
    /// The document is parsed before dispatch, and a read or parse failure is
    /// a refusal, not a server attempt. The mutation is never retried
    /// automatically: a lost acknowledgement is reported as unknown.
    ImportSessionDocument {
        /// Where the document comes from.
        source: SessionImportSource,
        /// Target directory overriding the document's own location.
        location: Option<identity::LocationKey>,
        /// What the server proved about the import.
        completion: oneshot::Sender<SessionMutationOutcome>,
    },
    /// Lists the shells at one location.
    ///
    /// An empty list is a real answer: the location has no shells, which is
    /// distinct from a harness that cannot report them.
    ListShells {
        /// Location in the server's spelling.
        directory: String,
        /// The shells, or why they are unavailable.
        completion: oneshot::Sender<Result<Vec<harness_api::ShellRecord>, String>>,
    },
    /// Reads one shell's final status and exit at a location.
    ReadShell {
        /// Location in the server's spelling.
        directory: String,
        /// Server shell identifier.
        shell_id: String,
        /// The shell record, or why it is unavailable.
        completion: oneshot::Sender<Result<harness_api::ShellRecord, String>>,
    },
    /// Performs one VCS read at a location.
    VcsRead {
        /// Location in the server's spelling.
        directory: String,
        /// Which read to perform.
        request: VcsReadRequest,
        /// The answer, or why it is unavailable.
        completion: oneshot::Sender<Result<VcsReadOutcome, String>>,
    },
    /// Reads the permission ruleset the harness applies at one location.
    ///
    /// An `Incompatible` error means the harness has no ruleset concept. An
    /// empty ruleset is a harness that has one and applies no rules.
    PermissionRules {
        /// Location in the server's spelling.
        directory: String,
        /// The ruleset, or why it is unavailable.
        completion: oneshot::Sender<Result<harness_api::PermissionRuleset, String>>,
    },
    /// Load every catalog for one location without selecting a session there.
    /// Results appear in `ServerSnapshot::location_catalogs`.
    LoadCatalogs {
        /// Location to read, compared exactly.
        location: identity::LocationKey,
    },
    /// Read the MCP resources and URI templates one location reports.
    McpResources {
        /// Location in the server's spelling.
        directory: String,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<Result<harness_api::McpResourceCatalog, String>>,
    },
    /// Install or replace one MCP server at a location.
    AddMcpServer {
        /// Location in the server's spelling.
        directory: String,
        /// Server to install; an existing name is replaced.
        config: harness_api::McpServerConfig,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<CommandOutcome>,
    },
    /// Remove one MCP server from a location's runtime set.
    RemoveMcpServer {
        /// Location in the server's spelling.
        directory: String,
        /// Server name as the location reports it.
        name: String,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<CommandOutcome>,
    },
    /// Connect one MCP server at runtime.
    ConnectMcpServer {
        /// Location in the server's spelling.
        directory: String,
        /// Server name as the location reports it.
        name: String,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<CommandOutcome>,
    },
    /// Disconnect one MCP server at runtime.
    DisconnectMcpServer {
        /// Location in the server's spelling.
        directory: String,
        /// Server name as the location reports it.
        name: String,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<CommandOutcome>,
    },
    /// Read one file of a published skill, bounded by `max_bytes`.
    SkillFile {
        /// Location in the server's spelling.
        directory: String,
        /// Skill identifier from the catalog.
        skill: String,
        /// Path relative to the skill root in the server's spelling.
        path: String,
        /// Most bytes to read.
        max_bytes: usize,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<Result<harness_api::FsFileContent, String>>,
    },
    /// Activate one published skill in a session.
    ActivateSkill {
        /// Target captured by the reader.
        target: OperationTarget,
        /// Skill identifier from the catalog.
        skill: String,
        /// Whether the server resumes after appending the skill message;
        /// `None` keeps the server's default.
        resume: Option<bool>,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<CommandOutcome>,
    },
    /// Enable or disable one published skill at a location.
    ///
    /// The selector names exactly one skill, by published name or server path.
    /// The mutation is never retried automatically: a lost acknowledgement is
    /// reported as unknown, and the catalog is the state to reconcile against.
    SetSkillEnabled {
        /// Location in the server's spelling.
        directory: String,
        /// The skill to change.
        selector: harness_api::SkillSelector,
        /// Whether the skill should be enabled.
        enabled: bool,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<SkillWriteOutcome>,
    },
    /// Replace the extra roots searched for skills at a location.
    ///
    /// The list is authoritative: a root left out is removed, and an empty
    /// list clears them. The mutation is never retried automatically.
    SetSkillExtraRoots {
        /// Location in the server's spelling.
        directory: String,
        /// Roots to search, in the server's spelling.
        roots: Vec<String>,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<SkillWriteOutcome>,
    },
    /// Read one session's authoritative parent link from the server.
    SessionParent {
        /// Qualified session whose parent is read.
        session: SessionKey,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<ParentLookup>,
    },
    /// List one parent session's children.
    ListChildren {
        /// Qualified parent session.
        parent: SessionKey,
        /// Filter beyond the parent, which the listing always sets.
        filter: SessionFilter,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<ChildrenOutcome>,
    },
    /// List children only if the captured parent binding is still current.
    ListChildrenAt {
        /// Captured parent and connection binding.
        target: OperationTarget,
        /// Filter beyond the parent, which the listing always sets.
        filter: SessionFilter,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<ChildrenOutcome>,
    },
    /// Interrupt a child session without opening it.
    InterruptChild {
        /// Qualified child target with the current connection and binding.
        target: OperationTarget,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<Result<(), String>>,
    },
    /// Rename one session.
    RenameSession {
        /// Captured target.
        target: OperationTarget,
        /// New title.
        title: String,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<SessionMutationOutcome>,
    },
    /// Archive or unarchive one session.
    ArchiveSession {
        /// Captured target.
        target: OperationTarget,
        /// True to archive, false to restore.
        archived: bool,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<SessionMutationOutcome>,
    },
    /// Delete one session, including server-cascaded descendants.
    DeleteSession {
        /// Captured target.
        target: OperationTarget,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<SessionMutationOutcome>,
    },
    /// Fork one session before a message, or copy its full history.
    ForkSession {
        /// Qualified source target with the connection and binding this action
        /// was captured under. It is revalidated before dispatch.
        target: OperationTarget,
        /// Message before which to fork; `None` copies full history.
        before: Option<MessageId>,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<SessionMutationOutcome>,
    },
    /// Move one session to another project directory.
    MoveSession {
        /// Captured target.
        target: OperationTarget,
        /// Destination directory in the server's spelling.
        destination: identity::LocationKey,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<SessionMutationOutcome>,
    },
    /// Move blocking foreground tools into background observation.
    BackgroundTools {
        /// Captured target.
        target: OperationTarget,
        /// Completion channel; a dropped receiver is harmless.
        completion: oneshot::Sender<Result<(), String>>,
    },
    /// Execute one named OpenCode command.
    RunCommand {
        /// Captured target.
        target: OperationTarget,
        /// Command name without the slash.
        name: String,
        /// Command argument text.
        text: String,
        /// Typed attachments.
        files: Vec<PromptFileAttachment>,
        /// Explicit agent mentions.
        agents: Vec<PromptAgentAttachment>,
        /// Delivery mode.
        delivery: Option<Delivery>,
        /// Completion channel carrying the typed command outcome; a dropped
        /// receiver is harmless.
        completion: oneshot::Sender<CommandOutcome>,
    },
    /// Stop this supervisor and its event pump.
    Shutdown,
}

impl ServerCommand {
    /// A catalog refresh with the default session filter.
    #[must_use]
    pub fn refresh() -> Self {
        Self::Refresh {
            filter: SessionFilter::default(),
        }
    }
}

/// A typed change to one session that the harness applies in place.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionAction {
    /// Undoes the file changes of the last `turns` turns.
    UndoFileChanges {
        /// How many turns back to undo; at least one.
        turns: u32,
    },
    /// Redoes the file changes most recently undone.
    RedoFileChanges,
    /// Sets the session's permission mode.
    SetPermissionMode(harness_api::PermissionMode),
    /// Sets the session's permission policy.
    SetPermissionPolicy(harness_api::PermissionPolicy),
}

impl SessionAction {
    /// The harness feature this action needs.
    #[must_use]
    pub const fn feature(self) -> harness_api::Feature {
        match self {
            Self::UndoFileChanges { .. } | Self::RedoFileChanges => harness_api::Feature::FileUndo,
            Self::SetPermissionMode(_) => harness_api::Feature::PermissionMode,
            Self::SetPermissionPolicy(_) => harness_api::Feature::PermissionPolicySet,
        }
    }
}
