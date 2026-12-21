//! Provider-neutral identities for the client domain.
//!
//! A connection's harness is fixed for the lifetime of its persisted server
//! identity. Changing harness requires a new `ServerId`; persistence must
//! enforce this invariant when migrating profiles. These types do not migrate
//! existing profiles or change the encoding of `identity::SessionKey`.
//!
//! Exhaustiveness policy (OC-13#17): most public enums here are
//! deliberately exhaustive. They are the versioned wire and domain
//! vocabulary of the pinned protocols (the FEATURES list,
//! delivery and file states, tool states), and frontends matching
//! them exhaustively is the point: a new variant should be a compile
//! error in every consumer until it is handled. The exceptions are
//! marked non_exhaustive where the variant set is open-ended by
//! design: approval and sandbox policies, native-goal reporting, and
//! notice severity.

mod backend;
mod catalog;
mod conversation;
mod identity;
mod interactions;
mod models;
mod permission_rules;
mod policy;
mod project;
mod server_events;
mod session_values;
mod transfer;
mod usage_report;
mod vcs;

pub use catalog::{
    AgentId, Availability, CollaborationModeId, ModelId, ModelIdentity, ModelOption,
    ModelVariantId, ProviderId, ReasoningEffortId, RoleSelection,
};

pub use conversation::{
    AssistantContent, BackgroundOutcome, BackgroundResult, CompactionContent, CompactionReason,
    CompactionRestored, CompactionStatus, ContentError, ContentPart, ConversationChange,
    ConversationEntry, ConversationEvent, ConversationTime, DataValue, DelegateLaunch, Diagnostic,
    DiagnosticTooLarge, EntryContent, FinishReason, ForeignEvent, ForeignMessage, ObservedModel,
    PartId, PartTarget, ShellOutput, ShellStatus, SystemMarker, TextKind, ToolCall, ToolContent,
    ToolInputTarget, ToolKind, ToolOutput, ToolState, ToolTarget, ToolTargetError, TurnOutcome,
    Usage, BACKGROUND_RESULT_DESCRIPTION,
};

pub use backend::AttachmentKind;
pub use backend::BackendError;
pub use backend::BackendInfo;
pub use backend::CatalogBackend;
pub use backend::Connection;
pub use backend::Connector;
pub use backend::DecodedHistory;
pub use backend::ErrorKind;
pub use backend::EventSource;
pub use backend::Feature;
pub use backend::Generated;
pub use backend::GoalModel;
pub use backend::HistoryPage;
pub use backend::HistoryQuery;
pub use backend::HistoryRecord;
pub use backend::InboxBackend;
pub use backend::InspectionBackend;
pub use backend::InteractionBackend;
pub use backend::JobBackend;
pub use backend::ManagementBackend;
pub use backend::MentionDialect;
pub use backend::NewSession;
pub use backend::NextEvent;
pub use backend::PageOrder;
pub use backend::Pending;
pub use backend::PromptPolicy;
pub use backend::RewindBackend;
pub use backend::RewindModel;
pub use backend::RewindOptions;
pub use backend::ServiceBackend;
pub use backend::ServiceOperation;
pub use backend::SessionBackend;
pub use backend::SessionFilter;
pub use backend::SessionFilterSupport;
pub use backend::SessionPage;
pub use backend::SessionRecord;
pub use backend::Unsupported;
pub use backend::FEATURES;
pub use backend::MAX_BACKEND_ERROR_CONFLICTS;
pub use backend::MAX_BACKEND_ERROR_MESSAGE_BYTES;
pub use identity::{
    ConnectionIdentity, HarnessKind, ItemId, ItemIdError, MessageId, NativeEventId, TurnId,
};
pub use interactions::AnswerValue;
pub use interactions::FormAnswer;
pub use interactions::FormCondition;
pub use interactions::FormField;
pub use interactions::FormInfo;
pub use interactions::FormOption;
pub use interactions::PermissionReply;
pub use interactions::PermissionRequest;
pub use interactions::PermissionRequestError;
pub use interactions::PermissionScope;
pub use models::check_model;
pub use models::AgentInfo;
pub use models::AgentMode;
pub use models::CommandInfo;
pub use models::McpAuth;
pub use models::McpLocalTransport;
pub use models::McpRemoteTransport;
pub use models::McpResource;
pub use models::McpResourceCatalog;
pub use models::McpResourceTemplate;
pub use models::McpServerConfig;
pub use models::McpServerInfo;
pub use models::McpStatus;
pub use models::McpTransport;
pub use models::ModelInfo;
pub use models::ModelLimit;
pub use models::ModelRef;
pub use models::ModelUnavailable;
pub use models::ModelVariant;
pub use models::SkillConfigOutcome;
pub use models::SkillScope;
pub use models::SkillSelector;
pub use models::SkillSummary;
pub use permission_rules::PermissionEffect;
pub use permission_rules::PermissionRule;
pub use permission_rules::PermissionRuleset;
pub use permission_rules::SavedPermissionRule;
pub use policy::ApprovalPolicy;
pub use policy::PermissionMode;
pub use policy::PermissionPolicy;
pub use policy::SandboxPolicy;
pub use project::ProjectInfo;
pub use project::ProjectTime;
pub use project::Worktree;
pub use server_events::CatalogChangeKind;
pub use server_events::CommandOutputKind;
pub use server_events::ContentUpdate;
pub use server_events::ContentUpdateError;
pub use server_events::EventMismatch;
pub use server_events::ExecutionPhase;
pub use server_events::NoticeSeverity;
pub use server_events::PartDelivery;
pub use server_events::PlanStep;
pub use server_events::PlanStepStatus;
pub use server_events::ServerChange;
pub use server_events::ServerEvent;
pub use server_events::SessionStatus;
pub use session_values::BackgroundCounts;
pub use session_values::CheckpointAvailability;
pub use session_values::Delivery;
pub use session_values::FileDiff;
pub use session_values::FileStatus;
pub use session_values::FsEntry;
pub use session_values::FsFileContent;
pub use session_values::GoalState;
pub use session_values::GoalStatus;
pub use session_values::InboxCompaction;
pub use session_values::InboxFile;
pub use session_values::InboxTime;
pub use session_values::InboxUser;
pub use session_values::InboxUserPayload;
pub use session_values::JobInfo;
pub use session_values::NativeGoal;
pub use session_values::NativeGoalAction;
pub use session_values::NativeGoalStatus;
pub use session_values::NativeReviewTarget;
pub use session_values::PromptAgentAttachment;
pub use session_values::PromptDraft;
pub use session_values::PromptFileAttachment;
pub use session_values::PromptFileSource;
pub use session_values::PromptMention;
pub use session_values::RevertState;
pub use session_values::RewindFiles;
pub use session_values::SessionOutcome;
pub use session_values::SessionStatusDetail;
pub use session_values::SessionWait;
pub use session_values::ShellRecord;
pub use transfer::export_from_conversation;
pub use transfer::ExportPayload;
pub use transfer::ExportRecord;
pub use transfer::ExportRedaction;
pub use transfer::ExportSource;
pub use transfer::NextSessionLog;
pub use transfer::SessionExport;
pub use transfer::SessionExportDocument;
pub use transfer::SessionLogItem;
pub use transfer::SessionLogMode;
pub use transfer::SessionLogSource;
pub use transfer::SessionStats;
pub use transfer::StatsActivity;
pub use transfer::StatsModelUsage;
pub use transfer::StatsQuery;
pub use transfer::StatsRange;
pub use transfer::StatsToolDetail;
pub use transfer::StatsTools;
pub use transfer::ToolTotals;
pub use transfer::ToolUsage;
pub use usage_report::UsageAccount;
pub use usage_report::UsageMeter;
pub use usage_report::UsageReport;
pub use vcs::VcsBase;
pub use vcs::VcsBaseSource;
pub use vcs::VcsBranch;
pub use vcs::VcsFileStatus;
pub use vcs::VcsInfo;
pub use vcs::VcsMode;
pub use vcs::VcsStatus;
pub use vcs::VcsUntracked;
