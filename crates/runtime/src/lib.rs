//! Multi-server runtime supervision.
//!
//! Each server owns independent connection state, a serialized control
//! mailbox, one SSE reader and its own refresh work. There is no global
//! "current server" consulted after a command is enqueued.
//!
//! The supervisor publishes immutable snapshots through a `watch` channel so a
//! slow renderer cannot block the event pump. Commands carry qualified targets
//! captured from those snapshots.

pub mod ancestry;
pub mod commands;
mod diff_cache;
pub mod export;
pub mod prompt_queue;
pub mod registry;
pub mod snapshot;
pub mod supervisor;

pub use commands::ChildrenOutcome;
pub use commands::CommandOutcome;
pub use commands::CreateSessionOutcome;
pub use commands::DiffOutcome;
pub use commands::HistoryOutcome;
pub use commands::HistoryRefreshOutcome;
pub use commands::InboxMutationOutcome;
pub use commands::InboxOutcome;
pub use commands::InspectionOutcome;
pub use commands::InteractionReplyOutcome;
pub use commands::InteractionReplyStale;
pub use commands::JobCancelOutcome;
pub use commands::MarkViewedOutcome;
pub use commands::ParentLookup;
pub use commands::QueueRecallOutcome;
pub use commands::QueueRequest;
pub use commands::RevertAction;
pub use commands::RevertOutcome;
pub use commands::ServerCommand;
pub use commands::SessionAction;
pub use commands::SessionMutationOutcome;
pub use commands::ShellOutputOutcome;
pub use commands::SideQuestionOutcome;
pub use commands::SubmissionId;
pub use commands::SubmissionOutcome;
pub use export::read_transcript;
pub use export::ExportFormat;
pub use export::ExportOutcome;
pub use export::LegacyDecoder;
pub use export::Transcript;
pub use export::TranscriptError;
pub use export::TranscriptRecord;
pub use harness_api::Feature;
pub use harness_api::FsEntry;
pub use harness_api::GoalModel;
pub use harness_api::JobInfo;
pub use harness_api::MentionDialect;
pub use harness_api::PlanStep;
pub use harness_api::PlanStepStatus;
pub use harness_api::PromptPolicy;
pub use harness_api::RewindModel;
pub use harness_api::SessionFilter;
pub use harness_api::UsageAccount;
pub use harness_api::UsageMeter;
pub use harness_api::UsageReport;
pub use registry::RegistryError;
pub use registry::ServerRegistry;
pub use snapshot::ActiveConversation;
pub use snapshot::Capabilities;
pub use snapshot::Capability;
pub use snapshot::ChildActivity;
pub use snapshot::ChildThread;
pub use snapshot::ClientQueue;
pub use snapshot::CommandOutputView;
pub use snapshot::CompactionPhase;
pub use snapshot::ConnectionStatus;
pub use snapshot::Diagnostic;
pub use snapshot::DiagnosticKind;
pub use snapshot::ExecutionResult;
pub use snapshot::FormView;
pub use snapshot::InboxState;
pub use snapshot::JobsState;
pub use snapshot::LiveBlock;
pub use snapshot::LiveBlockKind;
pub use snapshot::LiveState;
pub use snapshot::LiveTaskActivity;
pub use snapshot::LiveToolTail;
pub use snapshot::LocationFormView;
pub use snapshot::NativeGoalState;
pub use snapshot::PermissionView;
pub use snapshot::RevertPhase;
pub use snapshot::ServerSnapshot;
pub use snapshot::SessionActivity;
pub use snapshot::SessionReadiness;
pub use snapshot::SessionResource;
pub use snapshot::SessionSummary;
pub use snapshot::SessionViewError;
pub use snapshot::SessionViewSnapshot;
pub use snapshot::ShellOutputView;
pub use snapshot::TimedOutShell;
pub use snapshot::TranscriptState;
pub use snapshot::TurnWork;
pub use snapshot::{CatalogStatus, CatalogView, LocationCatalog};
pub use snapshot::{PendingReadStatus, PendingReads};
pub use storage_redb::QueuePause;
pub use storage_redb::QueueRecord;
pub use storage_redb::QueuedPrompt;
pub use storage_redb::QueuedState;
pub use supervisor::spawn;
pub use supervisor::ConnectionSpec;
pub use supervisor::RequestStats;
pub use supervisor::ResidencyBudget;
pub use supervisor::RuntimeError;
pub use supervisor::ServerHandle;
pub use supervisor::SupervisorConfig;
pub use supervisor::SCENARIO_CONCURRENCY;
pub use supervisor::SCENARIO_PENDING_LIMIT;
pub use supervisor::URGENT_CONCURRENCY;
pub use supervisor::URGENT_PENDING_LIMIT;
