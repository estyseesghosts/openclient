//! OpenCode v2 wire model.
//!
//! The types in this crate mirror the pinned official OpenAPI snapshot in
//! `fixtures/opencode-v2/openapi.json`. They are intentionally narrower than
//! the full schema: only operations this client implements are modelled, and
//! unknown structures decode into explicit `Unknown` variants or an
//! [`serde_json::Value`] so a newer server cannot crash the client.
//!
//! These are wire types. They must be converted into domain values before they
//! reach UI code; see `docs/opencode/server-api.md`.

pub mod agent;
pub mod capability;
pub mod catalog;
pub mod command;
pub mod compaction;
pub mod diff;
pub mod discovery;
pub mod error;
pub mod event;
pub mod generate;
pub mod goal;
pub mod info;
pub mod interaction;
pub mod job;
pub mod location;
mod looks_compatible;
pub mod mcp;
pub mod message;
pub mod model;
pub mod operations;
pub mod prompt;
pub mod revert;
pub mod session;
pub mod session_active;
pub mod shell;
pub mod transfer;
pub mod vcs;
pub mod workspace;

pub use agent::AgentInfo;
pub use agent::AgentList;
pub use agent::AgentMode;
pub use capability::classify_read;
pub use capability::declared_in;
pub use capability::Capability;
pub use capability::CapabilityObservation;
pub use capability::CapabilityScope;
pub use capability::RouteObservation;
pub use catalog::GoLimits;
pub use catalog::IntegrationSummary;
pub use catalog::LocationEnvelope;
pub use catalog::McpResource;
pub use catalog::McpResourceCatalog;
pub use catalog::McpResourceTemplate;
pub use catalog::ProviderActivation;
pub use catalog::ProviderInfo;
pub use catalog::SkillActivation;
pub use catalog::SkillSummary;
pub use catalog::UsageBudget;
pub use catalog::UsageLimits;
pub use catalog::UsageMeter;
pub use catalog::UsageWorkspace;
pub use command::CommandInfo;
pub use command::CommandList;
pub use compaction::CompactionReason;
pub use compaction::CompactionStatus;
pub use compaction::InboxCompaction;
pub use diff::FileDiff;
pub use diff::FileStatus;
pub use diff::SessionDiff;
pub use discovery::AutomationStatus;
pub use discovery::AutomationSummary;
pub use discovery::ReferenceInfo;
pub use discovery::ReferenceSource;
pub use error::ApiErrorKind;
pub use error::DecodeError;
pub use error::WireError;
pub use event::CatalogChangeKind;
pub use event::DecodedEvent;
pub use event::EventEnvelope;
pub use event::ExecutionPhase;
pub use event::SessionStatus;
pub use generate::GenerateResponse;
pub use generate::GeneratedText;
pub use goal::GoalGetResponse;
pub use goal::GoalState;
pub use goal::GoalStatus;
pub use goal::GOAL_CHANGED_EVENT;
pub use goal::GOAL_RPC_ID;
pub use info::ServerInfo;
pub use interaction::Delivery;
pub use interaction::FormAnswer;
pub use interaction::FormField;
pub use interaction::FormInfo;
pub use interaction::InboxUser;
pub use interaction::PermissionReply;
pub use interaction::PermissionRequest;
pub use interaction::SavedPermission;
pub use interaction::SavedPermissionTime;
pub use job::JobInfo;
pub use job::JobKind;
pub use job::JobList;
pub use job::JobStatus;
pub use location::LocationPublicRef;
pub use location::LocationRef;
#[expect(
    deprecated,
    reason = "the re-export keeps the deprecated hint public for existing callers"
)]
pub use looks_compatible::looks_compatible;
pub use mcp::McpAddRequest;
pub use mcp::McpConfig;
pub use mcp::McpLocalConfig;
pub use mcp::McpOAuth;
pub use mcp::McpRemoteConfig;
pub use mcp::McpServerInfo;
pub use mcp::McpStatus;
pub use message::AssistantMessage;
pub use message::AssistantPart;
pub use message::CompactionMessage;
pub use message::Message;
pub use message::MessagePage;
pub use message::MessageTime;
pub use message::ReasoningPart;
pub use message::ShellOutput;
pub use message::ShellStatus;
pub use message::TextPart;
pub use message::ToolCompleted;
pub use message::ToolContent;
pub use message::ToolError;
pub use message::ToolPart;
pub use message::ToolRunning;
pub use message::ToolState;
pub use message::UserMessage;
pub use model::check_model;
pub use model::ModelInfo;
pub use model::ModelLimit;
pub use model::ModelList;
pub use model::ModelUnavailable;
pub use model::ModelVariant;
pub use operations::Operation;
pub use operations::OPERATIONS;
pub use operations::PINNED_OPENAPI_BYTES;
pub use operations::PINNED_OPENAPI_SHA256;
pub use operations::PINNED_OPENAPI_VERSION;
pub use operations::PINNED_UPSTREAM_COMMIT;
pub use operations::PINNED_UPSTREAM_VERSION;
pub use operations::RETAINED_V230_SHA256;
pub use prompt::PromptAgentAttachment;
pub use prompt::PromptFileAttachment;
pub use prompt::PromptFileSource;
pub use prompt::PromptMention;
pub use revert::RevertState;
pub use session::ModelRef;
pub use session::SessionInfo;
pub use session::SessionOutcome;
pub use session::SessionsPage;
pub use session::TokenUsage;
pub use session_active::ActiveSessions;
pub use session_active::SessionActive;
pub use session_active::SessionActiveKind;
pub use shell::ShellInfo;
pub use transfer::SessionImportRequest;
pub use transfer::SessionLogItem;
pub use transfer::SessionStatsActivity;
pub use transfer::SessionStatsInfo;
pub use transfer::SessionStatsModelUsage;
pub use transfer::SessionStatsRange;
pub use transfer::SessionStatsToolMode;
pub use transfer::SessionStatsTools;
pub use transfer::SessionToolTotals;
pub use transfer::SessionToolUsage;
pub use transfer::SessionTransferData;
pub use vcs::VcsBase;
pub use vcs::VcsBaseSource;
pub use vcs::VcsBranch;
pub use vcs::VcsFileStatus;
pub use vcs::VcsFileStatusKind;
pub use vcs::VcsInfo;
pub use vcs::VcsMode;
pub use vcs::VcsUntracked;
pub use workspace::LocationProjectRef;
pub use workspace::LocationPublicInfo;
pub use workspace::ProjectInfo;
pub use workspace::ProjectTime;
pub use workspace::WorktreeDirectory;

#[cfg(test)]
mod tests {
    use super::*;

    // The deprecated hint is exercised here only to pin its tightened
    // semantics; new code must use declared_in instead (audit2 #58).
    #[expect(
        deprecated,
        reason = "pins the deprecated hint's tightened semantics; new code uses declared_in"
    )]
    #[test]
    fn version_probe_does_not_guess_unknown_lines() {
        assert!(looks_compatible("2.3.0"));
        assert!(looks_compatible("2.4.3"));
        assert!(looks_compatible("2.4.4"));
        assert!(looks_compatible("2.6.5"));
        assert!(!looks_compatible("2.999.0"));
        assert!(!looks_compatible("2.4"));
        assert!(!looks_compatible("1.18.0"));
        assert!(!looks_compatible("3.0.0"));
        assert!(!looks_compatible(""));
    }

    #[expect(
        deprecated,
        reason = "pins the deprecated hint's tightened semantics; new code uses declared_in"
    )]
    #[test]
    fn the_version_hint_is_not_operation_evidence() {
        // Even a known version string proves nothing about operations:
        // the evidence path refuses to guess for a version this build
        // has not pinned, and answers per operation for pinned ones.
        assert!(!looks_compatible("2.999.0"));
        assert_eq!(declared_in("2.999.0", "session.prompt"), None);
        assert_eq!(declared_in("2.4.4", "session.prompt"), Some(true));
        assert_eq!(declared_in("2.3.0", "experimental.job.cancel"), Some(false));
    }
}
