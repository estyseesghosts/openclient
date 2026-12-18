//! Portable client application behavior above the raw runtime.
//!
//! This crate owns frontend-independent application semantics that are shared
//! by every client. It has **no** GPUI, Silvestris or Makepad dependency.
//!
//! Extracted capabilities:
//!
//! - [`ClientCoordinator`] — the shared application engine that composes the
//!   focused coordinators below without owning a second catalog.
//! - [`ServerSet`] — attached runtime handles and authoritative session
//!   resolution.
//! - [`OperationId`] and [`OperationOutcome`] — exact operation identity and
//!   typed settlement.
//! - [`DraftCoordinator`] — session-qualified recoverable drafts and prompt
//!   admission.
//! - [`NavigationCoordinator`] — selected route, route generation and
//!   stale-navigation rules.
//! - [`OverviewCoordinator`] — snapshot-driven portable overview.
//! - [`request_ownership`] — bounded qualified ancestry for child requests.
//! - [`SessionIndex`] — one-pass session-family hierarchy.
//! - [`ActiveFamily`] — the active session and its descendants, derived once
//!   per snapshot.
//! - [`AdmissionState`] and [`draft_disposition`] — the recoverable
//!   prompt-admission lifecycle, queue ordering and session-transfer rules.
//! - [`resolve_selected_item`]: a queue selection that never retargets a
//!   vanished authoritative row.
//! - [`DraftActionOrigin`] and [`command_draft_disposition`]: the exact draft a
//!   named command may clear, including session, connection and edit identity.
//! - [`NavigationIntent`] and [`navigation_eligible`]: whether a completed
//!   session creation/fork may change the visible conversation.

mod action_coordinator;
mod action_origin;
mod active_family;
mod admission;
mod ancestry;
mod composer_action;
mod composer_intent;
mod connection_readiness;
mod coordinator;
mod diff_review;
mod directory_groups;
mod dispatch_guard;
mod draft_coordinator;
mod family_cache;
mod goal_plan;
mod history_choice;
mod history_revert;
mod hot_sessions;
mod local_command;
mod navigation;
mod navigation_coordinator;
mod notice;
mod operation;
mod overview;
mod overview_coordinator;
mod portable_actions;
mod prompt_history;
mod queue;
mod read_receipt;
mod rewind;
mod selection;
mod server_set;

pub mod attachment;
pub mod draft_recovery;
pub mod file_reference;
mod mention;
pub mod model_choice;
mod session_access;
mod session_actions;
mod session_choice;
mod session_index;
mod settlement;
pub mod side_question;
mod turn;
mod usage;

pub use action_coordinator::ActionCoordinator;
pub use action_coordinator::PreparedAgentSwitch;
pub use action_coordinator::PreparedFormCancel;
pub use action_coordinator::PreparedFormReply;
pub use action_coordinator::PreparedInterrupt;
pub use action_coordinator::PreparedLocationFormCancel;
pub use action_coordinator::PreparedLocationFormReply;
pub use action_coordinator::PreparedModelSwitch;
pub use action_coordinator::PreparedPermissionReply;
pub use action_coordinator::PreparedPrompt;
pub use action_coordinator::PreparedSessionAction;
pub use action_coordinator::PreparedSideQuestion;
pub use action_origin::command_draft_disposition;
pub use action_origin::DraftActionOrigin;
pub use active_family::ActiveFamily;
pub use admission::draft_disposition;
pub use admission::plan_draft_transfer;
pub use admission::AdmissionState;
pub use admission::ComposerContent;
pub use admission::DraftDisposition;
pub use admission::DraftTransfer;
pub use admission::EditState;
pub use admission::FinishedSubmission;
pub use admission::PendingSubmission;
pub use admission::SessionMatch;
pub use ancestry::request_ownership;
pub use ancestry::AncestryGap;
pub use ancestry::RequestOwnership;
pub use ancestry::MAX_ANCESTRY_DEPTH;
pub use composer_action::resolve as resolve_composer_action;
pub use composer_action::resolve_for_capabilities as resolve_composer_action_for_capabilities;
pub use composer_action::resolve_with_inbox as resolve_composer_action_with_inbox;
pub use composer_action::ComposerAction;
pub use composer_action::InboxSupport;
pub use composer_action::SessionActivity;
pub use composer_action::SteerOverride;
pub use composer_intent::classify as classify_composer_text;
pub use composer_intent::commands as command_list;
pub use composer_intent::suggestions as command_suggestions;
pub use composer_intent::supported_commands as supported_command_list;
pub use composer_intent::CommandCatalog;
pub use composer_intent::CommandError;
pub use composer_intent::CommandSource;
pub use composer_intent::CommandSuggestion;
pub use composer_intent::ComposerAttachments;
pub use composer_intent::ComposerIntent;
pub use composer_intent::IntentContext;
pub use connection_readiness::connection_readiness;
pub use connection_readiness::ConnectionReadiness;
pub use connection_readiness::ExecutableFile;
pub use coordinator::command_catalog;
pub use coordinator::AncestryCheck;
pub use coordinator::ClientCoordinator;
pub use coordinator::PromptSettlement;
pub use coordinator::RetiredPrompt;
pub use diff_review::DiffRange;
pub use diff_review::DiffReview;
pub use diff_review::DiffTicket;
pub use directory_groups::DirectoryGroup;
pub use directory_groups::DirectoryKey;
pub use dispatch_guard::Admission;
pub use draft_coordinator::DraftCoordinator;
pub use family_cache::FamilyCache;
pub use goal_plan::native_goal_available;
pub use goal_plan::parse_steps;
pub use goal_plan::GoalPlan;
pub use goal_plan::PlanEdit;
pub use goal_plan::PlanError;
pub use goal_plan::PlanTask;
pub use goal_plan::TaskStatus;
pub use goal_plan::GOAL_PLAN_SCHEMA;
pub use harness_api::GoalModel;
pub use harness_api::MentionDialect;
pub use harness_api::PromptPolicy;
pub use harness_api::RewindModel;
pub use harness_api::RewindOptions;
pub use history_choice::fork_choice;
pub use history_choice::redo_clears;
pub use history_choice::select_boundary;
pub use history_choice::undo_plan;
pub use history_choice::CandidateBoundary;
pub use history_choice::ForkChoice;
pub use history_choice::ForkMode;
pub use history_choice::RevertStaging;
pub use history_choice::RewindRoute;
pub use history_choice::UndoPlan;
pub use history_revert::PendingHistoryRevert;
pub use hot_sessions::{HotSessions, PrewarmError, PrewarmReport, SessionView};
pub use local_command::catalog_has_variants;
pub use local_command::goal_visible;
pub use local_command::ArgumentError;
pub use local_command::Arguments;
pub use local_command::CommandVisibility;
pub use local_command::LocalCommand;
pub use local_command::LocalInvocation;
pub use local_command::ModelChoice;
pub use local_command::PlanRequest;
pub use mention::mention_token;
pub use mention::mentionable_agents;
pub use mention::server_file_uri_with_dialect;
pub use navigation::navigation_eligible;
pub use navigation::NavigationActionId;
pub use navigation::NavigationIntent;
pub use navigation::RouteCoordinator;
pub use navigation::RouteGeneration;
pub use navigation_coordinator::NavigationCoordinator;
pub use notice::Notice;
pub use notice::NoticeKind;
pub use operation::OperationId;
pub use operation::OperationKind;
pub use operation::OperationOutcome;
pub use overview::OverviewFilter;
pub use overview::OverviewFreshness;
pub use overview::OverviewInput;
pub use overview::OverviewProject;
pub use overview::OverviewSession;
pub use overview::PendingInput;
pub use overview::QueuedMessages;
pub use overview::ServerLocality;
pub use overview::SessionOverview;
pub use overview::SessionState;
pub use overview_coordinator::OverviewCoordinator;
pub use portable_actions::PreparedCompaction;
pub use portable_actions::PreparedHistoryRevert;
pub use portable_actions::PreparedJobCancel;
pub use portable_actions::PreparedNamedCommand;
pub use portable_actions::PreparedQueueMutation;
pub use portable_actions::PreparedRevert;
pub use portable_actions::PreparedRewind;
pub use portable_actions::PreparedRewindOutcome;
pub use portable_actions::PreparedShell;
pub use portable_actions::QueueMutation;
pub use projection::responses::HistoryWindow;
pub use projection::responses::ResponseIndex;
pub use prompt_history::PromptHistory;
pub use queue::resolve_selected_item;
pub use read_receipt::view_eligibility;
pub use read_receipt::PreparedMarkView;
pub use read_receipt::ViewBlocked;
pub use read_receipt::ViewCandidate;
pub use rewind::Boundary;
pub use rewind::RewindPreview;
pub use rewind::RewindReview;
/// Authoritative verification for requests whose ancestry the bounded
/// catalog cannot prove; [`request_ownership`] stays the synchronous,
/// catalog-only predicate and returns `Unknown` for exactly those requests.
pub use runtime::ancestry::{
    AncestryVerdict, AncestryVerifier, UnrelatedReason, UnresolvedReason, VerifierLimits,
};
pub use runtime::JobsState;
pub use runtime::RevertAction;
pub use runtime::RevertPhase;
pub use selection::ready_action_target;
pub use selection::selection_is_visible;
pub use selection::ActionBlocker;
pub use selection::SessionSelection;
pub use server_set::ActionBlocked;
pub use server_set::ServerSet;
pub use session_access::SessionAccess;
pub use session_actions::PreparedCreateSession;
pub use session_actions::PreparedSessionMutation;
pub use session_actions::SessionActionTarget;
pub use session_actions::SessionMutation;
pub use session_choice::resolve_session_choice;
pub use session_choice::ChoiceSource;
pub use session_choice::ResolvedChoice;
pub use session_choice::SessionPreference;
pub use session_index::SessionIndex;
pub use settlement::action_scope;
pub use settlement::background_settlement;
pub use settlement::ActionScope;
pub use settlement::BackgroundSettlement;
pub use side_question::parse_side_question;
pub use side_question::SideQuestionInput;
pub use turn::last_response_for_copy;
pub use turn::CopyLastResponse;
pub use turn::TurnObserver;
pub use turn::TurnState;

pub use projection::usage::Activity;
pub use projection::usage::Context as ContextReading;
pub use projection::usage::ToolCategories;
pub use projection::usage::UsageSnapshot;
pub use usage::usage_snapshot;
