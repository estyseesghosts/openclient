//! The shared client coordinator.
//!
//! This is a narrow facade over focused coordinators; it does not own a second
//! catalog or re-implement their rules:
//!
//! - [`ServerSet`](crate::server_set::ServerSet) resolves authoritative
//!   servers and sessions through runtime handles.
//! - [`ActionCoordinator`](crate::action_coordinator::ActionCoordinator) issues
//!   operation identities and dispatches prepared actions.
//! - [`DraftCoordinator`](crate::draft_coordinator::DraftCoordinator) owns
//!   session-qualified drafts and prompt admission.
//! - [`NavigationCoordinator`](crate::navigation_coordinator::NavigationCoordinator)
//!   owns the selected route and stale-navigation policy.
//! - [`OverviewCoordinator`](crate::overview_coordinator::OverviewCoordinator)
//!   projects published snapshots into the portable overview.
//!
//! `runtime` still sends OpenCode commands. `client-core` decides which
//! operation the user requested, whether it is valid against the intended
//! session, which draft it belongs to, and what application state changes when
//! it settles. Renderers own focus, layout and widgets.

mod client_coordinator;
mod command_intent;
mod session_operations;

pub use client_coordinator::AncestryCheck;
pub use client_coordinator::ClientCoordinator;
pub use client_coordinator::PromptSettlement;
pub use client_coordinator::RetiredPrompt;
pub use command_intent::command_catalog;
