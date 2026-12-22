//! One per-server serialized supervisor.
//!
//! `Actor` is the only mutable owner. Its state is grouped into cohesive
//! sub-states so each field changes for one reason, while every mutation still
//! happens on the actor thread:
//!
//! - `ConnectionState` — endpoint, generation, transport, reconnect and error.
//! - `RequestState` — request counter, in-flight tasks and completion mailbox.
//! - `SessionCatalog` — session list, active session and binding revision.
//! - `CatalogState` — models/agents/commands and learned capabilities.
//! - `InteractionState` — authoritative pending interactions and inbox.
//! - `ConversationState` — history, store, projection, items and persistence.
//! - `ShellState` — server-qualified shell polling and published tails.
//! - `PublicationState` — revisions, last signature and the snapshot sender.
//!
//! There is no `Arc<Mutex<..>>` and no second actor per subcomponent; the
//! single-actor concurrency model is unchanged. Completion handling is a thin
//! dispatch over capability methods (`complete_history`, `complete_submission`,
//! `complete_inbox`, `complete_catalogs`, `complete_session_diff`,
//! `complete_shell_output`, `complete_interaction_reply`, …), all of which run
//! on the actor thread in arrival order. Settled diff ranges are owned by
//! `DiffCache`, never by a renderer.

mod session_inbox;

mod location_catalogs;
mod session_view;
pub use session_view::ResidencyBudget;

mod requests;

mod actor;

mod handle;

pub use handle::spawn;
pub use handle::ArchiveChange;
pub use handle::ChildWatching;
pub use handle::ServerHandle;
pub use requests::RequestStats;

use requests::CallerSettlement;
use requests::RequestClass;
use requests::RequestCounters;
use requests::RequestId;
use requests::TrackedCompletion;

mod connection;

mod events;

mod catalogs;
mod mcp;
mod skills;

mod shells;

mod sessions;

mod history;

mod persistence;

mod prompts;

mod client_queue;
mod live;
mod turn_work;

mod inbox;

mod interactions;

mod inspection;

mod compaction;
mod job_control;
mod read_receipt;

mod generation;

mod service;

mod bulk_status;
mod goals;
mod revert;
mod shell;

mod actor_state;
mod child_activity;
mod config;
mod listing;
mod messages;
mod publish;

#[cfg(test)]
mod tests;

use self::session_inbox::InboxStates;
use self::session_view::ConversationState;
use self::session_view::SessionLedger;

use identity::ConnectionEpoch;

use crate::commands::HistoryOutcome;

pub use config::ConnectionSpec;
pub use config::RuntimeError;
pub use config::SupervisorConfig;
pub use config::SCENARIO_CONCURRENCY;
pub use config::SCENARIO_PENDING_LIMIT;
pub use config::URGENT_CONCURRENCY;
pub use config::URGENT_PENDING_LIMIT;

use actor_state::now_ms;
use actor_state::AbortScope;
use actor_state::ActionBlock;
use actor_state::Actor;
use actor_state::AnsweringRequest;
use actor_state::BackgroundNextShell;
use actor_state::CatalogField;
use actor_state::CatalogState;
use actor_state::ChildWatch;
use actor_state::ConnectionState;
use actor_state::InteractionState;
use actor_state::OlderHistoryFlight;
use actor_state::PublicationSignature;
use actor_state::PublicationState;
use actor_state::RequestState;
use actor_state::SessionCatalog;
#[cfg(test)]
use actor_state::SessionPendingReads;
use actor_state::ShellState;
use actor_state::ShellTransitionWatch;
use actor_state::SteerOrigin;
use actor_state::TrackedHandle;
use config::ACTOR_CONNECT_TIMEOUT;
use config::ACTOR_NETWORK_TIMEOUT;
use config::ACTOR_STORAGE_TIMEOUT;
use config::ADVISORY_QUEUE;
use config::COMPLETION_QUEUE;
use config::MAX_SESSION_PAGES;
use config::NETWORK_CONCURRENCY;
use config::REQUEST_TIMEOUT;
use config::SESSION_PAGE_LIMIT;
use config::SHELL_INSPECT_LIMIT;
use listing::fetch_children;
use listing::fetch_sessions;
use listing::ChildListing;
#[cfg(test)]
use listing::SessionListing;
use messages::Completion;
use messages::Input;
use messages::SessionMutationKind;
/// Bounds one adapter request future so a call that never answers settles
/// with a timeout instead of leaving its caller and budget held forever.
pub(super) async fn bounded_request<T>(
    future: impl std::future::Future<Output = Result<T, harness_api::BackendError>>,
) -> Result<T, harness_api::BackendError> {
    match tokio::time::timeout(REQUEST_TIMEOUT, future).await {
        Ok(result) => result,
        Err(_) => Err(harness_api::BackendError::new(
            harness_api::ErrorKind::Timeout,
            "the request timed out",
        )),
    }
}
