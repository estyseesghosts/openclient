use std::sync::Arc;

use harness_api::Connector;
use identity::ServerId;
use identity::SessionKey;
use storage_redb::StorageHandle;

use super::session_view::ResidencyBudget;

/// Mutable connection material for one supervisor.
///
/// The stable [`ServerId`], storage namespace, limits and session ownership do
/// not change when a local daemon is replaced. Only this value is swapped.
#[derive(Clone, Debug)]
pub struct ConnectionSpec {
    /// Builds the adapter connection for that generation.
    pub connector: Arc<dyn Connector>,
}

/// Immutable configuration for one supervisor.
#[derive(Clone, Debug)]
pub struct SupervisorConfig {
    /// Locally generated server identity.
    pub server: ServerId,
    /// Initial mutable connection material.
    pub connection: ConnectionSpec,
    /// Session to open after the first successful connection.
    pub initial_session: Option<SessionKey>,
    /// Optional local cache writer. Sessions and loaded messages are offered
    /// here; the supervisor never waits for a cache commit.
    pub storage: Option<StorageHandle>,
    /// Retention of detailed views no reader currently holds.
    pub residency: ResidencyBudget,
}

/// Supervisor startup or channel failure.
#[derive(Clone, Copy, Debug, Eq, thiserror::Error, PartialEq)]
pub enum RuntimeError {
    /// The supervisor task has stopped.
    #[error("server supervisor has stopped")]
    SupervisorStopped,
}

/// Per-server network budget for bulk reads.
///
/// Chosen from the stress workload: enough permits that history, catalogs and
/// a handful of shell polls progress concurrently, while leaving headroom for
/// control work that bypasses the budget.
pub(super) const NETWORK_CONCURRENCY: usize = 8;

/// Urgent control requests (interrupt, permission/form replies) in flight.
pub const URGENT_CONCURRENCY: usize = 8;

/// Urgent requests allowed to wait locally before a typed overload.
pub const URGENT_PENDING_LIMIT: usize = 32;

/// Scenario requests (prompt, command, mutation, switch) in flight.
pub const SCENARIO_CONCURRENCY: usize = 8;

/// Scenario requests allowed to wait locally before a typed overload.
pub const SCENARIO_PENDING_LIMIT: usize = 64;

/// Deadline for network work the actor awaits inline (the connect barrier
/// and direct reads), matching the adapters' own request budgets. Without
/// it one hung call freezes command, input and completion processing, and
/// `Shutdown` sits unprocessed in the mailbox behind it.
pub(super) const ACTOR_NETWORK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Deadline for storage work the actor awaits inline. A wedged storage
/// worker must surface as an error, not freeze the actor.
pub(super) const ACTOR_STORAGE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Backstop for one tracked request's network work. A hung adapter call must
/// settle its request instead of holding a permit and its caller forever.
///
/// Adapters bound each wire call themselves, at 30 seconds, and one request
/// can make several of them (an import, a reconnect before a prompt). This
/// stays well above that, so it ends only calls that would never return.
pub(super) const REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);

/// Most commands held while a connection attempt runs. Attempts are bounded, so
/// this only limits what a client can pile up against a server that hangs.
pub(super) const MAX_WAITING_COMMANDS: usize = 256;

/// Most per-location catalog reads that may run at once during a refresh of
/// every cached location, so a reconnect does not crowd out other reads.
pub(super) const MAX_CONCURRENT_CATALOG_REFRESHES: usize = 4;

/// Deadline for the whole inline connect sequence (dial, info, session
/// listing and event-stream open). Each step keeps its own per-call bound,
/// but a slow server must not be able to spend one full bound per step and
/// freeze the actor for minutes: the sequence as a whole is bounded.
pub(super) const ACTOR_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// Reliable completion queue. Every operation acknowledgement has a reserved
/// path here; bounded capacity applies backpressure instead of dropping.
pub(super) const COMPLETION_QUEUE: usize = 256;

/// Advisory completion queue. Bounded separately so a burst of history or
/// shell-output results can only slow other advisory work.
pub(super) const ADVISORY_QUEUE: usize = 32;

/// Inspector read page size.
pub(super) const SHELL_INSPECT_LIMIT: u64 = 64 * 1024;

pub(super) const SESSION_PAGE_LIMIT: u32 = 200;
pub(super) const MAX_SESSION_PAGES: usize = 10;
