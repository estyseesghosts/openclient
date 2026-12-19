//! The Codex implementation of the harness contract.
//!
//! One connection generation owns either one child, a private `codex app-server`
//! speaking newline-delimited JSON, or one socket to the daemon already
//! running. Codex owns its own
//! authentication, configuration, sandbox and storage: this crate never reads
//! or writes them, never answers a permission request by itself, and only ever
//! stops a child it started.
//!
//! The wire contract is the pinned release in `core/fixtures/codex`. JSON stays
//! inside this crate; everything leaving it is a `harness-api` value.

mod connection;
mod daemon;
mod file_uri;
mod goals;
mod incoming;
mod items;
mod mcp;
mod needs_external_setup;
mod process;
#[cfg(test)]
mod replay_tests;
mod replies;
mod review;
mod rpc;
mod socket;
mod state;
mod turn_diffs;
mod version;
mod wire;

pub use connection::CodexConnector;
pub use needs_external_setup::NEEDS_EXTERNAL_SETUP;
pub use process::CodexSettings;
pub use socket::daemon_listening;
pub use version::profile;
pub use version::supports_mcp_inventory;
pub use version::supports_native_goals;
pub use version::supports_native_review;
pub use version::VersionProfile;
pub use version::PROFILES;
pub use version::VERIFIED_VERSIONS;
pub use wire::SUPPORTED_VERSION;
