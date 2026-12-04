//! Deterministic fake OpenCode v2 server.
//!
//! It implements the pinned wire shapes for the operations the client
//! exercises, and exposes scripted event emission. It is a test utility, not a
//! protocol authority: every shape is checked against `fixtures/opencode-v2`.

pub mod server;

pub use server::FakeServer;
pub use server::FakeServerState;
