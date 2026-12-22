//! The local OpenCode service: find the CLI, attach, and start only when the
//! attach policy permits it.
//!
//! This crate is the single place in the core that starts an OS process for
//! OpenCode. It is separate from `runtime` (a network actor that never starts
//! anything) and from every renderer. The decisions come from
//! [`profiles::plan_attach`] and [`profiles::after_probe`]; this crate only
//! carries them out.
//!
//! - [`cli`] finds an installed `opencode` (bounded `--version`, no disk
//!   crawl).
//! - [`ensure`] runs `opencode service start` / `restart` once, shared by
//!   concurrent callers, and verifies the result through the registration
//!   and `/api/info` PID, never through the command's output.
//! - [`attach_local`] runs the policy loop for a local request.
//!
//! Nothing here ever stops a service: OpenCode's service is shared by every
//! frontend, and leaving one only drops its connection.
//!
//! A separate process (Margarita, `sandcat-cli`, a test harness) calls
//! [`attach_local`] with its own store, secret store and permission; it needs
//! no desktop code. See `docs/reusing-the-core.md`, section 7.

pub mod cli;
pub mod ensure;

pub(crate) mod process;

mod attach;

pub use attach::attach_local;
pub use attach::LocalAttach;
pub use attach::LocalAttachError;
pub use attach::LocalAttached;

#[cfg(all(test, unix))]
mod test_script;
#[cfg(test)]
mod tests;
