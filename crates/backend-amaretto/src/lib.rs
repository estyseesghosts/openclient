//! The Amaretto implementation of the harness contract.
//!
//! Connecting dials the Amaretto daemon Unix socket. With a Tokio
//! runtime present, the hello handshake from the shared proto crate
//! runs as a spawned task and the connection awaits it on first use,
//! so a caller on a current-thread runtime never blocks its only
//! thread while an in-process daemon needs it; with no runtime,
//! connect completes the handshake blocking, as it always has. The
//! post-hello stream
//! then belongs to the transport (see `transport`), and the
//! connection speaks sessions, history, prompts, interactions and
//! catalogs over it. Nothing here starts a daemon: it only ever
//! attaches to the socket in the profile.

mod catalog;
mod connection;
mod conversation;
mod interactions;
mod operations;
mod transport;

mod connector;
#[cfg(all(test, unix))]
mod tests;

pub use connection::AmarettoConnection;
pub use operations::CheckpointInfo;
pub use operations::RewindOutcome;

pub use connector::default_socket_path;
#[cfg(test)]
pub(crate) use connector::default_socket_path_from;
pub use connector::probe_daemon;
pub use connector::AmarettoConnector;
pub use connector::DaemonProbe;
pub use connector::SocketPathError;
