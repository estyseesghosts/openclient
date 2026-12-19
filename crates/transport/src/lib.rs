//! HTTP/SSE transport for one OpenCode v2 server.
//!
//! The transport knows an immutable endpoint, a connection epoch, one
//! credential and its own concurrency/time limits. It does not know about
//! sessions, UI state or a global "current server". Every call takes a
//! qualified key and rejects targets belonging to another server.
//!
//! SSE is a lossy stream. This crate parses frames and decodes envelopes; it
//! does not pretend missed events are recoverable.

pub mod auth;
pub mod client;
pub mod endpoint;
pub mod error;
pub mod pairing;
pub mod sse;

pub use auth::Credential;
pub use auth::SecretString;
pub use client::ClientLimits;
pub use client::EventStream;
pub use client::FileBytes;
pub use client::FsEntry;
pub use client::JobInfo;
pub use client::MessageQuery;
pub use client::NewSession;
pub use client::OpenCodeClient;
pub use client::ParentFilter;
pub use client::PromptDraft;
pub use client::RawMessagePage;
pub use client::SessionLogMode;
pub use client::SessionLogStream;
pub use client::SessionOrder;
pub use client::SessionQuery;
pub use client::SseStream;
pub use client::StatsQuery;
pub use endpoint::EndpointError;
pub use endpoint::ServerEndpoint;
pub use endpoint::TransportSecurity;
pub use error::TransportError;
pub use pairing::PairingLink;
pub use pairing::PairingLinkError;
pub use sse::SseEvent;
pub use sse::SseParser;
