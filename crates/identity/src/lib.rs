//! Qualified identity types for a multi-server OpenCode v2 client.
//!
//! Every server-scoped target is expressed as a locally generated [`ServerId`]
//! paired with upstream identifiers. No upstream identifier is meaningful on
//! its own: servers may report identical session, message, project and request
//! IDs (see `docs/opencode/sessions.md`). These types exist so a bare upstream
//! string cannot cross a runtime, storage or presentation boundary by accident.
//!
//! Identity invariants:
//!
//! - [`ServerId`] is generated locally and never derived from a URL or label.
//! - [`SessionKey`] and its descendants are always qualified by `ServerId`.
//! - [`LocationKey`] preserves the server's own path spelling. The frontend's
//!   operating system never normalizes a remote path.
//! - [`ConnectionEpoch`] and [`BindingRevision`] are observation tokens, not
//!   identities. They are compared, never merged.

mod epoch;
mod error;
mod ids;
mod keys;
mod target;

pub use epoch::{BindingRevision, ConnectionEpoch, ViewGeneration};
pub use error::IdentityError;
pub use ids::{
    FormId, LocationKey, MessageId, PartId, PermissionId, ProjectId, ServerAlias, ServerId,
    SessionId, ToolCallId,
};
pub use keys::{MessageKey, PartKey, ProjectKey, SessionKey, ToolCallKey};
pub use target::LocationTarget;
pub use target::OperationTarget;
