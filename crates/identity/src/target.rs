use serde::Deserialize;
use serde::Serialize;

use crate::epoch::BindingRevision;
use crate::epoch::ConnectionEpoch;
use crate::ids::LocationKey;
use crate::ids::ServerId;
use crate::keys::SessionKey;

/// A fully qualified command target plus the observations the command was
/// formed against.
///
/// Runtime code resolves the live registry entry and compares both tokens
/// immediately before dispatch. A mismatch means the caller selected against a
/// session that has moved or a connection that has been replaced; the command
/// must be rejected or re-confirmed, never silently re-targeted
/// (`docs/opencode/sessions.md`, dispatch algorithm).
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct OperationTarget {
    session: SessionKey,
    expected_binding: BindingRevision,
    expected_connection: ConnectionEpoch,
}

impl OperationTarget {
    /// Captures a target from a qualified selection.
    #[must_use]
    pub const fn new(
        session: SessionKey,
        expected_binding: BindingRevision,
        expected_connection: ConnectionEpoch,
    ) -> Self {
        Self {
            session,
            expected_binding,
            expected_connection,
        }
    }

    /// The qualified session.
    #[must_use]
    pub const fn session(&self) -> &SessionKey {
        &self.session
    }

    /// The binding revision observed when the command was formed.
    #[must_use]
    pub const fn expected_binding(&self) -> BindingRevision {
        self.expected_binding
    }

    /// The connection epoch observed when the command was formed.
    #[must_use]
    pub const fn expected_connection(&self) -> ConnectionEpoch {
        self.expected_connection
    }

    /// Returns true when the target still describes the supplied live state.
    #[must_use]
    pub fn is_current(&self, binding: BindingRevision, connection: ConnectionEpoch) -> bool {
        self.expected_binding == binding && self.expected_connection == connection
    }
}

/// A location-scoped command target.
///
/// Some server interactions belong to a project location rather than a
/// session, notably an MCP elicitation form. They still need the connection
/// they were observed on, but no session may be invented to carry them.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LocationTarget {
    server: ServerId,
    directory: LocationKey,
    expected_connection: ConnectionEpoch,
}

impl LocationTarget {
    /// Captures a target for one server location.
    #[must_use]
    pub const fn new(
        server: ServerId,
        directory: LocationKey,
        expected_connection: ConnectionEpoch,
    ) -> Self {
        Self {
            server,
            directory,
            expected_connection,
        }
    }

    /// Owning server.
    #[must_use]
    pub const fn server(&self) -> ServerId {
        self.server
    }

    /// Location in the server's own path spelling.
    #[must_use]
    pub const fn directory(&self) -> &LocationKey {
        &self.directory
    }

    /// The connection epoch observed when the command was formed.
    #[must_use]
    pub const fn expected_connection(&self) -> ConnectionEpoch {
        self.expected_connection
    }

    /// Returns true when the target still describes the live connection.
    #[must_use]
    pub fn is_current(&self, connection: ConnectionEpoch) -> bool {
        self.expected_connection == connection
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::ServerId;
    use crate::ids::SessionId;

    fn target(binding: u64, connection: u64) -> OperationTarget {
        let session = SessionKey::new(
            ServerId::new(),
            SessionId::try_new("ses_1").expect("valid session"),
        );
        OperationTarget::new(
            session,
            BindingRevision::new(binding),
            ConnectionEpoch::new(connection),
        )
    }

    #[test]
    fn a_moved_binding_invalidates_the_target() {
        let target = target(3, 1);

        assert!(target.is_current(BindingRevision::new(3), ConnectionEpoch::new(1)));
        assert!(!target.is_current(BindingRevision::new(4), ConnectionEpoch::new(1)));
    }

    #[test]
    fn a_replaced_connection_invalidates_the_target() {
        let target = target(3, 1);

        assert!(!target.is_current(BindingRevision::new(3), ConnectionEpoch::new(2)));
    }
}
