//! Identity and typed results for client application operations.
//!
//! Every operation a client starts is assigned one [`OperationId`] before it is
//! dispatched. The runtime's completion belongs to that identity even when the
//! reader has switched conversations, another operation settles first, or the
//! supervisor stops before classifying the request.
//!
//! A renderer may paint the result however it likes, but it never invents a new
//! identity or matches a completion to "the latest action".

use identity::SessionKey;
use runtime::RuntimeError;

use crate::settlement::action_scope;
use crate::settlement::ActionScope;

/// Monotonic identity of one application operation.
///
/// The counter is per coordinator and never persisted or sent on the wire. It
/// only needs to be unique among operations that may still settle.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct OperationId(u64);

impl OperationId {
    /// Builds an identity from the coordinator's counter.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// The counter value, used to wire admission queue entries.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Which application operation produced an outcome.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OperationKind {
    /// A prompt was submitted with Send, Queue or Steer delivery.
    Prompt,
    /// A named command was sent.
    NamedCommand,
    /// A compaction was requested.
    Compaction,
    /// A revert step.
    Revert,
    /// A shell command.
    Shell,
    /// A transient side question was asked without admitting a turn.
    SideQuestion,
    /// A durable inbox item was changed or cancelled.
    QueueMutation,
    /// One known background job was explicitly cancelled.
    JobCancel,
    /// An idle transition was presented to an eligible reader.
    MarkViewed,
    /// A session creation was requested.
    CreateSession,
    /// A session lifecycle mutation was requested.
    SessionMutation,
    /// The running turn was interrupted.
    Interrupt,
    /// A permission request was answered.
    PermissionReply,
    /// A form request was answered.
    FormReply,
    /// A form request owned by a location was answered.
    LocationFormReply,
    /// A form request owned by a location was cancelled.
    LocationFormCancel,
    /// A session-owned form request was cancelled.
    FormCancel,
    /// The session model was switched.
    ModelSwitch,
    /// The session agent was switched.
    AgentSwitch,
}

/// A dispatched operation's typed result, still carrying its origin identity.
#[non_exhaustive]
#[derive(Clone, Debug)]
pub struct OperationOutcome<T> {
    /// The identity assigned before dispatch.
    pub operation: OperationId,
    /// What kind of operation settled.
    pub kind: OperationKind,
    /// The session the operation was captured against, when it has one.
    pub session: Option<SessionKey>,
    /// The typed result. A stopped supervisor is a result, never a lost
    /// completion the caller has to reinterpret.
    pub result: Result<T, RuntimeError>,
}

impl<T> OperationOutcome<T> {
    /// Builds one settled result.
    #[must_use]
    pub fn new(
        operation: OperationId,
        kind: OperationKind,
        session: Option<SessionKey>,
        result: Result<T, RuntimeError>,
    ) -> Self {
        Self {
            operation,
            kind,
            session,
            result,
        }
    }

    /// Relationship between this operation's origin and the visible session.
    #[must_use]
    pub fn scope(&self, current: Option<&SessionKey>) -> ActionScope {
        action_scope(self.session.as_ref(), current)
    }
}

#[cfg(test)]
mod tests {
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::OperationId;
    use super::OperationKind;
    use super::OperationOutcome;
    use crate::settlement::ActionScope;

    fn session(name: &str) -> SessionKey {
        SessionKey::new(
            ServerId::new(),
            SessionId::try_new(name).expect("session id"),
        )
    }

    #[test]
    fn an_outcome_keeps_the_identity_that_started_it() {
        let outcome = OperationOutcome::new(
            OperationId::new(17),
            OperationKind::Prompt,
            Some(session("ses_a")),
            Ok(()),
        );
        assert_eq!(outcome.operation, OperationId::new(17));
        assert_eq!(outcome.kind, OperationKind::Prompt);
    }

    #[test]
    fn scope_compares_the_origin_with_the_visible_session() {
        let a = session("ses_a");
        let b = session("ses_b");
        let outcome = OperationOutcome::new(
            OperationId::new(1),
            OperationKind::Interrupt,
            Some(a.clone()),
            Ok(()),
        );
        assert_eq!(outcome.scope(Some(&a)), ActionScope::Current);
        assert_eq!(outcome.scope(Some(&b)), ActionScope::OtherSession);
    }
}
