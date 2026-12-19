//! Identity and typed results for client application operations.
//!
//! Every operation a client starts is assigned one [`OperationId`] before it is
//! dispatched. The runtime's completion belongs to that identity even when the
//! reader has switched conversations, another operation settles first, or the
//! supervisor stops before classifying the request.
//!
//! A renderer may paint the result however it likes, but it never invents a new
//! identity or matches a completion to "the latest action".

use harness_api::Feature;
use identity::SessionKey;
use runtime::Capabilities;
use runtime::Capability;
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
    /// A history revert: later turns are dropped without a file revert.
    HistoryRevert,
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
    /// The file changes of recent turns were undone.
    FileUndo,
    /// Undone file changes were redone.
    FileRedo,
    /// The session's permission mode was set.
    PermissionMode,
    /// The session's permission policy was set.
    PermissionPolicySet,
}

impl OperationKind {
    /// The harness feature this operation cannot run without, when one
    /// gates it. A durable queue change needs the inbox; a harness that
    /// only steers (no inbox) must never prepare one. Prompt, interrupt
    /// and the session lifecycle kinds are gated at their own prepare
    /// sites, so they name no feature here.
    #[must_use]
    pub const fn required_feature(self) -> Option<Feature> {
        match self {
            Self::Revert => Some(Feature::Rewind),
            Self::HistoryRevert => Some(Feature::HistoryRevert),
            Self::Compaction => Some(Feature::Compaction),
            Self::SideQuestion => Some(Feature::SideQuestions),
            Self::QueueMutation => Some(Feature::Inbox),
            Self::JobCancel => Some(Feature::Jobs),
            Self::Shell => Some(Feature::Shell),
            Self::MarkViewed => Some(Feature::ReadReceipts),
            Self::PermissionReply | Self::FormReply | Self::FormCancel => {
                Some(Feature::Interactions)
            }
            Self::LocationFormReply | Self::LocationFormCancel => Some(Feature::LocationForms),
            Self::ModelSwitch => Some(Feature::ModelSelection),
            Self::AgentSwitch => Some(Feature::AgentSelection),
            Self::FileUndo | Self::FileRedo => Some(Feature::FileUndo),
            Self::PermissionMode => Some(Feature::PermissionMode),
            Self::PermissionPolicySet => Some(Feature::PermissionPolicySet),
            Self::Prompt
            | Self::SessionMutation
            | Self::NamedCommand
            | Self::CreateSession
            | Self::Interrupt => None,
        }
    }

    /// Whether a snapshot's capabilities support this operation. Only an
    /// explicitly unsupported feature refuses; unknown state is left to
    /// the runtime, which revalidates before sending.
    #[must_use]
    pub fn supported_by(self, capabilities: Capabilities) -> bool {
        self.required_feature()
            .is_none_or(|feature| capabilities.state(feature) != Capability::Unsupported)
    }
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
    fn queue_and_revert_kinds_name_their_gating_features() {
        use harness_api::Feature;
        use runtime::Capabilities;

        assert_eq!(
            OperationKind::QueueMutation.required_feature(),
            Some(Feature::Inbox)
        );
        assert_eq!(
            OperationKind::Revert.required_feature(),
            Some(Feature::Rewind)
        );
        assert_eq!(
            OperationKind::HistoryRevert.required_feature(),
            Some(Feature::HistoryRevert)
        );
        assert_eq!(OperationKind::Prompt.required_feature(), None);
        // A default snapshot declares nothing, so every feature reads as
        // unsupported there and gated kinds refuse while ungated kinds pass.
        let capabilities = Capabilities::default();
        assert!(!OperationKind::QueueMutation.supported_by(capabilities));
        assert!(!OperationKind::Revert.supported_by(capabilities));
        assert!(OperationKind::Prompt.supported_by(capabilities));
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

#[cfg(test)]
mod session_change_kind_tests {
    use super::OperationKind;
    use harness_api::Feature;

    #[test]
    fn file_undo_and_permission_mode_name_their_features() {
        assert_eq!(
            OperationKind::FileUndo.required_feature(),
            Some(Feature::FileUndo)
        );
        assert_eq!(
            OperationKind::FileRedo.required_feature(),
            Some(Feature::FileUndo)
        );
        assert_eq!(
            OperationKind::PermissionMode.required_feature(),
            Some(Feature::PermissionMode)
        );
    }
}
