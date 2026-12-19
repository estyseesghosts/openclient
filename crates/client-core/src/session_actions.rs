//! Session lifecycle actions captured against their owning server.

use harness_api::ModelRef;
use identity::LocationKey;
use identity::MessageId;
use identity::OperationTarget;
use identity::SessionKey;
use runtime::supervisor::ArchiveChange;
use runtime::CreateSessionOutcome;
use runtime::ServerHandle;
use runtime::SessionMutationOutcome;

use crate::navigation::NavigationIntent;
use crate::operation::OperationId;
use crate::operation::OperationKind;
use crate::operation::OperationOutcome;
use std::fmt;

/// A session binding captured when the reader starts a deferred action.
///
/// A later confirmation is refused if its supervisor, connection or session
/// binding has changed. Callers cannot manufacture or alter the authority.
#[derive(Clone)]
pub struct SessionActionTarget {
    pub(crate) target: OperationTarget,
    pub(crate) handle: ServerHandle,
}

impl fmt::Debug for SessionActionTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionActionTarget")
            .finish_non_exhaustive()
    }
}

impl SessionActionTarget {
    /// The qualified session to which this action belongs.
    #[must_use]
    pub fn session(&self) -> &SessionKey {
        self.target.session()
    }

    /// Whether this binding describes the session shown in a snapshot.
    #[must_use]
    pub fn matches_snapshot(&self, snapshot: &runtime::ServerSnapshot) -> bool {
        snapshot.server == self.session().server()
            && snapshot.sessions.iter().any(|summary| {
                &summary.key == self.session()
                    && self.target.is_current(summary.binding, snapshot.epoch)
            })
    }
}

/// A session creation captured with the route from which it may navigate.
#[must_use]
pub struct PreparedCreateSession {
    agent: Option<String>,
    operation: OperationId,
    intent: NavigationIntent,
    directory: LocationKey,
    model: Option<ModelRef>,
    policy: Option<harness_api::PermissionPolicy>,
    title: Option<String>,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedCreateSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedCreateSession")
            .finish_non_exhaustive()
    }
}

impl PreparedCreateSession {
    /// Starts the new session with this agent.
    pub fn with_agent(mut self, agent: Option<String>) -> Self {
        self.agent = agent;
        self
    }

    /// Requests this permission policy for the new session.
    pub fn with_permission_policy(mut self, policy: Option<harness_api::PermissionPolicy>) -> Self {
        self.policy = policy;
        self
    }

    pub(crate) fn new(
        operation: OperationId,
        intent: NavigationIntent,
        directory: LocationKey,
        model: Option<ModelRef>,
        title: Option<String>,
        handle: ServerHandle,
    ) -> Self {
        Self {
            agent: None,
            operation,
            intent,
            directory,
            model,
            policy: None,
            title,
            handle,
        }
    }

    /// The captured route and connection used to decide whether to navigate.
    #[must_use]
    pub const fn navigation_intent(&self) -> &NavigationIntent {
        &self.intent
    }

    /// Sends the creation once and preserves the runtime's classified result.
    pub async fn dispatch(self) -> OperationOutcome<CreateSessionOutcome> {
        let result = self
            .handle
            .create_session_with_policy_at(
                self.intent.epoch,
                self.directory,
                (self.model, self.agent),
                self.policy,
                self.title,
            )
            .await;
        OperationOutcome::new(self.operation, OperationKind::CreateSession, None, result)
    }
}

/// One server-owned session lifecycle change.
#[derive(Clone, Debug)]
pub enum SessionMutation {
    /// Change the session title.
    Rename {
        /// The new title.
        title: String,
    },
    /// Archive or restore the session.
    Archive {
        /// Whether the session should be archived.
        archived: bool,
    },
    /// Delete the session and its server-cascaded descendants.
    Delete,
    /// Fork the session, optionally before a particular message.
    Fork {
        /// The message before which to fork, or the full history.
        before: Option<MessageId>,
    },
    /// Move the session to another project directory.
    Move {
        /// Destination directory in the server's spelling.
        destination: LocationKey,
    },
}

/// A lifecycle change with a qualified target and optional fork route.
#[must_use]
pub struct PreparedSessionMutation {
    operation: OperationId,
    session: SessionKey,
    target: OperationTarget,
    mutation: SessionMutation,
    intent: Option<NavigationIntent>,
    handle: ServerHandle,
}

impl fmt::Debug for PreparedSessionMutation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedSessionMutation")
            .finish_non_exhaustive()
    }
}

impl PreparedSessionMutation {
    pub(crate) fn new(
        operation: OperationId,
        session: SessionKey,
        target: OperationTarget,
        mutation: SessionMutation,
        intent: Option<NavigationIntent>,
        handle: ServerHandle,
    ) -> Self {
        Self {
            operation,
            session,
            target,
            mutation,
            intent,
            handle,
        }
    }

    /// A fork's captured route and connection, or `None` for other mutations.
    #[must_use]
    pub const fn navigation_intent(&self) -> Option<&NavigationIntent> {
        self.intent.as_ref()
    }

    /// Sends the change once and returns its classified runtime outcome.
    pub async fn dispatch(self) -> OperationOutcome<SessionMutationOutcome> {
        let result = match self.mutation {
            SessionMutation::Rename { title } => {
                self.handle.rename_session(self.target, title).await
            }
            SessionMutation::Archive { archived } => {
                let change = if archived {
                    ArchiveChange::Archive
                } else {
                    ArchiveChange::Restore
                };
                self.handle.archive_session(self.target, change).await
            }
            SessionMutation::Delete => self.handle.delete_session(self.target).await,
            SessionMutation::Fork { before } => self.handle.fork_session(self.target, before).await,
            SessionMutation::Move { destination } => {
                self.handle.move_session(self.target, destination).await
            }
        };
        OperationOutcome::new(
            self.operation,
            OperationKind::SessionMutation,
            Some(self.session),
            result,
        )
    }
}
