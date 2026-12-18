//! Classifying composer text against what the coordinator knows now.

use std::sync::Arc;

use identity::SessionKey;
use runtime::ConnectionStatus;
use runtime::ServerSnapshot;

use super::ClientCoordinator;
use crate::composer_intent::classify;
use crate::composer_intent::CommandCatalog;
use crate::composer_intent::ComposerAttachments;
use crate::composer_intent::ComposerIntent;
use crate::composer_intent::IntentContext;

impl<D> ClientCoordinator<D> {
    /// Classifies the text submitted for `session`, or with no session open.
    #[must_use]
    pub fn composer_intent(
        &self,
        session: Option<&SessionKey>,
        text: &str,
        attachments: ComposerAttachments,
    ) -> ComposerIntent {
        let server = session
            .map(SessionKey::server)
            .or_else(|| self.navigation.server());
        let snapshot = server.and_then(|server| self.servers.snapshot(server));
        classify(
            text,
            IntentContext {
                has_session: session.is_some(),
                connected: snapshot
                    .as_deref()
                    .is_some_and(|snapshot| snapshot.status == ConnectionStatus::Ready),
                has_attachments: attachments == ComposerAttachments::Attached,
                catalog: command_catalog(snapshot.as_ref(), session),
                capabilities: snapshot
                    .as_deref()
                    .filter(|snapshot| snapshot.status == ConnectionStatus::Ready)
                    .map(|snapshot| snapshot.capabilities),
            },
        )
    }
}

/// The published commands belong to the location of the conversation the server
/// is showing, so they are current only for that conversation while connected.
/// An empty list cannot be told apart from one not yet loaded.
#[must_use]
pub fn command_catalog<'a>(
    snapshot: Option<&'a Arc<ServerSnapshot>>,
    session: Option<&SessionKey>,
) -> CommandCatalog<'a> {
    match snapshot {
        Some(snapshot)
            if snapshot.status == ConnectionStatus::Ready
                && !snapshot.commands.is_empty()
                && snapshot
                    .active
                    .as_ref()
                    .is_some_and(|active| Some(&active.key) == session) =>
        {
            CommandCatalog::Current(&snapshot.commands)
        }
        _ => CommandCatalog::Unavailable,
    }
}
