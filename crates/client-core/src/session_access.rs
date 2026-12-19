//! Captured access to one session's history, inspection and child operations.

use identity::OperationTarget;
use identity::SessionKey;
use projection::TranscriptItemId;
use runtime::ChildrenOutcome;
use runtime::HistoryOutcome;
use runtime::InspectionOutcome;
use runtime::RuntimeError;
use runtime::ServerHandle;
use std::fmt;

/// Access captured from the owning server's current catalog and connection.
///
/// Runtime revalidates the captured target for operations that mutate or read
/// a session binding. A caller must discard delayed presentation results when
/// its own connection or selection changes.
pub struct SessionAccess {
    target: OperationTarget,
    handle: ServerHandle,
}

impl fmt::Debug for SessionAccess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionAccess").finish_non_exhaustive()
    }
}

impl SessionAccess {
    pub(crate) fn new(target: OperationTarget, handle: ServerHandle) -> Self {
        Self { target, handle }
    }

    /// The session that owns these operations.
    #[must_use]
    pub fn session(&self) -> &SessionKey {
        self.target.session()
    }

    /// Loads an older page of the captured session's transcript.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError`] if the runtime fails the request.
    pub async fn load_older(self) -> Result<HistoryOutcome, RuntimeError> {
        self.handle.load_older(self.target).await
    }

    /// Reads full content for an item in the captured session.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError`] if the runtime fails the request.
    pub async fn inspect_item(
        self,
        item: TranscriptItemId,
    ) -> Result<InspectionOutcome, RuntimeError> {
        self.handle.inspect_item(self.target, item).await
    }

    /// Requests that foreground tools move into the background.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError`] if the runtime fails the request. The inner `String` carries the refusal the server reported.
    pub async fn background_tools(self) -> Result<Result<(), String>, RuntimeError> {
        self.handle.background_tools(self.target).await
    }

    /// Loads the captured session's children.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError`] if the runtime fails the request.
    pub async fn list_children(self) -> Result<ChildrenOutcome, RuntimeError> {
        self.handle
            .list_children_at(self.target, harness_api::SessionFilter::default())
            .await
    }

    /// Interrupts the captured child session.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError`] if the runtime fails the request. The inner `String` carries the refusal the server reported.
    pub async fn interrupt_child(self) -> Result<Result<(), String>, RuntimeError> {
        self.handle.interrupt_child(self.target).await
    }
}
