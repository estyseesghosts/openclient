//! Captured access to one session's history, inspection and child operations.

use identity::OperationTarget;
use identity::SessionKey;
use projection::TranscriptItemId;
use runtime::ChildrenOutcome;
use runtime::HistoryOutcome;
use runtime::InspectionOutcome;
use runtime::RuntimeError;
use runtime::ServerHandle;

/// Access captured from the owning server's current catalog and connection.
///
/// Runtime revalidates the captured target for operations that mutate or read
/// a session binding. A caller must discard delayed presentation results when
/// its own connection or selection changes.
pub struct SessionAccess {
    target: OperationTarget,
    handle: ServerHandle,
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
    pub async fn load_older(self) -> Result<HistoryOutcome, RuntimeError> {
        self.handle.load_older(self.target).await
    }

    /// Reads full content for an item in the captured session.
    pub async fn inspect_item(
        self,
        item: TranscriptItemId,
    ) -> Result<InspectionOutcome, RuntimeError> {
        self.handle.inspect_item(self.target, item).await
    }

    /// Requests that foreground tools move into the background.
    pub async fn background_tools(self) -> Result<Result<(), String>, RuntimeError> {
        self.handle.background_tools(self.target).await
    }

    /// Loads the captured session's children.
    pub async fn list_children(self) -> Result<ChildrenOutcome, RuntimeError> {
        self.handle.list_children_at(self.target).await
    }

    /// Interrupts the captured child session.
    pub async fn interrupt_child(self) -> Result<Result<(), String>, RuntimeError> {
        self.handle.interrupt_child(self.target).await
    }
}
