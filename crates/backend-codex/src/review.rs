//! Inline native reviews of an explicitly selected repository change.

use harness_api::BackendError;
use harness_api::ErrorKind;
use harness_api::NativeReviewTarget;
use harness_api::TurnId;
use identity::OperationTarget;
use serde::Deserialize;
use serde_json::json;

use crate::connection::CodexConnection;
use crate::wire::ThreadStatus;
use crate::wire::Turn;
use crate::wire::TurnStatus;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReviewStart {
    review_thread_id: String,
    turn: Turn,
}

/// Whether a `review/start` answer has the shape this adapter reads.
pub(crate) fn decodes_review_start(value: &serde_json::Value) -> bool {
    serde_json::from_value::<ReviewStart>(value.clone()).is_ok()
}

impl CodexConnection {
    pub(crate) async fn start_native_review(
        &self,
        target: &OperationTarget,
        changes: &NativeReviewTarget,
    ) -> Result<(), BackendError> {
        let change = match changes {
            NativeReviewTarget::UncommittedChanges => json!({ "type": "uncommittedChanges" }),
            NativeReviewTarget::BaseBranch(branch) if !branch.trim().is_empty() => {
                json!({ "type": "baseBranch", "branch": branch })
            }
            NativeReviewTarget::Commit(sha) if !sha.trim().is_empty() => {
                json!({ "type": "commit", "sha": sha })
            }
            _ => {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "the review needs explicit repository changes",
                ));
            }
        };
        let thread = self.target(target)?;
        if !self.live().await?.native_review {
            return Err(BackendError::unsupported("Codex native review"));
        }
        self.resume_for_change(&thread).await?;
        let revision = {
            let mut inner = self.shared.lock();
            let state = inner.thread(&thread);
            if state.is_busy() {
                return Err(BackendError::new(
                    ErrorKind::Busy,
                    "the thread is busy; wait before starting a review",
                ));
            }
            state.execution_revision
        };
        let reply: ReviewStart = self
            .ask(
                "review/start",
                json!({ "threadId": thread, "delivery": "inline", "target": change }),
            )
            .await?;
        if reply.review_thread_id != thread
            || TurnId::try_new(target.session().clone(), &reply.turn.id).is_err()
        {
            return Err(BackendError::decode(
                "Codex returned an invalid review turn",
            ));
        }
        if reply.turn.status == TurnStatus::InProgress {
            let mut inner = self.shared.lock();
            let state = inner.thread(&thread);
            if state.execution_revision == revision
                && state.finished.as_deref() != Some(reply.turn.id.as_str())
            {
                state.active = Some(reply.turn.id);
                state.status = Some(ThreadStatus::Active);
            }
        }
        Ok(())
    }
}
