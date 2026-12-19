//! Codex app-server goal readback and explicit user mutations.

use harness_api::BackendError;
use harness_api::ErrorKind;
use harness_api::NativeGoal;
use harness_api::NativeGoalAction;
use harness_api::NativeGoalStatus;
use serde::Deserialize;
use serde_json::json;

use crate::connection::CodexConnection;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Goal {
    thread_id: String,
    objective: String,
    status: Status,
    token_budget: Option<u64>,
    tokens_used: u64,
    time_used_seconds: u64,
    created_at: i64,
    updated_at: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum Status {
    Active,
    Paused,
    Blocked,
    UsageLimited,
    BudgetLimited,
    Complete,
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
struct GoalRead {
    #[serde(deserialize_with = "Deserialize::deserialize")]
    goal: Option<Goal>,
}

/// Whether a `thread/goal/get` answer has the shape this adapter reads.
pub(crate) fn decodes_goal_read(value: &serde_json::Value) -> bool {
    serde_json::from_value::<GoalRead>(value.clone()).is_ok()
}

impl Goal {
    fn for_thread(self, thread: &str) -> Result<NativeGoal, BackendError> {
        if self.thread_id != thread {
            return Err(BackendError::decode(
                "Codex returned a goal for another thread",
            ));
        }
        Ok(NativeGoal::Tokens {
            objective: self.objective,
            status: match self.status {
                Status::Active => NativeGoalStatus::Active,
                Status::Paused => NativeGoalStatus::Paused,
                Status::Blocked => NativeGoalStatus::Blocked,
                Status::UsageLimited => NativeGoalStatus::UsageLimited,
                Status::BudgetLimited => NativeGoalStatus::BudgetLimited,
                Status::Complete => NativeGoalStatus::Complete,
                Status::Unknown => NativeGoalStatus::Unknown,
            },
            token_budget: self.token_budget,
            tokens_used: self.tokens_used,
            time_used_seconds: self.time_used_seconds,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

pub(crate) fn decode_update(
    thread: &str,
    value: &serde_json::Value,
) -> Result<NativeGoal, BackendError> {
    let goal: Goal = serde_json::from_value(value.clone())
        .map_err(|_| BackendError::decode("invalid Codex goal update"))?;
    goal.for_thread(thread)
}

impl CodexConnection {
    pub(crate) async fn read_native_goal(
        &self,
        thread: &str,
    ) -> Result<Option<NativeGoal>, BackendError> {
        if !self.live().await?.native_goals {
            return Err(BackendError::unsupported("Codex native goals"));
        }
        let result: GoalRead = self
            .ask("thread/goal/get", json!({ "threadId": thread }))
            .await?;
        result.goal.map(|goal| goal.for_thread(thread)).transpose()
    }

    pub(crate) async fn apply_native_goal(
        &self,
        thread: &str,
        action: &NativeGoalAction,
    ) -> Result<Option<NativeGoal>, BackendError> {
        if !self.live().await?.native_goals {
            return Err(BackendError::unsupported("Codex native goals"));
        }
        let mut params = json!({ "threadId": thread, "origin": "user" });
        match action {
            NativeGoalAction::Set {
                objective,
                token_budget,
            } => {
                if objective.trim().is_empty() {
                    return Err(BackendError::new(
                        ErrorKind::InvalidRequest,
                        "the goal is empty",
                    ));
                }
                params["objective"] = json!(objective);
                if let Some(budget) = token_budget {
                    let budget = i64::try_from(*budget)
                        .ok()
                        .filter(|budget| *budget > 0)
                        .ok_or_else(|| {
                            BackendError::new(
                                ErrorKind::InvalidRequest,
                                "invalid goal token budget",
                            )
                        })?;
                    params["tokenBudget"] = json!(budget);
                }
            }
            NativeGoalAction::Pause => params["status"] = json!("paused"),
            NativeGoalAction::Resume => params["status"] = json!("active"),
            NativeGoalAction::Clear => {
                self.call("thread/goal/clear", params).await?;
                return self.read_native_goal(thread).await;
            }
            _ => return Err(BackendError::unsupported("the requested goal action")),
        }
        let result: GoalRead = self.ask("thread/goal/set", params).await?;
        result.goal.map(|goal| goal.for_thread(thread)).transpose()
    }
}
