//! The `opencode.goal` plugin RPC (`get` and the `changed` event).
//!
//! The plugin publishes only a read method. Goals are written by the server's
//! own `/goal` command, so this module has no write types.

use serde::Deserialize;
use serde::Serialize;

/// RPC identifier of the goal plugin.
pub const GOAL_RPC_ID: &str = "opencode.goal";

/// Wire name of the goal change event.
pub const GOAL_CHANGED_EVENT: &str = "rpc.opencode.goal.changed";

/// Server-owned goal state for one session.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct GoalState {
    /// Goal identity.
    pub id: String,
    /// Objective text.
    pub objective: String,
    /// Lifecycle status.
    pub status: GoalStatus,
    /// Why the goal last changed.
    #[serde(default)]
    pub reason: Option<String>,
    /// Continuations sent since the goal was set or resumed.
    pub rounds: u64,
    /// The server's round backstop.
    #[serde(rename = "maxRounds")]
    pub max_rounds: u64,
}

/// Goal lifecycle.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum GoalStatus {
    /// The server keeps working toward it.
    Active,
    /// Stopped until resumed.
    Paused,
    /// Judged met.
    Complete,
    /// A status this build does not interpret.
    #[serde(other)]
    Unknown,
}

/// `rpc.call` response body for `opencode.goal/get`.
///
/// An absent `output` is not the same as a `null` goal: the field is required
/// to be present so a malformed reply cannot read as "no goal".
#[derive(Clone, Debug, Deserialize)]
pub struct GoalGetResponse {
    /// The goal, or `None` when the session has none.
    #[serde(deserialize_with = "Option::deserialize")]
    pub output: Option<GoalState>,
}

#[cfg(test)]
mod tests {
    use super::GoalGetResponse;
    use super::GoalStatus;

    #[test]
    fn null_goal_and_missing_output_are_different() {
        let none: GoalGetResponse =
            serde_json::from_str(r#"{"output":null}"#).expect("explicit no goal");
        assert!(none.output.is_none());
        assert!(serde_json::from_str::<GoalGetResponse>("{}").is_err());
    }

    #[test]
    fn goal_state_decodes_with_unknown_status() {
        let reply: GoalGetResponse = serde_json::from_str(
            r#"{"output":{"id":"g1","objective":"ship","status":"archived",
                "rounds":2,"maxRounds":50,"boot":"b","updatedAt":1}}"#,
        )
        .expect("goal");
        let goal = reply.output.expect("present");
        assert_eq!(goal.status, GoalStatus::Unknown);
        assert_eq!(goal.max_rounds, 50);
    }
}
