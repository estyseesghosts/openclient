//! Exact, user-initiated mutations for the advertised OpenCode goal plugin.

use harness_api::BackendError;
use harness_api::ErrorKind;
use harness_api::NativeGoal;
use harness_api::NativeGoalAction;
use identity::OperationTarget;
use protocol_v2::GoalState;
use protocol_v2::GoalStatus;
use transport::OpenCodeClient;
use transport::TransportError;

use crate::connection::backend_error;
use crate::session_values;

fn arguments(action: &NativeGoalAction) -> Result<String, BackendError> {
    match action {
        NativeGoalAction::Set {
            objective,
            token_budget: None,
        } => {
            let objective = objective.trim();
            if objective.is_empty()
                || ["pause", "resume", "clear"]
                    .iter()
                    .any(|verb| objective.eq_ignore_ascii_case(verb))
            {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "the objective must be nonempty and distinct from a goal command",
                ));
            }
            // The plugin strips the outside quote pair before interpreting arguments.
            Ok(format!("\"{objective}\""))
        }
        NativeGoalAction::Pause => Ok("pause".into()),
        NativeGoalAction::Resume => Ok("resume".into()),
        NativeGoalAction::Clear => Ok("clear".into()),
        _ => Err(BackendError::unsupported(
            "the requested OpenCode goal action",
        )),
    }
}

fn before_dispatch(error: TransportError) -> BackendError {
    let error = backend_error(error);
    if error.kind.admission_unknown() {
        BackendError::new(ErrorKind::Busy, error.message)
    } else {
        error
    }
}

fn confirms(
    action: &NativeGoalAction,
    previous: Option<&GoalState>,
    current: Option<&GoalState>,
) -> bool {
    match (action, current) {
        (NativeGoalAction::Set { objective, .. }, Some(goal)) => {
            goal.objective == objective.trim() && previous.is_none_or(|old| old.id != goal.id)
        }
        // Only a real transition confirms: pausing an already-paused
        // goal (or resuming a complete one) is a no-op the plugin
        // refuses, so readback in the target state alone must not
        // report success for an action that did nothing.
        (NativeGoalAction::Pause, Some(goal)) => {
            goal.status == GoalStatus::Paused
                && previous.is_some_and(|old| old.id == goal.id && old.status == GoalStatus::Active)
        }
        (NativeGoalAction::Resume, Some(goal)) => {
            goal.status == GoalStatus::Active
                && previous.is_some_and(|old| old.id == goal.id && old.status == GoalStatus::Paused)
        }
        (NativeGoalAction::Clear, None) => true,
        _ => false,
    }
}

pub(crate) async fn change(
    client: &OpenCodeClient,
    target: &OperationTarget,
    action: &NativeGoalAction,
) -> Result<Option<NativeGoal>, BackendError> {
    let arguments = arguments(action)?;
    let session = target.session();
    let record = client.get_session(session).await.map_err(before_dispatch)?;
    if &record.id != session.session() {
        return Err(BackendError::new(
            ErrorKind::Conflict,
            "the server returned another session",
        ));
    }
    let directory = record.location.directory.as_str();
    let commands = client
        .list_commands(directory)
        .await
        .map_err(before_dispatch)?;
    if !commands.iter().any(|command| command.name == "goal") {
        return Err(BackendError::unsupported(
            "OpenCode goal command at this location",
        ));
    }
    let before = client
        .get_goal(session, directory)
        .await
        .map_err(before_dispatch)?;
    client
        .run_command(target, "goal", &arguments, &[], &[], None)
        .await
        .map_err(backend_error)?;
    let after = client.get_goal(session, directory).await.map_err(|error| {
        BackendError::decode(format!(
            "the goal action was admitted but readback failed: {}",
            backend_error(error).message
        ))
    })?;
    if !confirms(action, before.as_ref(), after.as_ref()) {
        return Err(BackendError::decode(
            "OpenCode goal readback did not confirm the requested change",
        ));
    }
    Ok(after
        .as_ref()
        .map(session_values::goal_state)
        .map(NativeGoal::Rounds))
}

#[cfg(test)]
mod tests {
    use super::confirms;
    use harness_api::NativeGoalAction;
    use protocol_v2::GoalState;
    use protocol_v2::GoalStatus;

    fn goal(status: GoalStatus) -> GoalState {
        GoalState {
            id: "goal_1".into(),
            objective: "ship it".into(),
            status,
            reason: None,
            rounds: 0,
            max_rounds: 12,
        }
    }

    #[test]
    fn pause_and_resume_require_a_real_transition() {
        let active = goal(GoalStatus::Active);
        let paused = goal(GoalStatus::Paused);
        let complete = goal(GoalStatus::Complete);

        assert!(confirms(
            &NativeGoalAction::Pause,
            Some(&active),
            Some(&paused)
        ));
        assert!(confirms(
            &NativeGoalAction::Resume,
            Some(&paused),
            Some(&active)
        ));
        assert!(
            !confirms(&NativeGoalAction::Pause, Some(&paused), Some(&paused)),
            "pausing an already-paused goal is a no-op, not a confirmation"
        );
        assert!(
            !confirms(&NativeGoalAction::Resume, Some(&active), Some(&active)),
            "resuming an already-active goal is a no-op, not a confirmation"
        );
        assert!(
            !confirms(&NativeGoalAction::Resume, Some(&complete), Some(&active)),
            "resuming a complete goal must not confirm"
        );
        assert!(
            !confirms(&NativeGoalAction::Pause, None, Some(&paused)),
            "a goal that appeared during pause is not this action's transition"
        );
    }
}
