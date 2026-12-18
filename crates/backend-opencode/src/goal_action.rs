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
            // The outer quotes only protect whitespace from the
            // plugin's argument splitting; nothing in this crate
            // pins escaping semantics for embedded quotes or
            // backslashes, and guessing either way (strip-only
            // leaves them verbatim, a tokenizer breaks on them)
            // can corrupt the objective. Refuse objectives the
            // quoting cannot carry unambiguously.
            if objective.contains('"') || objective.contains('\\') {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "the objective must not contain quotes or backslashes",
                ));
            }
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

/// Maps a refused `/goal` dispatch. OpenCode's server encodes its internal
/// `Command.NotFoundError` as the wire tag `CommandNotFoundError` (see
/// fixtures/opencode-v2/openapi-v2.4.3.json), which means the command does not
/// exist there, so nothing was admitted and the action is
/// unsupported rather than a failed mutation.
fn dispatch_error(error: TransportError) -> BackendError {
    if error.wire_tag.as_deref() == Some("CommandNotFoundError") {
        return BackendError::unsupported("OpenCode goal command at this location");
    }
    backend_error(error)
}

fn confirms(
    action: &NativeGoalAction,
    previous: Option<&GoalState>,
    current: Option<&GoalState>,
) -> bool {
    match (action, current) {
        (NativeGoalAction::Set { objective, .. }, Some(goal)) => {
            // Confirm on a real transition, not only an id change:
            // the plugin may update an existing goal in place
            // keeping its id, which changes the objective under the
            // same id. A re-set of the same objective under a new
            // id is a transition too; an identical goal is not.
            goal.objective == objective.trim()
                && previous.is_none_or(|old| old.objective != goal.objective || old.id != goal.id)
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
        // Only a real transition confirms, as for Pause/Resume:
        // clearing when there was no goal is a refused no-op, not
        // a successful clear.
        (NativeGoalAction::Clear, None) => previous.is_some(),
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
        // A fresh session can omit its command catalog until OpenCode loads
        // it, so one refresh comes first. If goal is still absent, dispatch
        // anyway: OpenCode answers CommandNotFoundError for a command it lacks, and
        // that maps to unsupported below, before anything is admitted.
        client
            .list_commands(directory)
            .await
            .map_err(before_dispatch)?;
    }
    let before = client
        .get_goal(session, directory)
        .await
        .map_err(before_dispatch)?;
    client
        .run_command(target, "goal", &arguments, &[], &[], None)
        .await
        .map_err(dispatch_error)?;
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
    fn set_and_clear_require_a_real_transition() {
        use super::arguments;
        use harness_api::NativeGoalAction;

        let before = goal(GoalStatus::Active);
        let mut updated = goal(GoalStatus::Active);
        updated.objective = "new objective".to_owned();
        let set_new = NativeGoalAction::Set {
            objective: "new objective".to_owned(),
            token_budget: None,
        };
        assert!(
            confirms(&set_new, Some(&before), Some(&updated)),
            "an in-place update keeping its id confirms when the objective changed"
        );
        let set_same = NativeGoalAction::Set {
            objective: "ship it".to_owned(),
            token_budget: None,
        };
        assert!(
            !confirms(&set_same, Some(&before), Some(&before)),
            "re-setting the identical goal confirms nothing"
        );
        let mut recreated = goal(GoalStatus::Active);
        recreated.id = "goal_2".to_owned();
        assert!(
            confirms(&set_same, Some(&before), Some(&recreated)),
            "a fresh goal id for the same objective is a transition"
        );
        assert!(confirms(&set_same, None, Some(&before)));
        assert!(
            confirms(&NativeGoalAction::Clear, Some(&before), None),
            "clearing an existing goal confirms"
        );
        assert!(
            !confirms(&NativeGoalAction::Clear, None, None),
            "clearing no goal is a no-op, not a confirmation"
        );
        // Quoting carries whitespace only; embedded quotes are refused.
        assert_eq!(
            arguments(&NativeGoalAction::Set {
                objective: "ship the thing".to_owned(),
                token_budget: None,
            })
            .expect("plain objective quotes"),
            "\"ship the thing\""
        );
        assert!(
            arguments(&NativeGoalAction::Set {
                objective: "say \"hi\" now".to_owned(),
                token_budget: None,
            })
            .is_err(),
            "an objective with embedded quotes is refused, not misquoted"
        );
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

    mod dispatch {
        use fake_opencode::server::FakeConfig;
        use fake_opencode::FakeServer;
        use harness_api::ErrorKind;
        use harness_api::NativeGoalAction;
        use identity::BindingRevision;
        use identity::ConnectionEpoch;
        use identity::OperationTarget;
        use identity::ServerId;
        use identity::SessionId;
        use identity::SessionKey;
        use serde_json::json;
        use transport::ClientLimits;
        use transport::OpenCodeClient;
        use transport::ServerEndpoint;
        use transport::TransportSecurity;

        use super::super::change;

        fn session_payload() -> serde_json::Value {
            json!({
                "id": "ses_shared",
                "projectID": "prj_shared",
                "agent": "build",
                "model": {"id": "model", "providerID": "provider"},
                "cost": 0.0,
                "tokens": {
                    "input": 0, "output": 0, "reasoning": 0,
                    "cache": {"read": 0, "write": 0}
                },
                "time": {"created": 1.0, "updated": 2.0},
                "title": "Shared session",
                "location": {"directory": "/srv/repo"},
                "outcome": "succeeded"
            })
        }

        fn goal_command() -> serde_json::Value {
            json!({"name": "goal", "description": "Set or inspect the session goal"})
        }

        async fn start(settings: FakeConfig) -> (FakeServer, OpenCodeClient, OperationTarget) {
            let server = FakeServer::start(settings).await.expect("fake server");
            let server_id = ServerId::new();
            let epoch = ConnectionEpoch::new(1);
            let endpoint =
                ServerEndpoint::parse(&server.base_url(), TransportSecurity::AllowPlaintext)
                    .expect("plaintext test endpoint");
            let client =
                OpenCodeClient::new(server_id, epoch, endpoint, None, ClientLimits::default())
                    .expect("client");
            let session = SessionKey::new(
                server_id,
                SessionId::try_new("ses_shared").expect("session id"),
            );
            let target = OperationTarget::new(session, BindingRevision::new(1), epoch);
            (server, client, target)
        }

        fn set_goal() -> NativeGoalAction {
            NativeGoalAction::Set {
                objective: "ship it".to_owned(),
                token_budget: None,
            }
        }

        #[tokio::test]
        async fn a_stale_command_catalog_is_refreshed_before_goal_dispatch() {
            let settings = FakeConfig {
                sessions: vec![session_payload()],
                commands: vec![goal_command()],
                goal_commands: true,
                stale_command_lists: 1,
                ..FakeConfig::default()
            };
            let (server, client, target) = start(settings).await;
            let goal = change(&client, &target, &set_goal())
                .await
                .expect("the refreshed catalog admits /goal");
            assert!(goal.is_some(), "readback confirms the new goal");
            {
                let state = server.state();
                let locked = state.lock().await;
                assert_eq!(
                    locked.command_list_reads, 2,
                    "one refresh after the stale read"
                );
                assert_eq!(locked.command_runs.len(), 1, "/goal was dispatched once");
            }
            server.shutdown();
        }

        #[tokio::test]
        async fn a_command_the_server_does_not_know_maps_to_unsupported() {
            let settings = FakeConfig {
                sessions: vec![session_payload()],
                commands: vec![goal_command()],
                goal_command_not_found: true,
                ..FakeConfig::default()
            };
            let (server, client, target) = start(settings).await;
            let error = change(&client, &target, &set_goal())
                .await
                .expect_err("a CommandNotFoundError command is not admitted");
            assert_eq!(error.kind, ErrorKind::Incompatible);
            assert_eq!(
                error.message,
                "this harness does not support OpenCode goal command at this location"
            );
            {
                let state = server.state();
                let locked = state.lock().await;
                assert!(locked.command_runs.is_empty(), "nothing was admitted");
            }
            server.shutdown();
        }
    }
}
