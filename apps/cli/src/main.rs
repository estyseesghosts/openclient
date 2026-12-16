//! Command-line client over the shared Sandcat core.
//!
//! It never stops the OpenCode service, and starts one only under
//! `--start-server`. Leaving early leaves the session running on the server.

mod args;
mod connect;

use std::io::Write;
use std::process::ExitCode;
use std::time::Duration;

use args::Options;
use args::Target;
use client_core::ClientCoordinator;
use client_core::ComposerAction;
use client_core::SessionPreference;
use client_core::TurnObserver;
use client_core::TurnState;
use harness_api::ModelRef;
use harness_api::PromptDraft;
use identity::LocationKey;
use identity::SessionId;
use identity::SessionKey;
use runtime::ConnectionStatus;
use runtime::CreateSessionOutcome;
use runtime::ServerCommand;
use runtime::ServerHandle;
use runtime::ServerSnapshot;
use runtime::SubmissionOutcome;

/// Exit status when the server needs a decision this client cannot give.
const NEEDS_INPUT: u8 = 3;

/// How long --print waits for one turn before giving up. A turn can
/// legitimately run for minutes, so this is far longer than the 30-second
/// connection waits above; it exists so a stalled server cannot hang the
/// command forever. Ctrl-C still stops the wait at any point.
const PRINT_WAIT_TIMEOUT: Duration = Duration::from_secs(30 * 60);

/// Runs a future under a deadline, reporting the timeout message when it
/// expires instead of waiting forever.
async fn with_deadline<F>(
    limit: Duration,
    timeout_message: String,
    future: F,
) -> Result<F::Output, String>
where
    F: std::future::Future,
{
    tokio::time::timeout(limit, future)
        .await
        .map_err(|_| timeout_message)
}

#[tokio::main]
async fn main() -> ExitCode {
    let options = match args::parse(std::env::args().skip(1)) {
        Ok(Some(options)) => options,
        Ok(None) => {
            println!("{}", args::HELP);
            return ExitCode::SUCCESS;
        }
        Err(error) => {
            eprintln!("sandcat-cli: {error}\n\n{}", args::HELP);
            return ExitCode::from(2);
        }
    };
    tokio::select! {
        result = run(options) => match result {
            Ok(code) => code,
            Err(error) => {
                eprintln!("sandcat-cli: {}", redacted(&error));
                ExitCode::FAILURE
            }
        },
        _ = tokio::signal::ctrl_c() => {
            eprintln!("sandcat-cli: stopped waiting; the session keeps running on the server");
            ExitCode::from(130)
        }
    }
}

/// Text safe to print: server-supplied error reasons can carry credentials,
/// and last_error is not guaranteed sanitized (a server notice reason is
/// copied into it verbatim), so redact at this, the printing, boundary.
fn redacted(error: &str) -> String {
    diagnostics::redact_text(error)
}

async fn wait(
    handle: &ServerHandle,
    limit: Duration,
    ready: impl Fn(&ServerSnapshot) -> bool,
) -> Result<(), String> {
    let mut updates = handle.subscribe();
    tokio::time::timeout(limit, async {
        loop {
            if ready(&updates.borrow_and_update()) {
                return Ok(());
            }
            updates
                .changed()
                .await
                .map_err(|_| "the connection supervisor stopped".to_owned())?;
        }
    })
    .await
    .map_err(|_| {
        let reason = handle.snapshot().last_error.clone();
        format!(
            "timed out waiting for the server{}",
            reason.map_or_else(String::new, |reason| format!(": {}", redacted(&reason)))
        )
    })?
}

/// The directory a new or continued session belongs to, in the server's
/// spelling. A relative path only means something on this machine.
fn directory(options: &Options, remote: bool) -> Result<String, String> {
    let given = options.cwd.as_deref();
    if remote {
        let path = given.ok_or("a remote server needs --cwd for a new session")?;
        return absolute_on_server(path);
    }
    let here = std::env::current_dir().map_err(|error| error.to_string())?;
    Ok(given
        .map_or_else(|| here.clone(), |path| here.join(path))
        .display()
        .to_string())
}

/// The spelling a continued session must have. On a remote server there is
/// no local current directory to fall back to, so --cwd is required, as it
/// already was for a new session; without it "continue" would pick the most
/// recently updated session in any directory the server knows about.
fn continue_directory(options: &Options, remote: bool) -> Result<String, String> {
    if remote {
        let path = options
            .cwd
            .as_deref()
            .ok_or("a remote server needs --cwd to continue a session in that directory")?;
        return absolute_on_server(path);
    }
    directory(options, false)
}

/// Whether every catalog named by an explicit choice has arrived.
fn catalogs_ready(
    model_named: bool,
    agent_named: bool,
    models_present: bool,
    agents_present: bool,
) -> bool {
    (!model_named || models_present) && (!agent_named || agents_present)
}

fn absolute_on_server(path: &str) -> Result<String, String> {
    // A drive form needs a separator after the colon: `C:work` is
    // drive-relative, not absolute (OC-08#11).
    let bytes = path.as_bytes();
    let drive_absolute = bytes.get(1) == Some(&b':') && matches!(bytes.get(2), Some(b'\\' | b'/'));
    let absolute = path.starts_with('/') || path.starts_with("\\\\") || drive_absolute;
    absolute
        .then(|| path.to_owned())
        .ok_or_else(|| "--cwd must be absolute on a remote server".to_owned())
}

async fn run(options: Options) -> Result<ExitCode, String> {
    let connection = connect::resolve(&options).await?;
    let remote = connection.remote;
    let server = connection.config.server;
    let handle = runtime::spawn(connection.config);
    wait(&handle, Duration::from_secs(30), |snapshot| {
        snapshot.status == ConnectionStatus::Ready
    })
    .await?;

    let explicit = SessionPreference {
        model: options
            .model
            .clone()
            .zip(options.provider.clone())
            .map(|(id, provider_id)| ModelRef {
                id,
                provider_id,
                variant: options.variant.clone(),
            }),
        agent: options.agent.clone(),
    };
    if explicit != SessionPreference::default() {
        // Wait only for the catalogs actually named (OC-08#2): a
        // model-only request must not burn the full timeout on a
        // server that has no agents, and vice versa.
        let model_named = explicit.model.is_some();
        let agent_named = explicit.agent.is_some();
        wait(&handle, Duration::from_secs(30), |snapshot| {
            catalogs_ready(
                model_named,
                agent_named,
                !snapshot.models.is_empty(),
                !snapshot.agents.is_empty(),
            )
        })
        .await?;
        let snapshot = handle.snapshot();
        let resolved = client_core::resolve_session_choice(
            &explicit,
            None,
            None,
            Some(&snapshot.models),
            Some(&snapshot.agents),
        );
        // Never send with something other than what was asked for.
        if !resolved.skipped.is_empty() {
            return Err(resolved.skipped.join("; "));
        }
    }

    let key = match &options.target {
        Target::Resume(id) => SessionKey::new(
            server,
            SessionId::try_new(id.as_str()).map_err(|error| error.to_string())?,
        ),
        Target::Continue => {
            let location = continue_directory(&options, remote)?;
            handle
                .snapshot()
                .sessions
                .iter()
                .filter(|session| session.parent.is_none())
                .filter(|session| session.location == location)
                .max_by_key(|session| session.updated_ms)
                .map(|session| session.key.clone())
                .ok_or("there is no session to continue there")?
        }
        Target::New => {
            let location = LocationKey::try_new(directory(&options, remote)?)
                .map_err(|error| error.to_string())?;
            let outcome = handle
                .create_session_at(
                    handle.snapshot().epoch,
                    location,
                    (explicit.model.clone(), explicit.agent.clone()),
                    None,
                )
                .await
                .map_err(|error| error.to_string())?;
            match outcome {
                CreateSessionOutcome::Created { session } => session,
                CreateSessionOutcome::Unknown { reason }
                | CreateSessionOutcome::Rejected { reason }
                | CreateSessionOutcome::LocalOverload { reason }
                | CreateSessionOutcome::Stale { reason } => return Err(reason),
                _ => return Err("the session was not created".into()),
            }
        }
    };

    handle
        .send(ServerCommand::OpenSession(key.clone()))
        .await
        .map_err(|error| error.to_string())?;
    wait(&handle, Duration::from_secs(30), |snapshot| {
        snapshot
            .active
            .as_ref()
            .is_some_and(|active| active.key == key && !active.requires_reconciliation)
    })
    .await?;

    // An existing session is switched only to what was named.
    if options.target != Target::New {
        let target = handle
            .snapshot()
            .active
            .as_ref()
            .map(|active| active.target.clone())
            .ok_or("the session closed")?;
        if let Some(model) = explicit.model.clone() {
            handle
                .switch_model(target.clone(), model)
                .await
                .map_err(|error| error.to_string())??;
        }
        if let Some(agent) = explicit.agent.clone() {
            handle
                .switch_agent(target, agent)
                .await
                .map_err(|error| error.to_string())??;
        }
    }

    let mut client: ClientCoordinator<()> = ClientCoordinator::new();
    client.attach(handle.clone());
    client
        .select_server(server)
        .map_err(|error| error.to_string())?;
    let outcome = client
        .prepare_prompt(
            &key,
            ComposerAction::Send,
            (),
            PromptDraft {
                text: options.prompt.clone(),
                ..PromptDraft::default()
            },
        )
        .map_err(|error| error.to_string())?
        .dispatch()
        .await;
    let message = match outcome.result {
        Ok(SubmissionOutcome::Accepted { inbox, .. }) => inbox.id,
        Ok(SubmissionOutcome::NotAdmitted { reason, .. }) => {
            return Err(format!("not sent: {reason}"))
        }
        Ok(other) => {
            return Err(format!(
                "the server may or may not have the prompt; check session {} before \
                 sending again ({other:?})",
                key.session().as_str()
            ))
        }
        Err(error) => return Err(error.to_string()),
    };
    if !options.print {
        println!("{}", key.session().as_str());
        return Ok(ExitCode::SUCCESS);
    }

    let observer = TurnObserver::new(message);
    let outcome = with_deadline(
        PRINT_WAIT_TIMEOUT,
        format!(
            "timed out waiting for the answer from session {}; it keeps running on the server",
            key.session().as_str()
        ),
        wait_for_turn(&handle, &key, &observer),
    )
    .await??;
    match outcome {
        TurnWait::Answered(answer) => {
            print_answer(&options, key.session().as_str(), &answer)?;
            Ok(ExitCode::SUCCESS)
        }
        TurnWait::NeedsInput => {
            eprintln!(
                "sandcat-cli: session {} is waiting for an answer; reply in Sandcat",
                key.session().as_str()
            );
            Ok(ExitCode::from(NEEDS_INPUT))
        }
    }
}

/// What a finished --print wait observed.
enum TurnWait {
    Answered(String),
    NeedsInput,
}

/// Follows one admitted turn until it settles or the session asks for a
/// decision this command cannot give. Unbounded on its own; the caller
/// puts it under PRINT_WAIT_TIMEOUT.
async fn wait_for_turn(
    handle: &ServerHandle,
    key: &SessionKey,
    observer: &TurnObserver,
) -> Result<TurnWait, String> {
    let mut updates = handle.subscribe();
    let mut seen_in_catalog = false;
    loop {
        let snapshot = updates.borrow_and_update().clone();
        let in_catalog = snapshot.sessions.iter().any(|session| session.key == *key);
        seen_in_catalog |= in_catalog;
        // OC-08#6: a closed session or a terminal connection state
        // fails promptly instead of burning the whole print timeout.
        if let Some(reason) = turn_terminal_reason(snapshot.status, seen_in_catalog, in_catalog) {
            return Err(reason.to_owned());
        }
        if snapshot
            .permissions
            .iter()
            .any(|request| request.target.session() == key)
            || snapshot
                .forms
                .iter()
                .any(|request| request.target.session() == key)
        {
            return Ok(TurnWait::NeedsInput);
        }
        if let Some(active) = snapshot.active.as_ref().filter(|active| active.key == *key) {
            match observer.observe(&active.responses) {
                TurnState::Done(answer) => return Ok(TurnWait::Answered(answer)),
                TurnState::Failed(reason) => return Err(reason),
                TurnState::Waiting => {}
            }
        }
        updates
            .changed()
            .await
            .map_err(|_| "the connection supervisor stopped".to_owned())?;
    }
}

/// Terminal snapshot states for a watched turn: the supervisor stopped,
/// the credential or contract was rejected, or a session that was in
/// the catalog on a live connection has disappeared from it.
fn turn_terminal_reason(
    status: ConnectionStatus,
    seen_in_catalog: bool,
    in_catalog: bool,
) -> Option<&'static str> {
    match status {
        ConnectionStatus::Stopped => Some("the connection supervisor stopped"),
        ConnectionStatus::Unauthorized => {
            Some("the server rejected the credential while waiting for the answer")
        }
        ConnectionStatus::Incompatible => {
            Some("the server no longer speaks the pinned contract while waiting for the answer")
        }
        ConnectionStatus::Ready if seen_in_catalog && !in_catalog => {
            Some("the session closed while waiting for the answer")
        }
        ConnectionStatus::Connecting | ConnectionStatus::Ready | ConnectionStatus::Offline => None,
    }
}

/// The answer goes to stdout byte for byte, so it can be piped.
fn print_answer(options: &Options, session: &str, answer: &str) -> Result<(), String> {
    let mut out = std::io::stdout().lock();
    let written = if options.json {
        let record = serde_json::json!({ "sessionID": session, "text": answer });
        writeln!(out, "{record}")
    } else {
        out.write_all(answer.as_bytes())
    };
    written
        .and_then(|()| out.flush())
        .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::catalogs_ready;
    use super::continue_directory;
    use super::directory;
    use super::redacted;
    use super::turn_terminal_reason;
    use super::with_deadline;
    use crate::args::Options;
    use runtime::ConnectionStatus;

    #[tokio::test]
    async fn a_deadline_bounds_a_wait_that_never_finishes() {
        // Regression (audit #237): the --print wait used to block on the
        // update channel with no deadline at all.
        let outcome = with_deadline(
            Duration::from_millis(5),
            "timed out".to_owned(),
            std::future::pending::<()>(),
        )
        .await;
        assert_eq!(outcome, Err("timed out".to_owned()));
        let outcome = with_deadline(
            Duration::from_secs(5),
            "timed out".to_owned(),
            std::future::ready(7),
        )
        .await;
        assert_eq!(outcome, Ok(7));
    }

    #[test]
    fn printed_errors_are_redacted_before_they_reach_stderr() {
        // Regression (audit #238): a last_error reason carrying credentials
        // used to be interpolated into stderr verbatim.
        let printed = redacted(
            "connect failed password=hunter2 Bearer abcdef-secret-token https://opencode:swordfish@example.test:4096 token=tok_secretvalue",
        );
        for secret in [
            "hunter2",
            "abcdef-secret-token",
            "swordfish",
            "tok_secretvalue",
        ] {
            assert!(!printed.contains(secret), "{printed}");
        }
        assert!(printed.contains("[redacted]"), "{printed}");
    }

    #[test]
    fn remote_continue_requires_an_absolute_cwd() {
        // Regression (audit #239): remote --continue with no --cwd used to
        // pick the latest session across every directory on the server.
        let error = continue_directory(&Options::default(), true)
            .expect_err("remote continue without --cwd is an error");
        assert!(error.contains("--cwd"), "{error}");
        let relative = Options {
            cwd: Some("relative".to_owned()),
            ..Options::default()
        };
        let error = continue_directory(&relative, true).expect_err("relative --cwd is an error");
        assert!(error.contains("absolute"), "{error}");
        let absolute = Options {
            cwd: Some("/srv/work".to_owned()),
            ..Options::default()
        };
        assert_eq!(
            continue_directory(&absolute, true).expect("absolute --cwd"),
            "/srv/work"
        );
        // A new remote session keeps the same absolute-cwd rule.
        assert!(directory(&relative, true).is_err());
        assert_eq!(
            directory(&absolute, true).expect("absolute --cwd"),
            "/srv/work"
        );
    }

    #[test]
    fn catalog_wait_only_requires_the_named_catalogs() {
        // Regression (OC-08#2): a model-only request must not wait
        // for agents, nor an agent-only request for models.
        assert!(catalogs_ready(true, false, true, false));
        assert!(catalogs_ready(false, true, false, true));
        assert!(catalogs_ready(true, true, true, true));
        assert!(!catalogs_ready(true, false, false, true));
        assert!(!catalogs_ready(false, true, true, false));
        assert!(!catalogs_ready(true, true, true, false));
    }

    #[test]
    fn a_closed_session_or_dead_connection_ends_the_turn_wait() {
        // Regression (OC-08#6): these used to wait out the 30 minutes.
        assert!(turn_terminal_reason(ConnectionStatus::Stopped, false, false).is_some());
        assert!(turn_terminal_reason(ConnectionStatus::Unauthorized, true, true).is_some());
        assert!(turn_terminal_reason(ConnectionStatus::Incompatible, true, true).is_some());
        assert!(turn_terminal_reason(ConnectionStatus::Ready, true, false).is_some());
        // Not yet catalogued, merely busy, or reconnecting: keep waiting.
        assert_eq!(
            turn_terminal_reason(ConnectionStatus::Ready, false, false),
            None
        );
        assert_eq!(
            turn_terminal_reason(ConnectionStatus::Ready, true, true),
            None
        );
        assert_eq!(
            turn_terminal_reason(ConnectionStatus::Offline, true, false),
            None
        );
        assert_eq!(
            turn_terminal_reason(ConnectionStatus::Connecting, false, false),
            None
        );
    }

    #[test]
    fn a_drive_relative_cwd_is_not_absolute_on_a_remote_server() {
        // Regression (OC-08#11): `C:work` is relative to that drive.
        let drive_relative = Options {
            cwd: Some("C:work".to_owned()),
            ..Options::default()
        };
        assert!(continue_directory(&drive_relative, true).is_err());
        for absolute in [r"C:\work", "C:/work", "/srv/work", r"\\host\share"] {
            let options = Options {
                cwd: Some(absolute.to_owned()),
                ..Options::default()
            };
            assert_eq!(
                continue_directory(&options, true).expect("absolute --cwd"),
                absolute
            );
        }
    }

    #[test]
    fn local_continue_defaults_to_the_current_directory() {
        let here = std::env::current_dir().expect("current directory");
        assert_eq!(
            continue_directory(&Options::default(), false).expect("local continue"),
            here.display().to_string()
        );
    }
}
