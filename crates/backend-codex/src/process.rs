//! Opening a child or a running daemon and checking that it is usable.

use std::ffi::OsString;
use std::path::Path;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;

use harness_api::BackendError;
use harness_api::ErrorKind;
use serde_json::json;
use tokio::io::AsyncReadExt;
use tokio::io::BufReader;
use tokio::process::Child;
use tokio::process::Command;

use crate::connection::decode;
use crate::connection::refuse;
use crate::connection::Live;
use crate::connection::BUDGET;
use crate::daemon;
use crate::incoming::Incoming;
use crate::rpc::Rpc;
use crate::socket;
use crate::state::Shared;
use crate::version::profile;
use crate::wire;
use crate::NEEDS_EXTERNAL_SETUP;

/// How to start the Codex the person chose. Sandcat never searches for or
/// downloads one while connecting.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct CodexSettings {
    /// The executable, as an explicit path.
    pub executable: PathBuf,
    /// Arguments, normally just `app-server`.
    pub arguments: Vec<OsString>,
    /// Variables added to the inherited environment.
    pub environment: Vec<(OsString, OsString)>,
    /// Directory the process starts in.
    pub working_directory: Option<PathBuf>,
    /// Control socket of a running daemon. When set, nothing is started and
    /// the process settings above are unused.
    pub daemon_socket: Option<PathBuf>,
}

impl CodexSettings {
    /// The standard invocation of one executable.
    #[must_use]
    pub fn new(executable: PathBuf) -> Self {
        Self {
            executable,
            arguments: vec!["app-server".into()],
            environment: Vec::new(),
            working_directory: None,
            daemon_socket: None,
        }
    }

    /// Joins the daemon already listening on its control socket.
    #[must_use]
    pub fn attach(socket: PathBuf) -> Self {
        Self {
            daemon_socket: Some(socket),
            ..Self::new(PathBuf::new())
        }
    }
}

/// What a connection holds open. Dropping it ends only what it opened.
pub(crate) enum Held {
    Child { _child: Box<Child> },
    Daemon { _link: socket::Link },
}

async fn attach(path: &Path, incoming: Arc<Incoming>) -> Result<(Rpc, Held), BackendError> {
    let (stream, link) = socket::connect(path).map_err(|_| {
        BackendError::new(ErrorKind::Transport, "no running Codex daemon was found")
    })?;
    let (from_daemon, to_daemon) = tokio::io::split(stream);
    let (reader, writer) = tokio::time::timeout(BUDGET, daemon::bridge(from_daemon, to_daemon))
        .await
        .map_err(|_| BackendError::new(ErrorKind::Timeout, "the Codex daemon did not answer"))??;
    let rpc = Rpc::start(BufReader::new(reader), writer, incoming);
    Ok((rpc, Held::Daemon { _link: link }))
}

fn spawn(settings: &CodexSettings, incoming: Arc<Incoming>) -> Result<(Rpc, Held), BackendError> {
    if !settings.executable.is_absolute() {
        return Err(refuse("the Codex executable must be an absolute path"));
    }
    let mut command = Command::new(&settings.executable);
    command
        .args(&settings.arguments)
        .envs(settings.environment.iter().map(|(k, v)| (k, v)))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if let Some(directory) = &settings.working_directory {
        command.current_dir(directory);
    }
    #[cfg(windows)]
    {
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        command.creation_flags(CREATE_NO_WINDOW);
    }
    let mut child = command.spawn().map_err(|error| {
        BackendError::new(
            ErrorKind::Incompatible,
            format!("Codex could not be started: {}", error.kind()),
        )
    })?;
    let (Some(stdin), Some(stdout), Some(mut stderr)) =
        (child.stdin.take(), child.stdout.take(), child.stderr.take())
    else {
        return Err(BackendError::new(
            ErrorKind::Unknown,
            "the Codex process has no pipes",
        ));
    };
    // Stderr can hold prompts and paths, so it is drained and discarded.
    tokio::spawn(async move {
        let mut buffer = [0_u8; 4096];
        while stderr.read(&mut buffer).await.is_ok_and(|read| read > 0) {}
    });
    let rpc = Rpc::start(BufReader::new(stdout), stdin, incoming);
    Ok((
        rpc,
        Held::Child {
            _child: Box::new(child),
        },
    ))
}

pub(crate) async fn start(
    settings: &CodexSettings,
    shared: &Arc<Shared>,
) -> Result<Live, BackendError> {
    let incoming = Arc::new(Incoming(Arc::clone(shared)));
    let (rpc, held) = match &settings.daemon_socket {
        Some(path) => attach(path, incoming).await?,
        None => spawn(settings, incoming)?,
    };
    let initialized = rpc
        .call(
            "initialize",
            json!({ "clientInfo": {
                "name": "sandcat",
                "title": "Sandcat",
                "version": env!("CARGO_PKG_VERSION"),
            }}),
            BUDGET,
        )
        .await?;
    let version = handshake_version(initialized)?;
    rpc.notify("initialized").await?;
    let account: wire::Account = decode(
        rpc.call("account/read", json!({ "refreshToken": false }), BUDGET)
            .await
            .map_err(|error| essential(error, &version, "account read"))?,
    )
    .map_err(|error| essential(error, &version, "account read"))?;
    if account.requires_openai_auth && account.account.is_none() {
        return Err(BackendError::new(
            ErrorKind::Unauthorized,
            format!("{NEEDS_EXTERNAL_SETUP}: sign in with the Codex CLI, then reconnect"),
        ));
    }
    // Every release must prove the listing contract, not only an unnamed one:
    // it is the first request that exercises a whole page of the wire.
    let threads: wire::Page<wire::Thread> = decode(
        rpc.call("thread/list", json!({}), BUDGET)
            .await
            .map_err(|error| essential(error, &version, "thread list"))?,
    )
    .map_err(|error| essential(error, &version, "thread list"))?;
    let (native_goals, native_review, mcp_inventory, native_skills) = match profile(&version) {
        Some(profile) => (
            profile.native_goals,
            profile.native_review,
            profile.mcp_inventory,
            profile.native_skills,
        ),
        // No probe resolves the MCP inventory for an unverified release, so
        // it stays off there rather than being assumed present.
        None => {
            let (goals, review, skills) = probed(&rpc, &threads).await;
            (goals, review, false, skills)
        }
    };
    // If another caller set the cell first, the value already stored stays.
    drop(shared.rpc.set(rpc.clone()));
    Ok(Live {
        rpc,
        version,
        native_goals,
        native_review,
        mcp_inventory,
        native_skills,
        _held: held,
    })
}

/// A thread id of the right shape for probing when the daemon lists none.
const PROBE_THREAD: &str = "01900000-0000-7000-8000-000000000000";

/// The contract failure that names the release and what it failed to answer.
fn unusable(version: &str, expectation: &str) -> BackendError {
    BackendError::new(
        ErrorKind::Incompatible,
        format!("Codex {version} did not answer a usable {expectation}"),
    )
}

/// Keeps transport failures as they are; an answer the daemon gave that
/// does not satisfy the contract becomes the version-named refusal.
fn essential(error: BackendError, version: &str, expectation: &str) -> BackendError {
    match error.kind {
        ErrorKind::Incompatible
        | ErrorKind::Decode
        | ErrorKind::ServerFailure
        | ErrorKind::InvalidRequest => unusable(version, expectation),
        _ => error,
    }
}

/// Probes the optional contracts of a release this build has not verified.
///
/// An answer that exists but cannot be read leaves the feature off: a
/// capability is enabled only on evidence, never by optimism.
async fn probed(rpc: &Rpc, threads: &wire::Page<wire::Thread>) -> (bool, bool, bool) {
    let thread = threads
        .data
        .first()
        .map_or(PROBE_THREAD, |thread| thread.id.as_str());
    let goals = match rpc
        .call("thread/goal/get", json!({ "threadId": thread }), BUDGET)
        .await
    {
        Ok(answer) => crate::goals::decodes_goal_read(&answer),
        Err(error) => answered(&error),
    };
    // An empty target fails parameter validation before a review can start,
    // so this invocation is harmless even though review/start is effectful.
    let review = match rpc
        .call(
            "review/start",
            json!({ "threadId": thread, "delivery": "inline", "target": {} }),
            BUDGET,
        )
        .await
    {
        Ok(answer) => crate::review::decodes_review_start(&answer),
        Err(error) => answered(&error),
    };
    // The listing is a read, so probing it has no side effect. Configuration
    // writes and extra roots share this release surface and are advertised
    // with it, never separately guessed.
    let skills = match rpc.call("skills/list", json!({}), BUDGET).await {
        Ok(answer) => serde_json::from_value::<crate::wire::SkillsListResponse>(answer).is_ok(),
        Err(error) => answered(&error),
    };
    (goals, review, skills)
}

/// Whether a probe error still proves the method exists. Only a method-not-
/// found answer, or a stream that never answered, leaves the feature off.
fn answered(error: &BackendError) -> bool {
    !matches!(
        error.kind,
        ErrorKind::Incompatible | ErrorKind::Transport | ErrorKind::Timeout
    )
}

pub(crate) fn handshake_version(result: serde_json::Value) -> Result<String, BackendError> {
    let initialized: wire::Initialized = serde_json::from_value(result).map_err(|_| {
        BackendError::new(
            ErrorKind::Incompatible,
            "Codex returned a malformed initialize response",
        )
    })?;
    let agent = initialized.user_agent.split_whitespace().next();
    agent
        .and_then(|agent| agent.split_once('/'))
        .filter(|(product, version)| !product.is_empty() && !version.is_empty())
        .map(|(_, version)| version.to_owned())
        .ok_or_else(|| {
            BackendError::new(
                ErrorKind::Incompatible,
                "Codex did not identify its release",
            )
        })
}

#[cfg(test)]
mod tests {
    use harness_api::ErrorKind;
    use serde_json::json;

    use super::handshake_version;

    #[test]
    fn initialize_reports_the_release_from_the_agent_token() {
        for (agent, expected) in [
            ("sandcat/0.168.0 (Windows 10; x86_64)", "0.168.0"),
            ("sandcat/0.173.0 (Windows 10; x86_64)", "0.173.0"),
            (
                "sandcat/0.173.0-alpha.4.1 (Windows 10; x86_64)",
                "0.173.0-alpha.4.1",
            ),
            (
                "codex-tui/0.179.0 (Fedora 45.0.0; x86_64) xterm-256color",
                "0.179.0",
            ),
            // An unnamed release is admitted by the connection, not here.
            ("sandcat/0.180.0-rc.1 (Windows 10; x86_64)", "0.180.0-rc.1"),
        ] {
            let response = json!({ "userAgent": agent });
            assert_eq!(handshake_version(response).unwrap(), expected);
        }
    }

    #[test]
    fn initialize_rejects_invalid_product_tokens_and_malformed_responses() {
        for response in [
            json!({}),
            json!({"userAgent": 168}),
            json!({"userAgent": "/0.168.0"}),
            json!({"userAgent": "sandcat/ 0.168.0"}),
            json!({"userAgent": "no-slash"}),
            json!({"userAgent": ""}),
        ] {
            let error = handshake_version(response).unwrap_err();
            assert_eq!(error.kind, ErrorKind::Incompatible);
        }
    }
}
