//! One single-flight managed "ensure local OpenCode" operation.
//!
//! Sandcat never invokes `serve --service` itself. When the default local
//! service is missing or unhealthy and a usable installed CLI exists, it runs
//! exactly `opencode service start`, whose entry point delegates to OpenCode's
//! own `Service.ensure()` (existing daemon, startup wait, stale registration
//! and managed start). The command's printed URL is diagnostic only: success
//! is decided by rediscovering the validated registration and probing
//! `/api/info` for the PID.
//!
//! Concurrent callers share one in-progress attempt. A completed failure does
//! not poison the next explicit retry.

use std::path::Path;
use std::process::Command;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use platform_api::LocalRegistrationSource;
use tokio::sync::watch;
use tokio::sync::Mutex;

use profiles::probe;
use profiles::probe_reason;
use profiles::CredentialPolicy;
use profiles::LocalProbe;

/// Default upper bound for `opencode service start`.
pub const ENSURE_TIMEOUT: Duration = Duration::from_secs(120);
/// Maximum captured output from the command.
const CAPTURE_LIMIT: u64 = 64 * 1024;

/// Why the managed operation could not produce a healthy service.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EnsureFailure {
    /// `opencode service start` exited unsuccessfully.
    StartFailed {
        /// Safe diagnostic; never includes environment values.
        reason: String,
    },
    /// The command exceeded [`ENSURE_TIMEOUT`].
    TimedOut,
    /// The command exited successfully but no verified registration followed.
    InvalidRegistration {
        /// Safe diagnostic, usually the probe state.
        reason: String,
    },
}

/// How one `service start` invocation ended.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StartOutcome {
    /// Exit status 0.
    Succeeded,
    /// Non-zero exit or spawn failure.
    Failed(String),
    /// The command exceeded the bound and was killed.
    TimedOut,
}

/// Injectable command runner for tests.
pub trait EnsureRunner: Send + Sync {
    /// Runs `opencode service start`.
    fn start(&self, command: &Path, timeout: Duration) -> StartOutcome;
    /// Runs `opencode service restart`. Only an explicit repair calls this.
    fn restart(&self, command: &Path, timeout: Duration) -> StartOutcome;
}

/// The production runner.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemEnsureRunner;

impl EnsureRunner for SystemEnsureRunner {
    fn start(&self, command: &Path, timeout: Duration) -> StartOutcome {
        run_service_start(command, timeout)
    }

    fn restart(&self, command: &Path, timeout: Duration) -> StartOutcome {
        run_service_restart(command, timeout)
    }
}

/// The verified result of one ensure attempt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EnsureReady {
    /// The source that validated and probed healthy.
    pub source: LocalRegistrationSource,
    /// Server build version from `/api/info`.
    pub version: String,
}

/// Which managed command an attempt runs.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EnsureOperation {
    /// `opencode service start`.
    Start,
    /// `opencode service restart`.
    Restart,
}

type AttemptOutcome = Arc<Result<EnsureReady, EnsureFailure>>;

#[derive(Clone, Debug, Eq, PartialEq)]
struct AttemptKey {
    command: std::path::PathBuf,
    source: LocalRegistrationSource,
    operation: EnsureOperation,
}

struct RunningAttempt {
    key: AttemptKey,
    sender: Arc<watch::Sender<Option<AttemptOutcome>>>,
    runner: Arc<dyn EnsureRunner>,
    timeout: Duration,
}

/// Shares one in-progress ensure attempt across retries, windows and
/// reconnect/bootstrap races.
///
/// Attempts are keyed by command and registration source, so a caller never
/// receives a result verified against somebody else's source. A caller only
/// shares the leader's outcome when it asked for the same operation with
/// the same runner and the same timeout. A caller asking for the other
/// operation, or carrying different parameters, against the same command
/// and source waits for the running attempt to finish and then runs its
/// own, rather than racing it or inheriting the leader's parameters. The
/// attempt itself runs in a detached task owned by the coordinator:
/// dropping or cancelling one caller's future never cancels the attempt,
/// so a cancelled leader cannot wedge the slot for later callers. Completion
/// sends the outcome and removes the slot while holding the state lock, so
/// a caller arriving as an attempt finishes either joins that attempt or
/// starts strictly after it, never a second concurrent command.
pub struct EnsureCoordinator {
    state: Arc<Mutex<Vec<RunningAttempt>>>,
}

impl Default for EnsureCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

impl EnsureCoordinator {
    /// An idle coordinator.
    #[must_use]
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Ensures the default service, joining an in-progress start for the
    /// same command and source if present.
    pub async fn ensure(
        &self,
        command: &Path,
        source: LocalRegistrationSource,
        runner: Arc<dyn EnsureRunner>,
        timeout: Duration,
    ) -> AttemptOutcome {
        self.attempt(EnsureOperation::Start, command, source, runner, timeout)
            .await
    }

    /// Runs the explicit repair command, joining an in-progress restart for
    /// the same command and source if present.
    pub async fn restart(
        &self,
        command: &Path,
        source: LocalRegistrationSource,
        runner: Arc<dyn EnsureRunner>,
        timeout: Duration,
    ) -> AttemptOutcome {
        self.attempt(EnsureOperation::Restart, command, source, runner, timeout)
            .await
    }

    async fn attempt(
        &self,
        operation: EnsureOperation,
        command: &Path,
        source: LocalRegistrationSource,
        runner: Arc<dyn EnsureRunner>,
        timeout: Duration,
    ) -> AttemptOutcome {
        loop {
            let (mut receiver, run_own_after) = {
                let mut running = self.state.lock().await;
                let existing = running
                    .iter()
                    .find(|entry| entry.key.command == command && entry.key.source == source);
                match existing {
                    Some(entry) => {
                        // Share the leader's outcome only when this caller
                        // asked for exactly what the leader is running.
                        // Different parameters mean waiting for the leader
                        // to finish and then running this caller's own
                        // attempt, so nobody inherits a foreign runner or
                        // timeout.
                        let shares_leader = entry.key.operation == operation
                            && Arc::ptr_eq(&entry.runner, &runner)
                            && entry.timeout == timeout;
                        (entry.sender.subscribe(), !shares_leader)
                    }
                    None => {
                        let key = AttemptKey {
                            command: command.to_owned(),
                            source: source.clone(),
                            operation,
                        };
                        let (sender, receiver) = watch::channel(None);
                        let sender = Arc::new(sender);
                        running.push(RunningAttempt {
                            key: key.clone(),
                            sender: sender.clone(),
                            runner: runner.clone(),
                            timeout,
                        });
                        drop(running);
                        let state = self.state.clone();
                        let command = command.to_owned();
                        let source = source.clone();
                        let runner_for_attempt = runner.clone();
                        tokio::spawn(async move {
                            let outcome = Arc::new(
                                Self::run_once(
                                    operation,
                                    command,
                                    source,
                                    runner_for_attempt,
                                    timeout,
                                )
                                .await,
                            );
                            Self::finish_attempt(&state, &sender, outcome).await;
                        });
                        (receiver, false)
                    }
                }
            };
            let outcome = await_outcome(&mut receiver).await;
            if run_own_after {
                continue;
            }
            return outcome;
        }
    }

    /// Publishes an attempt's outcome and removes its slot atomically
    /// under the state lock. Sending before releasing the lock means a
    /// caller that finds the entry still receives this outcome, and a
    /// caller that arrives afterwards finds no entry and starts strictly
    /// after this attempt; there is no window in which the slot is gone
    /// but the outcome has not been sent. Removal matches this attempt's
    /// own sender, so a stale completion cannot evict a newer attempt.
    async fn finish_attempt(
        state: &Arc<Mutex<Vec<RunningAttempt>>>,
        sender: &Arc<watch::Sender<Option<AttemptOutcome>>>,
        outcome: AttemptOutcome,
    ) {
        let mut running = state.lock().await;
        let _ = sender.send(Some(outcome));
        running.retain(|entry| !Arc::ptr_eq(&entry.sender, sender));
    }

    async fn run_once(
        operation: EnsureOperation,
        command: std::path::PathBuf,
        source: LocalRegistrationSource,
        runner: Arc<dyn EnsureRunner>,
        timeout: Duration,
    ) -> Result<EnsureReady, EnsureFailure> {
        let started = tokio::task::spawn_blocking(move || match operation {
            EnsureOperation::Start => runner.start(&command, timeout),
            EnsureOperation::Restart => runner.restart(&command, timeout),
        })
        .await
        .unwrap_or_else(|_| StartOutcome::Failed("the starter task stopped".into()));
        match started {
            StartOutcome::Succeeded => {}
            StartOutcome::Failed(reason) => return Err(EnsureFailure::StartFailed { reason }),
            StartOutcome::TimedOut => return Err(EnsureFailure::TimedOut),
        }
        match probe(
            &source,
            None,
            CredentialPolicy::FromRegistration,
            Duration::from_secs(5),
        )
        .await
        {
            LocalProbe::Healthy { version, .. } => Ok(EnsureReady { source, version }),
            other => Err(EnsureFailure::InvalidRegistration {
                reason: probe_reason(&other),
            }),
        }
    }

    /// Whether an attempt is currently in progress.
    #[must_use]
    pub async fn is_running(&self) -> bool {
        !self.state.lock().await.is_empty()
    }
}

async fn await_outcome(receiver: &mut watch::Receiver<Option<AttemptOutcome>>) -> AttemptOutcome {
    match receiver.wait_for(|value| value.is_some()).await {
        Ok(value) => match &*value {
            Some(outcome) => outcome.clone(),
            None => Arc::new(Err(EnsureFailure::StartFailed {
                reason: "the ensure attempt was cancelled".into(),
            })),
        },
        Err(_) => Arc::new(Err(EnsureFailure::StartFailed {
            reason: "the ensure attempt was cancelled".into(),
        })),
    }
}
/// Runs `opencode service start` with no console window and closed stdin.
#[must_use]
pub fn run_service_start(command: &Path, timeout: Duration) -> StartOutcome {
    run_service_command(command, &["service", "start"], timeout)
}

/// Runs the explicit repair command `opencode service restart`.
#[must_use]
pub fn run_service_restart(command: &Path, timeout: Duration) -> StartOutcome {
    run_service_command(command, &["service", "restart"], timeout)
}

fn run_service_command(command: &Path, arguments: &[&str], timeout: Duration) -> StartOutcome {
    let mut process = Command::new(command);
    process
        .args(arguments)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        process.creation_flags(CREATE_NO_WINDOW);
    }
    let mut child = match process.spawn() {
        Ok(child) => child,
        Err(error) => {
            return StartOutcome::Failed(format!("could not run the command: {}", error.kind()))
        }
    };
    let stdout = child.stdout.take().map(read_bounded);
    let stderr = child.stderr.take().map(read_bounded);
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                let out = stdout
                    .and_then(|handle| handle.join().ok())
                    .unwrap_or_default();
                let err = stderr
                    .and_then(|handle| handle.join().ok())
                    .unwrap_or_default();
                if status.success() {
                    return StartOutcome::Succeeded;
                }
                let detail = err
                    .lines()
                    .map(str::trim)
                    .find(|line| !line.is_empty())
                    .or_else(|| out.lines().map(str::trim).find(|line| !line.is_empty()))
                    .unwrap_or("the command exited unsuccessfully");
                return StartOutcome::Failed(detail.chars().take(300).collect());
            }
            Ok(None) if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                join_readers_bounded(stdout, stderr);
                return StartOutcome::TimedOut;
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(50)),
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                join_readers_bounded(stdout, stderr);
                return StartOutcome::Failed(format!("could not wait: {}", error.kind()));
            }
        }
    }
}

/// How long a killed command's reader threads may linger before their
/// handles are dropped.
const READER_JOIN_TIMEOUT: Duration = Duration::from_secs(2);

/// Joins reader threads with a bounded wait after the child was killed.
/// A grandchild inheriting a pipe keeps its reader blocked past the kill;
/// waiting without bound would hang the caller, so after the bound the
/// handle is dropped and the thread is detached to finish on its own.
fn join_readers_bounded(
    stdout: Option<std::thread::JoinHandle<String>>,
    stderr: Option<std::thread::JoinHandle<String>>,
) {
    join_bounded(stdout);
    join_bounded(stderr);
}

fn join_bounded(handle: Option<std::thread::JoinHandle<String>>) {
    let Some(handle) = handle else {
        return;
    };
    let deadline = Instant::now() + READER_JOIN_TIMEOUT;
    while !handle.is_finished() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    // Dropping a finished handle discards its result. Dropping a thread
    // still blocked after the bound (a grandchild holding the pipe)
    // detaches it here, explicitly, rather than leaking it by an
    // incidental drop on an early return.
    drop(handle);
}

fn read_bounded(stream: impl std::io::Read + Send + 'static) -> std::thread::JoinHandle<String> {
    std::thread::spawn(move || {
        // Keep draining past the cap. Stopping at the cap would leave the
        // child blocked on a full pipe while the caller waits for it to exit.
        let mut bytes = Vec::new();
        let mut stream = stream;
        let mut chunk = [0_u8; 8192];
        loop {
            match std::io::Read::read(&mut stream, &mut chunk) {
                Ok(0) | Err(_) => break,
                Ok(read) => {
                    let remaining = CAPTURE_LIMIT.saturating_sub(bytes.len() as u64) as usize;
                    if remaining > 0 {
                        let kept = remaining.min(read);
                        bytes.extend_from_slice(&chunk[..kept]);
                    }
                }
            }
        }
        String::from_utf8_lossy(&bytes).into_owned()
    })
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::Mutex;

    use super::*;

    struct FakeRunner {
        starts: AtomicUsize,
        restarts: AtomicUsize,
        outcome: Mutex<StartOutcome>,
        gate: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    impl FakeRunner {
        fn new(outcome: StartOutcome) -> Self {
            Self {
                starts: AtomicUsize::new(0),
                restarts: AtomicUsize::new(0),
                outcome: Mutex::new(outcome),
                gate: Mutex::new(None),
            }
        }

        fn gated() -> (Arc<Self>, std::sync::mpsc::Sender<()>) {
            let (sender, receiver) = std::sync::mpsc::channel();
            let runner = Self {
                starts: AtomicUsize::new(0),
                restarts: AtomicUsize::new(0),
                outcome: Mutex::new(StartOutcome::Succeeded),
                gate: Mutex::new(Some(receiver)),
            };
            (Arc::new(runner), sender)
        }
    }

    impl EnsureRunner for FakeRunner {
        fn start(&self, _command: &Path, _timeout: Duration) -> StartOutcome {
            self.starts.fetch_add(1, Ordering::SeqCst);
            let gate = self.gate.lock().expect("gate").take();
            if let Some(receiver) = gate {
                let _ = receiver.recv();
            }
            self.outcome.lock().expect("outcome").clone()
        }

        fn restart(&self, _command: &Path, _timeout: Duration) -> StartOutcome {
            self.restarts.fetch_add(1, Ordering::SeqCst);
            let gate = self.gate.lock().expect("gate").take();
            if let Some(receiver) = gate {
                let _ = receiver.recv();
            }
            self.outcome.lock().expect("outcome").clone()
        }
    }

    fn source() -> LocalRegistrationSource {
        LocalRegistrationSource::new(
            platform_api::ServiceChannel::Default,
            PathBuf::from("/nowhere/opencode/service.json"),
        )
    }

    #[tokio::test]
    async fn concurrent_callers_share_one_command() {
        let (runner, release) = FakeRunner::gated();
        let coordinator = Arc::new(EnsureCoordinator::new());
        let first = {
            let coordinator = coordinator.clone();
            let runner = runner.clone();
            tokio::spawn(async move {
                coordinator
                    .ensure(
                        Path::new("opencode"),
                        source(),
                        runner,
                        Duration::from_millis(50),
                    )
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        let second = {
            let coordinator = coordinator.clone();
            let runner = runner.clone();
            tokio::spawn(async move {
                coordinator
                    .ensure(
                        Path::new("opencode"),
                        source(),
                        runner,
                        Duration::from_millis(50),
                    )
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(coordinator.is_running().await);
        release.send(()).expect("release");
        let _ = first.await.expect("first");
        let _ = second.await.expect("second");
        assert_eq!(runner.starts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_failed_attempt_does_not_poison_the_next_retry() {
        let runner = Arc::new(FakeRunner::new(StartOutcome::Failed("boom".into())));
        let coordinator = EnsureCoordinator::new();
        let first = coordinator
            .ensure(
                Path::new("opencode"),
                source(),
                runner.clone(),
                Duration::from_millis(100),
            )
            .await;
        assert!(matches!(*first, Err(EnsureFailure::StartFailed { .. })));

        *runner.outcome.lock().expect("outcome") = StartOutcome::Succeeded;
        // No registration follows in this fixture, so the second attempt fails
        // on verification rather than replaying the first failure.
        let second = coordinator
            .ensure(
                Path::new("opencode"),
                source(),
                runner,
                Duration::from_millis(100),
            )
            .await;
        assert!(matches!(
            *second,
            Err(EnsureFailure::InvalidRegistration { .. })
        ));
    }

    fn other_source() -> LocalRegistrationSource {
        LocalRegistrationSource::new(
            platform_api::ServiceChannel::Default,
            PathBuf::from("/nowhere/opencode/other-service.json"),
        )
    }

    #[tokio::test]
    async fn a_cancelled_leader_does_not_wedge_later_callers() {
        let (runner, release) = FakeRunner::gated();
        let coordinator = Arc::new(EnsureCoordinator::new());
        let leader = {
            let coordinator = coordinator.clone();
            let runner = runner.clone();
            tokio::spawn(async move {
                coordinator
                    .ensure(
                        Path::new("opencode"),
                        source(),
                        runner,
                        Duration::from_millis(50),
                    )
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(coordinator.is_running().await);
        leader.abort();
        let _ = leader.await;

        // A later caller joins the still-running detached attempt instead of
        // waiting on a slot nobody will settle.
        let later = {
            let coordinator = coordinator.clone();
            let runner = runner.clone();
            tokio::spawn(async move {
                coordinator
                    .ensure(
                        Path::new("opencode"),
                        source(),
                        runner,
                        Duration::from_millis(50),
                    )
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        release.send(()).expect("release");
        let outcome = tokio::time::timeout(Duration::from_secs(5), later)
            .await
            .expect("later ensure completes after the leader was cancelled")
            .expect("later ensure task");
        // The fake start succeeded but wrote no registration, so completion
        // surfaces as the verification failure, not a hang.
        assert!(matches!(
            *outcome,
            Err(EnsureFailure::InvalidRegistration { .. })
        ));
        assert_eq!(runner.starts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_joining_caller_with_a_different_source_runs_its_own_attempt() {
        let (leader_runner, release) = FakeRunner::gated();
        *leader_runner.outcome.lock().expect("outcome") =
            StartOutcome::Failed("leader failed".into());
        let joiner_runner = Arc::new(FakeRunner::new(StartOutcome::Failed(
            "joiner failed".into(),
        )));
        let coordinator = Arc::new(EnsureCoordinator::new());
        let leader = {
            let coordinator = coordinator.clone();
            let runner = leader_runner.clone();
            tokio::spawn(async move {
                coordinator
                    .ensure(
                        Path::new("opencode"),
                        source(),
                        runner,
                        Duration::from_millis(50),
                    )
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        let joiner = {
            let coordinator = coordinator.clone();
            tokio::spawn(async move {
                coordinator
                    .ensure(
                        Path::new("opencode"),
                        other_source(),
                        joiner_runner.clone(),
                        Duration::from_millis(50),
                    )
                    .await
            })
        };
        // The joiner must not wait for, or receive, the leader's outcome.
        let joiner_outcome = tokio::time::timeout(Duration::from_secs(5), joiner)
            .await
            .expect("joiner completes without the leader being released")
            .expect("joiner task");
        assert!(matches!(
            &*joiner_outcome,
            Err(EnsureFailure::StartFailed { reason }) if reason == "joiner failed"
        ));
        release.send(()).expect("release");
        let leader_outcome = leader.await.expect("leader task");
        assert!(matches!(
            &*leader_outcome,
            Err(EnsureFailure::StartFailed { reason }) if reason == "leader failed"
        ));
    }

    #[tokio::test]
    async fn concurrent_restarts_share_one_command() {
        let (runner, release) = FakeRunner::gated();
        let coordinator = Arc::new(EnsureCoordinator::new());
        let mut tasks = Vec::new();
        for _ in 0..2 {
            let coordinator = coordinator.clone();
            let runner = runner.clone();
            tasks.push(tokio::spawn(async move {
                coordinator
                    .restart(
                        Path::new("opencode"),
                        source(),
                        runner,
                        Duration::from_millis(50),
                    )
                    .await
            }));
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        release.send(()).expect("release");
        for task in tasks {
            let _ = task.await.expect("restart task");
        }
        assert_eq!(runner.restarts.load(Ordering::SeqCst), 1);
        assert_eq!(runner.starts.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn a_restart_waits_for_a_running_start_then_runs_its_own_command() {
        let (runner, release) = FakeRunner::gated();
        *runner.outcome.lock().expect("outcome") = StartOutcome::Failed("boom".into());
        let coordinator = Arc::new(EnsureCoordinator::new());
        let start = {
            let coordinator = coordinator.clone();
            let runner = runner.clone();
            tokio::spawn(async move {
                coordinator
                    .ensure(
                        Path::new("opencode"),
                        source(),
                        runner,
                        Duration::from_millis(50),
                    )
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        let restart = {
            let coordinator = coordinator.clone();
            let runner = runner.clone();
            tokio::spawn(async move {
                coordinator
                    .restart(
                        Path::new("opencode"),
                        source(),
                        runner,
                        Duration::from_millis(50),
                    )
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(
            runner.restarts.load(Ordering::SeqCst),
            0,
            "restart must wait"
        );
        release.send(()).expect("release");
        let _ = start.await.expect("start task");
        let _ = restart.await.expect("restart task");
        assert_eq!(runner.starts.load(Ordering::SeqCst), 1);
        assert_eq!(runner.restarts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_joiner_with_a_different_runner_runs_its_own_attempt() {
        let (leader_runner, release) = FakeRunner::gated();
        *leader_runner.outcome.lock().expect("outcome") =
            StartOutcome::Failed("leader failed".into());
        let joiner_runner = Arc::new(FakeRunner::new(StartOutcome::Failed(
            "joiner failed".into(),
        )));
        let coordinator = Arc::new(EnsureCoordinator::new());
        let leader = {
            let coordinator = coordinator.clone();
            let runner = leader_runner.clone();
            tokio::spawn(async move {
                coordinator
                    .ensure(
                        Path::new("opencode"),
                        source(),
                        runner,
                        Duration::from_millis(50),
                    )
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        let joiner = {
            let coordinator = coordinator.clone();
            let runner = joiner_runner.clone();
            tokio::spawn(async move {
                coordinator
                    .ensure(
                        Path::new("opencode"),
                        source(),
                        runner,
                        Duration::from_millis(50),
                    )
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(
            joiner_runner.starts.load(Ordering::SeqCst),
            0,
            "the joiner must wait for the leader, not race it"
        );
        release.send(()).expect("release");
        let joiner_outcome = tokio::time::timeout(Duration::from_secs(5), joiner)
            .await
            .expect("joiner completes")
            .expect("joiner task");
        assert!(matches!(
            &*joiner_outcome,
            Err(EnsureFailure::StartFailed { reason }) if reason == "joiner failed"
        ));
        let leader_outcome = leader.await.expect("leader task");
        assert!(matches!(
            &*leader_outcome,
            Err(EnsureFailure::StartFailed { reason }) if reason == "leader failed"
        ));
        assert_eq!(joiner_runner.starts.load(Ordering::SeqCst), 1);
        assert_eq!(leader_runner.starts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_joiner_with_a_different_timeout_runs_its_own_attempt() {
        let (runner, release) = FakeRunner::gated();
        *runner.outcome.lock().expect("outcome") = StartOutcome::Failed("boom".into());
        let coordinator = Arc::new(EnsureCoordinator::new());
        let leader = {
            let coordinator = coordinator.clone();
            let runner = runner.clone();
            tokio::spawn(async move {
                coordinator
                    .ensure(
                        Path::new("opencode"),
                        source(),
                        runner,
                        Duration::from_millis(50),
                    )
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        let joiner = {
            let coordinator = coordinator.clone();
            let runner = runner.clone();
            tokio::spawn(async move {
                coordinator
                    .ensure(
                        Path::new("opencode"),
                        source(),
                        runner,
                        Duration::from_secs(5),
                    )
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        release.send(()).expect("release");
        let _ = leader.await.expect("leader task");
        let _ = joiner.await.expect("joiner task");
        assert_eq!(
            runner.starts.load(Ordering::SeqCst),
            2,
            "a different timeout must not silently inherit the leader's attempt"
        );
    }

    #[tokio::test]
    async fn a_caller_arriving_as_an_attempt_finishes_receives_its_outcome() {
        // White-box completion-race regression: hold the state lock, queue
        // a late caller on it, then queue the finisher behind it. When the
        // lock is released the caller subscribes to the finishing attempt
        // and must receive its outcome; the finisher sends and removes the
        // slot under the same lock acquisition, so there is no window in
        // which the entry is gone but the outcome was never sent, which
        // would have spawned a second concurrent start.
        let runner = Arc::new(FakeRunner::new(StartOutcome::Failed(
            "joiner must not run".into(),
        ))) as Arc<dyn EnsureRunner>;
        let coordinator = Arc::new(EnsureCoordinator::new());
        let (sender, _receiver) = watch::channel(None);
        let sender = Arc::new(sender);
        {
            let mut running = coordinator.state.lock().await;
            running.push(RunningAttempt {
                key: AttemptKey {
                    command: PathBuf::from("opencode"),
                    source: source(),
                    operation: EnsureOperation::Start,
                },
                sender: sender.clone(),
                runner: runner.clone(),
                timeout: Duration::from_millis(50),
            });
        }
        let leader_outcome: AttemptOutcome = Arc::new(Err(EnsureFailure::StartFailed {
            reason: "leader failed".into(),
        }));
        let guard = coordinator.state.lock().await;
        let late = {
            let coordinator = coordinator.clone();
            let runner = runner.clone();
            tokio::spawn(async move {
                coordinator
                    .ensure(
                        Path::new("opencode"),
                        source(),
                        runner,
                        Duration::from_millis(50),
                    )
                    .await
            })
        };
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        let finisher = {
            let state = coordinator.state.clone();
            let sender = sender.clone();
            let outcome = leader_outcome.clone();
            tokio::spawn(async move {
                EnsureCoordinator::finish_attempt(&state, &sender, outcome).await;
            })
        };
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        drop(guard);
        let late_outcome = tokio::time::timeout(Duration::from_secs(5), late)
            .await
            .expect("late caller completes")
            .expect("late caller task");
        finisher.await.expect("finisher task");
        assert!(matches!(
            &*late_outcome,
            Err(EnsureFailure::StartFailed { reason }) if reason == "leader failed"
        ));
        assert!(!coordinator.is_running().await);
    }

    #[cfg(unix)]
    #[test]
    fn a_chatty_service_command_is_drained_past_the_capture_cap() {
        let directory = tempfile::TempDir::new().expect("temp dir");
        let script = directory.path().join("opencode");
        std::fs::write(
            &script,
            "#!/bin/sh\nhead -c 200000 /dev/zero | tr '\\0' 'x'\nexit 0\n",
        )
        .expect("script");
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755))
            .expect("executable script");

        let outcome = run_service_start(&script, Duration::from_secs(10));

        assert_eq!(outcome, StartOutcome::Succeeded);
    }
}
