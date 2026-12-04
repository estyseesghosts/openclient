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
use tokio::sync::oneshot;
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

enum Slot {
    Idle,
    Running(Vec<oneshot::Sender<Arc<Result<EnsureReady, EnsureFailure>>>>),
}

/// Shares one in-progress ensure attempt across retries, windows and
/// reconnect/bootstrap races.
pub struct EnsureCoordinator {
    state: Mutex<Slot>,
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
            state: Mutex::new(Slot::Idle),
        }
    }

    /// Ensures the default service, joining an in-progress attempt if present.
    pub async fn ensure(
        &self,
        command: &Path,
        source: LocalRegistrationSource,
        runner: Arc<dyn EnsureRunner>,
        timeout: Duration,
    ) -> Arc<Result<EnsureReady, EnsureFailure>> {
        let receiver = {
            let mut slot = self.state.lock().await;
            match &mut *slot {
                Slot::Running(waiters) => {
                    let (sender, receiver) = oneshot::channel();
                    waiters.push(sender);
                    Some(receiver)
                }
                Slot::Idle => {
                    *slot = Slot::Running(Vec::new());
                    None
                }
            }
        };
        if let Some(receiver) = receiver {
            return receiver.await.unwrap_or_else(|_| {
                Arc::new(Err(EnsureFailure::StartFailed {
                    reason: "the ensure attempt was cancelled".into(),
                }))
            });
        }

        let outcome = Arc::new(self.run_once(command, source, runner, timeout).await);
        let mut slot = self.state.lock().await;
        let waiters = match std::mem::replace(&mut *slot, Slot::Idle) {
            Slot::Running(waiters) => waiters,
            Slot::Idle => Vec::new(),
        };
        drop(slot);
        for waiter in waiters {
            let _ = waiter.send(outcome.clone());
        }
        outcome
    }

    async fn run_once(
        &self,
        command: &Path,
        source: LocalRegistrationSource,
        runner: Arc<dyn EnsureRunner>,
        timeout: Duration,
    ) -> Result<EnsureReady, EnsureFailure> {
        let command = command.to_owned();
        let started = tokio::task::spawn_blocking(move || runner.start(&command, timeout))
            .await
            .unwrap_or_else(|_| StartOutcome::Failed("the starter task stopped".into()));
        match started {
            StartOutcome::Succeeded => {}
            StartOutcome::Failed(reason) => return Err(EnsureFailure::StartFailed { reason }),
            StartOutcome::TimedOut => return Err(EnsureFailure::TimedOut),
        }

        // The command's stdout is not authority. Rediscover and verify the
        // registration and PID before this can become a connection source.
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
        matches!(*self.state.lock().await, Slot::Running(_))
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
                return StartOutcome::TimedOut;
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(50)),
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                return StartOutcome::Failed(format!("could not wait: {}", error.kind()));
            }
        }
    }
}

fn read_bounded(stream: impl std::io::Read + Send + 'static) -> std::thread::JoinHandle<String> {
    std::thread::spawn(move || {
        let mut bytes = Vec::new();
        let mut limited = stream.take(CAPTURE_LIMIT);
        let _ = std::io::Read::read_to_end(&mut limited, &mut bytes);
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
        outcome: Mutex<StartOutcome>,
        gate: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    impl FakeRunner {
        fn new(outcome: StartOutcome) -> Self {
            Self {
                starts: AtomicUsize::new(0),
                outcome: Mutex::new(outcome),
                gate: Mutex::new(None),
            }
        }

        fn gated() -> (Arc<Self>, std::sync::mpsc::Sender<()>) {
            let (sender, receiver) = std::sync::mpsc::channel();
            let runner = Self {
                starts: AtomicUsize::new(0),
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

        fn restart(&self, command: &Path, timeout: Duration) -> StartOutcome {
            self.start(command, timeout)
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
}
