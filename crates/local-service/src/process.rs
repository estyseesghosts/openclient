//! The one bounded child-process runner for this crate.
//!
//! Both call sites spawn a short-lived command with piped stdout and
//! stderr, drain past a capture cap so the child never blocks on a full
//! pipe, kill it at a deadline, and must return even when a grandchild
//! inherits a pipe and keeps a reader blocked after the child is gone.
//! Captured text is collected from the reader threads' channels, so a
//! bounded wait that expires still yields whatever arrived before the
//! block. Reader threads still blocked at the bound are detached by
//! dropping their handles, explicitly, rather than leaking them by an
//! incidental drop on an early return.

use std::io::Read;
use std::path::Path;
use std::process::Command;
use std::process::Stdio;
use std::sync::mpsc::Receiver;
use std::thread::JoinHandle;
use std::time::Duration;
use std::time::Instant;

/// Maximum captured bytes from either stream.
pub(crate) const CAPTURE_LIMIT: u64 = 64 * 1024;

/// How long the readers may linger, in total, before their captured-so-far
/// text is taken and any still-blocked handle is dropped.
const READER_JOIN_TIMEOUT: Duration = Duration::from_secs(2);

/// One finished bounded invocation, with its captured output.
#[derive(Debug)]
pub(crate) struct CompletedCommand {
    /// Whether the child exited with status 0.
    pub(crate) success: bool,
    /// Display form of the exit status.
    pub(crate) status: String,
    /// Captured stdout, capped at [`CAPTURE_LIMIT`].
    pub(crate) stdout: String,
    /// Captured stderr, capped at [`CAPTURE_LIMIT`].
    pub(crate) stderr: String,
}

/// How one bounded invocation ended.
pub(crate) enum BoundedOutcome {
    /// The child exited (successfully or not) before the deadline.
    Completed(CompletedCommand),
    /// The deadline passed; the child was killed.
    TimedOut,
    /// The child could not be spawned.
    SpawnFailed(std::io::ErrorKind),
    /// Waiting on the child failed; it was killed.
    WaitFailed(std::io::ErrorKind),
}

/// A reader thread plus the channel it reports kept chunks on.
struct Reader {
    handle: JoinHandle<()>,
    chunks: Receiver<Vec<u8>>,
}

/// Runs one command with closed stdin and piped, drained output.
///
/// The success path collects captured output with the same bounded wait
/// as the kill path: a child that exits while a grandchild holds a pipe
/// open must not hang the caller past the deadline.
pub(crate) fn run_bounded(command: &Path, arguments: &[&str], timeout: Duration) -> BoundedOutcome {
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
        Err(error) => return BoundedOutcome::SpawnFailed(error.kind()),
    };
    let stdout = child.stdout.take().map(spawn_reader);
    let stderr = child.stderr.take().map(spawn_reader);
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                let (stdout, stderr) = collect_captured(stdout, stderr);
                return BoundedOutcome::Completed(CompletedCommand {
                    success: status.success(),
                    status: status.to_string(),
                    stdout,
                    stderr,
                });
            }
            Ok(None) if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                drop(collect_captured(stdout, stderr));
                return BoundedOutcome::TimedOut;
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(25)),
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                drop(collect_captured(stdout, stderr));
                return BoundedOutcome::WaitFailed(error.kind());
            }
        }
    }
}

/// Takes whatever the readers captured, waiting at most
/// [`READER_JOIN_TIMEOUT`] in total for them to finish. A reader still
/// blocked after the bound (a grandchild holding its pipe) has its
/// handle dropped here, detaching the thread to finish on its own when
/// the grandchild lets go.
fn collect_captured(stdout: Option<Reader>, stderr: Option<Reader>) -> (String, String) {
    let deadline = Instant::now() + READER_JOIN_TIMEOUT;
    while !(stdout
        .as_ref()
        .is_none_or(|reader| reader.handle.is_finished())
        && stderr
            .as_ref()
            .is_none_or(|reader| reader.handle.is_finished()))
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(5));
    }
    (take_captured(stdout), take_captured(stderr))
}

fn take_captured(reader: Option<Reader>) -> String {
    let Some(reader) = reader else {
        return String::new();
    };
    let Reader { handle, chunks } = reader;
    // Dropping a finished handle discards its (empty) result. Dropping a
    // still-blocked handle detaches that thread explicitly.
    drop(handle);
    let mut bytes = Vec::new();
    while let Ok(chunk) = chunks.try_recv() {
        bytes.extend_from_slice(&chunk);
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

fn spawn_reader(mut stream: impl Read + Send + 'static) -> Reader {
    let (sender, receiver) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        // Keep draining past the cap. Stopping at the cap would leave the
        // child blocked on a full pipe while the caller waits for it to exit.
        let mut kept_total: u64 = 0;
        let mut chunk = [0_u8; 8192];
        loop {
            match stream.read(&mut chunk) {
                Ok(0) | Err(_) => break,
                Ok(read) => {
                    let remaining = CAPTURE_LIMIT.saturating_sub(kept_total) as usize;
                    if remaining > 0 {
                        let kept = remaining.min(read);
                        kept_total += kept as u64;
                        if sender.send(chunk[..kept].to_vec()).is_err() {
                            // The caller stopped collecting; it has either
                            // timed out or taken the captured-so-far text.
                            break;
                        }
                    }
                }
            }
        }
    });
    Reader {
        handle,
        chunks: receiver,
    }
}
