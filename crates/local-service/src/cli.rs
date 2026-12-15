//! Bounded, platform-aware detection of an installed OpenCode CLI.
//!
//! Service discovery and CLI detection are independent: a healthy local
//! service is usable even when no CLI can be found, and a found CLI does not
//! prove a service is running. Detection resolves `opencode` through the normal
//! executable search path and then the official installer location
//! (`$HOME/.opencode/bin`), because a GUI process often has an older `PATH`
//! than the shell that installed the CLI.
//!
//! The version command is bounded to 30 seconds, runs with closed stdin and no
//! console window, and captures at most 64 KiB of stdout/stderr. Nothing here
//! crawls the disk, the registry or shell startup files.

use std::ffi::OsString;
use std::io::Read;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;
use std::time::Instant;

/// Upper bound for `opencode --version`, matching OpenCode's own Electron app.
pub const VERSION_TIMEOUT: Duration = Duration::from_secs(30);
/// Maximum captured bytes from either stream.
const CAPTURE_LIMIT: u64 = 64 * 1024;

/// The result of looking for and running an installed CLI.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CliStatus {
    /// The executable answered `--version` successfully.
    Found {
        /// Absolute resolved executable path.
        command: PathBuf,
        /// First non-empty line of the version output.
        version: String,
    },
    /// No `opencode` executable exists in the deterministic search locations.
    NotFound,
    /// An executable was found but could not run or exited unsuccessfully.
    Broken {
        /// Safe diagnostic text; never includes environment contents.
        reason: String,
    },
    /// The executable did not answer within [`VERSION_TIMEOUT`].
    TimedOut,
}

/// How one `--version` invocation ended.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum VersionOutcome {
    /// Standard output or standard error contained a version line.
    Ok(String),
    /// The process failed to start or exited unsuccessfully.
    Failed(String),
    /// The process exceeded the bound and was killed.
    TimedOut,
}

/// Injectable version-command runner, so detector tests do not execute code.
pub trait VersionRunner {
    /// Runs `command --version` and classifies the result.
    fn run(&self, command: &Path, timeout: Duration) -> VersionOutcome;
}

/// The production runner.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemVersionRunner;

impl VersionRunner for SystemVersionRunner {
    fn run(&self, command: &Path, timeout: Duration) -> VersionOutcome {
        run_version(command, timeout)
    }
}

/// Deterministic search inputs.
#[derive(Clone, Debug)]
pub struct CliSearch {
    /// The process `PATH`, if any.
    pub path: Option<OsString>,
    /// The user's home directory.
    pub home: Option<PathBuf>,
    /// Windows `PATHEXT`, if any.
    pub pathext: Option<OsString>,
}

impl CliSearch {
    /// Reads the current process environment.
    #[must_use]
    pub fn from_environment() -> Self {
        Self {
            path: std::env::var_os("PATH"),
            home: home_directory(),
            // PATHEXT is a Windows variable. A stray Unix value must not
            // replace the bare executable name during resolution.
            #[cfg(windows)]
            pathext: std::env::var_os("PATHEXT"),
            #[cfg(not(windows))]
            pathext: None,
        }
    }
}

/// A detector bound to one set of search inputs.
#[derive(Clone, Debug)]
pub struct LocalOpenCodeCli {
    search: CliSearch,
    timeout: Duration,
}

impl LocalOpenCodeCli {
    /// Builds a detector from the current process environment.
    #[must_use]
    pub fn from_environment() -> Self {
        Self {
            search: CliSearch::from_environment(),
            timeout: VERSION_TIMEOUT,
        }
    }

    /// Builds a detector with explicit inputs (tests, or a client that
    /// takes the search path from its own configuration).
    #[must_use]
    pub fn new(search: CliSearch, timeout: Duration) -> Self {
        Self { search, timeout }
    }

    /// Detects and validates the installed CLI.
    #[must_use]
    pub fn detect(&self) -> CliStatus {
        self.detect_with(&SystemVersionRunner)
    }

    /// Detects the CLI using an injected runner.
    #[must_use]
    pub fn detect_with(&self, runner: &dyn VersionRunner) -> CliStatus {
        let Some(command) = resolve(&self.search) else {
            return CliStatus::NotFound;
        };
        match runner.run(&command, self.timeout) {
            VersionOutcome::Ok(version) => CliStatus::Found { command, version },
            VersionOutcome::Failed(reason) => CliStatus::Broken { reason },
            VersionOutcome::TimedOut => CliStatus::TimedOut,
        }
    }
}

/// Resolves the CLI in deterministic order: `PATH` first, then the official
/// installer directory.
#[must_use]
pub fn resolve(search: &CliSearch) -> Option<PathBuf> {
    let extensions = executable_extensions(search.pathext.as_deref());
    for directory in search
        .path
        .as_deref()
        .map(std::env::split_paths)
        .into_iter()
        .flatten()
    {
        if directory.as_os_str().is_empty() {
            continue;
        }
        for name in candidate_names(&extensions) {
            let candidate = directory.join(&name);
            if is_file(&candidate) {
                return Some(candidate);
            }
        }
    }
    let installer_directory = search.home.as_ref()?.join(".opencode").join("bin");
    for name in candidate_names(&extensions) {
        let candidate = installer_directory.join(&name);
        if is_file(&candidate) {
            return Some(candidate);
        }
    }
    None
}

fn home_directory() -> Option<PathBuf> {
    #[cfg(windows)]
    let home = std::env::var_os("USERPROFILE").or_else(|| std::env::var_os("HOME"));
    #[cfg(not(windows))]
    let home = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"));
    home.map(PathBuf::from)
}

fn candidate_names(extensions: &[String]) -> Vec<String> {
    let stem = "opencode";
    if extensions.is_empty() {
        return vec![stem.to_owned()];
    }
    extensions
        .iter()
        .map(|extension| format!("{stem}{extension}"))
        .collect()
}

fn executable_extensions(pathext: Option<&std::ffi::OsStr>) -> Vec<String> {
    // PATHEXT only has meaning on Windows. Elsewhere a configured value
    // would replace the bare candidate name with `.exe`-style names and
    // detection would miss a working CLI, so it is ignored entirely.
    if !cfg!(windows) {
        return Vec::new();
    }
    let configured = pathext
        .map(|value| value.to_string_lossy().into_owned())
        .filter(|value| !value.trim().is_empty());
    let raw = configured.unwrap_or_else(|| {
        if cfg!(windows) {
            ".COM;.EXE;.BAT;.CMD".to_owned()
        } else {
            String::new()
        }
    });
    let mut extensions: Vec<String> = raw
        .split(';')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| {
            let lower = value.to_ascii_lowercase();
            if lower.starts_with('.') {
                lower
            } else {
                format!(".{lower}")
            }
        })
        .collect();
    extensions.dedup();
    extensions
}

fn is_file(path: &Path) -> bool {
    let Ok(metadata) = std::fs::metadata(path) else {
        return false;
    };
    if !metadata.is_file() {
        return false;
    }
    // A regular file without an execute bit cannot be run, and letting it
    // shadow a working CLI later in the search order would report the
    // installation as broken. Windows gates executability on the PATHEXT
    // extension instead, which `resolve` has already applied to the name.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        metadata.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

/// Runs one bounded version command.
#[must_use]
pub fn run_version(command: &Path, timeout: Duration) -> VersionOutcome {
    let mut process = Command::new(command);
    process
        .arg("--version")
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
        Err(error) => return VersionOutcome::Failed(safe_io_reason(&error)),
    };
    let stdout = child.stdout.take().map(read_bounded_async);
    let stderr = child.stderr.take().map(read_bounded_async);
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
                if !status.success() {
                    let reason = first_line(&err)
                        .or_else(|| first_line(&out))
                        .unwrap_or_else(|| format!("exited with {status}"));
                    return VersionOutcome::Failed(reason);
                }
                return match first_line(&out).or_else(|| first_line(&err)) {
                    Some(version) => VersionOutcome::Ok(version),
                    None => VersionOutcome::Failed("printed no version".into()),
                };
            }
            Ok(None) if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                join_readers_bounded(stdout, stderr);
                return VersionOutcome::TimedOut;
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(25)),
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                join_readers_bounded(stdout, stderr);
                return VersionOutcome::Failed(safe_io_reason(&error));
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

fn read_bounded_async(mut stream: impl Read + Send + 'static) -> std::thread::JoinHandle<String> {
    std::thread::spawn(move || {
        // Keep draining past the cap. Stopping at the cap would leave the
        // child blocked on a full pipe while the caller waits for it to exit.
        let mut bytes = Vec::new();
        let mut chunk = [0_u8; 8192];
        loop {
            match stream.read(&mut chunk) {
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

fn first_line(text: &str) -> Option<String> {
    text.lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .map(|line| line.chars().take(200).collect())
}

fn safe_io_reason(error: &std::io::Error) -> String {
    // Never reproduce a command line or environment; the OS error kind is
    // enough for the collapsed Details disclosure.
    format!("could not run the command: {}", error.kind())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use super::*;

    struct FakeRunner {
        outcomes: Arc<BTreeMap<PathBuf, VersionOutcome>>,
    }

    impl VersionRunner for FakeRunner {
        fn run(&self, command: &Path, _timeout: Duration) -> VersionOutcome {
            self.outcomes
                .get(command)
                .cloned()
                .unwrap_or_else(|| VersionOutcome::Failed("not configured".into()))
        }
    }

    fn write_executable(path: &Path, contents: &[u8]) {
        std::fs::write(path, contents).expect("stub cli");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755))
                .expect("executable stub");
        }
    }

    fn write_stub(path: &Path) {
        write_executable(path, b"stub");
    }

    fn root() -> tempfile::TempDir {
        tempfile::TempDir::new().expect("temp dir")
    }

    // PATHEXT is a Windows variable. Unix resolves the bare name, the same
    // name the stubs above are written under, so the fixture must match.
    fn platform_pathext() -> Option<OsString> {
        cfg!(windows).then(|| OsString::from(".EXE"))
    }

    #[test]
    fn a_cli_only_in_the_installer_directory_is_found() {
        let home = root();
        let bin = home.path().join(".opencode").join("bin");
        std::fs::create_dir_all(&bin).expect("installer directory");
        let executable = bin.join(if cfg!(windows) {
            "opencode.exe"
        } else {
            "opencode"
        });
        write_stub(&executable);
        let detector = LocalOpenCodeCli::new(
            CliSearch {
                path: Some(OsString::new()),
                home: Some(home.path().to_path_buf()),
                pathext: platform_pathext(),
            },
            Duration::from_millis(50),
        );
        let runner = FakeRunner {
            outcomes: Arc::new(BTreeMap::from([(
                executable.clone(),
                VersionOutcome::Ok("2.4.1".into()),
            )])),
        };

        assert_eq!(
            detector.detect_with(&runner),
            CliStatus::Found {
                command: executable,
                version: "2.4.1".into()
            }
        );
    }

    #[test]
    fn path_is_searched_before_the_installer_directory() {
        let home = root();
        let path_dir = root();
        let installer = home.path().join(".opencode").join("bin");
        std::fs::create_dir_all(&installer).expect("installer directory");
        let name = if cfg!(windows) {
            "opencode.exe"
        } else {
            "opencode"
        };
        write_stub(&installer.join(name));
        write_stub(&path_dir.path().join(name));
        let search = CliSearch {
            path: Some(path_dir.path().as_os_str().to_owned()),
            home: Some(home.path().to_path_buf()),
            pathext: platform_pathext(),
        };

        assert_eq!(
            resolve(&search),
            Some(path_dir.path().join(name)),
            "PATH must win deterministically"
        );
    }

    #[test]
    fn a_missing_cli_is_not_found() {
        let home = root();
        let detector = LocalOpenCodeCli::new(
            CliSearch {
                path: Some(OsString::new()),
                home: Some(home.path().to_path_buf()),
                pathext: platform_pathext(),
            },
            Duration::from_millis(50),
        );
        let runner = FakeRunner {
            outcomes: Arc::new(BTreeMap::new()),
        };

        assert_eq!(detector.detect_with(&runner), CliStatus::NotFound);
    }

    #[test]
    fn a_broken_cli_is_reported_as_broken() {
        let home = root();
        let bin = home.path().join(".opencode").join("bin");
        std::fs::create_dir_all(&bin).expect("installer directory");
        let executable = bin.join(if cfg!(windows) {
            "opencode.exe"
        } else {
            "opencode"
        });
        write_stub(&executable);
        let detector = LocalOpenCodeCli::new(
            CliSearch {
                path: Some(OsString::new()),
                home: Some(home.path().to_path_buf()),
                pathext: platform_pathext(),
            },
            Duration::from_millis(50),
        );
        let runner = FakeRunner {
            outcomes: Arc::new(BTreeMap::from([(
                executable,
                VersionOutcome::Failed("not a valid application".into()),
            )])),
        };

        assert!(matches!(
            detector.detect_with(&runner),
            CliStatus::Broken { .. }
        ));
    }

    #[test]
    fn a_timed_out_cli_is_reported_as_timed_out() {
        let home = root();
        let bin = home.path().join(".opencode").join("bin");
        std::fs::create_dir_all(&bin).expect("installer directory");
        let executable = bin.join(if cfg!(windows) {
            "opencode.exe"
        } else {
            "opencode"
        });
        write_stub(&executable);
        let detector = LocalOpenCodeCli::new(
            CliSearch {
                path: Some(OsString::new()),
                home: Some(home.path().to_path_buf()),
                pathext: platform_pathext(),
            },
            Duration::from_millis(50),
        );
        let runner = FakeRunner {
            outcomes: Arc::new(BTreeMap::from([(executable, VersionOutcome::TimedOut)])),
        };

        assert_eq!(detector.detect_with(&runner), CliStatus::TimedOut);
    }

    #[cfg(unix)]
    #[test]
    fn a_non_executable_on_path_does_not_shadow_the_installer_cli() {
        let home = root();
        let path_dir = root();
        let installer = home.path().join(".opencode").join("bin");
        std::fs::create_dir_all(&installer).expect("installer directory");
        // A regular file with no execute bit: `resolve` must skip it rather
        // than report the working installer CLI as broken.
        std::fs::write(path_dir.path().join("opencode"), b"stub").expect("path stub");
        let installed = installer.join("opencode");
        write_stub(&installed);
        let search = CliSearch {
            path: Some(path_dir.path().as_os_str().to_owned()),
            home: Some(home.path().to_path_buf()),
            pathext: platform_pathext(),
        };

        assert_eq!(resolve(&search), Some(installed));
    }

    #[cfg(unix)]
    #[test]
    fn pathext_is_ignored_on_unix_so_the_bare_cli_is_found() {
        let path_dir = root();
        let bare = path_dir.path().join("opencode");
        write_stub(&bare);
        let search = CliSearch {
            path: Some(path_dir.path().as_os_str().to_owned()),
            home: None,
            // A stray Unix PATHEXT must not replace the bare candidate
            // with ".exe"-style names and miss the working CLI.
            pathext: Some(OsString::from(".EXE;.BAT;.CMD")),
        };

        assert_eq!(resolve(&search), Some(bare));
        assert!(
            executable_extensions(Some(std::ffi::OsStr::new(".EXE"))).is_empty(),
            "PATHEXT has no meaning off Windows"
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_timed_out_version_command_with_a_pipe_holding_grandchild_returns() {
        let directory = root();
        let script = directory.path().join("opencode");
        // The grandchild inherits the pipes and keeps them open after the
        // child is killed, so its readers stay blocked; the bounded join
        // must still let the call return (detaching those readers).
        write_executable(&script, b"#!/bin/sh\nsleep 30 &\nwait\n");

        let started = Instant::now();
        let outcome = run_version(&script, Duration::from_millis(200));

        assert_eq!(outcome, VersionOutcome::TimedOut);
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "a killed command whose pipes stay open must not hang the caller: {:?}",
            started.elapsed()
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_chatty_version_command_is_drained_past_the_capture_cap() {
        let directory = root();
        let script = directory.path().join("opencode");
        write_executable(
            &script,
            b"#!/bin/sh\nprintf '9.9.9\n'\nhead -c 200000 /dev/zero | tr '\\0' 'x' >&2\n",
        );

        let outcome = run_version(&script, Duration::from_secs(10));

        assert_eq!(outcome, VersionOutcome::Ok("9.9.9".into()));
    }

    #[test]
    fn the_installer_directory_is_exactly_home_dot_opencode_bin() {
        let home = Path::new("C:/Users/example");
        let search = CliSearch {
            path: Some(OsString::new()),
            home: Some(home.to_path_buf()),
            pathext: platform_pathext(),
        };
        assert_eq!(
            resolve(&search),
            None,
            "an absent installer directory is not guessed from elsewhere"
        );
    }
}
