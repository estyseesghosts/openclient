//! Shared disposable-service harness for the opt-in live OpenCode suites.
//!
//! Both suites (v2.3 and v2.4.3) drive a temporary OpenCode service the
//! same way; only their version expectations, binary hashes, mock
//! behaviours and assertions differ. Keeping the service plumbing here
//! means a fix (working directory, teardown kill safety) lands once.

use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;

use serde_json::Value;

/// The binary named by an opt-in environment variable, if it is a file.
pub fn binary_from_env(variable: &str) -> Option<PathBuf> {
    let value = std::env::var_os(variable)?;
    let path = PathBuf::from(value);
    path.is_file().then_some(path)
}

/// A currently free loopback port (bind, read, release; the usual race is
/// acceptable for a disposable test service).
pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .map(|address| address.port())
        .expect("a free loopback port")
}

/// A command against the disposable binary with every root redirected
/// under the test's temporary directory.
pub fn command(binary: &Path, root: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(binary);
    command.args(args).current_dir(root);
    for (key, path) in [
        ("XDG_CONFIG_HOME", root.join("config")),
        ("XDG_DATA_HOME", root.join("data")),
        ("XDG_CACHE_HOME", root.join("cache")),
        ("XDG_STATE_HOME", root.join("state")),
    ] {
        command.env(key, path);
    }
    command.env("SANDCAT_DATA_DIR", root.join("sandcat"));
    command
}

/// Runs a command and returns (success, combined output). A detached
/// daemon can inherit stdio, so output goes through a file handle.
pub fn output(binary: &Path, root: &Path, args: &[&str]) -> (bool, String) {
    let file = tempfile::NamedTempFile::new_in(root).expect("command output file");
    let mut command = command(binary, root, args);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::from(file.reopen().expect("stdout file")))
        .stderr(Stdio::from(file.reopen().expect("stderr file")));
    let ok = command.status().is_ok_and(|status| status.success());
    let text = std::fs::read_to_string(file.path()).unwrap_or_default();
    (ok, text)
}

/// Runs a command without inspecting its output.
pub fn quiet(binary: &Path, root: &Path, args: &[&str]) -> bool {
    output(binary, root, args).0
}

/// True when some whitespace-separated token in the output is exactly the
/// expected version, so "2.4.3" never matches "2.4.30".
#[allow(dead_code)]
pub fn version_token_matches(output: &str, expected: &str) -> bool {
    output.split_whitespace().any(|token| {
        let token = token.trim_matches(|c: char| !c.is_ascii_digit() && c != '.');
        token == expected
    })
}

/// True when some version token in the output starts with the prefix,
/// for suites that accept any patch release (2.3.x).
#[allow(dead_code)]
pub fn version_token_starts_with(output: &str, prefix: &str) -> bool {
    output.split_whitespace().any(|token| {
        let token = token.trim_matches(|c: char| !c.is_ascii_digit() && c != '.');
        token.starts_with(prefix)
    })
}

/// Stops exactly the disposable service this test started.
pub struct Service {
    binary: PathBuf,
    root: PathBuf,
    pid: Option<u32>,
    pub url: String,
    pub password: String,
}

impl Drop for Service {
    fn drop(&mut self) {
        // The supported stop path runs first. Only when it failed do we
        // fall back to killing the recorded PID, and on Unix only when
        // /proc still shows that PID running our binary: by the time a
        // successful stop has landed, the PID may already have been
        // reused by an unrelated process.
        let stopped = quiet(&self.binary, &self.root, &["service", "stop"]);
        if stopped {
            return;
        }
        if let Some(pid) = self.pid {
            #[cfg(windows)]
            {
                let _ = Command::new("taskkill")
                    .args(["/PID", &pid.to_string(), "/F"])
                    .output();
            }
            #[cfg(unix)]
            {
                if pid_looks_like_service(pid, &self.binary) {
                    let _ = Command::new("kill").args(["-9", &pid.to_string()]).output();
                }
            }
            #[cfg(not(any(windows, unix)))]
            {
                let _ = pid;
            }
        }
    }
}

/// On Unix, whether /proc still shows this PID executing our binary.
#[cfg(unix)]
fn pid_looks_like_service(pid: u32, binary: &Path) -> bool {
    let Ok(cmdline) = std::fs::read(format!("/proc/{pid}/cmdline")) else {
        return false;
    };
    let cmdline = String::from_utf8_lossy(&cmdline);
    let path = binary.to_string_lossy();
    let name = binary
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    cmdline.contains(path.as_ref()) || (!name.is_empty() && cmdline.contains(&name))
}

/// Starts the disposable service and records its pid, url and password.
pub fn start_service(binary: &Path, root: &Path, port: u16) -> Service {
    let (ok, text) = output(binary, root, &["service", "set", "port", &port.to_string()]);
    assert!(ok, "service set port failed: {text}");
    let (ok, started) = output(binary, root, &["service", "start"]);
    assert!(ok, "service start failed: {started}");
    let started_url = started
        .lines()
        .rev()
        .map(str::trim)
        .find(|line| line.starts_with("http://"))
        .map(str::to_owned);
    // The guard exists before any parsing so a malformed status can never leak
    // a daemon past the panicking test.
    let mut service = Service {
        binary: binary.to_owned(),
        root: root.to_owned(),
        pid: None,
        url: started_url.unwrap_or_default(),
        password: String::new(),
    };
    let status_path = root.join("state").join("opencode").join("service.json");
    let mut status = None;
    for _ in 0..50 {
        if let Ok(text) = std::fs::read_to_string(&status_path) {
            if let Ok(parsed) = serde_json::from_str::<Value>(text.trim()) {
                status = Some(parsed);
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let status = status.unwrap_or_else(|| {
        panic!(
            "service status was not written at {}",
            status_path.display()
        )
    });
    service.url = status["url"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| service.url.clone());
    service.password = status["password"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_default();
    service.pid = status["pid"]
        .as_u64()
        .and_then(|pid| u32::try_from(pid).ok());
    assert!(
        service.url.contains(&port.to_string()),
        "unexpected service URL {}",
        service.url
    );
    assert!(
        !service.password.is_empty(),
        "service password was not written"
    );
    service
}
