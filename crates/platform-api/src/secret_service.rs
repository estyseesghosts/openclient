//! Linux credential storage through the freedesktop Secret Service.
//!
//! The adapter drives `secret-tool` (libsecret's command-line client, package
//! `libsecret` / `libsecret-tools`), which talks to whichever Secret Service
//! provider the session runs: GNOME Keyring, KWallet 5.97+ or KeePassXC.
//! A subprocess keeps the workspace's `unsafe_code = "forbid"` lint and needs
//! no D-Bus crate; the secret crosses only the child's stdin and stdout, never
//! its argument list or environment, so it never appears in `ps` output.
//!
//! Items are stored under two attributes: `service=sandcat` and
//! `reference=<SecretRef>`. A lookup matches both, so a profile can never read
//! another profile's secret or an unrelated application's item.
//!
//! **Fail closed.** [`SecretServiceStore::open`] probes the service with a
//! lookup. A missing `secret-tool`, no D-Bus session (SSH, a container, a bare
//! TTY), a locked collection the user declines to unlock, or any other error
//! makes `open` fail. Every call is also bounded by a timeout: a hung
//! tool reports Unavailable instead of blocking forever. There is no
//! plaintext fallback: callers report the
//! error, and pairing a remote server stays possible only for the current
//! process through [`crate::MemorySecretStore`] if the client offers that.

use std::ffi::OsStr;
use std::io::Read;
use std::io::Write;
use std::path::PathBuf;
use std::process::Command;
use std::process::Output;
use std::process::Stdio;
use std::sync::mpsc;
use std::time::Duration;
use std::time::Instant;

use crate::secret::SecretRef;
use crate::secret::SecretStore;
use crate::secret::SecretStoreError;
use crate::secret::SecretString;

/// Attribute value naming this application's items.
const SERVICE: &str = "sandcat";
/// Reference used by the capability probe. It is never written.
const PROBE_REFERENCE: &str = "sandcat-capability-probe";
/// Upper bound for one `secret-tool` call. A locked collection or a hung
/// session bus otherwise blocks pairing and startup forever.
const CALL_TIMEOUT: Duration = Duration::from_secs(10);

/// A Secret Service backed [`SecretStore`].
#[derive(Clone, Debug)]
pub struct SecretServiceStore {
    program: PathBuf,
    timeout: Duration,
}

impl SecretServiceStore {
    /// Opens the session's Secret Service through `secret-tool` on `PATH`.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Self::open_with_program`].
    pub fn open() -> Result<Self, SecretStoreError> {
        Self::open_with_program("secret-tool")
    }

    /// Opens through a specific `secret-tool` binary. Tests use this to
    /// inject a failing or recording program; clients normally call
    /// [`Self::open`].
    ///
    /// # Errors
    ///
    /// Returns [`SecretStoreError::Unavailable`] when the probe lookup reports a
    /// backend failure, and any other probe error unchanged, such as a program
    /// that cannot be run or a timeout.
    pub fn open_with_program(program: impl Into<PathBuf>) -> Result<Self, SecretStoreError> {
        let store = Self {
            program: program.into(),
            timeout: CALL_TIMEOUT,
        };
        store.lookup(PROBE_REFERENCE).map_err(|error| match error {
            SecretStoreError::Backend { message, .. } => SecretStoreError::Unavailable {
                reason: format!("the Secret Service is not usable: {message}"),
            },
            other => other,
        })?;
        Ok(store)
    }

    fn run(
        &self,
        operation: &'static str,
        args: &[&OsStr],
        stdin: Option<&[u8]>,
    ) -> Result<Output, SecretStoreError> {
        enum PipeOutcome {
            Stdin(Result<(), String>),
            Stdout(Result<Vec<u8>, String>),
            Stderr(Result<Vec<u8>, String>),
        }
        // The deadline is computed before any pipe work: writing stdin and
        // draining stdout/stderr run on threads governed by the same
        // deadline as the wait for exit, so a child that never reads, or a
        // grandchild holding a pipe after the child exits, cannot block
        // the caller past the timeout.
        let deadline = Instant::now() + self.timeout;
        let mut child = Command::new(&self.program)
            .args(args)
            .stdin(if stdin.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| SecretStoreError::Unavailable {
                reason: format!("could not run {}: {error}", self.program.display()),
            })?;
        let (sender, receiver) = mpsc::channel();
        let mut stdin_outcome = Some(Ok(()));
        if let Some(bytes) = stdin {
            if let Some(mut pipe) = child.stdin.take() {
                let sender = sender.clone();
                let bytes = bytes.to_vec();
                std::thread::spawn(move || {
                    let outcome = pipe
                        .write_all(&bytes)
                        .and_then(|()| pipe.flush())
                        .map_err(|error| error.to_string());
                    // The receiver may already be gone; a failed send is not an error here.
                    drop(sender.send(PipeOutcome::Stdin(outcome)));
                });
                stdin_outcome = None;
            }
        }
        let mut stdout_outcome = None;
        if let Some(mut pipe) = child.stdout.take() {
            let sender = sender.clone();
            std::thread::spawn(move || {
                let mut bytes = Vec::new();
                let outcome = pipe
                    .read_to_end(&mut bytes)
                    .map(|_| bytes)
                    .map_err(|error| error.to_string());
                drop(sender.send(PipeOutcome::Stdout(outcome)));
            });
        } else {
            stdout_outcome = Some(Ok(Vec::new()));
        }
        let mut stderr_outcome = None;
        if let Some(mut pipe) = child.stderr.take() {
            let sender = sender.clone();
            std::thread::spawn(move || {
                let mut bytes = Vec::new();
                let outcome = pipe
                    .read_to_end(&mut bytes)
                    .map(|_| bytes)
                    .map_err(|error| error.to_string());
                drop(sender.send(PipeOutcome::Stderr(outcome)));
            });
        } else {
            stderr_outcome = Some(Ok(Vec::new()));
        }
        drop(sender);
        let mut status = None;
        while status.is_none()
            || stdin_outcome.is_none()
            || stdout_outcome.is_none()
            || stderr_outcome.is_none()
        {
            let now = Instant::now();
            if now >= deadline {
                drop(child.kill());
                drop(child.wait());
                return Err(SecretStoreError::Unavailable {
                    reason: format!(
                        "{} did not answer within {:?}",
                        self.program.display(),
                        self.timeout
                    ),
                });
            }
            match receiver.recv_timeout((deadline - now).min(Duration::from_millis(10))) {
                Ok(PipeOutcome::Stdin(outcome)) => stdin_outcome = Some(outcome),
                Ok(PipeOutcome::Stdout(outcome)) => stdout_outcome = Some(outcome),
                Ok(PipeOutcome::Stderr(outcome)) => stderr_outcome = Some(outcome),
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
            if status.is_none() {
                match child.try_wait() {
                    Ok(Some(exited)) => status = Some(exited),
                    Ok(None) => {}
                    Err(error) => {
                        return Err(SecretStoreError::Backend {
                            operation,
                            message: error.to_string(),
                        });
                    }
                }
            }
        }
        stdin_outcome
            .expect("the loop ends only with every pipe outcome recorded")
            .map_err(|message| SecretStoreError::Backend { operation, message })?;
        let stdout = stdout_outcome
            .expect("the loop ends only with every pipe outcome recorded")
            .map_err(|message| SecretStoreError::Backend { operation, message })?;
        let stderr = stderr_outcome
            .expect("the loop ends only with every pipe outcome recorded")
            .map_err(|message| SecretStoreError::Backend { operation, message })?;
        Ok(Output {
            status: status.expect("the loop ends only after exit is observed"),
            stdout,
            stderr,
        })
    }

    /// Reads one item.
    ///
    /// libsecret's `secret-tool` (0.21, Fedora 44) exits 0 for a miss *and*
    /// for many failures, reporting the failure only on stderr. So: any
    /// stderr or a non-zero exit is a failure; otherwise empty stdout is a
    /// miss. [`SecretStore::put`] refuses empty secrets, so an empty item is
    /// never ours.
    fn lookup(&self, reference: &str) -> Result<Option<SecretString>, SecretStoreError> {
        let output = self.run(
            "read",
            &[
                OsStr::new("lookup"),
                OsStr::new("service"),
                OsStr::new(SERVICE),
                OsStr::new("reference"),
                OsStr::new(reference),
            ],
            None,
        )?;
        // Older releases exit 1, silently, on a miss.
        let silent_miss = output.status.code() == Some(1) && output.stdout.is_empty();
        if !output.stderr.is_empty() || !(output.status.success() || silent_miss) {
            return Err(failure("read", &output));
        }
        if output.stdout.is_empty() {
            return Ok(None);
        }
        let secret = String::from_utf8(output.stdout).map_err(|_| SecretStoreError::Backend {
            operation: "read",
            message: "the stored secret is not UTF-8".to_owned(),
        })?;
        Ok(Some(SecretString::new(secret)))
    }

    /// Runs a command whose only output is an error report.
    fn checked(
        &self,
        operation: &'static str,
        args: &[&OsStr],
        stdin: Option<&[u8]>,
    ) -> Result<(), SecretStoreError> {
        let output = self.run(operation, args, stdin)?;
        if output.status.success() && output.stderr.is_empty() {
            Ok(())
        } else {
            Err(failure(operation, &output))
        }
    }
}

impl SecretStore for SecretServiceStore {
    /// Stores the secret, then reads it back: a write that reported success
    /// but did not persist (a locked collection on some releases) is an
    /// error, never a silent loss.
    fn put(&self, reference: &SecretRef, secret: &SecretString) -> Result<(), SecretStoreError> {
        if secret.expose().is_empty() {
            return Err(SecretStoreError::Backend {
                operation: "write",
                message: "an empty secret cannot be stored".to_owned(),
            });
        }
        let label = format!("Sandcat credential {reference}");
        self.checked(
            "write",
            &[
                OsStr::new("store"),
                OsStr::new("--label"),
                OsStr::new(&label),
                OsStr::new("service"),
                OsStr::new(SERVICE),
                OsStr::new("reference"),
                OsStr::new(reference.as_str()),
            ],
            Some(secret.expose().as_bytes()),
        )?;
        match self.lookup(reference.as_str())? {
            Some(stored) if stored.expose() == secret.expose() => Ok(()),
            _ => Err(SecretStoreError::Backend {
                operation: "write",
                message: "the Secret Service did not keep the item (is the collection locked?)"
                    .to_owned(),
            }),
        }
    }

    fn get(&self, reference: &SecretRef) -> Result<Option<SecretString>, SecretStoreError> {
        self.lookup(reference.as_str())
    }

    /// Clears the item and confirms it is gone; `clear` itself does not say
    /// whether anything matched.
    fn delete(&self, reference: &SecretRef) -> Result<bool, SecretStoreError> {
        let existed = self.lookup(reference.as_str())?.is_some();
        self.checked(
            "delete",
            &[
                OsStr::new("clear"),
                OsStr::new("service"),
                OsStr::new(SERVICE),
                OsStr::new("reference"),
                OsStr::new(reference.as_str()),
            ],
            None,
        )?;
        if self.lookup(reference.as_str())?.is_some() {
            return Err(SecretStoreError::Backend {
                operation: "delete",
                message: "the Secret Service kept the item".to_owned(),
            });
        }
        Ok(existed)
    }
}

/// Builds a backend error from stderr only; stdout may hold the secret.
fn failure(operation: &'static str, output: &Output) -> SecretStoreError {
    let stderr = String::from_utf8_lossy(&output.stderr);
    let message = stderr.trim();
    SecretStoreError::Backend {
        operation,
        message: if message.is_empty() {
            format!("secret-tool exited with {}", output.status)
        } else {
            message.chars().take(200).collect()
        },
    }
}

#[cfg(all(test, unix))]
mod tests;
