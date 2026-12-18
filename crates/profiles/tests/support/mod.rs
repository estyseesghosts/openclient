//! Fixtures shared by the profile integration tests.

#![allow(
    dead_code,
    reason = "each integration test binary compiles this shared support module and uses only part of it"
)]

#[cfg(windows)]
use std::path::Path;

use tempfile::TempDir;

/// A temporary state root that satisfies the registration privacy policy.
///
/// The ambient temp directory may inherit grants for application containers,
/// sandbox groups or another local user; registration discovery now rejects
/// those, so fixtures create a root that grants only this user, SYSTEM and
/// Administrators.
pub(crate) fn private_temp_root() -> TempDir {
    let root = TempDir::new().expect("temporary directory should exist");
    #[cfg(windows)]
    restrict_to_current_user(root.path());
    root
}

#[cfg(windows)]
fn restrict_to_current_user(path: &Path) {
    use std::process::Command;

    let user = std::env::var("USERNAME").expect("Windows defines USERNAME");
    let rights = if path.is_dir() { "(OI)(CI)F" } else { "F" };
    let status = Command::new("icacls")
        .arg(path)
        .arg("/inheritance:r")
        .arg("/grant:r")
        .arg(format!("{user}:{rights}"))
        .arg("/grant:r")
        .arg(format!("SYSTEM:{rights}"))
        .arg("/grant:r")
        .arg(format!("Administrators:{rights}"))
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .expect("icacls is available on Windows");
    assert!(
        status.success(),
        "could not make {} private; icacls exited with {status}",
        path.display()
    );
}
