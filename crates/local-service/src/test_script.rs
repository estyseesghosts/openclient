//! Executable scripts for tests that run them.

use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::process::Stdio;

/// Writes `contents` to an executable file at `path`.
///
/// A child process does the writing. If this process held the file open for
/// writing, a test on another thread that forks at that moment would copy the
/// descriptor, and running the script would fail with "text file busy".
pub(crate) fn write_executable(path: &Path, contents: &[u8]) {
    let mut writer = Command::new("/bin/sh")
        .args(["-c", "cat > \"$1\" && chmod 755 \"$1\"", "write-executable"])
        .arg(path)
        .stdin(Stdio::piped())
        .spawn()
        .expect("start the script writer");
    writer
        .stdin
        .take()
        .expect("the writer's input is piped")
        .write_all(contents)
        .expect("send the script");
    let status = writer.wait().expect("wait for the script writer");
    assert!(
        status.success(),
        "cannot write {}: {status}",
        path.display()
    );
}
