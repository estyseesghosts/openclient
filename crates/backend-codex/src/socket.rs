//! The local socket a running Codex daemon listens on.
//!
//! Tokio has no Unix sockets on Windows, so one thread per direction moves the
//! bytes between a blocking socket and an in-memory stream on every platform.

use std::io::Read;
use std::io::Write;
use std::net::Shutdown;
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::thread;

use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::io::DuplexStream;
use tokio::runtime::Handle;
#[cfg(windows)]
use uds_windows::UnixStream;

const BUFFER_BYTES: usize = 64 * 1024;

/// Closes the socket when dropped. The daemon itself keeps running.
pub(crate) struct Link(UnixStream);

impl Drop for Link {
    fn drop(&mut self) {
        // Already closed is the only expected failure.
        // Best-effort shutdown; the socket may already be closed.
        drop(self.0.shutdown(Shutdown::Both));
    }
}

/// Whether something is accepting connections on this socket. Sends nothing.
#[must_use]
pub fn daemon_listening(socket: &Path) -> bool {
    UnixStream::connect(socket).is_ok()
}

pub(crate) fn connect(socket: &Path) -> std::io::Result<(DuplexStream, Link)> {
    let mut reading = UnixStream::connect(socket)?;
    let mut writing = reading.try_clone()?;
    let link = Link(reading.try_clone()?);
    let (near, far) = tokio::io::duplex(BUFFER_BYTES);
    let (mut outgoing, mut incoming) = tokio::io::split(far);
    let runtime = Handle::current();
    let writer_runtime = runtime.clone();
    thread::Builder::new()
        .name("codex-socket-read".into())
        .spawn(move || {
            let mut buffer = [0_u8; 8192];
            while let Ok(read @ 1..) = reading.read(&mut buffer) {
                let sent = runtime.block_on(incoming.write_all(&buffer[..read]));
                if sent.is_err() {
                    break;
                }
            }
            // Best-effort shutdown; the socket may already be closed.
            drop(runtime.block_on(incoming.shutdown()));
        })?;
    thread::Builder::new()
        .name("codex-socket-write".into())
        .spawn(move || {
            let mut buffer = [0_u8; 8192];
            while let Ok(read @ 1..) = writer_runtime.block_on(outgoing.read(&mut buffer)) {
                if writing.write_all(&buffer[..read]).is_err() {
                    break;
                }
            }
            // Best-effort shutdown; the socket may already be closed.
            drop(writing.shutdown(Shutdown::Both));
        })?;
    Ok((near, link))
}
