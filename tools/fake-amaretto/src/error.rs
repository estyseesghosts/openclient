//! Errors from binding and running a `FakeDaemon`.

/// Why binding or running the fake daemon failed.
#[derive(Debug, thiserror::Error)]
pub enum FakeError {
    /// The socket could not be bound.
    #[error("could not bind fake amaretto socket at {path}: {source}")]
    Bind {
        /// Socket path that failed to bind.
        path: std::path::PathBuf,
        /// Underlying I/O error.
        source: std::io::Error,
    },
    /// The socket path has no parent directory to create.
    #[error("fake amaretto socket path has no parent directory: {0}")]
    NoParent(std::path::PathBuf),
}
