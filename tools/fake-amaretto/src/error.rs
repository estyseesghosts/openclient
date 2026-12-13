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
    /// A typed frame body could not be serialised. Internal to the
    /// fake; the proto bodies are plain data, so this means a bug.
    #[error("could not serialise frame body: {0}")]
    Serialise(#[from] serde_json::Error),
}
