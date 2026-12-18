//! The error type every xtask command reports.

use std::error::Error;
use std::fmt;
use std::io;
use std::path::PathBuf;
use std::process::ExitStatus;

/// Why an xtask command failed.
#[derive(Debug)]
pub(crate) enum TaskError {
    /// The command line could not be understood.
    Usage(String),
    /// A child process could not be started.
    Spawn { command: String, source: io::Error },
    /// A child process ran and exited unsuccessfully.
    Failed { command: String, status: ExitStatus },
    /// A file could not be read.
    Read { path: PathBuf, source: io::Error },
    /// A Rust source file could not be parsed.
    Parse { path: PathBuf, source: syn::Error },
    /// `cargo metadata` printed output that is not the expected JSON.
    Metadata(String),
    /// The style rules reported violations.
    StyleViolations { count: usize },
    /// Workspace members break the manifest policy.
    ManifestPolicy { count: usize },
}

impl fmt::Display for TaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Usage(message) => write!(f, "{message}"),
            Self::Spawn { command, source } => write!(f, "could not run `{command}`: {source}"),
            Self::Failed { command, status } => write!(f, "`{command}` failed ({status})"),
            Self::Read { path, source } => write!(f, "could not read {}: {source}", path.display()),
            Self::Parse { path, source } => {
                let start = source.span().start();
                write!(
                    f,
                    "{}:{}: parse error: {source}",
                    path.display(),
                    start.line
                )
            }
            Self::Metadata(message) => write!(f, "unexpected `cargo metadata` output: {message}"),
            Self::StyleViolations { count } => write!(f, "{count} style violation(s)"),
            Self::ManifestPolicy { count } => write!(f, "{count} manifest policy violation(s)"),
        }
    }
}

impl Error for TaskError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Spawn { source, .. } | Self::Read { source, .. } => Some(source),
            Self::Parse { source, .. } => Some(source),
            Self::Usage(_)
            | Self::Failed { .. }
            | Self::Metadata(_)
            | Self::StyleViolations { .. }
            | Self::ManifestPolicy { .. } => None,
        }
    }
}
