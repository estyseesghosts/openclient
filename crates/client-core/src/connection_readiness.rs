//! What a person can be told about one local harness connection.

use runtime::ConnectionStatus;

/// Readiness of a connection that starts a local executable.
///
/// It carries no account, provider or credential detail: the harness owns
/// those and reports only whether it needs setup of its own.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectionReadiness {
    /// The registered executable is not there any more.
    ExecutableMissing,
    /// The executable could not be started or is not a supported version.
    Incompatible,
    /// A connection attempt is running.
    Connecting,
    /// The connection is live.
    Ready,
    /// The harness must be signed in or configured with its own tools.
    ExternalSetupNeeded,
    /// Not connected; a retry may succeed.
    Disconnected,
}

/// Whether the harness executable is on disk, as checked by the host.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExecutableFile {
    /// The executable is present.
    Present,
    /// The executable is missing.
    Missing,
}

/// Classifies one connection from its published status.
///
/// `executable` is checked by the host. A live connection stays ready
/// even if the file has since been replaced on disk.
#[must_use]
pub fn connection_readiness(
    status: ConnectionStatus,
    executable: ExecutableFile,
) -> ConnectionReadiness {
    match status {
        ConnectionStatus::Ready => ConnectionReadiness::Ready,
        _ if executable == ExecutableFile::Missing => ConnectionReadiness::ExecutableMissing,
        ConnectionStatus::Connecting => ConnectionReadiness::Connecting,
        ConnectionStatus::Unauthorized => ConnectionReadiness::ExternalSetupNeeded,
        ConnectionStatus::Incompatible => ConnectionReadiness::Incompatible,
        ConnectionStatus::Offline | ConnectionStatus::Stopped => ConnectionReadiness::Disconnected,
    }
}

#[cfg(test)]
mod tests {
    use runtime::ConnectionStatus;

    use super::connection_readiness;
    use super::ConnectionReadiness;
    use super::ExecutableFile;

    #[test]
    fn a_missing_executable_is_not_reported_as_a_version_problem() {
        assert_eq!(
            connection_readiness(ConnectionStatus::Incompatible, ExecutableFile::Missing),
            ConnectionReadiness::ExecutableMissing
        );
        assert_eq!(
            connection_readiness(ConnectionStatus::Incompatible, ExecutableFile::Present),
            ConnectionReadiness::Incompatible
        );
    }

    #[test]
    fn a_missing_sign_in_asks_for_setup_in_the_harness() {
        assert_eq!(
            connection_readiness(ConnectionStatus::Unauthorized, ExecutableFile::Present),
            ConnectionReadiness::ExternalSetupNeeded
        );
    }

    #[test]
    fn a_live_connection_stays_ready() {
        assert_eq!(
            connection_readiness(ConnectionStatus::Ready, ExecutableFile::Missing),
            ConnectionReadiness::Ready
        );
    }
}
