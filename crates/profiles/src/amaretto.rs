//! Local Amaretto profiles, which attach to the daemon already running.
//!
//! Amaretto owns its sessions and configuration. Nothing here reads or
//! writes them, and nothing starts a process.

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use backend_amaretto::AmarettoConnector;
use harness_api::Connector;
use identity::ServerId;
use storage_redb::AmarettoLaunchRecord;
use storage_redb::HarnessKind;
use storage_redb::ServerProfile;
use storage_redb::Store;

use crate::ProfileError;
use crate::StoredServer;

// Variable names that mark a secret are refused by
// crate::is_secret_variable_name. Profiles hold none.

/// Why an Amaretto profile was refused.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum AmarettoProfileError {
    /// The socket path is relative or empty.
    #[error("the socket path must be a full path")]
    Socket,
    /// The working directory is relative or absent.
    #[error("the working directory must be an existing full path")]
    WorkingDirectory,
    /// A path cannot be stored as text.
    #[error("the path is not valid Unicode")]
    NotUnicode,
    /// A variable name is malformed.
    #[error("an environment variable name is invalid")]
    VariableName,
    /// A variable would put a secret in the profile database.
    #[error("{0} looks like a secret; set it in Amaretto or your environment instead")]
    SecretVariable(String),
    /// Environment variables were supplied for an attach-only profile.
    #[error("Amaretto profiles attach to the running daemon and store no environment; set variables in Amaretto or your environment instead")]
    EnvironmentUnused,
}

/// What a person supplies to add Amaretto.
#[derive(Clone, Debug)]
pub struct AmarettoRequest {
    /// Display name.
    pub alias: Option<String>,
    /// Absolute path of the daemon Unix socket.
    pub socket: PathBuf,
    /// Directory a started session would use.
    pub working_directory: PathBuf,
    /// Non-secret variables associated with the profile.
    pub environment: BTreeMap<String, String>,
}

fn text(path: &Path) -> Result<String, AmarettoProfileError> {
    path.to_str()
        .map(str::to_owned)
        .ok_or(AmarettoProfileError::NotUnicode)
}

fn validate(request: &AmarettoRequest) -> Result<AmarettoLaunchRecord, AmarettoProfileError> {
    if !request.socket.is_absolute() {
        return Err(AmarettoProfileError::Socket);
    }
    if !request.working_directory.is_absolute() || !request.working_directory.is_dir() {
        return Err(AmarettoProfileError::WorkingDirectory);
    }
    for (name, value) in &request.environment {
        if name.is_empty() || name.contains(['=', '\0']) || value.contains('\0') {
            return Err(AmarettoProfileError::VariableName);
        }
        if crate::is_secret_variable_name(name) {
            return Err(AmarettoProfileError::SecretVariable(name.clone()));
        }
    }
    // OC-13#9: the launch record has no environment field, so
    // accepting variables here would drop them silently. Refuse
    // instead; secret-looking names above still get their own error.
    if !request.environment.is_empty() {
        return Err(AmarettoProfileError::EnvironmentUnused);
    }
    Ok(AmarettoLaunchRecord {
        socket: text(&request.socket)?,
        working_directory: text(&request.working_directory)?,
    })
}

fn store_amaretto_profile(
    store: &Store,
    request: &AmarettoRequest,
) -> Result<ServerId, ProfileError> {
    let launch = validate(request)?;
    let _lock = store.lock_profile_operations()?;
    let server = ServerId::new();
    let alias = request
        .alias
        .as_deref()
        .map(str::trim)
        .filter(|alias| !alias.is_empty())
        .unwrap_or("Amaretto")
        .to_owned();
    let profile = ServerProfile {
        harness: HarnessKind::Amaretto,
        alias: Some(crate::pairing::unique_alias(store, server, &alias)?),
        endpoint: String::new(),
        local: true,
        local_installation: None,
        local_source: None,
        auth_ref: None,
        allow_plaintext: false,
        paired_at_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| {
                i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
            }),
        codex: None,
        amaretto: Some(launch),
    };
    let snapshot = store.profile_snapshot(server)?;
    store.compare_and_put_profile(server, &snapshot, &profile)?;
    Ok(server)
}

/// Stores a new Amaretto profile under a fresh identity. Remove it with
/// crate::unpair_server.
///
/// # Errors
///
/// Returns the errors of [`add_amaretto_request`] for an empty request.
pub fn add_amaretto_profile(
    store: &Store,
    socket: &Path,
    working_directory: &Path,
) -> Result<ServerId, ProfileError> {
    add_amaretto_request(
        store,
        &AmarettoRequest {
            alias: None,
            socket: socket.to_path_buf(),
            working_directory: working_directory.to_path_buf(),
            environment: BTreeMap::new(),
        },
    )
}

/// Stores a new Amaretto profile described by request. Secret-looking
/// environment variables are refused instead of being persisted.
///
/// # Errors
///
/// Returns [`ProfileError::Amaretto`] when the request is refused, including
/// when an environment variable looks like a secret, and
/// [`ProfileError::Storage`] when the profile cannot be written.
pub fn add_amaretto_request(
    store: &Store,
    request: &AmarettoRequest,
) -> Result<ServerId, ProfileError> {
    store_amaretto_profile(store, request)
}

/// Every Amaretto profile, newest first.
///
/// # Errors
///
/// Returns [`ProfileError::Storage`] when the profile records cannot be read.
pub fn amaretto_profiles(store: &Store) -> Result<Vec<StoredServer>, ProfileError> {
    crate::registry::profiles_of(store, HarnessKind::Amaretto)
}

/// The default Amaretto daemon socket path.
///
/// This is the path the daemon itself resolves, so a client that has no saved
/// profile can find a daemon that is already running. Resolving it starts
/// nothing, and a path of 100 bytes or longer is an error, never truncated.
///
/// # Errors
///
/// Returns [`backend_amaretto::SocketPathError`] when the default path is 100
/// bytes or longer.
pub fn amaretto_default_socket() -> Result<PathBuf, backend_amaretto::SocketPathError> {
    backend_amaretto::default_socket_path()
}

/// Builds the connector for one daemon socket. Building it dials nothing.
#[must_use]
pub fn amaretto_socket_connector(socket: &Path) -> Arc<dyn Connector> {
    Arc::new(AmarettoConnector::new(socket.to_path_buf()))
}

/// The connector for a stored Amaretto profile, or None when the identity
/// names none. Building it starts nothing.
///
/// # Errors
///
/// Returns [`ProfileError::Storage`] when the stored profile cannot be read.
pub fn amaretto_connector(
    store: &Store,
    server: ServerId,
) -> Result<Option<Arc<dyn Connector>>, ProfileError> {
    let Some(launch) = store
        .profile(server)?
        .filter(|profile| profile.harness == HarnessKind::Amaretto)
        .and_then(|profile| profile.amaretto)
    else {
        return Ok(None);
    };
    if launch.socket.is_empty() {
        return Ok(None);
    }
    // Attach only: the daemon is the person's, and nothing here starts one.
    Ok(Some(Arc::new(AmarettoConnector::new(PathBuf::from(
        launch.socket,
    )))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_profile_is_stored_apart_from_opencode_servers() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::open(&directory.path().join("profiles.redb")).unwrap();
        let socket = directory.path().join("amaretto.sock");
        let first = add_amaretto_profile(&store, &socket, directory.path()).unwrap();
        let second = add_amaretto_profile(&store, &socket, directory.path()).unwrap();
        assert_ne!(first, second);
        let listed = amaretto_profiles(&store).unwrap();
        assert_eq!(listed.len(), 2);
        assert_ne!(listed[0].alias(), listed[1].alias());
        assert!(crate::stored_servers(&store).unwrap().is_empty());
        assert!(amaretto_connector(&store, first).unwrap().is_some());
        assert!(amaretto_connector(&store, ServerId::new())
            .unwrap()
            .is_none());
    }

    #[test]
    fn environment_is_refused_instead_of_silently_dropped() {
        // Regression for OC-13#9.
        let directory = tempfile::tempdir().unwrap();
        let mut request = AmarettoRequest {
            alias: None,
            socket: directory.path().join("amaretto.sock"),
            working_directory: directory.path().to_path_buf(),
            environment: BTreeMap::new(),
        };
        request.environment.insert("EDITOR".into(), "vi".into());
        assert!(matches!(
            validate(&request),
            Err(AmarettoProfileError::EnvironmentUnused)
        ));
    }

    #[test]
    fn widened_secret_names_are_refused() {
        // Audit #177 applies to Amaretto profiles too; they share the
        // same persisted-environment shape as Codex profiles.
        let directory = tempfile::tempdir().unwrap();
        let mut request = AmarettoRequest {
            alias: None,
            socket: directory.path().join("amaretto.sock"),
            working_directory: directory.path().to_path_buf(),
            environment: BTreeMap::new(),
        };
        request
            .environment
            .insert("SESSION_COOKIE".into(), "x".into());
        assert!(matches!(
            validate(&request),
            Err(AmarettoProfileError::SecretVariable(_))
        ));
        request.environment.clear();
        request.environment.insert("AUTHOR_NAME".into(), "x".into());
        // Not a secret, so it passes the name checks and reaches the
        // OC-13#9 refusal: attach-only profiles store no environment.
        assert!(matches!(
            validate(&request),
            Err(AmarettoProfileError::EnvironmentUnused)
        ));
    }

    #[test]
    fn secrets_are_refused() {
        let directory = tempfile::tempdir().unwrap();
        let mut request = AmarettoRequest {
            alias: None,
            socket: directory.path().join("amaretto.sock"),
            working_directory: directory.path().to_path_buf(),
            environment: BTreeMap::new(),
        };
        request
            .environment
            .insert("amaretto_api_key".into(), "x".into());
        assert!(matches!(
            validate(&request),
            Err(AmarettoProfileError::SecretVariable(_))
        ));
    }

    #[test]
    fn relative_paths_are_refused() {
        let request = AmarettoRequest {
            alias: None,
            socket: PathBuf::from("relative.sock"),
            working_directory: PathBuf::from("."),
            environment: BTreeMap::new(),
        };
        assert!(matches!(
            validate(&request),
            Err(AmarettoProfileError::Socket)
        ));
    }
}
