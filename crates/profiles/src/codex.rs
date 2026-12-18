//! Local Codex profiles, which join the daemon already running.
//!
//! Codex owns its account and configuration. Nothing here reads or writes
//! them, and nothing starts a process.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use backend_codex::CodexConnector;
use backend_codex::CodexSettings;
use harness_api::Connector;
use identity::ServerId;
use storage_redb::CodexLaunchRecord;
use storage_redb::HarnessKind;
use storage_redb::ServerProfile;
use storage_redb::Store;

use crate::ProfileError;
use crate::StoredServer;

// Variable names that mark a secret are refused by
// crate::is_secret_variable_name. Profiles hold none.

/// Why a Codex profile was refused.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum CodexProfileError {
    /// The working directory is relative or absent.
    #[error("the working directory must be an existing full path")]
    WorkingDirectory,
    /// A working directory was supplied for an attach-only profile.
    #[error("Codex profiles attach to the running daemon and start nothing, so a working directory would never be used")]
    WorkingDirectoryUnused,
    /// A path cannot be stored as text.
    #[error("the path is not valid Unicode")]
    NotUnicode,
    /// A variable name is malformed.
    #[error("an environment variable name is invalid")]
    VariableName,
    /// A variable would put a secret in the profile database.
    #[error("{0} looks like a secret; set it in Codex or your environment instead")]
    SecretVariable(String),
}

/// What a person supplies to add Codex.
#[derive(Clone, Debug, Default)]
pub struct CodexRequest {
    /// Display name.
    pub alias: Option<String>,
    /// Directory a started process would use.
    pub working_directory: Option<PathBuf>,
    /// Non-secret variables added to the inherited environment.
    pub environment: BTreeMap<String, String>,
}

fn validate(request: &CodexRequest) -> Result<CodexLaunchRecord, CodexProfileError> {
    // OC-13#9: profiles attach to the person's running daemon and
    // start nothing, so a working directory would be validated,
    // stored and then ignored. Refuse it instead of carrying dead
    // configuration; legacy stored values are simply not read.
    let working_directory = match &request.working_directory {
        Some(_) => return Err(CodexProfileError::WorkingDirectoryUnused),
        None => None,
    };
    for (name, value) in &request.environment {
        if name.is_empty() || name.contains(['=', '\0']) || value.contains('\0') {
            return Err(CodexProfileError::VariableName);
        }
        if crate::is_secret_variable_name(name) {
            return Err(CodexProfileError::SecretVariable(name.clone()));
        }
    }
    Ok(CodexLaunchRecord {
        // Attaching needs no program.
        executable: String::new(),
        working_directory,
        environment: request.environment.clone(),
    })
}

/// Stores a new Codex profile under a fresh identity. Remove it with
/// [`crate::unpair_server`].
///
/// # Errors
///
/// Returns [`ProfileError::Codex`] when the request fails validation, and
/// storage errors when the profile lock, the alias check, or the profile write
/// fails.
pub fn add_codex_profile(store: &Store, request: &CodexRequest) -> Result<ServerId, ProfileError> {
    let launch = validate(request)?;
    let _lock = store.lock_profile_operations()?;
    let server = ServerId::new();
    let alias = request
        .alias
        .as_deref()
        .map(str::trim)
        .filter(|alias| !alias.is_empty())
        .unwrap_or("Codex")
        .to_owned();
    let profile = ServerProfile {
        harness: HarnessKind::Codex,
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
        codex: Some(launch),
        amaretto: None,
    };
    let snapshot = store.profile_snapshot(server)?;
    store.compare_and_put_profile(server, &snapshot, &profile)?;
    Ok(server)
}

/// Every Codex profile, newest first.
///
/// # Errors
///
/// Returns [`ProfileError::Storage`] when the profile records cannot be read.
pub fn codex_profiles(store: &Store) -> Result<Vec<StoredServer>, ProfileError> {
    crate::registry::profiles_of(store, HarnessKind::Codex)
}

fn autoconnect_preference(server: ServerId) -> String {
    format!("profiles.codex.autoconnect.{server}")
}

/// Records whether this profile starts with the application. A profile starts
/// nothing until a person has connected it once.
///
/// # Errors
///
/// Returns [`ProfileError::Storage`] when the preference cannot be written.
pub fn set_codex_autoconnect(
    store: &Store,
    server: ServerId,
    enabled: bool,
) -> Result<(), ProfileError> {
    let value = if enabled { "on" } else { "off" };
    store.put_preference(&autoconnect_preference(server), value)?;
    Ok(())
}

/// Whether a person connected this profile and has not disconnected it.
///
/// # Errors
///
/// Returns [`ProfileError::Storage`] when the preference cannot be read.
pub fn codex_autoconnect(store: &Store, server: ServerId) -> Result<bool, ProfileError> {
    Ok(store
        .preference(&autoconnect_preference(server))?
        .as_deref()
        == Some("on"))
}

/// The control socket under a Codex home directory.
fn socket_in(codex_home: Option<OsString>, user_home: Option<OsString>) -> Option<PathBuf> {
    // OC-13#5: a relative CODEX_HOME or HOME would resolve the socket
    // under the process working directory, not the person's home.
    let home = match codex_home.filter(|value| !value.is_empty()) {
        Some(home) => {
            let path = PathBuf::from(home);
            if !path.is_absolute() {
                return None;
            }
            path
        }
        None => {
            let home = PathBuf::from(user_home?);
            if !home.is_absolute() {
                return None;
            }
            home.join(".codex")
        }
    };
    let directory = home.join("app-server-control");
    Some(directory.join("app-server-control.sock"))
}

fn control_socket(codex_home: Option<OsString>) -> Option<PathBuf> {
    let user_home = std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" });
    let codex_home = codex_home.or_else(|| std::env::var_os("CODEX_HOME"));
    socket_in(codex_home, user_home)
}

/// Whether a Codex daemon is already listening. Sends and starts nothing.
#[must_use]
pub fn codex_daemon_running() -> bool {
    control_socket(None).is_some_and(|socket| backend_codex::daemon_listening(&socket))
}

/// The connector for a stored Codex profile, or `None` when the identity names
/// none. Building it starts nothing.
///
/// # Errors
///
/// Returns [`ProfileError::Storage`] when the stored profile cannot be read.
pub fn codex_connector(
    store: &Store,
    server: ServerId,
) -> Result<Option<Arc<dyn Connector>>, ProfileError> {
    let Some(launch) = store
        .profile(server)?
        .filter(|profile| profile.harness == HarnessKind::Codex)
        .and_then(|profile| profile.codex)
    else {
        return Ok(None);
    };
    // Attach only: the daemon is the person's, and nothing here starts one.
    let codex_home = launch.environment.get("CODEX_HOME").map(OsString::from);
    let Some(socket) = control_socket(codex_home) else {
        return Ok(None);
    };
    let settings = CodexSettings::attach(socket);
    Ok(Some(Arc::new(CodexConnector(settings))))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    #[test]
    fn codex_home_decides_where_the_socket_is() {
        let tail = Path::new("app-server-control").join("app-server-control.sock");
        assert_eq!(
            socket_in(Some("/elsewhere".into()), Some("/me".into())),
            Some(Path::new("/elsewhere").join(&tail))
        );
        assert_eq!(
            socket_in(None, Some("/me".into())),
            Some(Path::new("/me").join(".codex").join(&tail))
        );
        assert_eq!(socket_in(None, None), None);
        // OC-13#5: relative homes resolve under the working directory.
        assert_eq!(
            socket_in(Some("elsewhere".into()), Some("/me".into())),
            None
        );
        assert_eq!(socket_in(None, Some("me".into())), None);
    }

    #[test]
    fn a_working_directory_is_refused_for_attach_only_profiles() {
        // Regression for OC-13#9.
        let directory = tempfile::tempdir().unwrap();
        let request = CodexRequest {
            working_directory: Some(directory.path().to_path_buf()),
            ..CodexRequest::default()
        };
        assert!(matches!(
            validate(&request),
            Err(CodexProfileError::WorkingDirectoryUnused)
        ));
    }

    #[test]
    fn a_profile_is_stored_apart_from_opencode_servers() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::open(&directory.path().join("profiles.redb")).unwrap();
        let request = CodexRequest::default();
        let first = add_codex_profile(&store, &request).unwrap();
        let second = add_codex_profile(&store, &request).unwrap();
        assert_ne!(first, second);
        let listed = codex_profiles(&store).unwrap();
        assert_eq!(listed.len(), 2);
        assert_ne!(listed[0].alias(), listed[1].alias());
        assert!(crate::stored_servers(&store).unwrap().is_empty());
        assert!(codex_connector(&store, first).unwrap().is_some());
        assert!(codex_connector(&store, ServerId::new()).unwrap().is_none());
        assert!(!codex_autoconnect(&store, first).unwrap());
        set_codex_autoconnect(&store, first, true).unwrap();
        assert!(codex_autoconnect(&store, first).unwrap());
        assert!(!codex_autoconnect(&store, second).unwrap());
    }

    #[test]
    fn an_invalid_alias_is_refused() {
        // Regression for audit #172: codex creation goes through the same
        // validated unique_alias path as pairing.
        let directory = tempfile::tempdir().unwrap();
        let store = Store::open(&directory.path().join("profiles.redb")).unwrap();
        let request = CodexRequest {
            alias: Some("bad\nalias".into()),
            ..CodexRequest::default()
        };
        assert!(matches!(
            add_codex_profile(&store, &request),
            Err(crate::ProfileError::InvalidAlias { .. })
        ));
        assert!(codex_profiles(&store).unwrap().is_empty());
    }

    #[test]
    fn widened_secret_names_are_refused_without_refusing_legitimate_names() {
        // Regression for audit #177. SESSION_COOKIE and MY_AUTH carried a
        // secret past the old five-marker substring list.
        for refused in ["SESSION_COOKIE", "MY_AUTH", "APP_SESSIONID", "AUTH_TOKEN"] {
            let mut request = CodexRequest::default();
            request.environment.insert(refused.into(), "x".into());
            assert!(
                matches!(
                    validate(&request),
                    Err(CodexProfileError::SecretVariable(_))
                ),
                "{refused}"
            );
        }
        for allowed in ["AUTHOR_NAME", "KEYSTONE", "CODEX_HOME"] {
            let mut request = CodexRequest::default();
            request.environment.insert(allowed.into(), "x".into());
            assert!(validate(&request).is_ok(), "{allowed}");
        }
    }

    #[test]
    fn secrets_are_refused() {
        let mut request = CodexRequest::default();
        request
            .environment
            .insert("openai_api_key".into(), "x".into());
        assert!(matches!(
            validate(&request),
            Err(CodexProfileError::SecretVariable(_))
        ));
    }
}
