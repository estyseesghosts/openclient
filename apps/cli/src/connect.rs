//! Choosing the server: the environment, a profile Sandcat already paired,
//! or the local service through `local_service::attach_local`.
//!
//! The command line never pairs a remote server. Locally it attaches to a
//! running, validated service; it starts one only with `--start-server`
//! (`profiles::attach`). It never stops a service.

use std::path::PathBuf;
use std::time::Duration;

use identity::ServerId;
use platform_api::PlatformSecretStore;
use profiles::ClientLimits;
use profiles::SecretString;
use runtime::ConnectionSpec;
use runtime::SupervisorConfig;
use storage_redb::Store;

use crate::args::Options;

pub(crate) struct Connection {
    pub(crate) config: SupervisorConfig,
    /// Paths on this machine mean nothing there.
    pub(crate) remote: bool,
}

fn config(server: ServerId, connection: ConnectionSpec) -> SupervisorConfig {
    SupervisorConfig {
        server,
        connection,
        initial_session: None,
        storage: None,
        residency: runtime::ResidencyBudget::default(),
    }
}

fn limits() -> ClientLimits {
    ClientLimits {
        request_timeout: Duration::from_secs(30),
        ..ClientLimits::default()
    }
}

fn data_directory() -> Result<PathBuf, String> {
    let sandcat_dir = std::env::var_os("SANDCAT_DATA_DIR")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);
    let windows_base = std::env::var_os("LOCALAPPDATA")
        .or_else(|| std::env::var_os("APPDATA"))
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);
    // The XDG state home platform-api already resolves for the local
    // service record ($XDG_STATE_HOME, else ~/.local/state). Reusing it
    // keeps the CLI working out of the box on Unix instead of dead-ending
    // on "set SANDCAT_DATA_DIR".
    let state_home = platform_api::state_home().ok();
    resolve_data_directory(sandcat_dir, windows_base, state_home)
}

/// Picks the CLI data directory from its three sources, in order.
fn resolve_data_directory(
    sandcat_dir: Option<PathBuf>,
    windows_base: Option<PathBuf>,
    state_home: Option<PathBuf>,
) -> Result<PathBuf, String> {
    if let Some(directory) = sandcat_dir {
        return Ok(directory);
    }
    if let Some(base) = windows_base {
        return Ok(base.join("sandcat"));
    }
    state_home
        .map(|base| base.join("sandcat"))
        .ok_or_else(|| "set SANDCAT_DATA_DIR".to_owned())
}

/// Reads an env var distinguishing "not set" from "set but not
/// Unicode" (OC-08#12): the latter is an operator error to report,
/// never a silent fall-through to some other server or credential.
fn env_value(name: &str) -> Result<Option<String>, String> {
    classify_env(name, std::env::var(name))
}

/// `env_value` for a `std::env::var` result, so the classification is
/// testable without mutating the process environment.
fn classify_env(
    name: &str,
    value: Result<String, std::env::VarError>,
) -> Result<Option<String>, String> {
    match value {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => {
            Err(format!("{name} is set but is not valid Unicode"))
        }
    }
}

fn from_environment(url: &str, remote: bool) -> Result<Connection, String> {
    let parsed = url::Url::parse(url).map_err(|error| format!("invalid server URL: {error}"))?;
    let loopback = match parsed.host() {
        Some(url::Host::Ipv4(address)) => address.is_loopback(),
        Some(url::Host::Ipv6(address)) => address.is_loopback(),
        Some(url::Host::Domain(name)) => name.eq_ignore_ascii_case("localhost"),
        None => false,
    };
    let insecure = std::env::var("SANDCAT_ALLOW_INSECURE").is_ok_and(|value| value == "1");
    let security = if loopback || insecure {
        profiles::TransportSecurity::AllowPlaintext
    } else {
        profiles::TransportSecurity::TlsOnly
    };
    let endpoint =
        profiles::ServerEndpoint::parse(url, security).map_err(|error| error.to_string())?;
    let credential = env_value("SANDCAT_SERVER_PASSWORD")?
        .filter(|value| !value.is_empty())
        .map(|password| profiles::Credential::Basic {
            username: "opencode".into(),
            password: SecretString::new(password),
        });
    Ok(Connection {
        config: config(
            ServerId::new(),
            ConnectionSpec {
                connector: profiles::opencode_connector(endpoint, credential, limits()),
            },
        ),
        remote: remote || !loopback,
    })
}

/// Whether an environment URL may be used alongside the choices already
/// made on the command line. An explicit flag wins by being an error, never
/// by being silently ignored: the environment is ambient, the flag was typed.
fn environment_url_allowed(options: &Options) -> Result<(), String> {
    if options.remote.is_some() || options.local || options.start_server {
        return Err(
            "SANDCAT_SERVER_URL and --remote/--local/--start-server exclude each other".to_owned(),
        );
    }
    Ok(())
}

pub(crate) async fn resolve(options: &Options) -> Result<Connection, String> {
    if let Some(url) = env_value("SANDCAT_SERVER_URL")?.filter(|value| !value.is_empty()) {
        environment_url_allowed(options)?;
        return from_environment(&url, options.remote.is_some());
    }
    let path = data_directory()?.join("profiles.redb");
    if !path.exists() && options.remote.is_some() {
        return Err("no paired server; pair one in Sandcat or set SANDCAT_SERVER_URL".into());
    }
    let store = Store::open(&path).map_err(|error| {
        format!("could not open the profile database (is Sandcat running?): {error}")
    })?;
    let secrets = PlatformSecretStore::open().map_err(|error| error.to_string())?;
    profiles::recover_unpairs(&store, &secrets).map_err(|error| error.to_string())?;
    let servers = profiles::stored_servers(&store).map_err(|error| error.to_string())?;
    let Some(name) = &options.remote else {
        return local(
            &store,
            &secrets,
            servers.iter().find(|s| s.is_local()),
            options,
        )
        .await;
    };
    let chosen = servers
        .iter()
        .find(|server| {
            server.alias() == Some(name.as_str())
                || server.endpoint() == name
                || server.server().to_string() == *name
        })
        .ok_or("that server is not paired")?;
    let resolved = profiles::resolve_stored(&store, &secrets, chosen.server())
        .map_err(|error| error.to_string())?
        .ok_or("that server cannot be reached right now")?;
    Ok(Connection {
        config: config(
            resolved.server(),
            ConnectionSpec {
                connector: profiles::opencode_connector(
                    resolved.endpoint().clone(),
                    resolved.credential().cloned(),
                    limits(),
                ),
            },
        ),
        remote: !chosen.is_local(),
    })
}

/// Attaches to the local service under the attach policy.
async fn local(
    store: &Store,
    secrets: &PlatformSecretStore,
    saved: Option<&profiles::StoredServer>,
    options: &Options,
) -> Result<Connection, String> {
    use local_service::cli::CliStatus;
    use local_service::cli::LocalOpenCodeCli;

    static COORDINATOR: std::sync::OnceLock<local_service::ensure::EnsureCoordinator> =
        std::sync::OnceLock::new();
    let source = platform_api::ServiceRegistrationFile::from_environment(
        platform_api::ServiceChannel::Default,
    )
    .map_err(|error| error.to_string())?
    .source();
    let (request, permission) = match (saved, options.start_server) {
        (Some(saved), start) => (
            profiles::AttachRequest::ConnectSaved {
                server: saved.server(),
                local: true,
            },
            permission(start),
        ),
        (None, true) => (profiles::AttachRequest::EnsureLocal, permission(true)),
        (None, false) => (profiles::AttachRequest::DiscoverLocal, permission(false)),
    };
    let cli = if options.start_server {
        match LocalOpenCodeCli::from_environment().detect() {
            CliStatus::Found { command, .. } => Some(command),
            _ => None,
        }
    } else {
        None
    };
    let attached = local_service::attach_local(local_service::LocalAttach {
        request,
        permission,
        source,
        store,
        secrets,
        cli,
        coordinator: COORDINATOR.get_or_init(local_service::ensure::EnsureCoordinator::new),
        runner: std::sync::Arc::new(local_service::ensure::SystemEnsureRunner),
        timeout: local_service::ensure::ENSURE_TIMEOUT,
    })
    .await
    .map_err(|error| match error {
        local_service::LocalAttachError::Refused(
            profiles::AttachRefusal::NotRunningAndStartForbidden,
        ) => format!("{error}; pass --start-server to start it"),
        other => other.to_string(),
    })?;
    let resolved = attached.resolved;
    Ok(Connection {
        config: config(
            resolved.server(),
            ConnectionSpec {
                connector: profiles::opencode_connector(
                    resolved.endpoint().clone(),
                    resolved.credential().cloned(),
                    limits(),
                ),
            },
        ),
        remote: false,
    })
}

const fn permission(start: bool) -> profiles::StartPermission {
    if start {
        profiles::StartPermission::Allowed
    } else {
        profiles::StartPermission::Forbidden
    }
}

#[cfg(test)]
mod tests {
    use super::classify_env;
    use super::environment_url_allowed;
    use crate::args::Options;

    #[test]
    fn environment_url_excludes_explicit_server_flags() {
        assert_eq!(environment_url_allowed(&Options::default()), Ok(()));
        for options in [
            Options {
                remote: Some("named".to_owned()),
                ..Options::default()
            },
            Options {
                local: true,
                ..Options::default()
            },
            Options {
                start_server: true,
                ..Options::default()
            },
        ] {
            let error = environment_url_allowed(&options).expect_err("conflict is an error");
            assert!(error.contains("exclude each other"), "{error}");
        }
    }

    #[test]
    fn data_directory_falls_back_to_the_xdg_state_home_on_unix() {
        use std::path::PathBuf;

        use super::resolve_data_directory;

        // Regression (audit #236): with neither SANDCAT_DATA_DIR nor the
        // Windows variables set, Unix used to dead-end.
        assert_eq!(
            resolve_data_directory(None, None, Some(PathBuf::from("/home/u/.local/state"))),
            Ok(PathBuf::from("/home/u/.local/state/sandcat"))
        );
        // The explicit variable and the Windows base keep their precedence.
        assert_eq!(
            resolve_data_directory(
                Some(PathBuf::from("/chosen")),
                Some(PathBuf::from(r"C:\Users\u\AppData\Local")),
                Some(PathBuf::from("/home/u/.local/state")),
            ),
            Ok(PathBuf::from("/chosen"))
        );
        assert_eq!(
            resolve_data_directory(
                None,
                Some(PathBuf::from(r"C:\Users\u\AppData\Local")),
                Some(PathBuf::from("/home/u/.local/state")),
            ),
            Ok(PathBuf::from(r"C:\Users\u\AppData\Local").join("sandcat"))
        );
        assert!(resolve_data_directory(None, None, None).is_err());
    }

    #[test]
    fn a_non_unicode_env_value_is_an_error_not_unset() {
        // Regression (OC-08#12): `.ok()` used to turn a set-but-
        // non-Unicode SANDCAT_SERVER_URL/PASSWORD into "not set".
        use std::ffi::OsString;

        assert_eq!(
            classify_env("X", Ok("v".to_owned())),
            Ok(Some("v".to_owned()))
        );
        assert_eq!(
            classify_env("X", Err(std::env::VarError::NotPresent)),
            Ok(None)
        );
        let error = classify_env(
            "SANDCAT_SERVER_URL",
            Err(std::env::VarError::NotUnicode(OsString::from("x"))),
        )
        .expect_err("non-Unicode is an error");
        assert!(error.contains("SANDCAT_SERVER_URL"), "{error}");
    }
}
