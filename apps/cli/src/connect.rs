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
    if let Some(directory) = std::env::var_os("SANDCAT_DATA_DIR").filter(|v| !v.is_empty()) {
        return Ok(PathBuf::from(directory));
    }
    std::env::var_os("LOCALAPPDATA")
        .or_else(|| std::env::var_os("APPDATA"))
        .map(|base| PathBuf::from(base).join("sandcat"))
        .ok_or_else(|| "set SANDCAT_DATA_DIR".to_owned())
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
    let credential = std::env::var("SANDCAT_SERVER_PASSWORD")
        .ok()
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
    if let Some(url) = std::env::var("SANDCAT_SERVER_URL")
        .ok()
        .filter(|value| !value.is_empty())
    {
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
}
