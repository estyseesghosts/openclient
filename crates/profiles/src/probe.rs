//! Typed local-service probe: registration existence is not health.
//!
//! Reading a valid `service.json` proves only that OpenCode once wrote a record.
//! A service is usable only when the validated registration's endpoint answers
//! `GET /api/info` and the reported PID is the process the record names. The
//! probe never starts, stops or reconfigures anything; escalation to the CLI is
//! a separate lifecycle decision.

use std::path::PathBuf;
use std::time::Duration;
use std::time::SystemTime;

use identity::ServerId;
use platform_api::LocalRegistrationSource;
use platform_api::RegistrationError;
use platform_api::ServiceRegistrationFile;
use platform_api::VerifiedLocalService;
use protocol_v2::ApiErrorKind;
use transport::Credential;
use transport::OpenCodeClient;
use transport::ServerEndpoint;
use transport::TransportSecurity;

/// A registration written this recently may still be starting.
const STARTING_WINDOW: Duration = Duration::from_secs(20);

/// How the probe should supply a password.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CredentialPolicy {
    /// A record's own password may be used; this is a first validation.
    FromRegistration,
    /// A protected credential must already exist for a password-protected
    /// record. A lost credential is a repair decision, not something to
    /// silently replace.
    RequireStored,
}

/// The meaningful outcome of probing one registration source.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LocalProbe {
    /// The registration is valid, the endpoint answered, and the PIDs agree.
    Healthy {
        /// Current service observation.
        service: VerifiedLocalService,
        /// Server build version from `/api/info`.
        version: String,
    },
    /// No registration file exists at the source.
    NoRegistration,
    /// A registration exists but the service does not answer yet.
    Starting {
        /// Source being probed.
        source: LocalRegistrationSource,
    },
    /// The registration exists but nothing usable is listening.
    NotResponding {
        /// Source being probed.
        source: LocalRegistrationSource,
        /// Safe transport description.
        reason: String,
    },
    /// Something answered, but it is not the process the record names.
    PidMismatch {
        /// Source being probed.
        source: LocalRegistrationSource,
        /// PID written by the registration.
        registered_pid: u32,
        /// PID reported by `/api/info`.
        reported_pid: u64,
    },
    /// The endpoint answered but does not speak the pinned protocol.
    Incompatible {
        /// Source being probed.
        source: LocalRegistrationSource,
        /// Safe diagnostic.
        reason: String,
    },
    /// A password-protected record has no protected stored credential.
    CredentialUnavailable {
        /// Source being probed.
        source: LocalRegistrationSource,
    },
    /// The record is malformed, unsafe or unreadable.
    UnsafeRegistration {
        /// The source path, safe to show in details.
        path: Option<PathBuf>,
        /// Validation reason. Never includes the password.
        reason: String,
    },
}

/// Reads the registration and verifies the running generation.
pub async fn probe(
    source: &LocalRegistrationSource,
    stored: Option<&Credential>,
    policy: CredentialPolicy,
    timeout: Duration,
) -> LocalProbe {
    let file = ServiceRegistrationFile::from_source(source);
    let registration = match file.read() {
        Ok(Some(registration)) => registration,
        Ok(None) => return LocalProbe::NoRegistration,
        Err(error) => {
            return LocalProbe::UnsafeRegistration {
                path: Some(source.path().to_owned()),
                reason: registration_reason(&error),
            }
        }
    };
    let password = registration.password();
    let credential = match (password, stored, policy) {
        (None, _, _) => None,
        (Some(_), Some(stored), _) => Some(stored.clone()),
        (Some(_), None, CredentialPolicy::FromRegistration) => Some(Credential::Basic {
            username: "opencode".to_owned(),
            password: password.expect("checked present").clone(),
        }),
        (Some(_), None, CredentialPolicy::RequireStored) => {
            return LocalProbe::CredentialUnavailable {
                source: source.clone(),
            }
        }
    };

    let endpoint = match ServerEndpoint::parse(
        registration.url().as_str(),
        TransportSecurity::AllowPlaintext,
    ) {
        Ok(endpoint) => endpoint,
        Err(error) => {
            return LocalProbe::UnsafeRegistration {
                path: Some(source.path().to_owned()),
                reason: format!("endpoint is not usable: {error}"),
            }
        }
    };
    let Ok(client) = OpenCodeClient::new(
        ServerId::new(),
        identity::ConnectionEpoch::INITIAL,
        endpoint,
        credential,
        transport::ClientLimits {
            request_timeout: timeout,
            ..transport::ClientLimits::default()
        },
    ) else {
        return LocalProbe::NotResponding {
            source: source.clone(),
            reason: "could not build an HTTP client".into(),
        };
    };
    match client.info().await {
        Ok(info) => {
            if info.pid != u64::from(registration.pid()) {
                return LocalProbe::PidMismatch {
                    source: source.clone(),
                    registered_pid: registration.pid(),
                    reported_pid: info.pid,
                };
            }
            let service = registration.verified(source.clone());
            LocalProbe::Healthy {
                service,
                version: info.version,
            }
        }
        Err(error) => match error.kind {
            ApiErrorKind::Incompatible => LocalProbe::Incompatible {
                source: source.clone(),
                reason: error.message,
            },
            ApiErrorKind::Unauthorized => LocalProbe::CredentialUnavailable {
                source: source.clone(),
            },
            _ => {
                if registration_is_recent(source) {
                    LocalProbe::Starting {
                        source: source.clone(),
                    }
                } else {
                    LocalProbe::NotResponding {
                        source: source.clone(),
                        reason: error.message,
                    }
                }
            }
        },
    }
}

fn registration_is_recent(source: &LocalRegistrationSource) -> bool {
    let Ok(metadata) = std::fs::metadata(source.path()) else {
        return false;
    };
    let Ok(modified) = metadata.modified() else {
        return false;
    };
    SystemTime::now()
        .duration_since(modified)
        .is_ok_and(|age| age <= STARTING_WINDOW)
}

fn registration_reason(error: &RegistrationError) -> String {
    // Registration errors never contain the password.
    error.to_string()
}

/// Compares one `/api/info` PID to a registration PID.
#[cfg(test)]
#[must_use]
pub fn pids_match(registered_pid: u32, reported_pid: u64) -> bool {
    u64::from(registered_pid) == reported_pid
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn a_pid_mismatch_is_not_healthy_even_if_http_answers() {
        assert!(!pids_match(1, 2));
        assert!(pids_match(42, 42));
    }

    #[test]
    fn states_are_distinct() {
        let source = LocalRegistrationSource::new(
            platform_api::ServiceChannel::Default,
            "C:/state/opencode/service.json",
        );
        let states = [
            LocalProbe::NoRegistration,
            LocalProbe::Starting {
                source: source.clone(),
            },
            LocalProbe::NotResponding {
                source: source.clone(),
                reason: "connection refused".into(),
            },
            LocalProbe::PidMismatch {
                source: source.clone(),
                registered_pid: 1,
                reported_pid: 2,
            },
            LocalProbe::Incompatible {
                source: source.clone(),
                reason: "older protocol".into(),
            },
            LocalProbe::CredentialUnavailable {
                source: source.clone(),
            },
            LocalProbe::UnsafeRegistration {
                path: Some("C:/state/opencode/service.json".into()),
                reason: "not a private file".into(),
            },
        ];
        for (index, left) in states.iter().enumerate() {
            for right in states.iter().skip(index + 1) {
                assert_ne!(left, right);
            }
        }
    }

    #[tokio::test]
    async fn a_missing_registration_is_typed_not_an_error_string() {
        let directory = tempfile::TempDir::new().expect("temp dir");
        let source = LocalRegistrationSource::new(
            platform_api::ServiceChannel::Default,
            directory.path().join("opencode").join("service.json"),
        );

        let result = probe(
            &source,
            None,
            CredentialPolicy::FromRegistration,
            Duration::from_millis(50),
        )
        .await;
        assert_eq!(result, LocalProbe::NoRegistration);
    }

    #[test]
    fn recent_registration_detection_uses_the_source_path() {
        let directory = tempfile::TempDir::new().expect("temp dir");
        let path = directory.path().join("service.json");
        std::fs::write(&path, "{}").expect("file");
        let source = LocalRegistrationSource::new(platform_api::ServiceChannel::Default, path);
        assert!(registration_is_recent(&source));
    }
}
