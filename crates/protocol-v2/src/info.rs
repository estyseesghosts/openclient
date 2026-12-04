use serde::Deserialize;
use serde::Serialize;

/// Response body of `GET /api/info` (`server.info`).
///
/// `get server info` is an unauthenticated readiness probe. A `404` means the
/// process is not a compatible v2 service; it does not mean the server is old
/// (`packages/client/src/service-probe.ts` in the pinned OpenCode checkout).
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ServerInfo {
    /// Server build version, for diagnostics and capability gating.
    pub version: String,
    /// Operating-system process identifier of the service.
    pub pid: u64,
    /// Host name when the server chooses to disclose it.
    #[serde(default)]
    pub hostname: Option<String>,
    /// Advertised connection URLs. These are hints, not trust evidence.
    #[serde(default)]
    pub urls: Vec<String>,
    /// Server-owned temporary path information.
    pub paths: ServerPaths,
    /// Optional capability block. Absent means unknown, not unsupported.
    #[serde(default)]
    pub capabilities: Option<ServerCapabilities>,
}

/// Paths reported by `GET /api/info`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ServerPaths {
    /// Server temporary directory, in the server host's path semantics.
    pub tmp: String,
}

/// Capability flags reported by `GET /api/info`.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct ServerCapabilities {
    /// Whether the server can own persistent pseudo-terminals.
    #[serde(rename = "persistentPty", default)]
    pub persistent_pty: Option<bool>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_info_accepts_unknown_future_fields() {
        let info: ServerInfo = serde_json::from_str(
            r#"{
                "version": "2.3.0",
                "pid": 42,
                "urls": ["http://127.0.0.1:4096"],
                "paths": {"tmp": "/tmp"},
                "capabilities": {"persistentPty": true, "futureFlag": 1},
                "futureTopLevel": {"anything": true}
            }"#,
        )
        .expect("decode server info");

        assert_eq!(info.version, "2.3.0");
        assert_eq!(info.pid, 42);
        assert_eq!(
            info.capabilities
                .and_then(|capabilities| capabilities.persistent_pty),
            Some(true)
        );
    }

    #[test]
    fn missing_capabilities_mean_unknown() {
        let info: ServerInfo =
            serde_json::from_str(r#"{"version":"2.3.0","pid":1,"urls":[],"paths":{"tmp":"/tmp"}}"#)
                .expect("decode server info without capabilities");

        assert!(info.capabilities.is_none());
    }
}
