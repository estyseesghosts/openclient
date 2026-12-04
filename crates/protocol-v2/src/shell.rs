//! Server-owned shell process records (`Shell.Info`).

use serde::Deserialize;
use serde::Serialize;

use crate::message::ShellStatus;

/// One server shell process, as carried by `session.shell.*` events.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ShellInfo {
    /// Server shell identifier.
    pub id: String,
    /// Lifecycle status.
    pub status: ShellStatus,
    /// Command line as executed by the server.
    pub command: String,
    /// Working directory in the server host's path syntax.
    #[serde(default)]
    pub cwd: Option<String>,
    /// Exit code, when the process ended with one.
    #[serde(default)]
    pub exit: Option<f64>,
}
