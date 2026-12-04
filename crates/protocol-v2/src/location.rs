use serde::Deserialize;
use serde::Serialize;

use identity::LocationKey;

/// Server-reported location reference.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LocationRef {
    /// Absolute directory as reported by the server, preserving host spelling.
    pub directory: LocationKey,
    /// Workspace identifier when the server scopes a location to one.
    #[serde(rename = "workspaceID", default)]
    pub workspace_id: Option<String>,
}

/// Location reference embedded in a session summary.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LocationPublicRef {
    /// Absolute directory as reported by the server, preserving host spelling.
    pub directory: LocationKey,
}
