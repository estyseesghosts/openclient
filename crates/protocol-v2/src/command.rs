//! Named OpenCode command catalog types.

use serde::Deserialize;
use serde::Serialize;

/// One named command from `GET /api/command`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CommandInfo {
    /// Command name without the leading slash.
    pub name: String,
    /// Optional explanation.
    #[serde(default)]
    pub description: Option<String>,
}

/// `GET /api/command` response body.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CommandList {
    /// Commands available at the requested location.
    pub data: Vec<CommandInfo>,
}

#[cfg(test)]
mod tests {
    use super::CommandList;

    #[test]
    fn command_names_and_optional_descriptions_decode() {
        let raw = r#"{"location":{"directory":"/srv/repo"},"data":[
            {"name":"init"},{"name":"review","description":"Review changes"}]}"#;
        let list: CommandList = serde_json::from_str(raw).expect("commands");
        assert_eq!(list.data[0].name, "init");
        assert_eq!(list.data[1].description.as_deref(), Some("Review changes"));
    }
}
