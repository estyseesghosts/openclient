//! Prompt attachment wire types.
//!
//! These mirror the pinned `PromptInput.FileAttachment`,
//! `Prompt.AgentAttachment` and `Prompt.Mention` schemas. Application code
//! keeps richer domain attachments and converts them here only at submission;
//! raw JSON never leaves the wire adapter.

use serde::Deserialize;
use serde::Serialize;

/// One prompt file attachment.
///
/// `uri` is the reference the server resolves: a bounded `data:` URI for bytes
/// supplied by the client, or a server-side `file:`/media reference chosen
/// explicitly. `source` distinguishes inline bytes from a URI reference.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PromptFileAttachment {
    /// Reference the server resolves.
    pub uri: String,
    /// Inline or URI source classification, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<PromptFileSource>,
    /// Display name, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Optional description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Position of a mention in the prompt text, when this attachment was
    /// produced by typing `@`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mention: Option<PromptMention>,
}

/// How a prompt file reference is sourced.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum PromptFileSource {
    /// Bytes are carried inline by the reference (normally a `data:` URI).
    Inline,
    /// The reference names an existing resource.
    Uri {
        /// The referenced URI.
        uri: String,
    },
}

/// One `@agent` mention in the prompt text.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PromptAgentAttachment {
    /// Agent name the server recognizes.
    pub name: String,
    /// Position of the mention in the prompt text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mention: Option<PromptMention>,
}

/// A span of prompt text consumed by a mention.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PromptMention {
    /// Start offset in character units expected by the server.
    pub start: u64,
    /// End offset.
    pub end: u64,
    /// Mention text exactly as typed.
    pub text: String,
}

#[cfg(test)]
mod tests {
    use super::PromptFileAttachment;
    use super::PromptFileSource;

    #[test]
    fn inline_files_serialize_the_pinned_schema_shape() {
        let file = PromptFileAttachment {
            uri: "data:image/png;base64,AQID".into(),
            source: Some(PromptFileSource::Inline),
            name: Some("pixel.png".into()),
            ..PromptFileAttachment::default()
        };
        let value = serde_json::to_value(&file).expect("file serializes");
        assert_eq!(
            value,
            serde_json::json!({
                "uri": "data:image/png;base64,AQID",
                "source": { "type": "inline" },
                "name": "pixel.png",
            })
        );
        assert!(value.get("description").is_none());
    }

    #[test]
    fn uri_sources_carry_their_reference() {
        let source = PromptFileSource::Uri {
            uri: "file:///srv/repo/notes.md".into(),
        };
        assert_eq!(
            serde_json::to_value(source).expect("source serializes"),
            serde_json::json!({ "type": "uri", "uri": "file:///srv/repo/notes.md" })
        );
    }
}
