use identity::FormId;
use identity::MessageId;
use identity::PermissionId;
use identity::SessionId;
use serde::Deserialize;
use serde::Serialize;

/// Pending permission request from `permission.asked` /
/// `GET /api/session/{sessionID}/permission`.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct PermissionRequest {
    /// Request identifier. Only unique within its server/session scope.
    pub id: PermissionId,
    /// Owning session as reported by the server.
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    /// Action being approved.
    pub action: String,
    /// Resources affected by the action, in full.
    pub resources: Vec<String>,
    /// Scopes that can be saved as a persistent rule.
    #[serde(default)]
    pub save: Vec<String>,
    /// Source metadata.
    #[serde(default)]
    pub source: Option<serde_json::Value>,
    /// Security-relevant message shown with the request.
    #[serde(default)]
    pub message: Option<String>,
    /// Unstructured metadata retained for the details view.
    #[serde(default)]
    pub metadata: serde_json::Value,
}

/// Server-reported timestamps for one saved permission rule.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
pub struct SavedPermissionTime {
    /// Creation time in milliseconds since the Unix epoch.
    pub created: f64,
    /// Last update time in milliseconds since the Unix epoch.
    pub updated: f64,
}

/// One saved permission rule from `permission.saved.list`.
///
/// The pinned v2.6.5 schema reports identity, project, action, resource and
/// timestamps only. It never reports an effect, so none is invented here: the
/// neutral mapping keeps the effect absent instead of reading it as allow.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SavedPermission {
    /// Saved-rule identity, unique within its project.
    pub id: String,
    /// Owning project identity.
    #[serde(rename = "projectID")]
    pub project_id: String,
    /// Action the rule governs.
    pub action: String,
    /// Resource the rule applies to.
    pub resource: String,
    /// Server-reported timestamps.
    pub time: SavedPermissionTime,
}

/// Exact permission reply values documented by OpenCode v2.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum PermissionReply {
    /// Allow this one request.
    Once,
    /// Allow and persist the server-supported rule.
    Always,
    /// Deny.
    Reject,
    /// A future reply value this client does not interpret. Decoding it
    /// must not fail the surrounding payload.
    #[serde(other)]
    Unknown,
}

/// Pending form request.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct FormInfo {
    /// Form identifier.
    pub id: FormId,
    /// Owning session. The schema types this as a plain string, so it is
    /// validated structurally rather than by prefix.
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    /// Form title.
    pub title: String,
    /// Ordered fields.
    #[serde(default)]
    pub fields: Vec<FormField>,
    /// Extra metadata retained for the details view.
    #[serde(default)]
    pub metadata: serde_json::Value,
}

/// One form field.
///
/// Field kinds are intentionally data-driven: a newer server may add a field
/// kind without this client understanding it. Presentation validates against
/// the known kinds and disables submission for an unknown required field
/// rather than silently dropping it.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct FormField {
    /// Stable field key used in the answer object.
    pub key: String,
    /// Field kind (`string`, `number`, `integer`, `boolean`, `multiselect`,
    /// or a future kind).
    #[serde(rename = "type")]
    pub kind: String,
    /// Field title.
    #[serde(default)]
    pub title: Option<String>,
    /// Field description.
    #[serde(default)]
    pub description: Option<String>,
    /// Whether the field must be answered.
    #[serde(default)]
    pub required: bool,
    /// Whether the field is hidden by the server.
    #[serde(default)]
    pub hidden: bool,
    /// Selectable options.
    #[serde(default)]
    pub options: Vec<FormOption>,
    /// Remaining declared constraints, retained for validation and inspection.
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// One selectable option.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct FormOption {
    /// Submitted value.
    pub value: String,
    /// Display label.
    pub label: String,
    /// Optional explanation.
    #[serde(default)]
    pub description: Option<String>,
}

/// Form answer body keyed by field key.
pub type FormAnswer = serde_json::Map<String, serde_json::Value>;

/// Delivery mode of a durably admitted prompt.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Delivery {
    /// Deliver immediately, steering the active turn.
    Steer,
    /// Queue behind the active turn.
    Queue,
    /// A future delivery mode this client does not interpret. It is
    /// treated as non-steerable, never as an immediate delivery, and it
    /// must not abort an inbox read or prompt acknowledgement.
    #[serde(other)]
    Unknown,
}

/// Acknowledgement of a durably admitted prompt.
///
/// This proves admission, not execution and not that the UI should yet show a
/// final user transcript row (`docs/opencode/interactions.md`).
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct InboxUser {
    /// Inbox item identifier.
    pub id: MessageId,
    /// Owning session.
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    /// Admission timestamp.
    pub time: InboxTime,
    /// Prompt payload.
    pub payload: InboxUserPayload,
    /// Delivery mode.
    pub delivery: Delivery,
}

/// Admission timestamp.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
pub struct InboxTime {
    /// Creation time, milliseconds since the Unix epoch.
    pub created: f64,
}

/// Prompt payload retained in the durable inbox.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct InboxUserPayload {
    /// Authored text.
    #[serde(default)]
    pub text: String,
    /// Attachment descriptors.
    #[serde(default)]
    pub files: Vec<serde_json::Value>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permission_resources_are_kept_in_full() {
        let request: PermissionRequest = serde_json::from_str(
            r#"{
              "id": "per_1",
              "sessionID": "ses_1",
              "action": "bash",
              "resources": ["rm -rf /srv/very/long/directory/that/must/not/be/truncated"],
              "save": ["bash"],
              "message": "Allow shell command?"
            }"#,
        )
        .expect("decode permission");

        assert_eq!(request.resources.len(), 1);
        assert!(request.resources[0].contains("must/not/be/truncated"));
    }

    #[test]
    fn form_fields_tolerate_unknown_kinds_and_constraints() {
        let form: FormInfo = serde_json::from_str(
            r#"{
              "id": "frm_1",
              "sessionID": "ses_1",
              "title": "Choose",
              "fields": [{
                "key": "target",
                "type": "future-picker",
                "required": true,
                "futureConstraint": {"value": 1}
              }]
            }"#,
        )
        .expect("decode form");

        assert_eq!(form.fields[0].kind, "future-picker");
        assert!(form.fields[0].extra.contains_key("futureConstraint"));
    }

    #[test]
    fn unknown_delivery_and_reply_values_decode_without_failing() {
        let inbox: InboxUser = serde_json::from_str(
            r#"{
              "id": "msg_1",
              "sessionID": "ses_1",
              "time": {"created": 1.0},
              "payload": {"text": "hi"},
              "delivery": "carrier-pigeon"
            }"#,
        )
        .expect("decode inbox item with a future delivery mode");
        assert_eq!(inbox.delivery, Delivery::Unknown);
        assert_ne!(inbox.delivery, Delivery::Steer);

        let decoded: PermissionReply =
            serde_json::from_str("\"delegate\"").expect("decode future reply");
        assert_eq!(decoded, PermissionReply::Unknown);
    }

    #[test]
    fn permission_replies_match_wire_values() {
        let encoded = serde_json::to_string(&PermissionReply::Always).expect("serialize reply");
        assert_eq!(encoded, "\"always\"");
        let decoded: PermissionReply =
            serde_json::from_str("\"reject\"").expect("deserialize reply");
        assert_eq!(decoded, PermissionReply::Reject);
    }
}
