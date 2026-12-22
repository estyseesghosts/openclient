/// SHA-256 of the active `fixtures/opencode-v2/openapi.json` pin.
pub const PINNED_OPENAPI_SHA256: &str =
    "b5b8e91eabc016033fc3b0f2af0117a833e4a12fa344f66005b13ff60ca8f52b";

/// Exact byte length of the active pin, independently checked on fetch.
pub const PINNED_OPENAPI_BYTES: usize = 1_135_695;

/// SHA-256 of the retained v2.3.0 fixture (`openapi-v2.3.0.json`).
pub const RETAINED_V230_SHA256: &str =
    "6b6151fb1da1bf75cb9a60e0c242007cb5a8061f6ef26a690526fdf56a4bbd90";

/// OpenAPI document version of the pinned snapshot, not the server version.
pub const PINNED_OPENAPI_VERSION: &str = "3.1.0";

/// `@opencode/protocol` package version of the pinned checkout.
pub const PINNED_UPSTREAM_VERSION: &str = "2.6.5";

/// Upstream commit the snapshot was copied from.
pub const PINNED_UPSTREAM_COMMIT: &str = "224ee6e2b793f63aec5e52a31f3a96ae7349a738";

/// One HTTP operation the client is allowed to call.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Operation {
    /// OpenAPI operation ID. This is the stable identifier used by tests.
    pub id: &'static str,
    /// Uppercase HTTP method.
    pub method: &'static str,
    /// Path template relative to the server URL prefix.
    pub path: &'static str,
}

const fn operation(id: &'static str, method: &'static str, path: &'static str) -> Operation {
    Operation { id, method, path }
}

impl Operation {
    /// Finds a declared operation by its OpenAPI operation ID.
    #[must_use]
    pub fn find(id: &str) -> Option<&'static Operation> {
        OPERATIONS.iter().find(|operation| operation.id == id)
    }
}

/// Operations implemented or explicitly planned by this client.
///
/// The inventory test verifies each entry against the pinned OpenAPI snapshot.
/// Endpoints not listed here are not called, even if the server advertises
/// them (`docs/opencode/server-api.md`).
pub const OPERATIONS: &[Operation] = &[
    operation("server.info", "GET", "/api/info"),
    operation("event.subscribe", "GET", "/api/event"),
    operation("location.get", "GET", "/api/location"),
    operation("location.reload", "POST", "/api/location/reload"),
    operation("project.list", "GET", "/api/project"),
    operation("session.list", "GET", "/api/session"),
    operation("session.active", "GET", "/api/session/active"),
    operation("session.create", "POST", "/api/session"),
    operation("session.get", "GET", "/api/session/{sessionID}"),
    operation("session.update", "PATCH", "/api/session/{sessionID}"),
    operation("session.remove", "DELETE", "/api/session/{sessionID}"),
    operation("session.move", "POST", "/api/session/{sessionID}/move"),
    operation("session.fork", "POST", "/api/session/{sessionID}/fork"),
    operation("session.view", "POST", "/api/session/{sessionID}/view"),
    operation(
        "session.generate",
        "POST",
        "/api/session/{sessionID}/generate",
    ),
    operation("session.prompt", "POST", "/api/session/{sessionID}/prompt"),
    operation(
        "session.interrupt",
        "POST",
        "/api/session/{sessionID}/interrupt",
    ),
    operation(
        "session.background",
        "POST",
        "/api/session/{sessionID}/background",
    ),
    operation(
        "session.command",
        "POST",
        "/api/session/{sessionID}/command",
    ),
    operation(
        "session.switchAgent",
        "POST",
        "/api/session/{sessionID}/agent",
    ),
    operation(
        "session.switchModel",
        "POST",
        "/api/session/{sessionID}/model",
    ),
    operation(
        "session.message.list",
        "GET",
        "/api/session/{sessionID}/message",
    ),
    operation(
        "session.message.get",
        "GET",
        "/api/session/{sessionID}/message/{messageID}",
    ),
    operation(
        "session.inbox.list",
        "GET",
        "/api/session/{sessionID}/inbox",
    ),
    operation(
        "session.inbox.update",
        "PATCH",
        "/api/session/{sessionID}/inbox/{inboxID}",
    ),
    operation(
        "session.inbox.cancel",
        "DELETE",
        "/api/session/{sessionID}/inbox/{inboxID}",
    ),
    operation("session.context", "GET", "/api/session/{sessionID}/context"),
    operation(
        "session.compact",
        "POST",
        "/api/session/{sessionID}/compact",
    ),
    operation("session.shell", "POST", "/api/session/{sessionID}/shell"),
    operation(
        "session.revert.stage",
        "POST",
        "/api/session/{sessionID}/revert/stage",
    ),
    operation(
        "session.revert.commit",
        "POST",
        "/api/session/{sessionID}/revert/commit",
    ),
    operation(
        "session.revert.clear",
        "DELETE",
        "/api/session/{sessionID}/revert",
    ),
    operation("experimental.job.list", "GET", "/api/experimental/job"),
    operation(
        "experimental.job.cancel",
        "POST",
        "/api/experimental/job/{id}/cancel",
    ),
    operation("shell.list", "GET", "/api/shell"),
    operation("shell.get", "GET", "/api/shell/{id}"),
    operation("fs.list", "GET", "/api/fs/list"),
    operation("fs.read", "GET", "/api/fs/read/*"),
    operation("reference.list", "GET", "/api/reference"),
    operation("permission.request.list", "GET", "/api/permission/request"),
    operation("permission.saved.list", "GET", "/api/permission/saved"),
    operation("provider.get", "GET", "/api/provider/{providerID}"),
    operation("integration.list", "GET", "/api/integration"),
    operation("integration.get", "GET", "/api/integration/{integrationID}"),
    operation(
        "experimental.usage.limits",
        "GET",
        "/api/experimental/usage/limits",
    ),
    operation("mcp.resource.catalog", "GET", "/api/mcp/resource"),
    operation(
        "experimental.mcp.add",
        "PUT",
        "/api/experimental/mcp/{server}",
    ),
    operation(
        "experimental.mcp.remove",
        "DELETE",
        "/api/experimental/mcp/{server}",
    ),
    operation(
        "experimental.mcp.connect",
        "POST",
        "/api/experimental/mcp/{server}/connect",
    ),
    operation(
        "experimental.mcp.disconnect",
        "POST",
        "/api/experimental/mcp/{server}/disconnect",
    ),
    operation("skill.list", "GET", "/api/skill"),
    operation(
        "experimental.skill.file",
        "GET",
        "/api/experimental/skill/{skillID}/file/*",
    ),
    operation(
        "experimental.session.skill",
        "POST",
        "/api/experimental/session/{sessionID}/skill",
    ),
    operation("agent.get", "GET", "/api/agent/{agentID}"),
    operation("worktree.list", "GET", "/api/worktree"),
    operation("worktree.create", "POST", "/api/worktree"),
    operation("worktree.refresh", "POST", "/api/worktree/refresh"),
    operation("worktree.remove", "DELETE", "/api/worktree"),
    operation("vcs.get", "GET", "/api/vcs"),
    operation("vcs.status", "GET", "/api/vcs/status"),
    operation("vcs.base", "GET", "/api/vcs/base"),
    operation("vcs.branch.list", "GET", "/api/vcs/branch"),
    operation("vcs.diff", "GET", "/api/vcs/diff"),
    operation(
        "experimental.automation.list",
        "GET",
        "/api/experimental/automation",
    ),
    operation(
        "experimental.automation.get",
        "GET",
        "/api/experimental/automation/{automationID}",
    ),
    operation(
        "experimental.automation.pause",
        "POST",
        "/api/experimental/automation/{automationID}/pause",
    ),
    operation(
        "experimental.automation.resume",
        "POST",
        "/api/experimental/automation/{automationID}/resume",
    ),
    operation(
        "experimental.automation.delete",
        "DELETE",
        "/api/experimental/automation/{automationID}",
    ),
    operation("rpc.call", "POST", "/api/rpc/{rpcID}/{method}"),
    operation("fs.find", "GET", "/api/fs/find"),
    operation("mcp.list", "GET", "/api/mcp"),
    operation("form.list", "GET", "/api/form"),
    operation("session.diff", "GET", "/api/session/{sessionID}/diff"),
    operation("shell.output", "GET", "/api/shell/{id}/output"),
    operation("shell.remove", "DELETE", "/api/shell/{id}"),
    operation(
        "session.permission.list",
        "GET",
        "/api/session/{sessionID}/permission",
    ),
    operation(
        "session.permission.reply",
        "POST",
        "/api/session/{sessionID}/permission/{requestID}/reply",
    ),
    operation("session.form.list", "GET", "/api/session/{sessionID}/form"),
    operation(
        "session.form.get",
        "GET",
        "/api/session/{sessionID}/form/{formID}",
    ),
    operation(
        "session.form.reply",
        "POST",
        "/api/session/{sessionID}/form/{formID}/reply",
    ),
    operation(
        "session.form.cancel",
        "DELETE",
        "/api/session/{sessionID}/form/{formID}",
    ),
    operation("model.list", "GET", "/api/model"),
    operation("command.list", "GET", "/api/command"),
    operation("model.default", "GET", "/api/model/default"),
    operation("agent.list", "GET", "/api/agent"),
    operation("provider.list", "GET", "/api/provider"),
    operation("server.pair", "POST", "/api/pair"),
    operation("server.connect", "GET", "/auth/connect/{code}"),
    operation(
        "experimental.session.stats",
        "GET",
        "/api/experimental/session/stats",
    ),
    operation(
        "experimental.session.import",
        "POST",
        "/api/experimental/session/import",
    ),
    operation(
        "experimental.session.export",
        "GET",
        "/api/experimental/session/{sessionID}/export",
    ),
    operation(
        "experimental.session.log",
        "GET",
        "/api/experimental/session/{sessionID}/log",
    ),
];

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::fs;
    use std::path::PathBuf;

    use sha2::Digest;
    use sha2::Sha256;

    use super::*;

    fn fixture(relative: &str) -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join("fixtures/opencode-v2")
            .join(relative)
    }

    fn sha256(bytes: &[u8]) -> String {
        let digest = Sha256::digest(bytes);
        digest.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    fn operation_count(openapi: &serde_json::Value) -> usize {
        openapi
            .get("paths")
            .and_then(serde_json::Value::as_object)
            .expect("openapi paths")
            .values()
            .filter_map(serde_json::Value::as_object)
            .flat_map(|methods| methods.values())
            .filter_map(serde_json::Value::as_object)
            .filter(|entry| entry.contains_key("operationId"))
            .count()
    }

    #[test]
    fn active_pin_matches_declared_hash_length_and_inventory_count() {
        let bytes = fs::read(fixture("openapi.json")).expect("read active pin");
        assert_eq!(bytes.len(), PINNED_OPENAPI_BYTES, "pin byte length changed");
        assert_eq!(sha256(&bytes), PINNED_OPENAPI_SHA256, "pin hash changed");
        let openapi: serde_json::Value = serde_json::from_slice(&bytes).expect("parse active pin");
        assert_eq!(operation_count(&openapi), 217, "v2.6.5 inventory count");
    }

    #[test]
    fn retained_v244_fixture_keeps_its_original_hash() {
        let bytes = fs::read(fixture("openapi-v2.4.4.json")).expect("read retained v2.4.4");
        assert_eq!(
            sha256(&bytes),
            "fd2b5f4f4897622bacb2cba0e223ba5bca71f93c4aed0c272afacd3b7b399797"
        );
        let openapi: serde_json::Value =
            serde_json::from_slice(&bytes).expect("parse retained v2.4.4");
        assert_eq!(operation_count(&openapi), 201, "v2.4.4 inventory count");
    }

    #[test]
    fn retained_v243_fixture_keeps_its_original_hash() {
        let standalone =
            fs::read(fixture("openapi-v2.4.3.json")).expect("read standalone v2.4.3 fixture");
        assert_eq!(
            sha256(&standalone),
            "bc555d388c3f484b42544a012652fdd915fba1b00309881570ae176f09b1e6da"
        );
    }

    #[test]
    fn retained_v230_fixture_keeps_its_original_hash() {
        let bytes = fs::read(fixture("openapi-v2.3.0.json")).expect("read retained fixture");
        assert_eq!(
            sha256(&bytes),
            RETAINED_V230_SHA256,
            "old fixture was altered"
        );
        let openapi: serde_json::Value =
            serde_json::from_slice(&bytes).expect("parse retained fixture");
        assert_eq!(operation_count(&openapi), 173, "v2.3.0 inventory count");
    }

    #[test]
    fn every_declared_operation_matches_the_compatible_snapshots() {
        for name in [
            "openapi.json",
            "openapi-v2.4.4.json",
            "openapi-v2.4.3.json",
            "openapi-v2.3.0.json",
        ] {
            let raw =
                fs::read(fixture(name)).unwrap_or_else(|error| panic!("read {name}: {error}"));
            let openapi: serde_json::Value = serde_json::from_slice(&raw)
                .unwrap_or_else(|error| panic!("parse {name}: {error}"));
            let paths = openapi
                .get("paths")
                .and_then(serde_json::Value::as_object)
                .expect("openapi paths");

            for declared in OPERATIONS {
                if name == "openapi-v2.3.0.json"
                    && crate::capability::declared_in("2.3.0", declared.id) != Some(true)
                {
                    continue;
                }
                let methods = paths
                    .get(declared.path)
                    .and_then(serde_json::Value::as_object)
                    .unwrap_or_else(|| panic!("{} is not a pinned path in {name}", declared.path));
                let method = declared.method.to_lowercase();
                let entry = methods
                    .get(method.as_str())
                    .and_then(serde_json::Value::as_object)
                    .unwrap_or_else(|| {
                        panic!(
                            "{} {} is not a pinned operation in {name}",
                            declared.method, declared.path
                        )
                    });
                assert_eq!(
                    entry.get("operationId").and_then(serde_json::Value::as_str),
                    Some(declared.id),
                    "{} has a different operation id in {name}",
                    declared.id
                );
            }
        }
    }

    const MANIFEST: &[(&str, &[&str], &[&str])] = &[
        ("Session.Message.User", &[], &["text"]),
        ("Session.Message.Synthetic", &[], &["text"]),
        ("Session.Message.System", &[], &["text"]),
        ("Session.Message.Skill", &[], &["text", "skill", "name"]),
        (
            "Session.Message.Assistant",
            &[],
            &["agent", "model", "content"],
        ),
        ("Session.Message.Assistant.Text", &[], &["text"]),
        ("Session.Message.Assistant.Reasoning", &[], &["text"]),
        ("Session.Message.ToolState.Streaming", &[], &["input"]),
        (
            "Session.Message.ToolState.Running",
            &[],
            &["input", "metadata"],
        ),
        (
            "Session.Message.ToolState.Completed",
            &[],
            &["input", "content"],
        ),
        ("Session.Message.ToolState.Error", &[], &["input", "error"]),
        ("session.text.ended", &["data"], &["text"]),
        ("session.reasoning.ended", &["data"], &["text"]),
        ("session.tool.input.ended", &["data"], &["text"]),
        ("session.tool.called", &["data"], &["input", "executed"]),
        ("session.tool.progress", &["data"], &["metadata"]),
        ("session.tool.success", &["data"], &["content", "executed"]),
        ("session.tool.failed", &["data"], &["executed"]),
        ("session.inbox.enqueued", &["data"], &["item"]),
        ("form.replied", &["data"], &["answer"]),
        (
            "Model.Info",
            &[],
            &["id", "modelID", "providerID", "enabled"],
        ),
        ("Agent.Info", &[], &["mode"]),
        (
            "TokenUsage.Info",
            &[],
            &["input", "output", "reasoning", "cache"],
        ),
        ("TokenUsage.Info", &["cache"], &["read", "write"]),
    ];

    #[test]
    fn pinned_required_fields_match_the_wire_contract_manifest() {
        // The wire types decode several payload fields as required (no
        // serde default), mirroring the pinned schema. This manifest walk
        // fails CI if a future pin stops requiring one of those fields,
        // which is how a required field could otherwise silently regress
        // into a defaulted one (audit #107 family). The third element of
        // each entry is the schema-relative path below `properties`
        // (`data` for event payloads, `cache` for token counts).

        let bytes = fs::read(fixture("openapi.json")).expect("read active pin");
        let openapi: serde_json::Value = serde_json::from_slice(&bytes).expect("parse active pin");
        let schemas = openapi
            .get("components")
            .and_then(serde_json::Value::as_object)
            .and_then(|components| components.get("schemas"))
            .and_then(serde_json::Value::as_object)
            .expect("openapi schemas");

        for (schema_name, path, fields) in MANIFEST {
            let mut node = schemas
                .get(*schema_name)
                .unwrap_or_else(|| panic!("{schema_name} is missing from the pin"));
            for segment in *path {
                node = node
                    .get("properties")
                    .and_then(|properties| properties.get(*segment))
                    .unwrap_or_else(|| panic!("{schema_name} has no pinned property {segment}"));
            }
            let required = node
                .get("required")
                .and_then(serde_json::Value::as_array)
                .unwrap_or_else(|| panic!("{schema_name} declares no required fields"));
            for field in *fields {
                assert!(
                    required
                        .iter()
                        .any(|entry| entry.as_str() == Some(*field)),
                    "{schema_name} no longer requires {field} in the pin;                      update the wire contract and this manifest together"
                );
            }
        }
    }

    fn json_without(base: &str, field: &str) -> String {
        let mut value: serde_json::Value =
            serde_json::from_str(base).expect("test base payload must be valid JSON");
        value
            .as_object_mut()
            .expect("test base payload must be an object")
            .remove(field);
        value.to_string()
    }

    fn assert_missing_field<T>(label: &str, base: &str, field: &str)
    where
        T: serde::de::DeserializeOwned,
    {
        let decoded: Result<T, _> = serde_json::from_str(base);
        assert!(decoded.is_ok(), "{label} base payload must decode");
        let missing = json_without(base, field);
        assert!(
            serde_json::from_str::<T>(&missing).is_err(),
            "{label} without pinned-required {field} must be a decode error"
        );
    }

    fn assert_event_missing_field(label: &str, kind: &str, data: &serde_json::Value, field: &str) {
        let envelope = |data: serde_json::Value| crate::EventEnvelope {
            id: "evt_1".to_owned(),
            created: None,
            kind: kind.to_owned(),
            location: None,
            durable: None,
            metadata: None,
            data,
        };
        assert!(
            envelope(data.clone()).decode().is_ok(),
            "{label} base payload must decode"
        );
        let mut missing = data.clone();
        missing
            .as_object_mut()
            .expect("event test payload must be an object")
            .remove(field);
        assert!(
            envelope(missing).decode().is_err(),
            "{label} without pinned-required {field} must be a decode error"
        );
    }

    #[test]
    fn rust_dtos_require_the_pinned_fields_or_document_the_relaxation() {
        // audit2 #59: the pin test above proves the OpenAPI pin requires
        // these fields; this walk proves the Rust DTOs still require
        // them too, entry by entry against the same MANIFEST. Two
        // entries are deliberate relaxations, asserted explicitly below
        // instead of pretending the DTO requires what it defaults:
        // ModelInfo (providerID plus at least one non-empty identifier;
        // enabled defaults to false) and AgentInfo.mode (defaults to
        // Unknown, neither selectable nor mentionable) and
        // AssistantMessage.agent/model (absent key collapses to the same
        // None as an explicit null).
        let dto_names: BTreeSet<&str> = [
            "Session.Message.User",
            "Session.Message.Synthetic",
            "Session.Message.System",
            "Session.Message.Skill",
            "Session.Message.Assistant",
            "Session.Message.Assistant.Text",
            "Session.Message.Assistant.Reasoning",
            "Session.Message.ToolState.Streaming",
            "Session.Message.ToolState.Running",
            "Session.Message.ToolState.Completed",
            "Session.Message.ToolState.Error",
            "session.text.ended",
            "session.reasoning.ended",
            "session.tool.input.ended",
            "session.tool.called",
            "session.tool.progress",
            "session.tool.success",
            "session.tool.failed",
            "session.inbox.enqueued",
            "form.replied",
            "Model.Info",
            "Agent.Info",
            "TokenUsage.Info",
        ]
        .into_iter()
        .collect();
        let manifest_names: BTreeSet<&str> = MANIFEST.iter().map(|(name, _, _)| *name).collect();
        assert_eq!(
            dto_names, manifest_names,
            "DTO parity walk must cover every manifest schema"
        );

        // Message families (Session.Message.*).
        assert_missing_field::<crate::message::Message>(
            "Session.Message.User",
            r#"{"type":"user","id":"msg_1","time":{"created":1.0},"text":"hi"}"#,
            "text",
        );
        assert_missing_field::<crate::message::Message>(
            "Session.Message.Synthetic",
            r#"{"type":"synthetic","id":"msg_1","time":{"created":1.0},"text":"hi"}"#,
            "text",
        );
        assert_missing_field::<crate::message::Message>(
            "Session.Message.System",
            r#"{"type":"system","id":"msg_1","time":{"created":1.0},"text":"hi"}"#,
            "text",
        );
        for field in ["text", "skill", "name"] {
            assert_missing_field::<crate::message::Message>(
                "Session.Message.Skill",
                r#"{"type":"skill","id":"msg_1","time":{"created":1.0},"text":"hi","skill":"s","name":"n"}"#,
                field,
            );
        }
        assert_missing_field::<crate::message::Message>(
            "Session.Message.Assistant",
            r#"{"type":"assistant","id":"msg_1","time":{"created":1.0},"agent":null,"model":null,"content":[]}"#,
            "content",
        );
        // agent/model are the documented relaxation for this entry: the
        // pin requires the keys, but their values may be null (unknown),
        // so the DTO collapses an absent key and an explicit null to the
        // same None with no authoritative information lost. Many
        // synthetic assistant payloads in this workspace omit the keys.
        for dropped in ["agent", "model"] {
            let base = r#"{"type":"assistant","id":"msg_1","time":{"created":1.0},"agent":null,"model":null,"content":[]}"#;
            let decoded: crate::message::Message =
                serde_json::from_str(&json_without(base, dropped))
                    .unwrap_or_else(|_| panic!("missing {dropped} must decode as None"));
            assert!(matches!(decoded, crate::message::Message::Assistant(_)));
        }
        assert_missing_field::<crate::message::AssistantPart>(
            "Session.Message.Assistant.Text",
            r#"{"type":"text","text":"hi"}"#,
            "text",
        );
        assert_missing_field::<crate::message::AssistantPart>(
            "Session.Message.Assistant.Reasoning",
            r#"{"type":"reasoning","text":"hi"}"#,
            "text",
        );
        assert_missing_field::<crate::message::ToolState>(
            "Session.Message.ToolState.Streaming",
            r#"{"status":"streaming","input":"x"}"#,
            "input",
        );
        for field in ["input", "metadata"] {
            assert_missing_field::<crate::message::ToolState>(
                "Session.Message.ToolState.Running",
                r#"{"status":"running","input":{},"metadata":{}}"#,
                field,
            );
        }
        for field in ["input", "content"] {
            assert_missing_field::<crate::message::ToolState>(
                "Session.Message.ToolState.Completed",
                r#"{"status":"completed","input":{},"content":[]}"#,
                field,
            );
        }
        for field in ["input", "error"] {
            assert_missing_field::<crate::message::ToolState>(
                "Session.Message.ToolState.Error",
                r#"{"status":"error","input":{},"error":{"type":"boom","message":"bad"}}"#,
                field,
            );
        }

        // Event payloads, walked through the public EventEnvelope decode
        // so no event-internal type has to become visible here.
        let text_ended = serde_json::json!({
            "sessionID": "ses_1", "assistantMessageID": "msg_1", "ordinal": 0, "text": "hi"
        });
        let tool_input_ended = serde_json::json!({
            "sessionID": "ses_1", "assistantMessageID": "msg_1", "id": "call_1", "text": "hi"
        });
        let tool_called = serde_json::json!({
            "sessionID": "ses_1", "assistantMessageID": "msg_1", "id": "call_1", "input": {}, "executed": true
        });
        let tool_progress = serde_json::json!({
            "sessionID": "ses_1", "assistantMessageID": "msg_1", "id": "call_1", "metadata": {}
        });
        let tool_succeeded = serde_json::json!({
            "sessionID": "ses_1", "assistantMessageID": "msg_1", "id": "call_1", "content": [], "executed": true
        });
        let tool_failed = serde_json::json!({
            "sessionID": "ses_1", "assistantMessageID": "msg_1", "id": "call_1", "error": {"type": "boom", "message": "bad"}, "executed": false
        });
        let inbox_enqueued = serde_json::json!({
            "sessionID": "ses_1", "inboxID": "msg_1", "item": {}
        });
        let form_replied = serde_json::json!({
            "id": "frm_1", "sessionID": "ses_1", "answer": {}
        });
        let events: &[(&str, &str, &serde_json::Value, &[&str])] = &[
            (
                "session.text.ended",
                "session.text.ended",
                &text_ended,
                &["text"],
            ),
            (
                "session.reasoning.ended",
                "session.reasoning.ended",
                &text_ended,
                &["text"],
            ),
            (
                "session.tool.input.ended",
                "session.tool.input.ended",
                &tool_input_ended,
                &["text"],
            ),
            (
                "session.tool.called",
                "session.tool.called",
                &tool_called,
                &["input", "executed"],
            ),
            (
                "session.tool.progress",
                "session.tool.progress",
                &tool_progress,
                &["metadata"],
            ),
            (
                "session.tool.success",
                "session.tool.success",
                &tool_succeeded,
                &["content", "executed"],
            ),
            (
                "session.tool.failed",
                "session.tool.failed",
                &tool_failed,
                &["executed"],
            ),
            (
                "session.inbox.enqueued",
                "session.inbox.enqueued",
                &inbox_enqueued,
                &["item"],
            ),
            ("form.replied", "form.replied", &form_replied, &["answer"]),
        ];
        for (label, kind, data, fields) in events {
            for field in *fields {
                assert_event_missing_field(label, kind, data, field);
            }
        }

        // TokenUsage.Info, including the nested cache object.
        for field in ["input", "output", "reasoning", "cache"] {
            assert_missing_field::<crate::session::TokenUsage>(
                "TokenUsage.Info",
                r#"{"input":1,"output":2,"reasoning":3,"cache":{"read":4,"write":5}}"#,
                field,
            );
        }
        for field in ["read", "write"] {
            assert_missing_field::<crate::session::TokenCache>(
                "TokenUsage.Info cache",
                r#"{"read":4,"write":5}"#,
                field,
            );
        }

        // Model.Info: providerID is hard-required in the DTO; the other
        // pin-required fields are the deliberate relaxation documented
        // on ModelInfo, pinned here so it cannot drift silently.
        let model_base = r#"{"id":"m","modelID":"m","providerID":"p","enabled":true}"#;
        assert_missing_field::<crate::model::ModelInfo>("Model.Info", model_base, "providerID");
        let without_enabled: crate::model::ModelInfo =
            serde_json::from_str(&json_without(model_base, "enabled"))
                .expect("missing enabled decodes as unconfirmed");
        assert!(!without_enabled.enabled);
        for dropped in ["id", "modelID"] {
            let entry: crate::model::ModelInfo =
                serde_json::from_str(&json_without(model_base, dropped))
                    .unwrap_or_else(|_| panic!("missing {dropped} alone must still decode"));
            assert_eq!(entry.model_id(), "m");
        }
        let neither = json_without(&json_without(model_base, "id"), "modelID");
        assert!(
            serde_json::from_str::<crate::model::ModelInfo>(&neither).is_err(),
            "Model.Info without either identifier must be a decode error"
        );

        // Agent.Info: mode is relaxed to Unknown (never selectable or
        // mentionable), asserted here rather than required of the DTO.
        let agent: crate::agent::AgentInfo =
            serde_json::from_str(r#"{"id":"build","name":"Build"}"#)
                .expect("agent without mode decodes as Unknown");
        assert_eq!(agent.mode, crate::agent::AgentMode::Unknown);
        assert!(!agent.mode.selectable());
        assert!(!agent.mode.mentionable());
    }

    #[test]
    fn vcs_read_operations_are_declared_and_init_is_not() {
        // Section 5 OC-P1-6: the five read routes are in the inventory,
        // and the repository-wide mutation stays out of it.
        for (id, method, path) in [
            ("vcs.get", "GET", "/api/vcs"),
            ("vcs.status", "GET", "/api/vcs/status"),
            ("vcs.base", "GET", "/api/vcs/base"),
            ("vcs.branch.list", "GET", "/api/vcs/branch"),
            ("vcs.diff", "GET", "/api/vcs/diff"),
        ] {
            let declared = Operation::find(id).unwrap_or_else(|| panic!("{id} is not declared"));
            assert_eq!(declared.method, method, "{id}");
            assert_eq!(declared.path, path, "{id}");
        }
        assert!(
            Operation::find("vcs.init").is_none(),
            "vcs.init mutates the repository and must stay out of the contract"
        );
    }

    #[test]
    fn declared_operations_are_unique() {
        let mut ids = BTreeSet::new();
        for declared in OPERATIONS {
            assert!(ids.insert(declared.id), "{} declared twice", declared.id);
        }
    }
}
