//! Wire-contract tests against the deterministic fake v2 server.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::time::Duration;

use fake_opencode::server::FakeConfig;
use fake_opencode::server::ResponseFault;
use fake_opencode::FakeServer;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::OperationTarget;
use identity::PermissionId;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use protocol_v2::ApiErrorKind;
use protocol_v2::DecodedEvent;
use protocol_v2::Delivery;
use protocol_v2::McpConfig;
use protocol_v2::McpLocalConfig;
use protocol_v2::PermissionReply;
use protocol_v2::PromptFileAttachment;
use protocol_v2::PromptFileSource;
use serde_json::json;
use transport::ClientLimits;
use transport::Credential;
use transport::MessageQuery;
use transport::OpenCodeClient;
use transport::PromptDraft;
use transport::SecretString;
use transport::ServerEndpoint;
use transport::SessionLogMode;
use transport::SessionQuery;
use transport::TransportSecurity;

const PASSWORD: &str = "test-password";

fn session_payload() -> serde_json::Value {
    json!({
        "id": "ses_shared",
        "projectID": "prj_shared",
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "cost": 0.0,
        "tokens": {
            "input": 0, "output": 0, "reasoning": 0,
            "cache": {"read": 0, "write": 0}
        },
        "time": {"created": 1.0, "updated": 2.0},
        "title": "Shared session",
        "location": {"directory": "/srv/repo"},
        "outcome": "succeeded"
    })
}

fn messages_payload() -> Vec<serde_json::Value> {
    vec![
        json!({
            "id": "msg_user",
            "type": "user",
            "time": {"created": 1.0},
            "text": "hello"
        }),
        json!({
            "id": "msg_assistant",
            "type": "assistant",
            "time": {"created": 2.0, "completed": 3.0},
            "agent": "build",
            "model": {"id": "model", "providerID": "provider"},
            "content": [
                {"type": "reasoning", "text": "thinking"},
                {"type": "text", "text": "answer"}
            ]
        }),
    ]
}

fn config() -> FakeConfig {
    let mut messages = HashMap::new();
    messages.insert("ses_shared".to_string(), messages_payload());
    let mut permissions = HashMap::new();
    permissions.insert(
        "ses_shared".to_string(),
        vec![json!({
            "id": "per_shared",
            "sessionID": "ses_shared",
            "action": "bash",
            "resources": ["rm -rf /srv/repo/build"],
            "message": "May I run this?"
        })],
    );
    let mut forms = HashMap::new();
    forms.insert(
        "ses_shared".to_string(),
        vec![json!({
            "id": "frm_shared",
            "sessionID": "ses_shared",
            "title": "Pick one",
            "fields": [{"key": "choice", "type": "string", "required": true}]
        })],
    );
    FakeConfig {
        password: Some(PASSWORD.into()),
        sessions: vec![session_payload()],
        messages,
        permissions,
        forms,
        ..FakeConfig::default()
    }
}

fn client_for(server: &FakeServer, server_id: ServerId, epoch: ConnectionEpoch) -> OpenCodeClient {
    client_with_limits(server, server_id, epoch, ClientLimits::default())
}

fn client_with_limits(
    server: &FakeServer,
    server_id: ServerId,
    epoch: ConnectionEpoch,
    limits: ClientLimits,
) -> OpenCodeClient {
    let endpoint = ServerEndpoint::parse(&server.base_url(), TransportSecurity::AllowPlaintext)
        .expect("plaintext test endpoint");
    let credential = Credential::Basic {
        username: "opencode".into(),
        password: SecretString::new(PASSWORD),
    };
    OpenCodeClient::new(server_id, epoch, endpoint, Some(credential), limits).expect("client")
}

fn small_limits(max_json: usize, max_error: usize, timeout: Duration) -> ClientLimits {
    ClientLimits {
        max_json_bytes: max_json,
        max_error_bytes: max_error,
        request_timeout: timeout,
        ..ClientLimits::default()
    }
}

fn target(server: ServerId, epoch: ConnectionEpoch) -> OperationTarget {
    OperationTarget::new(
        SessionKey::new(
            server,
            SessionId::try_new("ses_shared").expect("session id"),
        ),
        BindingRevision::new(1),
        epoch,
    )
}

#[tokio::test]
async fn transient_generation_answers_without_admitting_a_turn() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let id = ServerId::new();
    let epoch = ConnectionEpoch::new(1);
    let client = client_for(&server, id, epoch);
    let target = target(id, epoch);

    let generated = client
        .generate(&target, "What is two plus two?")
        .await
        .expect("generate");
    assert_eq!(generated.text, "side answer to What is two plus two?");
    assert_eq!(generated.tokens.output, 5.0);
    assert_eq!(generated.cost, 0.00125);

    let state = server.state();
    let locked = state.lock().await;
    assert_eq!(locked.generate_requests, 1);
    assert!(
        locked.admitted_prompts.is_empty(),
        "a side question must not admit a prompt"
    );
    drop(locked);

    let empty = client
        .generate(&target, "   ")
        .await
        .expect_err("empty prompt");
    assert_eq!(empty.kind, ApiErrorKind::InvalidRequest);
    assert_eq!(empty.wire_tag.as_deref(), Some("EmptyPrompt"));
    assert_eq!(
        state.lock().await.generate_requests,
        1,
        "empty prompt was sent"
    );
    server.shutdown();
}

#[tokio::test]
async fn remote_files_and_references_stay_bounded_and_read_only() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let client = client_for(&server, ServerId::new(), ConnectionEpoch::new(1));

    let entries = client.list_files("/work", "src").await.expect("file list");
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].path, "src/main.rs");
    assert_eq!(entries[0].kind, "file");

    let file = client
        .read_file("/work", "src/main.rs", 1024)
        .await
        .expect("bounded read");
    assert_eq!(file.bytes, b"bytes of src/main.rs");
    assert_eq!(file.size, file.bytes.len());
    assert_eq!(
        file.content_type.as_deref(),
        Some("application/octet-stream")
    );

    let rejected = client
        .read_file("/work", "/etc/passwd", 1024)
        .await
        .expect_err("absolute remote path");
    assert_eq!(rejected.kind, ApiErrorKind::InvalidRequest);
    assert_eq!(rejected.wire_tag.as_deref(), Some("InvalidRemotePath"));

    let oversize = client
        .read_file("/work", "src/main.rs", 4)
        .await
        .expect_err("oversize read");
    assert!(oversize.is_response_too_large());

    let references = client.list_references("/work").await.expect("references");
    assert_eq!(references.len(), 1);
    assert_eq!(references[0].path, "D:/repo/src/main.rs");
    let rendered = serde_json::to_string(&references).expect("encode");
    assert!(!rendered.contains("uri"), "a remote URI was retained");

    server.shutdown();
}

#[tokio::test]
async fn automations_are_observed_and_explicitly_transitioned() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let client = client_for(&server, ServerId::new(), ConnectionEpoch::new(1));

    let listed = client
        .list_automations("/work")
        .await
        .expect("automation list");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].status, protocol_v2::AutomationStatus::Active);
    let rendered = serde_json::to_string(&listed).expect("encode");
    assert!(
        !rendered.contains("secret"),
        "automation state was retained"
    );
    assert!(!rendered.contains("prompt"), "instructions were retained");

    let read = client.automation("auto_1").await.expect("automation get");
    assert_eq!(read.id, "auto_1");
    let paused = client.pause_automation("auto_1").await.expect("pause");
    assert_eq!(paused.status, protocol_v2::AutomationStatus::Paused);
    let resumed = client.resume_automation("auto_1").await.expect("resume");
    assert_eq!(resumed.status, protocol_v2::AutomationStatus::Active);
    client.delete_automation("auto_1").await.expect("delete");

    let state = server.state();
    let locked = state.lock().await;
    assert_eq!(locked.automation_transitions, 2);
    assert_eq!(locked.automation_deletes, 1);
    drop(locked);
    server.shutdown();
}

#[tokio::test]
async fn location_permissions_are_discovered_without_granting_them() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let client = client_for(&server, ServerId::new(), ConnectionEpoch::new(1));
    let pending = client
        .list_location_permissions("/work")
        .await
        .expect("location permissions");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].action, "bash");
    let state = server.state();
    let locked = state.lock().await;
    assert!(
        locked.permission_replies.is_empty(),
        "discovery must not answer a request"
    );
    drop(locked);
    server.shutdown();
}

#[tokio::test]
async fn projects_locations_moves_and_worktrees_keep_distinct_identity() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let server_id = ServerId::new();
    let epoch = ConnectionEpoch::new(1);
    let client = client_for(&server, server_id, epoch);

    let projects = client.list_projects().await.expect("projects");
    assert_eq!(projects[0].id, "prj_shared");
    assert_eq!(projects[0].canonical, "C:/Work/repo");

    let location = client.location("C:/Work/repo").await.expect("location");
    assert_eq!(location.project.id, "prj_shared");
    assert_eq!(location.directory, "C:/Work/repo");

    let worktrees = client
        .list_worktrees("prj_shared")
        .await
        .expect("worktrees");
    assert_eq!(worktrees.len(), 1);
    assert_eq!(worktrees[0].directory, "D:/Work/repo-feature");
    assert_eq!(worktrees[0].strategy.as_deref(), Some("clone"));
    assert_eq!(
        worktrees[0].extra["futureWorktreeField"],
        serde_json::json!({"kept": true})
    );
    assert!(
        client
            .list_worktrees("prj_other")
            .await
            .expect("other project")
            .is_empty(),
        "a different project has no worktrees"
    );

    client
        .move_session(&target(server_id, epoch), "D:/Work/repo-feature", None)
        .await
        .expect("move");
    assert_eq!(server.state().lock().await.session_moves, 1);

    server.shutdown();
}

#[tokio::test]
async fn active_snapshot_and_context_are_read_only_sessions() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let server_id = ServerId::new();
    let client = client_for(&server, server_id, ConnectionEpoch::new(1));

    let active = client.active_sessions().await.expect("active snapshot");
    assert_eq!(active.len(), 1, "an unknown state is not running");
    assert_eq!(active[0].as_str(), "ses_shared");

    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let context = client
        .session_context(&key)
        .await
        .expect("context messages");
    assert!(
        !context.is_empty(),
        "the fake server has canonical messages"
    );

    server.shutdown();
}

#[tokio::test]
async fn shell_rediscovery_and_job_cancel_use_distinct_routes() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let client = client_for(&server, ServerId::new(), ConnectionEpoch::new(1));

    let shells = client.list_shells("/work").await.expect("shell list");
    assert_eq!(shells.len(), 1);
    assert_eq!(shells[0].id, "sh_1");
    let shell = client.get_shell("sh_1", "/work").await.expect("shell get");
    assert_eq!(shell.id, "sh_1");

    client.cancel_job("job_1").await.expect("job cancel");
    let state = server.state();
    assert_eq!(state.lock().await.job_cancels, 1);
    // Cancelling a job is not shell removal and never admits a prompt.
    let locked = state.lock().await;
    assert!(locked.admitted_prompts.is_empty());
    drop(locked);
    server.shutdown();
}

#[tokio::test]
async fn discovery_catalogs_are_location_scoped_and_display_safe() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let server_id = ServerId::new();
    let epoch = ConnectionEpoch::new(1);
    let client = client_for(&server, server_id, epoch);
    let directory = "/work/project";

    let provider = client
        .provider("mock", directory)
        .await
        .expect("provider read");
    assert_eq!(provider.id, "mock");
    assert_eq!(
        provider.activation,
        protocol_v2::ProviderActivation::Enabled
    );

    let integrations = client
        .list_integrations(directory)
        .await
        .expect("integration list");
    assert_eq!(integrations.len(), 1);
    assert_eq!(integrations[0].id, "int_1");
    let rendered = serde_json::to_string(&integrations).expect("encode");
    assert!(!rendered.contains("secret"), "opaque details were retained");

    let limits = client.usage_limits(directory).await.expect("usage limits");
    let limits = limits.expect("present limits");
    assert_eq!(limits.go.expect("go").monthly.percent, 30.0);
    assert_eq!(limits.budgets.len(), 1);
    assert_eq!(limits.budgets[0].id, "budget_1");
    assert_eq!(
        limits.budgets[0].extra["futureBudgetField"],
        serde_json::json!("kept"),
        "an unnamed wire field must survive the projection"
    );
    assert_eq!(
        limits.extra["futureTopLevel"],
        serde_json::json!({"kept": true})
    );

    let catalog = client
        .mcp_resource_catalog(directory)
        .await
        .expect("mcp resources");
    assert_eq!(catalog.resources.len(), 1);
    assert_eq!(catalog.resources[0].server, "s");
    assert_eq!(catalog.resources[0].uri, "file:///r");
    assert_eq!(catalog.templates.len(), 1);
    assert_eq!(catalog.templates[0].uri_template, "file:///{id}");
    assert!(
        catalog
            .resources
            .iter()
            .all(|resource| resource.uri != catalog.templates[0].uri_template),
        "a URI template must not be promoted to an addressable resource"
    );

    let skills = client.list_skills(directory).await.expect("skills");
    assert_eq!(skills[0].name, "review");
    assert_eq!(
        skills[0].description, None,
        "a missing description is unknown, not an empty string"
    );
    assert!(!skills[0].autoinvoke);
    let rendered = serde_json::to_string(&skills).expect("encode");
    assert!(!rendered.contains("SKILL.md"), "a skill path was retained");

    let file = client
        .read_skill_file(directory, "sk_1", "SKILL.md", 1024)
        .await
        .expect("skill file");
    assert_eq!(file.bytes, b"# Review\n\nRead the diff before approving.\n");
    assert_eq!(
        file.content_type.as_deref(),
        Some("application/octet-stream")
    );
    let error = client
        .read_skill_file(directory, "sk_1", "missing.md", 1024)
        .await
        .expect_err("no such skill file");
    assert_eq!(error.kind, ApiErrorKind::NotFound, "{error:?}");

    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let target = OperationTarget::new(key, BindingRevision::new(1), epoch);
    client
        .activate_skill(&target, "sk_1", Some(false))
        .await
        .expect("activation");
    assert_eq!(
        server.state().lock().await.skill_activations,
        [(
            "ses_shared".to_owned(),
            json!({"id": "sk_1", "resume": false})
        )]
    );

    server.shutdown();

    let null_server = FakeServer::start(FakeConfig {
        usage_limits_null: true,
        ..config()
    })
    .await
    .expect("null fake server");
    let null_client = client_for(&null_server, ServerId::new(), ConnectionEpoch::new(1));
    assert_eq!(
        null_client
            .usage_limits(directory)
            .await
            .expect("null limits"),
        None,
        "a null allowance must not be reported as zero"
    );
    null_server.shutdown();
}

#[tokio::test]
async fn authenticated_probe_session_and_message_reads() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let server_id = ServerId::new();
    let epoch = ConnectionEpoch::new(1);
    let client = client_for(&server, server_id, epoch);

    let info = client.info().await.expect("probe info");
    assert_eq!(info.version, "2.3.0");

    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let page = client
        .list_sessions(&SessionQuery::default())
        .await
        .expect("list sessions");
    assert_eq!(page.data.len(), 1);
    assert_eq!(page.data[0].id.as_str(), "ses_shared");

    let session = client.get_session(&key).await.expect("get session");
    assert_eq!(session.project_id.as_str(), "prj_shared");

    let messages = client
        .list_messages(&key, &MessageQuery::default())
        .await
        .expect("list messages");
    assert_eq!(messages.data.len(), 2);
    assert!(messages
        .data
        .iter()
        .any(|message| matches!(message, protocol_v2::Message::Assistant(_))));

    server.shutdown();
}

#[tokio::test]
async fn wrong_credential_is_unauthorized_without_leaking_the_secret() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let endpoint = ServerEndpoint::parse(&server.base_url(), TransportSecurity::AllowPlaintext)
        .expect("plaintext test endpoint");
    let credential = Credential::Basic {
        username: "opencode".into(),
        password: SecretString::new("wrong-password"),
    };
    let client = OpenCodeClient::new(
        ServerId::new(),
        ConnectionEpoch::new(1),
        endpoint,
        Some(credential),
        ClientLimits::default(),
    )
    .expect("client");

    let error = client.info().await.expect_err("unauthorized");
    assert_eq!(error.kind, ApiErrorKind::Unauthorized);
    assert!(!error.message.contains("wrong-password"));

    server.shutdown();
}

#[tokio::test]
async fn revoking_auth_mid_session_returns_unauthorized_without_a_credential() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let client = client_for(&server, ServerId::new(), ConnectionEpoch::new(1));

    client.info().await.expect("the first call is authorized");
    server.state().revoke_auth().await;

    let error = client.info().await.expect_err("the credential was revoked");
    assert_eq!(error.kind, ApiErrorKind::Unauthorized);
    assert!(!error.message.contains(PASSWORD));

    server.shutdown();
}

#[tokio::test]
async fn duplicated_and_malformed_events_are_processed_without_corruption() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let client = client_for(&server, ServerId::new(), ConnectionEpoch::new(1));
    let mut stream = client.event_stream().await.expect("subscribe");
    let connected = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("connected event")
        .expect("envelope")
        .expect("decode connected");
    assert_eq!(
        connected.decode().expect("decoded"),
        DecodedEvent::ServerConnected
    );

    let event = json!({
        "id": "evt_dup",
        "created": 5.0,
        "type": "session.text.delta",
        "data": {
            "sessionID": "ses_shared",
            "assistantMessageID": "msg_assistant",
            "ordinal": 1,
            "delta": "hello"
        }
    });
    server
        .state()
        .emit_duplicated(event, 3)
        .await
        .expect("duplicate frames");
    server.state().emit_malformed().await;

    let mut accepted = 0;
    let mut rejected = 0;
    for _ in 0..4 {
        let frame = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .expect("frame before timeout");
        match frame {
            Some(Ok(envelope)) => match envelope.decode() {
                Ok(DecodedEvent::TextDelta { .. }) => accepted += 1,
                Ok(_) => {}
                Err(_) => rejected += 1,
            },
            Some(Err(_)) | None => rejected += 1,
        }
    }
    assert_eq!(
        accepted, 3,
        "three valid frames survive one malformed frame"
    );
    assert_eq!(rejected, 1, "the malformed frame is rejected, not applied");
    server.shutdown();
}

#[tokio::test]
async fn missing_v2_health_route_is_reported_as_incompatible() {
    let mut config = config();
    config.info_failure = Some(404);
    let server = FakeServer::start(config).await.expect("fake server");
    let client = client_for(&server, ServerId::new(), ConnectionEpoch::new(1));

    let error = client.info().await.expect_err("incompatible");
    assert_eq!(error.kind, ApiErrorKind::Incompatible);

    server.shutdown();
}

#[tokio::test]
async fn prompt_permission_form_and_interrupt_are_owner_checked() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let server_id = ServerId::new();
    let epoch = ConnectionEpoch::new(1);
    let client = client_for(&server, server_id, epoch);
    let target = target(server_id, epoch);
    let key = target.session().clone();

    let admitted = client
        .send_prompt(
            &target,
            &PromptDraft {
                text: "do the thing".into(),
                delivery: Some(Delivery::Queue),
                files: vec![PromptFileAttachment {
                    uri: "data:text/plain;base64,aGk=".into(),
                    source: Some(PromptFileSource::Inline),
                    name: Some("note.txt".into()),
                    ..PromptFileAttachment::default()
                }],
                ..PromptDraft::default()
            },
        )
        .await
        .expect("admit prompt");
    assert_eq!(admitted.session_id.as_str(), "ses_shared");
    assert_eq!(admitted.payload.text, "do the thing");
    assert_eq!(
        admitted.payload.files[0]["uri"],
        "data:text/plain;base64,aGk="
    );
    assert_eq!(admitted.payload.files[0]["source"]["type"], "inline");
    assert_eq!(admitted.payload.files[0]["name"], "note.txt");

    let interrupted = client.interrupt(&key).await.expect("interrupt");
    assert!(interrupted);

    let permissions = client
        .list_permissions(&key)
        .await
        .expect("list permissions");
    assert_eq!(permissions.len(), 1);
    assert_eq!(permissions[0].resources[0], "rm -rf /srv/repo/build");

    client
        .reply_permission(
            &target,
            &PermissionId::try_new("per_shared").expect("permission id"),
            PermissionReply::Reject,
        )
        .await
        .expect("reply permission");

    let forms = client.list_forms(&key).await.expect("list forms");
    assert_eq!(forms.len(), 1);
    let mut answer = serde_json::Map::new();
    answer.insert("choice".into(), json!("first"));
    client
        .reply_form(
            &target,
            &identity::FormId::try_new("frm_shared").expect("form id"),
            answer,
        )
        .await
        .expect("reply form");

    let state = server.state();
    let locked = state.lock().await;
    assert_eq!(locked.admitted_prompts.len(), 1);
    assert_eq!(
        locked.permission_replies,
        vec![("per_shared".to_string(), "reject".to_string())]
    );
    assert_eq!(locked.form_replies.len(), 1);
    drop(locked);

    server.shutdown();
}

#[tokio::test]
async fn inbox_items_are_listed_steered_and_cancelled_by_qualified_id() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let server_id = ServerId::new();
    let epoch = ConnectionEpoch::new(1);
    let client = client_for(&server, server_id, epoch);
    let target = target(server_id, epoch);
    let key = target.session().clone();

    client
        .send_prompt(
            &target,
            &PromptDraft {
                text: "queued follow-up".into(),
                delivery: Some(Delivery::Queue),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("admit prompt");

    let inbox = client.list_inbox(&key).await.expect("list inbox");
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0].payload.text, "queued follow-up");
    assert_eq!(inbox[0].delivery, Delivery::Queue);

    client
        .update_inbox_delivery(&target, &inbox[0].id, Delivery::Steer)
        .await
        .expect("steer inbox item");
    let steered = client.list_inbox(&key).await.expect("list steered inbox");
    assert_eq!(steered[0].delivery, Delivery::Steer);

    let stale = OperationTarget::new(
        key.clone(),
        BindingRevision::INITIAL,
        ConnectionEpoch::new(99),
    );
    assert!(
        client.cancel_inbox(&stale, &inbox[0].id).await.is_err(),
        "a stale epoch must not mutate the inbox"
    );

    client
        .cancel_inbox(&target, &inbox[0].id)
        .await
        .expect("cancel inbox item");
    assert!(client
        .list_inbox(&key)
        .await
        .expect("list after cancel")
        .is_empty());

    server.shutdown();
}

#[tokio::test]
async fn event_stream_decodes_connected_and_streamed_deltas() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let server_id = ServerId::new();
    let epoch = ConnectionEpoch::new(1);
    let client = client_for(&server, server_id, epoch);

    let mut stream = client.event_stream().await.expect("subscribe");
    let connected = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("connected event before timeout")
        .expect("connected event")
        .expect("decode connected");
    assert_eq!(connected.kind, "server.connected");
    assert_eq!(
        connected.decode().expect("decode connected"),
        DecodedEvent::ServerConnected
    );

    server
        .state()
        .emit(json!({
            "id": "evt_delta",
            "created": 5.0,
            "type": "session.text.delta",
            "data": {
                "sessionID": "ses_shared",
                "assistantMessageID": "msg_assistant",
                "ordinal": 1,
                "delta": "hello"
            }
        }))
        .await
        .expect("emit event");

    let event = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("delta event before timeout")
        .expect("delta event")
        .expect("decode delta envelope");
    assert_eq!(
        event.decode().expect("decode delta"),
        DecodedEvent::TextDelta {
            session_id: SessionId::try_new("ses_shared").expect("session id"),
            message_id: identity::MessageId::try_new("msg_assistant").expect("message id"),
            ordinal: 1,
            delta: "hello".into(),
        }
    );

    server.shutdown();
}

#[tokio::test]
async fn a_delayed_request_does_not_block_the_event_stream() {
    let mut settings = config();
    settings.request_delay = Some(Duration::from_secs(1));
    let server = FakeServer::start(settings).await.expect("fake server");
    let server_id = ServerId::new();
    let epoch = ConnectionEpoch::new(1);
    let client = client_for(&server, server_id, epoch);

    let mut stream = client.event_stream().await.expect("subscribe");
    let connected = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("connected event")
        .expect("connected item")
        .expect("connected decode");
    assert_eq!(connected.kind, "server.connected");

    // Start a request that will sit in the artificial one-second delay.
    let read_client = client.clone();
    let request =
        tokio::spawn(async move { read_client.list_sessions(&SessionQuery::default()).await });
    tokio::time::sleep(Duration::from_millis(50)).await;

    server
        .state()
        .emit(json!({
            "id": "evt_during_delay",
            "type": "session.text.delta",
            "data": {
                "sessionID": "ses_shared",
                "assistantMessageID": "msg_assistant",
                "ordinal": 0,
                "delta": "concurrent"
            }
        }))
        .await
        .expect("emit while the GET is delayed");

    // The GET still has hundreds of milliseconds to run; the event must not
    // wait for the state lock the delayed handler used to hold.
    let event = tokio::time::timeout(Duration::from_millis(500), stream.next())
        .await
        .expect("SSE must arrive while the HTTP request sleeps")
        .expect("event item")
        .expect("event decode");
    assert!(matches!(
        event.decode().expect("decoded delta"),
        DecodedEvent::TextDelta { .. }
    ));

    assert!(request.await.expect("request task").is_ok());
    server.shutdown();
}

#[tokio::test]
async fn a_chunked_body_without_content_length_is_rejected_while_reading() {
    let mut settings = config();
    settings.list_fault = Some(ResponseFault::ChunkedOversize(4_096));
    let server = FakeServer::start(settings).await.expect("fake server");
    let client = client_with_limits(
        &server,
        ServerId::new(),
        ConnectionEpoch::new(1),
        small_limits(1_024, 1_024, Duration::from_secs(2)),
    );

    let error = client
        .list_sessions(&SessionQuery::default())
        .await
        .expect_err("oversized chunked body");
    assert_eq!(error.kind, ApiErrorKind::Decode);
    assert!(error.is_response_too_large());
    assert!(error.message.contains("size budget"));
    server.shutdown();
}

#[tokio::test]
async fn a_false_declared_length_cannot_hide_an_oversized_body() {
    let mut settings = config();
    settings.list_fault = Some(ResponseFault::FalseLength {
        declared: 16,
        actual: 4_096,
    });
    let server = FakeServer::start(settings).await.expect("fake server");
    let client = client_with_limits(
        &server,
        ServerId::new(),
        ConnectionEpoch::new(1),
        small_limits(1_024, 1_024, Duration::from_secs(2)),
    );

    let error = client
        .list_sessions(&SessionQuery::default())
        .await
        .expect_err("lying content length");
    assert!(
        matches!(error.kind, ApiErrorKind::Decode | ApiErrorKind::Transport),
        "a false length must fail while reading, got {:?}: {}",
        error.kind,
        error.message
    );
    assert!(error.message.len() < 1_000);
    server.shutdown();
}

#[tokio::test]
async fn an_indefinite_body_is_stopped_by_the_request_budget() {
    let mut settings = config();
    settings.list_fault = Some(ResponseFault::Indefinite);
    let server = FakeServer::start(settings).await.expect("fake server");
    let client = client_with_limits(
        &server,
        ServerId::new(),
        ConnectionEpoch::new(1),
        small_limits(1_024, 1_024, Duration::from_millis(150)),
    );

    let error = client
        .list_sessions(&SessionQuery::default())
        .await
        .expect_err("endless body");
    assert_eq!(error.kind, ApiErrorKind::Timeout);
    server.shutdown();
}

#[tokio::test]
async fn a_large_error_body_is_replaced_by_a_bounded_diagnostic() {
    let mut settings = config();
    settings.list_fault = Some(ResponseFault::ErrorOversize(200_000));
    let server = FakeServer::start(settings).await.expect("fake server");
    let client = client_with_limits(
        &server,
        ServerId::new(),
        ConnectionEpoch::new(1),
        small_limits(8_192, 1_024, Duration::from_secs(2)),
    );

    let error = client
        .list_sessions(&SessionQuery::default())
        .await
        .expect_err("oversized error body");
    assert_eq!(error.kind, ApiErrorKind::ServerFailure);
    assert_eq!(error.status, Some(500));
    assert!(
        error.message.contains("diagnostic budget"),
        "unexpected message: {}",
        error.message
    );
    assert!(error.message.len() < 1_000);
    server.shutdown();
}

#[tokio::test]
async fn an_event_subscription_error_body_is_bounded_too() {
    let mut settings = config();
    settings.event_error_body = Some(200_000);
    let server = FakeServer::start(settings).await.expect("fake server");
    let client = client_with_limits(
        &server,
        ServerId::new(),
        ConnectionEpoch::new(1),
        small_limits(8_192, 1_024, Duration::from_secs(2)),
    );

    let Err(error) = client.event_stream().await else {
        panic!("oversized subscription error was accepted");
    };
    assert_eq!(error.kind, ApiErrorKind::ServerFailure);
    assert_eq!(error.status, Some(500));
    assert!(error.message.contains("diagnostic budget"));
    server.shutdown();
}

#[tokio::test]
async fn the_agent_and_model_catalogs_decode_from_the_fake_server() {
    let mut settings = config();
    settings.models = vec![serde_json::json!({
        "id": "model", "modelID": "model", "providerID": "provider",
        "name": "Model", "type": "chat", "enabled": true,
        "variants": [{"id": "deep"}],
        "limit": {"context": 100000, "output": 8192}
    })];
    settings.agents = vec![serde_json::json!({
        "id": "build", "name": "Build", "mode": "primary",
        "hidden": false, "request": {}, "permissions": []
    })];
    let server = FakeServer::start(settings).await.expect("fake server");
    let client = client_for(&server, ServerId::new(), ConnectionEpoch::new(1));
    let models = client.list_models("/srv/repo").await.expect("models");
    assert_eq!(models[0].variants[0].id, "deep");
    assert_eq!(models[0].limit.expect("limit").context, Some(100000));
    let agents = client.list_agents("/srv/repo").await.expect("agents");
    assert_eq!(agents[0].id, "build");
    assert!(agents[0].mode.selectable());
    server.shutdown();
}

#[tokio::test]
async fn shell_output_pages_by_absolute_byte_cursor() {
    let mut settings = config();
    settings.shell_outputs.insert(
        "sh_shared".into(),
        "first line\nsecond line\nthird line\n".into(),
    );
    let server = FakeServer::start(settings).await.expect("fake server");
    let server_id = ServerId::new();
    let client = client_for(&server, server_id, ConnectionEpoch::new(1));
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );

    let first = client
        .shell_output(&key, Some("/srv/repo"), "sh_shared", Some(0), Some(11))
        .await
        .expect("first shell page");
    assert_eq!(first.output, "first line\n");
    assert_eq!(first.cursor, 11);
    assert_eq!(first.size, 34);
    assert!(!first.truncated);

    let second = client
        .shell_output(
            &key,
            Some("/srv/repo"),
            "sh_shared",
            Some(first.cursor),
            Some(64),
        )
        .await
        .expect("second shell page");
    assert_eq!(second.output, "second line\nthird line\n");
    assert_eq!(second.cursor, second.size);
    server.shutdown();
}

#[tokio::test]
async fn shell_output_cursors_stay_on_utf8_boundaries() {
    let mut settings = config();
    settings
        .shell_outputs
        .insert("sh_utf8".into(), "héllo\n世界\n".into());
    let server = FakeServer::start(settings).await.expect("fake server");
    let server_id = ServerId::new();
    let client = client_for(&server, server_id, ConnectionEpoch::new(1));
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );

    let page = client
        .shell_output(&key, None, "sh_utf8", Some(0), Some(2))
        .await
        .expect("bounded shell page");
    assert_eq!(
        page.output, "h",
        "the page must stop at a character boundary"
    );
    assert_eq!(page.cursor, 1);
    assert!(!page.truncated);
    server.shutdown();
}

#[tokio::test]
async fn session_diff_reads_the_selected_turn_from_the_server() {
    let mut settings = config();
    settings.diffs.insert(
        "ses_shared".into(),
        vec![json!({
            "file": "latest.rs", "patch": "+latest", "additions": 1,
            "deletions": 0, "status": "added"
        })],
    );
    settings.diffs.insert(
        "ses_shared:msg_user".into(),
        vec![json!({
            "file": "turn.rs", "patch": "+turn", "additions": 2,
            "deletions": 1, "status": "modified", "more": true
        })],
    );
    let server = FakeServer::start(settings).await.expect("fake server");
    let server_id = ServerId::new();
    let client = client_for(&server, server_id, ConnectionEpoch::new(1));
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );

    let latest = client
        .session_diff(&key, None, None, Some(3))
        .await
        .expect("latest diff");
    assert_eq!(latest[0].file, "latest.rs");

    let turn_id = identity::MessageId::try_new("msg_user").expect("message id");
    let turn = client
        .session_diff(&key, Some(&turn_id), None, Some(3))
        .await
        .expect("turn diff");
    assert_eq!(turn[0].file, "turn.rs");
    assert!(turn[0].more);
    assert_eq!(turn[0].additions, 2);
    server.shutdown();
}

#[tokio::test]
async fn a_tls_only_endpoint_refuses_a_plaintext_server_without_falling_back() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let tls_url = server.base_url().replacen("http://", "https://", 1);
    let endpoint =
        ServerEndpoint::parse(&tls_url, TransportSecurity::TlsOnly).expect("TLS test endpoint");
    let client = OpenCodeClient::new(
        ServerId::new(),
        ConnectionEpoch::new(1),
        endpoint,
        None,
        ClientLimits::default(),
    )
    .expect("client");

    let error = client
        .info()
        .await
        .expect_err("a plaintext listener cannot satisfy TLS");
    assert!(
        matches!(
            error.kind,
            protocol_v2::ApiErrorKind::Transport | protocol_v2::ApiErrorKind::Timeout
        ),
        "TLS failure must stay a transport error, got {error:?}"
    );

    server.shutdown();
}

#[tokio::test]
async fn permission_reply_is_not_found_once_settled_or_unknown() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let server_id = ServerId::new();
    let epoch = ConnectionEpoch::new(1);
    let client = client_for(&server, server_id, epoch);
    let target = target(server_id, epoch);

    client
        .reply_permission(
            &target,
            &PermissionId::try_new("per_shared").expect("permission id"),
            PermissionReply::Once,
        )
        .await
        .expect("first reply settles");
    let again = client
        .reply_permission(
            &target,
            &PermissionId::try_new("per_shared").expect("permission id"),
            PermissionReply::Once,
        )
        .await
        .expect_err("an answered request is gone");
    assert_eq!(again.kind, ApiErrorKind::NotFound);
    let unknown = client
        .reply_permission(
            &target,
            &PermissionId::try_new("per_nope").expect("permission id"),
            PermissionReply::Once,
        )
        .await
        .expect_err("unknown request");
    assert_eq!(unknown.kind, ApiErrorKind::NotFound);
    server.shutdown();
}

#[tokio::test]
async fn form_reply_and_cancel_distinguish_settled_from_unknown() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let server_id = ServerId::new();
    let epoch = ConnectionEpoch::new(1);
    let client = client_for(&server, server_id, epoch);
    let target = target(server_id, epoch);
    let form = identity::FormId::try_new("frm_shared").expect("form id");
    let mut answer = serde_json::Map::new();
    answer.insert("choice".into(), json!("first"));

    client
        .reply_form(&target, &form, answer)
        .await
        .expect("first reply settles");
    let again = client
        .reply_form(&target, &form, serde_json::Map::new())
        .await
        .expect_err("settled form");
    assert_eq!(
        again.kind,
        ApiErrorKind::Conflict,
        "settled form is a conflict"
    );
    let cancel = client
        .cancel_form(&target, &form, None)
        .await
        .expect_err("cancel settled form");
    assert_eq!(cancel.kind, ApiErrorKind::Conflict);
    let unknown = client
        .reply_form(
            &target,
            &identity::FormId::try_new("frm_nope").expect("form id"),
            serde_json::Map::new(),
        )
        .await
        .expect_err("unknown form");
    assert_eq!(unknown.kind, ApiErrorKind::NotFound);
    server.shutdown();
}

#[tokio::test]
async fn prompt_agents_and_resume_are_echoed() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let server_id = ServerId::new();
    let epoch = ConnectionEpoch::new(1);
    let client = client_for(&server, server_id, epoch);
    let target = target(server_id, epoch);
    client
        .send_prompt(
            &target,
            &PromptDraft {
                text: "delegate".into(),
                agents: vec![protocol_v2::PromptAgentAttachment {
                    name: "review".into(),
                    mention: None,
                }],
                resume: Some(false),
                ..PromptDraft::default()
            },
        )
        .await
        .expect("admit prompt");
    let state = server.state();
    let locked = state.lock().await;
    let admitted = &locked.admitted_prompts[0];
    assert_eq!(admitted["payload"]["agents"][0]["name"], "review");
    assert_eq!(admitted["payload"]["resume"], false);
    drop(locked);
    server.shutdown();
}

async fn raw_post_status(server: &FakeServer, path: &str, body: serde_json::Value) -> u16 {
    let addr = server.base_url().trim_start_matches("http://").to_owned();
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || raw_post_status_blocking(addr, &path, &body))
        .await
        .expect("raw post task")
}

fn raw_post_status_blocking(addr: String, path: &str, body: &serde_json::Value) -> u16 {
    use std::io::Read;
    use std::io::Write;
    let payload = body.to_string();
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    let mut stream = std::net::TcpStream::connect(addr).expect("connect fake");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("read timeout");
    stream.write_all(request.as_bytes()).expect("write request");
    let mut buffer = [0u8; 4096];
    let read = stream.read(&mut buffer).expect("read response");
    let response = String::from_utf8_lossy(&buffer[..read]).into_owned();
    response
        .split_whitespace()
        .nth(1)
        .and_then(|status| status.parse().ok())
        .expect("status line")
}

#[tokio::test]
async fn prompt_client_id_reuse_across_sessions_conflicts() {
    let mut settings = config();
    settings.password = None;
    settings.sessions.push(json!({
        "id": "ses_other",
        "projectID": "prj_shared",
        "time": {"created": 1.0, "updated": 2.0},
        "location": {"directory": "/srv/repo"}
    }));
    let server = FakeServer::start(settings).await.expect("fake server");
    let body = json!({"id": "msg_client_1", "text": "hello"});
    let first = raw_post_status(&server, "/api/session/ses_shared/prompt", body.clone()).await;
    assert_eq!(first, 200);
    let cross = raw_post_status(&server, "/api/session/ses_other/prompt", body.clone()).await;
    assert_eq!(
        cross, 409,
        "the same client id in another session conflicts"
    );
    let again = raw_post_status(&server, "/api/session/ses_shared/prompt", body).await;
    assert_eq!(
        again, 200,
        "same-session retry returns the original admission"
    );
    let state = server.state();
    let locked = state.lock().await;
    assert_eq!(
        locked.admitted_prompts.len(),
        1,
        "nothing was admitted twice"
    );
    drop(locked);
    server.shutdown();
}

#[tokio::test]
async fn session_diff_unknown_boundary_is_not_found_and_context_trims_around_changes() {
    let mut settings = config();
    settings.diffs.insert(
        "ses_shared".into(),
        vec![json!({"file": "latest.rs", "patch": "+latest", "additions": 1, "deletions": 0})],
    );
    settings.diffs.insert(
        "ses_shared:msg_a:msg_b".into(),
        vec![json!({
            "file": "b.rs",
            "patch": "@@ -1,5 +1,5 @@\n ctx1\n ctx2\n-old\n+new\n ctx3\n ctx4\n",
            "additions": 1, "deletions": 1
        })],
    );
    let server = FakeServer::start(settings).await.expect("fake server");
    let server_id = ServerId::new();
    let client = client_for(&server, server_id, ConnectionEpoch::new(1));
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let a = identity::MessageId::try_new("msg_a").expect("message id");
    let b = identity::MessageId::try_new("msg_b").expect("message id");
    let miss = identity::MessageId::try_new("msg_other").expect("message id");

    let boundary = client
        .session_diff(&key, Some(&a), Some(&b), Some(0))
        .await
        .expect("boundary diff");
    assert_eq!(boundary[0].file, "b.rs");
    assert!(
        !boundary[0].patch.contains("ctx"),
        "context 0 keeps no unchanged lines: {}",
        boundary[0].patch
    );
    assert!(boundary[0].patch.contains("-old"));
    assert!(boundary[0].patch.contains("+new"));

    let wrong = client
        .session_diff(&key, Some(&a), Some(&miss), None)
        .await
        .expect_err("unknown boundary must be rejected, not an empty 200");
    assert_eq!(wrong.kind, ApiErrorKind::NotFound);
    assert_eq!(wrong.status, Some(404));
    server.shutdown();
}

#[tokio::test]
async fn fake_goal_transitions_require_the_valid_source_status() {
    let mut settings = config();
    settings.goal_commands = true;
    settings.goals.insert(
        "ses_shared".into(),
        json!({"id": "goal_1", "objective": "ship", "status": "paused", "rounds": 0, "maxRounds": 12}),
    );
    let server = FakeServer::start(settings).await.expect("fake server");
    let server_id = ServerId::new();
    let epoch = ConnectionEpoch::new(1);
    let client = client_for(&server, server_id, epoch);
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let target = target(server_id, epoch);

    // Pause on an already-paused goal is a no-op on the real plugin.
    client
        .run_command(&target, "goal", "pause", &[], &[], None)
        .await
        .expect("pause admitted");
    let goal = client
        .get_goal(&key, "/srv/repo")
        .await
        .expect("goal read")
        .expect("goal present");
    assert_eq!(goal.status, protocol_v2::GoalStatus::Paused);

    client
        .run_command(&target, "goal", "resume", &[], &[], None)
        .await
        .expect("resume admitted");
    let goal = client
        .get_goal(&key, "/srv/repo")
        .await
        .expect("goal read")
        .expect("goal present");
    assert_eq!(goal.status, protocol_v2::GoalStatus::Active);

    // Complete the goal out of band; resume must not resurrect it.
    server
        .state()
        .lock()
        .await
        .config
        .goals
        .get_mut("ses_shared")
        .expect("goal stored")["status"] = json!("complete");
    client
        .run_command(&target, "goal", "resume", &[], &[], None)
        .await
        .expect("resume admitted");
    let goal = client
        .get_goal(&key, "/srv/repo")
        .await
        .expect("goal read")
        .expect("goal present");
    assert_eq!(goal.status, protocol_v2::GoalStatus::Complete);
    server.shutdown();
}

#[tokio::test]
async fn fake_shell_limit_zero_returns_an_empty_page() {
    let mut settings = config();
    settings
        .shell_outputs
        .insert("sh_zero".into(), "hello".into());
    let server = FakeServer::start(settings).await.expect("fake server");
    let server_id = ServerId::new();
    let client = client_for(&server, server_id, ConnectionEpoch::new(1));
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let page = client
        .shell_output(&key, None, "sh_zero", Some(0), Some(0))
        .await
        .expect("zero limit page");
    assert!(
        page.output.is_empty(),
        "limit=0 returns empty, not one byte"
    );
    assert_eq!(page.cursor, 0);
    assert_eq!(page.size, 5);
    server.shutdown();
}

#[tokio::test]
async fn fake_session_listing_defaults_to_fifty() {
    let mut settings = config();
    settings.sessions = (0..60)
        .map(|index| {
            let mut session = session_payload();
            session["id"] = json!(format!("ses_{index}"));
            session
        })
        .collect();
    let server = FakeServer::start(settings).await.expect("fake server");
    let server_id = ServerId::new();
    let client = client_for(&server, server_id, ConnectionEpoch::new(1));
    let page = client
        .list_sessions(&SessionQuery::default())
        .await
        .expect("session page");
    assert_eq!(page.data.len(), 50, "the real listing default is 50");
    assert!(page.cursor.next.is_some(), "a next page remains");
    server.shutdown();
}

#[tokio::test]
async fn shell_output_reports_truncation_for_a_cut_buffer() {
    let mut settings = config();
    settings
        .shell_outputs
        .insert("sh_cut".into(), "first\nsecond\n".into());
    settings.shell_truncated.push("sh_cut".into());
    settings
        .shell_outputs
        .insert("sh_full".into(), "whole\n".into());
    let server = FakeServer::start(settings).await.expect("fake server");
    let server_id = ServerId::new();
    let client = client_for(&server, server_id, ConnectionEpoch::new(1));
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let cut = client
        .shell_output(&key, None, "sh_cut", None, None)
        .await
        .expect("cut shell output");
    assert!(cut.truncated, "the retained buffer was cut");
    let full = client
        .shell_output(&key, None, "sh_full", None, None)
        .await
        .expect("full shell output");
    assert!(!full.truncated);
    server.shutdown();
}

#[tokio::test]
async fn message_pages_default_to_fifty_without_a_clamp() {
    let mut settings = config();
    let many: Vec<serde_json::Value> = (0..60)
        .map(|index| json!({"id": format!("msg_{index}"), "type": "user", "time": {"created": 1.0}, "text": "hi"}))
        .collect();
    settings.messages.insert("ses_shared".into(), many);
    let server = FakeServer::start(settings).await.expect("fake server");
    let server_id = ServerId::new();
    let client = client_for(&server, server_id, ConnectionEpoch::new(1));
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let page = client
        .list_raw_messages(
            &key,
            &MessageQuery {
                limit: None,
                order: None,
                cursor: None,
                kind: None,
            },
        )
        .await
        .expect("default page");
    assert_eq!(page.data.len(), 50, "the real default page size is 50");
    server.shutdown();
}

#[tokio::test]
async fn events_without_ids_get_unique_ids() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let server_id = ServerId::new();
    let client = client_for(&server, server_id, ConnectionEpoch::new(1));
    let mut stream = client.event_stream().await.expect("subscribe");
    let _connected = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("connected before timeout")
        .expect("connected event")
        .expect("decode connected");

    server
        .state()
        .emit(json!({"type": "session.text.delta", "data": {"sessionID": "ses_shared", "assistantMessageID": "msg_assistant", "ordinal": 0, "delta": "one"}}))
        .await
        .expect("emit first");
    server
        .state()
        .emit(json!({"type": "session.text.delta", "data": {"sessionID": "ses_shared", "assistantMessageID": "msg_assistant", "ordinal": 0, "delta": "two"}}))
        .await
        .expect("emit second");

    let mut ids = Vec::new();
    for _ in 0..2 {
        let event = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .expect("event before timeout")
            .expect("event")
            .expect("decode envelope");
        ids.push(event.id);
    }
    assert_ne!(
        ids[0], ids[1],
        "id-less events must not share one id: {ids:?}"
    );
    server.shutdown();
}

#[tokio::test]
async fn goal_pause_without_a_goal_is_admitted_not_rejected() {
    let mut settings = config();
    settings.goal_commands = true;
    let server = FakeServer::start(settings).await.expect("fake server");
    let server_id = ServerId::new();
    let epoch = ConnectionEpoch::new(1);
    let client = client_for(&server, server_id, epoch);
    let target = target(server_id, epoch);

    client
        .run_command(&target, "goal", "pause", &[], &[], None)
        .await
        .expect("the real plugin admits the command; readback surfaces the failure");
    let state = server.state();
    let locked = state.lock().await;
    assert_eq!(locked.command_runs.len(), 1);
    assert!(locked.config.goals.is_empty(), "no goal was invented");
    drop(locked);
    server.shutdown();
}

#[tokio::test]
async fn job_listing_carries_the_wire_session_id() {
    let mut settings = config();
    settings.shell_commands.push("cargo test".into());
    let server = FakeServer::start(settings).await.expect("fake server");
    let server_id = ServerId::new();
    let client = client_for(&server, server_id, ConnectionEpoch::new(1));
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let jobs = client.list_jobs(&key).await.expect("list jobs");
    assert_eq!(jobs[0].session_id.as_str(), "ses_shared");
    server.shutdown();
}

#[tokio::test]
async fn vcs_reads_use_the_declared_routes_and_keep_unknown_fields() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let client = client_for(&server, ServerId::new(), ConnectionEpoch::new(1));

    let info = client.vcs_info("/work").await.expect("VCS info");
    assert_eq!(info.provider.as_deref(), Some("git"));
    assert_eq!(info.branch.current.as_deref(), Some("main"));
    assert_eq!(
        info.branch.extra["futureBranchField"],
        json!({"kept": true}),
        "an unknown branch field must survive decoding"
    );

    let status = client.vcs_status("/work").await.expect("VCS status");
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].status, protocol_v2::VcsFileStatusKind::Modified);

    let base = client
        .vcs_base("/work")
        .await
        .expect("VCS base")
        .expect("base reported");
    assert_eq!(base.name, "main");
    assert_eq!(base.reference, "abc123");
    assert_eq!(base.source, protocol_v2::VcsBaseSource::Default);

    let branches = client
        .vcs_branches("/work", Some("feat"), Some(1))
        .await
        .expect("VCS branches");
    assert_eq!(branches, vec!["feature".to_owned()]);

    let diffs = client
        .vcs_diff(
            "/work",
            protocol_v2::VcsMode::Working,
            Some("main"),
            Some(3),
            Some(protocol_v2::VcsUntracked::Files),
        )
        .await
        .expect("VCS diff");
    assert_eq!(diffs.len(), 1);
    assert_eq!(diffs[0].file, "src/main.rs");

    let state = server.state();
    let locked = state.lock().await;
    let query = locked
        .vcs_last_query
        .as_ref()
        .expect("the VCS read reached the server");
    assert_eq!(query["mode"], "working");
    assert_eq!(query["base"], "main");
    assert_eq!(query["context"], "3");
    assert_eq!(query["untracked"], "files");
    drop(locked);
    server.shutdown();
}

#[tokio::test]
async fn session_transfer_log_and_stats_read_the_documented_routes() {
    let server_id = ServerId::new();
    let epoch = ConnectionEpoch::new(1);
    let key = SessionKey::new(
        server_id,
        SessionId::try_new("ses_shared").expect("session id"),
    );
    let mut configured = config();
    let mut info = session_payload();
    info["futureInfoField"] = json!(1);
    configured.session_exports.insert(
        "ses_shared".into(),
        json!({
            "info": info,
            "messages": [{"type": "user", "futureMessageField": true}],
            "futureTransferField": "kept"
        }),
    );
    configured.session_stats = Some(json!({
        "range": {"from": 1.0, "to": 2.0},
        "sessions": 1, "subagents": 0, "prompts": 2, "steps": 3,
        "tokens": {"input": 1, "output": 2, "reasoning": 0,
            "cache": {"read": 0, "write": 0}},
        "cost": 0.5,
        "tools": {"mode": "detail",
            "totals": {"calls": 2, "succeeded": 1, "failed": 0, "unfinished": 1},
            "usage": [{"name": "bash", "calls": 2, "succeeded": 1, "failed": 0,
                "unfinished": 1}]},
        "activeDays": 1, "streak": 1,
        "activity": [{"date": "2026-12-19", "steps": 3}],
        "models": [{"model": {"id": "model", "providerID": "provider"}, "steps": 3,
            "tokens": {"input": 1, "output": 2, "reasoning": 0,
                "cache": {"read": 0, "write": 0}},
            "cost": 0.5}],
        "futureStatsField": true
    }));
    let server = FakeServer::start(configured).await.expect("fake server");
    let client = client_for(&server, server_id, epoch);

    let export = client.export_session(&key, None).await.expect("export");
    assert_eq!(export.messages.len(), 1);
    assert_eq!(export.extra["futureTransferField"], json!("kept"));
    assert_eq!(export.info["futureInfoField"], json!(1));
    let sanitized = client
        .export_session(&key, Some(true))
        .await
        .expect("sanitized export");
    assert_eq!(sanitized.extra["sanitized"], json!(true));

    let imported = client
        .import_session(&export.info, &export.messages, None)
        .await
        .expect("import");
    assert_eq!(imported.id.as_str(), "ses_shared");
    {
        let state = server.state();
        let locked = state.lock().await;
        assert_eq!(
            locked.session_export_reads,
            vec!["ses_shared", "ses_shared"]
        );
        assert_eq!(locked.session_imports.len(), 1);
        assert!(
            locked.session_imports[0].get("location").is_none(),
            "an absent location is omitted, never sent as null"
        );
        assert_eq!(
            locked.session_imports[0]["messages"][0]["futureMessageField"],
            json!(true),
            "the exported rows are imported unchanged"
        );
    }

    let stats = client
        .session_stats(&transport::StatsQuery {
            from_ms: Some(1.0),
            tools: Some(protocol_v2::SessionStatsToolMode::Detail),
            ..transport::StatsQuery::default()
        })
        .await
        .expect("stats");
    assert_eq!(stats.sessions, 1);
    assert_eq!(stats.models[0].model.id, "model");
    assert_eq!(stats.extra["futureStatsField"], json!(true));
    let protocol_v2::SessionStatsTools::Detail { usage, .. } = stats.tools else {
        panic!("detail mode");
    };
    assert_eq!(usage[0].duration_p50, None, "an absent median stays absent");
    {
        let state = server.state();
        let locked = state.lock().await;
        let query = locked
            .session_stats_query
            .as_ref()
            .expect("the stats read reached the server");
        assert_eq!(query["from"], "1");
        assert_eq!(query["tools"], "detail");
    }

    let mut log = client
        .session_log(&key, Some(0), SessionLogMode::Snapshot)
        .await
        .expect("log");
    let first = log.next().await.expect("first frame").expect("item");
    assert_eq!(first.kind, "session.created");
    assert_eq!(first.sequence(), Some(1));
    assert_eq!(first.aggregate(), Some("ses_shared"));
    assert_eq!(first.extra["futureLogField"], json!({"kept": true}));
    let second = log.next().await.expect("second frame").expect("item");
    assert_eq!(second.kind, "log.synced");
    assert_eq!(second.sequence(), Some(1));
    assert!(log.next().await.is_none(), "the stored log ends");

    server.shutdown();
}

#[tokio::test]
async fn mcp_connect_and_disconnect_reach_their_routes() {
    let config = FakeConfig {
        mcp_servers: vec![json!({
            "name": "files",
            "status": {"status": "disabled"},
        })],
        ..config()
    };
    let server = FakeServer::start(config).await.expect("fake server");
    let client = client_for(&server, ServerId::new(), ConnectionEpoch::new(1));

    client
        .connect_mcp_server("/work", "files")
        .await
        .expect("connect");
    client
        .disconnect_mcp_server("/work", "files")
        .await
        .expect("disconnect");
    let state = server.state();
    {
        let locked = state.lock().await;
        assert_eq!(
            locked.mcp_connect_requests,
            vec![("/work".to_owned(), "files".to_owned())]
        );
        assert_eq!(
            locked.mcp_disconnect_requests,
            vec![("/work".to_owned(), "files".to_owned())]
        );
        assert_eq!(
            locked.config.mcp_servers[0]["status"]["status"],
            json!("disabled"),
            "the last lifecycle call is reflected in the fake runtime set"
        );
    }
    let missing = client
        .connect_mcp_server("/work", "absent")
        .await
        .expect_err("unknown server");
    assert_eq!(missing.kind, ApiErrorKind::NotFound);
    server.shutdown();
}

#[tokio::test]
async fn an_mcp_configuration_keeps_fields_the_contract_does_not_name() {
    let server = FakeServer::start(config()).await.expect("fake server");
    let client = client_for(&server, ServerId::new(), ConnectionEpoch::new(1));
    let extra = BTreeMap::from([("futureOption".to_owned(), json!({"nested": true}))]);
    let config = McpConfig::Local(McpLocalConfig {
        command: vec!["node".into(), "server.js".into()],
        cwd: None,
        environment: BTreeMap::new(),
        disabled: None,
        extra,
    });

    client
        .add_mcp_server("/work", "files", config)
        .await
        .expect("add server");
    let state = server.state();
    let locked = state.lock().await;
    assert_eq!(
        locked.mcp_add_requests[0].2["futureOption"],
        json!({"nested": true}),
        "an unnamed configuration field must survive the request"
    );
    drop(locked);
    server.shutdown();
}
