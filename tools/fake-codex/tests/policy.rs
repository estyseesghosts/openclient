//! Creation and mid-session permission policy against the fake Codex child.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use backend_codex::CodexConnector;
use backend_codex::CodexSettings;
use harness_api::ApprovalPolicy;
use harness_api::Connection;
use harness_api::Connector;
use harness_api::ErrorKind;
use harness_api::EventSource;
use harness_api::HistoryQuery;
use harness_api::HistoryRecord;
use harness_api::NewSession;
use harness_api::PermissionPolicy;
use harness_api::PromptDraft;
use harness_api::SandboxPolicy;
use harness_api::ServerChange;
use harness_api::ServerEvent;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::LocationKey;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionKey;

fn connect() -> (ServerId, Arc<dyn Connection>) {
    let settings = CodexSettings::new(PathBuf::from(env!("CARGO_BIN_EXE_fake-codex")));
    let server = ServerId::new();
    let connection = CodexConnector(settings)
        .connect(server, ConnectionEpoch::new(1))
        .expect("the fake codex connection is accepted");
    (server, connection)
}

struct Fixture {
    connection: Arc<dyn Connection>,
    events: Box<dyn EventSource>,
    key: SessionKey,
    target: OperationTarget,
}

async fn create(policy: Option<PermissionPolicy>) -> Fixture {
    let (server, connection) = connect();
    connection.info().await.expect("info");
    let events = connection.events().await.expect("the event stream opens");
    let record = connection
        .create_session(&NewSession {
            directory: LocationKey::try_new("/work").expect("location"),
            model: None,
            agent: None,
            policy,
            title: None,
        })
        .await
        .expect("the session is created");
    let key = SessionKey::new(server, record.id);
    let target = OperationTarget::new(
        key.clone(),
        BindingRevision::new(1),
        ConnectionEpoch::new(1),
    );
    Fixture {
        connection,
        events,
        key,
        target,
    }
}

fn draft(text: &str) -> PromptDraft {
    PromptDraft {
        text: text.into(),
        delivery: None,
        files: Vec::new(),
        agents: Vec::new(),
        resume: None,
    }
}

impl Fixture {
    async fn idle(&mut self) -> Vec<ServerEvent> {
        let mut seen = Vec::new();
        loop {
            let event = tokio::time::timeout(Duration::from_secs(10), self.events.next())
                .await
                .expect("an event in time")
                .expect("an open stream")
                .expect("a healthy stream");
            let last = matches!(event.change, ServerChange::SessionIdle { .. });
            seen.push(event);
            if last {
                return seen;
            }
        }
    }

    /// Everything the fake said in the turn, as text.
    async fn answers(&self) -> String {
        let page = self
            .connection
            .history(&self.key, &HistoryQuery::default())
            .await
            .expect("history is readable");
        let mut text = String::new();
        for record in page.records {
            let HistoryRecord::Entry(entry) = record else {
                continue;
            };
            text.push_str(&format!("{:?}", entry.content));
        }
        text
    }

    async fn record(&self) -> harness_api::SessionRecord {
        self.connection
            .session(&self.key)
            .await
            .expect("the session reads")
    }
}

const UNTRUSTED_WRITE: PermissionPolicy =
    PermissionPolicy::new(ApprovalPolicy::Untrusted, SandboxPolicy::WorkspaceWrite);

#[tokio::test]
async fn a_session_created_with_a_policy_reports_it() {
    let fixture = create(Some(UNTRUSTED_WRITE)).await;
    assert_eq!(
        fixture.record().await.permission_policy,
        Some(UNTRUSTED_WRITE)
    );

    // No policy requested: the daemon's own default is reported, not guessed.
    let bare = create(None).await;
    let record = bare.record().await;
    assert_eq!(
        record.permission_policy,
        Some(PermissionPolicy::new(
            ApprovalPolicy::OnRequest,
            SandboxPolicy::ReadOnly
        ))
    );
    // A null model request is filled from the start envelope, under the
    // catalog's provider id.
    let model = record.model.expect("the daemon's default model");
    assert_eq!(model.provider_id, "codex");
    assert_eq!(model.id, "fake-model");
}

#[tokio::test]
async fn a_policy_part_this_build_does_not_interpret_is_refused() {
    for policy in [
        PermissionPolicy::new(ApprovalPolicy::Unknown, SandboxPolicy::ReadOnly),
        PermissionPolicy::new(ApprovalPolicy::OnRequest, SandboxPolicy::Unknown),
    ] {
        let (_, connection) = connect();
        connection.info().await.expect("info");
        let error = connection
            .create_session(&NewSession {
                directory: LocationKey::try_new("/work").expect("location"),
                model: None,
                agent: None,
                policy: Some(policy),
                title: None,
            })
            .await
            .expect_err("an unknown policy part is refused, not dropped");
        assert_eq!(error.kind, ErrorKind::Incompatible, "{policy:?}");
    }
}

#[tokio::test]
async fn a_policy_set_mid_session_reaches_the_next_turn() {
    let mut fixture = create(Some(UNTRUSTED_WRITE)).await;
    let changed = PermissionPolicy::new(ApprovalPolicy::Never, SandboxPolicy::DangerFullAccess);
    fixture
        .connection
        .management()
        .set_permission_policy(&fixture.target, changed)
        .await
        .expect("the policy is set");

    fixture
        .connection
        .send_prompt(&fixture.target, &draft("policy please"))
        .await
        .expect("the prompt is accepted");
    fixture.idle().await;
    assert!(
        fixture
            .answers()
            .await
            .contains("[approval=never sandbox=dangerFullAccess]"),
        "the turn carried the new policy"
    );
    assert_eq!(fixture.record().await.permission_policy, Some(changed));
}

#[tokio::test]
async fn an_unknown_policy_keeps_the_previous_one() {
    let fixture = create(Some(UNTRUSTED_WRITE)).await;
    let error = fixture
        .connection
        .management()
        .set_permission_policy(
            &fixture.target,
            PermissionPolicy::new(ApprovalPolicy::Unknown, SandboxPolicy::ReadOnly),
        )
        .await
        .expect_err("an unknown approval is refused");
    assert_eq!(error.kind, ErrorKind::Incompatible);
    assert_eq!(
        fixture.record().await.permission_policy,
        Some(UNTRUSTED_WRITE)
    );
}

#[tokio::test]
async fn the_set_feature_is_advertised_and_gated() {
    let fixture = create(None).await;
    assert!(fixture
        .connection
        .supports(harness_api::Feature::PermissionPolicySet));
}
