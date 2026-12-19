//! Opt-in end-to-end against a disposable Codex daemon.
//!
//! This is the live reproduction of "start a new Codex session from
//! openclient": connect through the adapter, load the model catalog, create
//! sessions with and without a model and with a chosen permission policy, read
//! the effective values back, then set a different policy, drive a turn and
//! read the policy back again.
//!
//! Set `SANDCAT_LIVE=1` and `SANDCAT_LIVE_CODEX_SOCKET` to the scratch daemon's
//! control socket. `SANDCAT_LIVE_CODEX_CWD` overrides the working directory.

use std::path::PathBuf;
use std::time::Duration;

use backend_codex::CodexConnector;
use backend_codex::CodexSettings;
use harness_api::ApprovalPolicy;
use harness_api::Connector;
use harness_api::ModelRef;
use harness_api::NewSession;
use harness_api::PermissionPolicy;
use harness_api::PromptDraft;
use harness_api::SandboxPolicy;
use harness_api::ServerChange;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::LocationKey;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionKey;

const TURN_TIMEOUT: Duration = Duration::from_secs(180);

#[tokio::test(flavor = "multi_thread")]
async fn a_scratch_daemon_starts_sessions_with_models_and_policies() {
    if std::env::var("SANDCAT_LIVE").ok().as_deref() != Some("1") {
        return;
    }
    let Some(socket) = std::env::var_os("SANDCAT_LIVE_CODEX_SOCKET") else {
        return;
    };
    let directory = std::env::var("SANDCAT_LIVE_CODEX_CWD")
        .unwrap_or_else(|_| "/home/terezi/scratch/codex-impl".to_owned());
    let server = ServerId::new();
    let epoch = ConnectionEpoch::new(1);
    let connection = CodexConnector(CodexSettings::attach(PathBuf::from(socket)))
        .connect(server, epoch)
        .expect("the scratch daemon accepts a connection");
    connection.info().await.expect("the daemon's identity");

    let location = LocationKey::try_new(&directory).expect("the scratch directory is a location");
    let models = connection
        .catalogs()
        .models(&directory)
        .await
        .expect("the model catalog loads");
    assert!(!models.is_empty(), "the daemon listed no models");
    let chosen = models
        .iter()
        .find(|model| model.enabled && model.id == "or/~recursive/flint-latest:free")
        .or_else(|| models.iter().find(|model| model.enabled))
        .expect("a selectable model");
    let model = ModelRef {
        id: chosen.model_id().to_owned(),
        provider_id: chosen.provider_id.clone(),
        variant: None,
    };
    println!(
        "catalog: {} models, chosen {} ({})",
        models.len(),
        model.id,
        model.provider_id
    );

    let plain = connection
        .create_session(&NewSession {
            directory: location.clone(),
            model: None,
            agent: None,
            policy: None,
            title: Some("live: no model".to_owned()),
        })
        .await
        .expect("a session without a model");
    // A null model request still reports the daemon's default, under the
    // catalog's provider id.
    let default = plain.model.as_ref().expect("the daemon's default model");
    assert_eq!(default.provider_id, "codex");
    println!("bare create defaulted to {}", default.id);
    assert!(
        plain.permission_policy.is_some(),
        "the daemon reports a policy"
    );

    let pinned = connection
        .create_session(&NewSession {
            directory: location.clone(),
            model: Some(model.clone()),
            agent: None,
            policy: None,
            title: Some("live: pinned model".to_owned()),
        })
        .await
        .expect("a session with a model");
    assert_eq!(pinned.model.as_ref().map(|m| &m.id), Some(&model.id));

    let requested = PermissionPolicy::new(ApprovalPolicy::Never, SandboxPolicy::ReadOnly);
    let governed = connection
        .create_session(&NewSession {
            directory: location,
            model: Some(model),
            agent: None,
            policy: Some(requested),
            title: Some("live: chosen policy".to_owned()),
        })
        .await
        .expect("a session with a chosen policy");
    assert_eq!(
        governed.permission_policy,
        Some(requested),
        "creation readback is the policy the daemon applied"
    );

    let key = SessionKey::new(server, governed.id.clone());
    let read = connection
        .session(&key)
        .await
        .expect("the new session reads");
    assert_eq!(read.permission_policy, Some(requested));

    let changed = PermissionPolicy::new(ApprovalPolicy::OnRequest, SandboxPolicy::WorkspaceWrite);
    connection
        .management()
        .set_permission_policy(
            &OperationTarget::new(key.clone(), BindingRevision::new(1), epoch),
            changed,
        )
        .await
        .expect("the policy is set");
    let read = connection
        .session(&key)
        .await
        .expect("the session reads after the set");
    assert_eq!(read.permission_policy, Some(changed));

    let mut events = connection.events().await.expect("the event stream opens");
    let target = OperationTarget::new(key, BindingRevision::new(1), epoch);
    connection
        .send_prompt(
            &target,
            &PromptDraft {
                text: "Reply with exactly OK and nothing else.".to_owned(),
                delivery: None,
                files: Vec::new(),
                agents: Vec::new(),
                resume: None,
            },
        )
        .await
        .expect("the prompt is accepted");

    loop {
        let event = tokio::time::timeout(TURN_TIMEOUT, events.next())
            .await
            .expect("an event before the turn timeout")
            .expect("an open stream")
            .expect("a healthy stream");
        if let ServerChange::SessionIdle { session } = event.change {
            if session == governed.id {
                break;
            }
        }
    }
}
