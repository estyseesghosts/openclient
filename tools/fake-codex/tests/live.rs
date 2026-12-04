//! Opt-in smoke against an installed Codex that a person chose.
//!
//! Runs only with `SANDCAT_LIVE=1` and `SANDCAT_LIVE_CODEX` naming the
//! executable. `SANDCAT_LIVE_CODEX_HOME` selects the configuration directory
//! Codex uses. It reads readiness and the thread list and never starts a turn.

use std::path::PathBuf;

use backend_codex::CodexConnector;
use backend_codex::CodexSettings;
use harness_api::Connector;
use harness_api::SessionFilter;
use identity::ConnectionEpoch;
use identity::ServerId;

#[tokio::test]
async fn an_installed_codex_connects_and_lists_threads() {
    let enabled = std::env::var("SANDCAT_LIVE").is_ok_and(|value| value == "1");
    let program = std::env::var_os("SANDCAT_LIVE_CODEX");
    let (true, Some(program)) = (enabled, program) else {
        eprintln!("live Codex smoke not requested; skipping");
        return;
    };
    let mut settings = CodexSettings::new(PathBuf::from(program));
    if let Some(home) = std::env::var_os("SANDCAT_LIVE_CODEX_HOME") {
        settings.environment = vec![("CODEX_HOME".into(), home)];
    }
    let connection = CodexConnector(settings)
        .connect(ServerId::new(), ConnectionEpoch::new(1))
        .unwrap();
    connection.info().await.unwrap();
    connection
        .list_sessions(&SessionFilter::default())
        .await
        .unwrap();
}
