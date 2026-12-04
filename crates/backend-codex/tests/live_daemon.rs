//! Opt-in read of a running Codex daemon. It lists sessions and changes
//! nothing. Set `SANDCAT_LIVE=1` and `SANDCAT_LIVE_CODEX_SOCKET` to the control socket.

use std::path::PathBuf;

use backend_codex::CodexConnector;
use backend_codex::CodexSettings;
use harness_api::Connector;
use harness_api::SessionFilter;
use identity::ConnectionEpoch;
use identity::ServerId;

#[tokio::test(flavor = "multi_thread")]
async fn a_running_daemon_lists_its_sessions() {
    if std::env::var("SANDCAT_LIVE").ok().as_deref() != Some("1") {
        return;
    }
    let Some(socket) = std::env::var_os("SANDCAT_LIVE_CODEX_SOCKET") else {
        return;
    };
    let settings = CodexSettings::attach(PathBuf::from(socket));
    let connection = CodexConnector(settings)
        .connect(ServerId::new(), ConnectionEpoch::default())
        .expect("a connection");
    let sessions = &connection;
    let info = sessions.info().await.expect("the daemon's identity");
    let page = sessions
        .list_sessions(&SessionFilter::default())
        .await
        .expect("the session list");
    println!("daemon {info:?}: {} sessions", page.sessions.len());
    for session in page.sessions.iter().take(5) {
        println!("  {}", session.title.as_deref().unwrap_or("(untitled)"));
    }
    assert!(!page.sessions.is_empty());
}
