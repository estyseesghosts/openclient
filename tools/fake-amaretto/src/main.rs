//! Standalone `fake-amaretto` binary.
//!
//! Binds the socket named by the first argument, or by
//! `FAKE_AMARETTO_SOCKET`, or a fresh temp socket. Prints
//! `FAKE_AMARETTO_SOCKET=<path>` on stdout so a harness can find
//! it, then serves until SIGINT, SIGTERM at the process level,
//! or a `daemon.shutdown` frame.

use std::io::Write as _;

use fake_amaretto::FakeDaemon;
use fake_amaretto::Scenario;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args().nth(1);
    let daemon = if let Some(path) = path {
        FakeDaemon::bind(path, Scenario::default()).await?
    } else if let Ok(path) = std::env::var("FAKE_AMARETTO_SOCKET") {
        FakeDaemon::bind(path, Scenario::default()).await?
    } else {
        FakeDaemon::start_default().await?
    };
    println!("FAKE_AMARETTO_SOCKET={}", daemon.socket_path().display());
    std::io::stdout().flush()?;
    tokio::select! {
        _ = daemon.wait_shutdown() => {}
        signal = tokio::signal::ctrl_c() => {
            signal?;
        }
    }
    daemon.shutdown().await;
    Ok(())
}
