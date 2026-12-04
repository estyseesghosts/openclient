//! Manual fake-server launcher for desktop and Android harnesses.

use std::env;

use fake_opencode::server::FakeConfig;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "fake_opencode=info".into()),
        )
        .init();

    let config = if env::var_os("SANDCAT_FAKE_ACCEPTANCE").is_some() {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_millis() as i64);
        FakeConfig::acceptance(now)
    } else if env::var_os("SANDCAT_FAKE_EMPTY").is_some() {
        FakeConfig::default()
    } else if let Some(pairs) = env::var("SANDCAT_FAKE_LONG")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
    {
        FakeConfig::long(pairs.max(1))
    } else {
        FakeConfig::demo()
    };
    let server = match fake_opencode::FakeServer::start(config).await {
        Ok(server) => server,
        Err(error) => {
            eprintln!("failed to start fake server: {error}");
            std::process::exit(1);
        }
    };
    println!("fake OpenCode v2 server: {}", server.base_url());
    println!("press Ctrl+C to stop");

    if let Err(error) = tokio::signal::ctrl_c().await {
        eprintln!("signal handler failed: {error}");
    }
    server.shutdown();
}
