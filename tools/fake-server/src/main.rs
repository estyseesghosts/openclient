//! Manual fake-server launcher for desktop and Android harnesses.

use std::env;

use fake_opencode::server::FakeConfig;
use fake_opencode::server::MAX_LONG_PAIRS;

/// Parses `SANDCAT_FAKE_LONG` (OC-08#13): an unparsable or over-maximum
/// count is a startup error, never a clamped surprise or an overflow.
fn parse_long_pairs(value: &str) -> Result<usize, String> {
    let pairs: usize = value
        .parse()
        .map_err(|_| format!("SANDCAT_FAKE_LONG {value:?} is not a count"))?;
    if pairs > MAX_LONG_PAIRS {
        return Err(format!(
            "SANDCAT_FAKE_LONG {pairs} exceeds the maximum of {MAX_LONG_PAIRS}"
        ));
    }
    Ok(pairs.max(1))
}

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
    } else if let Ok(value) = env::var("SANDCAT_FAKE_LONG") {
        match parse_long_pairs(&value) {
            Ok(pairs) => FakeConfig::long(pairs),
            Err(error) => {
                eprintln!("{error}");
                std::process::exit(1);
            }
        }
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

#[cfg(test)]
mod tests {
    use super::parse_long_pairs;
    use fake_opencode::server::MAX_LONG_PAIRS;

    #[test]
    fn the_long_count_is_bounded_and_validated() {
        // Regression (OC-08#13): usize::MAX used to overflow pairs * 2.
        assert_eq!(parse_long_pairs("3"), Ok(3));
        assert_eq!(parse_long_pairs("0"), Ok(1));
        assert!(parse_long_pairs("18446744073709551615").is_err());
        assert!(parse_long_pairs("100001").is_err());
        assert_eq!(parse_long_pairs("100000"), Ok(MAX_LONG_PAIRS));
        assert!(parse_long_pairs("many").is_err());
    }
}
