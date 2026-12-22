use harness_api::{Connector, ErrorKind};
use identity::{ConnectionEpoch, ServerId};
use std::path::{Path, PathBuf};

use super::*;
use harness_api::Feature;

fn temp_socket(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("openclient-amaretto-{name}-{}", std::process::id()))
}

#[tokio::test]
async fn connect_handshakes_and_info_reports_the_daemon() {
    use amaretto_proto::codec::Envelope;

    let socket = temp_socket("hello");
    // Best-effort cleanup; the file may already be gone.
    drop(std::fs::remove_file(&socket));
    let listener = std::os::unix::net::UnixListener::bind(&socket).expect("bind");
    let server_socket = socket.clone();
    let server = std::thread::spawn(move || {
        use std::io::Read as _;
        let (mut stream, _) = listener.accept().expect("accept");
        let hello = amaretto_proto::codec::read_frame_blocking(&mut stream)
            .expect("read hello")
            .expect("one frame");
        assert_eq!(hello.t, amaretto_proto::client::HELLO);
        assert_eq!(hello.id, Some(1));
        let body: amaretto_proto::client::HelloReq =
            serde_json::from_value(hello.body).expect("hello body");
        assert_eq!(body.protocol, amaretto_proto::PROTOCOL_VERSION);
        assert_eq!(body.client, "openclient");
        let reply = Envelope::reply_ok(
            1,
            serde_json::json!({
                "protocol": amaretto_proto::PROTOCOL_VERSION,
                "daemon": "amaretto-daemon/test",
            }),
        );
        amaretto_proto::codec::write_frame_blocking(&mut stream, &reply).expect("reply");
        let mut byte = [0u8; 1];
        // Hold the connection open until the client hangs up; the bytes read do not matter.
        drop(stream.read(&mut byte));
        // Best-effort cleanup; the file may already be gone.
        drop(std::fs::remove_file(&server_socket));
    });
    let connector = AmarettoConnector::new(socket);
    let server_id = ServerId::new();
    let connection = connector
        .connect(server_id, ConnectionEpoch::default())
        .expect("connect");
    let info = connection.info().await.expect("info");
    assert_eq!(info.version, "amaretto-daemon/test");
    assert!(connection.supports(Feature::Models));
    assert!(connection.supports(Feature::Commands));
    assert!(connection.supports(Feature::Interactions));
    assert!(connection.supports(Feature::Agents));
    assert!(connection.supports(Feature::AgentSelection));
    assert!(connection.supports(Feature::Mcp));
    assert!(connection.supports(Feature::Inbox));
    assert!(connection.supports(Feature::Goals));
    assert!(connection.supports(Feature::FileSearch));
    assert!(connection.supports(Feature::ModelSelection));
    assert!(!connection.supports(Feature::UsageLimits));
    assert!(!connection.supports(Feature::Projects));
    assert!(connection.supports(Feature::Fork));
    assert!(connection.supports(Feature::Compaction));
    assert!(connection.supports(Feature::Diff));
    assert!(connection.supports(Feature::Rewind));
    assert!(connection.supports(Feature::Jobs));
    assert!(connection.supports(Feature::BackgroundTools));
    assert!(connection.supports(Feature::Shell));
    assert!(!connection.supports(Feature::ShellInventory));
    assert!(connection.supports(Feature::SessionEditing));
    assert_eq!(
        connection.rewind_model(),
        harness_api::RewindModel::ForkCheckpoint
    );
    let policy = connection.prompt_policy();
    assert_eq!(policy.max_attachment_bytes, 32 * 1024 * 1024);
    assert!(policy.admits(harness_api::AttachmentKind::Png));
    assert!(policy.admits(harness_api::AttachmentKind::Pdf));
    assert!(policy.admits(harness_api::AttachmentKind::Wav));
    assert!(policy.admits(harness_api::AttachmentKind::Mp3));
    assert!(!policy.admits(harness_api::AttachmentKind::Text));
    assert!(!policy.admits(harness_api::AttachmentKind::Bmp));
    drop(connection);
    server.join().expect("server thread");
}

fn socket_env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    use std::collections::HashMap;
    let map: HashMap<String, String> = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    move |name| map.get(name).cloned()
}

#[test]
fn default_socket_prefers_an_existing_runtime_dir() {
    let get = socket_env(&[("XDG_RUNTIME_DIR", "/run/user/1000")]);
    let always_dir = |_: &Path| true;
    let path = default_socket_path_from(&get, Some(Path::new("/home/u")), always_dir)
        .expect("short socket path");
    assert_eq!(
        path,
        PathBuf::from("/run/user/1000/amaretto/amaretto-daemon.sock")
    );
}

#[test]
fn default_socket_falls_back_to_state_run_dir() {
    let home = Path::new("/home/u");
    let never_dir = |_: &Path| false;
    let unset = socket_env(&[]);
    let path = default_socket_path_from(&unset, Some(home), never_dir).expect("short socket path");
    assert_eq!(
        path,
        PathBuf::from("/home/u/.local/state/amaretto/run/amaretto-daemon.sock")
    );
    let not_a_dir = socket_env(&[("XDG_RUNTIME_DIR", "/definitely/not/a/dir")]);
    let path =
        default_socket_path_from(&not_a_dir, Some(home), never_dir).expect("short socket path");
    assert_eq!(
        path,
        PathBuf::from("/home/u/.local/state/amaretto/run/amaretto-daemon.sock")
    );
}

#[test]
fn default_socket_ignores_a_relative_state_home() {
    let home = Path::new("/home/u");
    let never_dir = |_: &Path| false;
    let relative = socket_env(&[("XDG_STATE_HOME", "relative/state")]);
    let path =
        default_socket_path_from(&relative, Some(home), never_dir).expect("short socket path");
    assert_eq!(
        path,
        PathBuf::from("/home/u/.local/state/amaretto/run/amaretto-daemon.sock"),
        "a relative XDG_STATE_HOME is ignored, like the proto crate"
    );
    let absolute = socket_env(&[("XDG_STATE_HOME", "/xdg/state")]);
    let path =
        default_socket_path_from(&absolute, Some(home), never_dir).expect("short socket path");
    assert_eq!(
        path,
        PathBuf::from("/xdg/state/amaretto/run/amaretto-daemon.sock")
    );
}

#[test]
fn default_socket_rejects_a_path_that_is_too_long() {
    let long = format!("/{}", "x".repeat(120));
    let get = socket_env(&[("XDG_RUNTIME_DIR", long.as_str())]);
    let always_dir = |_: &Path| true;
    let error = default_socket_path_from(&get, Some(Path::new("/home/u")), always_dir)
        .expect_err("an overlong socket path must be refused, not truncated");
    match error {
        SocketPathError::SocketPathTooLong { path, len } => {
            assert!(len >= 100, "len was {len}");
            assert_eq!(path.as_os_str().len(), len, "the path was not truncated");
        }
        other => panic!("unexpected error variant: {other:?}"),
    }
}

#[tokio::test]
async fn a_missing_socket_is_a_transport_error_naming_the_socket() {
    let socket = temp_socket("missing");
    // Best-effort cleanup; the file may already be gone.
    drop(std::fs::remove_file(&socket));
    let connector = AmarettoConnector::new(socket.clone());
    let error = connector
        .connect(ServerId::new(), ConnectionEpoch::default())
        .err()
        .expect("connect must fail");
    assert_eq!(error.kind, ErrorKind::Transport, "error: {error:?}");
    assert!(
        error.message.contains("could not dial amaretto socket")
            && error.message.contains(&socket.display().to_string()),
        "the dial error must name the socket it tried: {error:?}"
    );
}

#[tokio::test]
async fn a_protocol_mismatch_is_incompatible_and_names_the_socket() {
    use amaretto_proto::codec::Envelope;

    let socket = temp_socket("protocol-mismatch");
    // Best-effort cleanup; the file may already be gone.
    drop(std::fs::remove_file(&socket));
    let listener = std::os::unix::net::UnixListener::bind(&socket).expect("bind");
    let server_socket = socket.clone();
    let server = std::thread::spawn(move || {
        use std::io::Read as _;
        let (mut stream, _) = listener.accept().expect("accept");
        let _hello = amaretto_proto::codec::read_frame_blocking(&mut stream)
            .expect("read hello")
            .expect("one frame");
        let reply = Envelope::reply_ok(
            1,
            serde_json::json!({
                "protocol": 999,
                "daemon": "amaretto-daemon/future",
            }),
        );
        amaretto_proto::codec::write_frame_blocking(&mut stream, &reply).expect("reply");
        let mut byte = [0u8; 1];
        // Hold the connection open until the client hangs up; the bytes read do not matter.
        drop(stream.read(&mut byte));
        // Best-effort cleanup; the file may already be gone.
        drop(std::fs::remove_file(&server_socket));
    });
    let connector = AmarettoConnector::new(socket.clone());
    let connection = connector
        .connect(ServerId::new(), ConnectionEpoch::default())
        .expect("connect dials; the hello runs async");
    let error = connection
        .info()
        .await
        .expect_err("a protocol mismatch must fail the hello");
    assert_eq!(error.kind, ErrorKind::Incompatible, "error: {error:?}");
    assert!(
        error.message.contains("999") && error.message.contains(&socket.display().to_string()),
        "the mismatch must carry the daemon protocol and the socket: {error:?}"
    );
    drop(connection);
    server.join().expect("server thread");
}

#[test]
fn probe_reports_the_running_daemon_and_refuses_a_missing_socket() {
    use amaretto_proto::codec::Envelope;

    let socket = temp_socket("probe");
    drop(std::fs::remove_file(&socket));
    let listener = std::os::unix::net::UnixListener::bind(&socket).expect("bind");
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        let hello = amaretto_proto::codec::read_frame_blocking(&mut stream)
            .expect("read hello")
            .expect("one frame");
        assert_eq!(hello.t, amaretto_proto::client::HELLO);
        let reply = Envelope::reply_ok(
            1,
            serde_json::json!({
                "protocol": amaretto_proto::PROTOCOL_VERSION,
                "daemon": "amaretto-daemon/9.9.9",
            }),
        );
        amaretto_proto::codec::write_frame_blocking(&mut stream, &reply).expect("reply");
    });
    let probe = probe_daemon(&socket).expect("a live daemon answers the probe");
    assert_eq!(probe.daemon(), "amaretto-daemon/9.9.9");
    assert_eq!(probe.socket(), socket.as_path());
    server.join().expect("server thread");
    drop(std::fs::remove_file(&socket));

    let missing = temp_socket("probe-missing");
    drop(std::fs::remove_file(&missing));
    let error = probe_daemon(&missing).expect_err("no socket, no daemon");
    assert_eq!(error.kind, ErrorKind::Transport);
    assert!(
        error.message.contains("no daemon socket at"),
        "{}",
        error.message
    );
}
