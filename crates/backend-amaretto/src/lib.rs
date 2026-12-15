//! The Amaretto implementation of the harness contract.
//!
//! Connecting dials the Amaretto daemon Unix socket. With a Tokio
//! runtime present, the hello handshake from the shared proto crate
//! runs as a spawned task and the connection awaits it on first use,
//! so a caller on a current-thread runtime never blocks its only
//! thread while an in-process daemon needs it; with no runtime,
//! connect completes the handshake blocking, as it always has. The
//! post-hello stream
//! then belongs to the transport (see `transport`), and the
//! connection speaks sessions, history, prompts, interactions and
//! catalogs over it. Nothing here starts a daemon: it only ever
//! attaches to the socket in the profile.

mod catalog;
mod connection;
mod conversation;
mod interactions;
mod operations;
mod transport;

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use harness_api::BackendError;
use harness_api::Connector;
use harness_api::ErrorKind;
use identity::ConnectionEpoch;
use identity::ServerId;

pub use connection::AmarettoConnection;
pub use operations::CheckpointInfo;
pub use operations::RewindOutcome;

/// Why the default daemon socket path could not be resolved.
pub type SocketPathError = amaretto_proto::paths::PathError;

/// The default Amaretto daemon socket path, resolved by the proto crate.
///
/// Resolving the path starts nothing. A path of 100 bytes or longer is an
/// error, never a truncation.
pub fn default_socket_path() -> Result<PathBuf, SocketPathError> {
    amaretto_proto::paths::socket_path()
}

/// The state directory part of [`default_socket_path_from`].
#[cfg(test)]
fn state_dir_from(get: &dyn Fn(&str) -> Option<String>, home: Option<&Path>) -> PathBuf {
    if let Some(value) = get("XDG_STATE_HOME") {
        let path = PathBuf::from(value);
        if path.is_absolute() {
            return path.join("amaretto");
        }
    }
    match home {
        Some(home) => home.join(".local/state").join("amaretto"),
        None => PathBuf::from(".local/state").join("amaretto"),
    }
}

/// Injectable mirror of the proto crate's socket path resolution.
///
/// This replicates `socket_path_from` in
/// `amaretto/crates/proto/src/paths.rs` exactly, so the rules can be tested
/// against a fake environment: `$XDG_RUNTIME_DIR/amaretto/amaretto-daemon.sock`
/// when `XDG_RUNTIME_DIR` is set, non-empty and a directory, else
/// `<state dir>/run/amaretto-daemon.sock`. Paths of 100 bytes or longer are
/// rejected, never truncated.
#[cfg(test)]
fn default_socket_path_from(
    get: &dyn Fn(&str) -> Option<String>,
    home: Option<&Path>,
    is_dir: fn(&Path) -> bool,
) -> Result<PathBuf, SocketPathError> {
    let path = match get("XDG_RUNTIME_DIR") {
        Some(runtime) if is_dir(Path::new(&runtime)) => PathBuf::from(runtime)
            .join("amaretto")
            .join("amaretto-daemon.sock"),
        _ => state_dir_from(get, home)
            .join("run")
            .join("amaretto-daemon.sock"),
    };
    let len = path.as_os_str().len();
    if len >= 100 {
        return Err(SocketPathError::SocketPathTooLong { path, len });
    }
    Ok(path)
}

/// How long one hello exchange may take. Caps the async handshake
/// and the reconnect dial, and sets the socket timeouts on the
/// blocking fallback used only when no runtime is present.
#[cfg(unix)]
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Why the hello handshake failed, before it becomes a BackendError.
#[derive(Debug, thiserror::Error)]
pub(crate) enum HandshakeError {
    /// The socket could not be dialled or the reply could not be read.
    #[error("amaretto handshake failed: {0}")]
    Transport(String),
    /// The daemon answered the hello but does not speak the protocol
    /// this build speaks. Redialling the same handshake cannot change
    /// that answer, so callers classify it as terminal.
    #[error("amaretto handshake failed: {0}")]
    Incompatible(String),
}

impl HandshakeError {
    pub(crate) fn into_backend(self) -> BackendError {
        match self {
            Self::Transport(message) => BackendError::new(ErrorKind::Transport, message),
            Self::Incompatible(message) => BackendError::new(ErrorKind::Incompatible, message),
        }
    }
}

/// Names the dialled socket in a handshake failure that does not
/// already carry it, so a stale saved profile is diagnosable from
/// the status text alone.
#[cfg(unix)]
fn error_at_socket(error: BackendError, socket: &Path) -> BackendError {
    let path = socket.display().to_string();
    if error.message.contains(&path) {
        return error;
    }
    BackendError {
        message: format!("{} (socket: {path})", error.message),
        ..error
    }
}

/// A hello answer outside the pinned protocol: terminal, because
/// redialling the same daemon socket yields the same answer.
#[cfg(unix)]
fn incompatible(message: String) -> BackendError {
    BackendError::new(ErrorKind::Incompatible, message)
}

/// Builds Amaretto connections for one daemon socket.
///
/// The connector owns the deferred creation-agent choices (see
/// `connection::DeferredAgents`) and shares them with every
/// connection it builds, so a choice made at creation survives
/// the supervisor reconnecting with a fresh connection from
/// this same connector. Cloning the connector shares the same
/// choices; building a new connector (a process restart)
/// starts empty.
#[derive(Clone, Debug)]
pub struct AmarettoConnector {
    socket: PathBuf,
    deferred_agents: std::sync::Arc<connection::DeferredAgents>,
}

impl AmarettoConnector {
    /// Attaches to the daemon listening on socket. Building the connector
    /// dials nothing; connect dials the socket, and on a Tokio runtime
    /// the hello handshake completes async on first use instead of
    /// inside connect.
    #[must_use]
    pub fn new(socket: impl Into<PathBuf>) -> Self {
        Self {
            socket: socket.into(),
            deferred_agents: std::sync::Arc::new(connection::DeferredAgents::new()),
        }
    }

    /// The socket this connector dials.
    #[must_use]
    pub fn socket(&self) -> &Path {
        &self.socket
    }
}

impl Connector for AmarettoConnector {
    fn connect(
        &self,
        server: ServerId,
        epoch: ConnectionEpoch,
    ) -> Result<Arc<dyn harness_api::Connection>, BackendError> {
        #[cfg(not(unix))]
        {
            let _ = &self.socket;
            Err(BackendError::new(
                ErrorKind::Incompatible,
                "amaretto sockets are only available on Unix platforms",
            ))
        }
        #[cfg(unix)]
        {
            if tokio::runtime::Handle::try_current().is_ok() {
                // Dial synchronously so a missing socket still fails
                // here, but run the hello exchange as a task. A
                // caller on a current-thread runtime must never
                // block its only thread on socket I/O while an
                // in-process daemon needs that thread to answer.
                // The connection awaits the outcome on first use.
                let std_stream =
                    std::os::unix::net::UnixStream::connect(&self.socket).map_err(|error| {
                        BackendError::new(
                            ErrorKind::Transport,
                            format!(
                                "could not dial amaretto socket {}: {error}",
                                self.socket.display()
                            ),
                        )
                    })?;
                std_stream
                    .set_nonblocking(true)
                    .map_err(|error| BackendError::new(ErrorKind::Transport, error.to_string()))?;
                let stream = tokio::net::UnixStream::from_std(std_stream)
                    .map_err(|error| BackendError::new(ErrorKind::Transport, error.to_string()))?;
                let pending = Arc::new(connection::PendingHello::new());
                let task_pending = Arc::clone(&pending);
                let task_socket = self.socket.clone();
                tokio::spawn(async move {
                    let result = handshake_on_stream(stream, &task_socket).await;
                    task_pending.complete(result);
                });
                return Ok(Arc::new(AmarettoConnection::new_lazy(
                    server,
                    epoch,
                    pending,
                    Some(self.socket.clone()),
                    std::sync::Arc::clone(&self.deferred_agents),
                )) as Arc<dyn harness_api::Connection>);
            }
            handshake(&self.socket)
                .map_err(|error| error_at_socket(error.into_backend(), &self.socket))
                .map(|hello| {
                    Arc::new(AmarettoConnection::new(
                        server,
                        epoch,
                        hello.daemon,
                        hello.stream,
                        Some(self.socket.clone()),
                        std::sync::Arc::clone(&self.deferred_agents),
                    )) as Arc<dyn harness_api::Connection>
                })
        }
    }
}

/// The daemon description and protocol the hello reply carried.
#[cfg(unix)]
pub(crate) struct Hello {
    pub(crate) daemon: String,
    pub(crate) stream: tokio::net::UnixStream,
}

/// Async hello exchange on an already-dialled stream: send the
/// hello request, read and validate the reply, all without
/// blocking the calling thread.
#[cfg(unix)]
pub(crate) async fn handshake_on_stream(
    mut stream: tokio::net::UnixStream,
    socket: &Path,
) -> Result<(String, tokio::net::UnixStream), BackendError> {
    use amaretto_proto::client::HelloReq;
    use amaretto_proto::client::HelloRes;
    use amaretto_proto::codec::Envelope;

    let exchange = async {
        let body = serde_json::to_value(HelloReq {
            protocol: amaretto_proto::PROTOCOL_VERSION,
            client: "openclient".to_owned(),
        })
        .map_err(|error| BackendError::decode(error.to_string()))?;
        let hello = Envelope::request(amaretto_proto::client::HELLO, 1, None, body);
        amaretto_proto::codec::write_frame(&mut stream, &hello)
            .await
            .map_err(|error| BackendError::new(ErrorKind::Transport, error.to_string()))?;
        let reply = amaretto_proto::codec::read_frame(&mut stream)
            .await
            .map_err(|error| BackendError::new(ErrorKind::Transport, error.to_string()))?
            .ok_or_else(|| {
                BackendError::new(
                    ErrorKind::Transport,
                    "amaretto closed the connection during hello",
                )
            })?;
        if reply.t != "reply" || reply.id != Some(1) {
            return Err(incompatible(
                "amaretto answered hello with an unexpected frame".to_owned(),
            ));
        }
        if reply.body.get("ok").and_then(serde_json::Value::as_bool) != Some(true) {
            return Err(incompatible(
                "amaretto refused the hello handshake".to_owned(),
            ));
        }
        let result = reply
            .body
            .get("result")
            .cloned()
            .ok_or_else(|| incompatible("amaretto hello reply carried no result".to_owned()))?;
        let hello: HelloRes = serde_json::from_value(result)
            .map_err(|error| incompatible(format!("invalid amaretto hello reply: {error}")))?;
        if hello.protocol != amaretto_proto::PROTOCOL_VERSION {
            return Err(incompatible(format!(
                "amaretto protocol {} is not supported",
                hello.protocol
            )));
        }
        Ok::<String, BackendError>(hello.daemon)
    };
    match tokio::time::timeout(HANDSHAKE_TIMEOUT, exchange).await {
        Ok(result) => result
            .map(|daemon| (daemon, stream))
            .map_err(|error| error_at_socket(error, socket)),
        Err(_) => Err(error_at_socket(
            BackendError::new(ErrorKind::Transport, "amaretto handshake timed out"),
            socket,
        )),
    }
}

/// Dials and handshakes without blocking the calling thread.
/// Used on reconnect, inside async callers.
#[cfg(unix)]
pub(crate) async fn handshake_async(
    socket: &Path,
) -> Result<(String, tokio::net::UnixStream), BackendError> {
    let stream = tokio::time::timeout(HANDSHAKE_TIMEOUT, tokio::net::UnixStream::connect(socket))
        .await
        .map_err(|_| {
            error_at_socket(
                BackendError::new(ErrorKind::Transport, "amaretto handshake timed out"),
                socket,
            )
        })?
        .map_err(|error| {
            BackendError::new(
                ErrorKind::Transport,
                format!(
                    "could not dial amaretto socket {}: {error}",
                    socket.display()
                ),
            )
        })?;
    handshake_on_stream(stream, socket).await
}
/// Dials socket, sends the hello request and reads its reply with
/// blocking std I/O. Only used when no runtime is present to run
/// the async exchange; async callers must not block on this.
#[cfg(unix)]
fn handshake(socket: &Path) -> Result<Hello, HandshakeError> {
    use amaretto_proto::client::HelloReq;
    use amaretto_proto::client::HelloRes;
    use amaretto_proto::codec::Envelope;

    let mut stream = std::os::unix::net::UnixStream::connect(socket).map_err(|error| {
        HandshakeError::Transport(format!(
            "could not dial amaretto socket {}: {error}",
            socket.display()
        ))
    })?;
    stream
        .set_read_timeout(Some(HANDSHAKE_TIMEOUT))
        .map_err(|error| HandshakeError::Transport(error.to_string()))?;
    stream
        .set_write_timeout(Some(HANDSHAKE_TIMEOUT))
        .map_err(|error| HandshakeError::Transport(error.to_string()))?;
    // Serialising our own hello request cannot refuse the wire
    // shape in practice; if it somehow did, the dial retries like
    // any other transport failure rather than parking.
    let body = serde_json::to_value(HelloReq {
        protocol: amaretto_proto::PROTOCOL_VERSION,
        client: "openclient".to_owned(),
    })
    .map_err(|error| HandshakeError::Transport(error.to_string()))?;
    let hello = Envelope::request(amaretto_proto::client::HELLO, 1, None, body);
    amaretto_proto::codec::write_frame_blocking(&mut stream, &hello)
        .map_err(|error| HandshakeError::Transport(error.to_string()))?;
    let reply = amaretto_proto::codec::read_frame_blocking(&mut stream)
        .map_err(|error| HandshakeError::Transport(error.to_string()))?
        .ok_or_else(|| {
            HandshakeError::Transport("amaretto closed the connection during hello".to_owned())
        })?;
    if reply.t != "reply" || reply.id != Some(1) {
        return Err(HandshakeError::Incompatible(
            "amaretto answered hello with an unexpected frame".to_owned(),
        ));
    }
    if reply.body.get("ok").and_then(serde_json::Value::as_bool) != Some(true) {
        return Err(HandshakeError::Incompatible(
            "amaretto refused the hello handshake".to_owned(),
        ));
    }
    let result = reply.body.get("result").cloned().ok_or_else(|| {
        HandshakeError::Incompatible("amaretto hello reply carried no result".to_owned())
    })?;
    let hello: HelloRes = serde_json::from_value(result).map_err(|error| {
        HandshakeError::Incompatible(format!("invalid amaretto hello reply: {error}"))
    })?;
    if hello.protocol != amaretto_proto::PROTOCOL_VERSION {
        return Err(HandshakeError::Incompatible(format!(
            "amaretto protocol {} is not supported",
            hello.protocol
        )));
    }
    stream
        .set_nonblocking(true)
        .map_err(|error| HandshakeError::Transport(error.to_string()))?;
    let stream = tokio::net::UnixStream::from_std(stream)
        .map_err(|error| HandshakeError::Transport(error.to_string()))?;
    Ok(Hello {
        daemon: hello.daemon,
        stream,
    })
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use harness_api::Feature;

    fn temp_socket(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("openclient-amaretto-{name}-{}", std::process::id()))
    }

    #[tokio::test]
    async fn connect_handshakes_and_info_reports_the_daemon() {
        use amaretto_proto::codec::Envelope;

        let socket = temp_socket("hello");
        let _ = std::fs::remove_file(&socket);
        let listener = std::os::unix::net::UnixListener::bind(&socket).expect("bind");
        let server_socket = socket.clone();
        let server = std::thread::spawn(move || {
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
            use std::io::Read as _;
            let _ = stream.read(&mut byte);
            let _ = std::fs::remove_file(&server_socket);
        });
        let connector = AmarettoConnector::new(socket);
        let server_id = ServerId::new();
        let connection = connector
            .connect(server_id, ConnectionEpoch::default())
            .expect("connect");
        let info = connection.info().await.expect("info");
        assert_eq!(info.version, "amaretto-daemon/test");
        assert!(connection.supports(Feature::Models));
        assert!(
            !connection.supports(Feature::Commands),
            "no core has pushed a command list yet"
        );
        assert!(connection.supports(Feature::Interactions));
        assert!(connection.supports(Feature::Agents));
        assert!(connection.supports(Feature::AgentSelection));
        assert!(connection.supports(Feature::Mcp));
        assert!(connection.supports(Feature::Inbox));
        assert!(connection.supports(Feature::Goals));
        assert!(connection.supports(Feature::FileSearch));
        assert!(connection.supports(Feature::ModelSelection));
        assert!(!connection.supports(Feature::UsageLimits));
        assert!(connection.supports(Feature::Fork));
        assert!(connection.supports(Feature::Compaction));
        assert!(connection.supports(Feature::Diff));
        assert!(connection.supports(Feature::Rewind));
        assert!(connection.supports(Feature::Jobs));
        assert!(connection.supports(Feature::BackgroundTools));
        assert!(connection.supports(Feature::Shell));
        assert!(connection.supports(Feature::SessionEditing));
        assert_eq!(
            connection.rewind_model(),
            harness_api::RewindModel::ForkCheckpoint
        );
        let policy = connection.prompt_policy();
        assert_eq!(policy.max_attachment_bytes, 32 * 1024 * 1024);
        assert!(policy.admits(harness_api::AttachmentKind::Png));
        assert!(policy.admits(harness_api::AttachmentKind::Pdf));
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
        let path =
            default_socket_path_from(&unset, Some(home), never_dir).expect("short socket path");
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
        let _ = std::fs::remove_file(&socket);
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
        let _ = std::fs::remove_file(&socket);
        let listener = std::os::unix::net::UnixListener::bind(&socket).expect("bind");
        let server_socket = socket.clone();
        let server = std::thread::spawn(move || {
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
            use std::io::Read as _;
            let _ = stream.read(&mut byte);
            let _ = std::fs::remove_file(&server_socket);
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
}
