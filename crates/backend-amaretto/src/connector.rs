use crate::connection;
use crate::connection::AmarettoConnection;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use harness_api::BackendError;
use harness_api::Connector;
use harness_api::ErrorKind;
use identity::ConnectionEpoch;
use identity::ServerId;

/// Why the default daemon socket path could not be resolved.
pub type SocketPathError = amaretto_proto::paths::PathError;

/// The default Amaretto daemon socket path, resolved by the proto crate.
///
/// Resolving the path starts nothing. A path of 100 bytes or longer is an
/// error, never a truncation.
///
/// # Errors
///
/// Returns [`SocketPathError`] when the resolved socket path is 100 bytes or
/// longer.
pub fn default_socket_path() -> Result<PathBuf, SocketPathError> {
    amaretto_proto::paths::socket_path()
}

/// What a running daemon said about itself in one hello exchange.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DaemonProbe {
    socket: PathBuf,
    daemon: String,
}

impl DaemonProbe {
    /// The socket that answered.
    #[must_use]
    pub fn socket(&self) -> &Path {
        &self.socket
    }

    /// The daemon description, `amaretto-daemon/<version>`.
    #[must_use]
    pub fn daemon(&self) -> &str {
        &self.daemon
    }
}

/// Asks whether a daemon is listening on `socket` and what it is, with one
/// hello exchange. Starts nothing and keeps no connection.
///
/// A missing socket is a transport error naming the path. A daemon that
/// answers with another protocol is an incompatible error. Blocks for at most
/// the handshake timeout, so call it off the UI thread.
///
/// # Errors
///
/// Returns [`ErrorKind::Transport`] when no daemon accepts on the socket, and
/// [`ErrorKind::Incompatible`] when the answer is not the pinned protocol.
#[cfg(unix)]
pub fn probe_daemon(socket: &Path) -> Result<DaemonProbe, BackendError> {
    if !socket.exists() {
        return Err(BackendError::new(
            ErrorKind::Transport,
            format!("no daemon socket at {}", socket.display()),
        ));
    }
    match hello_exchange_blocking(socket) {
        Ok((daemon, _stream)) => Ok(DaemonProbe {
            socket: socket.to_path_buf(),
            daemon,
        }),
        Err(error) => Err(error_at_socket(error.into_backend(), socket)),
    }
}

/// Probing needs a Unix socket; other platforms cannot reach a daemon.
#[cfg(not(unix))]
pub fn probe_daemon(socket: &Path) -> Result<DaemonProbe, BackendError> {
    drop(socket);
    Err(BackendError::new(
        ErrorKind::Incompatible,
        "amaretto sockets are only available on Unix platforms",
    ))
}
/// The state directory part of [`default_socket_path_from`].
#[cfg(test)]
pub(crate) fn state_dir_from(get: &dyn Fn(&str) -> Option<String>, home: Option<&Path>) -> PathBuf {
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
pub(crate) fn default_socket_path_from(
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
pub(crate) const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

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
pub(crate) fn error_at_socket(error: BackendError, socket: &Path) -> BackendError {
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
pub(crate) fn incompatible(message: String) -> BackendError {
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
    /// A daemon that comes back is on this machine, and trying costs one
    /// failed `connect`.
    fn longest_reconnect_wait(&self) -> std::time::Duration {
        std::time::Duration::from_secs(2)
    }

    fn connect(
        &self,
        server: ServerId,
        epoch: ConnectionEpoch,
    ) -> Result<Arc<dyn harness_api::Connection>, BackendError> {
        #[cfg(not(unix))]
        {
            drop(&self.socket);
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

/// Validates one hello reply frame and returns the daemon
/// description. Shared by the async and blocking handshakes so
/// protocol validation cannot drift between the two copies;
/// only the I/O and timeout mechanics differ.
#[cfg(unix)]
pub(crate) fn validate_hello_reply(
    reply: &amaretto_proto::codec::Envelope,
) -> Result<String, BackendError> {
    use amaretto_proto::client::HelloRes;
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
    Ok(hello.daemon)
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
        validate_hello_reply(&reply)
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
/// Known exposure: socket timeouts are per-syscall, so a daemon
/// dripping one byte every few seconds can hold this blocking
/// handshake past HANDSHAKE_TIMEOUT (the async path bounds the
/// whole exchange). The reply validation itself is shared.
#[cfg(unix)]
pub(crate) fn handshake(socket: &Path) -> Result<Hello, HandshakeError> {
    let (daemon, stream) = hello_exchange_blocking(socket)?;
    stream
        .set_nonblocking(true)
        .map_err(|error| HandshakeError::Transport(error.to_string()))?;
    let stream = tokio::net::UnixStream::from_std(stream)
        .map_err(|error| HandshakeError::Transport(error.to_string()))?;
    Ok(Hello { daemon, stream })
}

/// The blocking hello exchange without any tokio stream, so it runs with no
/// runtime at all. Returns the daemon description and the still-blocking
/// stream. Shared by [`handshake`] and [`probe_daemon`].
#[cfg(unix)]
fn hello_exchange_blocking(
    socket: &Path,
) -> Result<(String, std::os::unix::net::UnixStream), HandshakeError> {
    use amaretto_proto::client::HelloReq;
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
    // Shared validation (see validate_hello_reply); map its
    // BackendError back onto the blocking path's error type.
    let daemon = validate_hello_reply(&reply).map_err(|error| {
        if error.kind == ErrorKind::Incompatible {
            HandshakeError::Incompatible(error.message)
        } else {
            HandshakeError::Transport(error.message)
        }
    })?;
    Ok((daemon, stream))
}
