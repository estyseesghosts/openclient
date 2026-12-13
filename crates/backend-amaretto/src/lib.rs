//! The Amaretto implementation of the harness contract.
//!
//! Connecting dials the Amaretto daemon Unix socket and completes the
//! hello handshake from the shared proto crate. The post-hello stream
//! then belongs to the transport (see `transport`), and the
//! connection speaks sessions, history, prompts, interactions and
//! catalogs over it. Nothing here starts a daemon: it only ever
//! attaches to the socket in the profile.

mod catalog;
mod connection;
mod conversation;
mod interactions;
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

/// How long the hello handshake may block in connect.
#[cfg(unix)]
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Why the hello handshake failed, before it becomes a BackendError.
#[derive(Debug, thiserror::Error)]
enum HandshakeError {
    /// The socket could not be dialled or the reply could not be read.
    #[error("amaretto handshake failed: {0}")]
    Transport(String),
    /// The daemon answered outside the hello contract.
    #[error("amaretto handshake failed: {0}")]
    Decode(String),
}

impl HandshakeError {
    fn into_backend(self) -> BackendError {
        match self {
            Self::Transport(message) => BackendError::new(ErrorKind::Transport, message),
            Self::Decode(message) => BackendError::decode(message),
        }
    }
}

/// Builds Amaretto connections for one daemon socket.
#[derive(Clone, Debug)]
pub struct AmarettoConnector {
    socket: PathBuf,
}

impl AmarettoConnector {
    /// Attaches to the daemon listening on socket. Building the connector
    /// dials nothing; connect performs the handshake.
    #[must_use]
    pub fn new(socket: impl Into<PathBuf>) -> Self {
        Self {
            socket: socket.into(),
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
            handshake(&self.socket)
                .map_err(HandshakeError::into_backend)
                .map(|hello| {
                    Arc::new(AmarettoConnection::new(
                        server,
                        epoch,
                        hello.daemon,
                        hello.stream,
                    )) as Arc<dyn harness_api::Connection>
                })
        }
    }
}

/// The daemon description and protocol the hello reply carried.
#[cfg(unix)]
struct Hello {
    daemon: String,
    stream: tokio::net::UnixStream,
}

/// Dials socket, sends the hello request and reads its reply.
#[cfg(unix)]
fn handshake(socket: &Path) -> Result<Hello, HandshakeError> {
    use amaretto_proto::client::HelloReq;
    use amaretto_proto::client::HelloRes;
    use amaretto_proto::codec::Envelope;

    let mut stream = std::os::unix::net::UnixStream::connect(socket).map_err(|error| {
        HandshakeError::Transport(format!("could not dial amaretto socket: {error}"))
    })?;
    stream
        .set_read_timeout(Some(HANDSHAKE_TIMEOUT))
        .map_err(|error| HandshakeError::Transport(error.to_string()))?;
    stream
        .set_write_timeout(Some(HANDSHAKE_TIMEOUT))
        .map_err(|error| HandshakeError::Transport(error.to_string()))?;
    let body = serde_json::to_value(HelloReq {
        protocol: amaretto_proto::PROTOCOL_VERSION,
        client: "openclient".to_owned(),
    })
    .map_err(|error| HandshakeError::Decode(error.to_string()))?;
    let hello = Envelope::request(amaretto_proto::client::HELLO, 1, None, body);
    amaretto_proto::codec::write_frame_blocking(&mut stream, &hello)
        .map_err(|error| HandshakeError::Transport(error.to_string()))?;
    let reply = amaretto_proto::codec::read_frame_blocking(&mut stream)
        .map_err(|error| HandshakeError::Transport(error.to_string()))?
        .ok_or_else(|| {
            HandshakeError::Transport("amaretto closed the connection during hello".to_owned())
        })?;
    if reply.t != "reply" || reply.id != Some(1) {
        return Err(HandshakeError::Decode(
            "amaretto answered hello with an unexpected frame".to_owned(),
        ));
    }
    if reply.body.get("ok").and_then(serde_json::Value::as_bool) != Some(true) {
        return Err(HandshakeError::Decode(
            "amaretto refused the hello handshake".to_owned(),
        ));
    }
    let result = reply.body.get("result").cloned().ok_or_else(|| {
        HandshakeError::Decode("amaretto hello reply carried no result".to_owned())
    })?;
    let hello: HelloRes = serde_json::from_value(result).map_err(|error| {
        HandshakeError::Decode(format!("invalid amaretto hello reply: {error}"))
    })?;
    if hello.protocol != amaretto_proto::PROTOCOL_VERSION {
        return Err(HandshakeError::Decode(format!(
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
        assert!(connection.supports(Feature::Commands));
        assert!(connection.supports(Feature::Interactions));
        assert!(!connection.supports(Feature::Agents));
        assert!(connection.supports(Feature::Fork));
        assert!(connection.supports(Feature::Compaction));
        assert!(!connection.supports(Feature::Diff));
        assert!(!connection.supports(Feature::Rewind));
        assert!(!connection.supports(Feature::Jobs));
        let policy = connection.prompt_policy();
        assert_eq!(policy.max_attachment_bytes, 32 * 1024 * 1024);
        assert!(policy.admits(harness_api::AttachmentKind::Png));
        assert!(policy.admits(harness_api::AttachmentKind::Pdf));
        assert!(!policy.admits(harness_api::AttachmentKind::Text));
        assert!(!policy.admits(harness_api::AttachmentKind::Bmp));
        drop(connection);
        server.join().expect("server thread");
    }

    #[tokio::test]
    async fn a_missing_socket_is_a_transport_error() {
        let connector = AmarettoConnector::new(temp_socket("missing"));
        let error = connector
            .connect(ServerId::new(), ConnectionEpoch::default())
            .err()
            .expect("connect must fail");
        assert_eq!(error.kind, ErrorKind::Transport);
    }
}
