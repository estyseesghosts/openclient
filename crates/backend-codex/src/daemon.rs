//! Reaching a Codex daemon that is already running.
//!
//! Each message on the daemon's control socket is one WebSocket text frame. This turns those
//! frames into the lines the request channel reads. It starts and stops no
//! daemon.

use futures_util::SinkExt;
use futures_util::StreamExt;
use harness_api::BackendError;
use harness_api::ErrorKind;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;
use tokio::io::BufReader;
use tokio::io::DuplexStream;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message;

/// Same bound as a line from a child's standard output.
const MAX_MESSAGE_BYTES: usize = 32 * 1024 * 1024;
const BUFFER_BYTES: usize = 64 * 1024;

fn not_running() -> BackendError {
    BackendError::new(ErrorKind::Transport, "no running Codex daemon answered")
}

/// Upgrades the socket streams and returns line-based halves for them.
pub(crate) async fn bridge(
    from_daemon: impl AsyncRead + Unpin + Send + 'static,
    to_daemon: impl AsyncWrite + Unpin + Send + 'static,
) -> Result<(DuplexStream, DuplexStream), BackendError> {
    let config = WebSocketConfig::default()
        .max_message_size(Some(MAX_MESSAGE_BYTES))
        .max_frame_size(Some(MAX_MESSAGE_BYTES));
    let (socket, _) = tokio_tungstenite::client_async_with_config(
        "ws://localhost/",
        tokio::io::join(from_daemon, to_daemon),
        Some(config),
    )
    .await
    .map_err(|_| not_running())?;
    let (mut sink, mut stream) = socket.split();
    let (reader, mut incoming) = tokio::io::duplex(BUFFER_BYTES);
    let (writer, outgoing) = tokio::io::duplex(BUFFER_BYTES);
    // Either task ending closes its stream, which the request channel reports.
    tokio::spawn(async move {
        while let Some(Ok(message)) = stream.next().await {
            let Message::Text(text) = message else {
                continue;
            };
            // JSON allows newlines only as insignificant space.
            let line = text.as_str().replace(['\r', '\n'], " ") + "\n";
            if incoming.write_all(line.as_bytes()).await.is_err() {
                break;
            }
        }
    });
    tokio::spawn(async move {
        let mut lines = BufReader::new(outgoing).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if sink.send(Message::text(line)).await.is_err() {
                break;
            }
        }
        // The peer may already have closed its end; a failed close is not an error here.
        drop(sink.close().await);
    });
    Ok((reader, writer))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn frames_become_lines_in_both_directions() {
        let (client, server) = tokio::io::duplex(BUFFER_BYTES);
        let daemon = tokio::spawn(async move {
            let mut socket = tokio_tungstenite::accept_async(server).await.unwrap();
            let request = socket.next().await.unwrap().unwrap();
            assert_eq!(request.to_text().unwrap(), "{\"id\":1}");
            socket
                .send(Message::text("{\"id\":1,\n\"result\":2}"))
                .await
                .unwrap();
        });
        let (from, to) = tokio::io::split(client);
        let (reader, mut writer) = bridge(from, to).await.unwrap();
        writer.write_all(b"{\"id\":1}\n").await.unwrap();
        let line = BufReader::new(reader).lines().next_line().await.unwrap();
        assert_eq!(line.as_deref(), Some("{\"id\":1, \"result\":2}"));
        daemon.await.unwrap();
    }

    #[tokio::test]
    async fn a_closed_socket_is_reported_as_offline() {
        let result = bridge(tokio::io::empty(), tokio::io::sink()).await;
        assert_eq!(result.unwrap_err().kind, ErrorKind::Transport);
    }
}
