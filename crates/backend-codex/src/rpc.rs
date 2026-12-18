//! Newline-delimited request, response and notification handling.
//!
//! One task writes and one task reads. The reader never waits for anything but
//! its input: incoming requests and notifications go to a synchronous
//! [`Handler`], which keeps wire order and cannot block on a person. Every
//! request resolves exactly once, and a failure after the bytes were queued
//! never claims the server did nothing.

use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use harness_api::BackendError;
use harness_api::ErrorKind;
use serde_json::json;
use serde_json::Value;
use tokio::io::AsyncBufRead;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

/// How long the reader may go without bytes before the stream is
/// treated as ended. No cadence is documented for Codex notifications
/// in this repository, so 90s is a chosen bound: a process that holds
/// its stream open but stops producing is closed through the same
/// path as a process that exits, so reconnect machinery takes over
/// instead of the pump blocking forever. Any byte resets the budget;
/// pending callers already carry their own per-call budgets on top.
pub(crate) const STREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(90);

/// Largest accepted incoming line.
const MAX_LINE_BYTES: usize = 32 * 1024 * 1024;
/// Largest outgoing line, which bounds inline attachments.
const MAX_REQUEST_BYTES: usize = 24 * 1024 * 1024;
const MAX_PENDING: usize = 128;
const WRITE_QUEUE: usize = 128;

/// Receives everything the server sends that is not an answer.
pub(crate) trait Handler: Send + Sync + 'static {
    /// One notification, in wire order.
    fn notification(&self, method: &str, params: Value);
    /// One server request. A returned value is written back as the whole
    /// response body; `None` leaves the request open for a later reply.
    fn request(&self, id: Value, method: &str, params: Value) -> Option<Result<Value, Value>>;
    /// The stream ended. No further call follows.
    fn closed(&self, reason: &str);
}

type Reply = oneshot::Sender<Result<Value, BackendError>>;

#[derive(Default)]
struct Pending {
    waiting: HashMap<u64, Reply>,
    closed: bool,
}

/// The caller side of one connection.
#[derive(Clone)]
pub(crate) struct Rpc {
    pending: Arc<Mutex<Pending>>,
    writer: mpsc::Sender<Vec<u8>>,
    next: Arc<AtomicU64>,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    // No code panics while holding these locks, and the data stays coherent
    // between statements, so a poisoned lock is still usable.
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn closed_error() -> BackendError {
    BackendError::new(ErrorKind::Transport, "the Codex process closed its stream")
}

fn line(message: &Value) -> Vec<u8> {
    let mut bytes = message.to_string().into_bytes();
    bytes.push(b'\n');
    bytes
}

impl Rpc {
    /// Starts the writer and reader tasks. They end when the stream ends or
    /// every clone of the returned value is dropped.
    pub(crate) fn start(
        reader: impl AsyncBufRead + Unpin + Send + 'static,
        writer: impl AsyncWrite + Unpin + Send + 'static,
        handler: Arc<dyn Handler>,
    ) -> Self {
        Self::start_with_idle_timeout(reader, writer, handler, STREAM_IDLE_TIMEOUT)
    }

    /// Like [`Self::start`], with an explicit bound on how long the
    /// reader waits for bytes. Expiry ends the stream exactly like
    /// end-of-file: waiting callers fail as closed and the handler is
    /// told, so the reconnect path takes over.
    pub(crate) fn start_with_idle_timeout(
        reader: impl AsyncBufRead + Unpin + Send + 'static,
        writer: impl AsyncWrite + Unpin + Send + 'static,
        handler: Arc<dyn Handler>,
        idle_timeout: Duration,
    ) -> Self {
        let (sender, receiver) = mpsc::channel(WRITE_QUEUE);
        let pending = Arc::new(Mutex::new(Pending::default()));
        tokio::spawn(write_loop(writer, receiver));
        tokio::spawn(read_loop(
            reader,
            Arc::clone(&pending),
            sender.downgrade(),
            handler,
            idle_timeout,
        ));
        Self {
            pending,
            writer: sender,
            next: Arc::new(AtomicU64::new(1)),
        }
    }

    /// Sends a notification without waiting.
    pub(crate) async fn notify(&self, method: &str) -> Result<(), BackendError> {
        self.send(line(&json!({ "method": method }))).await
    }

    /// Answers a server request, echoing its identifier exactly.
    pub(crate) async fn respond(&self, id: &Value, result: Value) -> Result<(), BackendError> {
        self.send(line(&json!({ "id": id, "result": result })))
            .await
    }

    async fn send(&self, bytes: Vec<u8>) -> Result<(), BackendError> {
        self.writer.send(bytes).await.map_err(|_| closed_error())
    }

    /// One request and its answer.
    pub(crate) async fn call(
        &self,
        method: &str,
        params: Value,
        budget: Duration,
    ) -> Result<Value, BackendError> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let bytes = line(&json!({ "id": id, "method": method, "params": params }));
        if bytes.len() > MAX_REQUEST_BYTES {
            return Err(BackendError::new(
                ErrorKind::InvalidRequest,
                "the request is larger than Codex input is allowed to be",
            ));
        }
        let (sender, receiver) = oneshot::channel();
        {
            let mut pending = lock(&self.pending);
            if pending.closed {
                return Err(closed_error());
            }
            if pending.waiting.len() >= MAX_PENDING {
                return Err(BackendError::new(
                    ErrorKind::Busy,
                    "too many Codex requests are waiting",
                ));
            }
            pending.waiting.insert(id, sender);
        }
        // Removes the entry however this future ends, including cancellation.
        let _entry = Entry {
            pending: &self.pending,
            id,
        };
        self.send(bytes).await?;
        match tokio::time::timeout(budget, receiver).await {
            Ok(Ok(answer)) => answer,
            Ok(Err(_)) => Err(closed_error()),
            Err(_) => Err(BackendError::new(
                ErrorKind::Timeout,
                format!("Codex did not answer {method} in time"),
            )),
        }
    }
}

struct Entry<'a> {
    pending: &'a Mutex<Pending>,
    id: u64,
}

impl Drop for Entry<'_> {
    fn drop(&mut self) {
        lock(self.pending).waiting.remove(&self.id);
    }
}

async fn write_loop(mut writer: impl AsyncWrite + Unpin, mut queue: mpsc::Receiver<Vec<u8>>) {
    while let Some(bytes) = queue.recv().await {
        if writer.write_all(&bytes).await.is_err() || writer.flush().await.is_err() {
            break;
        }
    }
}

enum Line {
    Complete(Vec<u8>),
    /// A line over the limit; only its start is kept.
    Oversized(Vec<u8>),
}

async fn read_line(
    reader: &mut (impl AsyncBufRead + Unpin),
    limit: usize,
    idle_timeout: Duration,
) -> std::io::Result<Option<Line>> {
    let mut line = Vec::new();
    let mut oversized = false;
    loop {
        // The budget covers each individual wait for bytes, so a peer
        // that keeps producing, however slowly, is never cut off.
        let available = match tokio::time::timeout(idle_timeout, reader.fill_buf()).await {
            Ok(available) => available?,
            Err(_) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "the Codex stream went silent",
                ));
            }
        };
        if available.is_empty() {
            // A final line without its terminator is incomplete input.
            return Ok(None);
        }
        let end = available.iter().position(|byte| *byte == b'\n');
        let used = end.map_or(available.len(), |end| end + 1);
        if !oversized {
            line.extend_from_slice(&available[..end.unwrap_or(available.len())]);
            if line.len() > limit {
                oversized = true;
                line.truncate(64);
                line.shrink_to_fit();
            }
        }
        reader.consume(used);
        if end.is_some() {
            return Ok(Some(if oversized {
                Line::Oversized(line)
            } else {
                Line::Complete(line)
            }));
        }
    }
}

/// The request identifier at the start of an `{"id":N,...` response.
fn leading_id(start: &[u8]) -> Option<u64> {
    let digits = start.strip_prefix(b"{\"id\":")?;
    let end = digits.iter().position(|byte| !byte.is_ascii_digit())?;
    std::str::from_utf8(&digits[..end]).ok()?.parse().ok()
}

fn rejection(error: &Value) -> BackendError {
    let code = error.get("code").and_then(Value::as_i64);
    // These codes reject a request before it has any effect. Anything else
    // leaves admission unknown.
    let kind = match code {
        Some(-32700 | -32600 | -32602) => ErrorKind::InvalidRequest,
        Some(-32601) => ErrorKind::Incompatible,
        Some(-32001) => ErrorKind::Busy,
        _ => ErrorKind::ServerFailure,
    };
    let message: String = error
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or("Codex rejected the request")
        .chars()
        .take(500)
        .collect();
    BackendError::new(kind, message)
}

async fn read_loop(
    mut reader: impl AsyncBufRead + Unpin,
    pending: Arc<Mutex<Pending>>,
    writer: mpsc::WeakSender<Vec<u8>>,
    handler: Arc<dyn Handler>,
    idle_timeout: Duration,
) {
    let reason = loop {
        let bytes = match read_line(&mut reader, MAX_LINE_BYTES, idle_timeout).await {
            Ok(Some(Line::Complete(bytes))) => bytes,
            Ok(Some(Line::Oversized(start))) => {
                match leading_id(&start).and_then(|id| lock(&pending).waiting.remove(&id)) {
                    Some(reply) => {
                        let mut error =
                            BackendError::decode("the Codex response exceeded the size limit");
                        error.too_large = true;
                        // The receiver may already be gone; a closed channel is not an error here.
                        drop(reply.send(Err(error)));
                        continue;
                    }
                    // A lost notification or server request cannot be
                    // recovered in place.
                    None => break "Codex sent a message over the size limit",
                }
            }
            Ok(None) => break "the Codex process closed its stream",
            Err(error) if error.kind() == std::io::ErrorKind::TimedOut => {
                break "the Codex stream went silent; treating it as closed"
            }
            Err(_) => break "reading from the Codex process failed",
        };
        if bytes.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let Ok(Value::Object(mut message)) = serde_json::from_slice(&bytes) else {
            break "Codex sent a line that is not a JSON object";
        };
        let id = message.remove("id");
        let params = message.remove("params").unwrap_or(Value::Null);
        match (message.get("method").and_then(Value::as_str), id) {
            (Some(method), None) => handler.notification(method, params),
            (Some(method), Some(id)) => {
                if let Some(answer) = handler.request(id.clone(), method, params) {
                    let body = match answer {
                        Ok(result) => json!({ "id": id, "result": result }),
                        Err(error) => json!({ "id": id, "error": error }),
                    };
                    // Never wait here: a full queue means the child stopped
                    // reading, and the request then stays unanswered.
                    if let Some(writer) = writer.upgrade() {
                        // Best-effort delivery; the receiver may be gone or the channel full.
                        drop(writer.try_send(line(&body)));
                    }
                }
            }
            (None, Some(id)) => {
                // Unknown, repeated and non-integer identifiers match nothing.
                let Some(reply) = id
                    .as_u64()
                    .and_then(|id| lock(&pending).waiting.remove(&id))
                else {
                    continue;
                };
                let answer = match message.remove("error") {
                    Some(error) => Err(rejection(&error)),
                    None => Ok(message.remove("result").unwrap_or(Value::Null)),
                };
                // The receiver may already be gone; a closed channel is not an error here.
                drop(reply.send(answer));
            }
            (None, None) => break "Codex sent a message without a method or id",
        }
    };
    {
        let mut pending = lock(&pending);
        pending.closed = true;
        for (_, reply) in pending.waiting.drain() {
            // The receiver may already be gone; a closed channel is not an error here.
            drop(reply.send(Err(closed_error())));
        }
    }
    handler.closed(reason);
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::BufReader;

    #[derive(Default)]
    struct Recorder(Mutex<Vec<String>>);

    impl Handler for Recorder {
        fn notification(&self, method: &str, _params: Value) {
            lock(&self.0).push(method.to_owned());
        }
        fn request(&self, id: Value, method: &str, _params: Value) -> Option<Result<Value, Value>> {
            lock(&self.0).push(format!("{method} {id}"));
            (method == "no/such").then(|| Err(json!({ "code": -32601, "message": "no" })))
        }
        fn closed(&self, reason: &str) {
            lock(&self.0).push(reason.to_owned());
        }
    }

    const BUDGET: Duration = Duration::from_secs(5);

    type Server = (
        tokio::io::Lines<BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>>,
        tokio::io::WriteHalf<tokio::io::DuplexStream>,
    );

    fn connect(handler: Arc<Recorder>) -> (Rpc, Server) {
        connect_with_idle(handler, STREAM_IDLE_TIMEOUT)
    }

    fn connect_with_idle(handler: Arc<Recorder>, idle_timeout: Duration) -> (Rpc, Server) {
        let (client, server) = tokio::io::duplex(64);
        let (read, write) = tokio::io::split(client);
        let rpc = Rpc::start_with_idle_timeout(BufReader::new(read), write, handler, idle_timeout);
        let (read, write) = tokio::io::split(server);
        (rpc, (BufReader::new(read).lines(), write))
    }

    #[tokio::test]
    async fn interleaved_messages_resolve_each_caller_once() {
        let seen = Arc::new(Recorder::default());
        let (rpc, (mut lines, mut write)) = connect(Arc::clone(&seen));
        let first = tokio::spawn({
            let rpc = rpc.clone();
            async move { rpc.call("a", json!({}), BUDGET).await }
        });
        assert!(lines.next_line().await.unwrap().unwrap().contains("\"a\""));
        // Split writes, a string id, an int server request sharing the
        // client's number, an unknown id and a repeated answer.
        for part in [
            "{\"method\":\"n\"}\n{\"id\":1,\"method\":\"ask\"}\n{\"id\":\"s\",",
            "\"method\":\"no/such\"}\n{\"id\":99,\"result\":1}\n",
            "{\"id\":1,\"result\":7}\n{\"id\":1,\"result\":8}\n",
        ] {
            write.write_all(part.as_bytes()).await.unwrap();
        }
        assert_eq!(first.await.unwrap().unwrap(), json!(7));
        let refusal = lines.next_line().await.unwrap().unwrap();
        assert!(refusal.contains("\"id\":\"s\"") && refusal.contains("-32601"));
        assert_eq!(*lock(&seen.0), ["n", "ask 1", "no/such \"s\""]);
    }

    #[tokio::test]
    async fn end_of_stream_fails_waiting_callers_as_unknown() {
        let seen = Arc::new(Recorder::default());
        let (rpc, (mut lines, mut write)) = connect(Arc::clone(&seen));
        let call = tokio::spawn({
            let rpc = rpc.clone();
            async move { rpc.call("a", json!({}), BUDGET).await }
        });
        lines.next_line().await.unwrap();
        write.write_all(b"{\"id\":1,\"resu").await.unwrap();
        write.shutdown().await.unwrap();
        drop((write, lines));
        let error = call.await.unwrap().unwrap_err();
        assert!(error.kind.admission_unknown());
        assert!(rpc.call("b", json!({}), BUDGET).await.is_err());
    }

    #[tokio::test]
    async fn waiting_requests_are_limited_and_released_on_timeout() {
        let (rpc, server) = connect(Arc::new(Recorder::default()));
        let (mut lines, _write) = server;
        tokio::spawn(async move { while let Ok(Some(_)) = lines.next_line().await {} });
        let calls: Vec<_> = (0..MAX_PENDING)
            .map(|_| {
                let rpc = rpc.clone();
                tokio::spawn(async move { rpc.call("a", json!({}), BUDGET).await })
            })
            .collect();
        while lock(&rpc.pending).waiting.len() < MAX_PENDING {
            tokio::task::yield_now().await;
        }
        let error = rpc.call("b", json!({}), BUDGET).await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::Busy);
        for call in calls {
            call.abort();
            drop(call.await);
        }
        let error = rpc
            .call("c", json!({}), Duration::from_millis(10))
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Timeout);
        assert!(lock(&rpc.pending).waiting.is_empty());
    }

    #[tokio::test]
    async fn oversized_lines_are_bounded_and_keep_their_request_id() {
        let mut input = BufReader::with_capacity(4, &b"{\"id\":12,\"result\":\"xxxx\"}\nok\n"[..]);
        let Some(Line::Oversized(start)) = read_line(&mut input, 12, Duration::from_secs(5))
            .await
            .unwrap()
        else {
            panic!("expected an oversized line");
        };
        assert_eq!(leading_id(&start), Some(12));
        let Some(Line::Complete(next)) = read_line(&mut input, 12, Duration::from_secs(5))
            .await
            .unwrap()
        else {
            panic!("expected the following line");
        };
        assert_eq!(next, b"ok");
    }

    #[tokio::test]
    async fn silent_stream_times_out_and_closes_the_rpc() {
        let seen = Arc::new(Recorder::default());
        let (rpc, (mut lines, _write)) =
            connect_with_idle(Arc::clone(&seen), Duration::from_millis(100));
        let call = tokio::spawn({
            let rpc = rpc.clone();
            async move { rpc.call("a", json!({}), BUDGET).await }
        });
        lines.next_line().await.unwrap();
        // Never answer and never close: the wedged-but-open shape.
        let error = tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .expect("idle expiry must fail the waiter, not hang it")
            .unwrap()
            .unwrap_err();
        assert!(error.kind.admission_unknown(), "{error:?}");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let recorded = lock(&seen.0).clone();
            if recorded.iter().any(|entry| entry.contains("went silent")) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "handler was never told the stream ended: {recorded:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn bytes_within_the_idle_budget_keep_the_rpc_open() {
        let seen = Arc::new(Recorder::default());
        let (rpc, (mut lines, mut write)) =
            connect_with_idle(Arc::clone(&seen), Duration::from_millis(150));
        let call = tokio::spawn({
            let rpc = rpc.clone();
            async move { rpc.call("a", json!({}), BUDGET).await }
        });
        lines.next_line().await.unwrap();
        // Six notifications at 40ms intervals: each resets the 150ms
        // budget, so the reply lands after the budget in total.
        for _ in 0..6 {
            write.write_all(b"{\"method\":\"beat\"}\n").await.unwrap();
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        write.write_all(b"{\"id\":1,\"result\":7}\n").await.unwrap();
        let answer = tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .expect("a yielding stream must not be cut off")
            .unwrap()
            .unwrap();
        assert_eq!(answer, json!(7));
        let recorded = lock(&seen.0).clone();
        assert_eq!(
            recorded.len(),
            6,
            "every beat arrived, none closed: {recorded:?}"
        );
        assert!(recorded.iter().all(|entry| entry == "beat"), "{recorded:?}");
    }
}
