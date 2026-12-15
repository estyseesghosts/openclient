use std::fmt;
use std::mem;
use std::string::FromUtf8Error;

use thiserror::Error;

/// One dispatched SSE event.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SseEvent {
    /// Optional `event:` field.
    pub event: Option<String>,
    /// Optional `id:` field.
    pub id: Option<String>,
    /// Joined `data:` field content.
    pub data: String,
}

/// Incremental SSE parser with bounded buffering.
///
/// Handles arbitrary chunk boundaries (including split UTF-8 sequences and
/// split CRLF pairs), multiline `data:` fields, comments/heartbeats and
/// unknown fields. A frame that exceeds the configured bound is reported as
/// [`SseError::Overflow`] rather than growing memory without limit.
#[derive(Debug)]
pub struct SseParser {
    buffer: Vec<u8>,
    event: Option<String>,
    id: Option<String>,
    last_event_id: Option<String>,
    data: String,
    has_data: bool,
    max_buffer_bytes: usize,
    max_event_bytes: usize,
}

impl SseParser {
    /// Creates a parser with defensive size bounds.
    #[must_use]
    pub fn new(max_buffer_bytes: usize, max_event_bytes: usize) -> Self {
        Self {
            buffer: Vec::new(),
            event: None,
            id: None,
            last_event_id: None,
            data: String::new(),
            has_data: false,
            max_buffer_bytes,
            max_event_bytes,
        }
    }

    /// Appends a chunk and returns every completed event.
    ///
    /// # Errors
    ///
    /// Returns a [`SseFailure`] when a line is not valid UTF-8 or a configured
    /// buffer bound is exceeded. Events completed earlier in the same chunk
    /// travel with the failure in [`SseFailure::events`] so the caller can
    /// deliver them before treating the stream as terminal. After an error
    /// the parser state is not recoverable; the caller should drop the
    /// stream and reconnect.
    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<SseEvent>, SseFailure> {
        self.buffer.extend_from_slice(chunk);

        // Drain complete lines before applying the buffer bound, so one
        // chunk holding only complete events is not rejected for its size
        // alone. The bound then applies to what actually remains buffered:
        // a partial line that can never complete within the limit.
        let mut events = Vec::new();
        loop {
            let line = match self.take_line() {
                Ok(Some(line)) => line,
                Ok(None) => break,
                Err(error) => return Err(SseFailure { events, error }),
            };
            if let Err(error) = self.process_line(&line, &mut events) {
                return Err(SseFailure { events, error });
            }
        }
        if self.buffer.len() > self.max_buffer_bytes {
            return Err(SseFailure {
                events,
                error: SseError::Overflow {
                    limit: self.max_buffer_bytes,
                },
            });
        }
        Ok(events)
    }

    /// Flushes a pending CR-terminated line at end of stream.
    ///
    /// A trailing CR is held by [`Self::push`] because the next byte might
    /// be the LF of a CRLF pair. At end of stream that byte never comes, so
    /// the CR terminates the line here. Any remaining unterminated partial
    /// line is discarded, matching EOF handling for incomplete lines.
    ///
    /// # Errors
    ///
    /// Returns a [`SseFailure`] when the flushed line is not valid UTF-8 or
    /// the flushed event exceeds the configured event bound. Events completed
    /// before the failure travel with it, as in [`Self::push`].
    pub fn finish(&mut self) -> Result<Vec<SseEvent>, SseFailure> {
        let mut events = Vec::new();
        if self.buffer.last() == Some(&b'\r') {
            let mut line = mem::take(&mut self.buffer);
            line.pop();
            let line = match String::from_utf8(line) {
                Ok(line) => line,
                Err(error) => {
                    return Err(SseFailure {
                        events,
                        error: SseError::InvalidUtf8(error),
                    });
                }
            };
            if let Err(error) = self.process_line(&line, &mut events) {
                return Err(SseFailure { events, error });
            }
        } else {
            self.buffer.clear();
        }
        Ok(events)
    }

    /// The most recent event ID seen, retained across dispatches.
    #[must_use]
    pub fn last_event_id(&self) -> Option<&str> {
        self.last_event_id.as_deref()
    }

    fn process_line(&mut self, line: &str, events: &mut Vec<SseEvent>) -> Result<(), SseError> {
        if line.is_empty() {
            // Frame completion dispatches when the frame carried a data
            // field (even an empty one) or an event/id field. A comment-only
            // frame (a heartbeat) carries neither and never dispatches.
            if self.has_data || self.event.is_some() || self.id.is_some() {
                let mut data = mem::take(&mut self.data);
                if data.ends_with('\n') {
                    data.pop();
                }
                events.push(SseEvent {
                    event: self.event.take(),
                    id: self.id.take(),
                    data,
                });
            } else {
                self.event = None;
                self.id = None;
            }
            self.has_data = false;
            return Ok(());
        }
        if line.starts_with(':') {
            return Ok(());
        }
        let (field, value) = match line.split_once(':') {
            Some((field, value)) => (field, value.strip_prefix(' ').unwrap_or(value)),
            None => (line, ""),
        };
        match field {
            "event" => self.event = Some(value.to_string()),
            "id" => {
                if !value.contains('\u{0}') {
                    self.last_event_id = Some(value.to_string());
                    self.id = Some(value.to_string());
                }
            }
            "data" => {
                self.has_data = true;
                if !self.data.is_empty() {
                    self.data.push('\n');
                }
                self.data.push_str(value);
                if self.data.len() > self.max_event_bytes {
                    return Err(SseError::Overflow {
                        limit: self.max_event_bytes,
                    });
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Returns true when no partial line or frame is buffered.
    #[must_use]
    pub fn is_idle(&self) -> bool {
        self.buffer.is_empty()
            && self.data.is_empty()
            && !self.has_data
            && self.event.is_none()
            && self.id.is_none()
    }

    fn take_line(&mut self) -> Result<Option<String>, SseError> {
        let mut index = 0;
        while index < self.buffer.len() {
            match self.buffer[index] {
                b'\n' => {
                    let mut line = self.buffer.drain(..=index).collect::<Vec<_>>();
                    line.pop();
                    if line.last() == Some(&b'\r') {
                        line.pop();
                    }
                    return String::from_utf8(line)
                        .map(Some)
                        .map_err(SseError::InvalidUtf8);
                }
                b'\r' => {
                    let next = index + 1;
                    if next == self.buffer.len() {
                        return Ok(None);
                    }
                    let end = if self.buffer[next] == b'\n' {
                        next
                    } else {
                        index
                    };
                    let line = self.buffer.drain(..=end).collect::<Vec<_>>();
                    let line = if buffer_ended_with_crlf(&line) {
                        line[..line.len() - 2].to_vec()
                    } else {
                        line[..line.len() - 1].to_vec()
                    };
                    return String::from_utf8(line)
                        .map(Some)
                        .map_err(SseError::InvalidUtf8);
                }
                _ => index += 1,
            }
        }
        Ok(None)
    }
}

fn buffer_ended_with_crlf(line: &[u8]) -> bool {
    line.len() >= 2 && line[line.len() - 2] == b'\r' && line[line.len() - 1] == b'\n'
}

/// An SSE parse failure plus the events completed before it in the same
/// chunk. Those events are valid and must be delivered before the failure
/// is treated as terminal; dropping them would silently lose the head of
/// the chunk that failed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SseFailure {
    /// Events completed earlier in the chunk being parsed.
    pub events: Vec<SseEvent>,
    /// The parse failure itself.
    pub error: SseError,
}

impl fmt::Display for SseFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.error)
    }
}

impl std::error::Error for SseFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

/// SSE parse failure.
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum SseError {
    /// A line was not valid UTF-8.
    #[error("SSE line was not valid UTF-8: {0}")]
    InvalidUtf8(#[from] FromUtf8Error),
    /// A configured buffer bound was exceeded.
    #[error("SSE buffer exceeded {limit} bytes")]
    Overflow {
        /// Bound that was exceeded.
        limit: usize,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    const TWO_EVENTS: &[u8] = b"event: one\ndata: {\"a\":1}\n\n: heartbeat\r\nevent: two\r\ndata: first\r\ndata: second\r\n\r\n";

    fn parse_all(chunks: &[&[u8]]) -> Vec<SseEvent> {
        let mut parser = SseParser::new(64 * 1024, 64 * 1024);
        let mut events = Vec::new();
        for chunk in chunks {
            events.extend(parser.push(chunk).expect("parse chunk"));
        }
        events
    }

    #[test]
    fn events_reconstruct_across_every_byte_boundary() {
        let expected = parse_all(&[TWO_EVENTS]);
        assert_eq!(expected.len(), 2);
        assert_eq!(expected[1].data, "first\nsecond");

        for split in 0..=TWO_EVENTS.len() {
            let actual = parse_all(&[&TWO_EVENTS[..split], &TWO_EVENTS[split..]]);
            assert_eq!(actual, expected, "split at byte {split}");
        }
    }

    #[test]
    fn multibyte_utf8_split_across_chunks_is_preserved() {
        let stream = "data: café\n\n".as_bytes();
        let split = stream
            .iter()
            .position(|byte| *byte == 0xc3)
            .expect("two-byte sequence")
            + 1;

        let events = parse_all(&[&stream[..split], &stream[split..]]);
        assert_eq!(events[0].data, "café");
    }

    #[test]
    fn empty_data_frames_dispatch_with_an_empty_payload() {
        let events = parse_all(&[b"event: ping\n\n"]);

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event.as_deref(), Some("ping"));
        assert_eq!(events[0].data, "");
        // An explicit empty data field dispatches the same way, and a
        // comment-only heartbeat frame still dispatches nothing.
        let events = parse_all(&[b"data:\n\n", b": heartbeat\n\n"]);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].data, "");
    }

    #[test]
    fn events_completed_before_a_bad_line_travel_with_the_failure() {
        let mut parser = SseParser::new(64 * 1024, 64 * 1024);
        let mut chunk = b"data: first\n\n".to_vec();
        chunk.extend_from_slice(&[0xff, b'\n']);
        let failure = parser.push(&chunk).expect_err("invalid UTF-8 line");
        assert!(matches!(failure.error, SseError::InvalidUtf8(_)));
        assert_eq!(failure.events.len(), 1);
        assert_eq!(failure.events[0].data, "first");

        let mut parser = SseParser::new(64 * 1024, 8);
        let failure = parser
            .push(b"data: ok\n\ndata: far too long for the bound\n\n")
            .expect_err("later line overflows");
        assert!(matches!(failure.error, SseError::Overflow { .. }));
        assert_eq!(failure.events.len(), 1);
        assert_eq!(failure.events[0].data, "ok");
    }

    #[test]
    fn oversized_frames_are_rejected() {
        let mut parser = SseParser::new(16, 8);
        let error = parser
            .push(b"data: 0123456789abcdef\n\n")
            .expect_err("frame exceeds bound");

        assert!(matches!(error.error, SseError::Overflow { .. }));
        assert!(error.events.is_empty());
    }

    #[test]
    fn last_event_id_is_retained_across_dispatch() {
        let mut parser = SseParser::new(64 * 1024, 64 * 1024);
        let events = parser
            .push(b"id: evt-42\ndata: first\n\ndata: second\n\n")
            .expect("parse events");
        assert_eq!(events[0].id.as_deref(), Some("evt-42"));
        assert_eq!(parser.last_event_id(), Some("evt-42"));
    }

    #[test]
    fn a_trailing_cr_line_flushes_at_end_of_stream() {
        let mut parser = SseParser::new(64 * 1024, 64 * 1024);
        let events = parser.push(b"data: hello\r\r").expect("parse chunk");
        assert!(events.is_empty(), "final CR is held for a possible LF");
        let flushed = parser.finish().expect("flush at EOF");
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].data, "hello");
    }

    #[test]
    fn complete_events_larger_than_the_buffer_bound_still_drain() {
        let mut parser = SseParser::new(16, 64 * 1024);
        let events = parser
            .push(b"data: first complete event\n\ndata: second complete event\n\n")
            .expect("complete events drain before the bound is applied");
        assert_eq!(events.len(), 2);
        assert!(parser.is_idle());
    }

    #[test]
    fn an_unterminated_line_past_the_bound_still_overflows() {
        let mut parser = SseParser::new(16, 64 * 1024);
        let error = parser
            .push(b"data: a line that never terminates within the bound")
            .expect_err("partial line exceeds bound");
        assert_eq!(error.error, SseError::Overflow { limit: 16 });
        assert!(error.events.is_empty());
    }
}
