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
    data: String,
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
            data: String::new(),
            max_buffer_bytes,
            max_event_bytes,
        }
    }

    /// Appends a chunk and returns every completed event.
    ///
    /// # Errors
    ///
    /// Returns [`SseError`] when a line is not valid UTF-8 or a configured
    /// buffer bound is exceeded. After an error the parser state is not
    /// recoverable; the caller should drop the stream and reconnect.
    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<SseEvent>, SseError> {
        self.buffer.extend_from_slice(chunk);
        if self.buffer.len() > self.max_buffer_bytes {
            return Err(SseError::Overflow {
                limit: self.max_buffer_bytes,
            });
        }

        let mut events = Vec::new();
        while let Some(line) = self.take_line()? {
            if line.is_empty() {
                if !self.data.is_empty() {
                    let data = mem::take(&mut self.data);
                    events.push(SseEvent {
                        event: self.event.take(),
                        id: self.id.take(),
                        data,
                    });
                } else {
                    self.event = None;
                    self.id = None;
                }
                continue;
            }
            if line.starts_with(':') {
                continue;
            }
            let (field, value) = match line.split_once(':') {
                Some((field, value)) => (field, value.strip_prefix(' ').unwrap_or(value)),
                None => (line.as_str(), ""),
            };
            match field {
                "event" => self.event = Some(value.to_string()),
                "id" => {
                    if !value.contains('\u{0}') {
                        self.id = Some(value.to_string());
                    }
                }
                "data" => {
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
        }
        Ok(events)
    }

    /// Returns true when no partial line or frame is buffered.
    #[must_use]
    pub fn is_idle(&self) -> bool {
        self.buffer.is_empty() && self.data.is_empty() && self.event.is_none() && self.id.is_none()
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
    fn empty_data_frames_do_not_dispatch() {
        let events = parse_all(&[b"event: ping\n\n"]);

        assert!(events.is_empty());
    }

    #[test]
    fn oversized_frames_are_rejected() {
        let mut parser = SseParser::new(16, 8);
        let error = parser
            .push(b"data: 0123456789abcdef\n\n")
            .expect_err("frame exceeds bound");

        assert!(matches!(error, SseError::Overflow { .. }));
    }
}
