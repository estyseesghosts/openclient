//! Opt-in recording of raw OpenCode v2 event envelopes.
//!
//! Recording is off unless `OPENCLIENT_RECORD_EVENTS` names a file. It exists
//! to capture a failing live stream so the sequence can be replayed as a
//! deterministic test; it is never enabled by default and never writes
//! anywhere the operator did not name. Set `OPENCLIENT_RECORD_SESSION` to a
//! session ID to record only that session's events.
//!
//! Recorded envelopes contain message content. Treat the file as private
//! transcript data: it is a debugging capture, not a log.

use std::fs::File;
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Mutex;
use std::sync::OnceLock;

use protocol_v2::EventEnvelope;

/// Environment variable naming the capture file. Unset means no recording.
pub(crate) const RECORD_ENV: &str = "OPENCLIENT_RECORD_EVENTS";
/// Environment variable restricting capture to one session ID.
pub(crate) const RECORD_SESSION_ENV: &str = "OPENCLIENT_RECORD_SESSION";

/// Opens the capture file for appending. A non-empty existing file is
/// the operator's data from an earlier run: recording refuses it
/// outright instead of truncating it once per process.
fn open_recorder(path: &std::path::Path) -> Option<File> {
    // Claim a brand-new capture atomically: create_new succeeds only
    // when this call created the file, so it is empty by construction
    // and no concurrent writer can slip operator data in between a
    // separate existence check and the open.
    match OpenOptions::new().write(true).create_new(true).open(path) {
        Ok(file) => return Some(file),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(_) => return None,
    }
    // A pre-existing file (an operator-touched empty capture) is
    // checked through the open handle before anything is appended.
    // A second process can still append between this check and the
    // first write; the cost is interleaved lines in a debug
    // capture, which the atomic claim above avoids only for the
    // brand-new case where this process is the creator.
    let file = OpenOptions::new().append(true).open(path).ok()?;
    if file.metadata().ok()?.len() > 0 {
        return None;
    }
    Some(file)
}

/// The capture file and its session filter, both resolved once:
/// the filter is read from the environment here, beside the path,
/// not re-read from the environment on every envelope.
fn recorder() -> Option<&'static (Mutex<File>, Option<String>)> {
    static RECORDER: OnceLock<Option<(Mutex<File>, Option<String>)>> = OnceLock::new();
    RECORDER
        .get_or_init(|| {
            let path = std::env::var_os(RECORD_ENV)?;
            let path = std::path::PathBuf::from(path);
            let session = std::env::var(RECORD_SESSION_ENV)
                .ok()
                .filter(|session| !session.is_empty());
            let file = open_recorder(&path)?;
            Some((Mutex::new(file), session))
        })
        .as_ref()
}

fn wanted(envelope: &EventEnvelope, filter: Option<&str>) -> bool {
    let Some(wanted) = filter else {
        return true;
    };
    envelope
        .data
        .get("sessionID")
        .and_then(|value| value.as_str())
        .is_some_and(|session| session == wanted)
}

/// Appends one envelope as a JSON line when recording is enabled.
///
/// This is best-effort diagnostics: a full disk or a removed file must never
/// break event delivery, so write failures are ignored.
pub(crate) fn record_envelope(envelope: &EventEnvelope) {
    let Some((file, filter)) = recorder() else {
        return;
    };
    if !wanted(envelope, filter.as_deref()) {
        return;
    }
    let Ok(mut line) = serde_json::to_string(envelope) else {
        return;
    };
    line.push('\n');
    if let Ok(mut file) = file.lock() {
        // Write failures are ignored by design; see the function docs.
        drop(file.write_all(line.as_bytes()));
        drop(file.flush());
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::record_envelope;
    use super::RECORD_ENV;
    use super::RECORD_SESSION_ENV;
    use protocol_v2::EventEnvelope;

    #[test]
    fn recording_is_opt_in_and_appends_json_lines() {
        let path = std::env::temp_dir().join(format!(
            "openclient-record-test-{}.jsonl",
            std::process::id()
        ));
        // Best-effort cleanup; the file may already be gone.
        drop(std::fs::remove_file(&path));
        // The recorder resolves its path once per process; this test runs in
        // its own binary and is the only writer of these variables.
        std::env::set_var(RECORD_ENV, &path);
        std::env::remove_var(RECORD_SESSION_ENV);
        let envelope: EventEnvelope = serde_json::from_value(json!({
            "id": "evt_record_1",
            "type": "session.text.delta",
            "data": {"sessionID": "ses_record", "assistantMessageID": "msg_1", "ordinal": 0, "delta": "hi"}
        }))
        .expect("envelope decodes");
        record_envelope(&envelope);

        let text = std::fs::read_to_string(&path).expect("capture file exists");
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 1);
        let recorded: EventEnvelope =
            serde_json::from_str(lines[0]).expect("recorded line is an envelope");
        assert_eq!(recorded.id, "evt_record_1");
        assert_eq!(recorded.kind, "session.text.delta");
    }
    #[test]
    fn recorder_refuses_a_nonempty_existing_file() {
        use std::io::Write;
        let path = std::env::temp_dir().join(format!(
            "openclient-record-refuse-{}.jsonl",
            std::process::id()
        ));
        let mut file = std::fs::File::create(&path).expect("seed file");
        file.write_all(b"operator data\n").expect("seed content");
        drop(file);
        assert!(
            super::open_recorder(&path).is_none(),
            "a non-empty existing capture is refused, not truncated"
        );
        assert_eq!(
            std::fs::read_to_string(&path).expect("seed survives"),
            "operator data\n"
        );
        // Best-effort cleanup; the file may already be gone.
        drop(std::fs::remove_file(&path));
        std::fs::File::create(&path).expect("empty seed");
        assert!(super::open_recorder(&path).is_some());
        // Best-effort cleanup; the file may already be gone.
        drop(std::fs::remove_file(&path));
    }
}
