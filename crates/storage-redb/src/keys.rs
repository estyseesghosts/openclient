//! Binary key encoding for every redb table.
//!
//! Keys are built here and nowhere else. Two rules make them safe:
//!
//! - the locally generated [`ServerId`] is the first component of every
//!   server-scoped key, so two servers cannot collide even with identical
//!   upstream IDs;
//! - every variable-length component is length-prefixed, so `("a", "bc")` and
//!   `("ab", "c")` produce different keys.
//!
//! Text is stored as its UTF-8 bytes. Locations are data, never normalized by
//! the frontend OS, so a Windows client and a Linux server can disagree about
//! separators and still round-trip exactly.

use identity::ServerId;
use identity::SessionId;

/// Longest identifier or location this client accepts.
const MAX_COMPONENT_BYTES: usize = 65_535;

pub(crate) fn server_prefix(server: ServerId) -> Vec<u8> {
    server.as_uuid().as_bytes().to_vec()
}

/// Reads the session identifier from a session-by-project index key.
///
/// A corrupt session payload still has to find the index entries that name it,
/// and the record no longer carries the project, location or update time.
pub(crate) fn session_by_project_session_id(key: &[u8]) -> Option<&str> {
    let rest = key.get(16..)?;
    let (_, rest) = split_component(rest)?;
    let (_, rest) = split_component(rest)?;
    let rest = rest.get(8..)?;
    let (session, rest) = split_component(rest)?;
    rest.is_empty().then_some(session)
}

/// Reads the message identifier from a message-by-session index key.
pub(crate) fn message_by_session_message_id(key: &[u8], prefix_len: usize) -> Option<&str> {
    let rest = key.get(prefix_len + 8..)?;
    let (message_id, rest) = split_component(rest)?;
    rest.is_empty().then_some(message_id)
}

/// Splits a message record key into its server, session and message id.
pub(crate) fn message_record_parts(key: &[u8]) -> Option<(ServerId, SessionId, String)> {
    let server_bytes: [u8; 16] = key.get(..16)?.try_into().ok()?;
    let server = ServerId::from_uuid(uuid::Uuid::from_bytes(server_bytes));
    let (session, rest) = split_component(key.get(16..)?)?;
    let (message_id, rest) = split_component(rest)?;
    if !rest.is_empty() {
        return None;
    }
    Some((
        server,
        SessionId::try_new(session).ok()?,
        message_id.to_owned(),
    ))
}

fn split_component(bytes: &[u8]) -> Option<(&str, &[u8])> {
    let header = bytes.get(..2)?;
    let length = usize::from(u16::from_be_bytes([header[0], header[1]]));
    let body = bytes.get(2..2 + length)?;
    let rest = bytes.get(2 + length..)?;
    std::str::from_utf8(body).ok().map(|value| (value, rest))
}

fn push_component(buffer: &mut Vec<u8>, value: &str) {
    // Every Store write validates components first; an over-cap value
    // reaching here is a programming error. Fail loudly instead of
    // clamping the prefix, which would silently corrupt key layout
    // and break prefix scans for later callers that skip validation.
    assert!(
        value.len() <= MAX_COMPONENT_BYTES,
        "key component exceeds {} bytes: {} bytes",
        MAX_COMPONENT_BYTES,
        value.len()
    );
    let length = u16::try_from(value.len()).expect("component length validated against u16 cap");
    buffer.extend_from_slice(&length.to_be_bytes());
    buffer.extend_from_slice(value.as_bytes());
}

/// Maps a signed millisecond order key onto an unsigned key that sorts the same
/// way under redb's byte order.
fn order_key(millis: i64) -> u64 {
    (millis as u64) ^ 0x8000_0000_0000_0000
}

/// Profile key: server UUID only.
#[must_use]
pub(crate) fn server_profile(server: ServerId) -> Vec<u8> {
    server_prefix(server)
}

/// Session record key: server UUID, then the session ID.
#[must_use]
pub(crate) fn session_record(server: ServerId, session: &SessionId) -> Vec<u8> {
    let mut key = server_prefix(server);
    push_component(&mut key, session.as_str());
    key
}

/// Session index key: server, project, location spelling, update time, session.
///
/// The location participates so two projects with the same project ID on
/// different hosts or directories stay distinct; the session ID terminates the
/// key so equal timestamps cannot overwrite each other.
#[must_use]
pub(crate) fn session_by_project(
    server: ServerId,
    project_id: &str,
    location: &str,
    updated_ms: i64,
    session: &SessionId,
) -> Vec<u8> {
    let mut key = server_prefix(server);
    push_component(&mut key, project_id);
    push_component(&mut key, location);
    key.extend_from_slice(&order_key(updated_ms).to_be_bytes());
    push_component(&mut key, session.as_str());
    key
}

/// Prefix of every session index key for one project binding.
#[must_use]
pub(crate) fn session_by_project_prefix(
    server: ServerId,
    project_id: &str,
    location: &str,
) -> Vec<u8> {
    let mut key = server_prefix(server);
    push_component(&mut key, project_id);
    push_component(&mut key, location);
    key
}

/// Message record key: server, session, message.
#[must_use]
pub(crate) fn message_record(server: ServerId, session: &SessionId, message_id: &str) -> Vec<u8> {
    let mut key = server_prefix(server);
    push_component(&mut key, session.as_str());
    push_component(&mut key, message_id);
    key
}

/// Message index key: server, session, server order key, message.
#[must_use]
pub(crate) fn message_by_session(
    server: ServerId,
    session: &SessionId,
    order: i64,
    message_id: &str,
) -> Vec<u8> {
    let mut key = server_prefix(server);
    push_component(&mut key, session.as_str());
    key.extend_from_slice(&order_key(order).to_be_bytes());
    push_component(&mut key, message_id);
    key
}

/// Prefix of every message key for one session.
#[must_use]
pub(crate) fn message_prefix(server: ServerId, session: &SessionId) -> Vec<u8> {
    let mut key = server_prefix(server);
    push_component(&mut key, session.as_str());
    key
}

/// Submitted-prompt key: the draft key, then revision and operation, so a
/// scan of one scope returns submissions in the order they were sent.
#[must_use]
pub(crate) fn submission(server: ServerId, scope: &str, revision: u64, operation: u64) -> Vec<u8> {
    let mut key = draft(server, scope);
    key.extend_from_slice(&revision.to_be_bytes());
    key.extend_from_slice(&operation.to_be_bytes());
    key
}

/// Draft key: server, then an opaque draft scope (session or composer).
#[must_use]
pub(crate) fn draft(server: ServerId, scope: &str) -> Vec<u8> {
    let mut key = server_prefix(server);
    push_component(&mut key, scope);
    key
}

/// View-state key: installation, server, session, window.
#[must_use]
pub(crate) fn view_state(
    installation: &str,
    server: ServerId,
    session: &SessionId,
    window: &str,
) -> Vec<u8> {
    let mut key = Vec::new();
    push_component(&mut key, installation);
    key.extend_from_slice(&server_prefix(server));
    push_component(&mut key, session.as_str());
    push_component(&mut key, window);
    key
}

/// Preference key: a namespaced preference name.
#[must_use]
pub(crate) fn preference(name: &str) -> Vec<u8> {
    let mut key = Vec::new();
    push_component(&mut key, name);
    key
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server() -> ServerId {
        ServerId::from_uuid(uuid::Uuid::from_u128(7))
    }

    fn session(value: &str) -> SessionId {
        SessionId::try_new(value).expect("session id")
    }

    #[test]
    fn adjacent_components_cannot_be_confused() {
        let server = server();
        let first = message_record(server, &session("a"), "bc");
        let second = message_record(server, &session("ab"), "c");
        assert_ne!(first, second);

        let first = draft(server, "ab");
        let second = draft(server, "a");
        assert_ne!(first, second);
    }

    #[test]
    fn different_servers_never_share_a_key() {
        let session = session("ses_shared");
        assert_ne!(
            session_record(ServerId::from_uuid(uuid::Uuid::from_u128(1)), &session),
            session_record(ServerId::from_uuid(uuid::Uuid::from_u128(2)), &session),
        );
    }

    #[test]
    fn order_keys_sort_like_signed_milliseconds() {
        let server = server();
        let session = session("ses_1");
        let past = message_by_session(server, &session, -5, "msg_a");
        let epoch = message_by_session(server, &session, 0, "msg_a");
        let future = message_by_session(server, &session, 9, "msg_a");
        assert!(past < epoch);
        assert!(epoch < future);
    }

    #[test]
    #[should_panic(expected = "key component exceeds")]
    fn oversized_component_panics_instead_of_clamping() {
        let mut key = Vec::new();
        push_component(&mut key, &"x".repeat(MAX_COMPONENT_BYTES + 1));
    }

    #[test]
    fn prefix_ends_before_the_order_key() {
        let server = server();
        let session = session("ses_1");
        let prefix = message_prefix(server, &session);
        let key = message_by_session(server, &session, 10, "msg_1");
        assert!(key.starts_with(&prefix));
        assert_eq!(key[prefix.len()..].len(), 8 + 2 + "msg_1".len());
    }
}
