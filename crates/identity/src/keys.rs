use std::fmt;

use serde::Deserialize;
use serde::Serialize;

use crate::ids::LocationKey;
use crate::ids::MessageId;
use crate::ids::PartId;
use crate::ids::ProjectId;
use crate::ids::ServerId;
use crate::ids::SessionId;
use crate::ids::ToolCallId;

/// A project association qualified by server.
///
/// `upstream_id` is optional because some operations are location-scoped and
/// some are project-ID-scoped. The location is the server's own path spelling
/// and is never normalized using the frontend's filesystem rules.
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct ProjectKey {
    server: ServerId,
    upstream_id: Option<ProjectId>,
    location: LocationKey,
}

impl ProjectKey {
    /// Creates a qualified project association.
    #[must_use]
    pub const fn new(
        server: ServerId,
        upstream_id: Option<ProjectId>,
        location: LocationKey,
    ) -> Self {
        Self {
            server,
            upstream_id,
            location,
        }
    }

    /// The owning server.
    #[must_use]
    pub const fn server(&self) -> ServerId {
        self.server
    }

    /// The server-reported project identifier, when the server provides one.
    #[must_use]
    pub fn upstream_id(&self) -> Option<&ProjectId> {
        self.upstream_id.as_ref()
    }

    /// The server-reported location.
    #[must_use]
    pub const fn location(&self) -> &LocationKey {
        &self.location
    }
}

/// The persistent identity of a session: `(ServerId, upstream session ID)`.
///
/// A session's project/location association is deliberately **not** part of
/// this value; it can change without changing session identity.
///
/// The `Display` form (`server:session`) is presentation only (audit
/// #179). Upstream ids may contain `:`, so the display string is not a
/// reversible encoding and must never be parsed back, used as a storage
/// key, or compared as identity. Use the typed fields, equality, or
/// serde for identity.
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct SessionKey {
    server: ServerId,
    session: SessionId,
}

impl SessionKey {
    /// Creates a qualified session identity.
    #[must_use]
    pub const fn new(server: ServerId, session: SessionId) -> Self {
        Self { server, session }
    }

    /// The owning server.
    #[must_use]
    pub const fn server(&self) -> ServerId {
        self.server
    }

    /// The upstream session identifier.
    #[must_use]
    pub const fn session(&self) -> &SessionId {
        &self.session
    }
}

impl fmt::Display for SessionKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}:{}", self.server, self.session)
    }
}

/// A message identity qualified through its owning session.
///
/// Like [`SessionKey`], its `Display` form is presentation only and is
/// not a reversible encoding (audit #179).
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct MessageKey {
    session: SessionKey,
    message: MessageId,
}

impl MessageKey {
    /// Creates a qualified message identity.
    #[must_use]
    pub const fn new(session: SessionKey, message: MessageId) -> Self {
        Self { session, message }
    }

    /// The owning session.
    #[must_use]
    pub const fn session(&self) -> &SessionKey {
        &self.session
    }

    /// The upstream message identifier.
    #[must_use]
    pub const fn message(&self) -> &MessageId {
        &self.message
    }
}

impl fmt::Display for MessageKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}:{}", self.session, self.message)
    }
}

/// A transcript part identity qualified through its owning message.
///
/// Like [`SessionKey`], its `Display` form is presentation only and is
/// not a reversible encoding (audit #179).
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct PartKey {
    message: MessageKey,
    part: PartId,
}

impl PartKey {
    /// Creates a qualified part identity.
    #[must_use]
    pub const fn new(message: MessageKey, part: PartId) -> Self {
        Self { message, part }
    }

    /// The owning message.
    #[must_use]
    pub const fn message(&self) -> &MessageKey {
        &self.message
    }

    /// The stable client-side part identifier.
    #[must_use]
    pub const fn part(&self) -> &PartId {
        &self.part
    }
}

impl fmt::Display for PartKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}:{}", self.message, self.part)
    }
}

/// A tool invocation identity qualified through its owning message.
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct ToolCallKey {
    message: MessageKey,
    tool_call: ToolCallId,
}

impl ToolCallKey {
    /// Creates a qualified tool-call identity.
    #[must_use]
    pub const fn new(message: MessageKey, tool_call: ToolCallId) -> Self {
        Self { message, tool_call }
    }

    /// The owning message.
    #[must_use]
    pub const fn message(&self) -> &MessageKey {
        &self.message
    }

    /// The upstream tool-call identifier.
    #[must_use]
    pub const fn tool_call(&self) -> &ToolCallId {
        &self.tool_call
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn session(server: ServerId, id: &str) -> SessionKey {
        SessionKey::new(server, SessionId::try_new(id).expect("valid session id"))
    }

    #[test]
    fn matching_upstream_ids_stay_distinct_across_servers() {
        let first = session(ServerId::new(), "ses_shared");
        let second = session(ServerId::new(), "ses_shared");

        assert_ne!(first, second);
        assert_ne!(first.to_string(), second.to_string());
    }

    #[test]
    fn project_association_is_not_session_identity() {
        let server = ServerId::new();
        let key = session(server, "ses_1");
        let first_location = LocationKey::try_new("/one").expect("location");
        let second_location = LocationKey::try_new("/two").expect("location");

        let before = ProjectKey::new(server, None, first_location);
        let after = ProjectKey::new(server, None, second_location);

        assert_eq!(key, session(server, "ses_1"));
        assert_ne!(before, after);
    }

    #[test]
    fn qualified_key_display_is_presentation_only_not_an_encoding() {
        // Audit #179 pin: upstream ids may contain ':', so two different
        // keys can share one display string. Identity is the typed value;
        // the display form must not be parsed or keyed on.
        let server = ServerId::new();
        let first = MessageKey::new(
            session(server, "a"),
            MessageId::try_new("b:c").expect("message id"),
        );
        let second = MessageKey::new(
            session(server, "a:b"),
            MessageId::try_new("c").expect("message id"),
        );
        assert_ne!(first, second);
        assert_eq!(first.to_string(), second.to_string());
    }

    #[test]
    fn keys_round_trip_through_json() {
        let message = MessageKey::new(
            session(ServerId::new(), "ses_1"),
            MessageId::try_new("msg_1").expect("message id"),
        );
        let part = PartKey::new(message, PartId::try_new("assistant/0").expect("part id"));
        let encoded = serde_json::to_string(&part).expect("serialize part key");
        let decoded: PartKey = serde_json::from_str(&encoded).expect("deserialize part key");

        assert_eq!(decoded, part);
    }
}
