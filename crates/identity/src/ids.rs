use std::fmt;
use std::str::FromStr;

use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;
use uuid::Uuid;

use crate::error::IdentityError;

const MAX_UPSTREAM_ID_BYTES: usize = 512;
const MAX_LOCATION_BYTES: usize = 16 * 1024;
const MAX_ALIAS_BYTES: usize = 256;

fn validate_text(kind: &'static str, value: &str, max_bytes: usize) -> Result<(), IdentityError> {
    // Identifiers, aliases and locations must carry some non-whitespace
    // content. Exact spelling is otherwise preserved: a location may keep
    // its trailing separator, but a blank-only value is never a location.
    if value.trim().is_empty() {
        return Err(IdentityError::Empty { kind });
    }
    if value.len() > max_bytes {
        return Err(IdentityError::TooLong {
            kind,
            max: max_bytes,
        });
    }
    if value.chars().any(char::is_control) {
        return Err(IdentityError::ControlCharacter { kind });
    }
    Ok(())
}

/// A locally generated server identity.
///
/// The value is assigned when a profile is first created and persisted. It is
/// not derived from an endpoint, alias, certificate or pairing code; editing an
/// endpoint must not silently keep, or silently replace, existing server state
/// (`docs/opencode/local-and-remote-servers.md`).
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ServerId(Uuid);

impl ServerId {
    /// Generates a new random server identity.
    ///
    /// Deliberately not Default: a defaulted ServerId would silently
    /// invent a fresh identity instead of failing closed, so callers
    /// must name the new identity explicitly at profile creation.
    #[expect(
        clippy::new_without_default,
        reason = "a defaulted ServerId would invent a fresh identity; callers must name it"
    )]
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }

    /// Wraps an existing UUID, for example one loaded from storage.
    #[must_use]
    pub const fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }

    /// Returns the underlying UUID.
    #[must_use]
    pub const fn as_uuid(&self) -> &Uuid {
        &self.0
    }
}

impl fmt::Display for ServerId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl FromStr for ServerId {
    type Err = uuid::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Uuid::parse_str(value).map(Self)
    }
}

impl Serialize for ServerId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for ServerId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        value.parse().map_err(serde::de::Error::custom)
    }
}

macro_rules! upstream_id {
    ($(#[$attribute:meta])* $name:ident) => {
        $(#[$attribute])*
        ///
        /// Clones share one spelling: qualified keys repeat it per entry.
        #[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
        pub struct $name(std::sync::Arc<str>);

        impl $name {
            /// Validates and wraps an upstream identifier.
            ///
            /// # Errors
            ///
            /// Returns [`IdentityError::Empty`] if `value` is blank, [`IdentityError::ControlCharacter`] if it contains a control character, and [`IdentityError::TooLong`] if it exceeds the byte limit.
            pub fn try_new(value: impl AsRef<str>) -> Result<Self, IdentityError> {
                let value = value.as_ref();
                validate_text(stringify!($name), value, MAX_UPSTREAM_ID_BYTES)?;
                Ok(Self(std::sync::Arc::from(value)))
            }

            /// Borrows the upstream spelling unchanged.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }

            /// Takes ownership of the upstream spelling.
            #[must_use]
            pub fn into_string(self) -> String {
                self.0.as_ref().to_owned()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(&self.0)
            }
        }

        impl FromStr for $name {
            type Err = IdentityError;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                Self::try_new(value)
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl Serialize for $name {
            fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
            where
                S: Serializer,
            {
                serializer.serialize_str(&self.0)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                struct IdVisitor;

                impl serde::de::Visitor<'_> for IdVisitor {
                    type Value = $name;

                    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                        formatter.write_str("a valid upstream identifier")
                    }

                    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                        $name::try_new(value).map_err(E::custom)
                    }
                }

                deserializer.deserialize_str(IdVisitor)
            }
        }
    };
}

upstream_id! {
    /// An upstream session identifier, meaningful only with its [`crate::ServerId`].
    SessionId
}

upstream_id! {
    /// An upstream message identifier, meaningful only within one session.
    MessageId
}

impl MessageId {
    /// Shares the validated upstream spelling with a qualified identity.
    #[must_use]
    pub fn shared_spelling(&self) -> std::sync::Arc<str> {
        self.0.clone()
    }
}

upstream_id! {
    /// A part identifier.
    ///
    /// OpenCode v2 assistant content is ordered by ordinal rather than by a
    /// server-provided part ID. The client therefore derives a stable local
    /// part ID from `(message, content kind, ordinal)` and does not present it
    /// as an upstream identifier.
    PartId
}

upstream_id! {
    /// A tool invocation identifier as reported inside an assistant message.
    ToolCallId
}

upstream_id! {
    /// An upstream project identifier. Not every server reports one.
    ProjectId
}

upstream_id! {
    /// An upstream permission request identifier.
    PermissionId
}

upstream_id! {
    /// An upstream form identifier.
    FormId
}

/// A server-defined project directory or sub-location.
///
/// The string is preserved verbatim, including separators, case and any
/// trailing separator. Path normalization is a server-host decision; a Windows
/// frontend must not fold a Linux server's path (`docs/opencode/sessions.md`).
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct LocationKey(String);

impl LocationKey {
    /// Validates and preserves a server-reported location.
    ///
    /// # Errors
    ///
    /// Returns [`IdentityError::Empty`] if `value` is blank, [`IdentityError::ControlCharacter`] if it contains a control character, and [`IdentityError::TooLong`] if it exceeds the byte limit.
    pub fn try_new(value: impl Into<String>) -> Result<Self, IdentityError> {
        let value = value.into();
        validate_text("LocationKey", &value, MAX_LOCATION_BYTES)?;
        Ok(Self(value))
    }

    /// Borrows the server's exact spelling.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Takes ownership of the server's exact spelling.
    #[must_use]
    pub fn into_string(self) -> String {
        self.0
    }
}

impl fmt::Display for LocationKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for LocationKey {
    type Err = IdentityError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::try_new(value)
    }
}

impl AsRef<str> for LocationKey {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl Serialize for LocationKey {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for LocationKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::try_new(value).map_err(serde::de::Error::custom)
    }
}

/// A user-facing server label. Labels are presentation only, never identity.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ServerAlias(String);

impl ServerAlias {
    /// Validates a display label.
    ///
    /// # Errors
    ///
    /// Returns [`IdentityError::Empty`] if `value` is blank, [`IdentityError::ControlCharacter`] if it contains a control character, and [`IdentityError::TooLong`] if it exceeds the byte limit.
    pub fn try_new(value: impl Into<String>) -> Result<Self, IdentityError> {
        let value = value.into();
        validate_text("ServerAlias", &value, MAX_ALIAS_BYTES)?;
        Ok(Self(value))
    }

    /// Borrows the label.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ServerAlias {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for ServerAlias {
    type Err = IdentityError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::try_new(value)
    }
}

impl AsRef<str> for ServerAlias {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl Serialize for ServerAlias {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for ServerAlias {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::try_new(value).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_ids_round_trip_through_serde() {
        let server = ServerId::new();
        let encoded = serde_json::to_string(&server).expect("serialize server id");
        let decoded: ServerId = serde_json::from_str(&encoded).expect("deserialize server id");

        assert_eq!(decoded, server);
    }

    #[test]
    fn upstream_ids_reject_structurally_invalid_values() {
        assert!(SessionId::try_new("").is_err());
        assert!(SessionId::try_new("ses\u{0}broken").is_err());
        assert!(SessionId::try_new("x".repeat(MAX_UPSTREAM_ID_BYTES + 1)).is_err());
        assert!(SessionId::try_new("ses_abc").is_ok());
    }

    #[test]
    fn upstream_ids_deserialize_borrowed_and_escaped_strings_with_validation() {
        let plain: MessageId =
            serde_json::from_str(r#""native-ä""#).expect("plain id deserializes");
        let escaped: MessageId =
            serde_json::from_str(r#""native-\u00e4""#).expect("escaped id deserializes");
        let owned: MessageId =
            serde_json::from_value(serde_json::json!("native-ä")).expect("value id deserializes");
        assert_eq!(plain, escaped);
        assert_eq!(plain, owned);
        assert_eq!(
            serde_json::to_value(plain).expect("id serializes"),
            serde_json::json!("native-ä")
        );
        assert!(serde_json::from_str::<MessageId>(r#""bad\u0000id""#).is_err());
        assert!(serde_json::from_value::<MessageId>(serde_json::json!("x".repeat(513))).is_err());
    }

    #[test]
    fn location_trailing_separator_is_preserved_exactly() {
        // Audit #176 is documented behavior, pinned here rather than fixed
        // in identity semantics: /repo and /repo/ are different keys. Any
        // normalization belongs at the adapter boundary where the harness
        // spelling is known to vary, not in LocationKey itself.
        let bare = LocationKey::try_new("/repo").expect("location");
        let slashed = LocationKey::try_new("/repo/").expect("location");
        assert_eq!(bare.as_str(), "/repo");
        assert_eq!(slashed.as_str(), "/repo/");
        assert_ne!(bare, slashed);
    }

    #[test]
    fn locations_preserve_host_spelling() {
        let windows = LocationKey::try_new(r"C:\Work\Repo").expect("windows location");
        let unix = LocationKey::try_new("/work/repo").expect("unix location");

        assert_eq!(windows.as_str(), r"C:\Work\Repo");
        assert_ne!(windows, unix);
        assert_eq!(
            LocationKey::try_new("/work/repo/").expect("trailing separator"),
            LocationKey::try_new("/work/repo/").expect("trailing separator")
        );
    }

    #[test]
    fn whitespace_only_identifiers_are_rejected() {
        for value in ["", " ", "   "] {
            assert!(
                SessionId::try_new(value).is_err(),
                "whitespace-only session id must be rejected"
            );
            assert!(
                ServerAlias::try_new(value).is_err(),
                "alias must be rejected"
            );
            assert!(
                LocationKey::try_new(value).is_err(),
                "location must be rejected"
            );
        }
        let location = LocationKey::try_new("/repo ").expect("location with content");
        assert_eq!(location.as_str(), "/repo ");
    }

    #[test]
    fn aliases_are_not_server_ids() {
        let alias = ServerAlias::try_new("buildbox").expect("alias");
        assert_eq!(alias.as_str(), "buildbox");
        assert!(ServerAlias::try_new("\n").is_err());
    }
}
