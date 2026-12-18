use std::sync::Arc;

use identity::IdentityError;
use identity::ServerId;
use identity::SessionKey;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;

/// The protocol family assigned to a persisted connection.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessKind {
    OpenCode,
    Codex,
    Amaretto,
}

/// The immutable harness assignment for a locally generated server identity.
///
/// Profile storage must reject reusing a server ID with a different kind. This
/// value alone cannot enforce uniqueness across persisted profiles.
#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub struct ConnectionIdentity {
    server: ServerId,
    harness: HarnessKind,
}

impl ConnectionIdentity {
    #[must_use]
    pub const fn new(server: ServerId, harness: HarnessKind) -> Self {
        Self { server, harness }
    }

    #[must_use]
    pub const fn server(&self) -> ServerId {
        self.server
    }

    #[must_use]
    pub const fn harness(&self) -> HarnessKind {
        self.harness
    }
}

// A native identifier is opaque: do not apply any provider-specific prefix or
// filesystem normalization. Deserialize through the same checks as construction.
macro_rules! native_id {
    ($name:ident, $kind:literal, $storage:ty, $bound:ident<$parameter:ty>, $value:ident => $convert:expr) => {
        #[doc = concat!("A session-qualified native ", $kind, " identifier.")]
        #[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
        pub struct $name {
            session: SessionKey,
            #[serde(serialize_with = "serialize_native")]
            native: $storage,
        }

        impl $name {
            /// Validates the native identifier without changing its spelling.
            ///
            /// # Errors
            ///
            /// Returns [`IdentityError::Empty`] for an empty value,
            /// [`IdentityError::TooLong`] above 512 bytes, and
            /// [`IdentityError::ControlCharacter`] for a control character.
            pub fn try_new(
                session: SessionKey,
                native: impl $bound<$parameter>,
            ) -> Result<Self, IdentityError> {
                let $value = native;
                let native: $storage = $convert;
                if native.is_empty() {
                    return Err(IdentityError::Empty { kind: $kind });
                }
                if native.len() > 512 {
                    return Err(IdentityError::TooLong {
                        kind: $kind,
                        max: 512,
                    });
                }
                if native.chars().any(char::is_control) {
                    return Err(IdentityError::ControlCharacter { kind: $kind });
                }
                Ok(Self { session, native })
            }

            #[must_use]
            pub const fn session(&self) -> &SessionKey {
                &self.session
            }

            #[must_use]
            pub fn native(&self) -> &str {
                &self.native
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                #[derive(Deserialize)]
                struct Fields {
                    session: SessionKey,
                    native: String,
                }
                let fields = Fields::deserialize(deserializer)?;
                Self::try_new(fields.session, fields.native).map_err(serde::de::Error::custom)
            }
        }
    };
}

native_id!(TurnId, "turn", String, Into<String>, value => value.into());
native_id!(MessageId, "message", Arc<str>, AsRef<str>, value => Arc::from(value.as_ref()));
native_id!(NativeEventId, "event", Arc<str>, AsRef<str>, value => Arc::from(value.as_ref()));

fn serialize_native<T: AsRef<str>, S: Serializer>(
    native: &T,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(native.as_ref())
}

impl MessageId {
    /// Qualifies an already validated upstream message identity.
    #[must_use]
    pub fn from_upstream(session: SessionKey, native: &identity::MessageId) -> Self {
        Self {
            session,
            native: native.shared_spelling(),
        }
    }
}

/// A session-qualified item, optionally scoped to a native turn.
///
/// Clones share one allocation: stores and projections key several maps on it.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ItemId(Arc<ItemParts>);

#[derive(Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
struct ItemParts {
    session: SessionKey,
    turn: Option<TurnId>,
    #[serde(serialize_with = "serialize_native")]
    native: Arc<str>,
}

impl Serialize for ItemId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

/// Failure to construct an item identity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ItemIdError {
    /// The turn belongs to another session.
    ForeignTurn,
    /// The native item identifier is invalid.
    InvalidNative(IdentityError),
}

impl std::fmt::Display for ItemIdError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ForeignTurn => formatter.write_str("item turn belongs to another session"),
            Self::InvalidNative(error) => write!(formatter, "{error}"),
        }
    }
}

impl std::error::Error for ItemIdError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidNative(error) => Some(error),
            Self::ForeignTurn => None,
        }
    }
}

impl ItemId {
    /// Creates an item identity, rejecting a turn from another session.
    ///
    /// # Errors
    ///
    /// Returns [`ItemIdError::ForeignTurn`] when `turn` belongs to another
    /// session, and [`ItemIdError::InvalidNative`] when `native` is empty, longer
    /// than 512 bytes, or contains a control character.
    pub fn try_new(
        session: SessionKey,
        turn: Option<TurnId>,
        native: impl AsRef<str>,
    ) -> Result<Self, ItemIdError> {
        if turn.as_ref().is_some_and(|turn| turn.session() != &session) {
            return Err(ItemIdError::ForeignTurn);
        }
        let native = native.as_ref();
        if native.is_empty() {
            return Err(ItemIdError::InvalidNative(IdentityError::Empty {
                kind: "item",
            }));
        }
        if native.len() > 512 {
            return Err(ItemIdError::InvalidNative(IdentityError::TooLong {
                kind: "item",
                max: 512,
            }));
        }
        if native.chars().any(char::is_control) {
            return Err(ItemIdError::InvalidNative(
                IdentityError::ControlCharacter { kind: "item" },
            ));
        }
        Ok(Self(Arc::new(ItemParts {
            session,
            turn,
            native: Arc::from(native),
        })))
    }

    /// Identifies a message-backed item with the same session and spelling.
    #[must_use]
    pub fn from_message(message: &MessageId) -> Self {
        Self(Arc::new(ItemParts {
            session: message.session.clone(),
            turn: None,
            native: message.native.clone(),
        }))
    }

    #[must_use]
    pub fn session(&self) -> &SessionKey {
        &self.0.session
    }

    #[must_use]
    pub fn turn(&self) -> Option<&TurnId> {
        self.0.turn.as_ref()
    }

    #[must_use]
    pub fn native(&self) -> &str {
        &self.0.native
    }
}

impl<'de> Deserialize<'de> for ItemId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Fields {
            session: SessionKey,
            turn: Option<TurnId>,
            native: String,
        }
        let fields = Fields::deserialize(deserializer)?;
        Self::try_new(fields.session, fields.turn, fields.native).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::{ConnectionIdentity, HarnessKind, ItemId, TurnId};

    #[test]
    fn native_ids_are_qualified_and_preserve_spelling() {
        let first = SessionKey::new(ServerId::new(), SessionId::try_new("same").unwrap());
        let second = SessionKey::new(ServerId::new(), SessionId::try_new("same").unwrap());
        let a = ItemId::try_new(first, None, "native/Ä").unwrap();
        let b = ItemId::try_new(second, None, "native/Ä").unwrap();
        assert_ne!(a, b);
        let encoded = serde_json::to_string(&a).unwrap();
        assert_eq!(serde_json::from_str::<ItemId>(&encoded).unwrap(), a);
        assert_eq!(a.native(), "native/Ä");
    }

    #[test]
    fn message_backed_items_share_validated_spelling_and_preserve_wire_shape() {
        let session = SessionKey::new(ServerId::new(), SessionId::try_new("session").unwrap());
        let upstream = identity::MessageId::try_new("native/Ä").unwrap();
        let message = super::MessageId::from_upstream(session.clone(), &upstream);
        let item = ItemId::from_message(&message);
        assert!(std::sync::Arc::ptr_eq(&message.native, &item.0.native));
        assert!(std::sync::Arc::ptr_eq(
            &message.native,
            &upstream.shared_spelling()
        ));
        assert_eq!(
            item,
            ItemId::try_new(session.clone(), None, "native/Ä").unwrap()
        );
        assert_eq!(
            serde_json::to_value(&message).unwrap(),
            serde_json::json!({"session": session, "native": "native/Ä"})
        );
        assert_eq!(
            serde_json::from_value::<ItemId>(serde_json::to_value(&item).unwrap()).unwrap(),
            item
        );
        assert!(identity::MessageId::try_new("x".repeat(513)).is_err());
    }

    #[test]
    fn item_turn_scope_distinguishes_items_and_rejects_foreign_turns() {
        let session = SessionKey::new(ServerId::new(), SessionId::try_new("same").unwrap());
        let other = SessionKey::new(ServerId::new(), SessionId::try_new("same").unwrap());
        let first = TurnId::try_new(session.clone(), "one").unwrap();
        let second = TurnId::try_new(session.clone(), "two").unwrap();
        let a = ItemId::try_new(session.clone(), Some(first.clone()), "item").unwrap();
        let b = ItemId::try_new(session.clone(), Some(second), "item").unwrap();
        assert_ne!(a, b);
        let encoded = serde_json::to_string(&a).unwrap();
        assert_eq!(serde_json::from_str::<ItemId>(&encoded).unwrap(), a);
        assert!(ItemId::try_new(other.clone(), Some(first.clone()), "item").is_err());
        let value = serde_json::json!({"session": other, "turn": first, "native": "item"});
        assert!(serde_json::from_value::<ItemId>(value).is_err());
    }

    #[test]
    fn deserialization_rejects_invalid_native_ids() {
        let session = SessionKey::new(ServerId::new(), SessionId::try_new("same").unwrap());
        let value = serde_json::json!({"session": session, "native": ""});
        assert!(serde_json::from_value::<TurnId>(value).is_err());
    }

    #[test]
    fn identical_native_ids_from_different_harnesses_stay_apart() {
        let connections = [HarnessKind::OpenCode, HarnessKind::Codex]
            .map(|kind| ConnectionIdentity::new(ServerId::new(), kind));
        let samples = connections.map(|connection| {
            let session = SessionKey::new(connection.server(), SessionId::try_new("same").unwrap());
            let turn = TurnId::try_new(session, "native-turn").unwrap();
            serde_json::to_string(&(connection, turn)).unwrap()
        });
        assert_ne!(samples[0], samples[1]);
        for (sample, kind) in samples.iter().zip(["open_code", "codex"]) {
            assert!(
                sample.contains(&format!("\"harness\":\"{kind}\"")),
                "{sample}"
            );
            let (connection, turn): (ConnectionIdentity, TurnId) =
                serde_json::from_str(sample).unwrap();
            assert_eq!(turn.session().server(), connection.server());
            assert_eq!(turn.native(), "native-turn");
        }
    }

    #[test]
    fn item_id_error_preserves_its_cause() {
        // Regression for OC-13#15.
        use std::error::Error as _;
        let session = SessionKey::new(ServerId::new(), SessionId::try_new("same").unwrap());
        let error = ItemId::try_new(session, None, "").expect_err("empty native id");
        assert!(error.source().is_some());
        assert!(matches!(error, super::ItemIdError::InvalidNative(_)));
    }

    #[test]
    fn connection_kind_roundtrips_without_reinterpreting_server() {
        let open = ConnectionIdentity::new(ServerId::new(), HarnessKind::OpenCode);
        let codex = ConnectionIdentity::new(ServerId::new(), HarnessKind::Codex);
        assert_ne!(open.server(), codex.server());
        let encoded = serde_json::to_string(&open).unwrap();
        assert_eq!(
            serde_json::from_str::<ConnectionIdentity>(&encoded).unwrap(),
            open
        );
    }
}
