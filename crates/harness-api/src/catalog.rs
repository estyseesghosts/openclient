use identity::IdentityError;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;

// Preserve provider spellings and validate identically on every entry path.
macro_rules! catalog_id {
    ($name:ident, $kind:literal) => {
        #[doc = concat!("An opaque ", $kind, " identifier.")]
        #[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            /// Validates an identifier without changing its spelling.
            ///
            /// # Errors
            ///
            /// Returns [`IdentityError::Empty`] for an empty value,
            /// [`IdentityError::TooLong`] above 512 bytes, and
            /// [`IdentityError::ControlCharacter`] for a control character.
            pub fn try_new(value: impl Into<String>) -> Result<Self, IdentityError> {
                let value = value.into();
                if value.is_empty() {
                    return Err(IdentityError::Empty { kind: $kind });
                }
                if value.len() > 512 {
                    return Err(IdentityError::TooLong {
                        kind: $kind,
                        max: 512,
                    });
                }
                if value.chars().any(char::is_control) {
                    return Err(IdentityError::ControlCharacter { kind: $kind });
                }
                Ok(Self(value))
            }

            /// The identifier exactly as reported by its harness.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let value = String::deserialize(deserializer)?;
                Self::try_new(value).map_err(serde::de::Error::custom)
            }
        }
    };
}

catalog_id!(ProviderId, "provider");
catalog_id!(ModelId, "model");
catalog_id!(ModelVariantId, "model variant");
catalog_id!(ReasoningEffortId, "reasoning effort");
catalog_id!(AgentId, "agent");
catalog_id!(CollaborationModeId, "collaboration mode");

/// A model's identity, including its provider when the harness supplies one.
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct ModelIdentity {
    provider: Option<ProviderId>,
    model: ModelId,
}

impl ModelIdentity {
    #[must_use]
    pub const fn new(provider: Option<ProviderId>, model: ModelId) -> Self {
        Self { provider, model }
    }

    #[must_use]
    pub const fn provider(&self) -> Option<&ProviderId> {
        self.provider.as_ref()
    }

    #[must_use]
    pub const fn model(&self) -> &ModelId {
        &self.model
    }
}

/// Distinct native model settings; a variant is not a reasoning effort.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelOption {
    Variant(ModelVariantId),
    ReasoningEffort(ReasoningEffortId),
}

/// Native role selection retains whether the harness means agent or mode.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RoleSelection {
    Agent(AgentId),
    CollaborationMode(CollaborationModeId),
}

/// State of a capability or resource, separate from its value when ready.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Availability<T> {
    /// The resource is known to be absent.
    Absent,
    /// A read is in progress and has not resolved.
    Loading,
    /// The resource cannot currently be read or used.
    Unavailable { reason: String },
    /// The harness does not support this resource.
    Unsupported { reason: String },
    /// The authoritative value is available.
    Ready(T),
}

#[cfg(test)]
mod tests {
    use super::{
        AgentId, Availability, CollaborationModeId, ModelId, ModelIdentity, ModelOption,
        ModelVariantId, ProviderId, ReasoningEffortId, RoleSelection,
    };

    #[test]
    fn provider_qualifies_model_and_roundtrips() {
        let model = ModelId::try_new("same").unwrap();
        let a = ModelIdentity::new(Some(ProviderId::try_new("a").unwrap()), model.clone());
        let b = ModelIdentity::new(Some(ProviderId::try_new("b").unwrap()), model);
        assert_ne!(a, b);
        let json = serde_json::to_string(&a).unwrap();
        assert_eq!(serde_json::from_str::<ModelIdentity>(&json).unwrap(), a);
        assert!(serde_json::from_str::<ModelId>("\"\"").is_err());
    }

    #[test]
    fn settings_and_roles_keep_their_native_meaning() {
        let variant = ModelOption::Variant(ModelVariantId::try_new("high").unwrap());
        let effort = ModelOption::ReasoningEffort(ReasoningEffortId::try_new("high").unwrap());
        assert_ne!(variant, effort);
        let agent = RoleSelection::Agent(AgentId::try_new("plan").unwrap());
        let mode = RoleSelection::CollaborationMode(CollaborationModeId::try_new("plan").unwrap());
        assert_ne!(agent, mode);
        let state = Availability::Ready(effort);
        let json = serde_json::to_string(&state).unwrap();
        assert_eq!(
            serde_json::from_str::<Availability<ModelOption>>(&json).unwrap(),
            state
        );
        assert_ne!(Availability::<ModelOption>::Absent, Availability::Loading);
    }
}
