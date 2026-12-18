//! Model catalog wire types.
//!
//! `GET /api/model` returns the chat models available at one location. The
//! client keeps only the fields needed to turn an assistant message's
//! `ModelRef` into its human-readable name; the catalog is presentation data,
//! not identity.

use serde::de::Error as _;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;

/// One model entry from `GET /api/model`.
///
/// At least one identifier (`modelID` or `id`) is required: an entry with
/// neither is a decode error, never an enabled model with an empty ID. A
/// missing `enabled` decodes as `false`, so an unconfirmed model is never
/// treated as confirmed for a billable request.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ModelInfo {
    /// Upstream model identifier. The server sends both `modelID` and `id`;
    /// they are kept as separate optional fields so either spelling decodes.
    #[serde(rename = "modelID", default)]
    pub model_id: Option<String>,
    /// Alternate identifier spelling.
    #[serde(default)]
    pub id: Option<String>,
    /// Provider identifier.
    #[serde(rename = "providerID")]
    pub provider_id: String,
    /// Human-readable display name, when the provider supplied one.
    #[serde(default)]
    pub name: Option<String>,
    /// Model category; the session catalog only uses `chat`.
    #[serde(rename = "type", default)]
    pub kind: Option<String>,
    /// Whether the provider currently enables this model. Missing means
    /// unconfirmed and decodes as `false`.
    #[serde(default)]
    pub enabled: bool,
    /// Canonical provider identifier, when supplied.
    #[serde(default)]
    pub canonical: Option<String>,
    /// Selectable effort/thinking variants.
    #[serde(default)]
    pub variants: Vec<ModelVariant>,
    /// Provider-declared token limits, when supplied.
    #[serde(default)]
    pub limit: Option<ModelLimit>,
}

impl<'de> Deserialize<'de> for ModelInfo {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct Wire {
            #[serde(rename = "modelID", default)]
            model_id: Option<String>,
            #[serde(default)]
            id: Option<String>,
            #[serde(rename = "providerID")]
            provider_id: String,
            #[serde(default)]
            name: Option<String>,
            #[serde(rename = "type", default)]
            kind: Option<String>,
            #[serde(default)]
            enabled: bool,
            #[serde(default)]
            canonical: Option<String>,
            #[serde(default)]
            variants: Vec<ModelVariant>,
            #[serde(default)]
            limit: Option<ModelLimit>,
        }

        let mut wire = Wire::deserialize(deserializer)?;
        // An empty identifier is absent, never a value: an empty modelID
        // must fall back to id rather than shadow it (audit2 #50).
        if wire.model_id.as_deref() == Some("") {
            wire.model_id = None;
        }
        if wire.id.as_deref() == Some("") {
            wire.id = None;
        }
        let has_identifier = [wire.model_id.as_deref(), wire.id.as_deref()]
            .into_iter()
            .flatten()
            .any(|identifier| !identifier.is_empty());
        if !has_identifier {
            return Err(D::Error::custom(
                "model entry has neither a modelID nor an id",
            ));
        }
        Ok(Self {
            model_id: wire.model_id,
            id: wire.id,
            provider_id: wire.provider_id,
            name: wire.name,
            kind: wire.kind,
            enabled: wire.enabled,
            canonical: wire.canonical,
            variants: wire.variants,
            limit: wire.limit,
        })
    }
}

/// One selectable model variant.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ModelVariant {
    /// Variant identifier passed back in `ModelRef.variant`.
    pub id: String,
}

/// Token limits reported for one model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ModelLimit {
    /// Context-window tokens.
    #[serde(default)]
    pub context: Option<u64>,
    /// Maximum input tokens.
    #[serde(default)]
    pub input: Option<u64>,
    /// Maximum output tokens.
    #[serde(default)]
    pub output: Option<u64>,
}

impl ModelInfo {
    /// The model identifier, preferring a non-empty modelID and falling
    /// back to a non-empty id.
    ///
    /// Entries are deserialized with empty identifiers normalized to absent,
    /// but this accessor also filters empties so a hand-built entry cannot
    /// shadow a real id with an empty modelID (audit2 #50).
    #[must_use]
    pub fn model_id(&self) -> &str {
        self.model_id
            .as_deref()
            .filter(|identifier| !identifier.is_empty())
            .or_else(|| {
                self.id
                    .as_deref()
                    .filter(|identifier| !identifier.is_empty())
            })
            .unwrap_or_default()
    }
}

/// `GET /api/model` response body.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ModelList {
    /// Catalog entries at the requested location.
    pub data: Vec<ModelInfo>,
}

#[cfg(test)]
mod tests {
    use super::ModelList;

    #[test]
    fn the_live_dual_id_shape_decodes_and_keeps_the_display_name() {
        let raw = r#"{
            "location": {"directory": "C:\\Users\\terezi\\workdir"},
            "data": [{
                "id": "hy4-flash-free",
                "modelID": "hy4-flash-free",
                "providerID": "opencode-go",
                "name": "Hy4 flash Free",
                "type": "chat"
            }]
        }"#;
        let list: ModelList = serde_json::from_str(raw).expect("catalog");
        assert_eq!(list.data[0].model_id(), "hy4-flash-free");
        assert_eq!(list.data[0].name.as_deref(), Some("Hy4 flash Free"));
    }

    #[test]
    fn an_id_only_entry_still_has_a_model_id() {
        let raw = r#"{"data":[{"id":"legacy","providerID":"p"}]}"#;
        let list: ModelList = serde_json::from_str(raw).expect("catalog");
        assert_eq!(list.data[0].model_id(), "legacy");
        assert!(list.data[0].name.is_none());
        assert!(
            !list.data[0].enabled,
            "missing enabled is unconfirmed, never enabled"
        );
        assert!(list.data[0].variants.is_empty());
        assert!(list.data[0].limit.is_none());
    }

    #[test]
    fn an_empty_model_id_falls_back_to_a_real_id() {
        let list: ModelList = serde_json::from_str(
            r#"{"data":[{"modelID":"","id":"real","providerID":"p","enabled":true}]}"#,
        )
        .expect("catalog with an empty modelID and a real id");
        assert_eq!(list.data[0].model_id(), "real");
        assert_eq!(list.data[0].model_id, None);
        let manual = super::ModelInfo {
            model_id: Some(String::new()),
            id: Some("manual".to_owned()),
            provider_id: "p".to_owned(),
            name: None,
            kind: None,
            enabled: true,
            canonical: None,
            variants: Vec::new(),
            limit: None,
        };
        assert_eq!(manual.model_id(), "manual");
    }
    #[test]
    fn an_entry_without_any_identifier_is_a_decode_error() {
        assert!(serde_json::from_str::<ModelList>(r#"{"data":[{"providerID":"p"}]}"#).is_err());
        assert!(serde_json::from_str::<ModelList>(
            r#"{"data":[{"modelID":"","id":"","providerID":"p"}]}"#
        )
        .is_err());
        // An explicitly enabled, identified entry still decodes as enabled.
        let list: ModelList =
            serde_json::from_str(r#"{"data":[{"modelID":"m","providerID":"p","enabled":true}]}"#)
                .expect("identified enabled entry");
        assert!(list.data[0].enabled);
    }

    #[test]
    fn variants_and_limits_decode_for_the_effort_picker() {
        let raw = r#"{"data":[{
            "id":"m","providerID":"p","enabled":true,
            "variants":[{"id":"fast"},{"id":"deep"}],
            "limit":{"context":200000,"output":8192}
        }]}"#;
        let list: ModelList = serde_json::from_str(raw).expect("catalog");
        assert_eq!(list.data[0].variants[1].id, "deep");
        let limit = list.data[0].limit.expect("limit");
        assert_eq!(limit.context, Some(200_000));
        assert_eq!(limit.output, Some(8192));
    }
}

/// Why a catalog does not offer a model reference.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ModelUnavailable {
    /// The location's model catalog has not loaded, so nothing is known.
    CatalogNotLoaded,
    /// The catalog does not list it.
    Unknown,
    /// Listed, but disabled.
    Disabled,
    /// The model exists, but not with this variant.
    UnknownVariant(String),
}

impl std::fmt::Display for ModelUnavailable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CatalogNotLoaded => formatter.write_str("the model list has not loaded"),
            Self::Unknown => formatter.write_str("the server does not offer it"),
            Self::Disabled => formatter.write_str("it is disabled on the server"),
            Self::UnknownVariant(variant) => write!(formatter, "it has no variant {variant}"),
        }
    }
}

/// Checks a model and variant against the catalog of the location it will be
/// used in. `None` means that catalog has not loaded, which never passes, so
/// a billable request never goes out with a model nobody confirmed. A variant
/// is checked against the model it is paired with, never dropped.
///
/// # Errors
///
/// Returns [`ModelUnavailable::CatalogNotLoaded`] when `catalog` is `None`,
/// [`ModelUnavailable::Unknown`] when the model id is empty or not listed under
/// its provider, [`ModelUnavailable::Disabled`] when the listed model is disabled,
/// or [`ModelUnavailable::UnknownVariant`] when the variant is not one the model
/// lists.
pub fn check_model(
    model: &crate::ModelRef,
    catalog: Option<&[ModelInfo]>,
) -> Result<(), ModelUnavailable> {
    let catalog = catalog.ok_or(ModelUnavailable::CatalogNotLoaded)?;
    if model.id.is_empty() {
        return Err(ModelUnavailable::Unknown);
    }
    let listed = catalog
        .iter()
        .find(|entry| entry.provider_id == model.provider_id && entry.model_id() == model.id)
        .ok_or(ModelUnavailable::Unknown)?;
    if !listed.enabled {
        return Err(ModelUnavailable::Disabled);
    }
    match &model.variant {
        Some(variant) if !listed.variants.iter().any(|known| &known.id == variant) => {
            Err(ModelUnavailable::UnknownVariant(variant.clone()))
        }
        _ => Ok(()),
    }
}
