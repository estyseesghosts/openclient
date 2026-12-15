//! Which model and agent a new session starts with.
//!
//! A preference is something the user set on purpose. It is distinct from what
//! the server defaults to, what the open session uses and what was recently
//! picked, none of which is ever saved as a preference by itself. How pins
//! and recent choices persist is in [`crate::model_choice`].

use harness_api::AgentInfo;
use harness_api::AgentMode;
use harness_api::ModelInfo;
use harness_api::ModelRef;
use serde::Deserialize;
use serde::Serialize;

/// A saved or explicit selection.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct SessionPreference {
    /// Model and variant.
    #[serde(default)]
    pub model: Option<ModelRef>,
    /// Agent identifier.
    #[serde(default)]
    pub agent: Option<String>,
}

impl SessionPreference {
    /// Reads a stored record. A malformed one is no preference.
    #[must_use]
    pub fn decode(stored: &str) -> Option<Self> {
        serde_json::from_str(stored).ok()
    }

    /// The stored form.
    #[must_use]
    pub fn encode(&self) -> Option<String> {
        serde_json::to_string(self).ok()
    }
}

/// Where a resolved value came from.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChoiceSource {
    /// Chosen for this creation.
    Explicit,
    /// Saved for this server and project.
    ProjectDefault,
    /// Saved for the application.
    ApplicationDefault,
    /// Left to the server.
    ServerDefault,
}

impl ChoiceSource {
    /// How a notice names the source.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Explicit => "chosen now",
            Self::ProjectDefault => "project default",
            Self::ApplicationDefault => "application default",
            Self::ServerDefault => "server default",
        }
    }
}

/// The outcome of resolution. `None` values are left to the server.
#[derive(Clone, Debug, PartialEq)]
pub struct ResolvedChoice {
    /// Model to request.
    pub model: Option<ModelRef>,
    /// Where the model came from.
    pub model_source: ChoiceSource,
    /// Agent to request.
    pub agent: Option<String>,
    /// Saved values that could not be used, in words.
    pub skipped: Vec<String>,
}

/// A model is usable only whole: an unknown variant is not silently dropped.
fn model_available(wanted: &ModelRef, catalog: &[ModelInfo]) -> bool {
    crate::model_choice::check_model(wanted, Some(catalog)).is_ok()
}

fn agent_available(wanted: &str, catalog: &[AgentInfo]) -> bool {
    catalog
        .iter()
        .any(|agent| agent.id == wanted && !agent.hidden && agent.mode != AgentMode::Subagent)
}

/// Resolves explicit, then project, then application, then server default,
/// for the model and the agent separately, against the catalogs of the
/// location the session is created in.
///
/// `models` and `agents` are each `None` while that location's list has
/// not loaded. The first value in precedence is then kept unchecked
/// rather than replaced by a lower layer or the server default; the
/// runtime refuses creation until the lists confirm it, so no other
/// model or agent is ever used in its place. An empty but loaded list
/// is different: a pin it does not contain is skipped with a notice.
#[must_use]
pub fn resolve_session_choice(
    explicit: &SessionPreference,
    project: Option<&SessionPreference>,
    application: Option<&SessionPreference>,
    models: Option<&[ModelInfo]>,
    agents: Option<&[AgentInfo]>,
) -> ResolvedChoice {
    let layers = [
        (Some(explicit), ChoiceSource::Explicit),
        (project, ChoiceSource::ProjectDefault),
        (application, ChoiceSource::ApplicationDefault),
    ];
    let mut resolved = ResolvedChoice {
        model: None,
        model_source: ChoiceSource::ServerDefault,
        agent: None,
        skipped: Vec::new(),
    };
    for (preference, source) in layers {
        let Some(preference) = preference else {
            continue;
        };
        if let Some(model) = preference
            .model
            .as_ref()
            .filter(|_| resolved.model.is_none())
        {
            if models.is_none_or(|models| model_available(model, models)) {
                resolved.model = Some(model.clone());
                resolved.model_source = source;
            } else {
                resolved.skipped.push(format!(
                    "{} {}/{} is not available here",
                    source.label(),
                    model.provider_id,
                    model.id
                ));
            }
        }
        if let Some(agent) = preference
            .agent
            .as_ref()
            .filter(|_| resolved.agent.is_none())
        {
            let agent_known = agents.is_none_or(|catalog| agent_available(agent, catalog));
            if agent_known {
                resolved.agent = Some(agent.clone());
            } else {
                resolved.skipped.push(format!(
                    "{} agent {agent} is not available here",
                    source.label()
                ));
            }
        }
    }
    resolved
}

#[cfg(test)]
mod tests {
    use super::resolve_session_choice;
    use super::ChoiceSource;
    use super::SessionPreference;

    fn preference(model: &str, variant: Option<&str>, agent: &str) -> SessionPreference {
        SessionPreference::decode(
            &serde_json::json!({
                "model": {"providerID": "p", "id": model, "variant": variant},
                "agent": agent,
            })
            .to_string(),
        )
        .expect("preference")
    }

    #[test]
    fn resolution_follows_the_order_and_never_drops_a_variant() {
        let wire: Vec<protocol_v2::ModelInfo> = serde_json::from_value(serde_json::json!([
            {"providerID": "p", "modelID": "a", "enabled": true, "variants": [{"id": "high"}]},
            {"providerID": "p", "modelID": "b", "enabled": true}
        ]))
        .expect("models");
        let models: Vec<_> = wire.iter().map(backend_opencode::model_info).collect();
        let wire: Vec<protocol_v2::AgentInfo> = serde_json::from_value(serde_json::json!([
            {"id": "build", "name": "Build", "mode": "primary"},
            {"id": "helper", "name": "Helper", "mode": "subagent"}
        ]))
        .expect("agents");
        let agents: Vec<_> = wire.iter().map(backend_opencode::agent_info).collect();
        let resolved = resolve_session_choice(
            &SessionPreference::default(),
            Some(&preference("a", Some("max"), "helper")),
            Some(&preference("b", None, "build")),
            Some(&models),
            Some(&agents),
        );
        assert_eq!(resolved.model.as_ref().map(|m| m.id.as_str()), Some("b"));
        assert_eq!(resolved.model_source, ChoiceSource::ApplicationDefault);
        assert_eq!(resolved.agent.as_deref(), Some("build"));
        assert_eq!(resolved.skipped.len(), 2);

        let none = resolve_session_choice(
            &SessionPreference::default(),
            None,
            None,
            Some(&models),
            Some(&agents),
        );
        assert_eq!(none.model, None);
        assert_eq!(none.model_source, ChoiceSource::ServerDefault);
        assert!(SessionPreference::decode("not json").is_none());

        // An unloaded list keeps the pinned model rather than falling back.
        let unloaded = resolve_session_choice(
            &SessionPreference::default(),
            Some(&preference("a", Some("max"), "build")),
            Some(&preference("b", None, "build")),
            None,
            Some(&agents),
        );
        assert_eq!(unloaded.model.as_ref().map(|m| m.id.as_str()), Some("a"));
        assert_eq!(unloaded.model_source, ChoiceSource::ProjectDefault);
        assert!(unloaded.skipped.is_empty());

        // An unloaded agent list keeps the pinned agent the same way: an
        // empty catalog used to read as absent and dropped the pin.
        let unloaded_agents = resolve_session_choice(
            &SessionPreference::default(),
            Some(&preference("a", None, "build")),
            None,
            Some(&models),
            None,
        );
        assert_eq!(unloaded_agents.agent.as_deref(), Some("build"));
        assert!(unloaded_agents.skipped.is_empty());
    }
}
