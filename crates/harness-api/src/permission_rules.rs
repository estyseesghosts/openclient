//! Permission rules: what a harness allows, denies or asks about, read-only.
//!
//! A ruleset is not a policy. A policy says how a harness behaves in general
//! (whether it asks, how it sandboxes); a rule says what happens for one
//! action and resource. They answer different questions, so they stay
//! separate types.
//!
//! This is a read model only. Changing saved rules is a mutation with its own
//! target and confirmation, and lives elsewhere.

use serde::Deserialize;
use serde::Serialize;

/// What a matching rule decides.
///
/// The three effects this build names are `allow`, `deny` and `ask`. Any
/// other spelling is kept verbatim as [`PermissionEffect::Unknown`]: a future
/// effect is never guessed into one of the three, because guessing `allow`
/// would widen access.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum PermissionEffect {
    /// The action is permitted.
    Allow,
    /// The action is refused.
    Deny,
    /// The harness asks a person first.
    Ask,
    /// An effect this build does not interpret, preserved exactly.
    Unknown(String),
}

impl PermissionEffect {
    /// Reads a harness spelling. Unknown spellings are preserved, not
    /// coerced.
    #[must_use]
    pub fn from_wire(value: &str) -> Self {
        match value {
            "allow" => Self::Allow,
            "deny" => Self::Deny,
            "ask" => Self::Ask,
            other => Self::Unknown(other.to_owned()),
        }
    }

    /// The harness spelling of this effect.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Allow => "allow",
            Self::Deny => "deny",
            Self::Ask => "ask",
            Self::Unknown(other) => other,
        }
    }
}

impl Serialize for PermissionEffect {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for PermissionEffect {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Ok(Self::from_wire(&value))
    }
}

/// One rule: an effect applied to an action and a resource.
///
/// Action and resource stay strings. Each harness has its own vocabulary for
/// them (`bash`, `edit`, `*`), and a shared enum would either lag behind or
/// pretend to know a harness it does not.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[non_exhaustive]
pub struct PermissionRule {
    /// What the rule governs, in the harness's spelling.
    pub action: String,
    /// Which instance of that action, in the harness's spelling.
    pub resource: String,
    /// What happens when the rule matches.
    pub effect: PermissionEffect,
}

impl PermissionRule {
    /// Builds one rule.
    #[must_use]
    pub fn new(
        action: impl Into<String>,
        resource: impl Into<String>,
        effect: PermissionEffect,
    ) -> Self {
        Self {
            action: action.into(),
            resource: resource.into(),
            effect,
        }
    }
}

/// An ordered list of rules.
///
/// Order matters: a harness evaluates rules in sequence and a later rule can
/// override an earlier one, so the list is kept as received.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct PermissionRuleset {
    rules: Vec<PermissionRule>,
}

impl PermissionRuleset {
    /// Builds a ruleset from rules in harness order.
    #[must_use]
    pub fn new(rules: Vec<PermissionRule>) -> Self {
        Self { rules }
    }

    /// The rules in harness order.
    #[must_use]
    pub fn rules(&self) -> &[PermissionRule] {
        &self.rules
    }

    /// Whether there are no rules. An empty ruleset is a real answer, not a
    /// missing capability.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    /// How many rules there are.
    #[must_use]
    pub fn len(&self) -> usize {
        self.rules.len()
    }

    /// Takes the rules back out in harness order.
    #[must_use]
    pub fn into_rules(self) -> Vec<PermissionRule> {
        self.rules
    }
}

impl From<Vec<PermissionRule>> for PermissionRuleset {
    fn from(rules: Vec<PermissionRule>) -> Self {
        Self::new(rules)
    }
}

impl FromIterator<PermissionRule> for PermissionRuleset {
    fn from_iter<I: IntoIterator<Item = PermissionRule>>(iter: I) -> Self {
        Self::new(iter.into_iter().collect())
    }
}

impl IntoIterator for PermissionRuleset {
    type Item = PermissionRule;
    type IntoIter = std::vec::IntoIter<PermissionRule>;

    fn into_iter(self) -> Self::IntoIter {
        self.rules.into_iter()
    }
}

impl<'a> IntoIterator for &'a PermissionRuleset {
    type Item = &'a PermissionRule;
    type IntoIter = std::slice::Iter<'a, PermissionRule>;

    fn into_iter(self) -> Self::IntoIter {
        self.rules.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::PermissionEffect;
    use super::PermissionRule;
    use super::PermissionRuleset;

    #[test]
    fn every_named_effect_round_trips_through_its_wire_spelling() {
        for effect in [
            PermissionEffect::Allow,
            PermissionEffect::Deny,
            PermissionEffect::Ask,
        ] {
            let json = serde_json::to_string(&effect).expect("serialize effect");
            assert_eq!(json, format!("\"{}\"", effect.as_str()));
            assert_eq!(
                serde_json::from_str::<PermissionEffect>(&json).expect("deserialize effect"),
                effect
            );
        }
    }

    #[test]
    fn an_unknown_effect_is_preserved_instead_of_guessed() {
        let rules: PermissionRuleset = serde_json::from_str(
            r#"[{"action":"bash","resource":"*","effect":"audit"},{"action":"edit","resource":"src","effect":"allow"}]"#,
        )
        .expect("decode ruleset");
        assert_eq!(rules.len(), 2);
        assert_eq!(
            rules.rules()[0].effect,
            PermissionEffect::Unknown("audit".to_owned())
        );
        assert_eq!(rules.rules()[1].effect, PermissionEffect::Allow);
        let encoded = serde_json::to_string(&rules).expect("encode ruleset");
        assert!(
            encoded.contains("\"effect\":\"audit\""),
            "unknown effect must survive a round trip: {encoded}"
        );
    }

    #[test]
    fn an_empty_ruleset_decodes_as_empty_not_as_absent() {
        let rules: PermissionRuleset = serde_json::from_str("[]").expect("decode empty ruleset");
        assert!(rules.is_empty());
        assert_eq!(rules.len(), 0);
        assert_eq!(rules, PermissionRuleset::default());
    }

    #[test]
    fn rules_keep_their_order() {
        let rules = PermissionRuleset::new(vec![
            PermissionRule::new("bash", "*", PermissionEffect::Ask),
            PermissionRule::new("bash", "git status", PermissionEffect::Allow),
        ]);
        assert_eq!(rules.rules()[0].effect, PermissionEffect::Ask);
        assert_eq!(rules.rules()[1].effect, PermissionEffect::Allow);
    }
}
