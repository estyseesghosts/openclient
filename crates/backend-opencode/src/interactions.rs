//! Translation of pending permission requests and forms.

use harness_api as domain;
use protocol_v2 as wire;
use serde_json::Value;

/// Translates a permission request. OpenCode accepts all three replies.
/// # Panics
///
/// Panics only if [`harness_api::PermissionRequest::new`] rejects the request. The decision
/// list built here is never empty, so that cannot happen.
#[must_use]
pub fn permission_request(value: &wire::PermissionRequest) -> domain::PermissionRequest {
    // OpenCode persists a rule for an always reply only when the
    // request save list scopes something; with an empty list always
    // would behave as a one-time allow, so it is not offered and no
    // persistent scope is promised. OpenCode always persists a rule
    // (the wire save scopes) when the list is non-empty.
    let (decisions, remember_scope) = if value.save.is_empty() {
        (
            vec![
                domain::PermissionReply::Once,
                domain::PermissionReply::Reject,
            ],
            None,
        )
    } else {
        (
            vec![
                domain::PermissionReply::Once,
                domain::PermissionReply::Always,
                domain::PermissionReply::Reject,
            ],
            Some(domain::PermissionScope::Persistent),
        )
    };
    domain::PermissionRequest::new(
        value.id.clone(),
        value.session_id.clone(),
        value.action.clone(),
        value.resources.clone(),
        value.save.clone(),
        value.message.clone(),
        decisions,
        remember_scope,
    )
    .expect("decisions constructed above satisfy the request invariant")
}

/// The wire form of a permission reply. Plan approvals have no
/// wire form here: OpenCode never offers them, and collapsing one
/// into `Once` would change the mode the build runs under.
#[must_use]
pub const fn wire_permission_reply(
    value: domain::PermissionReply,
) -> Option<wire::PermissionReply> {
    match value {
        domain::PermissionReply::Once => Some(wire::PermissionReply::Once),
        domain::PermissionReply::Always => Some(wire::PermissionReply::Always),
        domain::PermissionReply::Reject => Some(wire::PermissionReply::Reject),
        domain::PermissionReply::ApproveAuto | domain::PermissionReply::ApproveAsk => None,
    }
}

/// Translates a form.
#[must_use]
pub fn form_info(value: &wire::FormInfo) -> domain::FormInfo {
    domain::FormInfo {
        id: value.id.clone(),
        session_id: value.session_id.clone(),
        title: value.title.clone(),
        fields: {
            let kinds: std::collections::HashMap<&str, &str> = value
                .fields
                .iter()
                .map(|field| (field.key.as_str(), field.kind.as_str()))
                .collect();
            value
                .fields
                .iter()
                .map(|field| form_field(field, &kinds))
                .collect()
        },
    }
}

fn form_field(
    value: &wire::FormField,
    kinds: &std::collections::HashMap<&str, &str>,
) -> domain::FormField {
    domain::FormField {
        key: value.key.clone(),
        kind: value.kind.clone(),
        title: value.title.clone(),
        description: value.description.clone(),
        required: value.required,
        hidden: value.hidden,
        options: value
            .options
            .iter()
            .map(|option| domain::FormOption {
                value: option.value.clone(),
                label: option.label.clone(),
                description: option.description.clone(),
            })
            .collect(),
        multiline: value
            .extra
            .get("multiline")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        when: match value.extra.get("when") {
            None => Vec::new(),
            Some(Value::Array(conditions)) => conditions
                .iter()
                .map(|condition| form_condition(condition, kinds))
                .collect(),
            Some(_) => vec![domain::FormCondition::Invalid],
        },
        default: value
            .extra
            .get("default")
            .and_then(|default| form_default(&value.kind, default)),
        custom: value.extra.get("custom").and_then(Value::as_bool) == Some(true),
        // An external field names where the user acknowledges it;
        // dropping the URL strands them.
        url: value
            .extra
            .get("url")
            .and_then(Value::as_str)
            .map(str::to_owned),
    }
}

fn form_default(kind: &str, value: &Value) -> Option<domain::AnswerValue> {
    use domain::AnswerValue;

    match kind {
        "string" => value
            .as_str()
            .map(|value| AnswerValue::Text(value.to_owned())),
        "number" => value.as_f64().map(AnswerValue::Number),
        "integer" => value.as_i64().map(AnswerValue::Integer),
        "boolean" => value.as_bool().map(AnswerValue::Boolean),
        "multiselect" => {
            let selected = value
                .as_array()?
                .iter()
                .map(|item| item.as_str().map(str::to_owned))
                .collect::<Option<Vec<_>>>()?;
            Some(AnswerValue::List(selected))
        }
        _ => None,
    }
}

fn form_condition(
    condition: &Value,
    kinds: &std::collections::HashMap<&str, &str>,
) -> domain::FormCondition {
    use domain::AnswerValue;
    use domain::FormCondition;

    let (Some(key), Some(op), Some(value)) = (
        condition.get("key").and_then(Value::as_str),
        condition.get("op").and_then(Value::as_str),
        condition.get("value"),
    ) else {
        return FormCondition::Invalid;
    };
    let value = match value {
        Value::String(text) => AnswerValue::Text(text.clone()),
        Value::Bool(value) => AnswerValue::Boolean(*value),
        // Type the condition from the referenced field kind: a number
        // field integral default is Number(2.0), and an Integer(2)
        // condition would never equal it.
        Value::Number(value) => match kinds.get(key) {
            Some(&"integer") => match (value.as_i64(), value.as_f64()) {
                (Some(integer), _) => AnswerValue::Integer(integer),
                // Reject non-integral and out-of-range floats
                // instead of truncating or saturating them into an
                // integer nobody sent.
                (None, Some(number))
                    if number.fract() == 0.0
                        && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0)
                            .contains(&number) =>
                {
                    AnswerValue::Integer(number as i64)
                }
                _ => return FormCondition::Invalid,
            },
            Some(&"number") => match value.as_f64() {
                Some(number) => AnswerValue::Number(number),
                None => return FormCondition::Invalid,
            },
            _ => match (value.as_i64(), value.as_f64()) {
                (Some(integer), _) => AnswerValue::Integer(integer),
                (None, Some(number)) => AnswerValue::Number(number),
                _ => return FormCondition::Invalid,
            },
        },
        _ => return FormCondition::Invalid,
    };
    match op {
        "eq" => FormCondition::Equal {
            key: key.into(),
            value,
        },
        "neq" => FormCondition::NotEqual {
            key: key.into(),
            value,
        },
        _ => FormCondition::Invalid,
    }
}

/// The wire form of a submitted answer.
#[must_use]
pub fn wire_form_answer(value: &domain::FormAnswer) -> wire::FormAnswer {
    value
        .iter()
        .map(|(key, value)| {
            let value = match value {
                domain::AnswerValue::Text(text) => Value::String(text.clone()),
                domain::AnswerValue::Number(number) => Value::from(*number),
                domain::AnswerValue::Integer(number) => Value::from(*number),
                domain::AnswerValue::Boolean(flag) => Value::Bool(*flag),
                domain::AnswerValue::List(items) => Value::from(items.clone()),
            };
            (key.clone(), value)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::form_info;
    use super::permission_request;

    fn request(save: &[&str]) -> harness_api::PermissionRequest {
        let wire: protocol_v2::PermissionRequest = serde_json::from_value(json!({
            "id": "perm_1",
            "sessionID": "ses_1",
            "action": "shell",
            "resources": ["/tmp/x"],
            "save": save,
        }))
        .expect("wire request decodes");
        permission_request(&wire)
    }

    #[test]
    fn always_offered_only_when_the_server_can_save() {
        let saved = request(&["/tmp/**"]);
        assert!(saved
            .decisions
            .contains(&harness_api::PermissionReply::Always));
        assert_eq!(
            saved.remember_scope,
            Some(harness_api::PermissionScope::Persistent)
        );

        let unsavable = request(&[]);
        assert!(
            !unsavable
                .decisions
                .contains(&harness_api::PermissionReply::Always),
            "an empty save list cannot persist an always reply"
        );
        assert_eq!(unsavable.remember_scope, None);
        assert_eq!(
            unsavable.decisions,
            vec![
                harness_api::PermissionReply::Once,
                harness_api::PermissionReply::Reject
            ]
        );
    }

    #[test]
    fn condition_values_take_the_referenced_field_kind() {
        let wire: protocol_v2::FormInfo = serde_json::from_value(json!({
            "id": "frm_1",
            "sessionID": "ses_1",
            "title": "t",
            "fields": [
                {"key": "count", "type": "number"},
                {"key": "shown", "type": "boolean", "title": "Shown",
                 "when": [{"key": "count", "op": "eq", "value": 2}]}
            ]
        }))
        .expect("wire form decodes");
        let form = form_info(&wire);
        assert_eq!(
            form.fields[1].when,
            vec![harness_api::FormCondition::Equal {
                key: "count".to_owned(),
                value: harness_api::AnswerValue::Number(2.0),
            }],
            "an integral condition on a number field compares as a number"
        );
    }

    #[test]
    fn fractional_and_huge_integer_conditions_are_invalid() {
        let condition = |value: serde_json::Value| {
            let wire: protocol_v2::FormInfo = serde_json::from_value(json!({
                "id": "frm_1",
                "sessionID": "ses_1",
                "title": "t",
                "fields": [
                    {"key": "count", "type": "integer"},
                    {"key": "shown", "type": "boolean", "title": "Shown",
                     "when": [{"key": "count", "op": "eq", "value": value}]}
                ]
            }))
            .expect("wire form decodes");
            form_info(&wire).fields[1].when.clone()
        };
        assert_eq!(
            condition(json!(2.9)),
            vec![harness_api::FormCondition::Invalid],
            "a fractional value must not truncate into an integer condition"
        );
        assert_eq!(
            condition(json!(1e30)),
            vec![harness_api::FormCondition::Invalid],
            "a huge float must not saturate into an integer condition"
        );
        assert_eq!(
            condition(json!(2.0)),
            vec![harness_api::FormCondition::Equal {
                key: "count".to_owned(),
                value: harness_api::AnswerValue::Integer(2),
            }],
            "an integral float still types as an integer"
        );
    }

    #[test]
    fn external_field_url_survives_translation() {
        let wire: protocol_v2::FormInfo = serde_json::from_value(json!({
            "id": "frm_1",
            "sessionID": "ses_1",
            "title": "t",
            "fields": [
                {"key": "ack", "type": "external", "url": "https://example.test/ack"}
            ]
        }))
        .expect("wire form decodes");
        let form = form_info(&wire);
        assert_eq!(
            form.fields[0].url.as_deref(),
            Some("https://example.test/ack")
        );
    }
}
