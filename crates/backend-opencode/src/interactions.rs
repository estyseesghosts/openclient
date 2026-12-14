//! Translation of pending permission requests and forms.

use harness_api as domain;
use protocol_v2 as wire;
use serde_json::Value;

/// Translates a permission request. OpenCode accepts all three replies.
#[must_use]
pub fn permission_request(value: &wire::PermissionRequest) -> domain::PermissionRequest {
    domain::PermissionRequest {
        id: value.id.clone(),
        session_id: value.session_id.clone(),
        action: value.action.clone(),
        resources: value.resources.clone(),
        save: value.save.clone(),
        message: value.message.clone(),
        decisions: vec![
            domain::PermissionReply::Once,
            domain::PermissionReply::Always,
            domain::PermissionReply::Reject,
        ],
        // OpenCode `always` persists a rule (the wire `save` scopes).
        remember_scope: Some(domain::PermissionScope::Persistent),
    }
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
        fields: value.fields.iter().map(form_field).collect(),
    }
}

fn form_field(value: &wire::FormField) -> domain::FormField {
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
            Some(Value::Array(conditions)) => conditions.iter().map(form_condition).collect(),
            Some(_) => vec![domain::FormCondition::Invalid],
        },
        default: value
            .extra
            .get("default")
            .and_then(|default| form_default(&value.kind, default)),
        custom: value.extra.get("custom").and_then(Value::as_bool) == Some(true),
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

fn form_condition(condition: &Value) -> domain::FormCondition {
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
        Value::Number(value) => match (value.as_i64(), value.as_f64()) {
            (Some(integer), _) => AnswerValue::Integer(integer),
            (None, Some(number)) => AnswerValue::Number(number),
            _ => return FormCondition::Invalid,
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
