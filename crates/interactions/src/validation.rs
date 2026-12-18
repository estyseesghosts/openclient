//! Form-answer validation.
//!
//! Validation is a pure function over the server-declared fields and the
//! submitted answer. It stays out of the interaction store so the store owns
//! records and tickets, not schema rules.

use std::collections::HashSet;

use crate::InteractionError;
use harness_api::AnswerValue;
use harness_api::FormAnswer;
use harness_api::FormCondition;
use harness_api::FormField;

/// Validates the answer against the fields the server declared.
///
/// Every supplied value is checked against its declared type, including
/// optional fields: an optional field may be omitted, but a supplied value of
/// the wrong type is rejected. Multiselect values must be strings drawn from
/// the declared options. A `select` value must be one declared option, or
/// free text where the field allows custom values; a select with no declared
/// options and no custom text has no valid answer. Unknown field kinds are
/// rejected when required or when a value was supplied because this client
/// cannot claim schema validity.
/// Extra answer keys are rejected so a typo cannot silently submit a field the
/// server will ignore. Hidden and inactive fields are skipped before any
/// kind dispatch, including external fields: an active, visible external
/// field rejects the whole form whether or not it was answered, because
/// this client cannot perform the external action. A hidden or inactive
/// external field carries no answer and must not block the rest of the
/// form, matching how prepare_form_answer drops inactive values.
///
/// # Errors
///
/// Returns the first failing rule: a missing or empty required field, a value of the wrong type or outside a field's declared options, an answer key that names no field, an invalid visibility condition, or an active external field this client cannot complete.
pub fn validate_form_answer(
    fields: &[FormField],
    answer: &FormAnswer,
) -> Result<(), InteractionError> {
    let active = active_fields(fields, answer)?;
    validate_active_answer(fields, answer, &active)
}

/// Validates an answer and drops values for fields whose conditions are false.
pub(crate) fn prepare_form_answer(
    fields: &[FormField],
    mut answer: FormAnswer,
) -> Result<FormAnswer, InteractionError> {
    let active = active_fields(fields, &answer)?;
    validate_active_answer(fields, &answer, &active)?;
    answer.retain(|key, _| active.contains(key.as_str()));
    Ok(answer)
}

pub(crate) fn active_fields<'a>(
    fields: &'a [FormField],
    answer: &FormAnswer,
) -> Result<HashSet<&'a str>, InteractionError> {
    let mut declared = HashSet::new();
    let mut active = HashSet::new();
    for field in fields {
        let mut matches = true;
        for condition in &field.when {
            let (key, expected, equal) = match condition {
                FormCondition::Equal { key, value } => (key, value, true),
                FormCondition::NotEqual { key, value } => (key, value, false),
                FormCondition::Invalid => {
                    return Err(InteractionError::InvalidCondition {
                        key: field.key.clone(),
                    });
                }
            };
            if !declared.contains(key.as_str()) {
                return Err(InteractionError::InvalidCondition {
                    key: field.key.clone(),
                });
            }
            matches &= active.contains(key.as_str())
                && answer
                    .get(key)
                    .is_some_and(|value| condition_matches(value, expected) == equal);
        }
        if declared.contains(field.key.as_str()) {
            return Err(InteractionError::DuplicateField {
                key: field.key.clone(),
            });
        }
        declared.insert(field.key.as_str());
        if matches {
            active.insert(field.key.as_str());
        }
    }
    Ok(active)
}

fn condition_matches(answer: &AnswerValue, expected: &AnswerValue) -> bool {
    match (answer, expected) {
        (AnswerValue::List(values), AnswerValue::Text(expected)) => values.contains(expected),
        (AnswerValue::Integer(integer), AnswerValue::Number(number))
        | (AnswerValue::Number(number), AnswerValue::Integer(integer)) => {
            (i64::MIN as f64..-(i64::MIN as f64)).contains(number)
                && number.fract() == 0.0
                && *integer == *number as i64
        }
        _ => answer == expected,
    }
}

fn validate_active_answer(
    fields: &[FormField],
    answer: &FormAnswer,
    active: &HashSet<&str>,
) -> Result<(), InteractionError> {
    for key in answer.keys() {
        if !fields.iter().any(|field| &field.key == key) {
            return Err(InteractionError::UnknownField { key: key.clone() });
        }
    }
    for field in fields {
        if field.hidden || !active.contains(field.key.as_str()) {
            continue;
        }
        if field.kind == "external" {
            return Err(InteractionError::ExternalAction {
                key: field.key.clone(),
            });
        }
        let value = answer.get(&field.key);
        if matches!(value, Some(AnswerValue::Number(number)) if !number.is_finite()) {
            return Err(InteractionError::WrongType {
                key: field.key.clone(),
                expected: "a finite number".into(),
            });
        }
        if field.required {
            match value {
                None => {
                    return Err(InteractionError::MissingField {
                        key: field.key.clone(),
                    });
                }
                Some(AnswerValue::Text(value)) if value.trim().is_empty() => {
                    return Err(InteractionError::MissingField {
                        key: field.key.clone(),
                    });
                }
                Some(AnswerValue::List(values)) if values.is_empty() => {
                    return Err(InteractionError::MissingField {
                        key: field.key.clone(),
                    });
                }
                Some(_) => {}
            }
        }
        let Some(value) = value else {
            continue;
        };
        match field.kind.as_str() {
            "string" | "select" => {
                let AnswerValue::Text(text) = value else {
                    return Err(InteractionError::WrongType {
                        key: field.key.clone(),
                        expected: field.kind.clone(),
                    });
                };
                // A string with no declared options is free text. A select
                // always names a choice, so with no declared options and no
                // custom text nothing it could carry is valid.
                if !field.custom
                    && (field.kind == "select" || !field.options.is_empty())
                    && !field.options.iter().any(|option| option.value == *text)
                {
                    return Err(InteractionError::InvalidOption {
                        key: field.key.clone(),
                        option: text.clone(),
                    });
                }
            }
            "number" => {
                if !matches!(value, AnswerValue::Number(_) | AnswerValue::Integer(_)) {
                    return Err(InteractionError::WrongType {
                        key: field.key.clone(),
                        expected: "number".into(),
                    });
                }
            }
            "integer" => {
                if !matches!(value, AnswerValue::Integer(_)) {
                    return Err(InteractionError::WrongType {
                        key: field.key.clone(),
                        expected: "integer".into(),
                    });
                }
            }
            "boolean" => {
                if !matches!(value, AnswerValue::Boolean(_)) {
                    return Err(InteractionError::WrongType {
                        key: field.key.clone(),
                        expected: "boolean".into(),
                    });
                }
            }
            "multiselect" => {
                let AnswerValue::List(values) = value else {
                    return Err(InteractionError::WrongType {
                        key: field.key.clone(),
                        expected: "multiselect string array".into(),
                    });
                };
                for option in values {
                    if !field.custom && !field.options.iter().any(|known| known.value == *option) {
                        return Err(InteractionError::InvalidOption {
                            key: field.key.clone(),
                            option: option.clone(),
                        });
                    }
                }
            }
            other => {
                return Err(InteractionError::UnsupportedFieldKind {
                    key: field.key.clone(),
                    kind: other.to_owned(),
                });
            }
        }
    }
    Ok(())
}
