//! Requests a harness holds open until a person answers.

use std::collections::BTreeMap;

use identity::FormId;
use identity::PermissionId;
use identity::SessionId;

/// A pending request to allow an action.
#[derive(Clone, Debug, PartialEq)]
pub struct PermissionRequest {
    /// Request identity.
    pub id: PermissionId,
    /// Owning session.
    pub session_id: SessionId,
    /// Requested action.
    pub action: String,
    /// Resources the action touches.
    pub resources: Vec<String>,
    /// Patterns an `Always` reply would remember.
    pub save: Vec<String>,
    /// Explanation, when supplied.
    pub message: Option<String>,
    /// The replies this request accepts. No other reply may be sent.
    pub decisions: Vec<PermissionReply>,
}

/// One answer to a permission request.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum PermissionReply {
    /// Allow this occurrence.
    Once,
    /// Allow and remember.
    Always,
    /// Refuse.
    Reject,
}

/// A pending form.
#[derive(Clone, Debug, PartialEq)]
pub struct FormInfo {
    /// Form identity.
    pub id: FormId,
    /// Owning session.
    pub session_id: SessionId,
    /// Heading.
    pub title: String,
    /// Fields in declared order.
    pub fields: Vec<FormField>,
}

/// One declared field.
#[derive(Clone, Debug, PartialEq)]
pub struct FormField {
    /// Answer key.
    pub key: String,
    /// Declared type name. A client must refuse to answer one it cannot
    /// validate.
    pub kind: String,
    /// Label.
    pub title: Option<String>,
    /// Help text.
    pub description: Option<String>,
    /// Whether an answer is required.
    pub required: bool,
    /// Whether the field is hidden.
    pub hidden: bool,
    /// Declared choices.
    pub options: Vec<FormOption>,
    /// Whether free text may span lines.
    pub multiline: bool,
    /// All conditions must match earlier active fields.
    pub when: Vec<FormCondition>,
    /// The initial answer supplied by the backend, when present.
    pub default: Option<AnswerValue>,
    /// Whether a choice field accepts values beyond its declared options.
    pub custom: bool,
}

/// A visibility condition on an earlier answer.
#[derive(Clone, Debug, PartialEq)]
pub enum FormCondition {
    /// Matches an equal scalar or a matching entry in a multiselect answer.
    Equal { key: String, value: AnswerValue },
    /// Matches a supplied answer without the specified value.
    NotEqual { key: String, value: AnswerValue },
    /// The adapter received an invalid or unsupported condition.
    Invalid,
}

/// One declared choice.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FormOption {
    /// Submitted value.
    pub value: String,
    /// Label.
    pub label: String,
    /// Help text.
    pub description: Option<String>,
}

/// One submitted value.
#[derive(Clone, Debug, PartialEq)]
pub enum AnswerValue {
    /// Free text or one choice.
    Text(String),
    /// A floating-point number.
    Number(f64),
    /// An integer.
    Integer(i64),
    /// A true/false choice.
    Boolean(bool),
    /// Several choices.
    List(Vec<String>),
}

/// A submitted answer, keyed by field.
pub type FormAnswer = BTreeMap<String, AnswerValue>;
