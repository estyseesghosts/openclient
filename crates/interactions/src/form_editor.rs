//! A renderer-free editor for one pending form.
//!
//! [`FormEditorState`] owns the in-progress answers to a single form. It keeps
//! values in typed storage, validates them against the server's declared
//! fields, and tracks the submission lifecycle. The GPUI layer only mirrors
//! this state into widgets; it never becomes the source of truth. That matters
//! because a form can be replaced or become stale while its widgets are
//! mounted, and a half-written answer must survive a session switch.

use std::collections::BTreeMap;

use harness_api::AnswerValue;
use harness_api::FormAnswer;
use harness_api::FormField;
use harness_api::FormInfo;
use identity::FormId;

use crate::validate_form_answer;
use crate::validation;
use crate::FormKey;
use crate::InteractionError;
use crate::LocationFormKey;

/// Kinds this client can present and validate.
const SUPPORTED_KINDS: [&str; 6] = [
    "string",
    "number",
    "integer",
    "boolean",
    "select",
    "multiselect",
];

/// One editable answer value, before submission.
#[derive(Clone, Debug, PartialEq)]
pub enum FormValue {
    /// Free text, or a single selection whose field declares options.
    Text(String),
    /// A floating-point number.
    Number(f64),
    /// An integer number.
    Integer(i64),
    /// A true/false choice.
    Boolean(bool),
    /// One value drawn from the declared options.
    Selection(String),
    /// Zero or more values drawn from the declared options.
    MultiSelect(Vec<String>),
}

impl FormValue {
    /// Converts the value to its submitted representation.
    #[must_use]
    pub fn to_answer(&self) -> AnswerValue {
        match self {
            Self::Text(value) | Self::Selection(value) => AnswerValue::Text(value.clone()),
            Self::Number(value) => AnswerValue::Number(*value),
            Self::Integer(value) => AnswerValue::Integer(*value),
            Self::Boolean(value) => AnswerValue::Boolean(*value),
            Self::MultiSelect(values) => AnswerValue::List(values.clone()),
        }
    }
}

/// Where one form editor sits in its submission lifecycle.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FormSubmissionState {
    /// The answer is being edited and may be submitted.
    Editing,
    /// A validated answer has been dispatched; acknowledgement is pending.
    Submitting,
    /// The server settled the form; the editor is read-only.
    Settled,
    /// The user or server cancelled the form.
    Cancelled,
}

/// Which owner a form editor belongs to.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FormEditorKey {
    /// A form owned by a session.
    Session(FormKey),
    /// A form owned by a project location.
    Location(LocationFormKey),
}

/// The editable state of one pending form.
#[derive(Debug)]
pub struct FormEditorState {
    key: FormEditorKey,
    fields: Vec<FormField>,
    values: BTreeMap<String, FormValue>,
    submission: FormSubmissionState,
    last_error: Option<InteractionError>,
}

impl FormEditorState {
    /// Opens an editor for `form` under its qualified `key`.
    ///
    /// Rejects a payload whose own session or form id disagrees with
    /// the key, so an adapter mismatch cannot silently edit and answer
    /// under the wrong qualified session.
    ///
    /// # Errors
    ///
    /// Returns [`InteractionError::WrongSession`] if the payload's session differs from the key's session, and [`InteractionError::WrongForm`] if the payload's form id differs from the key's id.
    pub fn new(key: FormKey, form: &FormInfo) -> Result<Self, InteractionError> {
        if form.session_id != *key.session().session() {
            return Err(InteractionError::WrongSession);
        }
        if form.id != *key.id() {
            return Err(InteractionError::WrongForm);
        }
        Ok(Self::with_key(FormEditorKey::Session(key), form))
    }

    /// Opens an editor for a location-owned form.
    ///
    /// Rejects a payload whose form id disagrees with the key. A
    /// location form's payload session is the wire placeholder, not an
    /// owner, so only its id is checked here.
    ///
    /// # Errors
    ///
    /// Returns [`InteractionError::WrongForm`] if the payload's form id differs from the key's id.
    pub fn new_location(key: LocationFormKey, form: &FormInfo) -> Result<Self, InteractionError> {
        if form.id != *key.id() {
            return Err(InteractionError::WrongForm);
        }
        Ok(Self::with_key(FormEditorKey::Location(key), form))
    }

    fn with_key(key: FormEditorKey, form: &FormInfo) -> Self {
        let values = form
            .fields
            .iter()
            .filter(|field| SUPPORTED_KINDS.contains(&field.kind.as_str()))
            .filter_map(|field| {
                let default = field.default.as_ref()?;
                let value = match default {
                    AnswerValue::Text(value) => {
                        if field.options.iter().any(|option| option.value == *value) {
                            FormValue::Selection(value.clone())
                        } else {
                            FormValue::Text(value.clone())
                        }
                    }
                    AnswerValue::Number(value) => FormValue::Number(*value),
                    AnswerValue::Integer(value) => FormValue::Integer(*value),
                    AnswerValue::Boolean(value) => FormValue::Boolean(*value),
                    AnswerValue::List(value) => FormValue::MultiSelect(value.clone()),
                };
                Some((field.key.clone(), value))
            })
            .collect();
        Self {
            key,
            fields: form.fields.clone(),
            values,
            submission: FormSubmissionState::Editing,
            last_error: None,
        }
    }

    /// Qualified identity of the form being edited.
    #[must_use]
    pub const fn key(&self) -> &FormEditorKey {
        &self.key
    }

    /// The session form id, when this editor is session-owned.
    #[must_use]
    pub fn session_form_id(&self) -> Option<&FormId> {
        match &self.key {
            FormEditorKey::Session(key) => Some(key.id()),
            FormEditorKey::Location(_) => None,
        }
    }

    /// The location form id, when this editor is location-owned.
    #[must_use]
    pub fn location_form_id(&self) -> Option<&FormId> {
        match &self.key {
            FormEditorKey::Session(_) => None,
            FormEditorKey::Location(key) => Some(key.id()),
        }
    }

    /// Declared fields in server order.
    #[must_use]
    pub fn fields(&self) -> &[FormField] {
        &self.fields
    }

    /// Current value for one field key.
    #[must_use]
    pub fn value(&self, key: &str) -> Option<&FormValue> {
        self.values.get(key)
    }

    /// Submission lifecycle position.
    #[must_use]
    pub const fn submission(&self) -> FormSubmissionState {
        self.submission
    }

    /// Validation or dispatch error from the most recent attempt.
    #[must_use]
    pub fn last_error(&self) -> Option<&InteractionError> {
        self.last_error.as_ref()
    }

    /// Field kinds this editor cannot present, paired with their field keys.
    pub fn unsupported_fields(&self) -> impl Iterator<Item = (&str, &str)> {
        self.fields
            .iter()
            .filter(|field| !SUPPORTED_KINDS.contains(&field.kind.as_str()))
            .map(|field| (field.key.as_str(), field.kind.as_str()))
    }

    /// Sets a free-text value.
    ///
    /// A select field takes free text here too, for its custom-text
    /// answer when it allows one; validation still rejects text it did
    /// not declare.
    ///
    /// # Errors
    ///
    /// Returns [`InteractionError::NotFound`] once the form is settled or cancelled, [`InteractionError::AlreadyAnswering`] while an answer is in flight, [`InteractionError::UnknownField`] if no field has `key`, [`InteractionError::UnsupportedFieldKind`] if the field's kind is not supported, and [`InteractionError::WrongType`] if the field is not a string or select field.
    pub fn set_text(&mut self, key: &str, value: String) -> Result<(), InteractionError> {
        self.require_kinds(key, &["string", "select"], "string or select")?;
        self.values.insert(key.to_owned(), FormValue::Text(value));
        Ok(())
    }

    /// Sets a floating-point value.
    ///
    /// # Errors
    ///
    /// Returns [`InteractionError::NotFound`] once the form is settled or cancelled, [`InteractionError::AlreadyAnswering`] while an answer is in flight, [`InteractionError::UnknownField`] if no field has `key`, [`InteractionError::UnsupportedFieldKind`] if the field's kind is not supported, and [`InteractionError::WrongType`] if the field is not a number field.
    pub fn set_number(&mut self, key: &str, value: f64) -> Result<(), InteractionError> {
        self.require_kind(key, "number")?;
        self.values.insert(key.to_owned(), FormValue::Number(value));
        Ok(())
    }

    /// Sets an integer value.
    ///
    /// # Errors
    ///
    /// Returns [`InteractionError::NotFound`] once the form is settled or cancelled, [`InteractionError::AlreadyAnswering`] while an answer is in flight, [`InteractionError::UnknownField`] if no field has `key`, [`InteractionError::UnsupportedFieldKind`] if the field's kind is not supported, and [`InteractionError::WrongType`] if the field is not an integer field.
    pub fn set_integer(&mut self, key: &str, value: i64) -> Result<(), InteractionError> {
        self.require_kind(key, "integer")?;
        self.values
            .insert(key.to_owned(), FormValue::Integer(value));
        Ok(())
    }

    /// Sets a boolean value.
    ///
    /// # Errors
    ///
    /// Returns [`InteractionError::NotFound`] once the form is settled or cancelled, [`InteractionError::AlreadyAnswering`] while an answer is in flight, [`InteractionError::UnknownField`] if no field has `key`, [`InteractionError::UnsupportedFieldKind`] if the field's kind is not supported, and [`InteractionError::WrongType`] if the field is not a boolean field.
    pub fn set_boolean(&mut self, key: &str, value: bool) -> Result<(), InteractionError> {
        self.require_kind(key, "boolean")?;
        self.values
            .insert(key.to_owned(), FormValue::Boolean(value));
        Ok(())
    }

    /// Selects one declared option for a string or select field.
    ///
    /// # Errors
    ///
    /// Returns [`InteractionError::NotFound`] once the form is settled or cancelled, [`InteractionError::AlreadyAnswering`] while an answer is in flight, [`InteractionError::UnknownField`] if no field has `key`, [`InteractionError::UnsupportedFieldKind`] if the field's kind is not supported, [`InteractionError::WrongType`] if the field is not a string or select field, and [`InteractionError::InvalidOption`] if `value` is not a declared option and the field does not accept custom values.
    pub fn set_selection(&mut self, key: &str, value: String) -> Result<(), InteractionError> {
        let field = self.require_kinds(key, &["string", "select"], "string or select")?;
        self.require_option(field, &value)?;
        self.values
            .insert(key.to_owned(), FormValue::Selection(value));
        Ok(())
    }

    /// Replaces the selected options of a multiselect field.
    ///
    /// # Errors
    ///
    /// Returns [`InteractionError::NotFound`] once the form is settled or cancelled, [`InteractionError::AlreadyAnswering`] while an answer is in flight, [`InteractionError::UnknownField`] if no field has `key`, [`InteractionError::UnsupportedFieldKind`] if the field's kind is not supported, [`InteractionError::WrongType`] if the field is not a multiselect field, and [`InteractionError::InvalidOption`] if any value is not a declared option and the field does not accept custom values.
    pub fn set_multiselect(
        &mut self,
        key: &str,
        values: Vec<String>,
    ) -> Result<(), InteractionError> {
        let field = self.require_kind(key, "multiselect")?;
        for value in &values {
            self.require_option(field, value)?;
        }
        self.values
            .insert(key.to_owned(), FormValue::MultiSelect(values));
        Ok(())
    }

    /// Adds or removes one option of a multiselect field.
    ///
    /// # Errors
    ///
    /// Returns [`InteractionError::NotFound`] once the form is settled or cancelled, [`InteractionError::AlreadyAnswering`] while an answer is in flight, [`InteractionError::UnknownField`] if no field has `key`, [`InteractionError::UnsupportedFieldKind`] if the field's kind is not supported, [`InteractionError::WrongType`] if the field is not a multiselect field, and [`InteractionError::InvalidOption`] if `value` is not a declared option and the field does not accept custom values.
    pub fn toggle_multiselect(&mut self, key: &str, value: String) -> Result<(), InteractionError> {
        let field = self.require_kind(key, "multiselect")?;
        self.require_option(field, &value)?;
        let mut values = match self.values.get(key) {
            Some(FormValue::MultiSelect(values)) => values.clone(),
            _ => Vec::new(),
        };
        if let Some(position) = values.iter().position(|item| item == &value) {
            values.remove(position);
        } else {
            values.push(value);
        }
        self.values
            .insert(key.to_owned(), FormValue::MultiSelect(values));
        Ok(())
    }

    /// Clears one field's answer.
    ///
    /// # Errors
    ///
    /// Returns [`InteractionError::NotFound`] once the form is settled or cancelled, [`InteractionError::AlreadyAnswering`] while an answer is in flight, and [`InteractionError::UnknownField`] if no field has `key`.
    pub fn clear(&mut self, key: &str) -> Result<(), InteractionError> {
        self.ensure_editable()?;
        if !self.fields.iter().any(|field| field.key == key) {
            return Err(InteractionError::UnknownField {
                key: key.to_owned(),
            });
        }
        self.values.remove(key);
        Ok(())
    }

    /// Builds the answer from the values that were set.
    #[must_use]
    pub fn answer(&self) -> FormAnswer {
        self.values
            .iter()
            .map(|(key, value)| (key.clone(), value.to_answer()))
            .collect()
    }

    /// Validates the current answer without changing the submission state.
    ///
    /// # Errors
    ///
    /// Returns the first failure from `validate_form_answer`: a missing or
    /// empty required field, a value of the wrong type or outside a field's
    /// declared options, an answer key that names no field, an invalid
    /// visibility condition, or an active external field this client cannot
    /// complete.
    pub fn validate(&self) -> Result<(), InteractionError> {
        validate_form_answer(&self.fields, &self.answer())
    }

    /// Returns fields visible for the editor's current values in schema order.
    ///
    /// # Errors
    ///
    /// Returns [`InteractionError::InvalidCondition`] if a field's visibility condition cannot be evaluated against the current values.
    pub fn visible_fields(&self) -> Result<Vec<&FormField>, InteractionError> {
        let active = validation::active_fields(&self.fields, &self.answer())?;
        Ok(self
            .fields
            .iter()
            .filter(|field| !field.hidden && active.contains(field.key.as_str()))
            .collect())
    }

    /// Validates and begins submission, returning the answer to dispatch.
    ///
    /// A failed validation is recorded in [`Self::last_error`] and leaves the
    /// editor in [`FormSubmissionState::Editing`] so the user can correct it.
    /// A second call while an answer is in flight is rejected instead of
    /// dispatching a duplicate.
    ///
    /// # Errors
    ///
    /// Returns [`InteractionError::NotFound`] once the form is settled or cancelled, [`InteractionError::AlreadyAnswering`] while an answer is in flight, or the first validation failure described in [`Self::validate`]. A validation failure is also stored in [`Self::last_error`].
    pub fn begin_submit(&mut self) -> Result<FormAnswer, InteractionError> {
        self.ensure_editable()?;
        let answer = match validation::prepare_form_answer(&self.fields, self.answer()) {
            Ok(answer) => answer,
            Err(error) => {
                self.last_error = Some(error.clone());
                return Err(error);
            }
        };
        self.last_error = None;
        self.submission = FormSubmissionState::Submitting;
        Ok(answer)
    }

    /// Records a validation or ownership error for display.
    ///
    /// This does not change the lifecycle; [`Self::submit_failed`] uses it when
    /// a dispatched answer is rejected.
    pub fn record_error(&mut self, error: InteractionError) {
        self.last_error = Some(error);
    }

    /// Records that a dispatched answer was rejected, allowing a retry.
    pub fn submit_failed(&mut self, error: InteractionError) {
        if self.submission == FormSubmissionState::Submitting {
            self.submission = FormSubmissionState::Editing;
        }
        self.record_error(error);
    }

    /// Marks the form settled after acknowledgement.
    pub fn settle(&mut self) {
        self.submission = FormSubmissionState::Settled;
        self.last_error = None;
    }

    /// Cancels the form, making the editor read-only.
    pub fn cancel(&mut self) {
        self.submission = FormSubmissionState::Cancelled;
        self.last_error = None;
    }

    fn ensure_editable(&self) -> Result<(), InteractionError> {
        match self.submission {
            FormSubmissionState::Editing => Ok(()),
            FormSubmissionState::Submitting => Err(InteractionError::AlreadyAnswering),
            FormSubmissionState::Settled | FormSubmissionState::Cancelled => {
                Err(InteractionError::NotFound)
            }
        }
    }

    fn field(&self, key: &str) -> Option<&FormField> {
        self.fields.iter().find(|field| field.key == key)
    }

    fn require_kind(&self, key: &str, kind: &str) -> Result<&FormField, InteractionError> {
        self.require_kinds(key, &[kind], kind)
    }

    fn require_kinds(
        &self,
        key: &str,
        kinds: &[&str],
        expected: &str,
    ) -> Result<&FormField, InteractionError> {
        self.ensure_editable()?;
        let field = self
            .field(key)
            .ok_or_else(|| InteractionError::UnknownField {
                key: key.to_owned(),
            })?;
        if !SUPPORTED_KINDS.contains(&field.kind.as_str()) {
            return Err(InteractionError::UnsupportedFieldKind {
                key: key.to_owned(),
                kind: field.kind.clone(),
            });
        }
        if !kinds.contains(&field.kind.as_str()) {
            return Err(InteractionError::WrongType {
                key: key.to_owned(),
                expected: expected.to_owned(),
            });
        }
        Ok(field)
    }

    fn require_option(&self, field: &FormField, value: &str) -> Result<(), InteractionError> {
        if field.custom || field.options.iter().any(|option| option.value == value) {
            Ok(())
        } else {
            Err(InteractionError::InvalidOption {
                key: field.key.clone(),
                option: value.to_owned(),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use harness_api::AnswerValue;
    use identity::FormId;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::FormEditorState;
    use super::FormSubmissionState;
    use super::FormValue;
    use crate::FormKey;
    use crate::InteractionError;

    fn form(body: &str) -> harness_api::FormInfo {
        let wire = serde_json::from_str(body).expect("form fixture should decode");
        backend_opencode::form_info(&wire)
    }

    fn key() -> FormKey {
        let session = SessionKey::new(
            ServerId::new(),
            SessionId::try_new("ses_editor").expect("session id"),
        );
        FormKey::new(session, FormId::try_new("frm_editor").expect("form id"))
    }

    const TYPED: &str = r#"{
      "id": "frm_editor",
      "sessionID": "ses_editor",
      "title": "Choose",
      "fields": [
        {"key":"title","type":"string","title":"Title","required":true},
        {"key":"count","type":"number"},
        {"key":"retries","type":"integer"},
        {"key":"force","type":"boolean"},
        {"key":"mode","type":"string","options":[
          {"value":"fast","label":"Fast"},{"value":"safe","label":"Safe"}]},
        {"key":"flags","type":"multiselect","options":[
          {"value":"a","label":"A"},{"value":"b","label":"B"}]}
      ]
    }"#;

    #[test]
    fn fields_keep_server_order() {
        let editor = FormEditorState::new(key(), &form(TYPED)).expect("editor matches its key");
        let keys: Vec<&str> = editor
            .fields()
            .iter()
            .map(|field| field.key.as_str())
            .collect();
        assert_eq!(
            keys,
            ["title", "count", "retries", "force", "mode", "flags"]
        );
    }

    #[test]
    fn conditional_fields_cascade_and_inactive_values_are_omitted() {
        let form = form(
            r#"{
              "id":"frm_editor","sessionID":"ses_editor","title":"Scope",
              "fields":[
                {"key":"advanced","type":"boolean"},
                {"key":"detail","type":"string","required":true,"multiline":true,
                 "when":[{"key":"advanced","op":"eq","value":true}]},
                {"key":"reason","type":"string","required":true,
                 "when":[{"key":"detail","op":"neq","value":"none"}]}
              ]
            }"#,
        );
        let mut editor = FormEditorState::new(key(), &form).expect("editor matches its key");
        assert_eq!(editor.visible_fields().unwrap().len(), 1);
        editor.set_boolean("advanced", true).unwrap();
        assert_eq!(editor.visible_fields().unwrap().len(), 2);
        assert!(matches!(
            editor.validate(),
            Err(InteractionError::MissingField { key }) if key == "detail"
        ));
        editor.set_text("detail", "λ\nsecond line".into()).unwrap();
        assert_eq!(editor.visible_fields().unwrap().len(), 3);
        editor.set_text("reason", "needed".into()).unwrap();
        editor.set_boolean("advanced", false).unwrap();
        assert_eq!(editor.visible_fields().unwrap().len(), 1);
        let answer = editor.begin_submit().unwrap();
        assert_eq!(answer.len(), 1);
        assert_eq!(answer.get("advanced"), Some(&AnswerValue::Boolean(false)));
    }

    #[test]
    fn malformed_conditions_block_submission() {
        let form = form(
            r#"{
              "id":"frm_editor","sessionID":"ses_editor","title":"Scope",
              "fields":[{"key":"reason","type":"string",
                         "when":[{"key":"undeclared","op":"invalid","value":true}]}]
            }"#,
        );
        let mut editor = FormEditorState::new(key(), &form).expect("editor matches its key");
        assert_eq!(
            editor.begin_submit(),
            Err(InteractionError::InvalidCondition {
                key: "reason".into()
            })
        );
    }

    #[test]
    fn defaults_and_custom_choices_keep_exact_wire_values() {
        let form = form(
            r#"{
              "id":"frm_editor","sessionID":"ses_editor","title":"Options",
              "fields":[
                {"key":"scope","type":"string","default":"local",
                 "options":[{"value":"local","label":"This workspace"}]},
                {"key":"labels","type":"multiselect","custom":true,
                 "default":["initial"],"options":[{"value":"usual","label":"Usual"}]},
                {"key":"note","type":"string","default":""},
                {"key":"enabled","type":"boolean","default":false}
              ]
            }"#,
        );
        let mut editor = FormEditorState::new(key(), &form).expect("editor matches its key");
        assert_eq!(
            editor.value("scope"),
            Some(&FormValue::Selection("local".into()))
        );
        editor.set_text("scope", "This workspace".into()).unwrap();
        assert!(matches!(
            editor.validate(),
            Err(InteractionError::InvalidOption { key, .. }) if key == "scope"
        ));
        editor.set_selection("scope", "local".into()).unwrap();
        editor.set_multiselect("labels", vec!["λ".into()]).unwrap();
        assert_eq!(
            editor.answer().get("note"),
            Some(&AnswerValue::Text(String::new()))
        );
        editor.clear("note").unwrap();
        let answer = editor.begin_submit().unwrap();
        assert!(!answer.contains_key("note"));
        assert_eq!(answer.get("enabled"), Some(&AnswerValue::Boolean(false)));
        assert_eq!(
            answer.get("labels"),
            Some(&AnswerValue::List(vec!["λ".into()]))
        );
    }

    #[test]
    fn typed_setters_build_the_wire_answer() {
        let mut editor = FormEditorState::new(key(), &form(TYPED)).expect("editor matches its key");
        editor
            .set_text("title", "hello".into())
            .expect("text should be accepted");
        editor
            .set_number("count", 2.5)
            .expect("number should be accepted");
        editor
            .set_integer("retries", 3)
            .expect("integer should be accepted");
        editor
            .set_boolean("force", true)
            .expect("boolean should be accepted");
        editor
            .set_selection("mode", "safe".into())
            .expect("selection should be accepted");
        editor
            .set_multiselect("flags", vec!["a".into(), "b".into()])
            .expect("multiselect should be accepted");

        assert_eq!(
            editor.answer(),
            [
                ("title", AnswerValue::Text("hello".into())),
                ("count", AnswerValue::Number(2.5)),
                ("retries", AnswerValue::Integer(3)),
                ("force", AnswerValue::Boolean(true)),
                ("mode", AnswerValue::Text("safe".into())),
                ("flags", AnswerValue::List(vec!["a".into(), "b".into()])),
            ]
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect::<harness_api::FormAnswer>()
        );
        assert_eq!(
            editor.value("title"),
            Some(&FormValue::Text("hello".into()))
        );
    }

    #[test]
    fn toggle_multiselect_adds_then_removes_an_option() {
        let mut editor = FormEditorState::new(key(), &form(TYPED)).expect("editor matches its key");
        editor
            .toggle_multiselect("flags", "a".into())
            .expect("first toggle should add");
        assert_eq!(
            editor.value("flags"),
            Some(&FormValue::MultiSelect(vec!["a".into()]))
        );
        editor
            .toggle_multiselect("flags", "b".into())
            .expect("second toggle should add");
        editor
            .toggle_multiselect("flags", "a".into())
            .expect("third toggle should remove");
        assert_eq!(
            editor.value("flags"),
            Some(&FormValue::MultiSelect(vec!["b".into()]))
        );
    }

    #[test]
    fn a_setter_rejects_the_wrong_field_kind() {
        let mut editor = FormEditorState::new(key(), &form(TYPED)).expect("editor matches its key");
        assert_eq!(
            editor.set_boolean("title", true),
            Err(InteractionError::WrongType {
                key: "title".into(),
                expected: "boolean".into()
            })
        );
        assert_eq!(
            editor.set_text("missing", "x".into()),
            Err(InteractionError::UnknownField {
                key: "missing".into()
            })
        );
    }

    #[test]
    fn selections_must_be_declared_options() {
        let mut editor = FormEditorState::new(key(), &form(TYPED)).expect("editor matches its key");
        assert_eq!(
            editor.set_selection("mode", "turbo".into()),
            Err(InteractionError::InvalidOption {
                key: "mode".into(),
                option: "turbo".into()
            })
        );
        assert_eq!(
            editor.set_multiselect("flags", vec!["c".into()]),
            Err(InteractionError::InvalidOption {
                key: "flags".into(),
                option: "c".into()
            })
        );
        assert!(editor.value("mode").is_none());
    }

    #[test]
    fn a_select_field_takes_a_declared_choice_or_custom_text() {
        let body = r#"{
          "id": "frm_editor",
          "sessionID": "ses_editor",
          "title": "Continue?",
          "fields": [
            {"key":"answer","type":"select","required":true,
             "options":[{"value":"approve","label":"Approve"},
                        {"value":"reject","label":"Reject"}]}
          ]
        }"#;
        let mut editor = FormEditorState::new(key(), &form(body)).expect("editor matches its key");
        assert!(editor.unsupported_fields().next().is_none());
        assert_eq!(
            editor.set_selection("answer", "maybe".into()),
            Err(InteractionError::InvalidOption {
                key: "answer".into(),
                option: "maybe".into()
            })
        );
        editor
            .set_selection("answer", "approve".into())
            .expect("a declared choice should be accepted");
        let answer = editor.begin_submit().expect("answer should validate");
        assert_eq!(
            answer.get("answer"),
            Some(&AnswerValue::Text("approve".into()))
        );

        let custom_body = r#"{
          "id": "frm_editor",
          "sessionID": "ses_editor",
          "title": "Continue?",
          "fields": [
            {"key":"answer","type":"select","required":true,"custom":true,
             "options":[{"value":"approve","label":"Approve"},
                        {"value":"reject","label":"Reject"}]}
          ]
        }"#;
        let mut editor =
            FormEditorState::new(key(), &form(custom_body)).expect("editor matches its key");
        editor
            .set_text("answer", "my own answer".into())
            .expect("custom text should be accepted");
        let answer = editor.begin_submit().expect("answer should validate");
        assert_eq!(
            answer.get("answer"),
            Some(&AnswerValue::Text("my own answer".into()))
        );
    }

    #[test]
    fn set_text_stores_unoffered_text_on_a_non_custom_select_but_submission_rejects_it() {
        // The setter/validator asymmetry is deliberate: set_text is the free-text
        // entry point and stores what was typed, exactly as it does for a
        // string field with options. Validation, not the setter, is what
        // rejects text the field did not declare.
        let body = r#"{
          "id": "frm_editor",
          "sessionID": "ses_editor",
          "title": "Continue?",
          "fields": [
            {"key":"answer","type":"select","required":true,
             "options":[{"value":"approve","label":"Approve"},
                        {"value":"reject","label":"Reject"}]}
          ]
        }"#;
        let mut editor = FormEditorState::new(key(), &form(body)).expect("editor matches its key");
        assert_eq!(editor.set_text("answer", "maybe".into()), Ok(()));
        let expected = InteractionError::InvalidOption {
            key: "answer".into(),
            option: "maybe".into(),
        };
        assert_eq!(editor.validate(), Err(expected.clone()));
        assert_eq!(editor.begin_submit(), Err(expected));
        assert_eq!(editor.submission(), FormSubmissionState::Editing);
    }

    #[test]
    fn a_missing_required_field_blocks_submission() {
        let mut editor = FormEditorState::new(key(), &form(TYPED)).expect("editor matches its key");
        assert_eq!(
            editor.begin_submit(),
            Err(InteractionError::MissingField {
                key: "title".into()
            })
        );
        assert_eq!(editor.submission(), FormSubmissionState::Editing);
        assert!(editor.last_error().is_some());
    }

    #[test]
    fn an_empty_required_field_blocks_submission() {
        let mut editor = FormEditorState::new(key(), &form(TYPED)).expect("editor matches its key");
        editor
            .set_text("title", "   ".into())
            .expect("text should be accepted");
        assert_eq!(
            editor.begin_submit(),
            Err(InteractionError::MissingField {
                key: "title".into()
            })
        );
    }

    #[test]
    fn begin_submit_validates_and_guards_duplicate_dispatch() {
        let mut editor = FormEditorState::new(key(), &form(TYPED)).expect("editor matches its key");
        editor
            .set_text("title", "ok".into())
            .expect("text should be accepted");
        let answer = editor.begin_submit().expect("answer should validate");
        assert_eq!(answer.get("title"), Some(&AnswerValue::Text("ok".into())));
        assert_eq!(editor.submission(), FormSubmissionState::Submitting);
        assert_eq!(
            editor.begin_submit(),
            Err(InteractionError::AlreadyAnswering)
        );
        assert_eq!(
            editor.set_text("title", "later".into()),
            Err(InteractionError::AlreadyAnswering)
        );
    }

    #[test]
    fn a_failed_dispatch_allows_a_retry_then_settles() {
        let mut editor = FormEditorState::new(key(), &form(TYPED)).expect("editor matches its key");
        editor
            .set_text("title", "ok".into())
            .expect("text should be accepted");
        editor.begin_submit().expect("answer should validate");
        editor.submit_failed(InteractionError::StaleTarget);
        assert_eq!(editor.submission(), FormSubmissionState::Editing);
        assert_eq!(editor.last_error(), Some(&InteractionError::StaleTarget));

        editor.begin_submit().expect("retry should validate");
        editor.settle();
        assert_eq!(editor.submission(), FormSubmissionState::Settled);
        assert_eq!(editor.begin_submit(), Err(InteractionError::NotFound));
    }

    #[test]
    fn cancel_makes_the_editor_read_only() {
        let mut editor = FormEditorState::new(key(), &form(TYPED)).expect("editor matches its key");
        editor.cancel();
        assert_eq!(editor.submission(), FormSubmissionState::Cancelled);
        assert_eq!(
            editor.set_text("title", "x".into()),
            Err(InteractionError::NotFound)
        );
    }

    #[test]
    fn unsupported_required_fields_are_visible_and_block_submission() {
        let body = r#"{
          "id": "frm_editor",
          "sessionID": "ses_editor",
          "title": "Choose",
          "fields": [
            {"key":"future","type":"future-picker","required":true}
          ]
        }"#;
        let mut editor = FormEditorState::new(key(), &form(body)).expect("editor matches its key");
        let unsupported: Vec<(&str, &str)> = editor.unsupported_fields().collect();
        assert_eq!(unsupported, [("future", "future-picker")]);
        assert_eq!(
            editor.begin_submit(),
            Err(InteractionError::MissingField {
                key: "future".into()
            })
        );
        assert_eq!(
            editor.set_text("future", "x".into()),
            Err(InteractionError::UnsupportedFieldKind {
                key: "future".into(),
                kind: "future-picker".into()
            })
        );
    }

    #[test]
    fn hidden_fields_do_not_block_submission() {
        let body = r#"{
          "id": "frm_editor",
          "sessionID": "ses_editor",
          "title": "Choose",
          "fields": [
            {"key":"hidden","type":"string","required":true,"hidden":true},
            {"key":"shown","type":"string","required":true}
          ]
        }"#;
        let mut editor = FormEditorState::new(key(), &form(body)).expect("editor matches its key");
        editor
            .set_text("shown", "yes".into())
            .expect("text should be accepted");
        let answer = editor
            .begin_submit()
            .expect("hidden field should be ignored");
        assert_eq!(answer.get("shown"), Some(&AnswerValue::Text("yes".into())));
        assert!(!answer.contains_key("hidden"));
    }

    #[test]
    fn clear_removes_a_choice_before_submission() {
        let mut editor = FormEditorState::new(key(), &form(TYPED)).expect("editor matches its key");
        editor
            .set_selection("mode", "fast".into())
            .expect("selection should be accepted");
        editor.clear("mode").expect("clear should succeed");
        assert!(editor.value("mode").is_none());
        assert!(!editor.answer().contains_key("mode"));
    }
    #[test]
    fn an_editor_whose_form_names_another_session_is_rejected() {
        let body = r#"{
          "id": "frm_other",
          "sessionID": "ses_someone_else",
          "title": "Foreign",
          "fields": [{"key":"title","type":"string","required":true}]
        }"#;
        let foreign = form(body);
        // key() names ses_editor/frm_editor; the payload names another
        // session and another form, so construction must refuse it.
        let error =
            FormEditorState::new(key(), &foreign).expect_err("mismatched editor must be rejected");
        assert_eq!(error, InteractionError::WrongSession);
    }
}
