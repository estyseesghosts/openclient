//! Requests a harness holds open until a person answers.

use std::collections::BTreeMap;

use identity::FormId;
use identity::PermissionId;
use identity::SessionId;

/// A pending request to allow an action.
///
/// Fields are public because adapters and tests across the workspace
/// construct and read these values directly; the decision-list
/// invariant is owned by [`PermissionRequest::new`], which every
/// adapter producer now uses. Literal construction must call
/// [`PermissionRequest::validate`].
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
    /// Scope at which a remembering reply (`Always`) is kept, as
    /// the harness itself defines it. `None` when the request
    /// offers no remembering reply. Adapters must carry the
    /// daemon's scope here rather than the client guessing one
    /// from the reply name.
    pub remember_scope: Option<PermissionScope>,
}

/// Why a [`PermissionRequest`] could not be built.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PermissionRequestError {
    /// No reply was offered, so nobody can answer this request.
    NoDecisions,
    /// The same reply was offered twice.
    DuplicateDecision(PermissionReply),
    /// An Always reply was offered without the scope a remembered
    /// decision is kept at. (Patterns to remember are
    /// harness-specific: OpenCode carries them in `save`, while
    /// daemon-side grants such as Amaretto's carry none.)
    AlwaysWithoutScope,
}

impl std::fmt::Display for PermissionRequestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoDecisions => f.write_str("permission request offers no decisions"),
            Self::DuplicateDecision(reply) => {
                write!(f, "permission request offers {reply:?} twice")
            }
            Self::AlwaysWithoutScope => f.write_str("an Always reply requires a remember scope"),
        }
    }
}
impl std::error::Error for PermissionRequestError {}

impl PermissionRequest {
    /// Builds a request, rejecting empty or duplicated decision lists
    /// and an Always reply with no remember scope (OC-13#13).
    ///
    /// # Errors
    ///
    /// Returns [`PermissionRequestError`] for an empty or duplicated decision
    /// list, or an Always reply with no remember scope; see [`Self::validate`].
    #[expect(
        clippy::too_many_arguments,
        reason = "one argument per field of the permission request wire shape"
    )]
    pub fn new(
        id: PermissionId,
        session_id: SessionId,
        action: String,
        resources: Vec<String>,
        save: Vec<String>,
        message: Option<String>,
        decisions: Vec<PermissionReply>,
        remember_scope: Option<PermissionScope>,
    ) -> Result<Self, PermissionRequestError> {
        let request = Self {
            id,
            session_id,
            action,
            resources,
            save,
            message,
            decisions,
            remember_scope,
        };
        request.validate()?;
        Ok(request)
    }

    /// Rejects a request no valid reply can satisfy.
    ///
    /// # Errors
    ///
    /// Returns [`PermissionRequestError::NoDecisions`] when no reply is offered,
    /// [`PermissionRequestError::DuplicateDecision`] when a reply is repeated,
    /// and [`PermissionRequestError::AlwaysWithoutScope`] when Always has no
    /// remember scope.
    pub fn validate(&self) -> Result<(), PermissionRequestError> {
        if self.decisions.is_empty() {
            return Err(PermissionRequestError::NoDecisions);
        }
        for (index, decision) in self.decisions.iter().enumerate() {
            if self.decisions[..index].contains(decision) {
                return Err(PermissionRequestError::DuplicateDecision(*decision));
            }
        }
        if self.decisions.contains(&PermissionReply::Always) && self.remember_scope.is_none() {
            return Err(PermissionRequestError::AlwaysWithoutScope);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use identity::ServerId;

    #[test]
    fn permission_request_validation_rejects_unanswerable_requests() {
        // Regression for OC-13#13.
        let build =
            |decisions: Vec<PermissionReply>, save: Vec<String>, scope: Option<PermissionScope>| {
                PermissionRequest::new(
                    PermissionId::try_new("perm_1").expect("id"),
                    SessionId::try_new("ses_1").expect("session"),
                    "shell".into(),
                    vec!["/tmp".into()],
                    save,
                    None,
                    decisions,
                    scope,
                )
            };
        let _ = ServerId::new();
        assert!(matches!(
            build(vec![], vec![], None),
            Err(PermissionRequestError::NoDecisions)
        ));
        assert!(matches!(
            build(
                vec![PermissionReply::Once, PermissionReply::Once],
                vec![],
                None
            ),
            Err(PermissionRequestError::DuplicateDecision(
                PermissionReply::Once
            ))
        ));
        assert!(matches!(
            build(vec![PermissionReply::Always], vec!["/tmp/**".into()], None),
            Err(PermissionRequestError::AlwaysWithoutScope)
        ));
        assert!(build(
            vec![PermissionReply::Always, PermissionReply::Reject],
            vec!["/tmp/**".into()],
            Some(PermissionScope::Session),
        )
        .is_ok());
        assert!(build(
            vec![PermissionReply::Once, PermissionReply::Reject],
            vec![],
            None,
        )
        .is_ok());
        // Daemon-side grants (Amaretto) remember without client patterns.
        assert!(build(
            vec![PermissionReply::Always, PermissionReply::Reject],
            vec![],
            Some(PermissionScope::Session),
        )
        .is_ok());
    }
}

/// How long a remembered permission lasts, in the harness's terms.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum PermissionScope {
    /// The current turn only.
    Turn,
    /// The rest of the owning session.
    Session,
    /// Persisted beyond the session, in the harness's rule store.
    Persistent,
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
    /// Approve a proposed plan and hand off to building with
    /// automatic permissions. Distinct from `ApproveAsk`: the
    /// mode the next build turns run under is part of the choice,
    /// so collapsing both into `Once` would silently change it.
    ApproveAuto,
    /// Approve a proposed plan and hand off to building while
    /// asking before changes. See `ApproveAuto`.
    ApproveAsk,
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
    /// External acknowledgment URL for an external field, when the
    /// server supplied one. None for ordinary fields.
    pub url: Option<String>,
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
