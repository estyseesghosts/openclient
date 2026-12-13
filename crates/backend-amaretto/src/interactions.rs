//! Translation of daemon prompts into permission requests and forms.
//!
//! An approval prompt becomes a [`PermissionRequest`] whose decisions
//! are exactly the choices the daemon offered, mapped by choice id.
//! A question prompt becomes a one-field [`FormInfo`]: the field's
//! options are the daemon's choices, and a free-text answer is only
//! possible when the prompt allows text. Replies go back through
//! `session.respond`; the daemon accepts the first response only.

use amaretto_proto::client::Prompt;
use amaretto_proto::client::PromptKind;
use harness_api::AnswerValue;
use harness_api::BackendError;
use harness_api::ErrorKind;
use harness_api::FormField;
use harness_api::FormInfo;
use harness_api::FormOption;
use harness_api::PermissionReply;
use harness_api::PermissionRequest;
use identity::FormId;
use identity::PermissionId;

use identity::SessionKey;

/// The form field key a question answer is submitted under.
pub(crate) const ANSWER_KEY: &str = "answer";
/// Choice id carrying a free-text answer in `session.respond`.
pub(crate) const TEXT_CHOICE: &str = "__text";
/// Choice id cancelling a question prompt.
pub(crate) const CANCELLED_CHOICE: &str = "__cancelled";

fn invalid_id(what: &str) -> BackendError {
    BackendError::new(
        ErrorKind::Decode,
        format!("amaretto sent an invalid {what} identifier"),
    )
}

/// Maps one daemon choice id to a canonical permission reply.
fn reply_kind(choice_id: &str) -> Option<PermissionReply> {
    let id = choice_id.trim().to_ascii_lowercase();
    if id.contains("deny") || id.contains("reject") || id == "n" {
        return Some(PermissionReply::Reject);
    }
    if (id.contains("session") || id.contains("always"))
        && (id.contains("approve") || id.contains("allow") || id.contains("always"))
    {
        return Some(PermissionReply::Always);
    }
    if id.contains("approve") || id.contains("allow") || id == "once" || id == "y" {
        return Some(PermissionReply::Once);
    }
    None
}

/// Translates an approval prompt. Unknown choice ids are dropped;
/// a prompt offering nothing expressible is a decode failure.
pub(crate) fn permission_request(
    session: &SessionKey,
    prompt: &Prompt,
) -> Result<PermissionRequest, BackendError> {
    let id = PermissionId::try_new(&prompt.prompt_id).map_err(|_| invalid_id("permission"))?;
    let mut decisions: Vec<PermissionReply> = Vec::new();
    for choice in &prompt.choices {
        if let Some(kind) = reply_kind(&choice.id) {
            if !decisions.contains(&kind) {
                decisions.push(kind);
            }
        }
    }
    if decisions.is_empty() {
        return Err(BackendError::decode(
            "amaretto approval prompt offered no recognisable choice",
        ));
    }
    let save = if decisions.contains(&PermissionReply::Always) {
        if prompt.tool_call_id.is_empty() {
            Vec::new()
        } else {
            vec![prompt.tool_call_id.clone()]
        }
    } else {
        Vec::new()
    };
    let resources = if prompt.detail.is_empty() {
        Vec::new()
    } else {
        vec![prompt.detail.clone()]
    };
    Ok(PermissionRequest {
        id,
        session_id: session.session().clone(),
        action: prompt.title.clone(),
        resources,
        save,
        message: if prompt.detail.is_empty() {
            None
        } else {
            Some(prompt.detail.clone())
        },
        decisions,
    })
}

/// Translates a question prompt into a one-field form.
pub(crate) fn form_info(session: &SessionKey, prompt: &Prompt) -> Result<FormInfo, BackendError> {
    let id = FormId::try_new(&prompt.prompt_id).map_err(|_| invalid_id("form"))?;
    let options = prompt
        .choices
        .iter()
        .map(|choice| FormOption {
            value: choice.id.clone(),
            label: choice.label.clone(),
            description: None,
        })
        .collect::<Vec<_>>();
    let kind = if options.is_empty() {
        "string".to_owned()
    } else {
        "select".to_owned()
    };
    let field = FormField {
        key: ANSWER_KEY.to_owned(),
        kind,
        title: if prompt.detail.is_empty() {
            None
        } else {
            Some(prompt.detail.clone())
        },
        description: prompt.text_placeholder.clone(),
        required: true,
        hidden: false,
        options,
        multiline: false,
        when: Vec::new(),
        default: None,
        custom: prompt.allow_text,
    };
    Ok(FormInfo {
        id,
        session_id: session.session().clone(),
        title: prompt.title.clone(),
        fields: vec![field],
    })
}

/// The daemon choice id for a canonical permission reply, when the
/// prompt offers one.
pub(crate) fn choice_for_reply(prompt: &Prompt, reply: PermissionReply) -> Option<String> {
    prompt
        .choices
        .iter()
        .find(|choice| reply_kind(&choice.id) == Some(reply))
        .map(|choice| choice.id.clone())
}

/// Extracts the submitted answer text from a form answer.
pub(crate) fn answer_text(answer: &harness_api::FormAnswer) -> Result<String, BackendError> {
    let value = answer.get(ANSWER_KEY).ok_or_else(|| {
        BackendError::new(
            ErrorKind::InvalidRequest,
            "the answer names no field this form declares",
        )
    })?;
    match value {
        AnswerValue::Text(text) => Ok(text.clone()),
        AnswerValue::List(items) if items.len() == 1 => Ok(items[0].clone()),
        _ => Err(BackendError::new(
            ErrorKind::InvalidRequest,
            "an amaretto question takes one text or choice answer",
        )),
    }
}

/// Resolves submitted text to a daemon choice plus optional free text.
pub(crate) fn resolve_answer(
    prompt: &Prompt,
    submitted: &str,
) -> Result<(String, Option<String>), BackendError> {
    if prompt.choices.iter().any(|choice| choice.id == submitted) {
        return Ok((submitted.to_owned(), None));
    }
    if prompt.allow_text {
        return Ok((TEXT_CHOICE.to_owned(), Some(submitted.to_owned())));
    }
    Err(BackendError::new(
        ErrorKind::InvalidRequest,
        "the answer is not one of the choices the prompt offered",
    ))
}

/// Whether a prompt is an approval rather than a question.
pub(crate) const fn is_approval(prompt: &Prompt) -> bool {
    matches!(prompt.kind, PromptKind::Approval)
}
