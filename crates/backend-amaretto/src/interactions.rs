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
use harness_api::PermissionScope;
use identity::FormId;
use identity::PermissionId;

use identity::SessionKey;

/// The form field key a question answer is submitted under.
pub(crate) const ANSWER_KEY: &str = "answer";
/// Choice id carrying a free-text answer in `session.respond`.
pub(crate) const TEXT_CHOICE: &str = "__text";
/// Largest free-text answer the daemon accepts, in bytes (DX-03).
/// The daemon refuses an empty text and one past this bound.
pub(crate) const MAX_TEXT_ANSWER_BYTES: usize = 8_192;

fn invalid_id(what: &str) -> BackendError {
    BackendError::new(
        ErrorKind::Decode,
        format!("amaretto sent an invalid {what} identifier"),
    )
}

/// Maps one daemon choice id to a canonical permission reply.
///
/// Matching is exact, on the daemon's own ids. Substring matching
/// is what collapsed `approve_auto` and `approve_ask` into `Once`
/// and guessed scopes from names: a choice the daemon offered
/// under a different id is dropped, never reinterpreted.
fn reply_kind(choice_id: &str) -> Option<PermissionReply> {
    match choice_id {
        "approve_once" | "allow_once" | "once" | "y" => Some(PermissionReply::Once),
        "approve_session" | "allow_session" => Some(PermissionReply::Always),
        "approve_auto" => Some(PermissionReply::ApproveAuto),
        "approve_ask" => Some(PermissionReply::ApproveAsk),
        "deny" | "reject" | "n" => Some(PermissionReply::Reject),
        _ => None,
    }
}

/// The scope a daemon choice remembers at, when it remembers.
/// `approve_session` grants for the rest of the session only;
/// the daemon computes the grant key server-side, so the client
/// carries the scope and invents no saved pattern.
fn scope_for(choice_id: &str) -> Option<PermissionScope> {
    match choice_id {
        "approve_session" | "allow_session" => Some(PermissionScope::Session),
        _ => None,
    }
}

/// Translates an approval prompt. Unknown choice ids are dropped;
/// a prompt offering nothing expressible is a decode failure.
///
/// Two offered choices can map to one reply kind (for example
/// `approve_once` and `allow_once` both mean `Once`). Decisions
/// carry kinds only, so the duplicate kind is offered once and
/// [`choice_for_reply`] resolves a reply to the first choice in
/// prompt order that carries it: first offered wins, explicitly.
pub(crate) fn permission_request(
    session: &SessionKey,
    prompt: &Prompt,
) -> Result<PermissionRequest, BackendError> {
    let id = PermissionId::try_new(&prompt.prompt_id).map_err(|_| invalid_id("permission"))?;
    let mut decisions: Vec<PermissionReply> = Vec::new();
    for choice in &prompt.choices {
        if let Some(kind) = reply_kind(&choice.id) {
            // Dedupe on kind alone: decisions carry kinds only, so
            // a distinct choice carrying an already-offered kind
            // leaves that kind offered once. No (kind, choice id)
            // set is kept: it never influenced the output, because
            // choice_for_reply already resolves a reply to the
            // first matching choice in prompt order (see the
            // first-wins rule above).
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
    // The daemon computes its session grant server-side; there is
    // no client-side pattern to save, and inventing one (the tool
    // call id) would claim a scope the daemon never granted. The
    // scope itself travels on the request, from the choice id.
    let remember_scope = prompt
        .choices
        .iter()
        .find_map(|choice| scope_for(&choice.id));
    let save = Vec::new();
    let resources = if prompt.detail.is_empty() {
        Vec::new()
    } else {
        vec![prompt.detail.clone()]
    };
    PermissionRequest::new(
        id,
        session.session().clone(),
        prompt.title.clone(),
        resources,
        save,
        if prompt.detail.is_empty() {
            None
        } else {
            Some(prompt.detail.clone())
        },
        decisions,
        remember_scope,
    )
    .map_err(|error| BackendError::decode(format!("approval prompt is not answerable: {error}")))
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
    // A choice question is a `string` field with options, the shape
    // clients render for enumerated text (Codex's string enums do the
    // same). Amaretto's own `select` kind is not a declared field type
    // here, and a client that cannot render it freezes the turn.
    let field = FormField {
        key: ANSWER_KEY.to_owned(),
        kind: "string".to_owned(),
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
        url: None,
    };
    Ok(FormInfo {
        id,
        session_id: session.session().clone(),
        title: prompt.title.clone(),
        fields: vec![field],
    })
}

/// The daemon choice id for a canonical permission reply, when the
/// prompt offers one. When several offered choices carry the same
/// kind, the first in prompt order wins, matching the dedupe rule
/// in [`permission_request`].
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
        // The daemon accepts 1..=8192 bytes of free text and
        // refuses anything else (DX-03), which a round trip would
        // surface as a misleading "already answered" conflict.
        // Refuse here instead, before anything is sent.
        if submitted.is_empty() || submitted.len() > MAX_TEXT_ANSWER_BYTES {
            return Err(BackendError::new(
                ErrorKind::InvalidRequest,
                format!("a free-text answer must be between 1 and {MAX_TEXT_ANSWER_BYTES} bytes"),
            ));
        }
        return Ok((TEXT_CHOICE.to_owned(), Some(submitted.to_owned())));
    }
    Err(BackendError::new(
        ErrorKind::InvalidRequest,
        "the answer is not one of the choices the prompt offered",
    ))
}

/// The cancel-like choice a question prompt itself offers, when it
/// offers one. This mirrors the real client's own rule: a choice
/// whose id names cancel, or whose label is a cancel action. The
/// daemon accepts such a listed choice like any other; it refuses
/// the reserved cancelled id from clients outright, so a cancel
/// with no listed choice cannot be sent as a response.
pub(crate) fn cancel_choice(prompt: &Prompt) -> Option<String> {
    prompt
        .choices
        .iter()
        .find(|choice| {
            let label = choice.label.trim().to_ascii_lowercase();
            choice.id.to_ascii_lowercase().contains("cancel")
                || label == "cancel"
                || label.starts_with("cancel ")
                || label.starts_with("cancel(")
        })
        .map(|choice| choice.id.clone())
}

/// Whether a prompt is an approval rather than a question.
pub(crate) const fn is_approval(prompt: &Prompt) -> bool {
    matches!(prompt.kind, PromptKind::Approval)
}

#[cfg(test)]
mod tests {
    use amaretto_proto::client::Prompt;
    use amaretto_proto::client::PromptKind;
    use amaretto_proto::events::PromptChoice;
    use harness_api::FormInfo;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::cancel_choice;
    use super::choice_for_reply;
    use super::form_info;
    use super::permission_request;
    use super::resolve_answer;

    fn session() -> SessionKey {
        SessionKey::new(
            ServerId::new(),
            SessionId::try_new("s-choice-test").expect("valid session id"),
        )
    }

    fn question(choices: &[(&str, &str)], allow_text: bool) -> Prompt {
        Prompt {
            prompt_id: "p-choice".to_owned(),
            tool_call_id: "call_choice".to_owned(),
            title: "Pick one".to_owned(),
            detail: "the detail".to_owned(),
            choices: choices
                .iter()
                .map(|(id, label)| PromptChoice {
                    id: (*id).to_owned(),
                    key: String::new(),
                    label: (*label).to_owned(),
                })
                .collect(),
            kind: PromptKind::Question,
            allow_text,
            text_placeholder: None,
            timeout_s: None,
            via_child: None,
        }
    }

    fn form(prompt: &Prompt) -> FormInfo {
        form_info(&session(), prompt).expect("question translates to a form")
    }

    fn approval(choices: &[(&str, &str)]) -> Prompt {
        let mut prompt = question(choices, false);
        prompt.kind = PromptKind::Approval;
        prompt
    }

    #[test]
    fn plan_choices_stay_distinct_instead_of_collapsing_to_once() {
        let prompt = approval(&[
            ("approve_auto", "Approve and build (auto mode)"),
            ("approve_ask", "Approve and build (ask before changes)"),
            ("reject", "Reject"),
        ]);
        let request = permission_request(&session(), &prompt).expect("approval translates");
        assert_eq!(
            request.decisions,
            vec![
                harness_api::PermissionReply::ApproveAuto,
                harness_api::PermissionReply::ApproveAsk,
                harness_api::PermissionReply::Reject,
            ]
        );
        assert_eq!(
            choice_for_reply(&prompt, harness_api::PermissionReply::ApproveAuto).as_deref(),
            Some("approve_auto")
        );
        assert_eq!(
            choice_for_reply(&prompt, harness_api::PermissionReply::ApproveAsk).as_deref(),
            Some("approve_ask")
        );
        assert_eq!(request.remember_scope, None);
    }

    #[test]
    fn a_session_grant_carries_the_daemons_scope_and_saves_nothing() {
        let prompt = approval(&[
            ("approve_once", "Allow once"),
            ("approve_session", "Allow for this session"),
            ("deny", "Deny"),
        ]);
        let request = permission_request(&session(), &prompt).expect("approval translates");
        assert_eq!(
            request.decisions,
            vec![
                harness_api::PermissionReply::Once,
                harness_api::PermissionReply::Always,
                harness_api::PermissionReply::Reject,
            ]
        );
        assert_eq!(
            request.remember_scope,
            Some(harness_api::PermissionScope::Session),
            "the daemon's session scope travels on the request"
        );
        assert!(
            request.save.is_empty(),
            "no pattern is invented client-side: {:?}",
            request.save
        );
        assert_eq!(
            choice_for_reply(&prompt, harness_api::PermissionReply::Always).as_deref(),
            Some("approve_session")
        );
    }

    #[test]
    fn lookalike_choice_ids_are_not_reinterpreted_by_substring() {
        let prompt = approval(&[
            ("xapprove_once", "Allow once-ish"),
            ("approve_once_evil", "Allow once-ish"),
            ("never_deny", "Never"),
        ]);
        let error =
            permission_request(&session(), &prompt).expect_err("no exact daemon choice translates");
        assert_eq!(error.kind, harness_api::ErrorKind::Decode);
    }

    #[test]
    fn choice_ids_match_exactly_not_trimmed_or_lowercased() {
        let prompt = approval(&[
            (" Approve_Once ", "Allow once-ish"),
            ("APPROVE_ONCE", "Allow once-ish"),
        ]);
        let error = permission_request(&session(), &prompt)
            .expect_err("lookalike ids are not the exact daemon ids");
        assert_eq!(error.kind, harness_api::ErrorKind::Decode);
        assert_eq!(
            choice_for_reply(&prompt, harness_api::PermissionReply::Once),
            None,
            "exact matching resolves nothing for the lookalikes"
        );
    }

    #[test]
    // Characterization test pinning the documented first-wins
    // rule, not a regression test: this passed before the dedupe
    // cleanup too, because decisions were already deduped by kind
    // and choice_for_reply already took the first match. It guards
    // the rule against a future change, not a past bug.
    fn pins_first_wins_rule_for_distinct_choices_sharing_a_kind() {
        let prompt = approval(&[
            ("allow_once", "Allow this once (quick)"),
            ("approve_once", "Allow once"),
            ("deny", "Deny"),
        ]);
        let request = permission_request(&session(), &prompt).expect("approval translates");
        assert_eq!(
            request.decisions,
            vec![
                harness_api::PermissionReply::Once,
                harness_api::PermissionReply::Reject
            ],
            "the shared kind is offered once"
        );
        assert_eq!(
            choice_for_reply(&prompt, harness_api::PermissionReply::Once).as_deref(),
            Some("allow_once"),
            "first offered choice for the kind wins, explicitly"
        );
    }

    #[test]
    fn a_choice_question_is_a_string_field_with_its_options() {
        let prompt = question(&[("plan_a", "Plan A"), ("plan_b", "Plan B")], false);
        let info = form(&prompt);
        assert_eq!(info.fields.len(), 1);
        let field = &info.fields[0];
        // Margarita renders string, multiselect, boolean, number and
        // integer; any other kind freezes the turn.
        assert_eq!(field.kind, "string", "a select kind cannot be rendered");
        let values: Vec<&str> = field.options.iter().map(|o| o.value.as_str()).collect();
        let labels: Vec<&str> = field.options.iter().map(|o| o.label.as_str()).collect();
        assert_eq!(values, ["plan_a", "plan_b"]);
        assert_eq!(labels, ["Plan A", "Plan B"]);
        assert!(!field.custom, "text is not allowed, so no custom answer");
    }

    #[test]
    fn a_choice_question_that_allows_text_keeps_custom_answers() {
        let prompt = question(&[("c1", "Yes")], true);
        let field = &form(&prompt).fields[0];
        assert_eq!(field.kind, "string");
        assert!(field.custom);
    }

    #[test]
    fn free_text_answers_are_bounded_before_the_wire() {
        let prompt = question(&[("c1", "Yes")], true);
        let empty =
            resolve_answer(&prompt, "").expect_err("the daemon refuses an empty free-text answer");
        assert_eq!(empty.kind, harness_api::ErrorKind::InvalidRequest);
        let too_long = resolve_answer(&prompt, &"x".repeat(8_193))
            .expect_err("the daemon refuses free text past 8192 bytes");
        assert_eq!(too_long.kind, harness_api::ErrorKind::InvalidRequest);
        let (choice, text) = resolve_answer(&prompt, &"x".repeat(8_192))
            .expect("8192 bytes is the daemon bound and passes");
        assert_eq!(choice, "__text");
        assert_eq!(text.as_deref().map(str::len), Some(8_192));
    }

    #[test]
    fn a_listed_choice_is_not_subject_to_the_text_bound() {
        let prompt = question(&[("c1", "Yes")], true);
        let (choice, text) = resolve_answer(&prompt, "c1").expect("listed choice resolves");
        assert_eq!(choice, "c1");
        assert_eq!(text, None);
    }

    #[test]
    fn only_a_prompts_own_cancel_choice_counts_as_cancel() {
        let by_label = question(&[("c1", "Yes"), ("c2", "Cancel")], false);
        assert_eq!(cancel_choice(&by_label).as_deref(), Some("c2"));
        let by_id = question(&[("cancel_plan", "Scrap it")], false);
        assert_eq!(cancel_choice(&by_id).as_deref(), Some("cancel_plan"));
        let none = question(&[("c1", "Yes")], true);
        assert_eq!(cancel_choice(&none), None);
    }

    #[test]
    fn a_free_text_question_is_a_string_without_options() {
        let prompt = question(&[], true);
        let field = &form(&prompt).fields[0];
        assert_eq!(field.kind, "string");
        assert!(field.options.is_empty());
    }
}
