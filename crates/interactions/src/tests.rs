use super::*;
use harness_api::AnswerValue;
use harness_api::FormAnswer;
use harness_api::FormField;
use harness_api::FormInfo;
use harness_api::PermissionReply;
use harness_api::PermissionRequest;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::FormId;
use identity::OperationTarget;
use identity::PermissionId;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;

fn session(server: ServerId) -> SessionKey {
    SessionKey::new(
        server,
        SessionId::try_new("ses_shared").expect("session id"),
    )
}

fn request() -> PermissionRequest {
    PermissionRequest {
        id: PermissionId::try_new("per_shared").expect("permission id"),
        session_id: SessionId::try_new("ses_shared").expect("session id"),
        action: "bash".into(),
        resources: vec!["rm -rf /srv/repo".into()],
        save: Vec::new(),
        message: None,
        decisions: vec![
            PermissionReply::Once,
            PermissionReply::Always,
            PermissionReply::Reject,
        ],
        remember_scope: Some(harness_api::PermissionScope::Persistent),
    }
}

fn target(key: &SessionKey, epoch: ConnectionEpoch, binding: BindingRevision) -> OperationTarget {
    OperationTarget::new(key.clone(), binding, epoch)
}

#[test]
fn identical_request_ids_on_two_servers_stay_distinct() {
    let first = ServerId::new();
    let second = ServerId::new();
    let first_key = session(first);
    let second_key = session(second);
    let epoch = ConnectionEpoch::new(1);
    let binding = BindingRevision::new(1);
    let mut store = InteractionStore::new();

    let first_permission = store
        .upsert_permission(first_key.clone(), epoch, binding, request())
        .expect("upsert accepts the matching payload");
    let second_permission = store
        .upsert_permission(second_key.clone(), epoch, binding, request())
        .expect("upsert accepts the matching payload");

    assert_eq!(store.len(), 2);
    assert_ne!(first_permission, second_permission);

    let ticket = store
        .begin_permission_answer(
            &first_permission,
            &target(&first_key, epoch, binding),
            PermissionReply::Reject,
        )
        .expect("answer first");
    assert_eq!(ticket.target.session(), &first_key);
    assert!(store
        .permission(&second_permission)
        .is_some_and(|pending| !pending.answering));
}

#[test]
fn reconciliation_removes_only_missing_requests_for_the_same_session() {
    let first = ServerId::new();
    let second = ServerId::new();
    let first_key = session(first);
    let second_key = session(second);
    let epoch = ConnectionEpoch::new(1);
    let binding = BindingRevision::new(1);
    let mut store = InteractionStore::new();

    store
        .upsert_permission(first_key.clone(), epoch, binding, request())
        .expect("upsert accepts the matching payload");
    let keep = store
        .upsert_permission(second_key.clone(), epoch, binding, request())
        .expect("upsert accepts the matching payload");
    let keep_id = keep.id().clone();

    // The first session reports no remaining permissions; the second is
    // not part of this authoritative response and must be preserved.
    store.retain_permissions(&first_key, &[]);
    assert_eq!(store.len(), 1);
    assert!(store.permission(&keep).is_some());
    assert_eq!(
        store.permission(&keep).map(|pending| &pending.request.id),
        Some(&keep_id)
    );

    // A later response for the second session removes it as well.
    store.retain_permissions(&second_key, &[]);
    assert!(store.is_empty());
}

#[test]
fn stale_epoch_cannot_answer() {
    let server = ServerId::new();
    let key = session(server);
    let mut store = InteractionStore::new();
    let permission = store
        .upsert_permission(
            key.clone(),
            ConnectionEpoch::new(1),
            BindingRevision::new(1),
            request(),
        )
        .expect("upsert accepts the matching payload");

    let error = store
        .begin_permission_answer(
            &permission,
            &target(&key, ConnectionEpoch::new(2), BindingRevision::new(1)),
            PermissionReply::Once,
        )
        .expect_err("stale epoch");
    assert_eq!(error, InteractionError::StaleTarget);
}

#[test]
fn marking_an_epoch_stale_blocks_answers() {
    let server = ServerId::new();
    let key = session(server);
    let epoch = ConnectionEpoch::new(1);
    let binding = BindingRevision::new(1);
    let mut store = InteractionStore::new();
    let permission = store
        .upsert_permission(key.clone(), epoch, binding, request())
        .expect("upsert accepts the matching payload");

    store.mark_epoch_stale(epoch);
    let error = store
        .begin_permission_answer(
            &permission,
            &target(&key, epoch, binding),
            PermissionReply::Once,
        )
        .expect_err("stale");
    assert_eq!(error, InteractionError::Stale);
}

#[test]
fn double_tap_cannot_submit_two_answers() {
    let server = ServerId::new();
    let key = session(server);
    let epoch = ConnectionEpoch::new(1);
    let binding = BindingRevision::new(1);
    let mut store = InteractionStore::new();
    let permission = store
        .upsert_permission(key.clone(), epoch, binding, request())
        .expect("upsert accepts the matching payload");
    let target = target(&key, epoch, binding);

    store
        .begin_permission_answer(&permission, &target, PermissionReply::Once)
        .expect("first answer");
    let error = store
        .begin_permission_answer(&permission, &target, PermissionReply::Once)
        .expect_err("second answer");
    assert_eq!(error, InteractionError::AlreadyAnswering);
}

#[test]
fn required_form_fields_must_be_answered_and_declared() {
    let fields = vec![FormField {
        key: "choice".into(),
        kind: "string".into(),
        title: None,
        description: None,
        required: true,
        hidden: false,
        options: Vec::new(),
        multiline: false,
        when: Vec::new(),
        default: None,
        custom: false,
        url: None,
    }];

    assert!(validate_form_answer(&fields, &FormAnswer::new()).is_err());

    let mut answer = FormAnswer::new();
    answer.insert("choice".into(), AnswerValue::Text(" ".into()));
    assert!(validate_form_answer(&fields, &answer).is_err());

    answer.insert("choice".into(), AnswerValue::Text("first".into()));
    assert_eq!(validate_form_answer(&fields, &answer), Ok(()));

    answer.insert("typo".into(), AnswerValue::Text("x".into()));
    assert!(matches!(
        validate_form_answer(&fields, &answer),
        Err(InteractionError::UnknownField { .. })
    ));
}

#[test]
fn unsupported_required_field_kind_fails_loudly() {
    let fields = vec![FormField {
        key: "future".into(),
        kind: "future-picker".into(),
        title: None,
        description: None,
        required: true,
        hidden: false,
        options: Vec::new(),
        multiline: false,
        when: Vec::new(),
        default: None,
        custom: false,
        url: None,
    }];
    let mut answer = FormAnswer::new();
    answer.insert("future".into(), AnswerValue::Text("value".into()));

    assert!(matches!(
        validate_form_answer(&fields, &answer),
        Err(InteractionError::UnsupportedFieldKind { .. })
    ));
}

#[test]
fn dismissal_is_presentation_only_and_reopen_restores_visibility() {
    let server = ServerId::new();
    let key = session(server);
    let epoch = ConnectionEpoch::new(1);
    let binding = BindingRevision::new(1);
    let mut store = InteractionStore::new();
    let permission = store
        .upsert_permission(key.clone(), epoch, binding, request())
        .expect("upsert accepts the matching payload");

    assert_eq!(store.attention_count(), 1);
    assert!(store.dismiss_permission(&permission));
    assert!(store.permission_dismissed(&permission));
    assert_eq!(store.attention_count(), 0);
    // Dismissal removes nothing and answers nothing.
    assert_eq!(store.len(), 1);
    assert!(store
        .begin_permission_answer(
            &permission,
            &target(&key, epoch, binding),
            PermissionReply::Reject,
        )
        .is_ok());

    assert!(store.reopen_permission(&permission));
    assert!(!store.permission_dismissed(&permission));
    assert_eq!(store.attention_count(), 1);
}

#[test]
fn a_replaced_instance_does_not_inherit_an_old_dismissal() {
    let server = ServerId::new();
    let key = session(server);
    let binding = BindingRevision::new(1);
    let mut store = InteractionStore::new();
    let first = store
        .upsert_permission(key.clone(), ConnectionEpoch::new(1), binding, request())
        .expect("upsert accepts the matching payload");
    assert!(store.dismiss_permission(&first));

    let mut replacement = request();
    replacement.action = "edit".into();
    let second = store
        .upsert_permission(key, ConnectionEpoch::new(2), binding, replacement)
        .expect("upsert accepts the matching payload");
    assert_eq!(first, second, "the qualified key is the same request id");
    assert!(
        !store.permission_dismissed(&second),
        "a new generation must not inherit an old dismissal"
    );
    assert_eq!(store.attention_count(), 1);
}

#[test]
fn form_dismissal_is_presentation_only() {
    let server = ServerId::new();
    let key = session(server);
    let mut store = InteractionStore::new();
    let pending = store
        .upsert_form(
            key,
            ConnectionEpoch::new(1),
            BindingRevision::new(1),
            form("Continue?"),
        )
        .expect("upsert accepts the matching payload");

    assert!(store.dismiss_form(&pending));
    assert!(store.form_dismissed(&pending));
    assert_eq!(store.attention_count(), 0);
    assert!(store.form(&pending).is_some());
    assert!(store.reopen_form(&pending));
    assert!(!store.form_dismissed(&pending));
}

fn field(key: &str, kind: &str, required: bool) -> FormField {
    FormField {
        key: key.into(),
        kind: kind.into(),
        title: None,
        description: None,
        required,
        hidden: false,
        options: Vec::new(),
        multiline: false,
        when: Vec::new(),
        default: None,
        custom: false,
        url: None,
    }
}

#[test]
fn external_confirmation_cannot_be_submitted_as_a_form_answer() {
    let fields = [field("authorize", "external", false)];
    let answer = FormAnswer::from([("authorize".into(), AnswerValue::Boolean(true))]);
    assert_eq!(
        validate_form_answer(&fields, &answer),
        Err(InteractionError::ExternalAction {
            key: "authorize".into()
        })
    );
}

#[test]
fn integer_and_boolean_fields_reject_wrong_json_types() {
    let fields = vec![
        field("count", "integer", true),
        field("confirm", "boolean", true),
    ];
    let mut answer = FormAnswer::new();
    answer.insert("count".into(), AnswerValue::Text("3".into()));
    answer.insert("confirm".into(), AnswerValue::Boolean(true));
    assert_eq!(
        validate_form_answer(&fields, &answer),
        Err(InteractionError::WrongType {
            key: "count".into(),
            expected: "integer".into()
        })
    );

    answer.insert("count".into(), AnswerValue::Number(3.5));
    assert!(matches!(
        validate_form_answer(&fields, &answer),
        Err(InteractionError::WrongType { key, .. }) if key == "count"
    ));

    answer.insert("count".into(), AnswerValue::Integer(3));
    answer.insert("confirm".into(), AnswerValue::Text("yes".into()));
    assert!(matches!(
        validate_form_answer(&fields, &answer),
        Err(InteractionError::WrongType { key, .. }) if key == "confirm"
    ));

    answer.insert("confirm".into(), AnswerValue::Boolean(false));
    assert_eq!(validate_form_answer(&fields, &answer), Ok(()));
}

#[test]
fn number_fields_accept_integers_and_floats_but_not_strings() {
    let fields = vec![field("ratio", "number", true)];
    let mut answer = FormAnswer::new();
    answer.insert("ratio".into(), AnswerValue::Integer(2));
    assert_eq!(validate_form_answer(&fields, &answer), Ok(()));
    answer.insert("ratio".into(), AnswerValue::Number(2.5));
    assert_eq!(validate_form_answer(&fields, &answer), Ok(()));
    answer.insert("ratio".into(), AnswerValue::Text("2".into()));
    assert!(matches!(
        validate_form_answer(&fields, &answer),
        Err(InteractionError::WrongType { .. })
    ));
}

#[test]
fn optional_fields_are_validated_only_when_supplied() {
    let fields = vec![field("maybe", "integer", false)];
    assert_eq!(validate_form_answer(&fields, &FormAnswer::new()), Ok(()));

    let mut answer = FormAnswer::new();
    answer.insert("maybe".into(), AnswerValue::Text("nope".into()));
    assert!(matches!(
        validate_form_answer(&fields, &answer),
        Err(InteractionError::WrongType { .. })
    ));

    answer.insert("maybe".into(), AnswerValue::Integer(4));
    assert_eq!(validate_form_answer(&fields, &answer), Ok(()));
}

#[test]
fn an_optional_unknown_kind_is_fine_until_a_value_is_supplied() {
    let fields = vec![field("future", "future-picker", false)];
    assert_eq!(validate_form_answer(&fields, &FormAnswer::new()), Ok(()));

    let mut answer = FormAnswer::new();
    answer.insert("future".into(), AnswerValue::Text("x".into()));
    assert!(matches!(
        validate_form_answer(&fields, &answer),
        Err(InteractionError::UnsupportedFieldKind { .. })
    ));
}

#[test]
fn multiselect_requires_declared_string_options() {
    let mut select = field("tags", "multiselect", true);
    select.options = vec![
        harness_api::FormOption {
            value: "a".into(),
            label: "A".into(),
            description: None,
        },
        harness_api::FormOption {
            value: "b".into(),
            label: "B".into(),
            description: None,
        },
    ];
    let fields = vec![select];

    let mut answer = FormAnswer::new();
    answer.insert("tags".into(), AnswerValue::List(vec!["a".into()]));
    assert_eq!(validate_form_answer(&fields, &answer), Ok(()));

    answer.insert(
        "tags".into(),
        AnswerValue::List(vec!["a".into(), "b".into()]),
    );
    assert_eq!(validate_form_answer(&fields, &answer), Ok(()));

    answer.insert("tags".into(), AnswerValue::List(vec!["c".into()]));
    assert_eq!(
        validate_form_answer(&fields, &answer),
        Err(InteractionError::InvalidOption {
            key: "tags".into(),
            option: "c".into()
        })
    );

    answer.insert("tags".into(), AnswerValue::Integer(1));
    assert!(matches!(
        validate_form_answer(&fields, &answer),
        Err(InteractionError::WrongType { .. })
    ));

    answer.insert("tags".into(), AnswerValue::Text("a".into()));
    assert!(matches!(
        validate_form_answer(&fields, &answer),
        Err(InteractionError::WrongType { .. })
    ));

    answer.insert("tags".into(), AnswerValue::List(Vec::new()));
    assert_eq!(
        validate_form_answer(&fields, &answer),
        Err(InteractionError::MissingField { key: "tags".into() })
    );
}

#[test]
fn select_requires_a_declared_option_unless_custom_text_is_allowed() {
    fn choice(custom: bool) -> FormField {
        let mut select = field("answer", "select", true);
        select.custom = custom;
        select.options = vec![
            harness_api::FormOption {
                value: "approve".into(),
                label: "Approve".into(),
                description: None,
            },
            harness_api::FormOption {
                value: "reject".into(),
                label: "Reject".into(),
                description: None,
            },
        ];
        select
    }

    let fields = vec![choice(false)];
    let mut answer = FormAnswer::new();
    answer.insert("answer".into(), AnswerValue::Text("approve".into()));
    assert_eq!(validate_form_answer(&fields, &answer), Ok(()));

    answer.insert("answer".into(), AnswerValue::Text("maybe".into()));
    assert_eq!(
        validate_form_answer(&fields, &answer),
        Err(InteractionError::InvalidOption {
            key: "answer".into(),
            option: "maybe".into()
        })
    );

    answer.insert("answer".into(), AnswerValue::List(vec!["approve".into()]));
    assert!(matches!(
        validate_form_answer(&fields, &answer),
        Err(InteractionError::WrongType { .. })
    ));

    // A required select with no declared options has no valid answer.
    let fields = vec![field("answer", "select", true)];
    answer.insert("answer".into(), AnswerValue::Text("approve".into()));
    assert_eq!(
        validate_form_answer(&fields, &answer),
        Err(InteractionError::InvalidOption {
            key: "answer".into(),
            option: "approve".into()
        })
    );

    // Custom text is accepted only where the field declares it.
    let fields = vec![choice(true)];
    answer.insert("answer".into(), AnswerValue::Text("my own answer".into()));
    assert_eq!(validate_form_answer(&fields, &answer), Ok(()));
}

#[test]
fn a_select_question_reaches_dispatch_through_the_store() {
    // This is the path the coordinator takes: the store validates the
    // answer and reserves dispatch. A choice the prompt offered must
    // survive it; one it did not must not.
    let key = session(ServerId::new());
    let epoch = ConnectionEpoch::new(1);
    let binding = BindingRevision::new(1);
    let mut store = InteractionStore::new();
    let mut question = form("Continue?");
    question.fields = vec![{
        let mut select = field("answer", "select", true);
        select.options = vec![harness_api::FormOption {
            value: "approve".into(),
            label: "Approve".into(),
            description: None,
        }];
        select
    }];
    let pending = store
        .upsert_form(key.clone(), epoch, binding, question)
        .expect("upsert accepts the matching payload");
    let target = target(&key, epoch, binding);

    let offered = FormAnswer::from([("answer".into(), AnswerValue::Text("approve".into()))]);
    store
        .begin_form_answer(&pending, &target, offered)
        .expect("an offered choice should validate and reserve dispatch");

    let mut store = InteractionStore::new();
    let pending = store
        .upsert_form(
            key.clone(),
            epoch,
            binding,
            FormInfo {
                fields: vec![{
                    let mut select = field("answer", "select", true);
                    select.options = vec![harness_api::FormOption {
                        value: "approve".into(),
                        label: "Approve".into(),
                        description: None,
                    }];
                    select
                }],
                ..form("Continue?")
            },
        )
        .expect("upsert accepts the matching payload");
    let unoffered = FormAnswer::from([("answer".into(), AnswerValue::Text("maybe".into()))]);
    assert_eq!(
        store.begin_form_answer(&pending, &target, unoffered),
        Err(InteractionError::InvalidOption {
            key: "answer".into(),
            option: "maybe".into()
        })
    );
}

#[test]
fn two_forms_in_one_session_are_answered_independently() {
    let key = session(ServerId::new());
    let epoch = ConnectionEpoch::new(1);
    let binding = BindingRevision::new(1);
    let mut store = InteractionStore::new();
    let first = store
        .upsert_form(key.clone(), epoch, binding, form("First"))
        .expect("upsert accepts the matching payload");
    let mut other = form("Second");
    other.id = FormId::try_new("form_other").expect("form id");
    let second = store
        .upsert_form(key, epoch, binding, other)
        .expect("upsert accepts the matching payload");
    assert_ne!(first, second);

    store
        .begin_form_answer(
            &first,
            &target(key_ref(&first), epoch, binding),
            answer("one"),
        )
        .expect("answer the first");
    assert!(store.form(&first).expect("first").answering);
    assert!(!store.form(&second).expect("second").answering);

    store.remove_form(&first);
    assert!(store.form(&second).is_some());
    store
        .begin_form_answer(
            &second,
            &target(key_ref(&second), epoch, binding),
            answer("two"),
        )
        .expect("answer the second after the first settled");
}

fn key_ref(key: &FormKey) -> &SessionKey {
    key.session()
}

#[test]
fn a_prepared_answer_is_not_stored_with_the_pending_request() {
    let key = session(ServerId::new());
    let epoch = ConnectionEpoch::new(1);
    let binding = BindingRevision::new(1);
    let mut store = InteractionStore::new();
    let form_key = store
        .upsert_form(key.clone(), epoch, binding, form("Question"))
        .expect("upsert accepts the matching payload");
    let secret = "sk-live-very-secret";
    let ticket = store
        .begin_form_answer(&form_key, &target(&key, epoch, binding), answer(secret))
        .expect("prepare an answer");
    assert_eq!(
        ticket.answer.get("answer"),
        Some(&AnswerValue::Text(secret.into()))
    );
    let rendered = format!("{store:?}");
    assert!(
        !rendered.contains(secret),
        "the pending store must hold the schema, never the answer"
    );
    assert!(store.form(&form_key).is_some());
}

fn form(title: &str) -> FormInfo {
    FormInfo {
        id: FormId::try_new("form_shared").expect("form id"),
        session_id: SessionId::try_new("ses_shared").expect("session id"),
        title: title.into(),
        fields: vec![field("answer", "string", true)],
    }
}

fn answer(value: &str) -> FormAnswer {
    let mut answer = FormAnswer::new();
    answer.insert("answer".into(), AnswerValue::Text(value.into()));
    answer
}

#[test]
fn an_identical_refresh_keeps_the_generation_and_in_flight_marker() {
    let key = session(ServerId::new());
    let epoch = ConnectionEpoch::new(1);
    let binding = BindingRevision::new(1);
    let mut store = InteractionStore::new();
    let form_key = store
        .upsert_form(key.clone(), epoch, binding, form("Question"))
        .expect("upsert accepts the matching payload");
    let ticket = store
        .begin_form_answer(&form_key, &target(&key, epoch, binding), answer("yes"))
        .expect("answer");

    // A periodic authoritative refresh with identical content is not a
    // replacement: it must not invalidate the in-flight reply.
    store
        .upsert_form(key.clone(), epoch, binding, form("Question"))
        .expect("upsert accepts the matching payload");
    assert_eq!(
        store.form(&form_key).map(|pending| pending.generation),
        Some(ticket.generation),
        "identical refresh keeps the instance generation"
    );
    assert!(
        store
            .form(&form_key)
            .is_some_and(|pending| pending.answering),
        "identical refresh keeps the in-flight marker"
    );
}

#[test]
fn a_replaced_form_ignores_a_stale_reply_and_keeps_the_new_instance() {
    let key = session(ServerId::new());
    let epoch = ConnectionEpoch::new(1);
    let binding = BindingRevision::new(1);
    let mut store = InteractionStore::new();
    let form_key = store
        .upsert_form(key.clone(), epoch, binding, form("First"))
        .expect("upsert accepts the matching payload");
    let ticket = store
        .begin_form_answer(&form_key, &target(&key, epoch, binding), answer("yes"))
        .expect("answer");
    let old_generation = ticket.generation;

    // The server replaces the form with a different question under the same
    // upstream id while the reply is still in flight.
    store
        .upsert_form(key.clone(), epoch, binding, form("Second"))
        .expect("upsert accepts the matching payload");
    let new_generation = store
        .form(&form_key)
        .expect("replacement present")
        .generation;
    assert_ne!(new_generation, old_generation);

    // A late success for the old generation must not remove the new form.
    assert!(store.remove_form_if(&form_key, old_generation).is_none());
    assert!(store.form(&form_key).is_some(), "the new form survives");

    // A late failure for the old generation must not unlock the new form.
    store.form_answer_failed_if(&form_key, old_generation);
    assert!(store.form(&form_key).is_some());

    // The matching generation can still settle.
    assert!(store.remove_form_if(&form_key, new_generation).is_some());
    assert!(store.form(&form_key).is_none());
}

#[test]
fn permission_generation_guards_replacement_and_late_failure() {
    let key = session(ServerId::new());
    let epoch = ConnectionEpoch::new(1);
    let binding = BindingRevision::new(1);
    let mut store = InteractionStore::new();
    let permission = store
        .upsert_permission(key.clone(), epoch, binding, request())
        .expect("upsert accepts the matching payload");
    let ticket = store
        .begin_permission_answer(
            &permission,
            &target(&key, epoch, binding),
            PermissionReply::Once,
        )
        .expect("answer");
    let old_generation = ticket.generation;

    // A different request body under the same upstream id replaces the
    // instance.
    let mut changed = request();
    changed.action = "edit".into();
    store
        .upsert_permission(key.clone(), epoch, binding, changed)
        .expect("upsert accepts the matching payload");
    let new_generation = store
        .permission(&permission)
        .expect("replacement present")
        .generation;
    assert_ne!(new_generation, old_generation);

    // A stale failure for the old instance does not unlock the new one.
    store.permission_answer_failed_if(&permission, old_generation);
    assert!(store.permission(&permission).is_some());

    // A late success for the old instance does not remove the new one.
    assert!(store
        .remove_permission_if(&permission, old_generation)
        .is_none());
    assert!(store.permission(&permission).is_some());

    // The matching generation can still settle.
    assert!(store
        .remove_permission_if(&permission, new_generation)
        .is_some());
    assert!(store.permission(&permission).is_none());
}

#[test]
fn a_session_move_invalidates_only_that_sessions_interactions() {
    let server = ServerId::new();
    let moved = SessionKey::new(server, SessionId::try_new("ses_moved").expect("session id"));
    let sibling = SessionKey::new(
        server,
        SessionId::try_new("ses_sibling").expect("session id"),
    );
    let epoch = ConnectionEpoch::new(1);
    let binding = BindingRevision::new(1);
    let mut store = InteractionStore::new();
    let mut moved_request = request();
    moved_request.session_id = SessionId::try_new("ses_moved").expect("session id");
    let mut sibling_request = request();
    sibling_request.session_id = SessionId::try_new("ses_sibling").expect("session id");
    let moved_permission = store
        .upsert_permission(moved.clone(), epoch, binding, moved_request)
        .expect("upsert accepts the matching payload");
    let sibling_permission = store
        .upsert_permission(sibling.clone(), epoch, binding, sibling_request)
        .expect("upsert accepts the matching payload");

    store.mark_session_stale(&moved);

    let error = store
        .begin_permission_answer(
            &moved_permission,
            &target(&moved, epoch, binding),
            PermissionReply::Once,
        )
        .expect_err("the moved session is stale");
    assert_eq!(error, InteractionError::Stale);

    store
        .begin_permission_answer(
            &sibling_permission,
            &target(&sibling, epoch, binding),
            PermissionReply::Once,
        )
        .expect("a sibling session keeps its valid action");
}

#[test]
fn a_session_move_cannot_invalidate_identical_ids_on_another_server() {
    let first = ServerId::new();
    let second = ServerId::new();
    let first_key = session(first);
    let second_key = session(second);
    let epoch = ConnectionEpoch::new(1);
    let binding = BindingRevision::new(1);
    let mut store = InteractionStore::new();
    let first_permission = store
        .upsert_permission(first_key.clone(), epoch, binding, request())
        .expect("upsert accepts the matching payload");
    let second_permission = store
        .upsert_permission(second_key.clone(), epoch, binding, request())
        .expect("upsert accepts the matching payload");

    store.mark_session_stale(&first_key);

    assert!(store
        .permission(&first_permission)
        .is_some_and(|pending| pending.freshness == Freshness::Stale));
    assert!(store
        .permission(&second_permission)
        .is_some_and(|pending| pending.freshness == Freshness::Current));
    store
        .begin_permission_answer(
            &second_permission,
            &target(&second_key, epoch, binding),
            PermissionReply::Once,
        )
        .expect("the other server's identical request is still valid");
}
#[test]
fn location_forms_are_keyed_by_server_and_directory_and_reject_a_stale_epoch() {
    use identity::LocationKey;
    use identity::LocationTarget;

    let server = ServerId::new();
    let other = ServerId::new();
    let directory = LocationKey::try_new("/srv/repo").expect("location");
    let elsewhere = LocationKey::try_new("C:\\repo").expect("location");
    let epoch = ConnectionEpoch::new(2);
    let mut store = InteractionStore::new();
    let key = store.upsert_location_form(server, directory.clone(), epoch, form("Elicit"));
    let other_key = store.upsert_location_form(server, elsewhere.clone(), epoch, form("Elicit"));
    assert_ne!(key, other_key);
    assert_eq!(
        store
            .upsert_location_form(other, directory.clone(), epoch, form("Elicit"))
            .server(),
        other
    );
    assert_eq!(store.len(), 3);

    let ticket = store
        .begin_location_form_answer(
            &key,
            &LocationTarget::new(server, directory.clone(), epoch),
            answer("yes"),
        )
        .expect("answer");
    assert_eq!(ticket.form_id.as_str(), "form_shared");
    assert!(matches!(
        store.begin_location_form_cancel(
            &key,
            &LocationTarget::new(server, directory, ConnectionEpoch::new(1))
        ),
        Err(InteractionError::StaleTarget)
    ));
    // One location's in-flight answer cannot reserve another location's form.
    assert!(store
        .begin_location_form_cancel(
            &other_key,
            &LocationTarget::new(server, elsewhere.clone(), epoch)
        )
        .is_ok());

    store.mark_epoch_stale(epoch);
    assert!(matches!(
        store.begin_location_form_cancel(
            &other_key,
            &LocationTarget::new(server, key.directory().clone(), epoch)
        ),
        Err(InteractionError::WrongSession)
    ));
    assert!(matches!(
        store
            .begin_location_form_cancel(&other_key, &LocationTarget::new(server, elsewhere, epoch)),
        Err(InteractionError::Stale)
    ));
}

#[test]
fn a_reply_the_request_does_not_accept_is_refused() {
    let key = session(ServerId::new());
    let epoch = ConnectionEpoch::new(1);
    let binding = BindingRevision::new(1);
    let mut limited = request();
    limited.decisions = vec![PermissionReply::Once, PermissionReply::Reject];
    let mut store = InteractionStore::new();
    let permission = store
        .upsert_permission(key.clone(), epoch, binding, limited)
        .expect("upsert accepts the matching payload");

    let refused = store.begin_permission_answer(
        &permission,
        &target(&key, epoch, binding),
        PermissionReply::Always,
    );

    assert_eq!(refused, Err(InteractionError::UnsupportedReply));
    assert!(store
        .permission(&permission)
        .is_some_and(|pending| !pending.answering));
}

#[test]
fn upserts_reject_a_payload_that_names_another_session() {
    let server = ServerId::new();
    let key = session(server);
    let epoch = ConnectionEpoch::new(1);
    let binding = BindingRevision::new(1);
    let mut store = InteractionStore::new();

    let mut foreign_request = request();
    foreign_request.session_id = SessionId::try_new("ses_other").expect("session id");
    assert_eq!(
        store.upsert_permission(key.clone(), epoch, binding, foreign_request),
        Err(InteractionError::WrongSession)
    );

    let mut foreign_form = form("Foreign?");
    foreign_form.session_id = SessionId::try_new("ses_other").expect("session id");
    assert_eq!(
        store.upsert_form(key, epoch, binding, foreign_form),
        Err(InteractionError::WrongSession)
    );
    assert!(store.is_empty(), "a rejected payload must not be stored");
}

#[test]
fn duplicate_form_field_keys_are_rejected() {
    let mut duplicated = form("Duplicate?");
    duplicated.fields = vec![
        field("answer", "string", true),
        field("answer", "string", false),
    ];
    let error = crate::validate_form_answer(&duplicated.fields, &answer("yes"))
        .expect_err("duplicate keys must not validate a merged view");
    assert_eq!(
        error,
        InteractionError::DuplicateField {
            key: "answer".to_owned()
        }
    );
}

#[test]
fn hidden_or_inactive_external_fields_do_not_block_the_form() {
    let mut hidden = field("authorize", "external", false);
    hidden.hidden = true;
    assert_eq!(validate_form_answer(&[hidden], &FormAnswer::new()), Ok(()));

    let mut external = field("authorize", "external", false);
    external.when = vec![harness_api::FormCondition::Equal {
        key: "choice".into(),
        value: AnswerValue::Text("go".into()),
    }];
    let fields = vec![field("choice", "string", true), external];
    let mut answer = FormAnswer::new();
    answer.insert("choice".into(), AnswerValue::Text("stop".into()));
    assert_eq!(validate_form_answer(&fields, &answer), Ok(()));

    answer.insert("choice".into(), AnswerValue::Text("go".into()));
    assert_eq!(
        validate_form_answer(&fields, &answer),
        Err(InteractionError::ExternalAction {
            key: "authorize".into()
        }),
        "an active visible external field still rejects the form"
    );
}

#[test]
fn identical_upsert_refresh_does_not_bump_revision() {
    let server = ServerId::new();
    let key = session(server);
    let epoch = ConnectionEpoch::new(1);
    let binding = BindingRevision::new(1);
    let mut store = InteractionStore::new();
    store
        .upsert_permission(key.clone(), epoch, binding, request())
        .expect("first upsert");
    let revision = store.revision();
    store
        .upsert_permission(key.clone(), epoch, binding, request())
        .expect("identical refresh");
    assert_eq!(
        store.revision(),
        revision,
        "identical refresh changes nothing"
    );

    let mut changed = request();
    changed.action = "ls".into();
    store
        .upsert_permission(key, epoch, binding, changed)
        .expect("changed upsert");
    assert!(
        store.revision() > revision,
        "changed content bumps revision"
    );
}
