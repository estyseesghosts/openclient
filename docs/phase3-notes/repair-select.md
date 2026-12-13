# Repair: select form fields

A choice-bearing Amaretto question can now be answered through the coordinator.

The Amaretto backend labels a question with choices as a form field of kind
`select`, keyed `answer`, with the prompt choices as options and `custom` set
from the prompt's text allowance (`crates/backend-amaretto/src/interactions.rs`,
`form_info`). The neutral `FormField` already carried everything validation
needs, kind as a string plus `options` and `custom`, so no type change in
harness-api was necessary.

The rejection happened one layer in. The validator lives in the interactions
crate, not in runtime: `validate_form_answer` in
`crates/interactions/src/validation.rs` accepted only string, number, integer,
boolean and multiselect, and returned `required form field answer has
unsupported kind select` for anything else. The coordinator reaches that
validator through the interaction store (`begin_form_answer` and its location
form sibling, via `prepare_form_answer`), so the error fired before dispatch.
I reproduced it with a test submitting an offered choice through
`validate_form_answer` and through the store: both failed with
`UnsupportedFieldKind { key: "answer", kind: "select" }`.

The fix teaches the validator what a select is. A select answer must carry
text naming one of the declared options, unless the field allows custom text.
An unoffered value is a clear `InvalidOption` error naming the field and the
value. A select with no declared options and no custom text has no valid
answer at all, which keeps that case fail-closed instead of silently free
text. String fields keep their old rule: no declared options means free text.
No other kind changed.

The form editor mirrored the same closed list, so it reported select fields
as unsupported and refused the choice setters. It now lists select as
supported, takes a declared choice through `set_selection`, and takes custom
text through `set_text`, with the validator still having the last word.
Changing the backend to emit `string` instead would also have passed
validation, and I rejected that: it would throw away the distinction between
free text and a named choice, and every other backend that already says
select would stay broken.

Three tests cover it. `select_requires_a_declared_option_unless_custom_text_is_allowed`
checks an offered choice, an unoffered one, a wrong-typed value, the
no-options case and custom text. `a_select_question_reaches_dispatch_through_the_store`
checks the coordinator's store path both ways. `a_select_field_takes_a_declared_choice_or_custom_text`
checks the editor. None of this verifies a live Amaretto daemon round trip,
which needs the other agent's backend work and a running prompt.

On my machine, `cargo fmt --all -- --check` passes and clippy with warnings
denied passes for the interactions and runtime crates. The full workspace
run still has failures that pre-date this change and reproduce identically
on the untouched main checkout: four CLI-detection tests in local-service,
one retained-fixture hash test in protocol-v2, and unused Windows ACL
helpers under clippy in platform-api on this Linux machine. None of those
crates changed here.
