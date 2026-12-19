# User interactions — prompts, queue, forms and permissions

**Extra document 1.** Interactive operations are correctness/security-critical and should not be buried in a generic controller. Sources: [OpenCode v2 API](https://opencode.ai/docs/api), [Margarita forms](https://github.com/estyseesghosts/margarita/blob/main/src/domain/form.ts), [Margarita form ownership tests](https://github.com/estyseesghosts/margarita/blob/main/src/app/form-routing.test.ts).

> **Current tree (0.1.8):** `InteractionManager` and `PromptAdmission` are
> design names. The code has `InteractionStore` with `PendingPermission` /
> `PendingForm` (`crates/interactions/src/store.rs:80`),
> `SubmissionOutcome::{Accepted, NotAdmitted, Unknown}`
> (`crates/runtime/src/commands.rs:56`) and `AdmissionState` /
> `DraftDisposition` (`crates/client-core/src/admission.rs`). Wire form kinds are
> `string`, `number`, `integer`, `boolean` and `multiselect`; the UI label is
> "Waiting for Input".

## Deliverables

- `InteractionManager` stores `PendingInteraction { owner: SessionKey, location: LocationKey, interaction_id, type, server_epoch, revision, freshness }`. Model global/location-scoped and session-scoped requests explicitly; UI host conversation may differ from owning session, especially with child sessions.
- `PromptAdmission` state machine: `Draft -> Submitting -> ConfirmedQueued/Admitted -> Delivered/Running -> Completed/Failed` and `UnknownAdmission` on lost ACK. Do **not** synthesize server-admitted state from a UI spinner.
- Queue/steer actions reflect v2 inbox delivery semantics. A queued prompt can have durable server storage before delivery; text display and cancellation must reconcile with actual inbox and messages. No optimistic duplicate user rows.
- Permission: show owning server, project and action/resource; separate one-time allow, persistent allow and deny by exact documented response values. Require one deliberate gesture; disable card while response pending; handle already answered/409 by refreshing, not replaying.
- Forms/questions: render single/multiple selection, free text and field validation as indicated by wire type. Preserve draft while keyboard/input focus changes; submit only schema-valid response; close only on confirmed reply or fresh disappearance after sync.
- A unified cross-server "Needs input" inbox combines *qualified* pending forms/approvals without changing ownership. Tapping an item opens the exact server/session owner and response action.
- Interrupt targets one qualified session; its client request and server execution status must be distinguished. Escape/back/navigation is not implicit interrupt.
- Model/provider/variant selection: only models advertised by the selected **server** may be chosen, and model/effort ambiguity must fail loudly. Never use a model from a different server's cached catalog.

## Security and lifetime

Permission cards show sufficient context to decide safely, never truncate the only critical resource path. Show a compact inline summary and a full-details panel. Never auto-approve on reconnect, stale keyboard shortcut, double tap or duplicate event.

Responses capture `(ServerId, SessionKey, InteractionId, ConnectionEpoch, BindingRevision)`. Revalidate immediately before send. If ownership changes, force refresh and re-confirm rather than routing to the active conversation.

## Avoidables and traps

- **Avoid:** form/permission state stored only in currently visible widget, implicit answer to the newest request, global default server, automatic resend of prompts on timeout, auto-advancing dialog before server acknowledgement, synthetic success when `204`/`200` meaning is unclear.
- **Trap:** a form is created under child session but displayed on parent transcript; an old form card survives while the server replaces it; a permission's resource is shortened past its security-relevant segment; two requests have identical `requestID` across servers.
- **Trap:** mobile app backgrounded during an approval; on resume the request may already be handled elsewhere. Freshness and revision checks are mandatory.

## Acceptance tests

- Two servers emit identical request IDs; responding on one never mutates the other.
- One global/location form plus one child-session form, with correct owners after navigation and reconnect.
- Lost HTTP ACK and 409 conflict: no second prompt/approval without explicit authoritative reconciliation.
- Multi-select with empty required values, large text input, IME composing, reconnect while submitting, expired permission and stale model catalog; all fail safe with preserved drafts.

## Conditional form fields

The shared editor evaluates OpenCode conditions in field order. Equality
matches a scalar or a selected multiselect value. An unanswered or inactive
earlier field makes both equality and inequality conditions false. Submission
omits inactive values, including values entered while those fields were active.
An invalid condition blocks submission.
[OpenCode form validation](https://github.com/anomalyco/opencode/blob/v2.4.4/packages/core/src/form.ts)

The editor starts with declared defaults. Clearing an optional answer omits
its key. Explicit empty strings and false values remain answers. Closed
choices submit the declared value, and custom choices can submit user text.
Forms requiring an external acknowledgment must be completed in the upstream
client. The shared client can cancel them through its existing form operation.

Reading one form uses `session.form.get`, exposed as
`InteractionBackend::form` under `Feature::FormGet`. It is read-only: the
client never creates a form, and the detail's `state` is not projected yet.

