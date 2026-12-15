# Shared client coordinator (cleanup-4 Task 11)

`client_core::ClientCoordinator<D>` is the shared application engine above the
runtime. It is one small facade over six focused modules; it is not a second
`ServerRegistry`, a second conversation store or a universal event bus.

| Component | Type | Owns |
| --- | --- | --- |
| Server coordination | `ServerSet` | Attached `runtime::ServerHandle`s and authoritative session resolution |
| Session action coordination | `ActionCoordinator` + `Prepared*` | Operation identities, validated targets and typed dispatch |
| Draft coordination | `DraftCoordinator<D>` | Session-qualified recoverable drafts and prompt admission |
| Navigation coordination | `NavigationCoordinator` | Selected route, route generation and stale-navigation policy |
| Overview coordination | `OverviewCoordinator` | Derived `SessionOverview` from current snapshots |
| Operation settlement | `OperationOutcome<T>`, `PromptSettlement<D>` | Matching a result to the operation that started it |

`runtime` still sends OpenCode commands and owns the only published snapshots.
`client-core` decides which operation the user requested, whether it is valid
for the intended session, which draft it belongs to, and what application state
changes when it settles. A renderer owns focus, layout and widgets.

## Attach servers, then select a route

Registration remains the runtime's job. Attach the handles it created:

```rust
let mut client = client_core::ClientCoordinator::<String>::new();
client.attach(registry.handle(server).expect("registered"));
client.select_server(server)?;

let selection = client_core::SessionSelection::new(server, key)?;
client.select(selection)?;
```

`select` validates that the session is in that server's current catalog when a
catalog has loaded. Selecting one conversation never opens, replaces or stops
another server, and never changes another session.

`shutdown` drops attached handles, the selection and client-owned drafts. It
does not send a command to OpenCode, stop a supervisor or end a running session.
The owner of the supervisors decides their lifetime.

## Prepare, dispatch, settle

An action is constructed from application state, dispatched without re-reading
the displayed conversation, and settled by its own operation identity.

```rust
let prepared = client.prepare_prompt(
    &session,
    client_core::ComposerAction::Send,
    recoverable_draft,
    prompt_draft,
)?;

let outcome = prepared.dispatch().await;

match client.settle_prompt(outcome, current_session.as_ref(), composer_empty) {
    client_core::PromptSettlement::Finished(finished) => {
        // `finished.pending` names the exact session/draft;
        // `finished.disposition` is Remove, Restore or Keep.
    }
    client_core::PromptSettlement::Ignored => { /* duplicate/cancelled completion */ }
}
```

A supervisor that stops before classifying the request still settles as `Finished` with a `Keep` disposition, so its draft is preserved and the notice explains the stop. There is no separate stopped settlement.

Every `OperationOutcome<T>` carries the `OperationId`, `OperationKind`, optional
session and typed result. A scope comparison against the visible session is
available as `outcome.scope(current)`.

The same shape exists for:

- `prepare_interrupt(session)`;
- `prepare_switch_model(session, model)`;
- `prepare_switch_agent(session, agent)`;
- `prepare_permission_reply(displayed, permission, reply)`;
- `prepare_form_reply(displayed, form, answer)`.

## Intended session, not the displayed one

`prepare_*` resolves the target from the owning server's catalog
(`ServerHandle::action_target`), not from the visible conversation. A switch for
B while A is visible therefore uses B's binding.

Model and agent choices are validated against the catalog for the intended
session's location. When that location's catalog is not loaded, the result is an
explicit `ActionBlocked::CatalogUnavailable`; the coordinator never falls back
to the displayed conversation's catalog.

## Permission and form ownership

Permissions and forms may arrive for a descendant session while the parent is
displayed. `request_ownership` walks parent links in the same server's catalog,
bounded by `MAX_ANCESTRY_DEPTH`:

- `Direct` and `Descendant { depth }` may be answered;
- `ForeignServer` / `ForeignSession` are refused;
- a missing parent link, a missing request session or a chain beyond the bound
  is `Unknown` and is refused explicitly. It never defaults to the current
  session.

A request marked stale by a replaced connection is refused before dispatch.

## Local queue and cancellation outcomes

The coordinator does not hide runtime backpressure. A locally overloaded
request returns the runtime's typed `LocalOverload`/`NotAdmitted` result.
Cancellation before dispatch is provably not admitted; cancellation after
dispatch is classified as unknown when the runtime cannot know. The coordinator
settles the caller in both cases instead of dropping the completion.

## Desktop migration

`apps/desktop/src/app.rs` uses the coordinator for:

- attaching the connected server and selecting routes (`open_session`);
- prompt submission, admission settlement and draft transfer;
- model and agent switches;
- permission replies;
- navigation eligibility for create/fork completions.

`crate::composer::ComposerState` now owns only the renderer-specific applied row
cap. Admission and draft memory live in `DraftCoordinator`.

## Independent consumer

`tools/core-consumer` attaches the same coordinator to two fake servers and
uses it for prompt admission, lost acknowledgements, model/agent switches,
permission/form replies, overview projection, session switching and offline
progress. It keeps direct runtime access only for fixture setup, event
injection and inspecting authoritative snapshots.
