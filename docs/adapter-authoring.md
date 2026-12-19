# Adding a harness adapter

The decision and dependency graph are in
[ADR 0005](../adr/0005-harness-identity.md).

## Dependencies

An adapter is its own crate, `backend-<name>`, depending on `harness-api` and
`identity` plus whatever speaks its protocol. Neutral crates and frontends
never depend on it; `tools/core-consumer/tests/dependency_boundary.rs` checks
this, so add the new crate to its lists. Only `profiles` and application
composition name an adapter.

## Required

| Trait | Duty |
|---|---|
| `Connector` | Build a `Connection` for one server and epoch without blocking |
| `SessionBackend` | `info`, `events`, list, read, create, history, one message, send, interrupt |
| `EventSource` | Changes in wire order, then the reason the stream ended |
| `Connection` | `supports`, and accessors for the optional traits |

## Optional capabilities

`supports` defaults to nothing. Declare a `Feature` only with a working method
behind it; the supervisor refuses the rest without calling the adapter.
Override `management`, `catalogs`, `interactions`, `inbox`, `jobs`, `rewind`
or `inspection` only for the traits used.

Without `Feature::Inbox` the runtime offers its own durable queue. It needs
turn start and end events and a stable identity for an accepted prompt.

`Feature::HistoryRevert` is separate from `Feature::Rewind`. The rewind model
describes how a boundary rewind stages or forks; history revert drops later
turns without touching files and is served by
`ManagementBackend::revert_history`. A harness may offer one, the other or
both. Never map a file-restoring rewind to `revert_history`.

## Obligations

- Keep wire types and raw JSON inside the crate. Qualify every identity.
- Refuse a target from another server, binding or epoch.
- Bound frames, queues, pending requests and retained output. Never block the
  reader on a person. Report loss with `ServerChange::Reload`.
- A mutation whose outcome is unknown stays unknown. Do not retry it.
- Offer only the decisions the harness listed. Answer an unknown server
  request with an error, never an approval.
- Live changes and re-read history of the same turn must agree on identities.
- Log no prompt, token or tool output.

## `matches!` adapters

An adapter whose `supports` is a `matches!` list swallows a new
`Feature`: it reports false with no compile error. When adding one:

1.  Add the arm to `matches!`, so the feature is published.
2.  Wire the sub-backend that backs it, overriding the matching accessor.
3.  Call `supports_coherence_violations` in the contract test and assert it
    is empty, so a published feature without its backend fails.

## Fixtures and tests

Pin one release. Record its schema, license provenance and sanitized
exchanges under `fixtures/<name>`, as `fixtures/codex/README.md` does. Traces
are one `{"from": "client"|"server", "message": ...}` object per line.

Provide a fake that speaks the real transport (`tools/fake-codex` is a child
process), replay the traces against history, and add the harness to
`tools/fake-codex/tests/conformance.rs`. A live test is opt-in.

## Frontends

A frontend reads capabilities and neutral snapshots, so a new harness needs no
frontend change except a way to add its profile and presentation for anything
genuinely new.
