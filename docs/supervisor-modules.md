# Supervisor module map (cleanup-3 Task 15)

The runtime keeps one serialized `Actor`. The module split describes **state
ownership and capabilities**, not separate locks or actors.

| Module | Owns |
|---|---|
| `supervisor.rs` | declarations: `Actor` and its grouped state structs, `Completion`, request counters, `SupervisorConfig`/`RuntimeError`; small free helpers |
| `supervisor/actor.rs` | the actor loop, command/input/completion dispatch and the shared request-spawn helpers |
| `supervisor/handle.rs` | `ServerHandle`, channel setup and the public `spawn` entry point |
| `supervisor/connection.rs` | connect/reconnect, pump and connection status |
| `supervisor/catalogs.rs` | model/agent/command catalogs and agent/model switches |
| `supervisor/sessions.rs` | session list merge, creation/fork/mutations and summary projection |
| `supervisor/history.rs` | first/older history pages, delivery fetches and history completions |
| `supervisor/events.rs` | SSE event application and activity/outcome events |
| `supervisor/prompts.rs` | prompt admission, named commands, steering and submission outcomes |
| `supervisor/interactions.rs` | permission/form tickets, replies and pending reloads |
| `supervisor/inbox.rs` | durable inbox reads/mutations and the active queue projection |
| `supervisor/session_inbox.rs` | bounded per-session inbox freshness, ticket coalescing and invalidation |
| `supervisor/session_view.rs` | the one detailed `ConversationView`, explicit acquire/release and the released-session ledger |
| `supervisor/shells.rs` | shell watch/poll and live tails |
| `supervisor/persistence.rs` | session/message cache offers and turn flush |
| `supervisor/publish.rs` | projection refresh, revisions, session resource records and snapshot publication |
| `supervisor/inspection.rs` | diff, item inspection, export and child listing |
| `supervisor/tests.rs` | actor-internal unit tests |

## Session state lifetime

Session data is split into three categories with different owners:

| Category | Owner | Lifetime |
|---|---|---|
| Lightweight record | `SessionCatalog` plus `SessionResource` records published in every snapshot | survives selection; pruned with the catalog |
| Operation state | `InboxStates`, one bounded snapshot per explicitly read session | reused while the epoch and binding match; invalidated on move, delete, enqueue or reconnect |
| Detailed transcript | `ConversationView`, exactly one acquired session | materialized for the selected session, released when another is selected |

`SessionResource` reports `TranscriptState::{Summarized, Materialized,
Released}`, `InboxState::{NotLoaded, Loading, Loaded, Stale, Unavailable}`,
queued count only when authoritative, pending permission/form counts, unresolved
work and action readiness. A released transcript is not retained merely because
its summary is still listed; opening it again reloads a bounded tail.

The detailed view names its exact `SessionKey`, connection epoch and binding.
A history page is applied only to the view that owns the same session and
request ticket, so a page that arrives after a switch cannot attach elsewhere.
Releasing a view drops its store, projection, rows, diff cache and delivery
bookkeeping; cache rows in redb and session-qualified drafts are untouched.

## Import boundary

Every file-backed module now imports exactly the names it uses. No
`use super::*;` remains in `crates/runtime/src/supervisor/`. Shared actor types
are imported by name; external types (`Arc`, `Duration`, `mpsc`, identity and
protocol types) are imported from their original crate.

## Visibility

- `Actor` and its state structs stay private to `supervisor`.
- Shared capability methods are `pub(super)`, so no actor internals become
  crate-public.
- `ServerRegistry`, `ServerHandle`, snapshots and command/outcome types remain
  the public `runtime` surface; `crates/runtime/src/lib.rs` still reexports the
  paths both renderers use.
- Result enums that are extensible for downstream consumers already use
  `#[non_exhaustive]` where the desktop can handle a future variant. Enums whose
  exhaustive match is a safety requirement (for example connection status) stay
  exhaustive so adding a variant becomes a compile-time obligation.

## Request ordering

The move of dispatch into `actor.rs` is textual. Command handling, completion
retirement before dispatch, epoch/binding checks and the single mutable owner
are unchanged; the full runtime suite passes after the move.
