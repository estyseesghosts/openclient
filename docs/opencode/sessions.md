# Projects, sessions, binding and identity

**Core distinction:** a session's persistent identity is `(ServerId, upstream SessionID)`; its *current project/location association* is separately maintained and can change. An operation targeting a session carries both identity and an observed binding token. OpenCode v2 supports session move/fork/child sessions; do not encode project paths into session IDs. Sources: [OpenCode v2 session API](https://opencode.ai/docs/api), [Margarita session identity](https://github.com/estyseesghosts/margarita/blob/main/src/domain/server-identity.ts), [Lotus qualified navigation targets](https://github.com/estyseesghosts/lotus/blob/main/crates/desktop/src/navigation.rs).

## Runtime generations

The current identity crate distinguishes three independent observation tokens:

- `ConnectionEpoch` advances when a server connection is replaced. Every result
  from the old connection is stale.
- `BindingRevision` advances only when the authoritative project/location
  association changes. Opening or reloading a session does not stale an
  otherwise valid operation target; an authoritative move does.
- `ViewGeneration` advances when a detailed view is acquired or replaced. It
  guards asynchronous reads from publishing into a later view lifetime for the
  same `SessionKey`.

These tokens are not substitutes for one another. A reader's focus is routing
presentation state, not server authority. Read completions must carry the
session and view generation; mutations must carry their captured session,
binding and connection epoch.

`SessionResource.transcript` describes detail residency independently of the
session catalog:

| State | Meaning |
|---|---|
| `Summarized` | The catalog knows the session, but detailed history has not been loaded. |
| `Loading` | A resident view has not yet completed its first authoritative page. |
| `Materialized` | The currently selected compatibility route has loaded detail. |
| `Resident` | A nonselected session's detailed view remains resident. |
| `Released` | Detail was previously loaded, then released or evicted; it can be reloaded. |
| `Stale` | The retained view's connection epoch or binding no longer matches authority, or its latest history read failed and needs reconciliation. `SessionResource.history_error` gives the read failure reason. |

Views are indexed by full `SessionKey`. Reader leases keep a view resident until
the last reader releases it; the shell poller also leases a view while it owns
session-specific buffered output. Unleased views use an oldest-first queue and
the runtime's documented count/estimated-byte budget. These estimates describe
retained payloads and references, not exact allocator or process memory.

First-page/reconciliation and older-page flights are keyed by `SessionKey` and
carry the connection epoch, binding, view generation and cursor they observed.
Concurrent older-page requests for the same cursor coalesce. Events received
while a read is in flight mark that session dirty so a later tail read reconciles
it, including after a failed request. Transient tail and older-page failures
retry with three bounded attempts. Tail reconciliation preserves already loaded
older pages. Malformed or repeated cursors stop pagination and
leave the last confirmed rows visible with `Stale` state and a readable reason.

> **Current tree (0.2.3):** the stored record is `SessionRecord` in
> `crates/storage-redb/src/record.rs` with `session_id`, `project_id`,
> `location`, `title`, `parent_session_id`, `updated_ms`, `archived` and
> `revision`; there is no `binding_revision` or `freshness` column. `session.moved`
> updates the in-memory binding in `crates/runtime/src/supervisor/events.rs`;
> the `session_by_project` index is rewritten later by `Store::upsert_session`.
> `session.move` has transport (`OpenCodeClient::move_session`), an adapter
> method, a runtime command and a prepared client-core action; no frontend
> command calls it yet.

## Deliverables

1. Domain types: `ServerId`, `ProjectKey`, `LocationKey`, `SessionKey`, `MessageKey`, `PartKey`, `ToolCallKey`, `BindingRevision`, `ConnectionEpoch`, `OperationTarget`. Distinguish identity from labels, file paths and UI row IDs.
2. Store `SessionRecord { key, server_project_id, location, parent_session, metadata, server_revision, observed_at, binding_revision, freshness }`. A bound project should be represented using the **server's** path semantics and location identifiers; a `None`/unknown association is a valid state that disallows unsafe location-scoped mutation.
3. Catalog ingestion: list session pages per server, dedupe by qualified key, maintain server/project and parent/child indexes, update status/badges, mark incomplete pages. Sorting by time/display title is presentation-only.
4. Atomic move reconciliation: on `session.moved` or authoritative get, validate the new location and transactionally update `sessions` + `sessions_by_project` in redb. The `SessionKey` and conversation cache remain intact.
5. Session creation: explicit target `ProjectKey`/`LocationKey`; new-session drafts are scoped by server + location even before a session ID exists. Create a backend session only when the user elects to submit (unless product flow explicitly calls for earlier creation).
6. Child sessions/subagents: maintain exact parent `SessionKey`; don't inherit parent model/permission ownership unless v2 protocol says so. Display a navigable qualified child link, not a duplicate unlabeled transcript.
7. Session actions: `Prompt`, `Interrupt`, `Rename`, `Archive`, `Move`, `Fork`, `Delete`, `SwitchModel`, `SwitchAgent`, `AnswerPermission`; each validates target, binding and server capability, with destructive confirmations and freshness requirements.
8. Multi-window routing: selecting a session never mutates a global "active session" used by network code. Each window/tab holds its own immutable `SessionKey` and view state.

## Proposed type contract (illustrative)

```rust
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct ServerId(pub uuid::Uuid);

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct SessionKey {
    pub server: ServerId,
    pub upstream_id: String,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ProjectKey {
    pub server: ServerId,
    pub upstream_id: Option<String>,
    pub location: LocationKey,
}

pub struct OperationTarget {
    pub session: SessionKey,
    pub expected_binding: BindingRevision,
    pub expected_connection: ConnectionEpoch,
}
```

`ProjectKey` is a **qualified routing/index object**, not an assertion that a directory path is globally permanent. If a server reports canonical project IDs and location subpaths, use them according to each endpoint's contract. Changes in a project ID/path require explicit migration and tests for no collisions.

## Dispatch algorithm

1. UI captures `OperationTarget` from the selected qualified conversation and binding snapshot.
2. Runtime resolves the current registry entry for `target.session.server` and compares connection epoch.
3. Runtime resolves the live `SessionRecord` by full `SessionKey`, checks binding revision and optional required `LocationKey` against the operation.
4. Runtime checks auth and capability; serializes the v2 request using the server's own location semantics.
5. Response/event retains the same target and epoch. On arrival, merge only if still current; otherwise discard or fetch authoritative state before deciding.
6. For a binding changed between selection and send, reject/prompt re-selection for destructive or location-sensitive actions. Ordinary read can retry with an updated binding only if explicitly safe.

## Error UX

Show **not found**, **moved**, **stale**, **offline**, **unauthorized**, **busy** and **incompatible** distinctly. A stale project association is not automatically a missing session. A cached session should be browseable offline but operations disabled/queued only where there is an explicit supported offline-write contract.

## Avoidables and traps

- **Avoid:** state keys based on title, directory, list index, or bare `sessionID`; tying session cache invalidation to project move; shared model picker state across multiple windows.
- **Trap:** same `sessionID` on two servers, same project directory on Windows and Linux, Windows casing vs POSIX casing, nested child sessions and forms with different owner session, stale detail response after navigation, session move while active model selector open.
- **Trap:** a queued input appears in an inbox before/without a final assistant text event; don't interpret that as an extra user transcript message until authoritative state confirms.

## Acceptance tests

- Two servers with matching `sessionID`, matching project paths, and matching message IDs remain independent through every action.
- Move a session while visible; retain scroll anchor and message cache, update tree grouping, invalidate stale dangerous actions.
- Add/remove child sessions; navigating back restores parent selection; permission for child acts on child, not parent.
- Offline refresh, duplicate pages, 409 while switching model, reordered timestamps and server path casing behave deterministically.
