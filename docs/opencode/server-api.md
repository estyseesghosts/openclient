# OpenCode v2 server API: Rust client contract

**Status:** implement against the current **v2** OpenAPI reference, pinned and hashed in M0. Do not infer request shapes from v1 or from a stale Margarita fixture. The JavaScript `@opencode/client` is a useful known-good network behavior oracle, **not** a required Rust runtime. Primary sources: [API reference](https://opencode.ai/docs/api), [network-client guide](https://opencode.ai/docs/build/client), [OpenCode repo](https://github.com/anomalyco/opencode).

> **Current tree (0.2.3):** the pinned snapshot and generated inventory are
> `fixtures/opencode-v2/` and `crates/protocol-v2/src/operations.rs`; typed calls
> are in `crates/transport/src/client.rs`. Pairing-code redemption
> (`server.connect`) is implemented by `OpenCodeClient::redeem_pairing_code`,
> and `profiles::pair` uses it for one-use pairing links; `server.pair` has no
> transport method. The `project`/`model`/`config`/`credential` event kinds
> decode to `DecodedEvent::CatalogChanged` rather than `Unknown`: model, agent,
> command and MCP changes invalidate just their per-location catalog, and the
> rest keep their event kind as `CatalogChangeKind::Other`. `skill.updated`
> is `CatalogChangeKind::Skills`: the runtime re-reads the skills catalog for
> every cached location, coalescing a burst into one follow-up read.
> `skill.list` has a neutral summary
> in the OpenCode adapter, `experimental.skill.file` reads one skill file as
> bounded raw bytes, and `experimental.session.skill` activates a skill in a
> session. Enable/disable, install/remove and skill-specific reload have no
> pinned route. The deliverables
> below are the original contract, not a
> list of finished work; see [capability-matrix.md](capability-matrix.md) for the
> per-operation state.

## Deliverables

1. Store a normalized copy of the official OpenAPI document with `source_url`, `fetch_date`, upstream build/version, SHA-256 and a generated API operation inventory. Prefer type generation only if the produced Rust layer stays small, inspectable and tests against real server responses; handwritten narrow DTOs are acceptable with coverage.
2. `OpenCodeClient` construction takes an immutable `ServerEndpoint` (base URL **including any reverse-proxy prefix**), credential reference, TLS policy, connection generation, timeout policy and server ID. No globally mutable default base URL.
3. Strongly typed adapters: `ServerInfo`, `Project`, `Location`, `Session`, `Message`, `Part`, `Permission`, `Form`, `InboxItem`, `Model`, `Agent`, `Error`; include `Unknown`/extension fields where protocol forward compatibility demands it. DTOs must not leak directly to UI.
4. Typed operations returning `Result<T, ApiError>`; distinguish `Unauthorized`, `Forbidden`, `NotFound`, `Conflict`, `Busy`, `Incompatible`, `Transport`, `Decode`, `Cancelled`, `Timeout`, `ServerFailure`. Preserve status and redacted diagnostic ID.
5. Probe server info + metadata on connect; record version/capability matrix. **Do not infer support from client library version alone.** Verify operation availability on the server; keep experimental endpoints separately gated.
6. SSE parser with valid UTF-8 streaming, multiline `data:` handling, comments/heartbeats, bounded line/frame size, partial chunk assembly and controlled backpressure. Subscriber must drain promptly and offload slow processing.
7. V2 contract test suite: matching live v2 server + versioned response fixtures, HTTP mocks, invalid envelopes, unknown event kinds, proxy prefixes, expired auth and rate/connection failures.

## V2 endpoint inventory (verified against Nov 2026 API reference; request JSON must still be checked against pinned OpenAPI)

| Operation | Method/path | Contract to expose |
|---|---|---|
| Server info | `GET /api/info` | Endpoint readiness/capabilities; pairing trust context |
| Redeem pairing code | `GET /auth/connect/{code}` | Single-use token flow; sensitive path, log nothing |
| Location | `GET /api/location` | Server filesystem context; no local-path assumption |
| Location reload | `POST /api/location/reload` | Rebuilds every loaded location and re-reads configuration; not a reconnect |
| List/create sessions | `GET/POST /api/session` | Paging/filtering; creation location; parent linkage |
| Get/update/delete session | `GET/PATCH/DELETE /api/session/{sessionID}` | Exact qualified target; destructive confirmation |
| Move session | `POST /api/session/{sessionID}/move` | Project/location binding revision update |
| Session prompt | `POST /api/session/{sessionID}/prompt` | Durable admission semantics; no blind retry |
| Session message | `GET /api/session/{sessionID}/message/{messageID}` | Lazy full-message refresh |
| Session context | `GET /api/session/{sessionID}/context` | Compaction/context inspection; wire-only by OC-P1-8, the response carries no caller model |
| Session diff | `GET /api/session/{sessionID}/diff` | File-oriented diff data |
| Session inbox | `GET /api/session/{sessionID}/inbox` | Durable pending work; queue order |
| Change/cancel inbox | `PATCH/DELETE /api/session/{sessionID}/inbox/{inboxID}` | Delivery or cancellation of undelivered work |
| Switch agent/model | `POST /api/session/{sessionID}/agent` and `/model` | Server-verified selection, not client guess |
| Interrupt | `POST /api/session/{sessionID}/interrupt` | Explicit execution cancellation |
| Session forms | `GET /api/session/{sessionID}/form` | Pending user input; more scoped routes apply |
| Session permissions | `GET /api/session/{sessionID}/permission` | Pending approvals; response routes from pinned schema |
| Global events | `GET /api/event` | **Volatile** event stream across locations |
| Experimental session log | `GET /api/experimental/session/{sessionID}/log` | Optional durable log, not baseline dependency; `after` is exclusive, `follow` is explicit |
| Experimental session export | `GET /api/experimental/session/{sessionID}/export` | Complete projected transcript; `sanitize` is an explicit request |
| Experimental session import | `POST /api/experimental/session/import` | Re-imports a server export; a parent must exist before its children |
| Experimental session stats | `GET /api/experimental/session/stats` | Aggregate activity, usage and tool reliability for a range |

The spec also includes message list, form answer/cancel, permission answer, project/model/agent catalogs and plugin RPC. **Before implementing, generate their exact method/path/body/response mapping from the pinned OpenAPI** and store it in a machine-readable test matrix; this table is a development map, not a full endpoint catalog. Do not invent an endpoint from a method name.

MCP server mutation uses two pinned experimental routes. `PUT
/api/experimental/mcp/{server}` (`experimental.mcp.add`) installs a server or
replaces the one with the same name, connecting it immediately; there is no
separate update route. `DELETE /api/experimental/mcp/{server}`
(`experimental.mcp.remove`) stops it and drops it from the runtime set until
restart. `McpConfig` follows the pinned `Mcp.LocalConfigEncoded` and
`Mcp.RemoteConfigEncoded` shapes and keeps every field it does not name.

Only non-OAuth servers may be mutated or connected. A remote configuration
whose `oauth` field carries an object is refused before any request is sent.
Provider authentication and credentialing are not part of this client. An
absent `oauth` field is not a promise that the server will never ask for
authentication: a server that does reports `NeedsAuth` from `mcp.list` and is
left alone.

The runtime lifecycle uses two more pinned experimental routes. `POST
/api/experimental/mcp/{server}/connect` (`experimental.mcp.connect`) connects a
server at runtime, overriding a disabled configuration until restart, and
`POST /api/experimental/mcp/{server}/disconnect`
(`experimental.mcp.disconnect`) takes its tools away until it is reconnected.
Both carry the server name in the path and the location in the usual query,
and both answer `204` with no body. `Feature::McpConnection` publishes them,
and a location that does not know the name answers `404` with
`McpServerNotFoundError`.

Connect never authenticates. The route carries only a name, so before sending
it the adapter reads the location's `mcp.list` and refuses a server whose
reported status is `NeedsAuth`, with the same invalid-request answer the
configuration path gives an `oauth` object. That read is a preflight, not a
lock: a server that starts requiring authentication afterwards can still
answer `NeedsAuth`, and its tools are then never treated as connected.

Two MCP routes stay excluded. `POST /api/experimental/client-mcp/token`
(`experimental.mcp.client.token`) mints a short-lived WebSocket ticket, which
is credential issuance, and `GET /api/experimental/client-mcp`
(`experimental.mcp.client`) is the WebSocket upgrade that hosts a client MCP
server; this client's HTTP transport has no WebSocket channel.

`session.form.get` (`GET /api/session/{sessionID}/form/{formID}`) is a
read-only form detail. It decodes to the same `FormInfo` as the list; the
detail's `state` is not projected.

## Request routing and serialization

```rust
// Illustrative owned request target; exact implementation shape may differ.
struct RequestContext {
    server: ServerId,
    generation: ConnectionEpoch,
    session: Option<SessionKey>,
    location: Option<LocationKey>,
    operation: OperationId,
}
```

- `ServerId` chooses the actual HTTP client. `location` is a **server-defined** project directory/subpath; its case/separator behavior is determined by the host, not the frontend OS.
- Resolve paths by joining the base URL's path prefix using URL-safe APIs; do not use `Url::join("/api/...")` blindly because a leading slash can discard a reverse-proxy prefix. Cover prefixes with and without trailing slash.
- Network auth may use Basic/Bearer/session-token depending on the server/pairing flow. Store the credential in an OS secure store and inject it at request time. Never persist Authorization headers, query secrets or pairing URLs in redb logs.
- Enforce timeouts, response size budgets and download limits by operation; large tool outputs should be streamed/paged/fetched lazily where endpoints permit.
- Parse and preserve HTTP semantics: `204` is not JSON; `409` is not success; an interrupted request after send may still have been admitted.
- Support unknown optional JSON fields and versioned enum variants. Reject structurally inconsistent identities and implausibly sized payloads.

## Event handling

`GET /api/event` is **not a durable log**. The docs say slow consumers can overflow and disconnect, and events during disconnect are lost. Use one subscription per connected server (across locations), demultiplex by event's location/session payload, and mark affected objects dirty. On reconnect, overflow or uncertain sequence, fetch authoritative state and reconcile. Prefer targeted refresh by session but use a full server refresh after global invalidation. The optional session log may improve recovery only if probed and semantically verified; the probe below did not verify it, so it is not used.

Event families to recognize early: session created/moved/archived/deleted; step/execution state; text and reasoning deltas; tool input/progress/success/failure; form and permission requests/replies; inbox delivery/cancellation; location shutdown; project, model, config and credential changes. Unknown events must not crash the client or silently mutate another server.

## SSE resume and the session log: probe result

Neither resume mechanism is durable on the current server. Do not adopt a cursor; reconcile after every reconnect.

I probed a throwaway OpenCode 2.6.3 server on 127.0.0.1:47531 with isolated XDG config, data, state and cache directories under a scratch folder, a throwaway basic-auth password, and no model traffic. I opened `/api/event`, recorded event ids, disconnected, caused `session.created` and `session.renamed` events through the HTTP API, then reconnected with the `Last-Event-ID` header set to the last observed id. The resumed stream began with a fresh `server.connected` and delivered none of the missed events. Reconnecting from an earlier id replayed nothing either. A control reconnect without the header behaved the same.

The stream frames carry the event id inside the JSON payload (`data: {"id":"evt_...","type":...}`) and no SSE `id:` line. `EventStream::last_event_id()` reads the SSE id field, so against this server it stays `None` and `event_stream_after` has no cursor to send in the first place.

`GET /api/experimental/session/{sessionID}/log` is also not usable as a resume source here. It accepts `after` and `follow`, but every read returned only `log.synced` with the aggregate's current sequence, never the stored durable events. With `follow=true` open it still did not deliver new durable events. The pinned OpenAPI describes it as an experimental durable log; the live server exhibits a sequence high-water mark, not replay.

The same probe did show that durable events carry `durable` metadata with an aggregate id and sequence. The server records the sequence. It does not replay it over either stream. Reconciliation from authoritative state remains the only reliable recovery path.

## Avoidables and traps

- **Avoid** `@opencode/sdk` embedding the server in the GUI, v1 API paths, floating client SDK versions, auto-guessing method names, unqualified session IDs and synchronous network work on the render thread.
- **Trap:** `Session.ID` alone is only unique within a server; even one server's session may move between projects. Bind commands to current location scope without making location part of immutable session identity.
- **Trap:** a successful POST response is different from an event indicating completion. Durable prompt admission may precede long-running execution.
- **Trap:** assuming `/api/event` replays missed events; assuming plugin events can be rendered as known native events; treating all 401/404 as the same UX state.
- **Trap:** token leakage via `Debug` derived structs, error URLs, HTTP tracing, crash reports or tool-output telemetry.

## Acceptance tests

- All operation definitions match the pinned OpenAPI operation IDs; an incompatibility matrix enumerates unknown endpoints.
- Two concurrent clients with different base URL prefixes and credentials never cross requests.
- Deliberate delayed response from old connection generation is ignored; a 401 on A never signs out B.
- SSE fragmented across arbitrary byte boundaries reconstructs exact events; slow reader overflow causes resync; unknown event triggers diagnostic and safe refresh.
- Drop connections after sending a prompt: client reports "confirmation pending" and queries inbox/messages instead of auto-resending.

Related: [sessions](sessions.md), [connections](local-and-remote-servers.md), [Tokio](tokio.md), [interactions](interactions.md).
