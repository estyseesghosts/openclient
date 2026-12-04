# Tokio runtime — supervision, bounded work, cancellation and recovery

**Design goal:** a Rust-first, concurrently connected multi-server client without a global god-controller, hidden retries or orphan tasks. Core runs identically under desktop and Android; renderer threads are never Tokio task executors. Primary references: [Tokio shutdown](https://tokio.rs/tokio/topics/shutdown), [Tokio channels](https://tokio.rs/tokio/tutorial/channels), [Tokio runtime](https://docs.rs/tokio/latest/tokio/), [Margarita event pump](https://github.com/estyseesghosts/margarita/blob/main/src/adapter/event-pump.ts).

> **Current tree (0.1.8):** the names below are design intent. Implemented types
> are `ServerRegistry`, `ServerHandle` and `ServerCommand`
> (`crates/runtime/src/{registry,commands}.rs`) and `ConnectionStatus`
> `{ Connecting, Ready, Offline, Unauthorized, Incompatible, Stopped }`
> (`crates/runtime/src/snapshot.rs`). Tasks are `tokio::spawn` with abort on
> drop; there is no `CancellationToken`, `JoinSet`, `CommandEnvelope`,
> `RefreshScheduler` or per-server HTTP semaphore.

## Deliverables

- `ClientRuntime`/supervisor holds server registry and owns a child task group per `ServerId`/connection generation. Supervisor cleanup awaits child completion with a bounded shutdown policy.
- Each server has (1) a serialized control mailbox, (2) bounded HTTP concurrency and priority budget, (3) one SSE reader and coalescing event pump, (4) reconcilers for catalogs and watched sessions, (5) credential/auth lifecycle.
- Use `tokio::sync::mpsc` (bounded) for commands/events, `oneshot` for command result, `watch` for latest state, `CancellationToken` for task trees and `JoinSet`/tracked handles to await/observe spawned tasks. Choice is per data shape; not every observation belongs on a broadcast queue.
- Define `CommandEnvelope { target, command_id, client_request_id, observed_binding, connection_epoch, result_channel }`. No command looks up mutable selected route after enqueue.
- Error taxonomy and retry policy: distinguish transient transport from permanent auth/schema/client errors; exponential backoff with jitter and cap for SSE reconnection. Never retry state-changing POST blindly.
- Implement an explicit `RefreshScheduler` with `Urgent` (permissions/questions/user commands), `Foreground` (active transcript), `Visible` (overview rows), `Background` (stale metadata) queues. Priority must not be starvable: bounded per-server and global quotas.
- Bound in-memory event queue and payload bytes, report overflow as `RequiresReconciliation` rather than dropping silently. Maintain targeted dirty sets `(ServerId, SessionKey)` and full-server invalidation for global events.
- UI subscription publishes immutable lightweight deltas/snapshots by stable key and revision; backpressure from a renderer cannot block SSE reading or another server.
- Lifecycle contract: dispose tab/view = cancel view subscriptions and UI-only effects; disconnect server = cancel that server's worker tasks, **not remote agent execution**; app shutdown flushes drafts, closes redb cleanly and stops own tasks, not OpenCode service.

## Actor topology

```text
                          AppCoordinator
                         /       |      \
                 SessionStore  ViewSubs   CacheWriter
                        ^        ^           ^
                        |        |           |
              ServerSupervisorRegistry -------
                |       |          |
           Server A  Server B    Server C
          /   |   \     ...        ...
       HTTP  SSE  Reconcile
```

Keep actor state narrow. `ServerSupervisor` owns connectivity and protocol operations, not Markdown formatting or current UI scroll state. `ConversationStore` owns canonical content; `ProjectionEngine` is pure or incrementally cached; neither owns TLS sessions.

## SSE reconciliation state machine

`Disconnected -> Connecting -> InitialSync -> Live -> Degraded/Resyncing -> Live` or `Unauthorized/Incompatible/Stopped`. Events arriving during initial sync must be buffered in a bounded ring or mapped to dirty objects, then reconciled with HTTP snapshots; an old GET may not overwrite changes observed after it started. Either use per-object revision/epoch compare or repeat refresh for anything dirtied during the GET.

Stream input is volatile. On normal reconnect, timeout, buffer overflow or unknown-but-relevant event, schedule authoritative refresh. Prefer fetching active/visible sessions before cold history. Old server generation means **discard result unconditionally**.

## Cancellation and task safety

- Every `spawn` must be recorded/owned by a supervisor or a documented durable task owner. `CancellationToken` is cooperative; clean up after cancellation and await tasks, don't assume dropping a handle stops work.
- On server removal: increment generation before stop, cancel reader, drain/abort as appropriate, close credential handles and invalidate old pending effects; guard late response handlers.
- No `MutexGuard` held across an `.await` without a compelling documented reason. Prefer a single actor owner for mutable maps.
- redb and filesystem work are blocking: use a controlled blocking worker (`spawn_blocking` if necessary) with explicit queue pressure. Don't spawn an unbounded blocking task per event.
- Do not spawn one task per token update or per transcript row; batch events into bounded semantic revision commits.
- Mobile lifecycle: visible foreground streams only according to OS rules, move to reconnect-needed on background, reconcile on resume; never silently promise continuous background operation.

## Avoidables and traps

**Avoid:** `Arc<Mutex<Everything>>`, `broadcast` for huge contents, detached background tasks without cancellation ownership, unbounded channels, single global SSE stream for all servers, panic on unknown events, timer-per-token, busy loops and periodic full-catalog polling.

**Trap:** `tokio::select!` cancellation drops an in-flight future that may have already sent a request; the remote operation might still happen. Differentiate local cancellation from server-confirmed interrupt.

**Trap:** if a GET begins before SSE event X and finishes after it, naively applying it loses X. Use revision/generation/dirty-after-request checks.

**Acceptance:** saturate server A with 10k events/sec while B receives a permission request; B remains responsive within a measured budget. Kill A, re-pair A, disconnect a view mid-sync, kill process after draft enqueue, suspend/resume Android. Assert no orphan tasks, cross-server mutations or lost replay-required flags.
