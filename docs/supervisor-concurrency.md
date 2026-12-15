# Supervisor concurrency and completion delivery (cleanup-4 Task 10)

## Three request classes

Every supervisor owns independent pools and local queues per class. The pools
are per server; one slow host cannot consume another host's capacity.

| Class | Network permits | Local queue | Carries |
|---|---:|---:|---|
| Urgent | 8 | 32 | interrupt, permission reply, form reply, child interrupt |
| Scenario | 8 | 64 | prompt, named command, create/fork, session mutation, inbox mutation, agent/model switch, background tools |
| Bulk | 8 | existing per-task wait | session lists, history, catalogs, shell polls, diff, export, inspection, inbox/delivered-message reads, pending reloads |

Urgent work never waits behind scenario work: it has a separate pool and queue.
A saturation of prompts, commands or mutations therefore cannot delay an
interrupt or a permission/form reply. Scenario work cannot consume the bulk read
pool either.

The bulk pool keeps its existing semantics. Its permit covers only the network
future and is released before the completion is queued.

History flights are indexed by qualified `SessionKey`: each session can have a
tail/reconciliation read and one older-page cursor read at the same time. Same
cursor older-page callers share one request and receive the same result. A
completion is accepted only when its captured connection epoch, binding,
`ViewGeneration`, and (for older pages) cursor still match. Events observed
during a flight leave a dirty hint; the next reconciliation drains it even when
the prior read failed. Transient history-read failures use three retries with
250/500/1000 ms backoff. Other transport failures do not retry. A failed read
keeps the last confirmed rows and publishes `TranscriptState::Stale` with a
session-specific history reason. Invalid, oversized, control-character and
repeated cursors stop paging and are reported as stale instead of looping.

The one server event pump routes transcript events to the resident view named
by the server-qualified session key, regardless of the compatibility route.
Projection updates, cached usage and persistence use that same key. An event
for a known unresident session records one bounded dirty marker; acquiring that
session reads its authoritative tail. Unknown owners coalesce into a catalog
refresh without creating a local session. When history completion drains queued
events, it runs the same reducer before merging the page; duplicate event IDs
are ignored when the deferred envelope is later processed.

Shell start/end, inbox delivery, idle, compaction and committed-revert events
can change history without carrying message content. They mark the owning
resident history stale and request a tail read, or leave a dirty marker for an
unresident session. Acquiring a session always requests a tail page, including
when its dirty marker was set while it was evicted.

Stream loss marks resident histories stale. Reconnection starts an
authoritative tail read for each still-known resident session without changing
the selected route. A resident history remains stale until its own read
succeeds; a failure retains its last confirmed rows and visible reason.
Previously materialized but evicted histories also become stale during the gap;
they are reconciled on their next acquisition rather than read eagerly.

## Conversation residency

`ServerHandle::subscribe_session` acquires a qualified session without
changing the compatibility selection. It returns a `watch::Receiver` of
immutable `SessionViewSnapshot` values. Receivers for the same session share
one actor-owned channel and one residency lease; clones retain the lease until
the last receiver is dropped and the supervisor reaps it on its next tick.
Closed receivers and cancelled acquisition requests are reaped the same way.
An unknown or foreign key is rejected before creating a view. A deleted
session publishes a snapshot with no resource or action target.

Each detail stream has its own publication and transcript revisions, starting
at zero when its first subscriber acquires it. It reports whether authoritative
history has loaded separately from session action readiness. Its rows reuse the
resident projection's `Arc` slice; a change to another session does not advance
that transcript revision or replace its rows. The snapshot includes session
readiness, usage, and the last known jobs.

`ServerHandle::refresh_session(target)` schedules an authoritative tail read
for one resident view without touching the compatibility selection. It answers
`Scheduled`, `NotResident`, `StaleTarget`, `ForeignServer`, `UnknownSession` or
`Offline`; the read's result arrives on the session subscription. Sandcat's
desktop reconciles its own selected view through it, and `core-consumer` runs
two readers on different sessions of one server. Job refresh on future events
and shell tail subscriptions are separate remaining work; the legacy selected
snapshot remains available.

Prompt completions settle against the session they were sent to, recorded on
the completion itself. A delivered message is inserted into that session's
resident view, or marks it dirty when unresident. An unknown admission (the
request may have committed before the acknowledgement was lost) is never
resent: it reconciles exactly the originating session's transcript tail and
inbox, so a lost acknowledgement for B leaves the displayed A, its inbox and
its transcript untouched. Parallel admissions to different sessions settle
independently in whatever order their acknowledgements arrive. A steer
backgrounds blocking work found in the steered session's own view; the
one-shot "background the next shell" intent is armed against that session's
running set and is neither fired nor cleared by another session's shells.

The supervisor retains detailed views by qualified `SessionKey`. Reader leases
and an internal shell-poller lease prevent live consumers from losing their
view. Releasing one reader removes only that reader's lease; deletion removes all
leases for the deleted key. Views with no lease enter an oldest-first eviction
queue.

The default unleased-view budget is **8 views and 32 MiB estimated retained
bytes**; `SupervisorConfig::residency` (`ResidencyBudget`) sets it per server,
so a client that switches among many recent sessions can keep more of them
hot. Reacquiring a still-resident view serves its transcript in the first
subscription snapshot without a first-page read. A budget pass evicts the oldest unleased view until both limits hold.
The active compatibility route and explicitly leased views are never evicted;
when those pins alone exceed the configured limits, the pass reports that
pressure instead of dropping live state. Eviction removes recoverable
conversation, projection, usage, diff and cursor caches. It does not remove
drafts, authoritative session catalog data, queued prompts or pending requests.

The estimate counts serialized canonical message payloads, row and tool-child
payloads, retained diff patches, per-session shell buffers, map entries and
references. It is a deterministic estimate, not an allocator/RSS measurement;
shared snapshot copies and allocator fragmentation are excluded. The actor
refreshes per-session external-owner estimates before each publication and
caches the view estimate until the next mutable access. Budget pressure and
eviction counts are emitted through `tracing` as
`conversation residency budget enforced`, including resident count and estimated
bytes. Tests cover cross-server key collisions, shared leases, deletion cleanup,
deterministic count/byte eviction, large diff payload accounting and
session-qualified shell accounting.

## Local admission versus server admission

A control request is admitted in two steps:

1. Its class's local queue must have a slot. `admit_urgent` / `admit_scenario`
   use `try_acquire_owned`, so a full queue is decided immediately on the actor
   thread.
2. The spawned task then acquires a class network permit. Only after that does
   it call OpenCode.

A request waiting locally has not reached the server. A full local queue returns
a typed local outcome and dispatches nothing:

| Operation | Local outcome |
|---|---|
| prompt | `SubmissionOutcome::NotAdmitted { reason }` |
| command | `CommandOutcome::LocalOverload`, or `NotAdmitted` before dispatch |
| create | `CreateSessionOutcome::LocalOverload` |
| session mutation/fork | `SessionMutationOutcome::LocalOverload` |
| inbox mutation | `InboxMutationOutcome::LocalOverload` |
| permission/form reply | `InteractionReplyOutcome::LocalOverload` |
| identity switch/background | `Err(reason)` naming the local queue |

A locally refused request is never represented as a server rejection.

## Cancellation and indeterminate completion

Control futures carry a `CallerSettlement<T>`:

- before network dispatch, cancellation sends the provably-not-admitted outcome;
- after `mark_dispatched`, cancellation sends the indeterminate outcome because
  the request may have reached OpenCode;
- normal completion takes the sender before constructing the actor completion,
  so guard drop is silent.

On shutdown a dispatched prompt therefore settles as
`SubmissionOutcome::Unknown`, not a dropped channel or a false rejection.
Connection replacement aborts non-durable control work and classifies it the
same way; create/session mutations remain durable because their acknowledgements
stay meaningful after the replacement.

## Bounded completion delivery

Completions still use two bounded channels:

| Queue | Capacity | Carries |
|---|---:|---|
| reliable | 256 | prompt/submission outcomes, mutations, permission/form replies, interrupts-with-result, inbox, diff, export, inspection, children, cache flush |
| advisory | 32 | history tail, session list, catalogs, shell output, pending reload, plain interrupt |

A full reliable queue applies backpressure to the worker. At shutdown the actor
drains already-queued completions before aborting any task, so a caller whose
completion was queued or blocked on a full queue still receives its typed
outcome; a task aborted while queueing afterwards settles through its
`CallerSettlement` guard instead of a dropped channel. Advisory completions
carry no caller, so after that drain window they may be discarded. A full
advisory queue otherwise only applies backpressure to advisory work and counts
an `advisory_backpressure` event. Workers never hold actor state or a lock, and
a worker releases its network permit before queueing.

## Counters

`ServerHandle::request_stats()` returns:

| Field | Meaning |
|---|---|
| `in_flight` | tracked tasks not yet retired |
| `issued` / `retired` | monotonic lifetime counters |
| `active` | bulk tasks currently holding a permit |
| `waiting` | bulk tasks waiting for a permit |
| `urgent_waiting` / `urgent_active` | urgent local queue depth and network use |
| `scenario_waiting` / `scenario_active` | scenario local queue depth and network use |
| `local_overloads` | control requests refused by a full local queue |
| `completion_depth` | completions produced but not yet handled by the actor |
| `max_dispatch_ns` | worst readiness-to-dispatch latency observed |
| `advisory_backpressure` | advisory queue-full events |

`completion_depth` is incremented before queueing and decremented when the actor
receives the completion, so it includes workers blocked on a full queue.
`max_dispatch_ns` is sampled from `TrackedCompletion::ready_at` at dispatch time.

## Fair progress tests

- `bulk_reads_are_bounded_and_control_replies_do_not_wait_for_them` saturates the
  bulk pool and proves a permission reply still settles.
- `urgent_control_settles_while_scenario_work_is_saturated` holds every scenario
  permit behind a prompt gate, then proves an interrupt, a permission reply and
  a form reply settle without waiting for scenario work.
- `a_full_scenario_queue_refuses_locally_before_dispatch` fills the scenario pool
  and local queue, proves the next prompt is a typed local overload, and proves
  only the permitted requests reached the fake server.
- `cancellation_before_dispatch_is_not_admission_and_after_dispatch_is_unknown`
  splits prompts into dispatched and locally queued work, replaces the
  connection, and proves the two cancellation classes are distinct.
- `scenario_capacity_is_independent_per_server` holds one server's scenario pool
  while the other server admits a prompt.
- `shutdown_retires_in_flight_requests` stops the supervisor with a dispatched
  prompt and asserts a typed `Unknown`, then proves no task or permit survives.

## Persistence and actor I/O review

- `persist_messages_for` / `persist_message_for` use `StorageHandle::try_cache_message`,
  a non-waiting bounded enqueue. A full queue drops the cache write and records
  a diagnostic; the content revision stays unacked so the next event retries.
- `persist_sessions` awaits `StorageHandle::cache_session`, which only enqueues
  onto the storage worker's bounded command channel.
- `flush_persisted` is now a tracked internal completion. The actor no longer
  awaits the storage worker's redb commit at the end of a turn; the result
  advances committed-message bookkeeping or records an error on the actor.
- No disk read or write happens directly on the actor thread. The one storage
  read the actor still awaits inline is the cache-sequence lookup when a
  session opens; it is a round-trip to the storage worker, not disk I/O on the
  actor, and it carries a deadline (below).
- Connection setup (`info`, first session list, event-stream open) remains a
  serialized lifecycle barrier: commands sent during a replacement stay in the
  bounded command mailbox and are handled after the connection settles. It does
  not spawn unbounded work.
- Inline awaits on the actor are deadline-bounded: 30 s for network calls
  (matching the adapters' own request budgets) and 10 s for storage
  round-trips. A hung adapter or storage worker therefore surfaces as a typed
  timeout and a reconnect instead of freezing command, input and completion
  processing with `Shutdown` stuck behind it in the mailbox.
- A task that dies without settling (a panicked adapter task) is reaped on the
  supervisor tick: every per-request reservation recorded by request id (shell
  polls, job and inbox reads, catalog slots, goal mutations, compaction
  requests, queue dispatch, interaction answering flags, pending reads and
  in-flight revert phases) is cleared for that id only, leaving live siblings
  untouched. Supervisor shutdown joins the actor task (bounded, then aborted)
  and forces the published snapshot to `Stopped` if the actor panicked or
  wedged, so a dead supervisor never hides behind a live-looking snapshot.

## Child-session ancestry

`client_core::request_ownership` decides ownership from the bounded catalog
alone and answers `Unknown` when a link is missing. `runtime::ancestry::
AncestryVerifier` resolves exactly those cases: it follows catalog parents
first and reads only missing links with `ServerHandle::session_parent`
(`GET /api/session/{id}`). Reads are bounded in depth (16), deduplicated while
in flight, timed out individually (5 s) and capped (8 outstanding; a lookup
that cannot start is `Unresolved(Saturated)`, never queued). Only server
answers are cached, tagged with the connection epoch, and ignored after a
reconnect; `invalidate` and `clear` drop evidence after a move, deletion or
unpairing. Verdicts are `Verified { depth }`, `Unrelated(reason)` or
`Unresolved(reason)`; only `Verified` is owned, so an unknown child never
gains a permission by fallthrough. Verification is per request, so direct
requests publish immediately while a slow child lookup proceeds.

## Hot sessions and subagent prewarming

`client_core::HotSessions` holds up to N session subscriptions,
most-recently-used first. A held session stays leased and current, so
switching to it is a lookup rather than a first-page read; the oldest is
released when the capacity is exceeded and then falls under the supervisor's
`ResidencyBudget`. `prewarm_children(parent)` lists a parent's subagents and
holds as many as fit at the cold end, never evicting a session the user
visited, and reports which children were warmed, skipped or refused.
