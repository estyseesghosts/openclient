# Incremental transcript refresh (cleanup-3 Task 13)

ADR 0004 was reviewed and accepted before the code changed; see its approval
review. Work landed in three reviewed commits:

1. canonical store change log (`ConversationsStore::drain_changes`),
2. projection splicing and change-log-aware refresh,
3. presentation prefix reuse and incremental source/auto-expansion updates.

## What changed

- `ConversationStore` records `updated`, `moved` and `full_rebuild` effects.
  Duplicate events record nothing. Identical authoritative pages record
  nothing.
- `Projection` keeps per-message raw rows plus store slots. A content-only
  change replaces that message's rows; other raw rows keep their `Arc`.
  Adjacent tool runs are re-merged and an unchanged run reuses its published
  `Arc`. Moves, removals and bulk replacements fall back to the full walk so
  order and deletion are never guessed.
- The runtime drains the store log and calls `refresh_changes`. The history
  prepend path uses the same entry point.
- `TranscriptState` stores the canonical source set and updates only the
  replaced tail. The stable prefix keeps its `ids`, `revs`, rows, auto-expanded
  set and signature cache; reconciliation runs on the suffix with an index
  offset. Structural insertions inside the suffix fall back to a reset rather
  than pretending they were list prepends.

## Tests

- Store: one update per event, duplicate event empty, snapshot rebuild only on
  a real change, prepend marks new rows updated and old rows moved.
- Projection: middle edit splices one message and preserves both untouched
  `Arc`s; append inserts; reorder publishes the new order; removal drops the
  row; duplicate event performs no refresh; tool-group merge identity remains
  unchanged for untouched runs.
- Presentation: tail delta rebuilds one row, no-op rebuilds none, group growth
  refreshes one row, reorder/shrink resets, append/prepend report the right
  plan.
- Conformance replay, reconnect, stale-page and full-rebuild tests remain in
  the workspace suite.

## Typed todo and turn plan

Todo tool input projects into typed items instead of raw argument JSON. A
completed todo call is the list in effect, and a staged revert boundary
bounds which calls count: the list is the last completed one before the
boundary, so a revert does not erase it. An empty list and a missing one stay
distinct, and a status this build does not name stays unknown with the
harness's own text.

Turn plans stay Codex-only live state in `runtime::TurnWork`. Codex's
`turn/plan/updated` event replaces the plan of its turn, and the supervisor
keeps the latest plan for the 16 most recently updated sessions. A harness
that never emits a turn plan never gets one invented for it.

## Benchmark

Release, 64 iterations, same machine as the cleanup-3 baseline:
[bench-cleanup3-task13.txt](bench-cleanup3-task13.txt).

| Workload | Cleanup-3 baseline p50 | Now p50 | Now p95 |
|---|---:|---:|---:|
| `streamed_delta_10k` | 100.84 ms | **15.66 ms** | 20.50 ms |
| `streamed_refresh_only_10k` | 45.63 ms | 2.90 ms | 7.23 ms |
| `streamed_items_copy_10k` | 0.31 ms | 0.34 ms | 0.37 ms |
| `projection_refresh_10k` | 22.89 ms | 7.28 ms | 12.47 ms |
| `merge_tool_run_1k` | 1.38 ms | 1.25 ms | 1.33 ms |

`streamed_delta_10k` p50 is below ADR 0004's 30 ms acceptance target, and the
p95 is also below it on this run. `streamed_delta_work` for the same run reports
64 projected message recomputations and 128 rebuilt presentation rows over 64
iterations: one changed message and two rows per delta, independent of the
10,000-message transcript length.

The publication step no longer copies a flat slice. The runtime publishes
`projection::TranscriptRows`, which stores rows in 256-row chunks and reuses
every unchanged chunk when one row changes. `streamed_items_reconcile_10k`
now measures that reconciliation instead of the removed
`Arc::from(items.to_vec())` copy; see
[the shared-core note](../../docs/chunked-row.md) for the client migration this
implies.
