# Performance baseline (published 2026-11-25)

This is the first published baseline for Sandcat. It was measured with the
deterministic headless harness at `tools/bench`; the raw JSON is committed as
[performance-baseline.json](performance-baseline.json). The harness uses fixed
fixtures and an explicit iteration count, so the numbers can be reproduced.

## Reproduce

```powershell
cargo run --release -p sandcat-bench --locked   # from core/
$env:SANDCAT_BENCH_ITERATIONS = '64'   # optional; default is 64
```

Environment: Windows x86_64, Rust 1.98.1 toolchain (manifest `rust-version`
1.98), release profile with thin LTO and one codegen unit, 64 iterations per
workload. Timings are wall-clock nanoseconds around the measured call only;
fixture construction is not included.

## Measured core paths

| Workload | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |
|---|---:|---:|---:|---:|
| `projection_refresh_10k` | 4.61 | 13.84 | 16.83 | 16.83 |
| `coding_refresh_100` | 0.038 | 0.041 | 0.414 | 0.414 |
| `coding_refresh_1k` | 0.495 | 0.514 | 3.93 | 3.93 |
| `coding_refresh_10k` | 16.97 | 23.36 | 67.47 | 67.47 |
| `conformance_replay_with_faults` | 0.014 | 0.072 | 0.097 | 0.097 |
| `viewport_anchor_10k` | 0.82 | 1.12 | 1.96 | 1.96 |
| `redact_settings_1k` | 1.03 | 1.18 | 1.45 | 1.45 |

`projection_refresh_10k` recomputes a full projection over 10,000 canonical
messages. Each iteration builds a fresh projection, so the samples measure
the cold recompute rather than revision-matched cache reuse; the same holds
for `coding_refresh_*` and `merge_tool_run_1k`. Samples published before
that fix reused one projection across iterations and mostly measured the
warm walk, so they are not comparable with fresh runs of those workloads.
It is deliberately reported as-is: the current projector preserves
row identity and avoids re-projecting unchanged messages, but it still walks
the full message list to build the next item vector. This is a known cost and
the reason renderer work must be driven by the returned `ChangeSet` rather than
by republishing all rows. Any future incremental index must beat this p50 on
the same fixture and preserve the conformance trace exactly.

The three `coding_refresh_*` workloads use the same deterministic consumer
session at 100, 1,000 and 10,000 messages. It contains user prompts with an
inline attachment every tenth turn, assistant prose and reasoning, three tool
calls per assistant message (more than 100 tools at the medium scale), edit
rows with a unified diff, and deterministic shell failures. The fixture test
asserts the tool/edit/failure counts before it can be used as a benchmark.

`viewport_anchor_10k` sets 10,000 measured rows, moves into history, prepends a
row and computes the visible window. `conformance_replay_with_faults` exercises
duplicate and reorder faults followed by authoritative reconciliation.
`redact_settings_1k` redacts 1,000 untrusted JSON entries with the diagnostics
crate used for reports and backups.

## Performance ownership

- The transcript consumes incremental `ChangeSet` plans; a text delta does not
  rebuild the sidebar or command catalog.
- Opening **Session Changes** may fetch a diff; the ordinary transcript never
  does. Explicit settled turns are cached, while the newest turn is volatile and
  refreshed only when the reviewer asks.
- A closed subagent manager issues no descendant polling; one child-list request
  is made when the active session changes.
- A closed model/command picker does not run filtering. Its catalog is replaced
  only when the server returns a new catalog revision.
- A closed queue view retains only `InboxUser` metadata; it does not render rows
  or issue per-token refreshes.

## Streamed-mutation and session-index workloads (2026-11-27)

The original suite refreshed an *unchanged* 10k store, so it could not reveal
per-token work. `tools/bench` now also runs:

- `streamed_delta_10k`: loads 10,000 historical messages, then repeatedly applies
  one streamed text delta to one active message through
  `ConversationStore → Projection → presentation::TranscriptState`. It reports
  work counts as well as time so the incremental contract is provable without
  relying on a machine-specific nanosecond budget.
- `session_index_100/1k/10k`: one-pass `client_core::SessionIndex` construction
  plus a constant-time child lookup at each scale.

Snapshot application is also revision-gated per derived model: transcript/list,
sidebar sources, command descriptors, pending-user rows, shell rows, Inspector
subagents, queue table and search hits each have an explicit dirty condition.
A catalog-only or connection-only publication no longer rebuilds unrelated
models, while a catalog update still bumps the transcript revision because model
names are rendered there.

At the reference run (32 iterations, release; raw output in
[bench-after-release.txt](bench-after-release.txt)) the counts were exact per
iteration, independent of clock noise:

| Count | Before incremental rows | After incremental rows |
|---|---:|---:|
| Projected messages recomputed | 1 / delta | 1 / delta |
| Projected inserted/updated/removed | 1 / delta | 1 / delta |
| Presentation rows rebuilt | 15,000 / delta | **2 / delta** |
| Rows returned to the renderer | 1 / delta | 1 / delta |
| `streamed_delta_10k` p50 | 158.9 ms | **72.1 ms** |

Both runs used the same release command, fixture and 32 iterations. The
after-run raw JSON is [bench-after-incremental.txt](bench-after-incremental.txt).

A final rerun after the last traversal changes (same command, 32 iterations;
raw output in [bench-after-final.txt](bench-after-final.txt)) measured
`streamed_delta_10k` p50 **67.8 ms**, 64 presentation rows rebuilt over 32
deltas (2 / delta), 1,136,000 canonical items traversed over 32 deltas
(35,500 / delta) and 32 rows returned to the renderer. "Canonical items
traversed" is not an instrumented traversal count: it is the item count of the
published slice, rows plus children, added once per iteration
(`tools/bench/src/main.rs`, `canonical_item_count(&active)` near line 451;
the helper is defined near line 129). `projection_refresh_10k` measured 12.0 ms
p50 and `session_index_10k` 3.6 ms p50 in the same run.

`TranscriptState::apply` now keeps the canonical identity/revision signature of
the previous pass. A same-session update with live shell tails absent finds the
first changed item and reuses the stable presentation-row prefix; rebuilding
resumes at the start of the trailing activity run so a status change that merges
or splits a burst cannot reuse a stale row. A detailed/compact switch, a
session change, a prepend/reorder, or any live shell tail forces a full pass.

### 2026-11-27 follow-up runs

Raw output: [bench-cleanup2-8a.txt](bench-cleanup2-8a.txt) and
[bench-cleanup2-8b.txt](bench-cleanup2-8b.txt); 64 iterations on the same
reference machine, `cargo run --release -p sandcat-bench --locked`.

- `streamed_delta_10k` p50 was 82.27 ms before the one-pass merge and 74.59 ms
  after it (8b). It is no longer correct to attribute the remaining time mainly
  to `Projection::refresh`: the 8a split measured `apply_event` + refresh at
  31.77 ms (38.6 %), the published-slice copy at 0.32 ms (0.4 %) and the
  presentation pass at 50.18 ms (61.0 %).
- `merge_tool_run_1k` dropped from p50 396.84 ms / p95 415.14 ms to p50 1.46 ms
  / p95 1.63 ms after the one-pass merge.
- `projection_refresh_10k` was 13.90 ms p50 before and 16.79 ms p50 after the
  merge (p95 24.71 → 21.32 ms); `coding_refresh_10k` was 30.04 → 35.38 ms p50.
  These are within noise of the earlier run; use the 2026-11-27 numbers when
  judging a candidate against this baseline.
- Session-index construction still scales linearly (≈0.02 / 0.21 / 2.47 ms p50
  at 100 / 1k / 10k).

## Not measured (declared gaps)

The following M5 exit fields require renderer or device instrumentation and are
**not** claimed here. Do not quote this document as evidence for them.
| Field | Status | Instrumentation required |
|---|---|---|
| Startup time to first window | Not measured | Windows ETW/`QueryPerformanceCounter` around `open_window`; cold and warm runs |
| Idle RSS and CPU | Not measured | Process sampler over a settled 3-server session; separate UI and server processes |
| Frame p95/p99 | Not measured | GPUI frame timestamps and Makepad frame trace on defined devices |
| Input latency | Not measured | Event-to-paint trace for composer keystrokes and touch |
| Cached bytes | Not measured | redb file size plus per-table byte accounting from `storage-redb` |
| Fetch count | Not measured | Counting HTTP adapter in `transport` over a scripted session replay |
| Android device matrix | Not measured | Two physical configurations with trace export |

## Regression gate

Compare a candidate build against this file with the same command and 64
iterations. A change is a regression when p95 for any measured workload grows
by more than 25 percent without a documented, reviewed tradeoff. Renderer
changes need their own device trace; a faster core benchmark does not excuse a
transcript anchor regression.

## Published-slice copy and shell counting (cleanup Task 04, 2026-11-28)

`Actor::refresh_projection` still publishes `projection.items().to_vec()`. It
was evaluated for replacement with chunked or changed-suffix publication and
kept: the copy clones one `Arc` per row, measured 0.32 ms of an ~80 ms streamed
delta at 10,000 messages (0.4 %, `streamed_items_copy_10k`, 8a split above). A
chunked slice would change every consumer of `ActiveConversation::items` for no
measurable gain. Revisit if the presentation pass shrinks enough for the copy
to matter.

The desktop no longer rescans the transcript for running shells on each
publication. `presentation::TranscriptState::running_shells` is maintained with
the rows each apply replaces.
