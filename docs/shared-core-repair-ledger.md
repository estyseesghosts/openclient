# Workstream 01 operation ledger

The [baseline receipt](shared-core-repair-baseline.md) records the audit mapping,
checkout and ownership. This ledger tracks the implementation and evidence
available during repair. The original handoff revision for both frontend lanes
was `f400a4d` on `repair/shared-core`. The chunked publication change recorded
below is a later, deliberate contract revision; its exact SHA and the frontend
migration are named in the S10 receipt. Later documentation-only commits do not
change the contract.

| Task | OpenCode production path | Codex production path | Evidence and remaining work |
| --- | --- | --- | --- |
| S1 profiles | `profiles::registered_profiles` and `registered_connector`, then OpenCode version probe | Same registry path, then app-server initialize and account read | Capability is fixed per registered profile; the harness is never inferred from a model or endpoint name. Mixed-server registration, profile mismatch, shutdown and a missing executable are covered. Codex validates the initialize product/version and rejects malformed responses; OpenCode is pinned to 2.4.3 bytes with 2.4.4 compared in `PIN.json`. Version matrix below. |
| S2 sessions | Session list, active state and lifecycle through the runtime | Paged root and child lists through `thread/list`. Active resumed threads reconcile against `thread/turns/list`. | Exact-parent paging across empty pages, busy-before-turn-ID, resume-turn reconciliation, late events, stale results, duplicate raw IDs across hosts, reconnect during a read, arbitrary working directory and one initial prompt have deterministic coverage. |
| S3 interactions | Pending inventory and event settlement through the shared supervisor | A locally written reply remains pending until the matching `serverRequest/resolved` | External form reply, exact Codex settlement, two hosts with equal IDs, reused IDs, stale epochs, two forms in one session, location forms and per-session drafts are covered. Dismissal is presentation-only and keyed by the instance generation; it removes and answers nothing, an explicit reopen ignores it, and a replacement instance starts visible. The store keeps schemas, never prepared answer values. |
| S4 forms | Form fields and conditional validation through the neutral schema and editor | Questions and elicitation mapped into shared requests | Conditional cascade, defaults, custom and multiline choices, exact option values, empty versus omitted, integer/fraction/overflow typing, invalid pattern and option, duplicate dispatch, external refusal and offered decision scopes have focused tests. Unknown required field kinds fail visibly instead of being treated as text. |
| S5 queue | OpenCode inbox remains the authority | Durable Core queue with atomic recall into a qualified draft | Deterministic coverage for stale reorder, cancellation after settlement, atomic recall after navigation, unknown dispatch, restart, interrupt and pause. Compaction follows admission, duplicate refusal, lost reply, reconnect reconciliation and a busy session. |
| S6 settings and goals | `change_native_goal` checks the owning location's `command.list`, runs the advertised `goal` via `session.command` and verifies `opencode.goal/get`. | The same runtime method → inspection adapter → `thread/goal/get`, `thread/goal/set`, `thread/goal/clear` on the 0.168.0 and 0.173 profiles. | Deterministic absent-plugin, action readback, token progress, stale-read and interrupt coverage. `ServerHandle::permission_policy` exposes Codex's `config/read` approval policy and sandbox mode as typed values, with unknown and decode cases tested. Native collaboration mode is its own `Feature`, kept distinct from a local plan document; both harnesses report it `Unsupported`, so no mode is fabricated and no experimental capability is sent. |
| S7 transcript and jobs | Existing job events and session history projection | Qualified command output, live patch updates and MCP tool progress from app-server notifications | Replay equals streaming, child ask/complete under an unfocused parent, concurrent jobs, late output, reused item IDs across turns, compact markers, output bounds, exact job cancel and the closed/disconnected state have deterministic coverage. |
| S8 inspection | Existing staged revert, diff and remote inspection paths | Existing conversation rollback, file search and usage limits. `start_confirmed_review` → management adapter → `review/start` on the 0.168.0 and 0.173 profiles. | Explicit review admission and a rejected target are covered. A failed diff stays an unavailable inspection result and never discards the transcript; a target from before a reconnect is refused rather than retargeted. Unconfirmed stage, reported usage windows, measured versus unknown context and a missing file reference have deterministic coverage. |
| S9 hot path | Shared canonical store, projector and usage snapshot | Same portable projection path | Usage and publication measurements are below, with the ownership table after them. Long-history paging, residency eviction, stale-view reconciliation and the dependency-boundary test have deterministic coverage. Rows are shared as immutable 256-row `TranscriptRows` chunks and published only when a revision changes; a one-row change rebuilds one chunk and reuses the rest. The former flat pointer-slice copy, measured at 0.300 ms p50 for 10k messages, is gone; the replacement is measured below and the client migration is in `docs/chunked-row.md`. |
| S10 contract | Renderer-free test and fixture evidence | Renderer-free test and fixture evidence | Final core gate passes at `40d34b5f58e69484845bfb86009e78b2dba4d958`; the frontends migrate the chunked `items` field per `docs/chunked-row.md`. |

## Compatibility matrix

| Harness | Accepted versions | Evidence | Deliberately excluded |
| --- | --- | --- | --- |
| OpenCode v2 | 2.3.0, 2.4.3, 2.4.4, 2.6.5 | Pinned OpenAPI snapshots with SHA-256 in `fixtures/opencode-v2/PIN.json`; the v2.4.3 operations are the transport basis and 2.4.4 adds only six experimental blob/machine operations | Those six operations, provider login, plugin/credential setup and host-side fs mutation |
| Codex app-server | 0.166.0, 0.168.0, 0.173.0, 0.173.0-alpha.4.1 | Pinned 0.168.0 schema and redacted traces plus the reviewed 0.173 delta in `fixtures/codex`; handshake validates the exact product token and version, and rejects malformed or unnamed releases | Experimental APIs, auth flows, config writes, direct host access, client-implemented tools, remote transports |

A version outside its row is `Incompatible`, never accepted because it looks
close. A disconnected service is `Offline`, and a signed-out account is
`Unauthorized`; neither is reported as a protocol mismatch. The installed
0.173.0-alpha.4.1 Codex build was observed during the baseline but no live
trace was collected, so it is not claimed as verified.

## Usage publication measurement

Core caches usage against a canonical usage revision beginning at `800ec0c`.
Text and tool output deltas preserve that revision. Token-only replacements,
tool lifecycle changes, and history page changes advance it independently of
row publication. The response index and published row slice still have their
own costs.

Commands from `core/`, with 64 default iterations on Windows x86-64 and
rustc 1.98.1:

```powershell
cargo run --release --locked -p sandcat-bench
cargo run --release --locked -p sandcat-bench --features heap
```

| Workload | Before p50 / p95 (ms) | After p50 / p95 (ms) |
| --- | ---: | ---: |
| Supervisor SSE burst of 100, 200 resident messages | 2.644 / 4.394 | 2.822 / 3.927 |
| Published item slice copy, 10k-message fixture | 0.299 / 0.318 | 0.300 / 0.338 |
| Token burst of 100, 10k-message fixture | 9.266 / 13.463 | 4.025 / 6.718 |

The flat publication copy above is now replaced by chunk reconciliation. A
second run of the same command ([`bench-chunked-rows.txt`](bench-chunked-rows.txt),
64 iterations, release, Windows x86-64, rustc 1.98.1) records:

| Workload | Before: flat copy (p50 / p95 ms) | Now: chunked reconcile (p50 / p95 ms) |
| --- | ---: | ---: |
| Published rows, 10k-message fixture | 0.300 / 0.338 | **0.031 / 0.038** |
| Streamed delta, 10k-message fixture | 15.66 / 20.50 | 13.91 / 19.90 |
| Refresh only, 10k-message fixture | 2.90 / 7.23 | 3.78 / 11.11 |
| Token burst of 100, 10k-message fixture | 4.03 / 6.72 | 3.33 / 4.98 |

These whole-workload numbers include machine and run variance; the publication
workload is the isolated comparison. `streamed_delta_work` still reports one
projected message and two presentation rows per delta over 64 iterations, and
`streamed_delta_10k` traverses 2,272,000 canonical items in that run.
`viewport_anchor_10k` remains 2.14 ms p50 / 2.72 ms p95, and the presentation
anchor tests still pass, so scroll-anchor identity is retained. Replay
equivalence is covered by the conformance suite, which passed in the final gate.

The allocation profile is in
[`bench-chunked-rows-heap.txt`](bench-chunked-rows-heap.txt); its timings are
not comparable with the ordinary release run.

The latency comparison uses `ac68a5e` and `800ec0c`. Other builds ran on the
same machine. The two 10k workloads do not exercise the usage cache, so the
change in token burst time cannot be attributed to this patch.

The instrumented run counted 9,123 allocations and 2,954,738 allocated bytes
for one supervisor burst. It counted 1,050 allocations and 768,611 bytes for one
10k token burst. One one-row publication over the 10k fixture
(`streamed_items_reconcile_10k`) counted 3 allocations and 4,672 bytes, because
every unchanged chunk is retained by reference; the old item slice copy counted
2 allocations and 328,016 bytes. Process-wide live heap at the inactive-view
checkpoint was 2,367,248 bytes before loading, 2,962,036 bytes while loaded, and
2,372,209 bytes after release. Process RSS and before/after allocation deltas
remain unmeasured.

## Shared module ownership

| Owner | State and responsibilities |
| --- | --- |
| `profiles` | Registered connection identity, connector selection and persisted server selection |
| `backend-codex` | Handshake, app-server requests, wire DTOs, exact response ownership and wire-to-domain adapters |
| `backend-opencode` and `transport` | V2 wire client, location catalog and protocol translation |
| `harness-api` | Qualified neutral operations, capabilities and values |
| `interactions` | Request instance freshness, preparation, editor state and typed validation |
| `storage-redb` | Durable drafts and queue transitions, including one-transaction recall |
| `runtime` | Connection and binding lifetime, operation dispatch, authoritative session state and publication |
| `conversations`, `projection` and `presentation` | Ordered canonical messages, semantic tool and transcript rows, and portable view grouping |
| `client-core` | Renderer-independent selection, preparation and consumer action settlement |

Adapter capability declarations establish which routes can be attempted. A
deterministic test reports behavior against a fixture. The live Core portion
of M4 is **blocked**, not passed: see the gate record in the S10 receipt.

## S10 contract receipt

Contract revision: `40d34b5f58e69484845bfb86009e78b2dba4d958` on
`repair/shared-core`. This is the chunked publication revision; it supersedes
the original `f400a4d` handoff and changes the public `items` field type. Both
frontend lanes must migrate as specified in
[`docs/chunked-row.md`](../../docs/chunked-row.md) before taking this SHA.
Later documentation-only commits do not change the contract.

### Gate evidence

Run on Windows x86-64, rustc 1.98.1, each project's own locked workspace. `core`
was re-run after the chunked publication change. The `sandcat` and `margarita`
rows record their last full pass at `f400a4d`, before that breaking change; they
are not rebuilt in this workstream because it must not edit either frontend.
Their required migration is specified in
[`docs/chunked-row.md`](../../docs/chunked-row.md).

| Workspace | `cargo fmt --all -- --check` | `cargo clippy --workspace --all-targets --locked -- -D warnings` | `cargo test --workspace --locked` |
| --- | --- | --- | --- |
| `core` | pass | pass | pass |
| `sandcat` | pass | pass | pass (261 desktop + 11 Android) |
| `margarita` | pass | pass | pass (150 + 4 corpus + 3 CLI) |

The renderer-free consumer runs as `cargo test -p core-consumer --locked`: 36
named scenarios through `client_core::ClientCoordinator`, covering admission,
settlement, retries, reconnects, long history, jobs, goals, compaction, location
forms, inspection and shutdown. The dependency-boundary tests in the same crate
prove that no portable package reaches a renderer and that the frontends do not
import wire DTO crates.

The fixture ledger distinguishes what production sends from what a schema or
fixture declares: `fixtures/codex/README.md` lists the supported client and
server requests, the unsupported families, and notes that goal exchanges are
fixture- and schema-backed rather than in the recorded live traces.
`fixtures/opencode-v2/PIN.json` records each snapshot's commit, byte count,
operation count and SHA-256, and states that 2.4.4 adds only six experimental
blob/machine operations beyond the 2.4.3 basis.

### Contract pointers

- Profile registration, readiness and selection:
  `profiles::registered_profiles`, `profiles::registered_connector`,
  `profiles::select_server`; readiness is `Connecting`, `Ready`, `Offline`,
  `Unauthorized`, `Incompatible` or `Stopped`.
- Capabilities: `ServerSnapshot::capabilities` with a typed
  `Capability`/`Feature` reason; Codex native collaboration mode is
  `Unsupported` rather than approximated by a plan document.
- Permission policy: `ServerHandle::permission_policy` returns a typed
  `harness_api::PermissionPolicy` or an explicit error.
- Sessions, prompts, queue, interactions, goals, review, inspection and export
  are exercised scenario-by-scenario in `tools/core-consumer/src/scenarios/`.
- Transcript rows: `ActiveConversation::items` and
  `SessionViewSnapshot::items` are `projection::TranscriptRows`, shared in
  256-row chunks. Consumers use `iter()`, `len()`, `get()`/indexing and
  `same()` for revision identity; `to_vec()` is the explicit slice allocation.
  The frontend migration is in `docs/chunked-row.md`.
- Renderer-facing grouping lives in `presentation`; the desktop and terminal
  clients consume neutral snapshots, never protocol DTOs.

### Versions and exclusions

- OpenCode v2: 2.3.0, 2.4.3, 2.4.4 and 2.6.5 are the only accepted basis. The six
  experimental 2.4.4 blob/machine operations are excluded, and the client calls
  none of the sixteen that 2.6.5 adds; provider login and
  remote credential setup stay upstream.
- Codex app-server: `0.166.0`, `0.168.0`, `0.173.0`, the exact
  `0.173.0-alpha.4.1` preview and `0.179.0` are verified by an explicit
  profile. A release with no profile is admitted only after the connection
  verifies initialize, `account/read` and `thread/list` live and probes the
  optional goal contract; native review stays off because `review/start` is
  never probed; it is never accepted by shape alone.
  Experimental methods, authentication flows, configuration writes, direct
  host access, client-implemented tools and remote transports are excluded.
- Neither harness is ever inferred from an endpoint label, a provider name or a
  model name. A disconnected service is `Offline`; a signed-out account is
  `Unauthorized`; neither is reported as an incompatible protocol.

### Live Core M4 gate: blocked

This gate is not claimed as passed. Two independent blockers were observed on
2026-12-03:

1. The opt-in Codex smoke was run against the installed
   `codex-cli 0.173.0-alpha.4.1` with an isolated empty `CODEX_HOME`:

   ```powershell
   $env:SANDCAT_LIVE='1'
   $env:SANDCAT_LIVE_CODEX='<installed codex.exe>'
   $env:SANDCAT_LIVE_CODEX_HOME='<empty temp directory>'
   cargo test -p fake-codex --locked --test live -- --nocapture
   ```

   It returned the typed `Unauthorized` result
   (`Codex needs external setup: sign in with the Codex CLI, then reconnect`).
   This is a signed-out account, explicitly not an incompatible handshake.
   Completing this part requires the person to sign in to Codex; Sandcat does
   not own provider login.

2. The live OpenCode round trip would create a session and admit a prompt
   through the person's running service. The workstream requires disposable
   test services and forbids touching normal sessions or files; no such
   isolated service was supplied, and the probe was not run. Running it is a
   separate explicit authorization, not an agent decision.

Consequently isolated goal mutation, native review admission, the
`config/read` policy read and qualified child-catalog replay against a real
service remain unverified live. The deterministic fixtures above are not
reported as live receipts.
