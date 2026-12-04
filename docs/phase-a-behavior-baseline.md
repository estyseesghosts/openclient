# Phase A: initial behavior baseline

This document inventories existing test evidence for A1. Test source describes
assertions; it does not establish that a test was run for this record. It is not
the complete behavior contract or an extraction acceptance report. The intended
invariants and remaining work are specified in
`../../docs/codex-refactor/phase-a-decoupling.md` and the related dependency
inventory is `phase-a-dependency-inventory.md`.

## Input fingerprints

SHA-256 values measured from the worktree (including its existing modification
to the retained fixture):

| File | SHA-256 |
| --- | --- |
| `fixtures/opencode-v2/openapi.json` | `bc555d388c3f484b42544a012652fdd915fba1b00309881570ae176f09b1e6da` |
| `fixtures/opencode-v2/openapi-v2.4.3.json` | `bc555d388c3f484b42544a012652fdd915fba1b00309881570ae176f09b1e6da` |
| `fixtures/opencode-v2/openapi-v2.3.0.json` | `6b6151fb1da1bf75cb9a60e0c242007cb5a8061f6ef26a690526fdf56a4bbd90` |
| `Cargo.lock` | `74ba9c8cdd300d9efe99a9b02be655a5397d21e1b4e5d45615e84dda2c3c6116` |
| `../sandcat/Cargo.lock` | `0fdfcb5b00a1667f72852acd774a358c89671f598d0f820c03967f2f5f717ad0` |
| `../margarita/Cargo.lock` | `4a9626d9476f132c01dbc87fbdcc700c9e81a20d1a803a053c4f3535d4c35f7f` |

`fixtures/opencode-v2/PIN.json` identifies the active contract as OpenCode
protocol package 2.4.3 at `4e517ca4987fd57daffef1b47dd16c31c165b114`;
this is a fixture provenance claim, not a tested daemon version.
`../sandcat/Cargo.toml:40` pins Silvestris to
`018e4ddc38f9d5dd133332d1f70bb5788c645aa4`. The separately tested daemon and
build outcomes are recorded below.

## Existing deterministic test coverage

Paths below are relative to `core/`. These are specific examples, not a claim
that the tests cover every state or that the behavior is independent of the
current wire types.

| Area | Test source and observable assertion or scope |
| --- | --- |
| Conversation ordering and reconciliation | `crates/conversations/src/tests.rs:204` `a_delivered_message_lands_ahead_of_rows_that_streamed_meanwhile` checks user order, total rows and duplicate insertion; `:295` `delayed_snapshot_cannot_overwrite_newer_streamed_text` checks the streamed value survives a stale snapshot. `:331` checks authoritative text replacement and `:350` tool lifecycle order. |
| Revisions | `crates/runtime/tests/supervisor.rs:3501` `a_text_delta_only_advances_the_transcript_revision`; `:3582` `a_reordered_authoritative_page_advances_the_published_transcript`; `:3813` `streamed_updates_use_a_monotonic_durable_sequence`. These test existing revision behavior, not a neutral-domain revision contract. |
| Inbox settlement | `crates/runtime/tests/supervisor.rs:3899` `queued_prompts_follow_the_server_inbox_and_can_be_steered_or_cancelled` asserts accepted admission, published queue payload and delivery, successful steer and cancellation, and an empty inbox. `:6810` and `:6911` cover unknown admission for a background session and reverse-order settlement of parallel admissions. |
| Target qualification | `crates/conversations/src/tests.rs:314` rejects an event for a different session. `crates/runtime/tests/supervisor.rs:1441` covers identical IDs on separate servers; `:2048` checks captured actions after move or delete; `:6561` distinguishes cancellation before and after dispatch. |
| Job cancellation | `crates/transport/tests/fake_server.rs:350` exercises separate shell rediscovery and job cancellation routes. `crates/runtime/tests/supervisor.rs:7434` `a_job_cancel_settles_only_its_own_acknowledgement` checks an accepted completion and one fake-server cancellation. It does not by itself prove route-change races or real native job semantics. |

## Open evidence gaps

This section listed what A1 lacked before the extraction. The sections below and
the [status](phase-a-status.md) record what has been gathered since and what is
still missing.

## Current workspace checks

On the starting tree at `e8d42a5`, the three workspace formatting, Clippy
(`--workspace --all-targets --locked -- -D warnings`), and workspace test
commands completed successfully on Windows. The core test binary was compiled
before the later navigation regression test was added. That test,
`job_cancel_for_a_captured_session_survives_navigation`, passed separately;
it exercises a captured target after navigation, not an in-flight reconnect
or native job semantics. Core formatting was checked again after that edit.

The original workspace run skipped the disposable live tests. On 2026-11-30,
`cargo test -p core-consumer --test opencode_v243 --locked -- --nocapture`
passed with the official [v2.4.3 Windows x64 release archive](https://github.com/anomalyco/opencode/releases/tag/v2.4.3)
(archive SHA-256 `4b78df40b66b70bb1f7c02690294d4a0467c38f4563b2f35309b402bc77ad92d`,
matching the release asset digest; executable SHA-256
`fe1f4ea81aae4936aa0c0a8f83c921fe8284aedc50ab23e64c987e2c65b00f1a`).
The test verified version 2.4.3, started a disposable loopback service with
temporary roots and a mock model, and exercised connection, session creation,
prompt admission and response, rename, shell and deletion. It does not exercise
queueing or all 2.4.3 routes. The v2.3.0 live test remains unrun. Workspace
checks do not establish the manual desktop, Android device, or performance
evidence required by A1 and A7.

## Headless performance baseline

On Windows x86-64, the `e8d42a5` checkout was built in release mode and run
with `SANDCAT_BENCH_ITERATIONS=32 cargo run -p sandcat-bench --release --locked`.
The complete output is `phase-a-benchmark-e8d42a5.json`. The 10,000-message
coding refresh had p50 17.64 ms and p95 30.31 ms; a streamed delta through
conversation, projection and presentation had p50 12.49 ms and p95 17.25 ms.
Across 32 deltas the harness recomputed 32 messages and returned 32 changed
rows, while traversing 1,136,000 canonical items. A separate run of the same
binary and iteration count recorded 213,012,480 bytes peak working set via
Windows process counters. This is a whole-process high-water mark across all
workloads, not per-workload allocation or a renderer frame measurement. These
are machine-specific observations, not acceptance thresholds. Compare with the
same workload and build settings after extraction; token burst allocation and
renderer/device measurements remain unproven.

## Comparison after the neutral conversation store

Revision `de88f33`, same machine, same command and iteration count. Full output
is `phase-a-benchmark-de88f33.json`. Times are milliseconds, baseline first.

| Workload | p50 | p95 |
| --- | --- | --- |
| `coding_refresh_10k` | 17.64 / 20.68 | 30.31 / 25.90 |
| `projection_refresh_10k` | 12.88 / 12.67 | 23.52 / 18.90 |
| `streamed_delta_10k` | 12.49 / 9.91 | 17.25 / 12.68 |
| `merge_tool_run_1k` | 0.95 / 0.79 | 1.43 / 1.07 |

The streamed-delta work counts are identical to the baseline. These are single
runs; the differences in either direction are within what one machine varies by,
so they show no large regression and do not establish an improvement. Peak
working set was not measured again.

## Transcript equivalence

`crates/projection/tests/history_parity.rs` decodes the synthetic history
`fixtures/opencode-v2/history-parity.json` and compares projected rows,
inspector text, response boundaries and usage with
`history-parity.golden.txt`, which was written by the `e8d42a5` wire-typed
pipeline. Content revisions are excluded. The first comparison found that
unknown assistant parts had stopped producing their "Unsupported part" row;
that row is restored.

## Pin record after extraction

| Item | Value |
| --- | --- |
| Active fixture | OpenCode protocol 2.4.3, SHA-256 `bc555d388c3f484b42544a012652fdd915fba1b00309881570ae176f09b1e6da` |
| Retained fixture | 2.3.0, SHA-256 `6b6151fb1da1bf75cb9a60e0c242007cb5a8061f6ef26a690526fdf56a4bbd90` |
| Tested daemon | 2.4.3, executable hash above |
| `core/Cargo.lock` | `3fcfddee9f5fa30447f30b232ddeb4de0172e3ebd507c61a7bd98bf590c7e8c7` |
| `sandcat/Cargo.lock` | `cb90d74fd50de54975730ae981a8d1d2493987117d443cee5dff3a9341470369` |
| `margarita/Cargo.lock` | `9d206969226d1409a6fb4462e16d1c27b3fefa76ec7e2b8af9e0ad477ae0af85` |
| Silvestris | `018e4ddc38f9d5dd133332d1f70bb5788c645aa4`, unchanged |

The protocol pin did not move during extraction.

## Race matrix

Tests are in `crates/runtime/tests/supervisor.rs` unless noted.

| Race | Test |
| --- | --- |
| Cancel before and after dispatch | `cancellation_before_dispatch_is_not_admission_and_after_dispatch_is_unknown` |
| Unknown admission while another session is shown | `an_unknown_admission_for_b_reconciles_only_b_while_a_is_displayed` |
| Admissions settling out of order | `parallel_b_and_c_admissions_settle_to_their_own_sessions_in_reverse_order` |
| Job cancel after navigation | `job_cancel_for_a_captured_session_survives_navigation` |
| Job cancel acknowledgement ownership | `a_job_cancel_settles_only_its_own_acknowledgement` |
| Move or delete after capture | `a_moved_or_deleted_b_refuses_the_captured_action_target` |
| History page during a switch | `history_page_in_flight_during_a_switch_updates_its_own_resident_session` |
| Delete during a history refresh | `deleting_a_session_cancels_its_in_flight_history_refresh` |
| Late session list against newer status | `a_late_session_list_cannot_roll_back_a_newer_status_event` |
| Stream gap | `stream_gap_keeps_all_resident_histories_stale_until_their_reads_finish` |
| Reconnect and replacement | `replace_connection_advances_epoch_and_keeps_the_active_session` |
| Stale epoch or form instance | `stale_epoch_cannot_answer`, `a_replaced_form_ignores_a_stale_reply_and_keeps_the_new_instance` (`interactions`) |
| Target from another server | `crates/runtime/tests/adapter_contract.rs` |
| Reconnect while a job cancel is in flight | `a_job_cancel_in_flight_across_a_reconnect_is_unknown_and_not_resent` |

Against a disposable OpenCode 2.4.3 (`opencode_v243`): a permission request was
answered, a background shell job survived a replaced connection, and a cancel
was accepted, after which the server no longer listed the job.

The supervisor does not re-read jobs after a cancel, and no event followed in
this run, so the snapshot kept showing the job as running for more than a
minute. `job_control.rs` and the job event handling are the same at `e8d42a5`
apart from the adapter call, so this predates the extraction and is unchanged.

## Comparison after extraction

Same machine, 64 iterations, three alternating runs of release builds.
`token_burst_100_10k` (100 deltas, then one refresh) was added to the benchmark
and to the baseline checkout. Milliseconds, p50, baseline then extracted.

| Workload | Baseline | Extracted |
| --- | --- | --- |
| `projection_refresh_10k` | 3.5 to 4.4 | 7.1 |
| `coding_refresh_10k` | 11.4 to 15.4 | 17.3 |
| `streamed_delta_10k` | 8.6 to 12.2 | 10.7 to 12.9 |
| `token_burst_100_10k` | 1.9 to 2.3 | 2.2 to 6.4 |
| Peak working set | 203 MB | 242 MB |

Those extracted figures were regressions from session-qualified IDs being
copied per entry. Sharing the contents of `ItemId` and the spelling of upstream
IDs between clones changed them. Three alternating runs afterwards:

| Workload | Baseline | Extracted |
| --- | --- | --- |
| `projection_refresh_10k` | 3.4 to 4.1 | 1.9 to 2.4 |
| `coding_refresh_10k` | 8.4 to 13.8 | 6.2 to 7.2 |
| `streamed_delta_10k` | 9.7 to 12.3 | 9.6 to 11.0 |
| `token_burst_100_10k` | 1.7 to 2.4 | 2.2 to 2.5 |
| Peak working set | 202 to 203 MB | 224 to 225 MB |

Peak memory is still about 10% higher. The earlier `de88f33` table recorded a
12.9 ms baseline for projection refresh that these runs did not reproduce.

### Allocations

One pass of each workload, `cargo run --release -p sandcat-bench --features
heap`; the same feature was added to the baseline checkout.

| Workload | Blocks, baseline / extracted | Bytes, baseline / extracted |
| --- | --- | --- |
| `projection_refresh_10k` | 20028 / 10016 | 1902422 / 1020656 |
| `coding_refresh_10k` | 20030 / 10018 | 2332598 / 1450832 |
| `streamed_delta_10k` | 277 / 278 | 1033741 / 1034659 |
| `token_burst_100_10k` | 864 / 1459 | 734825 / 792446 |
| `merge_tool_run_1k` | 13056 / 12045 | 1173446 / 1061166 |

A 100-delta burst allocates about six more blocks per delta than before.

## Desktop, Android and CLI evidence

- Desktop: `sandcat-capture batch` of the `main` scenario at 100% in Aqua light
  and dark and Geist light and dark, on this tree and on `e8d42a5`, produced
  pixel-identical images. The baseline's capture fixture needed its missing
  `idle_ms` field to compile. This is rendered fixture data, not interaction
  with a server.
- Android: the x86_64 debug APK installed and launched on a headless API 36
  emulator; the harness rendered its transcript rows with no crash logged. The
  Android app is a UI harness with no networking, before and after.
- CLI: `sandcat-cli --resume ses_demo` submitted a prompt to the fake server
  and printed the same output on both trees.
- Margarita: `--print --json` against the disposable 2.4.3 service completed
  the same turn on both trees, driven by a temporary addition to the test.
- Margarita terminal: a script drove both builds in a Windows pseudoconsole
  against the fake server. Both connected, showed the transcript, accepted a
  typed message as queued and left on a second Ctrl+C with exit code 0. This
  does not judge appearance, and did not cover other keys.

## OpenCode adapter allocation comparison

Windows x64 release builds with `sandcat-bench --features heap` and
`SANDCAT_BENCH_ITERATIONS=3`. The same benchmark source ran on `cee9487`
and with the single-decode and borrowed-history changes in `5abef29`.
The harness samples allocations for one pass per workload, separately
from the timing iterations.

| Workload | Before allocations | After allocations | Before bytes | After bytes |
| --- | ---: | ---: | ---: | ---: |
| Translate 100 OpenCode text deltas | 1,500 | 1,000 | 28,700 | 22,000 |
| Decode the OpenCode history parity page | 1,176 | 634 | 262,439 | 184,192 |

The two workloads measure the adapter entry points with prebuilt wire
fixtures. The original neutral streaming burst bypasses the adapter.
These results leave the original burst regression and desktop memory
retention open.

With shared validated message identity storage (`baed0d2`), the same
100-delta adapter workload used 800 allocations and 20,200 bytes. The
synthetic 10,000-message neutral burst still used 1,453 allocations.

The supervisor fixture (`71f8a19`, `88fb797`) loads a 200-message
history and sends 100 SSE deltas over loopback. It verifies the exact
transcript and advancing revision after each burst. One heap-instrumented
sample recorded 9,620 allocations and 1,882,542 allocated bytes, including
fixture transport and runtime scheduling.

The fixture also observed 2,407,501 live heap bytes before opening a
second 200-message view, 3,043,268 with the view loaded, and 2,412,393
after the supervisor reported it released. This uses a zero-unleased-view
budget and measures process-wide heap, including the fake service.
The sample covers explicit eviction and leaves default-budget retention
and desktop working-set behavior open.

Set `SANDCAT_BENCH_HEAP_PROFILE` to a file path when running with the
`heap` feature to save DHAT allocation stacks. In a three-iteration run
before shrinking canonical history (`a2ab274`), DHAT measured a peak of
213,061,469 live bytes. Several of the largest stacks came from benchmark
fixture construction, followed by canonical tool data, projection rows
and message vectors. After boxing the compaction payload, sharing decoded
message IDs and sizing snapshot buffers from the incoming page, peak live
heap fell to 204,833,845 bytes in the same suite.

Moving decoded fields into canonical entries and releasing raw JSON one
row at a time (`fb1cc55`, `50f79f4`) brought that peak to 175,696,747 bytes.
Generated history fixtures now consume raw rows in the same order as the
adapter's live page path. The history parity page itself is still reused
between timing samples and required 483 allocations and 133,230 bytes.

The instrumented `e8d42a5` suite peaked at 178,334,252 live heap bytes.
It exercises fewer workloads, so the comparison measures two complete
benchmark processes with different coverage.

Direct deserialization into validated shared identifier storage
(`26c9b8f`) cut the 100-delta adapter sample to 600 allocations and the
history page to 460. The neutral 100-delta burst used 1,153 allocations.

In three uninstrumented Windows release runs with 32 iterations, peak
working set was 218.5 to 219.4 MB after the history and identity changes.
The earlier three-run sample on this machine peaked at 240.7 to 241.4 MB
before the history lifetime changes, and 211.9 to 212.7 MB at `e8d42a5`.
These are peak working sets for the benchmark executables. Desktop memory
and frame timing require measurements from the running desktop app.

## Shared event identity storage

`NativeEventId` now shares its spelling, so remembering an applied event no
longer copies it twice. With `--features heap` and three iterations the neutral
100-delta burst used 1,050 blocks, from 1,150 immediately before (baseline
864). The supervisor SSE burst used 9,025, from 9,240. The adapter delta
workload stayed at 600 blocks and allocated 21,200 bytes, from 18,900.

The neutral burst figure includes the fixture building three session keys per
delta. The item-reference copy on publication and the response index rebuild
per store revision predate the refactor and are unchanged. Desktop memory
retention and frame timing remain unmeasured.
