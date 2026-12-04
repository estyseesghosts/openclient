# Core-readiness baseline

**Recorded:** 2026-11-27, before Phase I source changes.
**Commit:** `016bb9b9124c766352ae3f51d50088a131bf5aec` (`master`, "Refresh
documentation against the current tree").
**Purpose:** Task 1 of [cleanup-3.md](cleanup-3.md). Every later task refers to
this document for the starting build, test, size and ownership evidence.

This is execution evidence, not a claim about an older environment. Commands
were run on the checkout below; output excerpts are reproduced verbatim.

## Environment

| Item | Value |
|---|---|
| OS | Windows 11 x86_64 |
| CPU | AMD Ryzen AI MAX+ 395, 16 cores / 32 logical processors |
| Memory | 47.6 GiB |
| Toolchain | `rustc 1.98.1 (48a229cea 2026-09-01)` |
| Cargo | `cargo 1.98.1 (797e8a9bc 2026-08-05)` |
| Workspace version | `0.1.8` |
| Profile | `dev` for checks/tests; `release` (thin LTO, one codegen unit) for benchmarks |
| Target directory | `C:\Users\terezi\cargo-build\24\42e5ed7598fcf7` |

## Baseline command results

| Command | Result |
|---|---|
| `cargo fmt --all -- --check` | **pass**, exit 0 |
| `cargo clippy --workspace --all-targets --locked -- -D warnings` | **pass**, `Finished dev profile ... in 7.41s` |
| `cargo test --workspace --locked` | **pass**, 644 tests passed, 0 failed |
| `cargo clippy -p sandcat-desktop --features capture --all-targets --locked -- -D warnings` | **pass**, `Finished dev profile ... in 16.37s` |
| `cargo run --release --locked -p sandcat-bench` | **pass**, full JSON saved as [bench-cleanup3-baseline.txt](bench-cleanup3-baseline.txt) |

The 644 passing tests come from 34 test binaries (unit and integration),
including the GPUI renderer harness, the fake-server integration suites and the
platform credential tests. No test was failing at the baseline. That makes every
later failure a regression introduced by this pass.

`cargo fmt --check` output was empty apart from exit status 0. The Clippy
workspace run checked `conversations`, `projection`, `runtime`, `client-core`,
`presentation`, `sandcat-desktop`, `sandcat-bench` and `sandcat-android` with no
warnings.

Capture-feature and benchmark evidence was collected after the other checks.
The capture build is clean. The benchmark ran with the default 64 iterations;
`streamed_delta_10k` p50 is 100.84 ms on this machine, well above ADR 0004's
30 ms acceptance target, which is the starting point for Task 13.

| Workload | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |
|---|---:|---:|---:|---:|
| `projection_refresh_10k` | 22.89 | 27.75 | 29.20 | 29.20 |
| `coding_refresh_100` | 0.078 | 0.108 | 1.10 | 1.10 |
| `coding_refresh_1k` | 1.09 | 1.58 | 12.12 | 12.12 |
| `coding_refresh_10k` | 38.95 | 47.60 | 131.03 | 131.03 |
| `session_index_100` | 0.021 | 0.025 | 0.059 | 0.059 |
| `session_index_1k` | 0.198 | 0.287 | 0.423 | 0.423 |
| `session_index_10k` | 4.30 | 5.14 | 5.52 | 5.52 |
| `conformance_replay_with_faults` | 0.023 | 0.046 | 0.116 | 0.116 |
| `viewport_anchor_10k` | 1.23 | 1.38 | 1.59 | 1.59 |
| `redact_settings_1k` | 3.06 | 3.90 | 4.55 | 4.55 |
| `streamed_delta_10k` | 100.84 | 110.08 | 114.50 | 114.50 |
| `streamed_refresh_only_10k` | 45.63 | 53.38 | 63.59 | 63.59 |
| `streamed_items_copy_10k` | 0.309 | 0.351 | 0.373 | 0.373 |
| `merge_tool_run_1k` | 1.38 | 1.90 | 2.25 | 2.25 |

`streamed_delta_work` from the same run: 2,272,000 canonical items traversed,
64 changed rows returned, 128 presentation rows rebuilt, 64 projected changes,
64 messages recomputed. These counters make the Task 13 acceptance measurable
without relying on machine-specific timing alone.

## Workspace dependency graph

Arrows point from a crate to its workspace dependencies (dev-dependencies are
marked `dev`). Every shared crate has no inbound edge from a renderer.

```
identity                 -> (external only)
secrets                  -> (external only)
protocol-v2              -> identity
transport                -> identity, protocol-v2, secrets
conversations            -> identity, protocol-v2
projection               -> conversations, identity, protocol-v2
presentation             -> conversations, identity, projection, runtime
interactions             -> identity, protocol-v2
storage-redb             -> identity
platform-api             -> identity, secrets
profiles                 -> identity, platform-api, protocol-v2, storage-redb, transport
runtime                  -> conversations, identity, interactions, projection,
                            protocol-v2, storage-redb, transport
client-core              -> identity, protocol-v2, runtime
diagnostics              -> (serde_json, sha2 only)
design-tokens            -> (external only)

sandcat-desktop          -> base64, client-core, conversations, diagnostics,
                            gpui, gpui_windows, identity, interactions,
                            platform-api, presentation, profiles, projection,
                            protocol-v2, pulldown-cmark, runtime, serde_json,
                            silvestris, storage-redb, tokio, transport, url
sandcat-android          -> client-core, conversations, design-tokens, identity,
                            makepad-widgets, presentation, projection, runtime
sandcat-bench            -> client-core, conversations, design-tokens,
                            diagnostics, identity, presentation, projection,
                            protocol-v2, runtime, serde_json
fake-opencode            -> axum, base64, bytes, serde, serde_json, tokio,
                            tracing, tracing-subscriber
openapi-inventory        -> serde_json, sha2, thiserror

runtime (dev)            -> fake-opencode
transport (dev)          -> fake-opencode
```

No edge exists from any crate in `crates/` to `gpui`, `silvestris`,
`makepad-widgets` or (later) Ratatui. `runtime` depends on `storage-redb`
because it owns the persistence hand-off; it does not depend on `profiles` or
`platform-api`.

## Source sizes at the baseline

Measured with `Get-Content | Measure-Object -Line` over `src/**/*.rs`.

| Crate | Files | Lines |
|---|---:|---:|
| `identity` | 6 | 783 |
| `protocol-v2` | 14 | 2,782 |
| `transport` | 6 | 2,180 |
| `conversations` | 7 | 1,361 |
| `projection` | 11 | 4,006 |
| `presentation` | 2 | 2,090 |
| `interactions` | 6 | 1,656 |
| `runtime` | 21 | 6,749 |
| `client-core` | 8 | 1,205 |
| `storage-redb` | 6 | 2,349 |
| `profiles` | 5 | 1,390 |
| `platform-api` | 8 | 2,606 |
| `secrets` | 1 | 66 |
| `diagnostics` | 4 | 478 |
| `design-tokens` | 4 | 790 |

Largest individual files at the baseline:

| File | Size |
|---|---:|
| `apps/desktop/src/app.rs` | 287.6 KiB |
| `crates/runtime/tests/supervisor.rs` | 76.5 KiB |
| `crates/presentation/src/transcript.rs` | 73.7 KiB |
| `apps/desktop/src/transcript_surface.rs` | 58.3 KiB |
| `apps/desktop/src/renderer_tests.rs` | 55.5 KiB |
| `apps/desktop/src/commands.rs` | 51.2 KiB |
| `crates/projection/src/projector.rs` | 47.7 KiB |
| `crates/transport/src/client.rs` | 43.3 KiB |
| `crates/runtime/src/supervisor.rs` | 41.9 KiB |

`apps/desktop/src/app.rs` already delegates transcript, sidebar, sheets, forms,
attachments, inspector, changes, queue and search to surface owners; the
remaining shell still owns composition plus several application policies
(Tasks 3, 4, 5 and 14).

## Ownership matrix

| Responsibility | Required owner | Current owner (baseline) |
|---|---|---|
| OpenCode wire DTOs | `protocol-v2` | `protocol-v2` |
| HTTP, SSE, authentication | `transport` | `transport` |
| Canonical conversation data | `conversations` | `conversations` |
| Semantic transcript items | `projection` | `projection` |
| Portable transcript grouping | `presentation` | `presentation` |
| Server state and network operations | `runtime` | `runtime` |
| Portable application decisions | `client-core` | partly `client-core`, several still in `apps/desktop` |
| Profiles and secure credential contracts | `profiles` / `platform-api` | `profiles` / `platform-api` |
| Persistent cache | `storage-redb` | `storage-redb` |
| Desktop widgets, focus, windows, scrolling | `apps/desktop` | `apps/desktop` surfaces |
| Android widgets and mobile input | `apps/android` | `apps/android` harness |

### Shared-crate public API, consumers and renderer independence

| Crate | Public surface (principal items) | Actual consumers | Usable by a non-desktop app? |
|---|---|---|---|
| `identity` | `ServerId`, `SessionId`, `SessionKey`, `ProjectId`, `LocationKey`, `MessageId`, `OperationTarget`, `ConnectionEpoch`, `BindingRevision` | every crate | yes |
| `protocol-v2` | wire DTOs, `EventEnvelope`, `DecodedEvent`, `SessionStatus`, `ApiErrorKind` | transport, conversations, projection, interactions, runtime, renderers | yes |
| `transport` | `OpenCodeClient`, `ServerEndpoint`, `Credential`, `EventStream`, request/response types, `TransportError` | runtime, profiles, desktop tests | yes; no renderer types |
| `conversations` | `ConversationStore`, snapshot tickets, `EventOutcome`, revisions | projection, presentation, runtime | yes |
| `projection` | `Projection`, `TranscriptItem`, `ItemKind`, `ChangeSet`, `ViewportStore` | presentation, runtime, renderers | yes |
| `presentation` | `TranscriptState`, portable rows, `ListPlan`, grouping | desktop, Android, bench | yes; no GPUI |
| `interactions` | `InteractionStore`, `PermissionKey`, `FormKey`, form validation | runtime, desktop | yes |
| `runtime` | `ServerRegistry`, `ServerHandle`, `ServerSnapshot`, `ServerCommand`, typed outcomes | client-core, presentation, desktop, Android, bench | yes; Tokio runtime required |
| `client-core` | `SessionIndex`, `ActiveFamily`, `AdmissionState`, `draft_disposition`, `plan_draft_transfer`, `ComposerAction`, `Notice`, `DiffReview`, `resolve_selected_item` | desktop, Android, bench | yes |
| `storage-redb` | `StorageWorker`, `Store`, record types, `StorageConfig` | runtime, profiles, desktop, Android tests | yes |
| `profiles` | profile binding/discovery/manual pairing | desktop | yes on Windows; Linux credential backend is fail-closed |
| `platform-api` | registration trust, ACL, secret store contract, local probe | profiles, desktop | Windows functional; other platforms fail closed |
| `secrets` | zeroizing `SecretString`, redacted display | transport, platform-api, profiles | yes |
| `diagnostics` | redacted reports and settings export | desktop, bench | yes |
| `design-tokens` | themes and shared interaction contracts | Android, bench, desktop | yes |

The baseline audit confirms `client-core` is still a set of focused helpers,
not yet the owner of every portable decision. The largest gaps are named-command
settlement and action origins (Task 3), creation/fork navigation intents (Task
4), the desktop's async completion ownership table (Task 5) and a portable
overview model (Task 10).

## Known defects at the baseline

These are the source-verified findings this pass must repair. Each later task
adds a failing regression test before changing the behaviour.

1. **Request handles leak.** `spawn_request()` inserts every task into
   `RequestState::in_flight`; only history and delivered-message completions
   remove entries. Prompt, command, session, catalog, inbox, diff, shell,
   inspection, export and switch completions do not. Most `Completion` variants
   do not carry a `RequestId`.
2. **Named commands clear an unrelated draft.** `run_named_command_text()`
   unconditionally clears composer text, attachments and mentions after an
   awaited success, even if the reader edited the draft or changed sessions.
   `RunCommand` reports `Result<(), String>` rather than a typed admission
   outcome.
3. **Creation and fork hijack navigation.** `Actor::complete_sessions()` calls
   `load_session()` after every successful creation, and the desktop dispatch
   path does not prove the result still belongs to the initiating server and
   route. Fork accepts a bare `SessionKey` with no epoch/binding qualification.
4. **Desktop async completions have mixed ownership.** `background_in_flight`
   is one `Option<SessionKey>`, so independent background-tools requests on two
   sessions forget the first. Several callbacks mutate the currently selected
   route without recording the captured owner.
5. **Session status ignores catalog ownership.** `DecodedEvent::SessionStatus`
   and `SessionExecution` have no catalog-update arm in `apply_envelope()`; only
   the active conversation sees them. `SessionSummary::busy` can be stale for
   background sessions.
6. **A session move invalidates the whole epoch.** `SessionMoved` advances the
   global binding revision and calls `mark_epoch_stale()` for every pending
   permission/form on the connection, including unrelated sessions.
7. **`ServerRegistry.selected` is authoritative for navigation.** Selection is
   renderer state in `client-core` only by convention; the registry API can
   still conflate "the selected server" with "the server an observation came
   from".
8. **Snapshot derivation repeats on every publication.**
   `SandcatApp::set_snapshot()` rebuilds `SessionIndex` and `ActiveFamily` for
   transcript-only deltas.
9. **Completion delivery is unbounded and per-server concurrency is implicit.**
   Commands and SSE inputs are bounded; completions are not. There is no
   per-server network budget and no explicit overload policy.
10. **Transcript refresh is not incremental end-to-end.** ADR 0004 is still
    proposed; the projector rebuilds the item vector and presentation does
    full-length identity work for a tail delta.
11. **`Render for SandcatApp` performs stateful work** (pruning sheets,
    synchronizing form fields, possibly presenting permission/connection
    sheets), and `preferences_save_export()` performs a blocking
    `std::fs::write()`.
12. **Supervisor modules use `use super::*;`** and `supervisor.rs` still mixes
    module organization with central dispatch state.

## Architecture invariants

1. One serialized actor per `ServerId`. No `Arc<Mutex<AppState>>`, no second
   actor per subcomponent, no cross-server shared mutable state.
2. Every server-scoped operation names a qualified `OperationTarget` with its
   `ServerId`, `ConnectionEpoch` and `BindingRevision`; a bare upstream ID never
   crosses runtime/application/UI boundaries.
3. Session identity is `(ServerId, upstream SessionID)`. Project/location is a
   revisioned binding and never part of the identity.
4. The server is authoritative for sessions, messages, inbox and permissions.
   Local cache data is advisory and carries freshness/revision metadata.
5. A lost acknowledgement is `Unknown`, never a rejection. No automatic resend
   of a prompt, command or mutation whose admission is unknown.
6. SSE is lossy. Reconnect, overflow and unknown events trigger authoritative
   reconciliation; late responses cannot overwrite newer revisions from the
   same connection generation.
7. Canonical data is separate from projection, which is separate from
   presentation and rendering. Renderers never call OpenCode APIs directly or
   own a server-derived cache the runtime also owns.
8. Reading mode preserves a logical anchor; only an explicit near-bottom reader
   follows the tail. History prepend and expansion must not jump to bottom.
9. Resource use is bounded: request maps, queues, transcript caches, shell
   tails and retained tool output have explicit limits and retirement rules.
10. Shared crates (`identity`, `protocol-v2`, `transport`, `conversations`,
    `projection`, `presentation`, `interactions`, `runtime`, `client-core`) have
    no GPUI, Silvestris, Makepad or Ratatui dependency.

## Baseline test matrix

The suite already covers these areas. Later tasks must keep these named tests
passing and add the new cases they specify.

| Risk area | Baseline evidence |
|---|---|
| Reconnect / replacement | `runtime::tests::supervisor::replace_connection_advances_epoch_and_keeps_the_active_session`, `a_prompt_committed_before_connection_loss_is_reported_as_unknown`, `registry::commands_for_an_older_connection_are_refused` |
| Stale actions | `prompt_target_is_revalidated_before_dispatch`, `switching_sessions_binds_the_transcript_to_the_new_key`, `interactions` start/settle/reply stale tests |
| Session movement | `session_lifecycle_mutations_reconcile_against_the_server`, `child_sessions_are_lazy_loaded_by_parent_filter`; move invalidation is **not** yet covered at the baseline (Task 7) |
| Simultaneous servers | `registry::three_servers_stream_independently_with_duplicate_session_ids`, `one_server_stopping_leaves_the_others_ready` |
| Draft retention | `apps/desktop::composer` transfer/rejection/unknown/in-flight-attachment tests; named-command draft races are **not** covered (Task 3) |
| History pagination | `long_sessions_load_the_tail_then_older_pages_without_duplicates`, `a_page_that_reached_the_session_start_does_not_offer_more_history`, `an_exhausted_history_answer_hides_paging_without_an_error` |
| Transcript anchors | `projection::viewport` follow/read anchor tests and `apps/desktop::renderer_tests` 10k-row append/prepend/expansion/resize/font traces |
| Request lifetime | `settled_requests_are_retired_in_one_connection_generation`, `shutdown_retires_in_flight_requests` (added by Task 2; baseline had no coverage) |

The following matrix rows are explicitly **open** at the baseline and are the
acceptance work of later tasks:

| Failure injection | Expected after this pass |
|---|---|
| 1,000 sequential mixed requests on one connection | tracked handles return to zero; issued equals retired |
| Late named-command completion after a draft edit or session switch | newer draft survives; only the unchanged originating draft clears |
| Create/fork completes after the reader navigated away | no navigation; result is still attributed to the originating server |
| Status event for a background session | exact catalog entry updates without loading its transcript |
| Session A moves while B has a pending permission | A's targets go stale; B's remain valid |
| Two servers with identical upstream IDs and simultaneous statuses | no cross-server contamination |
| Connection replacement during an in-flight mutation | old completion cannot clear or retarget the new route |
| Transcript-only snapshot publication | zero `SessionIndex`/`ActiveFamily` rebuilds |
| Heavy SSE burst while a history page is held | commands and interrupts still progress; no unbounded completion backlog |
| History prepend while reading | logical anchor unchanged |

## Benchmark fixture and profile

The baseline benchmark is the checked-in deterministic harness
(`tools/bench`) with its fixed fixtures and the default 64 iterations. Later
comparisons must use the same fixture, profile (`release`) and iteration count.
Results are recorded in `docs/bench-baseline-release.txt` and
`docs/performance-baseline.json`; this pass appends new measurements to the
final readiness report rather than rewriting those files.
