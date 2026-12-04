> **POINT-IN-TIME DESIGN REFERENCE:** the proposed Rust homes in the table below
> were never created (for example `runtime/src/reconciler.rs`,
> `conversations/src/model_catalog.rs`, `benchmarks/`). Actual equivalents are
> `crates/runtime/src/supervisor/`, `crates/runtime/src/diff_cache.rs` and
> `tools/bench/`. Keep this as design rationale, not a file map.

# Margarita source reuse — contracts and fixtures, not controller translation

**Source:** https://github.com/estyseesghosts/margarita (inspect current default branch at implementation time). Margarita is a Bun/TypeScript + OpenTUI/Solid **terminal frontend** for OpenCode v2. It already implements many hard backend semantics. Reuse its tested **behavior, edge-case fixtures and algorithms** as design references; don't port its monolithic app controller into Rust line by line. See [lessons](lessons.md), [OpenCode v2 reference](opencode/server-api.md), [test lab](testing.md).

## What to inspect and port

| Margarita path | What is reusable | New Rust home / evidence |
|---|---|---|
| `src/adapter/server-manager.ts` | Per-server connection state, independent streams, registration epochs, qualified dispatch, failure isolation | `runtime/connection_registry.rs` and supervisor tests |
| `src/adapter/event-pump.ts` | Backoff+jitter, bounded event buffer, overflow -> resync, explicit stop | `transport/sse.rs`, `runtime/reconciler.rs` |
| `src/adapter/connection.ts`, `pairing.ts` | Local discovery/optional start, remote URL checks, secure pairing, rejection of malformed auth | `platform-api/local_service.rs`, transport pairing tests |
| `src/domain/server-identity.ts` | Legacy-compatible session and project qualification, server/host path distinction | `identity/`; redesign around new persisted UUID IDs and binding revisions |
| `src/domain/server-path.ts` | Server-host path normalization and cross-OS path semantics | `identity/location.rs`; preserve host semantics |
| `src/domain/model-resolution.ts` | Catalog matching, provider/model ambiguity, variant validation, *no silent fallback* | `conversations/model_catalog.rs` and fixture tests |
| `src/domain/transcript.ts` | Compact/detailed projection, incremental tail update and structural preservation | `projection/`; re-evaluate grouping and stable keys |
| `src/domain/form.ts`, `src/app/form-routing.test.ts` | Multi-choice/free text, requests that belong to child/global sessions | `interactions/forms.rs`; owner tests |
| `src/domain/attachment.ts` | MIME checks and data URI payload support for remote attachment | `interactions/attachments.rs`; avoid double Base64 buffers |
| `src/domain/diff.ts`, `edit-diff.ts`, `inspector.ts` | Structured diff parsing, clamping, preview/inspector semantics | `projection/diff.rs`, renderers and tests |
| `src/app/merge-latest.test.ts`, async ownership tests | Server snapshots/event updates and stale response defense | `runtime/` and `conversations/` regression tests |
| `src/perf/`, `docs/27-performance.md` | Recorded benchmark scenarios: fold/append/reconcile, usage, overview, composer | `benchmarks/` with Rust baseline and comparable corpus |
| `docs/remote-servers.md`, `docs/08-server-adapter.md` | Pairing guidance and operation inventory | Source references; verify against current OpenAPI |

## What NOT to reuse unchanged

- `src/app/controller.ts` (inspected at ~9,000 lines): combines Solid store, navigation, formatting, async tasks and backend policies. **Do not** translate it into a Rust `AppController` with equivalent responsibilities. Split owners by domain and test channel boundaries.
- Solid/TSX UI components and OpenTUI terminal key/painter abstractions. They solve different rendering and interaction problems; do not invent a generic UI abstraction to keep TSX logic in Rust.
- Derived string `serverID` from URL as a *sole* persistent identity: new client uses stable UUID independent of endpoint edits or aliases, with explicit trust migration.
- Cached transcript/message array implementation details that rely on JS object identity. Preserve the invariant of incremental projection without mirroring Solid's reactivity.
- Terminal-specific input: OSC52, PTY shortcuts, terminal text width and ANSI escape hacks are not GUI feature implementations. Only carry the semantics for safe shell-output inspection.
- Current assumptions about server endpoint, auth or OpenCode version: Margarita pins a particular v2 client; verify current upstream schema and feature probes before reusing behavior.

## Implementation migration procedure

1. **Inventory** Margarita's tests by behavior: connection, pairing, identity, model, transcript, forms/permissions, async events, performance and UI interactions. Mark tests `portable behavior`, `terminal-only`, `current v2 mismatch`, or `unknown`.
2. **Create independent Rust fixture** for every portable negative/edge behavior. Version tag fixture by upstream server and Margarita commit. Minimize PII and never commit real auth/agent text without deliberate sanitization.
3. **Write a simple reference model** in Rust for each algorithm (e.g. full transcript fold) before implementing optimized incremental projector. Property-test equivalence of optimized and reference projection after random edits, insertions, moves, duplicate events.
4. **Port semantics in thin slices:** stable keys first, server transport second, events third, transcript projection fourth. Measure correctness and performance at each stage.
5. **Benchmark comparatively:** run same fixture sizes and operation count on the same device; report Rust p50/p95/p99 and peak RSS, separately from Margarita's measurements. No unsupported claims of speedups from language choice alone.
6. **Keep Margarita independent:** its runtime continues to use Bun/TS; this project does not require its repo at build time or embed its client bundle. If shared concepts evolve, sync via docs/tests rather than cross-language runtime coupling.

## Concrete performance evidence to retain

Margarita's own `docs/27-performance.md` reports an incremental 10k-message projector-tail median of roughly **1.405 ms** vs **14.187 ms** for a full fold on the recorded Windows+Bun setup. These are *one-machine measurements*, not cross-language speed promises. The useful lesson is the algorithmic boundary: new delta should reprocess only affected rows/blocks, rather than reconstruct the full transcript. Preserve the original fixture descriptions and benchmark settings for comparison.

## License/provenance caveat

Before copying code or fixture content verbatim, inspect Margarita's current licensing/provenance and user ownership rights. This packet authorizes **design reuse**, not license laundering or third-party asset copying. Track upstream file/commit, license, generated portions, and modifications. The new Rust implementation should have its own explicit license decision in M0; do not assume the licensing of third-party GPUI/Makepad/font assets follows that of this app.

## Avoidables and regression traps

**Avoid:** importing the JS SDK into Rust via Bun, porting `controller.ts` wholesale, copying stale or terminal-specific tests as authoritative, mixing registry, cache and UI state into one top-level struct, using Kotlin/Swift UI wrappers to mimic OpenTUI.

**Traps:** request races after route changes; form belongs to child but appears in parent; stale model catalogs from another server; identical session IDs; repeated interruption status rows; accidental nested expansion/shell output flooding; user-input vs backend-event semantics in different modes; a third-party code-mode MCP call rendered as ordinary prose.

**Acceptance:** create a checked `margarita-compatibility.md` test manifest inside `tests/` as part of implementation (not an extra packet doc), with direct fixture->test links, version notes and unsupported/changed semantics. No "ported" feature until edge and negative tests are green.
