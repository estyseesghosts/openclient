# Phase A: status

Where the work in `../../docs/codex-refactor/phase-a-decoupling.md` stands.
The extraction is code complete. On 2026-11-30 the user decided that code
completion is enough to start Phase B. The hands-on checks under "Not done"
stay open; they are not reported as passed.

## Implemented

- A1: [actions, snapshot fields, call sites and fixtures](phase-a-actions-inventory.md),
  [dependencies](phase-a-dependency-inventory.md),
  [persistence](phase-a-persistence-inventory.md), and
  [pins, race matrix and measurements](phase-a-behavior-baseline.md).
- A2: `harness-api` domain types, qualified identities and the
  [ADR](../adr/0005-harness-identity.md).
- A3: neutral conversation store and OpenCode translation.
- A4: neutral projection and interactions. A reply is bound to the request's
  qualified key, epoch and generation. Transcript export schema v2 reads v1.
  Copied old stores, an uncommitted migration and a damaged record are tested
  in `crates/storage-redb/tests/migration.rs`.
- A5: `backend-opencode` is the adapter; pairing and discovery stay in
  `profiles`.
- A6: injected connector, declared capabilities guarding admission, and a
  contract test with two OpenCode servers and a sessions-only adapter.
- A7: frontends have no wire, transport or adapter dependency; the dependency
  gate also keeps renderers out of core.

## Verification

On Windows: format, Clippy with `-D warnings` and workspace tests in `core/`,
`sandcat/` and `margarita/`; Clippy for the desktop `capture` feature;
`cargo check -p sandcat-android --target aarch64-linux-android` (NDK
27.2.12479018); the opt-in disposable OpenCode 2.4.3 test
  `core-consumer --test opencode_v243` and the disposable OpenCode 2.3.0 test
  `core-consumer --test opencode_v23`. The 2.3.0 test passed on Windows with
  the [official Windows x64 release](https://github.com/anomalyco/opencode/releases/expanded_assets/v2.3.0),
  verified against its published SHA-256. The test uses a temporary service
  root and a loopback mock model. Desktop captures, an emulator launch
and a CLI run are recorded with the measurements.

## Not done

- Hands-on desktop smoke test against a test OpenCode service: connecting,
  sending and queueing, permissions, shell, job cancel and reconnect. The
  runtime paths ran live without the UI; the UI was only compared in captures.
- A person trying the Margarita terminal; only a scripted connect, send, queue
  and quit ran.

## Found while testing

A cancelled job can stay shown as running, before and after the extraction. See
the [race matrix](phase-a-behavior-baseline.md#race-matrix). Not changed here.

## Remaining differences

The state database moves to a newer schema. The `e8d42a5` build refuses to open
it ("schema version 3 is newer than supported version 1"), so going back needs a
copy of the state directory taken beforehand.

The history and identity changes brought peak benchmark working set to
218.5 to 219.4 MB in the latest Windows samples. The original suite peaked
at 211.9 to 212.7 MB and exercises fewer workloads. The neutral token burst
still makes more allocations than the earlier baseline. See the
[measurements](phase-a-behavior-baseline.md#opencode-adapter-allocation-comparison).
