# Two-backend conformance

## Capabilities

| Feature | OpenCode | Codex 0.168.0 |
|---|---|---|
| Session rename, archive, delete | yes | yes |
| Fork | yes, by probe | yes |
| Model catalog and choice | yes | yes, from the next turn |
| Permissions and questions | yes | yes, offered decisions only |
| Compaction | yes | yes |
| File search | yes | yes |
| Inbox | server | client queue |
| History revert (files unchanged) | yes | yes (MVP) |
| Staged workspace rewind | yes | no |
| Account usage limits | no | when reported |
| Turn plan and diff | no | live events only |
| Agents, server commands, shell, jobs | yes | no |
| Session diff | yes | yes, from retained turns |
| Goals | yes | yes, per profile |
| MCP status | yes | no |
| Read receipts, side questions, location forms | yes | no |

## Supported versions

Codex: exactly `codex-cli 0.168.0`, captured with the Windows x64 binary. The
adapter has been tested only on Windows 11 x64. Linux and macOS are untested.
OpenCode: see [the capability matrix](opencode).

There is no Codex frontend, so no claim of desktop or terminal parity.

## Evidence

Paths are under `core/`. "Fake" means the scripted child or service.

| Behaviour | Codex | OpenCode |
|---|---|---|
| Contract on two servers with equal native IDs | `tools/fake-codex/tests/conformance.rs` (OpenCode, Codex, minimal adapter) | same |
| Create, send, live text equals history | `tools/fake-codex/tests/adapter.rs`, `crates/backend-codex/src/replay_tests.rs` | `crates/runtime/tests/supervisor.rs` |
| Reconnect after a crash, equal IDs across harnesses | `conformance.rs` | `conformance.rs`, `crates/runtime/tests` |
| Approval, steer, interrupt, crash, stale target | `adapter.rs` | `crates/runtime/tests`, `tools/core-consumer` |
| Durable queue and restart | `tools/fake-codex/tests/queue.rs` | server inbox, `tools/core-consumer` |
| Revert, usage, plan and diff | `adapter.rs` (per-turn aggregation, live update, empty versus missing, context refusal) | `history_revert.rs` (conversation revert and staged file rewind kept separate) |
| File references | `crates/backend-codex/src/file_uri.rs` | `client-core` tests |
| Readiness and ownership | `adapter.rs`, `crates/backend-codex` unit tests | `tools/core-consumer` |
| Renderer independence | `tools/core-consumer/tests/dependency_boundary.rs` | same |

## Gaps

- No Codex case migrates an existing profile; storage refuses to change a
  profile's harness, which is tested for the neutral record only.
- OpenCode and Codex run side by side as separate supervisors, not through one
  `ServerRegistry`.
- Tool status and model choice are covered at the adapter, not end to end.
- Retained memory is unmeasured for Codex, as is desktop frame timing.
- The live Codex smoke (`tools/fake-codex/tests/live.rs`) has not been run.

## Measurements

Release build, Windows x64,
`cargo test -p backend-codex --release -- --ignored --nocapture`:

- 100 Codex text deltas translate in 145 to 153 µs at p50 and 174 to 240 µs at
  p95, over two runs.
- 10,000 history items in 1,000 turns (11,000 records) translate in 22 ms, one
  sample.

Neutral and OpenCode figures are in
[phase-a-behavior-baseline.md](phase-a-behavior-baseline.md).
