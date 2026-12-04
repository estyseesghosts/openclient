# Phase A: initial dependency inventory

The tables below record the tree before extraction. The current edges are in
[ADR 0005](../adr/0005-harness-identity.md): every destination listed for a
reusable crate or frontend has been reached, `profiles` keeps the OpenCode
discovery and pairing edges, and `tools/` keeps provider fixtures.

This is an initial source inventory for A1, not a completed behavior baseline or
evidence that migration has occurred. The migration destinations below follow
the A2–A7 requirements in `../../docs/codex-refactor/phase-a-decoupling.md`.
They are intended ownership boundaries, not current APIs. Review standards:
[general](https://github.com/estyseesghosts/style-guides/blob/e20629c942d3d29ce5301bb417f07da60ff344ca/README.md),
[Rust](https://github.com/estyseesghosts/style-guides/blob/e20629c942d3d29ce5301bb417f07da60ff344ca/rust-style-guide.md),
[Google Rust](https://google.github.io/styleguide/rust/), and `../../CODE-STYLE.md`.

## Manifest edges

These are direct declarations, not a transitive Cargo dependency graph. The
workspace declarations at `core/Cargo.toml:47,51` and
`sandcat/Cargo.toml:29,32` supply inherited paths; they are not themselves
package edges. Margarita is a package and declares both paths directly.

| Package manifest | Direct edges | Representative source | Intended destination |
| --- | --- | --- | --- |
| `crates/client-core/Cargo.toml:16,23` | protocol, transport | `src/action_coordinator.rs:17-25`, `src/composer_action.rs:7` | Neutral actions, model and delivery types (A2, A6). |
| `crates/conversations/Cargo.toml:15` | protocol | `src/event.rs:3-12` | Adapter conversion and canonical reducer (A3). |
| `crates/interactions/Cargo.toml:15` | protocol | `src/store.rs:15-18` | Neutral qualified interactions (A4). |
| `crates/profiles/Cargo.toml:16,19` | protocol, transport | `src/probe.rs:18-22`, `src/pairing.rs:33-40` | Provider-specific discovery and pairing service (A5). |
| `crates/projection/Cargo.toml:16` | protocol | `src/projector.rs:24-28` | Canonical inputs (A4). |
| `crates/runtime/Cargo.toml:19,27` | protocol, transport | `src/supervisor.rs:103-121` | Injected adapter and neutral capability results (A5–A6). |
| `crates/transport/Cargo.toml:15` | protocol | `src/client.rs` | Provider-private adapter implementation (A5). |
| `apps/cli/Cargo.toml:25,30` | protocol, transport | `src/main.rs:23,30`, `src/connect.rs:16-17` | Neutral profile assembly and commands (A7). |
| `tools/bench/Cargo.toml:21` | protocol | `src/main.rs:29-30` | Canonical workload; retain provider fixture input only where justified (A1, A7). |
| `tools/core-consumer/Cargo.toml:19,24` | protocol, transport | `src/harness.rs:29-33`, `src/scenarios/isolation.rs:10-13` | Public neutral interfaces, retaining provider-specific fixture setup only where justified (A7). |
| `../sandcat/apps/desktop/Cargo.toml:30,38` | protocol, transport | `src/composer.rs:19-23`, `src/profile.rs:34-36` | Neutral frontend API and profile assembly (A7). |
| `../margarita/Cargo.toml:24,33` | protocol, transport | `src/app/operations.rs:16,23`, `src/main.rs:45-46` | Neutral frontend API and profile assembly (A7). |

Paths in this table are relative to `core/` except those beginning `../`.
`protocol` means `protocol-v2`. Provider fixture tooling may retain provider
dependencies only where justified; reusable layers and frontends must not.

The direct public re-exports found by `rg 'pub use (protocol_v2|transport)::'`
are `runtime/src/lib.rs:80-81` (`FsEntry`, `JobInfo`) and
`client-core/src/model_choice.rs:30,33` (`check_model`, `ModelUnavailable`).
The former need neutral capability results; the latter need neutral model
selection semantics (A2, A6). This search does not prove that public signatures
do not expose additional provider types indirectly.

## Source dependencies and intended destinations

| Current owner and evidence | Current dependency | Intended destination |
| --- | --- | --- |
| `crates/conversations/src/event.rs` | `DecodedEvent`, `Message`, assistant parts and tool state | Adapter translates history and events to canonical conversation records; store reduces neutral events (A3). |
| `crates/projection/src/projector.rs` | `Message`, assistant parts, `CompactionStatus`, `ModelRef` | Projection consumes canonical records and neutral model identity (A4). |
| `crates/interactions/src/store.rs` | `FormAnswer`, `FormInfo`, `PermissionReply`, `PermissionRequest` | Adapter translates provider payloads into qualified pending interactions and exact offered decisions (A4). |
| `crates/runtime/src/supervisor.rs` | `OpenCodeClient`, `SessionQuery`, transport errors and endpoints; wire event, inbox, delivery, model and diff types | Adapter owns HTTP/SSE and conversion; supervisor receives normalized requests, events and capability results (A5–A6). |
| `crates/runtime/src/lib.rs` | Public re-exports of `transport::FsEntry` and `transport::JobInfo` | Replace exposed wire/transport records with neutral capability results (A5–A6). |
| `crates/client-core/src/` | Source search finds wire vocabulary in coordinator, composer, session, model, turn and portable action modules | Preserve portable action and settlement behavior while replacing wire types with domain contracts (A2, A6). |
| `crates/storage-redb/src/record.rs` | Source search finds provider vocabulary in persisted records | Version and migrate records without losing existing profiles, drafts or caches (A4). |
| `crates/profiles/src/` and `crates/local-service/src/` | Provider discovery, pairing and connection vocabulary | Keep provider-specific discovery and pairing in the OpenCode service; preserve reusable identity and trust coordination (A5). |
| `apps/cli/src/`, `sandcat/apps/desktop/src/`, `margarita/src/` | Source search finds provider vocabulary; `margarita/src/main.rs` directly imports `ServerEndpoint` and `TransportSecurity` | Assemble profiles through the neutral API and retain renderer-specific interactions only (A7). |
| `tools/fake-server`, `tools/core-consumer`, `tools/bench` | Search finds provider fixtures, consumer scenarios and benchmarks | Keep explicitly provider-specific fixture tooling; exercise public neutral interfaces in consumer and parity benchmarks (A1, A7). |

The inventory was seeded by searching Rust sources for `protocol_v2`,
`transport::`, `OpenCodeClient`, `SessionQuery`, `/api/`, `Delivery`, and
`ModelRef`, and manifests for `protocol-v2` and `transport`. A textual match
does not establish a direct dependency or prove that an operation is supported.
The complete result includes tests and provider implementation files; each
must be classified before enforcing the final dependency gate.

## Still required for A1

Enumerate each exposed action, snapshot field, cache record, renderer call site,
fixture and public re-export with typed input/output and owner. Record lock and
fixture hashes, actual tested daemon version, build results, behavior contract
tests, performance baselines and desktop, terminal, Android and CLI evidence.
This initial map does not establish those facts or satisfy the A1 gate.
