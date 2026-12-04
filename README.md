# Shared OpenCode client core

The renderer-free client core and runtime for OpenCode v2 services. Sandcat uses
it today, and Margarita is meant to. It depends on neither; see the
[repository layout](../docs/REPOSITORY-LAYOUT.md).

## Contents

| Path | Responsibility |
| --- | --- |
| `crates/identity` | Server IDs, qualified keys, epochs, operation targets |
| `crates/harness-api` | Harness-neutral domain types and adapter contracts |
| `crates/backend-opencode` | The OpenCode adapter |
| `crates/protocol-v2` | Pinned wire types, event decoding, error taxonomy |
| `crates/transport` | HTTP, SSE, authentication, TLS |
| `crates/runtime` | Per-server supervisors, snapshots, command dispatch |
| `crates/conversations` | Canonical messages and reconciliation |
| `crates/projection` | Semantic transcript items and change sets |
| `crates/presentation` | Renderer-independent transcript rows |
| `crates/client-core` | Application behavior above the runtime |
| `crates/interactions` | Permissions and forms |
| `crates/storage-redb` | Local persistence |
| `crates/platform-api`, `crates/profiles`, `crates/secrets` | Local trust, pairing and credentials |
| `crates/design-tokens`, `crates/diagnostics` | Theme values and redacted support output |
| `apps/cli` | `sandcat-cli`, a headless command-line client |
| `tools/fake-server` | Deterministic OpenCode v2 server |
| `tools/core-consumer` | Conformance suite that uses the core without a renderer |
| `tools/bench` | Headless benchmark |
| `tools/openapi-inventory` | Regenerates the operation inventory |
| `fixtures/opencode-v2` | Pinned OpenAPI snapshot |

## Commands

Run these from this directory.

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo run -p fake-opencode
```

After a core change, also verify `../sandcat`.

## Documents

- [Shared-layer boundary](docs/extraction-boundary.md)
- [`client-core` capability map](docs/client-core-api.md)
- [Reusing the core](docs/reusing-the-core.md): responses, copy and
  inspection, `@` references, model pins and drafts, with examples
- [Server API](docs/opencode/server-api.md) and
  [capability matrix](docs/opencode/capability-matrix.md)
- [Persistence](docs/redb.md) and [platform trust](docs/platform-api.md)
- [Testing](docs/testing.md)
- Decisions: [harness boundary](adr/0005-harness-identity.md),
  [TLS backends](adr/0003-target-specific-tls.md),
  [incremental transcript refresh](adr/0004-incremental-transcript-refresh.md)
