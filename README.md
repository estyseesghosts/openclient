# OpenClient

OpenClient is a renderer-independent client framework for OpenCode and Codex.
It owns shared harness contracts, adapters, runtime, persistence, transcript
projection, and a headless command-line client. Sandcat and Margarita consume
these crates; OpenClient depends on neither frontend.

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

This workspace builds independently. Frontend integrations are verified in
their own repositories against a reviewed OpenClient revision.

## Documents

- [Shared-layer boundary](docs/extraction-boundary.md)
- [`client-core` capability map](docs/client-core-api.md)
- [Reusing the core](docs/reusing-the-core.md): responses, copy and
  inspection, `@` references, model pins and drafts, with examples
- [Server API](docs/opencode/server-api.md) and
  [capability matrix](docs/opencode/capability-matrix.md)
- [Persistence](docs/redb.md) and [platform trust](docs/platform-api.md)
- [Service reload and restart](docs/service-lifecycle.md)
- [Testing](docs/testing.md)
- [Compatibility](docs/compatibility.md): persistent data and established
  interface names
- [Consumer guide](docs/consumer-guide.md): immutable Git revisions and
  cross-repository update workflow
- [Project invariants](PROJECT-RULES.md) and [code style](CODE-STYLE.md)
- [Build input provenance](docs/provenance.md)
- Decisions: [harness boundary](adr/0005-harness-identity.md),
  [TLS backends](adr/0003-target-specific-tls.md),
  [incremental transcript refresh](adr/0004-incremental-transcript-refresh.md)
