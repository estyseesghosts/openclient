# 0005: Harness boundary

## Decision

Reusable layers and frontends speak `harness-api`. One provider adapter,
per provider, `backend-opencode` or `backend-codex`, translates that
provider's wire vocabulary, and `profiles` hands the supervisor a connector.

## Dependency DAG

Normal (non-dev) workspace edges, from each crate's `Cargo.toml`:

```text
identity
harness-api        -> identity
storage-redb       -> harness-api identity
conversations      -> harness-api identity
interactions       -> harness-api identity
projection         -> conversations harness-api identity
runtime            -> conversations harness-api identity interactions projection storage-redb
presentation       -> identity projection runtime
client-core        -> harness-api identity interactions projection runtime storage-redb

protocol-v2        -> identity
transport          -> identity protocol-v2 secrets
backend-opencode   -> harness-api identity protocol-v2 transport
backend-codex      -> harness-api identity
profiles           -> backend-codex backend-opencode harness-api identity platform-api protocol-v2 storage-redb transport
local-service      -> identity platform-api profiles storage-redb
```

`profiles` holds OpenCode pairing and discovery and the Codex launch profile.
It re-exports the
endpoint, credential and limit types a frontend needs to assemble a profile.

## Identity invariants

- `ServerId` is generated locally and namespaces everything a server owns.
- `SessionKey` is `(ServerId, native session ID)`. Its encoding is unchanged
  from before the extraction. A location is a binding with its own revision.
- Native IDs are opaque and keep their spelling. Turn, message, item and event
  IDs are qualified by session, items optionally by turn.
- A profile's harness kind is fixed. Storage refuses to change it
  (`profile_harness_cannot_change_for_an_existing_server`), so another harness
  needs a new `ServerId` and never reinterprets cached rows.
- Targets carry server, connection epoch, session and binding. A permission or
  form reply is further bound to the request's generation, and only a decision
  in the offered set is accepted.

## Seams for another adapter

1. Implement `Connector`, `SessionBackend`, `EventSource` and `Connection`.
2. Declare support with `Connection::supports`. The default is nothing, and the
   supervisor refuses the rest at admission without calling the adapter.
3. Override only the capability traits that are supported: management,
   catalogs, interactions, inbox, jobs, rewind and inspection.
4. Follow-ups that belong to one harness are adapter policy, for example
   `backgrounds_tools_after_steer`, which defaults to off.
5. Register the connector where the application is composed
   (`profiles::opencode_connector` or `profiles::codex_connector`). The runtime
   takes `Arc<dyn Connector>`. See [adapter authoring](../docs/adapter-authoring.md).

Boxed futures were chosen over an adapter enum so that the runtime does not
list its adapters. The cost is one allocation per request, next to a network
round trip. `core/crates/runtime/tests/adapter_contract.rs` runs a
sessions-only adapter beside two OpenCode servers.

## Enforcement

`tools/core-consumer/tests/dependency_boundary.rs` rejects wire, transport and
adapter dependencies from neutral crates and frontends, and renderer
dependencies from every core package.

## Costs

Qualified IDs are larger than the wire strings they replace. Measurements are
in [phase-a-behavior-baseline.md](../docs/phase-a-behavior-baseline.md).

## References

[Phase A specification](../../docs/codex-refactor/phase-a-decoupling.md),
[review standard](https://github.com/estyseesghosts/style-guides/blob/e20629c942d3d29ce5301bb417f07da60ff344ca/README.md),
[Rust guide](https://github.com/estyseesghosts/style-guides/blob/e20629c942d3d29ce5301bb417f07da60ff344ca/rust-style-guide.md),
[Google Rust style](https://google.github.io/styleguide/rust/).
