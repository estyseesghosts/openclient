# OpenClient contributor instructions

- Read `CODE-STYLE.md`, `PROJECT-RULES.md`, and the applicable architecture
  documents before changing Rust code. For the one cross-repository
  dependency (the Amaretto wire crate), read `docs/dependency-wiring.md`
  before touching its entry in the root `Cargo.toml`.
- Follow the project Rust guide and the
  [Google Rust Style Guide](https://google.github.io/styleguide/rust/).
- OpenClient owns the shared harness contracts, adapters, runtime, client
  behavior, and persistence. Keep frontend renderers outside this workspace.
- Do not change protocol fixtures or their asserted pins merely to make tests
  pass. Verify the source and explain any reviewed fixture update.
- Do not start, stop, or reconfigure a user's OpenCode or Codex service. Live
  tests must remain explicitly opt-in.
- Commit with the repository's configured user identity; do not attribute an
  agent or harness.

From this repository root, run:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```
