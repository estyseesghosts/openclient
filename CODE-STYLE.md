# OpenClient code style

Follow the
[project Rust style guide](https://github.com/estyseesghosts/style-guides/blob/master/rust-style-guide.md)
and [Google Rust Style](https://google.github.io/styleguide/rust/). Format with
`cargo fmt`, deny Clippy warnings, and keep tests deterministic.

- Keep domain types, parsing, runtime effects, persistence, and presentation
  projections in focused modules with narrow public APIs.
- Use qualified typed identities (`ServerId`, `SessionKey`, `ProjectKey`) at
  server-scoped boundaries. Do not substitute bare strings or untyped JSON.
- Make side-effect targets and failure states explicit. Never silently change
  the selected server, session, project, model, or endpoint.
- Use bounded asynchronous work and explicit cancellation. Do not hold locks
  across `.await`.
- Treat wire data, disk contents, tool output, and terminal text as untrusted.
  Redact secrets and content from logs by default.
- Avoid full transcript cloning/serialization in hot paths. Measure changes to
  projection and runtime behavior.
- Do not add GPUI, Makepad, Silvestris, Ratatui, or Crossterm to OpenClient.
  Renderer-independent contracts belong here; rendering belongs to consumers.
- Do not change a fixture to bless a failure without reviewing its provenance,
  semantics, and expected compatibility effects.

Comments and Rust docs should explain ownership, invariants, validation,
cancellation, and failure behavior—not restate signatures.
