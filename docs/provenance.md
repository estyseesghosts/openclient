# Build input provenance

Dependencies are pinned in `Cargo.lock`; do not look up a moving revision during
a reproducible build. The workspace toolchain is in `rust-toolchain.toml`.

| Input | Recorded source | License / notes |
|---|---|---|
| Rust toolchain | `1.98.1-x86_64-pc-windows-gnu` | MIT OR Apache-2.0 |
| OpenCode v2 active schema | `fixtures/opencode-v2/PIN.json`, upstream commit `5b84793faccfc258d866080ae3d9bdc3586c6ae9`, package `2.4.4` | MIT; pin records SHA-256 `fd2b5f4f4897622bacb2cba0e223ba5bca71f93c4aed0c272afacd3b7b399797` and 1,029,544 bytes |
| OpenCode compatibility schema | upstream `2.4.3`, `fixtures/opencode-v2/openapi-v2.4.3.json` | MIT; pin records SHA-256 `bc555d388c3f484b42544a012652fdd915fba1b00309881570ae176f09b1e6da` |
| OpenCode older compatibility schema | upstream `2.3.0`, `fixtures/opencode-v2/openapi-v2.3.0.json` | MIT; hash recorded in `PIN.json` |
| Codex app-server schema | `fixtures/codex/schema/app-server.schemas.json` | Apache-2.0; see adjacent `LICENSE` and `NOTICE` |

## Existing pin discrepancy

At extraction, the OpenAPI fixture bytes do not match the values recorded in
`PIN.json` or asserted by `crates/protocol-v2`. The active file is 1,064,707
bytes with SHA-256
`d440323aa0e4b7fad9f167b84fabce01f9996c011055ade47f58e3e2d7962bfb`; the
retained 2.4.3 file is 1,035,435 bytes with SHA-256
`3e5f0523fb8894796f69e9f1ed3d997eb04b224b1a86b9f64b9e390282ff5a6e`.
These are the committed source-baseline bytes. They were not replaced or
re-hashed as part of extraction. Resolve this discrepancy by verifying the
upstream snapshots and reviewing the fixture provenance; do not simply update
expected hashes to silence the failing integrity tests.

The workspace version is `0.2.2` for this local split, at the user's request.
This version change does not alter any protocol or dependency pin.
