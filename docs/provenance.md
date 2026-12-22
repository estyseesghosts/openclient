# Build input provenance

Dependencies are pinned in `Cargo.lock`; do not look up a moving revision during
a reproducible build. The workspace toolchain is in `rust-toolchain.toml`.

| Input | Recorded source | License / notes |
|---|---|---|
| Rust toolchain | `1.98.1-x86_64-pc-windows-gnu` | MIT OR Apache-2.0 |
| OpenCode v2 active schema | `fixtures/opencode-v2/PIN.json`, upstream commit `224ee6e2b793f63aec5e52a31f3a96ae7349a738`, package `2.6.5` | MIT; pin records SHA-256 `b5b8e91eabc016033fc3b0f2af0117a833e4a12fa344f66005b13ff60ca8f52b` and 1,135,695 bytes |
| OpenCode compatibility schema | upstream `2.4.4`, `fixtures/opencode-v2/openapi-v2.4.4.json` | MIT; pin records SHA-256 `fd2b5f4f4897622bacb2cba0e223ba5bca71f93c4aed0c272afacd3b7b399797` |
| OpenCode compatibility schema | upstream `2.4.3`, `fixtures/opencode-v2/openapi-v2.4.3.json` | MIT; pin records SHA-256 `bc555d388c3f484b42544a012652fdd915fba1b00309881570ae176f09b1e6da` |
| OpenCode older compatibility schema | upstream `2.3.0`, `fixtures/opencode-v2/openapi-v2.3.0.json` | MIT; hash recorded in `PIN.json` |
| Codex app-server schema | `fixtures/codex/schema/app-server.schemas.json` | Apache-2.0; see adjacent `LICENSE` and `NOTICE` |

## OpenCode fixture check

On 2026-12-22 the 2.4.3, 2.4.4 and 2.6.5 fixtures were compared with
`packages/protocol/openapi.json` at the matching upstream tags. All three are
byte-identical. An earlier note here described committed bytes that differed
from the recorded hashes. The files now match them. The 2.3.0 fixture is the
upstream file with Windows line endings, which is what its recorded hash covers.

The workspace version is `0.2.3` for this local split, at the user's request.
This version change does not alter any protocol or dependency pin.
