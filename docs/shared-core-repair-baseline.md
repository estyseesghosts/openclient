# Shared core repair baseline

Workstream 01 branches from `95902e7f56635767b2d364a7131f5114fa69ec80` on
`repair/shared-core`. The checkout was dirty at branch creation. Existing
desktop capture and evidence edits and untracked planning and transcript files
were present and carried forward.

| Workspace | Baseline Cargo.lock SHA-256 |
| --- | --- |
| Core | `881f2820a9548f6e135cc4ff1893644029a9bbf583e4b9ed2f372afdfa811607` |
| Sandcat | `daa367590047b1ddbe850e5aa829a19842e3de9d4f4fff96932bab8f98703f9a` |
| Margarita | `62cd3ff2d9f8857b6ed9072523fc16fdf6072b02e7e5c572827060e9879522d` |

The installed Codex CLI reported `0.173.0-alpha.4.1`. OpenCode's version
probe failed when the executable attempted to open its normal log. The
installed OpenCode version is unverified. No live exercise was performed.
Historical evidence is in the [core performance baseline](performance-baseline.md),
[Codex fixture receipt](../fixtures/codex/README.md), and
[desktop verification matrix](../../sandcat/docs/verification-matrix.md).

## Ownership and dependency graph

`cargo metadata --no-deps --locked --format-version 1` completed for each
workspace. Direct path dependencies show that profiles builds connectors via
the two backend crates. Runtime uses the harness contract, projection,
interactions, and storage. Client-core and presentation consume runtime and
projection. Both frontend workspaces consume core, and neither depends on
the other. Desktop currently lists backend-opencode and protocol-v2 directly.
This direct-path inventory leaves transitive renderer checks to the dependency
boundary test.

Core owns protocol, connection, authoritative state, validation, durable
work, operations, and semantic projection. Margarita owns terminal input,
drawing, and CLI. Sandcat owns the desktop shell and window lifecycle.
Integration owns the acceptance gates and shared revision handoff.

## Audit coverage

| Findings | Shared tasks |
| --- | --- |
| C-01 | S1 |
| C-02 | S2 |
| C-03 | S7 |
| C-04 | S6 |
| C-05 | S5 |
| C-06 | S2, S7, S8 |
| I-01–I-04, I-06–I-08 | S3 |
| I-05, I-09 | S4 |
| I-10 | S3, S4, with native crash verification in the desktop lane |

S9 applies to each workflow. S10 records the contract and verification for
the whole lane. Complete and verify the shared revision first, branch both
frontend lanes from that exact SHA, then merge core before the frontend
branches.
