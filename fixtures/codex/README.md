# Codex app-server fixtures

Contract evidence for `crates/backend-codex`. Everything here describes one
pinned release; another release needs a new capture and review.

## Pin

| Item | Value |
|---|---|
| Release | `codex-cli 0.168.0` |
| Source tag | [`rust-v0.168.0`](https://github.com/openai/codex/tree/rust-v0.168.0) |
| Tag object | `309da486f21e040868f4169723f4fdc8dc4218ec` |
| Commit | `9480ec100c3edee9fc69172e8e80a4730444094d` |
| Binary used | winget `OpenAI.Codex`, `codex-x86_64-pc-windows-msvc.exe` |
| Binary SHA-256 | `ad8296f7d95eea56bc4bab33cef025eb000340a7252ddb83dd41041ebcc65d0b` |
| License | Apache-2.0, see [`schema/LICENSE`](schema/LICENSE) and [`schema/NOTICE`](schema/NOTICE) |

Sandcat does not link, bundle or download Codex. The person installs it and
chooses the executable.

The traces and schema here are pinned to 0.168.0. The adapter verifies
`0.166.0`, `0.168.0`, `0.173.0`, the exact `0.173.0-alpha.4.1` preview and
`0.179.0` through the explicit profiles in
`crates/backend-codex/src/version.rs`. Any other release is admitted only
after the connection verifies initialize, `account/read` and `thread/list`
live and probes the optional contracts. Native goal mutations and review are
declared per verified profile; `0.166.0` does not have them. The 0.173
comparison is recorded in [`0.173.0-alpha.4.1.md`](0.173.0-alpha.4.1.md) and
the 0.179 comparison, with its captured handshake, in
[`0.179.0.md`](0.179.0.md). The Workstream 01 baseline detected
0.173.0-alpha.4.1 and collected no live trace for it.

## Schema

[`schema/app-server.schemas.json`](schema/app-server.schemas.json) is the
unmodified output of

```
codex app-server generate-json-schema --out <dir>
```

run with `CODEX_HOME` set to an empty directory and without `--experimental`.

## Traces

`traces/*.jsonl` are real exchanges with the pinned binary, one
`{"from": "client"|"server", "message": ...}` object per line, in wire order.
The binary ran signed out, with an isolated `CODEX_HOME` and a mock model
provider on loopback, so no account, credential or paid request was involved.

Paths, user names, the installation ID, the host name and the shell path were
replaced. Thread, turn and item IDs, timestamps and error text are as sent.

## Observed behavior the adapter relies on

The schema does not state these.

- Messages carry no `jsonrpc` member. Notifications carry `emittedAtMs`.
- Server request IDs are integers starting at 0, independent of client IDs.
- A request before `initialize` fails with `-32600` `Not initialized`.
- A new thread is absent from `thread/list` until its first turn, and its
  turns cannot be listed before then (`-32601`).
- `thread/started` may arrive after the client has already used the thread.
- Provider item IDs such as `msg1` or `call1` repeat across turns.
- `item/completed` is authoritative. `turn/completed` carries a summary or no
  items and does not replace the turn.
- `turn/start` answers before `turn/started`. An interrupt sent in that window
  can fail with `no active turn to interrupt`.
- A steer with the wrong `expectedTurnId` fails with `-32600`.
- `thread/resume` without `excludeTurns` raises a deprecation notice.
- Deleting a thread that a fork references fails.

## Compatibility inventory

Anything not listed as supported is not sent. An unlisted server request is
answered with a method-not-found error and never with an approval.

### Client requests the adapter sends

`initialize` (then the `initialized` notification), `account/read`,
`config/read` (approval policy and sandbox mode only), `model/list`,
`thread/list`, `thread/read`, `thread/start`, `thread/resume`,
`thread/turns/list`, `thread/fork`, `thread/archive`, `thread/unarchive`,
`thread/delete`, `thread/name/set`, `thread/revert`, `thread/compact/start`,
`turn/start`, `turn/steer`, `turn/interrupt`, `fuzzyFileSearch`,
`account/rateLimits/read`, `mcpServerStatus/list`, `skills/list`,
`skills/config/write` and `skills/extraRoots/set`. The adapter also consumes
the `skills/changed` notification to bypass the skills cache on its next
listing.

`mcpServerStatus/list` is sent only on a profile that declares it. The
committed 0.168.0 schema declares it; the 0.173 and 0.179 comparisons followed
the requests the adapter already sent, so they record nothing about MCP and
the adapter refuses it there instead of guessing.

### Declared by the pinned schema but not sent

`thread/items/list` and `account/usage/read` exist in the 0.168.0 schema but no
production path calls them. Items are read through `thread/turns/list`, and
usage limits through `account/rateLimits/read`. They are listed here so a future
change does not mistake schema presence for wired behavior.

The MCP writes and the OAuth flow are declared too and deliberately not sent:
`mcpServer/tool/call`, `config/mcpServer/reload`, `mcpServer/oauth/login`.
`mcpServer/resource/read` returns one resource's contents, which the neutral
contract has no slot for; resource metadata is already in
`mcpServerStatus/list`.

The 0.168.0 adapter also calls `thread/goal/get`, `thread/goal/set` and
`thread/goal/clear`, and consumes `thread/goal/updated` and
`thread/goal/cleared`. The schema and fake app-server cover these operations.
The recorded live exchanges do not exercise goals.

`review/start` is wired for inline working-tree, base-branch and commit
targets on 0.168.0, with deterministic admission and rejection evidence.
Free-form review instructions are outside the typed review operation.

### Supported server requests

`item/commandExecution/requestApproval`, `item/fileChange/requestApproval`,
`item/permissions/requestApproval`, `item/tool/requestUserInput`,
`mcpServer/elicitation/request`.

### Deliberately unsupported

- Authentication and credentials: `account/login/*`, `account/logout`,
  `account/chatgptAuthTokens/refresh`, `attestation/generate`.
- Configuration, plugin and marketplace writes, and plugin skill-file
  reads. `config/read` is read only and is used solely for the reported
  approval policy and sandbox mode. Enabling or disabling a published skill
  and setting extra skill roots are sent, as listed above.
- Direct host access: `fs/*`, `command/exec*`.
- Client-implemented tools: `item/tool/call`.
- Superseded approval requests: `applyPatchApproval`, `execCommandApproval`.
- Remote control and remote transports.

### Experimental

The adapter never sends the `experimentalApi` capability. Methods and fields
that require it are unavailable, including `turn/start.collaborationMode`
(plan mode). `item/tool/requestUserInput` was not raised by the pinned binary
outside plan mode, so its fixtures come from the schema, not from a trace.
