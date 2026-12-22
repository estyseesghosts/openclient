# Codex in the portable core

`backend-codex` joins the Codex daemon already running on this machine through
its control socket, `app-server-control/app-server-control.sock` under
`CODEX_HOME` (default `~/.codex`), where each message is one WebSocket text
frame. No Codex program is run. It never starts, stops or updates a daemon; with none running the
profile is disconnected. It can still drive a private `codex app-server` over
stdio, which no stored profile uses yet. Releases `0.166.0`, `0.168.0`,
`0.173.0` and the exact `0.173.0-alpha.4.1` preview are accepted through
explicit profiles. The 0.173 comparison found only additive optional fields
and unused methods on the surface this adapter sends. Fixtures, recorded from
0.168.0, are in `fixtures/codex`; the 0.173 delta is in
`fixtures/codex/0.173.0-alpha.4.1.md`.

The daemon is shared with other Codex clients. The live check in
`backend-codex/tests/live_daemon.rs` only lists sessions.

## Profile and readiness

Shared consumers can enumerate both harnesses with
`profiles::registered_profiles`. Each entry exposes a stable
`ConnectionIdentity` with its registered harness. Pass that identity to
`profiles::registered_connector` to prepare an attachment and use
`profiles::select_server` to persist the selected server ID. Connector
preparation can report a missing profile or a Codex configuration that needs
external setup. A configured connector still needs to establish a connection,
read account state, and reconcile the selected session.

When a resumed thread reports active status, the adapter reads its latest
turn before attempting a steer or interrupt. A busy thread without a known turn
refuses both operations. An execution notification received during the resume
read takes precedence over the read result.
[Codex 0.168.0 thread protocol](https://github.com/openai/codex/blob/rust-v0.168.0/codex-rs/app-server-protocol/src/protocol/v2/thread.rs)

`profiles::add_codex_profile` stores a name, an optional working directory and
non-secret environment variables; a `CODEX_HOME` there selects the socket.
`codex_daemon_running` only checks that the default socket accepts a
connection.

Codex owns its account and configuration. Sandcat has no login, token or
provider setup. A connection is ready when the version matches and Codex does
not require a sign-in it lacks; otherwise it reports that Codex needs external
setup. An account change stops every client queue, and a sign-out ends the
connection. Closing a connection closes its socket, or the child it started.

## Requests from Codex

A permission or form reply remains pending until Codex emits
`serverRequest/resolved` for the same thread and wire request ID. If the
connection drops or confirmation times out, the outcome is unknown and the
adapter keeps the reply reserved for that request on the current connection.

Approvals offer only the decisions Codex listed. Unknown server requests are
answered with an unsupported error. URL-mode MCP elicitation is refused.

## Client queue

The portable `DraftScope::recall_local_queue_entry` operation transfers an
undispatched entry into the captured reader's draft. Storage commits the text,
file references, and queue removal together. An occupied draft, newer draft
removal, stale entry revision, or dispatch claim leaves the queue unchanged.
The supervisor publishes the committed queue before returning the recalled
draft. The operation validates the captured session binding and can complete
after the reader navigates to another session.

Codex has no server queue, so `ServerHandle::queue` keeps one per session in
local storage. Servers with their own inbox refuse it.

- A request is acknowledged after its commit.
- An entry is marked as being sent, on disk, before it is sent. A claim found
  later is unknown and is never sent again; a person reviews and removes it.
- It sends one entry only when the session is idle, nothing waits on a person
  and the turn of the previous entry ended successfully.
- A failure, interrupt, restart, reconnect or account change stops it until a
  person resumes.
- Only text and `file:` references are queued. Inline attachments and agent
  mentions are refused. Editing drops mention spans.
- Limits: 20 pending entries, 256 KiB of text and 16 files each.
- An accepted entry keeps the message identity that Codex history reports.

## Plans and changes

`ServerSnapshot::turn_work` holds the latest plan and unified diff of one turn
from live events. Codex does not keep them in history, so they are absent after
a reconnect. A diff describes file changes; nothing here applies or undoes it.

`ServerHandle::session_diff` answers `Feature::Diff`. Codex has no session-diff
method, so the adapter builds the answer from what it already reads: the
`fileChange` items of every turn, and the daemon's own `turn/diff/updated`
aggregate when one arrives. Both reports are kept per turn, bounded to the
newest 256 turns and roughly 4 MiB of patch text per connection, so a selected
earlier turn shows its own changes instead of the latest turn's. The live
aggregate wins over the item report for its turn. An empty aggregate is a real
empty answer; a turn that has reported nothing is refused, never answered as
empty. A file changed in several turns keeps one row whose patches follow one
another and whose counts add up, because the row is a patch sequence, not a
re-derived unified diff.

A message identity is `{turn}:{item}` in this adapter, so `from` and `to`
select turns by that prefix and `None` means the oldest or newest retained
turn. A message outside the retained window is refused rather than mapped to a
nearby turn. A requested `context` is refused too: Codex renders each patch
itself, and the adapter cannot re-cut it to a requested context.

The diff surface is the core turn and item contract, which the recorded 0.168.0,
0.173.0 and 0.179.0 comparisons leave unchanged. The 0.166.0 profile marks only
goals and review unavailable, so every accepted release advertises the diff;
an unverified release is not gated on the optional goal probe, and native
review stays off because `review/start` is never probed.

## Permission policy

`ServerHandle::permission_policy` reads Codex's own `config/read` at a location
and returns its reported approval policy and sandbox mode as typed
`harness_api::PermissionPolicy`. This is inspection only: it never changes the
harness configuration, widens an approval or substitutes a default. A policy
Codex does not report, or one this build does not know, is
`ApprovalPolicy::Unknown` or `SandboxPolicy::Unknown`, never the permissive
choice. OpenCode reports no approval policy through this contract, so its
result is an explicit unsupported error.

A session carries a policy of its own. `NewSession::policy` asks for one at
creation; Codex takes it as `approvalPolicy` (a string) plus `sandbox` (a
string mode: `read-only`, `workspace-write` or `danger-full-access`) on
`thread/start`. The reply reports the policy actually in effect, so the adapter
seeds its thread state from the reply even when the request asked for none:
Codex materializes its defaults (`on-request` and read-only) at thread start,
while `config/read` may still show null keys. `SessionRecord::permission_policy`
is that seeded value, and the runtime publishes it as
`SessionSummary::permission_policy`.

Mid-session, `ManagementBackend::set_permission_policy` (the runtime's
`SessionAction::SetPermissionPolicy`, gated on `Feature::PermissionPolicySet`)
stores a different policy for the session. It sends nothing itself; every
following `turn/start` carries `approvalPolicy` and `sandboxPolicy`. The sandbox
is a tagged object there (`{"type": "readOnly"}`, `{"type": "workspaceWrite"}`
or `{"type": "dangerFullAccess"}`), not the thread/start string; the two methods
do not share a shape. A turn already running keeps its policy.

Only policy parts this build interprets are ever sent back. A requested
`Unknown` is refused with an unsupported error rather than guessed, and a
reported part this build does not interpret stays `Unknown` and is left out of
the turn override, so Codex keeps its own setting. `thread/read` does not carry
the policy at all; readback comes from the start and resume replies, and resume
seeds it the same way.

## Native goals

The 0.168.0 adapter advertises `Feature::Goals`. Use
`ServerHandle::change_native_goal` with a captured `OperationTarget` for explicit
set, pause, resume or clear actions. Observe readback and progress in
`ServerSnapshot::goal`. The goal includes token budget, tokens used, elapsed
time and the server-reported lifecycle state. A newer notification takes
precedence over an older read or action reply for that session. The fake
app-server exercises these exchanges. Live goal mutations have yet to be verified.

## Skills

All five accepted releases declare the same skills surface. Nothing is gated
per release, and the adapter advertises the list, the configuration write and
the extra roots.

| Surface | 0.166.0 | 0.168.0 | 0.173.0 | 0.173.0-alpha.4.1 | 0.179.0 |
|---|---|---|---|---|---|
| `skills/list` | present | present | present | present | present |
| `skills/config/write` | present | present | present | present | present |
| `skills/extraRoots/set` | present | present | present | present | present |
| `plugin/skill/read` | present | present | present | present | present |
| `skills/changed` | present | present | present | present | present |
| `SkillMetadata`, `SkillSummary` and the other skill DTOs | same | same | same | same | same |

The 0.168.0 fixture is the committed schema. For the other four I followed
the protocol source at their tags (`codex-rs/app-server-protocol`): every
skill method variant and every `Skill*`/`PluginSkill*` struct is identical.
An unverified release is admitted only after a `skills/list` probe, and that
probe decides the three advertised features together, the way the goals probe
decides the goal methods. A release without the listing keeps all of them off.

`skills/list` answers one entry per requested cwd, with the skills and the
paths it could not load. `CatalogBackend::skills` flattens the entries into
neutral `SkillSummary` values. The name is the identifier. Description,
enabled, scope and unknown fields survive; an absent enabled stays `None`,
distinct from a reported `false`. Entry-level errors and the local path are
dropped: the summary is catalog state, not a file handle.

`skills/config/write` takes exactly one selector, a name or a path, plus the
wanted state. `CatalogBackend::set_skill_enabled` sends only the chosen
selector; the other key is absent, never null or empty. The answer's
`effectiveEnabled` is authoritative, and its unknown fields are preserved.

`skills/extraRoots/set` replaces the extra roots. `CatalogBackend::set_skill_extra_roots`
sends the list as given, and an empty list clears it.

`skills/changed` names no session. The adapter marks its listing stale and
publishes `CatalogChangeKind::Skills`, so the next `skills/list` carries
`forceReload: true` and bypasses Codex's cache.

The file read is not offered. `plugin/skill/read` is a remote-plugin lookup:
it requires a remote marketplace name and a remote plugin id, and the skills
catalog reports neither. Reading local skill bytes would need `fs/*`, which
this adapter deliberately does not expose. Mapping the neutral file read would
mean guessing an identity, so `Feature::SkillFiles` stays off.

## Revert and usage

`ServerHandle::revert_history` drops one turn and all later ones. Files are not
changed, so confirm with `client_core::PendingHistoryRevert` and say so. This
is the MVP shape: one `thread/revert` call, no stage to clear or commit
afterwards. It is not OpenCode's staged file rewind, which Codex does not
offer. OpenCode reaches the same conversation revert through a
conversation-only stage and a commit; Codex drops the turns in one call. The
resident transcript is discarded and read again, and the client queue stops.

`ServerHandle::usage_limits` returns only the windows Codex reports, as a
`UsageReport`. Codex has no location-scoped limits, so the report's location is
`None` and its single account is unnamed. A provider without account limits
returns no meters or an error. No cost is derived from tokens.

Codex 0.168.0 exposes `Feature::NativeReview`. Confirm the selected changes
before calling `ServerHandle::start_confirmed_review` on the captured session.
The target can be the working tree, a base branch or a commit. Successful
admission starts an inline review turn. Observe completion through execution
events. Live review has yet to be verified.

## MCP status and resources

Codex 0.168.0 answers `mcpServerStatus/list`, so `Feature::Mcp` and
`Feature::McpResources` are advertised there. One answer carries each
server's state and the resources and URI templates it exposes. The states map
without renaming their meaning: a connected server is connected, a starting or
not yet started one is pending, a configured but disabled one is disabled, and
a failed one keeps Codex's own failure text when it reports any. A server that
says it is not logged in, or whose runtime state is authentication required,
is `NeedsAuth` with that text, even when a stale state says connected. A state
word this build does not know is unknown, never connected.

`McpResourceCatalog` comes from the same answer: addressable resources and URI
templates stay apart, each tagged with its server. An empty list is a real
answer, no servers configured, and reads as an empty catalog. A release without
the method refuses both reads instead of returning that empty value.

`mcpServer/resource/read` also exists in the pinned schema, but it returns the
contents of one resource, which has no neutral slot, so this adapter does not
read it. No login, refresh or reconfiguration is offered either:
`mcpServer/oauth/login`, `mcpServer/oauthLogin/completed` and the startup
status notification are outside this contract, and a server needing
authentication is reported, never authenticated.

Only the 0.168.0 profile declares the method in committed evidence. The 0.173
and 0.179 comparisons followed the requests the adapter already sent, so they
record nothing about MCP either way, and those profiles refuse it rather than
guess. An unverified release is not probed for it yet.

## Not offered

This adapter does not map agents, server commands, shell, staged rewind,
background jobs, MCP mutation or connection, read receipts, side questions
or location forms. Some of these exist in Codex's protocol, for example
shell as `thread/shellCommand` and `command/exec`; they are simply not wired
here. Commands that need one are refused and keep the draft.

Moving a session to another project directory is refused too. Codex has no
move route, so the `SessionEditing` feature covers only renaming, archiving
and unarchiving, and deleting a thread.

## Input and models

A typed `@` reference stays as the person wrote it. A reference without a text
span is appended as a quoted path, decoded from its `file:` URI, for Codex to
read under its own sandbox. Inline images are sent as images; other inline data
is refused. Codex, not Sandcat, refuses an image a model cannot take.

A chosen model and effort apply from the next turn. A running turn keeps its
own; Sandcat never substitutes another model.

A fresh session reports its effective model even when none was requested: the
`thread/start` reply fills the daemon's default, and the adapter stores it under
the catalog's provider id, `codex`. The reply's own `modelProvider` names the
daemon's underlying provider (`litellm` on this machine), not the harness
identity consumers match catalog entries by.

## Transfer, logs and statistics

Codex has no server export, import, session log or statistics method. The
adapter advertises `Feature::SessionExport` only because a client-side export
is still possible: it pages neutral history and labels the document as a
client-side conversation export, never as a server transcript. Import, logs and
statistics report unsupported, and nothing is fabricated for them.
