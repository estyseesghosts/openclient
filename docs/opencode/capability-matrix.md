# OpenCode v2 capability matrix

Source inventory inspected on Windows, 2026-11-28. The audit baseline is Sandcat
`bcaaad0c4251e3c8368964aa686ecb181a863649` and Margarita
`fe212134632c198b65c69b723a318c6e42823b9b`; current code includes subsequent
cleanup-9 changes. The active OpenCode v2.6.5 schema is
[`openapi.json`](../../fixtures/opencode-v2/openapi.json), upstream commit
`224ee6e2b793f63aec5e52a31f3a96ae7349a738`, SHA-256
`b5b8e91eabc016033fc3b0f2af0117a833e4a12fa344f66005b13ff60ca8f52b`. The older
v2.3.0 bytes are retained at
[`openapi-v2.3.0.json`](../../fixtures/opencode-v2/openapi-v2.3.0.json)
(SHA-256 `6b6151fb1da1bf75cb9a60e0c242007cb5a8061f6ef26a690526fdf56a4bbd90`).
This inventory describes source evidence, not a claim that each path was run
in this audit. The [baseline](../../../sandcat/docs/marg-rs/parity-baseline.md)
records the initial limitations and issue list.

## v2.6.5 pin delta

The schema preserves all 201 v2.4.4 operation IDs with the same methods and
paths, and adds 16. Nothing this client calls was removed or renamed.

| Operation IDs added | Disposition |
| --- | --- |
| `experimental.session.contextUsage`, `experimental.session.contextRaw` | Not called yet. A measured context breakdown for one session. |
| `experimental.session.asset` | Not called. Lists files a session produced. |
| `experimental.automation.update`, `experimental.automation.run` | Not called. Automations are read and paused only. |
| `experimental.generate.speech`, `experimental.generate.transcription` | Excluded. Voice needs its own design. |
| `experimental.mcp.app.resource`, `experimental.mcp.app.call` | Excluded. MCP apps need an embedded web view. |
| `experimental.secret.list`, `experimental.secret.set`, `experimental.secret.remove` | Excluded. The operator manages secrets. |
| `experimental.machine.file.ticket`, `experimental.machine.file.read`, `experimental.machine.file.list`, `experimental.location.scratch` | Excluded. The operator manages machines. |

Four new events are known and ignored: `session.asset.added`,
`session.asset.updated`, `session.asset.removed` and `env_secret.updated`.
`session.tool.durable`, handled since before this pin, now has a schema, so a
payload without a session ID is a decode error.

Other changes add optional fields: `progress` on every job, `persistent` on
shell jobs, `data` on a running tool, and `credentialID` on assistant messages
and completed compactions. The client ignores them today. `server.connect` and
`server.pair` declare `403`, and `session.permission.create` declares `409`.

A server newer than 2.6.5 still works. It gets no per-operation version
evidence until its schema is pinned.

## v2.4.4 pin delta

The schema preserves all 195 v2.4.3 operation IDs and adds 6.

| Operation IDs added | Disposition |
| --- | --- |
| `experimental.blob.content`, `experimental.blob.create`, `experimental.blob.list`, `experimental.blob.remove`, `experimental.blob.update` | Excluded. The shared repair keeps existing attachment workflows. |
| `experimental.machine.update` | Excluded. The shared client leaves machine lifecycle to the operator. |

The existing `experimental.blob.get` route renames its path parameter from
`id` to `blobID` and updates its schema. `session.prompt`,
`session.command`, and `experimental.generate.video.create` changed their
descriptions. `experimental.session.skill` and `session.shell` declare
`409 Conflict`, and `shell.create` declares `503 Service Unavailable`.
The deterministic protocol test checks every locally declared route's
method, path and operation ID against both snapshots. Live v2.4.4 behavior
remains unverified.

## v2.4.3 pin delta (2026-11-30)

This inventory was written against the v2.3.0 pin. The exact v2.4.3 bytes
(upstream `4e517ca4987fd57daffef1b47dd16c31c165b114`, 1001266 bytes, SHA-256
`bc555d388c3f484b42544a012652fdd915fba1b00309881570ae176f09b1e6da`) are
retained at [`openapi-v2.4.3.json`](../../fixtures/opencode-v2/openapi-v2.4.3.json).
The machine-readable comparison is
[`schema-delta-v2.3.0-to-v2.4.3.json`](../../fixtures/opencode-v2/schema-delta-v2.3.0-to-v2.4.3.json);
the disposition of every change is in
[`contract-changes.md`](../../../docs/opencode-2.4.3/contract-changes.md).
All 173 existing operation IDs remain; 22 are added and 23 have additive-only
contract changes. No called route, success status or required field changed.

Several rows below are stale and are corrected here rather than silently
rewritten:

| Row | Correction | Status after correction |
|---|---|---|
| Authentication, pairing | `OpenCodeClient::redeem_pairing_code` exists (`crates/transport/src/client.rs`) and `profiles::pair` calls it (`crates/profiles/src/pairing.rs`) | **Reduced:** the transport and the profile pairing path exist; `server.pair` has no transport, and no frontend adopts a one-use code flow. |
| Location | `OpenCodeClient::location` exists (`crates/transport/src/client.rs`), and `runtime::supervisor::location_catalogs` has per-location `Slot` / `Entry`, eviction and stale-on-failure | **Reduced:** the transport and cache exist; a runtime caller and a portable selector are unproven. |
| Continue/open | `ServerHandle::subscribe_session` and `supervisor::session_view::lease` exist | **Active/Reduced:** keyed reader infrastructure exists; independent reader scenarios remain to prove. |
| Shell output / remove | `OpenCodeClient::remove_shell`, `ServerHandle::remove_shell` and `supervisor::shells::remove_shell` exist | **Active:** kills a running command. `shell.list` and `shell.get` have transport (`list_shells`, `get_shell`), adapter reads (`JobBackend::list_shells`, `JobBackend::shell`) under `Feature::ShellInventory`, and runtime callers (`ServerHandle::list_shells`, `ServerHandle::read_shell`); `shell.create` is unexposed. |
| Jobs | `supervisor::shell.rs` calls `OpenCodeClient::list_jobs` | **Active/Reduced:** runtime caller exists; late registration remains open. `experimental.job.cancel` is wire, runtime and portable (`cancel_job`, `prepare_job_cancel`); only the desktop action awaits approval. |
| Mark viewed | `OpenCodeClient::mark_viewed`, `ServerHandle::mark_viewed` | **Active:** receipts name one observed idle transition; new idle state is never marked by an older view. |

New v2.4.3 routes needed by the remaining tasks are declared in the pin, and
their local state is per-operation. `experimental.job.cancel` is wire, runtime
and portable (`cancel_job`, `prepare_job_cancel`);
`experimental.automation.*` has typed transport read and transition wrappers;
`fs.list`, `fs.read`, `reference.list`, `shell.list`, `shell.get`,
`permission.request.list` and `worktree.list` have transport methods. What is
still open: no runtime caller for `fs.list`, `fs.read`, references,
shell list/get, the worktree inventory, location permissions or MCP resource
metadata (the file, shell and worktree reads have adapter methods, but nothing
in the runtime calls them).
`reference.list` stays transport-only: `fs.find` is the canonical
reference source for composer suggestions (OC-P1-8).
`worktree.create`, `worktree.refresh` and `worktree.remove` have no transport;
`shell.create` is unexposed. Presence in the schema is not support, and a
transport method is not an adapter or UI feature. Deferred families (push,
machine, space, browser tunnel, feature flags) are documented in the
ledger and are not planned calls. Skill files are no longer deferred: the
bounded byte read is implemented, and the pinned schema has no
enable/disable, install/remove or reload route for skills.

### Declared v2.4.3 discovery routes

Each row separates wire, runtime, portable core, desktop, test and live status.
None claims a live result.

| Workflow / operation | Wire | Runtime | client-core | Desktop | Test | Live | Status |
|---|---|---|---|---|---|---|---|
| Transient `/btw`; `session.generate` | Typed `GenerateResponse` + `generate` | `SideQuestion` with generation-aware settlement | `prepare_side_question`, `parse_side_question` | Pending approval | T, R, C, P | Unverified | **Portable complete**; no admitted turn |
| Provider availability; `provider.get` | `ProviderInfo`, safe fields only | — | — | Pending approval | T, P | Unverified | **Wire only**; activation is authoritative, never inferred from a model string |
| Integrations; `integration.list/get` | `IntegrationSummary`, no connections | — | — | Pending approval | T, P | Unverified | **Wire only**; opaque details are not retained |
| Usage limits; `experimental.usage.limits` | `UsageLimits`, null-preserving, unknown fields kept | `UsageReport` with the location | — | Pending approval | T, R, P | Unverified | **Wire + adapter:** Go/Console only, not general provider quota; absent is not zero |
| MCP resources; `mcp.resource.catalog` | `McpResourceCatalog`, templates separate | — | — | Pending approval | T, P | Unverified | **Wire only**; metadata, no invocation |
| Skills; `skill.list`, `experimental.skill.file`, `experimental.session.skill` | `SkillSummary` without body or path, and enabled, scope and extra stay unset; bounded skill file bytes; activation request | `skill_file`, `activate_skill` (adapter) | — | Pending approval | T, A, P | Unverified | **Wire + adapter:** the list drops the SKILL.md body and local path, and reports no enabled state, scope or extra fields; `experimental.skill.file` reads one bounded file as raw bytes; `experimental.session.skill` appends a skill message and is a mutation, never auto-retried. `skill.updated` is `CatalogChangeKind::Skills`, and the runtime re-reads the catalog for every cached location, coalescing a burst into one follow-up read. No enable/disable, install/remove or skill-specific reload route exists in the pinned schema |
| Agent identity; `agent.get` | `AgentInfo` | — | — | Pending approval | T | Unverified | **Wire only**; existing model/agent precedence unchanged |
| Shell rediscovery; `shell.list`, `shell.get` | `ShellInfo` + location envelope | `JobBackend::list_shells`, `JobBackend::shell` (adapter) | `list_shells`, `read_shell` | Pending approval | T | Unverified | **Wire + adapter + runtime:** `Feature::ShellInventory` is separate from shell execution; final status and exit survive the read, no terminal emulation. An empty list is a location with no shells, not a refusal |
| Job cancel; `experimental.job.cancel` | typed `204` wrapper, `JobCancelOutcome` | `cancel_job` | `cancel_job`, `prepare_job_cancel` | Pending approval | T, R, C, P | Unverified | **Wire + runtime + portable:** a captured target selects the owning session; accepted/no-op/unknown/stale are distinct and never auto-retried; distinct from shell remove and session interrupt. Desktop action remains pending approval. |

## How to read the inventory

The operation IDs are from the pinned schema, including explicitly marked
experimental operations. DTO names refer to `protocol-v2` unless otherwise
qualified. Transport names refer to `OpenCodeClient`; runtime names refer to
`ServerHandle` unless otherwise qualified. Client names refer to
`ClientCoordinator` unless another module is named. A dash means no path was
identified at that layer; it is not evidence that upstream lacks the feature.
`Active` means the existing selected-session path is required, `Reduced`
names an incomplete or narrower behavior, and `Missing` means that layer is not
implemented. **Unsupported upstream** is reserved for an absence established in
the pinned contract; a missing local implementation is not enough to use that
label. No such blanket claim is made for the grouped rows below. Session identity
and operation authority remain distinct.

The abbreviated fixture column identifies **existing source tests**, not a
new test run or complete proof of every behavior in a grouped row:

- **T**: [`transport/tests/fake_server.rs`](../../crates/transport/tests/fake_server.rs)
  and [`protocol-v2` tests](../../crates/protocol-v2/src/lib.rs).
- **R**: [`runtime/tests/supervisor.rs`](../../crates/runtime/tests/supervisor.rs)
  and [`runtime/tests/catalog.rs`](../../crates/runtime/tests/catalog.rs).
- **C**: [`core-consumer` scenarios](../../tools/core-consumer/src/scenarios/)
  and [`core-consumer` tests](../../tools/core-consumer/tests/).
- **P**: unit tests in the named portable module. **None**: no specific fixture
  established by this inventory. All T/R/C/P entries are **fake or local only**.

**L** denotes the separately recorded [disposable v2.3.0 run](../../../sandcat/docs/cleanup-7-verification.md#disposable-opencode-v230-run):
Windows `opencode.exe` SHA-256 `38153a142354634c82b5cfe6c00b19df15a71e6cf8c17ef5f5c1a4cc684a6917`,
isolated loopback service and XDG roots, local mock provider, opt-in
`core-consumer/tests/opencode_v23.rs`. The record names create, prompt/turn,
rename, shell and delete. It does not establish live coverage for other routes
or production models. **Unverified** in the live column includes tests that
return early when their opt-in environment is absent.

Margarita labels below refer to its
[characterization inventory](https://github.com/estyseesghosts/margarita/blob/fe212134632c198b65c69b723a318c6e42823b9b/docs/29-characterization-inventory.md)
and identify an exercised behavior family, not wire or live equivalence. A dash
there means the specific behavior has not been verified from that inventory.
The principal source maps are [`client.rs`](../../crates/transport/src/client.rs),
[`handle.rs`](../../crates/runtime/src/supervisor/handle.rs),
[`commands.rs`](../../crates/runtime/src/commands.rs),
[`coordinator.rs`](../../crates/client-core/src/coordinator.rs), and
[`session_operations.rs`](../../crates/client-core/src/coordinator/session_operations.rs).

## Server, locations and sessions

| Capability; upstream operation / event | DTO | Transport | Runtime | client-core | Sandcat use | Margarita behavior | Fixture | Live | Status / unsupported reason |
|---|---|---|---|---|---|---|---|---|---|
| Discovery, version, info; `server.info` | `ServerInfo` | `info` | connect and `ServerSnapshot` status/version | `ServerSet`, overview | setup and connection status | bootstrap | T, R | Unverified here | Discovery uses a local service record or explicit profile; v2 compatibility is probed. |
| Authentication, pairing; `server.pair`, `server.connect` | profile/secret types | `redeem_pairing_code`; no `server.pair` method | connection replacement | server attachment | manual profile setup | manual pairing tests | P | Unverified | **Reduced:** `profiles::pair` redeems a one-use link through `server.connect`; `server.pair` has no transport and no frontend adopts the code flow. |
| Location; `location.get`, `location.reload` | `LocationPublicInfo` with server-owned project identity | `location`, `reload_location` | `ReloadService` | Pending approval | grouped projects | bootstrap | T, P | Unverified | **Reduced:** a validated path is never used to invent project identity, and a runtime caller and a portable selector are unproven. `location.reload` is implemented as the service reload, which is not a reconnect; restart is refused because the server is external. See [service lifecycle](../service-lifecycle.md). |
| Projects; `project.list`, `project.update` | `ProjectInfo` | — | session-derived locations (fallback) | overview grouping | project sidebar | session index | T, C | Unverified | **Wire + fallback:** authoritative list exists in transport; `project.update` is not implemented. |
| Session listing/paging; `session.list` | `SessionsPage`, `SessionInfo` | `list_sessions` | catalog, cursor paging, resources | overview and `SessionIndex` | sidebar | paged session index | T, R, C | Unverified | Catalog metadata is separate from leased detail. |
| Create; `session.create` | `SessionInfo`, `NewSession` | `create_session` | `create_session_at` | `prepare_create_session` | new session | creation/admission | R, C | L | Creates at captured location. |
| Continue/open; `session.get`, `session.message.list` | `SessionInfo`, `MessagePage` | `get_session`, `list_messages` | `OpenSession`, `subscribe_session` | selection | restore/open transcript | transcript repository | R, C | Unverified | **Reduced:** keyed detail is available; the desktop selected-detail subscription is being migrated and is not yet verified. Other overview resources still include active-session-only state. |
| Foreground drains; `session.active` | `ActiveSessions`, `SessionActiveKind` | `active_sessions` | — | Pending approval | activity from session summaries/events | worker status | T, P | Unverified | **Wire only:** a missing ID means idle at that snapshot; unknown states are never running. Runtime reconciliation and bounded refresh remain open. |
| Fork; `session.fork` | `SessionInfo`, `ForkChoice` | `fork_session` | `fork_session` | `prepare_session_mutation`, `fork_choice`, `select_boundary` | Pending approval | — | R, C, P | Unverified | **Portable decision:** a `Before` fork carries the exact canonical message boundary and is refused without one; synthetic/empty/out-of-range boundaries are rejected. Runtime settlement and desktop picker remain open. |
| Move; `session.move` | typed directory and delivery request | `move_session` | `move_session`, `ServerCommand::MoveSession` | `prepare_session_mutation`, `SessionMutation::Move` | — | — | T, R, C | Unverified | **Portable runtime:** an idle session moves immediately while a working or unknown one queues the move for a step boundary; a stale target is refused before dispatch and an uncertain move is never retried. No frontend command yet, and no local-only relocation. |
| Rename/archive; `session.update` | update request, empty response | `update_session` | `rename_session`, `archive_session` | `prepare_session_mutation` | session menu | session control | R, C | L for rename | Archive live behavior unverified. |
| Delete; `session.remove` | empty response | `delete_session` | `delete_session` | `prepare_session_mutation` | confirmation/menu | session control | R, C | L | Delete is scoped to captured session. |
| Mark viewed; `session.view` | empty response, `SessionSummary::idle_ms` | `mark_viewed`, `ServerCommand::MarkViewed` | `ViewCandidate`, `view_eligibility`, `PreparedMarkView`, `prepare_mark_view` | Pending approval | status indicators | — | T, R, C, P | Unverified | **Wire + runtime + portable:** a receipt names the observed idle transition and settles once; already-viewed and never-idle candidates are refused locally; stale connection settles as stale. Desktop indicator consumption remains pending approval. |

## Conversation and interactions

| Capability; upstream operation / event | DTO | Transport | Runtime | client-core | Sandcat use | Margarita behavior | Fixture | Live | Status / unsupported reason |
|---|---|---|---|---|---|---|---|---|---|
| Prompt; `session.prompt`, `session.inbox.delivered` | `InboxUser`, prompt types | `send_prompt` | `submit_prompt` | `prepare_prompt` | composer | admission and drafts | T, R, C | L | Lost acknowledgement remains unknown; target-specific follow-up work is open. |
| One-shot generation / `/btw`; `session.generate` | `GenerateResponse`, `GeneratedText` | `generate` | `ServerCommand::SideQuestion`, `SideQuestionOutcome` with generation-aware settlement | `prepare_side_question`, `PreparedSideQuestion`, `parse_side_question` | **Pending approval:** local `/btw` command and a small modeless result panel are not shipped | — | T, R, C, P | Unverified | **Portable complete:** transient answer, typed usage/cost and no admitted turn are covered by wire, actor and renderer-free consumer tests. Desktop presentation and the slash-command registration await the narrowly scoped UI approval required by `AGENTS.md`; no result is persisted into conversation storage. |
| Queue/steer; `session.inbox.list`, `session.inbox.update`, `session.inbox.cancel` | `InboxUser` | `list_inbox`, `update_inbox_delivery`, `cancel_inbox` | `load_inbox`, `update_inbox_delivery`, `cancel_inbox` | `prepare_queue_mutation` | queue panel | admission | T, R, C | Unverified | **Reduced:** reconciliation still has selected-session dependencies. |
| Interrupt; `session.interrupt` | bool | `interrupt` | `ServerCommand::Interrupt`, `interrupt_child` | `prepare_interrupt` | stop and child actions | session control | T, R | Unverified | Target is qualified. |
| Server command; `command.list`, `session.command` | `CommandInfo` | `list_commands`, `run_command` | command catalog, `run_command` | `prepare_named_command`, `composer_intent` | command picker | composer | R, C | Unverified | **Reduced:** catalog is currently one location slot. |
| History pages; `session.message.list` | `MessagePage` | `list_messages` | `load_older`, `subscribe_session` | selection | transcript and paging | transcript pagination/cache | T, R, C | Unverified | Keyed resident reads exist; independent desktop readers remain open. |
| Message/get and inspection; `session.message.get` | `Message` | `get_message` | `inspect_item` | inspection helpers | inspector | inspection | T, R | Unverified | **Active:** inspection availability still follows selected detail. |
| Session permissions; `session.permission.list`, `session.permission.reply` | `PermissionRequest`, `PermissionReply` | `list_permissions`, `reply_permission` | interaction snapshot, `reply_permission` | `prepare_permission_reply` | waiting/permission controls | forms and descendant verification | T, R, C | Unverified | **Reduced:** list reconciliation and verified unknown ancestry remain open. |
| Location permissions; `permission.request.list` | `LocationEnvelope<PermissionRequest>` | `list_location_permissions` | — | — | — | forms and descendant verification | T | Unverified | **Wire only:** discovery never grants or answers a request; generation-aware reconciler remains open. |
| Session forms; `session.form.list`, `session.form.reply`, `session.form.cancel` | `FormInfo`, `FormAnswer` | `list_forms`, `reply_form`, `cancel_form` | `reply_form`, `cancel_form` | `prepare_form_reply`, `prepare_form_cancel` | form panel | form routing | T, R, C | Unverified | Cancel is implemented through these layers; independent B refresh remains to prove. |
| One form; `session.form.get` | `FormInfo` | `get_form` | `form_get` | — | Pending approval | form routing | T | Unverified | **Wire + adapter + runtime read:** addressed by session and form identity through `Feature::FormGet`; read-only, never answers the form, and the detail's `state` is not projected. |
| Location forms; `form.list`, `session.form.reply`, `session.form.cancel` | `FormInfo`, `FormAnswer` | `list_location_forms`, `reply_location_form`, `cancel_location_form` | location form snapshot and methods | location form prepare methods | location form panel | form routing | C, P | Unverified | Location and epoch are captured; real elicitation plugin untested. |
| Create form or permission; `session.form.create`, `session.permission.create`, `session.permission.get` | — | — | — | — | — | — | None | Unverified | **Missing:** list/reply support does not imply these routes. |
| Children; `session.list` parent filter, `session.interrupt` | `SessionInfo` | `list_sessions`, `interrupt` | `list_children`, `interrupt_child` | `SessionIndex` | child session navigation | worker status | R | Unverified | **Reduced:** bounded verification of unknown ancestry is absent. |

## Catalogs, files and derived session data

| Capability; upstream operation / event | DTO | Transport | Runtime | client-core | Sandcat use | Margarita behavior | Fixture | Live | Status / unsupported reason |
|---|---|---|---|---|---|---|---|---|---|
| Model/variant; `model.list`, `session.switchModel` | `ModelInfo` | `list_models`, `switch_model` | catalog, `switch_model` | `prepare_switch_model`, `session_choice` | model/effort sheet | model selection | T, R, C | Unverified | **Reduced:** catalogs are not independently cached per location. |
| Default model; `model.default` | `ModelInfo` | `default_model` | `default_model` | `session_choice` | defaults flow | model resolution | C | Unverified | Precedence is documented in `client_core::model_choice`: explicit, project pin, application pin, server default; recents never become defaults. Pins and recents merge across processes; creation checks the model against the created location's catalog. |
| Agents; `agent.list`, `session.switchAgent` | `AgentInfo` | `list_agents`, `switch_agent`, `agent` | catalog, `switch_agent` | `prepare_switch_agent` | agent picker | agent catalog | T, R | Unverified | **Reduced:** catalog is a single location slot. `agent.get` has transport (`agent`) but no adapter, runtime or client-core caller. |
| Providers; `provider.list`, `provider.get` | `ProviderInfo` | `provider` (get only) | — | — | provider ID from model | model selection | None | Unverified | **Wire only (get):** `provider.get` has transport; `provider.list` has no transport, adapter or neutral caller. |
| Worktrees; `worktree.list/create/refresh/remove` | `WorktreeDirectory` on the wire, `Worktree` neutral for the saved inventory | `list_worktrees` (list only) | — | Pending approval | — | — | T, P | Unverified | **Wire + adapter read (list):** bare-array response, project-scoped, exposed as `Feature::Worktrees`; no runtime caller or UI. Create/refresh/remove and non-force removal confirmation are not implemented. |
| File search/read; `fs.find`, `fs.list`, `fs.read` | `FsEntry`, `FileBytes` | `find_files`, `list_files`, `read_file` | `find_files`, `list_files`, `read_file` | mention parser | server file search | project files | T, C | Unverified | **Wire + reduced:** list and bounded byte read are exposed at runtime under `Feature::FileList` and `Feature::FileRead`, with explicit remote paths and a byte budget; a harness that declines reports its reason, and an empty listing stays distinct from a refusal. Cancellation and range reads remain open. `fs.find` is the canonical composer reference source (OC-P1-8); `reference.list` stays transport-only and adds no second neutral API. |
| Mentions/attachments; `session.prompt` | prompt file/agent types | `send_prompt` | `submit_prompt` | `mention`, composer intent | composer | paste/completion, project files | T, P | Unverified | **Reduced:** no separate upload endpoint identified; mention/attachment policies remain partly desktop-owned. |
| Diff; `session.diff` | `FileDiff` | `session_diff` | `session_diff`, diff cache | `diff_review` | changes reviewer | diff/inspection | T, R | Unverified | **Active:** inspection and current view integration still require migration. |
| Revert; `session.revert.stage`, `session.revert.clear`, `session.revert.commit` | revert types | `revert_stage`, `revert_clear`, `revert_commit` | `revert` | `prepare_rewind`, `prepare_history_revert`, `prepare_revert_stage/clear/commit` | rewind/revert | rewind/revert | R, C | Unverified | **Advertised, two capabilities kept apart:** conversation revert is `Feature::HistoryRevert` through `revert_history` (stage with `files: false`, then commit; a definite commit refusal clears the stage). Staged file rewind stays `Feature::Rewind` and its `RewindModel::StagedFiles`. Real dirty-worktree path was not exercised. |
| Undo/redo; undo boundary + `session.revert.clear` | `UndoPlan`, `redo_clears` | existing revert wrappers | existing revert state | `undo_plan`, `redo_clears` | Pending approval | — | P, C | Unverified | **Portable decision:** queued take-back is local and file-free; a delivered prompt requires interrupt and authoritative settlement before staging. Redo clears staging and never replays text. |
| Compact; `session.compact` | compaction types | `compact`, `pending_compactions` | `compact`, compaction state | `prepare_compaction` | compact command | goals/plans | R, C | Unverified | Real-provider completion untested. |
| Goal; `rpc.call` | `GoalState` | `get_goal` | goal snapshot | `goal_plan` | goal/plan display | native goals/plans | C, P | Unverified | **Reduced:** native goal is read; local plans are separate from server mutation. |
| Instructions; `experimental.session.instructions.entry.list`, `.put`, `.remove` | — | — | — | — | — | — | None | Unverified | **Missing:** experimental pinned routes not implemented. |
| Usage/context; `session.context` | `Message` context array | `session_context` | `SessionViewSnapshot::usage` | `usage_snapshot(overview, detail)` | usage display | usage selector | T, P, C | Unverified | **Wire only (OC-P1-8):** the context array is never copied into canonical transcript history, and it carries no caller model. Authoritative context usage is not inferred by summing it; the derived selector reads the usage snapshot, not this array. |
| MCP status; `mcp.list`, `mcp.resource.catalog` | `McpServerInfo`, `McpResourceCatalog` | `list_mcp_servers`, `mcp_resource_catalog` | MCP catalog | — | tool attribution | — | T, P | Unverified | **Wire + reduced:** resource metadata is read-only and templates stay separate; no location cache slots or invocation yet. |
| MCP mutation; `experimental.mcp.add`, `experimental.mcp.remove` | `McpConfig` request, empty response | `add_mcp_server`, `remove_mcp_server` | — | Pending approval | server runtime set | — | T | Unverified | **Wire + adapter:** add replaces a server with the same name, so there is no separate update route. A remote configuration requiring OAuth is refused before any request; provider authentication and credentialing stay untouched. An absent `oauth` field is not a promise: a server that asks later reports `NeedsAuth` and is not mutated. |
| MCP lifecycle; `experimental.mcp.connect`, `experimental.mcp.disconnect` | empty `204` response | `connect_mcp_server`, `disconnect_mcp_server` | — | Pending approval | server runtime set | — | T | Unverified | **Wire + adapter:** `Feature::McpConnection`; connect overrides a disabled configuration until restart and disconnect removes the tools until reconnect. Connect reads `mcp.list` first and refuses a server reporting `NeedsAuth`; it never authenticates. The client-hosted MCP WebSocket and its ticket route are excluded: one is credential issuance, the other needs a WebSocket transport. |
| Local transcript export; `session.message.list` | `Message` | `list_messages` | `export_session` | — | transcript export | — | R | Unverified | **Reduced:** pages canonical messages to a local Markdown or JSON file; it is not server export. |
| Server export; `experimental.session.export` | `SessionTransferData`, raw summary and message rows | `export_session` | — | Pending approval | server export | — | T, P | Unverified | **Wire + adapter:** `Feature::SessionExport`; the document is preserved so it can be imported again. Sanitized export is an explicit request, never implied. No runtime caller or UI. |
| Import; `experimental.session.import` | `SessionImportRequest`, location omitted when absent | `import_session` | `import_session`, `import_session_document` | Pending approval | import a server export | — | T, P | Unverified | **Wire + adapter + runtime:** `Feature::SessionImport`; only a server export is accepted, and a client-side document is refused with an invalid request rather than coerced. `import_session_document` reads a stored server export from a path or text, parses it in the runtime, and imports it without exposing the wire type. The mutation is sent at most once and a lost acknowledgement is `Unknown`. No UI. |
| Session log; `experimental.session.log` | `SessionLogItem` over SSE | `session_log` | `session_log` | Pending approval | durable log read | — | T, P | Unverified | **Wire + adapter + runtime:** `Feature::SessionLog`; `after` is an exclusive sequence and the runtime mode is explicit, `SessionLogMode::Snapshot` or `SessionLogMode::Follow`. The runtime returns a pulled source, so a slow reader cannot block the socket. The stored log ending is a clean end, not an error. No UI. |
| Session statistics; `experimental.session.stats` | `SessionStatsInfo`, top-level unknown fields kept | `session_stats` | `session_stats` | Pending approval | activity, usage and tool reliability | — | T, P | Unverified | **Wire + adapter + runtime:** `Feature::SessionStats`; an all-zero range is a real answer, distinct from unsupported. An omitted per-tool median stays `None`, never zero. No UI. |
| Client-side export fallback; `session.message.list` | `ExportRecord` (entry or diagnostic) | `list_messages` | `export_from_conversation` | Pending approval | transcript export | — | R, P | Unverified | **Reduced:** used only where a harness has no server export. Codex and Amaretto label the document as a client-side conversation export; import, logs and stats stay unsupported there. |

## Jobs, shell and stream

| Capability; upstream operation / event | DTO | Transport | Runtime | client-core | Sandcat use | Margarita behavior | Fixture | Live | Status / unsupported reason |
|---|---|---|---|---|---|---|---|---|---|
| Jobs; `experimental.job.list` | `JobInfo` | `list_jobs` | `JobsState` | — | activity indicators | worker/shell job status | R, C | Unverified | **Active/Reduced:** observed-session lifecycle and late job registration remain open. |
| Automations; `experimental.automation.list/get/pause/resume/delete` | `AutomationSummary`, no instructions or output | full typed read + transition wrappers | — | Pending approval | — | — | T, P | Unverified | **Wire only:** pauses/resumes/deletes are explicit requests, return authoritative state, and retain no script, state or last output. Creation and execution remain deferred. |
| Run shell; `session.shell` | shell message types | `run_shell` | `run_shell` | `prepare_shell` | `!` command | shell job | R, C | L | Timed-out command does not prove whether background work continues. |
| Shell output; `shell.output` | `ShellOutput` | `shell_output` | `read_shell_output`, polling | — | shell row/inspector | shell job | T, R | Unverified | **Active/Reduced:** polling follows selected session; timeout currently projects as failure. `shell.remove` (`DELETE /api/shell/{id}`) is `remove_shell` in transport and `ServerHandle::remove_shell` (`ServerCommand::RemoveShell`) in runtime: it kills a running command, which then exits as `killed`. `shell.list` and `shell.get` have transport (`list_shells`, `get_shell`), adapter reads (`JobBackend::list_shells`, `JobBackend::shell`) under `Feature::ShellInventory`, and runtime callers (`ServerHandle::list_shells`, `ServerHandle::read_shell`); `shell.create` has no identified transport. |
| Background; `session.background` | empty response | `background_tools` | `background_tools` | command dispatch | background controls | worker/shell job | R | Unverified | Captured target exists; background confirmation needs job reconciliation. |
| Terminal service; `pty.list/create/get/update/remove/connect.token/connect` | — | — | — | — | — | PTY smoke is frontend evidence only | None | Unverified | **Missing:** pinned PTY routes need typed transport and portable control; no terminal UI is implied. |
| SSE/reconnect; `event.subscribe` and the event families listed below | `EventEnvelope`, `DecodedEvent` | `event_stream` | event pump, per-session routing and reconciliation | server snapshots | streaming | event admission/reconnect | T, R, C | Unverified | **Reduced:** independent consumer recovery and complete event coverage remain to prove. |

The pinned [`event.subscribe` type list](../../fixtures/opencode-v2/openapi.json)
contains these user-relevant names (braces expand literally to each suffix):

- Session metadata and execution: `session.created`, `session.moved`,
  `session.renamed`, `session.metadata.updated`, `session.permissions`,
  `session.viewed`, `session.archived`, `session.unarchived`, `session.deleted`,
  `session.forked`, `session.agent.selected`, `session.model.selected`,
  `session.status`, `session.idle`, `session.execution.{started,succeeded,failed,interrupted}`,
  `session.step.{started,first-token,streamed,ended,failed}` and
  `session.retry.scheduled`.
- Transcript and input: `session.text.{started,delta,ended}`,
  `session.reasoning.{started,delta,ended}`,
  `session.tool.input.{started,delta,ended}`,
  `session.tool.{called,progress,success,failed}` and
  `session.inbox.{enqueued,delivered,cancelled,delivery.changed}`.
- Interactions and derived state: `permission.{asked,replied}`,
  `form.{created,replied,cancelled}`, `session.usage.updated`,
  `session.compaction.{started,delta,ended,failed}`,
  `session.revert.{staged,cleared,committed}` and
  `session.instructions.updated`.
- Shell, catalogs and location: `session.shell.{started,ended}`,
  `shell.{created,exited,deleted}`, `model.updated`, `models-dev.refreshed`,
  `agent.updated`, `provider.updated`, `command.updated`, `project.updated`,
  `mcp.status.changed`, `mcp.resources.changed`, `filesystem.changed` and
  `location.shutdown`.

The v2.4.3 pin adds `experimental.job.updated`, `experimental.push.updated`,
`experimental.space.deleted`, `experimental.space.resync` and
`experimental.space.updated` to that union. Only `experimental.job.updated` is
consumed by planned work (Task 8); the remainder are deferred families.

This is a schema inventory, not a statement that every name has a typed handler.
[`EventEnvelope::decode`](../../crates/protocol-v2/src/event.rs) handles a subset
and retains unknown kinds; malformed known payloads fail decoding. In addition,
`server.connected` and the extension event `rpc.opencode.goal.changed` are
recognized in source; they are not listed in that pinned type filter. Runtime
routing and reconciliation for each event family must be verified separately.

## Maintenance and evidence rules

Each row names the scope of its evidence. `protocol-v2::operations` checks that
declared operations match the pinned schema; it does not prove that every
user-facing schema operation is declared. An implemented transport method does
not establish a portable or UI feature, and a passing fake does not establish a
live contract. Add operation-specific real evidence only with the binary version,
isolation setup, provider type and observed command/result. Preserve explicit
unknowns for plugin callbacks, real-provider compaction, dirty-worktree revert,
long context, and any route not covered by the recorded run.
