# Shared-layer extraction boundary

This document names the crates that are intentionally frontend-independent. They
live in `core/`, apart from the renderers in `sandcat/`, so that they can move to
a separate repository **later**. Do not start that repository without being asked.
See the [repository layout](../../docs/REPOSITORY-LAYOUT.md).

The portable Rust crates follow the repository's
[Rust style guide](https://github.com/estyseesghosts/style-guides/blob/master/rust-style-guide.md)
and [Google's Rust style guide](https://google.github.io/styleguide/rust/).

## Frontend-independent layers

These crates must have **zero** GPUI, Silvestris or Makepad dependencies and must
not know about pixels, windows, focus or mouse behaviour:

- `identity` — qualified keys, epochs, binding revisions, targets.
- `protocol-v2` — wire DTOs, event decoding, error taxonomy.
- `transport` — HTTP/SSE/auth.
- `conversations` — canonical messages/parts and snapshot reconciliation.
- `projection` — semantic transcript items and change sets.
- `presentation` — portable transcript rows, stable presentation IDs, grouping,
  content revisions, expansion and the semantic `ListPlan`. It owns *how a client
  groups canonical items*, not *what items exist* (that is `projection`).
- `interactions` — qualified permissions/forms, answer validation, form editor.
- `runtime` — per-server serialized supervisor and immutable snapshots.
- `client-core` — portable application behaviour above the raw runtime. Extracted
  capabilities: the indexed session-family model (`SessionIndex`), the
  recoverable prompt-admission lifecycle (`AdmissionState`, `draft_disposition`,
  `plan_draft_transfer`), the Send/Queue/Steer decision
  (`ComposerAction`/`resolve_composer_action`), typed application notices
  (`Notice`/`NoticeKind`) and the diff reviewer's request identity and selection
  (`DiffReview`/`DiffTicket`/`DiffRange`), and `ActiveFamily`
  (`crates/client-core/src/active_family.rs`), added after this audit's baseline.
  Named-command draft origins (`DraftActionOrigin`, `command_draft_disposition`)
  and session-navigation eligibility (`NavigationIntent`, `navigation_eligible`)
  were added by the cleanup-3 pass. The same pass added qualified
  `SessionSelection`, `ready_action_target`/`ActionBlocker`, per-action prompt
  settlement (`AdmissionState` action ids) and `action_scope`/
  `background_settlement`. See `docs/client-core-api.md` for the capability map.
  Queue selection resolution (`resolve_selected_item`) never retargets a vanished
  authoritative row.
  Admission is generic over the
  frontend's draft type, so attachment and text models stay with the renderer
  while the admission, queue ordering, session-transfer and delivery rules stay
  shared. Both desktop and the Android harness consume these capabilities.
- `storage-redb`, `secrets`, `diagnostics`, `design-tokens` — shared
  infrastructure that is renderer-agnostic by construction.
- `platform-api`, `profiles`, `transport` — the platform boundary. Profiles
  depend on the `SecretStore` trait, not a GUI or Windows adapter. Linux builds
  use a fail-closed secret store and no local-service discovery; manual
  endpoints remain available. See `docs/platform-support.md` for the matrix and
  the Linux build/test evidence.

## Renderer layers

- `sandcat/apps/desktop` — GPUI + Silvestris. Owns window composition, list state and
  scroll handles, and the desktop-only local-service lifecycle policy
  (`local_cli`, `local_ensure`, bootstrap). `SandcatApp` is a composition root:
  Changes (`changes.rs`), transcript search (`search.rs`), the queue disclosure
  (`queue.rs`), the Inspector (`inspector.rs`), the composer attachment strip
  (`attachments.rs`), pending interaction forms (`forms.rs`), launch/setup
  presentation (`connection_surface.rs`), the session tree (`sidebar.rs`), the
  transcript reader and body renderers (`transcript_surface.rs`), the one-sheet
  modal host (`sheets.rs`), the toolbar composition (`toolbar.rs`) and
  Preferences (`preferences.rs`) own their GPUI
  entities and renderer state; the shell decides visibility and dispatches
  typed requests.
  - The Inspector owns its tab, both tables, row selection, the disclosure set and
    the child-list request state.
  - The attachment strip owns the chips, the selected chip and the focus handle.
  - The form surface owns every `FormEditorState` mirror, the `TextField`
    entities and their subscriptions; `interactions` remains the source of truth
    for answers, so a replaced form cannot be settled by a stale reply.
  - The connection surface owns the launch phase, the decision state and the
    pairing fields; Windows service start/recovery policy stays in the shell.
  - The sidebar surface owns the source tree, its row accessories/help text,
    the node→target map, project-tone assignment and the sidebar preference;
    activation is reported back to the shell, which owns session opening.
  - The transcript surface owns the projection adapter, the virtual list and
    the reader facts (unread arrivals, the older-history page machine, the
    prompt anchor and the detail preference), plus the whole row renderer: row
    rhythm, the centered/width-capped frame, message bodies, the compact and
    detailed activity clusters, reasoning rows, shell/change cards, child rows
    and bounded diff/preview rendering. The shell supplies canonical items,
    admitted-pending rows and context-menu targets.
  - The sheet host (`sheets.rs`) owns the one open sheet, its modal session and
    its window, centralizes present/dismiss, and owns both the kind→surface
    match and the `SheetContent` implementation over the surfaces it paints.
  - The Preferences module owns the navigator, panes, server/keyboard tables,
    text fields, the `AddServerSheet` host and the seed record; the main window
    only supplies a seed and receives typed actions.
  - `context.rs` owns the captured `TranscriptContextTarget`/session targets and
    the single popup-menu entity, including the present/pop-down calls; the
    shell still composes each menu's entries from the current row.
  - The toolbar module owns item ordering, priorities and command IDs so the
    window and the interaction harness mount the same controls; `commands`
    derives descriptor state from a snapshot plus surface flags, owns the
    listener wiring and registration table via `register_all`, and republishes
    descriptors without discarding user rebindings.
- `sandcat/apps/android` — Makepad harness. Consumes the same shared semantics; this pass
  only proves it compiles against `presentation` and `client-core`, it is not a
  live client.

## Rules that keep the boundary real

- A renderer may depend on shared layers; a shared layer must never depend on a
  renderer.
- No renderer constructs `OpenCodeClient`; local-service probing lives in
  `profiles`, and Windows start/recovery policy stays in the desktop.
- No renderer infers domain state by matching HTTP status or error strings.
  `runtime` returns typed outcomes (`InteractionReplyOutcome`, `DiffOutcome`,
  `HistoryOutcome`, …).
- No renderer owns a server-derived cache that `runtime` also owns. The
  `(session, from, to) -> Vec<FileDiff>` diff cache lives in `runtime`
  (`diff_cache.rs`, bounded at 128 entries, cleared on session switch/delete and
  connection replacement); the desktop keeps only presentation state plus the
  portable `DiffReview` request identity.
- `client-core` is not a `pub use runtime::*;` facade. Each capability is moved
  only after desktop and the Android harness both consume it.

## Independent consumer arrangement

An external Rust program may depend directly on the shared packages by path
while this monorepo hosts them:

```toml
[dependencies]
client-core = { path = "../sandcat/core/crates/client-core" }
identity = { path = "../sandcat/core/crates/identity" }
runtime = { path = "../sandcat/core/crates/runtime" }
```

Each shared package uses Cargo's `workspace = true` package fields and
workspace dependency declarations. Cargo follows the package's owning
`core/Cargo.toml` to resolve those inherited values, but the external consumer
itself remains outside that workspace and does not acquire its members or the
Sandcat desktop application. The temporary consumer test in
`core/tools/core-consumer/tests/dependency_boundary.rs` checks this by creating
a separate manifest, resolving the three path dependencies, and exercising an
empty `ServerRegistry` lifecycle. A future `marg-rs` manifest should use the
published package arrangement chosen at extraction time; do not copy shared
crate source or depend on a renderer.

The resolved-graph gate checks both workspaces independently: portable package
transitive dependencies in `core/`, and desktop's terminal-renderer exclusion
in `sandcat/`. The portable CI job runs these checks and builds
`client-core`, `runtime`, `core-consumer` and `sandcat-cli` without selecting a
desktop package.
