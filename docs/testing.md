# Test laboratory, fault injection and performance acceptance

> **Current tree (0.2.3):** the harness status section below is dated
> 2026-11-25; its references to openclient tests still resolve in this
> workspace, but counts have grown and the test suite has since gained
> supervisor module tests. The `apps/desktop` entries are not in this
> repository: they name tests of the Sandcat desktop application, which lives
> in the sandcat repository. The opt-in live gate
> is `SANDCAT_LIVE=1` (`crates/runtime/tests/live_service.rs`). Current test and
> build commands are in [user-guide.md](../../sandcat/sandcat/docs/user-guide.md).

**Extra document 2.** The application is correct only when (a) no action reaches the wrong server/session, (b) the transcript does not jump or corrupt output, (c) unsupported/offline state is honest, and (d) measured work remains bounded as history and servers scale. Sources: [Tokio testing](https://tokio.rs/tokio/topics/testing), [OpenCode v2 API](https://opencode.ai/docs/api), [Margarita performance harness](https://github.com/estyseesghosts/margarita/blob/main/docs/27-performance.md), [Makepad regression test example](https://github.com/makepad/makepad/tree/main/examples/portallist_hit), [Silvestris source-list tests](https://github.com/estyseesghosts/silvestris/blob/source-list-shell/docs/source-list.md).

## Harness status (2026-11-25)

The `apps/desktop/...` bullets below describe the Sandcat desktop application's
tests. That application lives in the sandcat repository; this openclient
workspace contains only `apps/cli`, so those files are not present here and
their tests run from the sandcat repository.

`tools/fake-server` implements independent loopback instances, optional Basic
auth, duplicate IDs across instances, sessions, message pages, prompt admission,
interrupts, permissions, forms and SSE broadcast. Session and message lists
honour `limit`, `order` and opaque offset cursors. Artificial request delays run
outside the state lock, and `POST /prompt` can commit and then drop the response
body to model a lost acknowledgement. Scripted list and event faults provide
chunked oversize bodies, false declared lengths, endless bodies and oversized
error bodies for transport limits. A `MessageGate` holds a message-page
response without holding the state lock, so a test can prove an SSE event is in
flight during the GET. Current integration coverage:

- `crates/transport/tests/fake_server.rs`: authenticated reads, unauthorized
  without secret leakage, `404` mapped to `Incompatible`, prompt/interrupt/
  permission/form dispatch, a prompt carrying a typed inline file attachment on
  the wire, inbox list/steer/cancel with a stale epoch refused before mutation,
  agent and model catalogs decoding variants and limits, selected-turn session
  diffs, `server.connected` and delta decoding, an SSE
  delta arriving while an artificially delayed HTTP request is still sleeping,
  and bounded reading for chunked oversize bodies, false declared lengths,
  indefinite streams, large error bodies and oversized subscription errors.
- `crates/protocol-v2/src/prompt.rs`: inline file attachments serialize the
  pinned `{uri, source:{type}, name}` shape and omit absent optional fields;
  URI sources carry their reference; the mention span is not `Copy` and is
  serialized only when present.
- `crates/protocol-v2/src/model.rs`: variant and token-limit fields decode for
  the effort picker, and missing `enabled` defaults to usable.
- `crates/protocol-v2/src/agent.rs`: the live agent shape decodes while
  request/permission rules stay uninterpreted; an unknown mode remains neither
  selectable nor mentionable.
- `crates/protocol-v2/src/diff.rs`: server counts, truncation and unknown file
  statuses decode without fabricating a patch.
- `crates/protocol-v2/src/command.rs`: named commands and optional descriptions
  decode for the picker.
- `crates/transport/src/error.rs`: diagnostics remove bearer/basic
  credentials, URL userinfo, key-value secrets, common token prefixes, JWTs and
  AWS key IDs; multiline values are flattened, text is bounded, and copied
  Display/Debug output stays redacted. Remote wire messages are replaced by a
  fixed category so prompts and secrets in server text are never copied.
- `crates/runtime/tests/supervisor.rs`: connect and snapshot, stale-target
  rejection before dispatch, single prompt admission, server failure after
  admission classified as unknown rather than rejected, foreign session
  commands that leave the open conversation untouched, a foreign initial
  session that is never opened, failed history refreshes that keep the last
  successful transcript, session switches that bind content to the new key,
  pending input removed after a successful authoritative refresh, a gated
  history response where an SSE delta that the page already contains is merged
  through the snapshot ticket instead of appended twice, an interrupt served
  while a history GET is held, a 502-message session that loads the newest page
  then prepends older pages without duplicates and reports `older_available`
  until the cursor is exhausted, 250 sessions discovered across
  a page cursor, an inspector request returning 10,000 characters for a tool
  whose inline row stays at the 4,096-character bound, a text delta that
  advances only the transcript revision while leaving session, interaction and
  connection revisions unchanged, streamed messages cached and matching the
  authoritative text after an authoritative reload, a failed cache commit
  retaining the changed message until recovery, streamed updates advancing
  one durable sequence that survives a restart, a queued prompt following
  the server inbox through steer and cancel, agent/model switches using
  server catalogs while a stale target is refused, child sessions loaded by
  parent filter, rename/fork/archive/delete reconciling against the server,
  named commands and background tools reaching their endpoints, and Markdown/
  JSON export completing atomically while a failed export leaves the previous
  file and no partial file.
- `crates/conversations/src/lib.rs`: event idempotence, authoritative end
  replacement, delayed snapshots, cross-session rejection, tool lifecycle, the
  per-message part budget for huge ordinals, and a bounded sparse-part gap.
- `crates/interactions/src`: reconciliation removes only requests missing from
  a successful authoritative list for one session, preserving identical IDs on
  another server, plus start/settle/reply state and form validation by declared
  type: strings, numbers, integers, booleans, multiselect option membership,
  optional values when supplied, and unknown kinds.
- `crates/runtime/tests/registry.rs`: three fake servers with the same upstream
  session id register on one storage writer and stream independently; their
  targets stay distinct; selecting one changes presentation without touching
  the others; stopping one server leaves the rest `Ready`; and a command for an
  older connection epoch is refused.
- `crates/platform-api/src`: capability fail-closed cases, registration schema
  and endpoint rejection, symlinked/oversized/insecure records, secret-reference
  validation, memory-store isolation, a live Windows Credential Manager round
  trip, and Windows ACL policy tests: a trusted owner with only current
  user/SYSTEM/Administrators entries, a foreign owner, a missing owner, broad
  read/write grants, unresolvable principals, creator-owner entries, deny
  entries, SDDL owner parsing, a real record whose file grants `Everyone`, and
  a directory that grants `Everyone` while the file itself is private.
- `profiles::pairing::tests` (cleanup-9 Task 20): a valid one-use code pairs
  and stores the redeemed token, not the code. A replayed code and an
  expired or unknown code are both `Unauthorized` and store nothing. A wrong
  password and a 1.x server are refused before anything is stored. Plain
  HTTP to a remote host and embedded credentials are refused before any
  request. Re-pairing keeps the `ServerId` and name, and duplicate names get
  a suffix. Two hosts go through pair, rename, unpair and reconnect. A failed
  profile write restores the previous credential.
- `platform_api::secret_service::tests` (Unix): a fake `secret-tool` checks
  the stdin-only secret path and isolation by reference. Further cases:
  - a missing tool or an unreachable bus fails `open()`;
  - a failure reported only on stderr with exit 0 is still a failure, which
    is the behaviour of the real Fedora 44 tool;
  - a write that does not persist is an error.

  The real-keyring test is opt-in (`SANDCAT_SECRET_SERVICE_TEST=1`).
- `crates/profiles/tests`: persisted binding and reconnect, replaced or unbound
  installation producing no local capability, missing-store failure, password
  rotation/removal, port-change binding retention, and the desktop flow through
  the real Windows credential store. Manual identity tests cover restart,
  endpoint/credential rotation, re-pairing, and identical upstream session IDs
  on two separately persisted manual servers.
- `crates/storage-redb/tests/worker.rs`: coalesced revisions, one commit per
  batch, stale session writes that leave the project index untouched, critical
  writes that flush queued cache first, shutdown preserving profiles, drafts
  and cached messages, drafts scoped by server and session across a restart,
  automatic byte-budget eviction that keeps drafts/profiles/sessions, an
  idle interval that trims an over-budget cache without new writes, a failed
  commit that retains every pending record and reports unhealthy, recovery on
  the next flush, a critical write that fails clearly while failures are
  injected, and a full command queue that refuses a cache write rather than
  reporting it enqueued; plus durable latest-revision lookup across reopen,
  out-of-order writes, and same-millisecond updates, and forgetting a server
  removes only its profile, sessions, messages, drafts, view state and both
  indexes with the other server and identical upstream IDs intact.
- `crates/runtime/tests/storage.rs`: a supervisor connects to the fake server,
  persists its session and loaded messages through the worker, stops, and the
  reopened database contains both.
- `crates/projection/src/viewport.rs`: following-tail streaming, reading
  history across appends, prepends, expansion above/at the anchor, multiple
  inline rows opening above the reader, anchor removal, bounded virtual ranges
  with spacers, resize, and independent per-session anchors in `ViewportStore`.
- `apps/desktop/src/renderer_tests.rs`: mounted-GPUI anchor traces for a real
  10,000-row `gpui::list`: initial scroll, streamed row replacement, append,
  50-row prepend (anchor index shifts by exactly 50), expansion above the
  reader, manual historical expansion with the exact intra-row offset,
  window resize, keyboard-inset height, and a 14→22 pt font change.
  These tests found that `ListState::splice(0..count, count)` resets the scroll
  anchor to row 0; desktop remeasurement uses `remeasure_items(0..count)`.
  IME composition at the renderer layer is still unverified.
- `crates/projection/src/search.rs`: six canonical-text search tests covering
  case-insensitive matching, transcript order, one hit per row when several
  fields match, child-label hits resolving to the owning group row, empty
  queries and absent text. The desktop strip renders `N of M` and navigates by
  stable row identity; ordinary drag-selection copy is still unverified.
- `apps/desktop/src/app.rs` transcript hierarchy tests: `Detailed` never opens
  a row, collapsed successful activity has no result preview, failed calls
  keep their diagnostic preview, running rows keep a stable height, and edit
  rows keep `+N −M`. Manual expansion is the only thing that reveals a
  successful result inline; the context menu's **Inspect** is the explicit
  fetch path. Queue previews stay single-line and bounded; an inbox revision
  republishes commands without rebuilding the transcript.
- `crates/projection/src/tools.rs`: todo input projects to typed items with
  mixed statuses, an empty list stays distinct from a missing one, an unknown
  status keeps its text, and a non-todo call never carries items.
- `crates/projection/src/projector.rs`: a revert boundary keeps the last
  completed todo list before it instead of the later list.
- `crates/runtime/src/supervisor/turn_work.rs`: a turn plan is exposed with
  its explanation and steps, a newer turn replaces it, and retention keeps the
  16 most recently updated sessions.
- `crates/projection/src/expansion.rs`: inline expansion toggles, independent
  rows, and clearing on session change.
- `crates/projection/src/preview.rs`: one character budget shared by plain
  text, JSON arguments and concatenated tool parts; the builder stops reading at
  the budget, keeps whole multibyte characters, escapes JSON strings itself, and
  never serializes a huge argument tree or shell output before truncating.
- `crates/projection/src/lib.rs`: the inline preview is bounded to
  `INLINE_PREVIEW_CHARS` and reports truncation, with an exact-length body
  staying untruncated; `inspect_item` returns the unbounded tool/shell text for
  the same qualified row identity, refuses another session, and leaves the
  inline row bounded; an incremental refresh rebuilds only the changed message,
  reports exactly one updated row, and keeps `Arc` references for untouched
  rows.
- `apps/desktop`: the collapsed preview stops at the first line, is bounded to
  its own limit, marks dropped characters, and stays empty for blank bodies;
  presentation work is gated by independent transcript, session, interaction
  and connection revisions so a delta does not rebuild the sidebar or commands.
- `silvestris::controls::text_area` (dependency tests): Shift+Enter inserts a
  line while Enter submits, the control grows with a second line, arbitrary
  spaces survive verbatim, Home/End stay on the current physical line, Up/Down
  cross lines, Backspace removes a line break, and a multiline draft restores
  exactly.
- `apps/desktop/src/theme.rs`: every Silvestris theme roundtrips through its
  persisted slug, unknown slugs are rejected, and slugs stay distinct.
- `apps/desktop/src/keymap.rs`: shortcut overrides roundtrip including unbound
  commands; malformed or empty preference JSON never panics.
- `crates/client-core/src/draft_recovery`: readers' drafts of A and B and of
  one session never clear each other; a delayed older write loses; a crash
  between admission and acknowledgement is offered for review, never resent;
  drafts survive a restart; typing or switching while recovery loads keeps the
  composer; a late external-editor result never lands in another
  conversation; only a matching prompt sent after the record settles it. The
  `core-consumer` scenario `a_headless_reader_recovers_drafts_like_the_desktop`
  runs the same policy with no renderer.
- `crates/client-core/src/model_choice`: pins are revisioned per server and
  project, a stale copy cannot bring back a cleared pin and an equal-revision
  clear wins; the same location on two servers is two scopes; recents from two
  processes merge without loss, stay bounded, and are offered only when the
  model and variant are still in the location's loaded catalog; records from
  earlier releases are read without being rewritten. `storage-redb` proves the
  read-modify-write is one transaction.
- `crates/runtime/tests/catalog.rs`: a new session's model must be offered,
  with its variant, by the created location's catalog; an unloaded catalog
  refuses creation instead of substituting another model.
- `crates/diagnostics`: settings export contains no credentials or raw
  identities, is deterministic for the same inputs, and redaction removes
  bearer/basic credentials, URL userinfo, deny-listed fields and terminal
  escapes while bounding huge text; panic reports fingerprint identifiers,
  never carry the raw message, and keep their fields allowlisted.
- `apps/desktop/src/composer.rs`: draft transfer across session changes, a
  definite rejection restoring the complete text/attachment/mention draft,
  unknown admission keeping the draft, ordered submission completion, a queued
  submission superseding the previous disposition, an in-flight draft surviving
  chip removal, local bytes becoming a `data:` URI only at the wire boundary,
  server references not being reencoded, mentions becoming agents not files, a
  steer delivery reaching the wire draft, a late panel read merging into its
  captured session's draft only, and a stopped supervisor clearing the queue
  with a notice.
- `apps/desktop/src/attachment.rs`: PNG content sniffing, an image extension
  with non-image bytes, a PNG renamed to JPG, empty files, exactly 20 MB versus
  20 MB + 1, complete versus truncated PDFs, Markdown/source/extensionless text,
  unknown binary rejection, and a sparse file over the limit rejected from
  metadata without reading it into memory.
- `apps/desktop/src/transcript.rs`: a session switch resetting rows, expansion
  and the inspector; appended and prepended splices; a streamed delta refreshing
  only the changed row; reorder/shrink resetting instead of guessing; unknown
  toggles doing nothing; and a late inspection not replacing a newer selection.
- `apps/desktop/src/bootstrap.rs`: the bootstrap value is `Send` for the hop from
  the background executor to the UI thread, a profile failure is returned as an
  explicit error before any runtime or storage is created, and the startup,
  failure and connecting presentations are worded distinctly.
- `apps/desktop/src/lifecycle.rs`: closing saves the final draft before storage
  shutdown, flushes queued cache, reports a failed draft/commit while still
  joining the writer, and leaves the database reopenable with acknowledged
  writes intact; closing with a completely full command queue still commits the
  acknowledged cache write plus the final draft, and closing while a batch is
  retrying a failed commit still persists that pending batch.
- `apps/desktop/src/ids.rs`: interaction identities are stable, include server
  and session, keep forms and permissions in separate namespaces, and cannot
  collide when upstream IDs contain `/`, `|` or `%`.
- `apps/desktop/src/commands.rs`: command IDs are unique and complete, every
  shortcut is non-empty and unique, installed bindings fire in the Sandcat
  window context and yield to both the `TextArea` and `TextField` through the
  registry's unified `SilvestrisText` exclusion, session navigation is gated
  on having a choice, and exactly one theme command is checked in its radio
  group.

Still missing from the harness: deterministic clock control for reconnect
backoff, streaming throttling, page reordering, a forced redb crash harness and
a multi-window/Android lifecycle driver. Delayed responses,
dropped-after-send prompt acknowledgements, duplicated and malformed events are
covered by the scripts above.

## Live service probe

`crates/runtime/tests/live_service.rs` is opt-in and never runs in the normal
suite. Enable it with `SANDCAT_LIVE=1`; `SANDCAT_LIVE_SERVICE` may point at a
different `service.json`. The probe:

- reads the registration, dials loopback with the registered Basic credential,
  and verifies `GET /api/info`;
- creates a session with `transport::create_session`, pinning the zero-cost
  `opencode/deepseek-v4.1-flash-free` at `%USERPROFILE%\Documents`, then asserts
  the returned model and directory instead of trusting the request;
- opens that session through the real supervisor, admits one prompt, and
  reconciles the terminal message page.

The model and directory are hard-coded guards, not defaults. On 2026-11-23 the
live 2.3.0 service completed the whole path: the transcript contained the user
prompt, an assistant message from `opencode/deepseek-v4.1-flash-free` with text
`pong`, and an idle marker with outcome `succeeded`. The probe refuses to fall
back to any other provider or model.

## Deliverables: deterministic fake-server lab

- `FakeOpenCodeV2Server` exposing the minimal verified HTTP/SSE contract with scriptable actions: respond immediately/delay forever/drop after send, return 401/404/409/500, duplicate/reorder events, disconnect SSE, send malformed or unknown event, change location, reorder pages, change session binding, throttle output, and simulate pending permission/form.
- Every fake instance has independent server ID/address/auth; allow deliberate duplicate `sessionID`, `messageID`, request ID and project paths across fake hosts.
- Golden fixtures from real v2 versions tagged with OpenAPI hash and redaction declaration; tiny edge fixtures plus large synthetics. Fuzz wire parse and mutation order; no secrets in source control.
- Property tests: reference full conversation fold vs incremental projector for random valid mutation sequences; redb key encode/decode and migration; command target resolution property (no cross-owner dispatch); transaction atomicity.
- Clock/time control for reconnection and event flush; deterministic server response barriers, not `sleep(1000)` to make races likely. Test after every await boundary where practical.

## Test tiers

| Tier | Runs | Required evidence |
|---|---|---|
| Pure domain | Every PR | identity, commands, forms, projection, parser and path property tests |
| Integration/fake server | Every PR/CI | multi-server routing, reconnect, stale response, auth, queue and content reconciliation |
| Storage/crash harness | M1 and schema changes | kill/reopen, migration, disk full, quota and writer contention |
| GPUI desktop harness | UI PR | snapshot, focus, keyboard, stable-anchor trace |
| Makepad Android harness | UI PR/device cycles | touch/IME/rotation/clip/hit-testing with screenshot + trace |
| Full end-to-end v2 live server | M2 onward | known v2 version, safe test project, no real user session mutations |
| Package install smoke | Release | clean Windows/Linux/Android device, dependencies, upgrade, rollback |

## Central regression matrix

| Failure injection | Expected behavior |
|---|---|
| Same ID on 3 servers | Exact owner-target isolation; no merged history, models or permissions |
| Change project binding during prompt | Stale operation blocks or gets explicit revalidation, no silent rerouting |
| Re-pair server while HTTP response pending | Old epoch result ignored or safely reconciled |
| Missed/duplicate/out-of-order SSE | Exactly one canonical message/part; authoritative refresh |
| Ack lost after prompt POST | `UnknownAdmission` -> inspect inbox/messages; no blind resend |
| Permission answered on another device | Pending item disappears or becomes stale; no second mutation |
| 10k streamed chunks with 10k old rows | bounded event processing, visible-only formatting and no UI stall |
| Prepend 500 rows, expand above anchor | Reading anchor unchanged after layout settles |
| Android IME/open/close/rotate | caret/draft and logical scroll anchor preserved |
| App stopped during redb commit | record is old or new atomically, not partial; safe recovery |
| Secret-store unavailable | credential not saved to plaintext redb; clear recovery path |
| One backend floods/loops | Other backend permission/input remains responsive |

## Rendering harness

Synthetic rows must include: short/long user prompts, fast-streaming assistant, nested Markdown tables, fenced code, unclosed code fence, reasoning section, 10k-line shell output, 10k-line diff, error/retry, 100+ tool cards, image arriving late, unknown part, collapsed tool above reading anchor, and invisible/offscreen rows with hit regions. Load 100, 1k and 10k rows.

Track for every frame: `selected_anchor_id`, `anchor_y_before/after`, `scroll_mode`, viewport height, row heights before/after, visible items, created/recycled widgets, Markdown reparses, text layout invocations, paint duration and frame presentation timestamp. Export JSON traces and stop if same-viewport anchor drift exceeds 1 logical pixel after layout settlement (not per animation tick). For rotation/font changes, assert logical anchor preserved even when pixel Y necessarily changes.

Do not only capture screenshots. Exercise touch long press, text selection/copy, keyboard focus, scroll wheel, screen reader, inspector opening/back, and repeated theme switching. Record toolchain, device, density, viewport, font scale, theme and build SHA.

## Performance baselines and budgets

**Starting targets, not claims:** 60 FPS perceived scrolling on defined representative devices, p95 frame <16.7ms at 60Hz where measurable; 10k+ transcript item support without full materialization; input feedback target <100ms excluding network; minimal idle CPU/network; 3+ connected servers concurrently under load. Choose stable CI relative-regression thresholds after baseline measurements, not invented absolute memory/RSS numbers.

Benchmarked operations: deserialize/validate 1000 events; fold 10k reference vs append one part; reconcile equal page; parse Markdown and diff; create a visible viewport at 100/1k/10k logical items; open full-output inspector; redb batch writes/migration; pair 3 servers and bring one offline. Report p50/p95/p99, max, RSS/peak memory, allocations where available, dropped frames, work counts and exact environment. Bench separately on desktop and physical Android. Compare Margarita only on same fixture and hardware; distinguish TypeScript runtime vs code paths.

## Quality gates

- M0: mock harness and pin verification, Android keyboard/PortalList spike, visible desktop shell.
- M1: identity collision/stale response and redb crash suite, fully headless.
- M2: SSE loss, permission isolation and 3-server concurrent activity with transport failure injection.
- M3: viewport anchors/selection/format fallback and profiling on both renderers.
- M4/M5: complete device/OS matrix, packaging, privacy audit, adversarial UX review and regressions documented before release.

## Avoidables/traps

Avoid timer-based flaky races, updating snapshots solely to make tests green, benchmarking with debug builds then quoting release targets, conflating core p99 with rendered frame p99, and assuming local host loopback is privileged. Trap: an old HTTP snapshot overwrites a newer SSE mutation; the pixel screenshot looks correct but click target points to a recycled tool; cache exceeds disk budget due to one giant output; redb backup accidentally contains credentials; app resumes showing stale permission as pending.
