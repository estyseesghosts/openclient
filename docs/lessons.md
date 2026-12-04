# Lessons and traps: Margarita, Lotus, Beeline and a stability-first client

This is a **preventative engineering checklist**, not a blanket judgment of past projects. Where lessons come from Margarita's current architecture/tests and the Lotus integration notes, cite source; where they are new precautions (not verified past bugs), label as design risks. User reports of Beeline mobile jank motivate hardware UX tests, but do not by themselves establish its root cause.

References: [Margarita controller](https://github.com/estyseesghosts/margarita/blob/main/src/app/controller.ts), [Margarita performance](https://github.com/estyseesghosts/margarita/blob/main/docs/27-performance.md), [Margarita remote servers](https://github.com/estyseesghosts/margarita/blob/main/docs/remote-servers.md), [Margarita transcript rendering](https://github.com/estyseesghosts/margarita/blob/main/docs/05-conversation-rendering.md), [Margarita asynchronous audit](https://github.com/estyseesghosts/margarita/blob/main/docs/async-audit.md), [Lotus Silvestris integration](https://github.com/estyseesghosts/lotus/blob/main/docs/38-silvestris-adoption.md), [Beeline repo](https://github.com/estyseesghosts/beeline).

## Lesson 1 — State ownership beats moving code into files

**Observed basis:** Margarita's `src/app/controller.ts` is roughly 9,000 lines and imports Solid signals/stores while orchestrating backend requests, routing and presentation. The issue is *ownership overlap*, not line count alone.

**Do:** define one owner each for server registry, canonical conversation, current interaction, navigation/view state and cache. Expose narrow typed command/query interfaces. Keep pure selectors separate from side effects. Draw a task ownership diagram for each async operation.

**Avoid:** moving controller methods into many modules that all mutate `AppState`, shared `Arc<Mutex<State>>`, or a facade that still knows every feature. **Regression test:** an old session request completes after navigation and updates only its original qualified target.

## Lesson 2 — Async freshness must be designed, not patched

**Observed basis:** Margarita has dedicated `async-route-ownership.test.ts`, `async-audit-regressions.test.ts`, event-pump tests and `merge-latest` tests; these are valuable evidence of its complex race surface.

**Do:** capture server/session/connection epoch at dispatch, tag each response, compare version/freshness, and reconcile volatile events. Keep a full-server invalidation path for unknown scope. One dead server must not affect another.

**Avoid:** late promise/callback that dereferences "currently selected session", mutation retries on timeout, app-level event stream that mixes owners. **Regression:** pause requests at every await boundary; switch views/servers, re-pair, simulate server move, then release responses out of order.

## Lesson 3 — UI projections must scale with changes, not total history

**Observed basis:** Margarita added incremental transcript projection, format counters, and retained-memory budgets after recognizing full folds and unnecessary formatting. Its benchmark documents meaningful algorithmic wins.

**Do:** immutable canonical data + stable ID projection + visible-only renderer; count reparses, rows touched and layout calls per delta. A replayed equal page reuses cached rows.

**Avoid:** full timeline render for one streamed token, Markdown AST regeneration for unrelated rows, unbounded expanded shell output. **Regression:** 10k items, 10k tiny deltas, large diff and huge tool result with memory/RSS and p99 frame timing.

## Lesson 4 — Transcript UI is an interactive document, not chat bubbles

**Observed/product risk:** transcript rendering and tool expansion repeatedly required extra design in Margarita; graphics require additional concerns like variable-height anchors, selection and touch.

**Do:** specify Reading vs Following mode and semantic tool types before app screens; bounded expansion and full inspectors, stable item IDs, preserve scroll anchors across content and typography changes.

**Avoid:** auto-scroll based on threshold after any relayout, line-index identity, output placed wholesale in Markdown, tool card that hides error/exit status. **Regression:** expand tool above reader's anchor, paginate history, rotate phone, toggle keyboard and inspect large diff.

## Lesson 5 — Questions and permissions are first-class protocol objects

**Observed basis:** Margarita has specific form-routing and permission safety tests, including session owner vs display-session distinctions.

**Do:** own actions by actual server/session/form ID, render forms from schema, validate before submit, reconcile replies, show safe paths/resources in full details.

**Avoid:** reply to most recent visible request, auto-approve from gesture/back, classify unanswered form as empty list, optimistic success before acknowledgment. **Regression:** global request + child request + identical IDs on two servers; reject stale tap.

## Lesson 6 — Auth, startup and local/remote are separate concerns

**Observed basis:** Margarita's `connection.ts`, `server-manager.ts` and remote-server docs distinguish discovery, explicit local start, remote pairing and independent streams.

**Do:** local service as one registered server with trusted local capability adapter; remote pairing or direct HTTPS; safe credential storage; explicit disconnect/forget/revoke meanings.

**Avoid:** presume backend installed on UI host, auto-start another instance, share auth header between servers, use localhost as trust proof. **Regression:** remote Windows path from Linux client, SSH tunnel on loopback, revoked credential on one of three servers.

## Lesson 7 — Terminal logic is not a mobile UI blueprint

**Observed basis:** Margarita is intentionally OpenTUI/Solid and key-driven. Beeline's perceived jank is user-reported, not diagnosed from this packet.

**Do:** build Makepad component gallery first and measure actual Android IME/touch/scroll behavior, design Geist Black tokens before product views, validate physical devices of differing capabilities.

**Avoid:** random native controls in Makepad composition, desktop sidebars on a phone, animated row heights, styling as a post-release task, only testing screenshot goldens. **Regression:** long press and selection on recycled row, keyboard inset, Android lifecycle/rotation, accessible touch targets.

## Lesson 8 — Shared UI toolkit patches must be generic

**Observed basis:** Lotus' Silvestris integration needed fixes involving focus, inspector layout and packaging; some were made in its vendored tree with matching evidence and pin tracking.

**Do:** contribute reusable Silvestris API/controls with gallery tests, keep source pins and upstream provenance; consumer maps domain objects onto generic source nodes.

**Avoid:** hardcode OpenCode action or session types into Silvestris, diverge vendor source unnoticed, mix GPUI revisions. **Regression:** Silvestris gallery and Lotus example work after the patch, including Aqua Light, without this app installed.

## Lesson 9 — redb is good only when designed as a cache

**New design risk, not a diagnosed Margarita bug.** redb does not enforce domain relations for us and cannot prevent stale writes unless we validate revisions.

**Do:** explicit composite keys, secondary indexes, versioned records, atomic move migrations, one writer, bounded byte-based cache. Keep credentials outside.

**Avoid:** magical data model hidden in arbitrary serialized blobs, one commit per token, cache as source of truth. **Regression:** force kill mid-commit and migration, reorder writes and process concurrent read queries.

## Lesson 10 — Instrument before optimizing

**Observed basis:** Lotus' integration report explicitly records memory and startup differences between renderers, and Margarita's performance harness reports environment-specific numbers and unsupported native metrics.

**Do:** use repeatable fixtures and same-hardware baselines; capture per-server events, projector touched nodes, retained bytes, parser/layout work, frame time and idle CPU. Publish "not measured" rather than guessing.

**Avoid:** "Rust means fast", benchmark only the pure core, compare arbitrary hardware or screen sizes, optimize a hypothetical bottleneck instead of measured p95/p99. **Regression:** performance budget in CI where stable, profiling report on real devices every milestone.

## Lesson 11 - Platform scaffolding can fail before `main`

**Observed basis:** the first Sandcat desktop binary compiled cleanly and then
exited with `0xC0000139` (`STATUS_ENTRYPOINT_NOT_FOUND`) without printing
anything. The missing symbol was `comctl32.dll!TaskDialogIndirect`; GPUI needs the
comctl32 v6 assembly, which only loads when an application manifest requests it.
GPUI's own manifest feature could not build because its build script passes a
backslash path through MSYS2 `windres`, which drops the separator.

**Do:** treat a silent exit code as a loader verdict, dump imports
(`llvm-objdump -p`), and compare them with the actual System32 exports before
changing application code. Own the executable manifest in the application build
script, with forward-slash absolute paths for MSYS2 tools. Record the pin and the
workaround in an ADR.

**Avoid:** debugging the UI when the process never started, assuming a successful
`cargo build` means a runnable binary, or "fixing" the symptom by enabling
dependency features that do not build. **Regression:** the desktop binary must
start and open a window on a clean build; ADR 0002 lists the check.

## Release review gate

Each milestone owner must answer: (1) can this change send to the wrong server? (2) can old events win over new? (3) can it change a reading anchor? (4) can it retain unbounded memory/disk? (5) can it mislead user about authorization or admission? (6) how was it tested on **actual** affected platforms? Block release when answers remain unsupported.
