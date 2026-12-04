# Transcript system — canonical data, stable projection and anchored rendering

**Highest-risk component.** Build this as a reusable Rust subsystem with deterministic fixtures and **two** thin renderer adapters: GPUI/Silvestris desktop and Makepad Android. Success is measured by zero wrong-row updates, low work per delta, and stable scroll/selection under hostile change patterns. Sources: [OpenCode v2 event and session schemas](https://opencode.ai/docs/api), [Margarita transcript projector](https://github.com/estyseesghosts/margarita/blob/main/src/domain/transcript.ts), [Margarita performance measurements](https://github.com/estyseesghosts/margarita/blob/main/docs/27-performance.md), [Makepad chat example](https://github.com/makepad/makepad/blob/main/examples/aichat/src/main.rs), [Makepad `PortalList` regression example](https://github.com/makepad/makepad/blob/main/examples/portallist_hit/src/main.rs).

> **Current tree (0.1.8):** the field names below are design intent. The
> implemented types are `TranscriptItem` at
> `crates/projection/src/model.rs:115` (`id`, `session`, `message`, `kind`,
> `content_rev`, `heading`, `body`, `status`), `ItemKind` (no permission/form
> variants), `ScrollMode` / `ScrollAnchor`
> (`crates/projection/src/viewport.rs:39`) and `PresentationRow` /
> `item_signature` (`crates/presentation/src/transcript.rs`). The Android side is
> a Makepad harness consuming fixture messages, not a second full adapter. See
> [ARCHITECTURE.md](../../../sandcat/docs/ARCHITECTURE.md).

## Deliverables: three independently testable layers

**1. Canonical conversation store** contains server-authoritative message records and part records. Keys include `SessionKey`, `MessageId`, `PartId`, and `ToolCallId`; a server may reuse literal IDs that are different when qualified. Each mutable part carries an internal revision. Store stable upstream order and parent linkage; do not sort by wall-clock time alone. Reconcile paginated HTTP snapshots, SSE deltas and complete message fetches idempotently.

**2. Semantic projector** turns canonical records into a stable ordered stream of `TranscriptItem { item_id, semantic_kind, owner, content_rev, presentation_hint }`. The projector may group adjacent tool calls, insert compact execution/compaction markers, and expose collapsed/expanded structures; it does not depend on GPUI, Makepad or pixels. It emits change sets (`Insert`, `Update`, `Remove`, `Move/ReplaceRange`) scoped to known IDs, not a rebuilt full vector on every event.

**3. Renderer adapters** format visible items, compute text/layout measurements, virtualize the viewport and track scroll anchors. They receive immutable item snapshots or subscription deltas; they do not decode OpenCode SSE or mutate canonical state.

The core and adapters must share a fixture corpus and semantic conformance tests. Pixel measurements are **renderer-specific**; do not try to force identical glyph metrics across GPUI and Makepad.

## Required semantic item families

| Item | Compact display | Full view / behavior |
|---|---|---|
| User text and attachments | Plain readable message, preview thumbnails | Select/copy, image/document inspection, filename/size |
| Assistant text | Markdown paragraphs and code | Text selection, copy, link handling |
| Reasoning | Collapsible section when returned by backend | Preserve raw/available text, status (live/ended/unavailable) |
| Tool invocation | Tool name, argument summary, queued/running/done/failed | Structured arguments, output and timing in bounded inspector |
| Shell command result | Command, cwd, status/exit code, short last output | Searchable output, ANSI safety, line numbers, wrapping policy |
| Tool group | Count/status and useful summary | Open individual calls, never losing child identity |
| File edit/diff | Files changed, +/- counts, short hunk | Unified diff on mobile; unified/side-by-side on desktop |
| Subagent session | Qualified child session, state | Navigate to exact child `SessionKey` |
| Permission/form | Inline contextual status or actionable card | Validation and confirm through InteractionManager |
| Error/retry/interruption | Clearly differentiated status and timestamp | Details without unbounded log dump |
| Context/compaction marker | Compact timeline marker | Available compaction/usage details without fabrication |
| Unknown part | Safe generic summary | Bounded JSON/plain text inspection, no crash |

Do not collapse reasoning into assistant answer text, shell output into unsanitized ANSI widgets, or diffs into unstructured Markdown. Preserve distinction between a tool input, its live progress, final result and execution outcome. No generated summary may hide the only significant failure detail; show failure reason in compact card with expandable details.

## Canonical update algorithm

- Event decoding produces `ConversationMutation { target: SessionKey, part_key, kind, source_epoch, ... }` with known ownership and capture generation.
- Validate that `server_id` and session agree with event envelope. Reject impossible cross-session parts; log bounded diagnostics with redaction.
- Apply deltas to an append-friendly live buffer for the **target part**; coalesce publication to frame cadence, not one UI update per token. On final completion, freeze into shared immutable text representation.
- Deduplicate complete events and snapshot pages with stable upstream IDs. A snapshot may replace previously streamed provisional content for the same message but must never append duplicates. If the protocol lacks stable revision numbers, compare fetched server truth against retained data and mark affected parts changed; do not fabricate upstream sequence guarantees.
- Incoming events during reconciliation dirty the affected session. Fetch result started before newer event may only apply if it passes a post-fetch freshness check; otherwise refresh again.
- On unknown/incomplete event or process restart, fall back to server-authoritative session/message read. Preserve user view state by stable `TranscriptItemId` through replacement.

For text revision storage, prefer chunked append buffers (small contiguous chunks) for live output; freeze to `Arc<str>`/rope-like document when complete. Choose representation by benchmarks; avoid an invasive general-purpose rope unless actual edit workload needs it. Track revisions without cloning all earlier messages.

## Markdown, code and diffs

Parsing is a **background/incremental** task. Cache a platform-neutral *semantic* Markdown AST or token structure keyed by `(PartKey, content_rev, parser_version)` when it genuinely avoids duplicate work. Text shaping/glyph layout stays in renderer and caches by `(item, revision, width, font/theme metrics, wrap mode)`. Allow plain-text presentation while a block is incomplete, especially unclosed fences.

- Stable completed blocks don't reparse when another message streams.
- On syntax highlight failure, display correct selectable text rather than blank output.
- Code blocks keep a coherent selection model and copy-original-text path; wrapping is a user preference distinct from soft line breaks.
- Diffs are parsed into `File -> Hunk -> Line { old/new number, operation, content }`; copy full patch and inspect metadata. Render deletions/additions using semantic colors with accessible alternate indicators; never trust externally supplied HTML.
- Shell ANSI renderer recognizes an intentionally limited safe subset (SGR color/formatting). Strip or escape OSC, cursor relocation, terminal title changes and control bytes capable of moving content or invoking effects.
- Cap inline output by rendered lines/bytes and show **truncated preview** clearly; full *available* output belongs to a separate virtualized inspector. If the backend did not retain full output, don't claim it can be opened.

## Scroll contract: two explicit modes

```rust
// Semantic pseudocode: each renderer owns pixel geometry.
enum FollowMode {
    FollowingTail,
    Reading { anchor: TranscriptItemId, offset_in_item_px: f32 },
}
```

`FollowingTail` is entered when the user reaches bottom intentionally (within a tested threshold) or invokes "Jump to latest". **User-initiated upward scroll always leaves following mode.** New output arriving while reading may update unread counts/"new messages" affordance, but must not shift the viewport. Do not auto-resume following just because a programmatic relayout or history prepend temporarily makes the computed offset near the end.

The reading anchor is a stable item identity plus vertical offset within its measured region, with an optional intra-text anchor (paragraph/line) if very large variable-height rows require it. Before a structural change, record anchor and geometry; after relayout, compute the new cumulative offset of that same item and compensate scroll. If anchor disappears, choose a deterministic nearest surviving neighbor *within same session*, not the bottom. Preserve independent anchor per `SessionKey` and window/view identity.

### Height cache and virtualization

- `HeightKey = (ItemId, content_rev, viewport_width, text_scale, font_metrics_rev, theme_metrics_rev, expansion_rev, wrap_mode)`; renderer-specific and never persisted as cross-platform truth.
- Prefix sum or Fenwick tree over estimated/measured row heights supports `O(log n)` item lookup and height delta updates. Update measurements for rows actually laid out and compensate anchor when prior rows gain/lose height.
- Render visible rows + moderate overscan; recycle/rebind widgets by stable ID, **clear all old state/callbacks/selection** when a recycled index now points to another ID.
- Avoid a full `Vec` rebuild and global remeasure on every streamed token. Large individual tool/Markdown rows must themselves have bounded presentation or internal subvirtualization.
- Layout change causes: delayed font availability, highlighted code, images, expanded tool output, width changes, desktop split pane resize, Android IME/insets, rotation and text scaling. Each cause has an anchor test.
- On live tail, allow controlled following without elastic jumps; do not use an animated tail implementation that repeatedly changes measured height until stable. Respect reduced-motion.

**Makepad detail:** `PortalList` is an excellent baseline for visible-window item construction but the stock AI example's `auto_tail`/`smooth_tail` is demonstration behavior, **not an acceptance policy**. Wrap or extend it to support stable ID mapping, anchor correction and measurement callbacks; upstream a generic fix where possible. Investigate clip rect vs hit rect in recycled rows (the upstream `portallist_hit` fixture exists for this reason).

**GPUI detail:** consume Silvestris source-list patterns for stable IDs and row virtualization. A transcript with variable heights is not the same as `uniform_list`; prove a variable-height approach before integrating with the production shell. If adding generic list primitives to Silvestris, keep them domain-agnostic.

## Interactions and accessibility

- Text selection spans only real text content and is preserved through unrelated streaming updates; copy text vs copy code/diff has explicit commands. Selecting text must not accidentally activate a tool expansion or navigation.
- Tapping a tool toggles bounded expansion; full inspector has its own independent scroll position/search query and returns to unchanged transcript anchor.
- For mobile, a long press must resolve the correct recycled item and not trigger when finger ends outside clipped bounds. Support press-and-hold selection handles, IME focus and touch slop appropriately.
- Accessibility order follows semantic document order; collapsed tools announce name/status/count and have a button action. Don't expose 10,000 virtual nodes just because 10,000 messages exist.

## Performance criteria (initial targets, not measured promises)

- 10,000 message/tool rows; viewport construction grows with visible items, not total history.
- Incremental update of one tail part changes only corresponding projection items plus directly dependent group/marker rows. Record count of rows touched, ASTs reparsed, layouts recomputed and bytes allocated.
- 60 FPS scroll target on representative hardware; measure p95/p99 frame time separately from event-to-paint latency.
- 0 duplicate items after reconnect; 0 wrong-session part updates; zero unbounded full output widgets.
- Reading-anchor drift: **<=1 logical pixel after settled same-viewport updates** in deterministic harnesses. Resizes/rotation preserve logical anchor rather than same physical pixel coordinate; test separately.

## Regression matrix

| Stimulus | Required property |
|---|---|
| Stream 1,000 small deltas | No full reparse/remeasure; no duplicates |
| Insert 500 older messages | Visible reading anchor stable |
| Expand 50-line tool above anchor | Anchor compensated exactly |
| Tool finishes with huge output | No eager full widget, still inspectable |
| Fetch replaces equal-content page | Stable item IDs and reused layouts |
| Switch sessions twice | Independent scroll/expansion/drafts |
| Android keyboard toggles/rotates | Anchor restored; composer visible |
| Syntax highlighter/font arrives late | No jump, plain-text fallback on error |
| Mixed content: code/Markdown/reasoning/diff | Source order and stable selection retained |
| Stale result/duplicate SSE event | Idempotent reconciliation |
| Recycle visible widget to another item | No stale label, click target, selection or expanded state |

**Avoidables:** scrolling based solely on absolute `scrollTop`, global `following` flag shared across sessions, all-output inline rendering, use of mutable positional row index as ID, auto-joining reasoning and answer, arbitrary Markdown regeneration on SSE, and trusting UI snapshots as authoritative data.

**Exit deliverables:** pure projector benchmarks and tests; Makepad and GPUI visual harnesses; long-running deterministic anchor stress test; keyboard/selection hardware video or instrumentation; documented known issues. Cross-reference [testing](../testing.md) and [interface design](../interface-design.md).
