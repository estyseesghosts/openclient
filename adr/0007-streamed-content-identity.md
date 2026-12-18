# ADR 0007 - Streamed content is identified transcript content

- **Status:** accepted (approved 2026-12-17)
- **Date:** 2026-12-17
- **Affects:** `crates/harness-api`, `crates/backend-amaretto`,
  `crates/backend-opencode`, `crates/conversations`, `crates/runtime`,
  margarita's transcript view and app shell, and amaretto's `crates/proto`

## Problem

Streamed content has two homes with two lifetimes. `ServerChange::Live*`
(`crates/harness-api/src/server_events.rs:388-474`) carries text, reasoning,
tool input and tool output with no message or part identity, as its own doc
comment states (`:207-213`). Committed content goes through
`ConversationChange` (`crates/harness-api/src/conversation.rs:571`) instead.
Opencode uses the second channel only. Amaretto uses both.

When the same text exists in two places, something has to decide when one
replaces the other. Without identity that decision is a rule, and the
runtime's rule is "clear every streamed block when any assistant entry
commits" (`crates/runtime/src/supervisor/live.rs:117-165`,
`retire_committed`). Rules have edge cases. Step 2's streamed text is wiped
when step 1 commits. A running shell renders twice, once in the live region
and once as its committed row, until the turn ends. Command output survives
until idle or reset. That is the duplicated live region, directly, and it is
why rendering depends on which path happened to feed.

The two harnesses also disagree in their documented models.
`docs/backend-amaretto/02-live-state.md` argues that streamed content is
never provisional, only folded by the adapter, a rule inherited from
amaretto's own inline-scrollback TUI. `docs/opencode/transcript.md`
documents opencode's model: stable message and part ids, with streaming
state carried on the part itself. One pipeline cannot implement both, and
today it implements the first for amaretto and the second for opencode,
which is exactly why opencode looks right and amaretto needs a second
picture.

Margarita paints that second picture again inside its viewport. `set_live`
and `live_lines` (`crates/transcript/src/lib.rs:1043-1095`, `:2833-2908`)
append blocks, tool tails, task activities, the activity line and command
outputs after the tail. `render_tail` (`:1210-1335`) bottom-aligns them in
the same rows as history, reserving rows with hard-coded `+2` and `+1`
offsets. `render_anchor` (`:1337-1399`) paints none of it. History gets
shoved up as live text grows, and the region vanishes the moment the user
scrolls up.

## Decision

1. **Streamed deltas fold into identified transcript parts.** Thinking, text,
   tool input and tool output are expressed as the `ConversationChange`
   variants that already carry identity: `TextStarted`, `TextDelta`,
   `TextFinalized`, `ToolInputStarted`, `ToolInputDelta`,
   `ToolInputFinalized` and a revived `ToolOutputDelta`. `PartTarget`
   carries an opaque, backend-provided `PartId`: opencode's native part ids,
   and `(message_id, block_index)` for amaretto once Z1 exists. The ordinal
   stays as an ordering hint, never as identity.

   The amaretto adapter keeps one in-flight message per response.
   `stream.start` opens it. `stream.delta` emits the matching part change.
   `tool.output` emits `ToolOutputDelta` by `tool_call_id`.
   `assistant-message` emits `EntryReplaced` for the same message id, so
   committed blocks replace streamed ones in the same slots by identity, not
   by rule. `stream.reset` removes the in-flight parts.

2. **The live channel leaves the public contract.** `LiveTextDelta`,
   `LiveToolInputDelta` and `LiveToolOutput` are deleted from
   `ServerChange`. `LiveActivity` and `LiveTaskActivity` are not transcript
   content: they move to session status and render in the fixed one-row
   status slot next to the throbber.

3. **Margarita's separate live region is removed on purpose.** `set_live`,
   `live_lines`, the tail reservations and the anchor exclusion are deleted.
   In-flight content is ordinary transcript rows rendered inline, the way
   opencode's TUI renders streaming parts
   (`packages/tui/src/routes/session`). This is an approved UI change, not a
   side effect: the transcript loses its dedicated live area and the
   activity line moves outside it.

## Alternatives considered

| Alternative | Why not |
|---|---|
| Keep the live region and patch the clearing rules | The rules are the defect. No rule set recovers identity the channel never carried, a running shell still has two rows, and every new event kind adds another case to the same guess. |
| Add sequence numbers to live frames instead of giving content identity | Ordering was never the whole problem. The store, dedup, expansion state and the scroll anchor all need to know which part a delta belongs to, and a sequence number cannot answer that. A live frame would still have no home in the canonical store. |
| Keep `Live*` as a provisional overlay keyed by `(message, block)` beside committed content | Two representations of the same content with two lifetimes remain, so the clearing rules remain, and the renderer still has to reconcile them. |
| Wait for amaretto to send complete messages without streaming | In-flight text, thinking and tool input are the product. Dropping them trades a user-visible feature for an internal convenience. |

## Tradeoffs

- The amaretto adapter gains in-flight state and depends on Z1's message
  identity. Until Z1 lands, "the next `assistant-message` after
  `stream.start` belongs to that stream" is the one temporary assumption,
  kept behind a single function, flagged and tested. It breaks on attach
  mid-stream and on core restart, which is why Z1 is required rather than
  nice to have.
- `block_index` is the block's IR position on amaretto's wire, which Z1
  guarantees. The adapter maps it to the store's per-kind ordinal (answer and
  reasoning counted separately, in block order), the same convention opencode
  uses. Opaque part ids (A2) will replace ordinals as identity. Without the
  Z1 guarantee, folding by position is the same
  positional guess this decision removes.
- The runtime loses state instead of gaining it: `LiveState`'s blocks, tails
  and command outputs are deleted, and `retire_committed` goes with them.
- Running tool output gains a typed home (`ToolOutput` on running and
  completed tools). The runtime's shell poll becomes the transport for
  opencode `!` commands, not a parallel view.
- Late deltas for a finalized part are dropped with a diagnostic by a
  guarded state machine, never applied out of order.
- Removing the live region changes what users see: in-flight content no
  longer disappears when they scroll up, and the activity line is always in
  the same row. That is the intended UX, approved in advance.

## Compatibility

- Amaretto's Z1 (message identity on the stream) and Z2 (structured diff on
  edit and write results) are additive and backward-compatible.
  `message_id` is a new field that amaretto's own TUI ignores, and the
  structured diff sits beside `ui.body`, which stays until amaretto's TUI
  switches. Z3 (live reset on core exit) and Z4 (typed background outcome)
  are recommended additions of the same kind.
- Removing the `Live*` variants is a breaking change to `harness-api`. It
  binds only the margarita-openclient-amaretto trio until a published
  openclient revision carries it. No persisted format changes: the
  transcript is rebuilt from the harness's canonical history, so stored
  conversations need no migration.
- The documents that state the old rule are rewritten when the implementing
  code lands, not by this ADR. This ADR resolves the contradiction between
  `docs/backend-amaretto/02-live-state.md` and `docs/opencode/transcript.md`;
  the docs follow the code.

## Rollback

Per surface. The amaretto adapter can go back to emitting committed-only
content, and the `Live*` variants can be re-added additively without
touching stored data; the runtime's live fold and margarita's painters are
view and runtime state only, so they restore from history. Margarita's live
region is a view-only deletion: rolling it back means pinning margarita and
openclient back together, not migrating anything. The amaretto protocol
additions stay valid either way, because they are additive.

## Tests

- Margarita's replay harness goldens (`tests/replay_golden.rs`): recorded
  traces from both harnesses through trace, store, view model, `TestBackend`
  buffer and golden snapshot at several widths. In-flight text, a running
  shell and a settled tool paint the same buffer whether deltas arrive in
  order, shuffled or duplicated.
- Margarita's referee tests (`tests/replay_referees.rs`,
  `tests/replay_properties.rs`): the golden buffers referee every change to
  the transcript pipeline, and a changed buffer requires the commit to say
  why.
- Amaretto's wire tests for `message_id` and `block_index`: `stream.start`
  and `assistant-message` carry the same `message_id`; a `stream.delta`'s
  `block_index` equals the block's IR index in the committed `content`, and
  each streamed part's per-kind ordinal equals the committed part's; an
  attach mid-stream, whose snapshot has no `stream.start`, still reconciles
  without duplicate rows.
- Contract tests in openclient: no producer of `LiveTextDelta`,
  `LiveToolInputDelta` or `LiveToolOutput` remains; `ToolOutputDelta` is
  produced by both adapters; the activity line appears only in session
  status; margarita's transcript paints no live-region rows.