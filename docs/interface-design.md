# Interface design contract — shared semantics across desktop and mobile

This document governs **behavior, hierarchy, and semantic design tokens**, not a requirement that both renderers produce identical pixels. Desktop defaults to **Aqua Light** through Silvestris; mobile defaults to **Geist Black** through Makepad. A user-selected theme persists. See [desktop](../../sandcat/docs/desktop-silvestris.md), [mobile](../../sandcat/docs/mobile-makepad.md) and [transcript](opencode/transcript.md).

> **Current tree (0.1.8):** the `design-tokens` crate exists. The Android harness
> has a component gallery; a desktop component gallery and interaction videos are
> not in the repository. The unified overview of deliverable 5 is the one
> remaining UI stub (`Ctrl+O`). Recorded DPI evidence is at 100% and 175%, not
> 100/125/150%. User-visible behavior and settings are in
> [user-guide.md](../../sandcat/docs/user-guide.md).

## Deliverables

1. A platform-neutral `design-tokens` crate containing **semantic** color roles (`surface`, `raised`, `text`, `muted`, `accent`, `danger`, `warning`, `success`, `divider`, `selection`) and meaning roles (`running`, `waiting_for_input`, `offline`, `stale`). Platform token tables may implement different visual values.
2. A shared interaction contract for navigation, browsing, composing, streaming, multi-server status, permission/form decisions, inspecting tools/diffs and copy/select. Renderers adapt to mouse/keyboard vs touch/IME.
3. Components with explicit state matrix: idle, hovered (desktop only), pressed, focused, disabled, loading, error, offline, stale, selected and keyboard-focused. There must be visible feedback and accessible labels.
4. Shared *information hierarchy*: server/project/session visible when needed to prevent misrouting; current execution/model status accessible; no server switch that silently retargets an unsent prompt.
5. Unified overview across servers with grouping (server or project) and a "Needs input" facet that retains qualified action ownership. Offline cached entries remain available but explicitly stale.
6. Design snapshots for reference screen sizes and both themes; interaction videos/tests for keyboard/IME and touch. Component gallery on both renderers, including empty, error, long text, pending input and offline states.

## Navigation and route semantics

- Global routes: `Overview`, `Conversation(SessionKey)`, `NewSession(ProjectKey, draft_key)`, `Settings`, `ServerProfile(ServerId)`. Inspector (tool, diff, document) and permission/question sheet are **contextual overlays/routes** with captured qualified targets; platform presentation can differ.
- Desktop: Silvestris sidebar + main document + optional inspector; keyboard-first command routing and menus, multi-window preserved routes. Mobile: overview -> conversation -> modal/full-screen inspectors; back returns to captured session and anchor.
- Never let a route's display label become a command target. A visible "Buildbox / Kohjoh / Session" breadcrumb should resolve to typed IDs that have not been silently replaced.
- First-use: explain that OpenCode runs on a service, offer remote pairing/manual URL; desktop additionally offers discover/explain/start local service. No "must have OpenCode installed here" assumption.

## Transcript and composition

- Single primary reading column per conversation. Distinguish user and assistant by spacing/typography and compact avatars/labels, not excessive background bubbles. Show incomplete streaming message as stable material that grows without shifting an anchored reader.
- Default tool cards are compact, show meaningful command/path/outcome and counts. Expanded inline content is bounded; separate inspector is richer, searchable and copyable. Diff uses semantic +/- with line numbers; long code avoids indiscriminate wrapping.
- Reasoning can collapse separately and is never fabricated if backend doesn't provide it.
- Composer owns current draft text, attachment refs, selection, server-qualified target and admission status. `Enter`/`Ctrl+Enter` semantics are documented per platform, not inferred from a TUI default. Changing server/session asks how to handle draft rather than silently sending elsewhere.
- Permission/interaction cards expose full critical resource context (not only clipped path) and require explicit confirmation. All success indicators follow real server acknowledgment/state.

## Proposed design measurements (validate, not laws)

- Mobile: 4 dp base spacing; dominant increments 8/12/16/24; body 15–16sp; code 12–14sp user-adjustable; touch hit area target >=48dp; radius palette 6/10/14dp; comfortable keyboard-safe bottom composer.
- Desktop: follow Silvestris theme measurements for Aqua Light and its existing focus/selection rules. Do not copy mobile pixel metrics to desktop. Use Geist Light/Dark and Aqua Dark as user options without changing layout identity.
- Two text roles: interface sans and code/terminal mono; let user override font selection where platform supports. Check font licenses/provenance before bundling; no runtime font download requirement.
- Support text zoom, reduced motion, keyboard navigation, and high contrast. Avoid semantic color alone as the only state indicator.

## State taxonomy

`Ready`, `Loading`, `StaleCache`, `Offline`, `Unauthorized`, `Incompatible`, `AwaitingConfirmation`, `Failed`, `Unavailable`. An absent feature is not an empty result; an offline stale session is not an active session; a pending prompt is not a delivered prompt. Display a concise error and a specific recovery action where possible.

## Avoidables and traps

- **Avoid:** mobile desktop-shell clone; UI component-owned HTTP; ad-hoc hex colors; tap actions depending on positional row index; inline outputs stretching the viewport; subtle approval buttons that make "allow always" easy to hit accidentally.
- **Trap:** changing theme or text scale regenerates all rows and loses anchor; selected item disappears after server reconnect; cached server has same label as another; long unbroken filenames push actions off-screen; Android keyboard obscures the composer; two open desktop windows share a global focused session.

## Acceptance

- Visual gallery: Aqua Light desktop and Geist Black Android as defaults, plus selectable variants. Compare at real 100% and 175% desktop DPI (the captured settings in `ui-evidence/16`) and several Android densities/text scales.
- Functional: server-qualified prompt and approval across screens; keyboard/IME selection; touch/long press; screen-reader traversal; back/inspector return; layout during disconnect and large errors; right-to-left or complex-script text smoke.
- Performance: no offscreen layout work during ordinary scrolling; no full-tree invalidation on one event; measurable frame/memory targets in [testing](testing.md).
