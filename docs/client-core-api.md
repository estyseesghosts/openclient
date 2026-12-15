# `client-core` public capability map

`client-core` owns frontend-independent application decisions above `runtime`.
It never renders, never opens a window, never holds a `TextArea` and has no
GPUI, Silvestris, Makepad or Ratatui dependency.

Each capability takes plain inputs and returns a typed decision or notice. The
renderer applies it to its own widgets.

| Module | Public API | Inputs | Outputs |
|---|---|---|---|
| `active_family` | `ActiveFamily` | snapshot sessions + active key | active session and descendants |
| `action_origin` | `DraftActionOrigin`, `command_draft_disposition` | command outcome, captured session/epoch/edit generation, current state | `DraftDisposition` |
| `admission` | `AdmissionState<D>`, `PendingSubmission`, `FinishedSubmission`, `draft_disposition`, `plan_draft_transfer` | client action id, session, recoverable draft, submission outcome | matched settlement, draft disposition, transfer plan |
| `composer_action` | `ComposerAction`, `resolve`, `resolve_with_inbox`, `resolve_for_capabilities` | active execution + steer override (+ inbox support or capabilities) | Send / Queue / Steer |
| `diff_review` | `DiffReview`, `DiffTicket`, `DiffRange` | session/range request identity | current ticket or stale completion |
| `family_cache` | `FamilyCache` | published optional snapshot | cached `ActiveFamily` plus source revision and rebuild count |
| `navigation` | `NavigationIntent`, `NavigationActionId`, `navigation_eligible` | originating server/route/epoch/action, current window state | navigate or stay |
| `notice` | `Notice`, `NoticeKind` | severity + text | typed notice data |
| `overview` | `SessionOverview`, `OverviewInput`, `OverviewProject`, `OverviewSession`, `OverviewFilter`, `OverviewFreshness`, `ServerLocality` | per-server snapshots + locality | revision-driven server/project/session overview with activity, pending input and freshness |
| `queue` | `resolve_selected_item` | selected id + authoritative rows | matching row or none |
| `selection` | `SessionSelection`, `selection_is_visible`, `ready_action_target`, `ActionBlocker` | server + session, optional snapshot | qualified selection, visibility, target or blocker |
| `session_index` | `SessionIndex` | one session list | O(n) family hierarchy and child lookups |
| `attachment` | `admit_bytes`, `Admitted`, `AdmissionError`, `ImageKind`, `MAX_ATTACHMENT_BYTES` | name + bytes read by the host | sniffed, size-bounded attachment or refusal |
| `draft_recovery` | `DraftScope`, `DraftOrigin`, `decide_recovery`, `Recovery`, `ComposerCapture`, `shown_in_transcript`, `editor_result_applies` | stored draft + unsettled submissions, composer before/after the read | Restore / RequiresReview / AlreadyConfirmed / KeepCurrent / Nothing |
| `file_reference` | `active_mention`, `find_file_mentions`, `draft_references`, `reference_uri`, `rank_paths`, offset conversions | draft text, cursor, server directory | mentions with spans, server-syntax URIs, or a refusal |
| `model_choice` | `PinScope`, `PinRecord`, `write_pin`, `RecentModels`, `check_model` | stored records, catalog of the target location | revisioned pin writes, merged recents, model availability |
| `turn` | `TurnObserver`, `last_response_for_copy`, `CopyLastResponse` | a session's `ResponseIndex` + activity | turn finished?, copyable last response |
| `settlement` | `action_scope`, `background_settlement`, `ActionScope`, `BackgroundSettlement` | captured session(s), visible session, in-flight set | scope and per-operation settlement |

## Identity rules

- `SessionSelection::new` refuses a session whose `server()` differs from the
  supplied server.
- Prompt settlements match a client-generated action id, not the queue front.
  Two prompts may settle out of order without consuming each other's draft.
- A named command clears a draft only when the captured session, connection
  epoch and edit generation still match.
- A background-tools completion retires only its own qualified session.
- A completed create/fork navigates only when its `NavigationIntent` is still
  current and the result belongs to the originating server.
- Unknown admission/lost acknowledgement keeps the draft and never triggers a
  resend.
- `SessionOverview` keys every project by `(ServerId, ProjectId, location)` and
  every row by `SessionKey`; identical upstream ids on two servers stay apart.
  A transcript-only publication does not rebuild it. Cached rows on an offline
  server are visible but never reported as active.

How to call the newer modules, with examples, is in
[Reusing the core](reusing-the-core.md).

## What stays in the renderer

Focus, window creation, popup placement, colour, row width, text fields, scroll
anchors and the decision to display a notice remain renderer state. The core
returns *what happened*, not *where to paint it*.

## Consumers

`apps/desktop` and the Android Harness both compile against these APIs. The
independent `tools/core-consumer` (cleanup-3 Task 17) exercises the same
APIs without a renderer.
