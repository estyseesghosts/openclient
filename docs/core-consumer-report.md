# Shared core conformance and completion evidence (cleanup-4 Task 13)

This report is the acceptance evidence for the independent consumer. It
separates behaviour exercised automatically from behaviour checked by hand and
behaviour that still requires implementation or real-world use. A clean build is
not counted as proof.

## What was added

- `tools/core-consumer` is now a named suite rather than one scripted function.
  Fixtures, harness lifecycle, fault injection and scenarios are separate
  modules.
- The consumer performs application decisions through
  `client_core::ClientCoordinator<D>`; `runtime` is used for server
  construction, low-level display commands, fault injection and authoritative
  snapshot inspection.
- `fake-opencode` gained a `drop_command_response` fault so a named command that
  reached the server but lost its acknowledgement can be tested deterministically.
- The suite covers two servers with deliberately duplicated upstream session,
  project, model, permission and form identifiers.
- The long-conversation fixture contains ordinary text, reasoning, repeated and
  grouped tools, long tool output, a running shell, a bounded shell tail and
  attachment metadata.

## Proved by automated conformance

`cargo test -p core-consumer --locked` runs the full suite, scenarios and
integration tests together.

| Behaviour | Evidence | Result |
| --- | --- | --- |
| Identical upstream ids stay qualified by server | `pair_identity_and_event_isolation` asserts distinct targets, titles, overview projects and revisions | Proved |
| SSE delta and non-displayed status stay on the owning server | same scenario observes only the owning snapshot and the sibling summary | Proved |
| Model and agent switches use the intended session's catalog | same scenario checks the first summary changed and the second did not | Proved |
| A displayed conversation does not authorize sibling sessions | `concurrent_sessions_on_one_server` prompts B and queues C while A remains displayed | Proved |
| An interrupt targets B without interrupting A | same scenario observes the fake server's running state clear after B's interrupt | Proved |
| Inboxes remain session-qualified | same scenario opens B and C separately and sees only their own queued item | Proved |
| Permission/form replies use the request's target | `interaction_ownership` answers first-server requests and asserts the second server received nothing | Proved |
| A permission for another session stays attached to that session | same scenario checks B's row is actionable, A's row is not, then replies on B | Proved |
| Proved admission removes exactly its draft | `prompt_admission_and_out_of_order_settlement` asserts `DraftDisposition::Remove` and zero pending | Proved |
| Abandoning prompt preparation leaves admission empty | Same scenario drops a prepared prompt and checks both the pending count and the fake server | Proved |
| Lost prompt acknowledgement keeps the draft | same scenario asserts `Unknown`, `Keep`, retained text and a notice | Proved |
| One stopped supervisor preserves unrelated pending drafts | `stopped_supervisor_preserves_other_submissions` checks complete draft recovery, selection and overview cleanup, and independent settlement on the surviving server | Proved |
| Lost command acknowledgement is `Unknown` and is not resent | `lost_command_acknowledgement` asserts the typed outcome, one recorded run and a reconciliation error | Proved |
| Prompts settle in reverse order by operation identity | `prompt_admission_and_out_of_order_settlement` settles the second then the first and checks each draft | Proved |
| Drafts survive leaving and returning to a session | `drafts_follow_sessions` transfers, clears, restores and forgets only its own key | Proved |
| A creation acknowledged after reconnect cannot mutate the replacement | `reconnect_during_creation` holds the response, replaces the connection, then checks the replacement catalog | Proved |
| A move survives an older list response | `session_move_during_list_refresh` holds the list, emits `session.moved`, releases the stale page and checks the binding | Proved |
| A canonical reorder reaches the published transcript | `transcript_reorder` observes the new order and a higher `transcript_revision` | Proved |
| A → B → A invalidates an older navigation intent | `navigation_route_generation` holds creation, changes the route twice and checks eligibility | Proved |
| An unread queue is not an authoritative zero | `unloaded_inbox_is_unknown` checks `NotLoaded`/`None`, then opens the session and checks `Loaded(0)` | Proved |
| One disconnected server does not stop the other | `one_server_disconnect_leaves_the_other_operational` prompts the survivor, replaces the lost host and checks both | Proved |
| Client shutdown does not stop OpenCode sessions | `shutdown_leaves_server_sessions_running` checks the server still lists its sessions and its turn is still running | Proved |
| Long history is loaded on demand | `long_transcript_is_on_demand` checks older pages exist, pages while a delta arrives, and finds the first question only after paging | Proved |
| Grouped tools, shell tails and full inspection survive paging | same scenario asserts a multi-child group, the shell tail and unbounded tool content | Proved |
| An unselected transcript is released | same scenario checks the long transcript becomes `Released` after opening another session | Proved |
| A late result cannot recreate a deleted session | `deleted_session_rejects_a_late_result` holds a prompt, deletes B, releases it and checks the catalog/resource state | Proved |
| Outstanding work settles and retires on shutdown | `shutdown_with_outstanding_work` checks the classified outcome, zero in-flight tasks and `issued == retired` | Proved |

Descriptor, form and attachment data are exercised in the fixtures and in the
prompt admission path. The projection does not expose raw attachment metadata as
a separate row, so the suite does not claim a renderer-level attachment display.

## Manually verified

- The Sandcat desktop renderer/capture build was run during cleanup-4 Task 12
  with the `capture` feature and produced a 1280×820 main-workspace image from
  the fake fixture. This was an automated invocation, not a live OpenCode
  session, and no human visual review is recorded in this pass.
- No manual run against a real OpenCode server was performed for this task. The
  checklist below is the required next step before claiming real-use readiness.

## Not yet proved

| Behaviour | Why it is not proved here | Owner |
| --- | --- | --- |
| Behaviour against a real OpenCode binary and real project files | All scenarios use deterministic `fake-opencode` responses | Manual checklist |
| Multi-hour sessions, machine sleep, network churn and OS resource pressure | Synthetic fixtures cannot reproduce them | Manual checklist |
| Goals, plans and task workflows | No shared capability yet | Future `client-core` extraction |
| Rewind/revert UX and diff editing | `runtime` exposes diffs; no portable revert state machine | Future `client-core` extraction |
| PTY, terminal key routing and multi-pane layout | Intentionally renderer-specific | Margarita-rs |
| Real attachment rendering and paste lifecycle | The shared draft is generic; the consumer uses text plus prompt file descriptors | Renderer + future draft envelope |
| Confirmation before a billable model/agent change | Catalogs are validated; no portable confirmation intent | Future `client-core` extraction |
| Process-level crash recovery of drafts | Draft ownership is in-memory for one application run | Storage/application policy |
| Production packaging, signing and update flow | Out of scope for the conformance suite | Platform work |

## Comparison with Margarita's behavioural requirements

The Margarita characterization inventory describes a terminal client that must
select projects and sessions, show transcript rows, admit prompts, manage queues,
answer permissions/forms, switch models/agents and survive reconnects. These are
now proved through the same shared coordinator that Sandcat uses:

- qualified multi-server and multi-session identity;
- a displayed conversation that is not an operation-authority boundary;
- prompt admission and session-qualified draft recovery;
- queue loading and the difference between unloaded and empty;
- permission/form ownership and cross-server isolation;
- model/agent validation against the intended location;
- catalogs, transcript order and overview freshness;
- disconnect, reconnect, deletion and shutdown settlement.

Margarita still needs terminal-specific work (Ratatui widgets, PTY, key routing,
layout) and the deferred shared features listed above. It does not need to
reimplement admission, routing, draft ownership or request settlement.

## Margarita dependency set

The future Margarita-rs dependency set is the shared non-renderer stack:
`backend-opencode`, `client-core`, `harness-api`, `identity`, `interactions`,
`presentation`, `protocol-v2`, `runtime`, `storage-redb` and `transport`.
`fake-opencode` is not part of it. The conformance binary links that fake
server as a normal dependency because its scenarios live in `src/` and run
against it, but a production client talks to a real server and never links
it. What the consumer also shows is the boundary in the other direction:
`backend-opencode` and `harness-api` are direct dependencies of the suite,
because the connector wiring and the draft types come from them. It must not
depend on `apps/desktop`, `gpui`, `silvestris`, Makepad or Ratatui from
Sandcat. `tools/core-consumer` demonstrates that these crates build and run
without any renderer. See `core-consumer-dependencies.txt` for the
regenerated tree behind this list.

## Practical manual checklist

Use a real OpenCode installation and a sandbox project. Do not use this list as a
substitute for the deterministic suite.

1. Connect two OpenCode servers (one local, one remote) and confirm their
   sessions remain separate even when titles or upstream ids look alike.
2. Leave at least three sessions running. Switch the displayed conversation and
   confirm background work continues.
3. Prompt a non-displayed session; then interrupt a different one; confirm the
   selected transcript and composer do not change.
4. Queue several prompts, reorder/cancel where supported, and confirm the count
   is unknown rather than zero before the queue is loaded.
5. Send a long prompt with an attachment; navigate away while it is in flight and
   return. The accepted prompt must not reappear as an unsent draft.
6. Disconnect the network after sending. Confirm the draft is retained, the
   outcome is unknown and the prompt is not resent automatically.
7. Open a long coding conversation with reasoning, many tool calls and a running
   shell. Page older history while new text arrives; inspect a full tool output
   and confirm the reading position remains stable.
8. Switch projects and sessions while a turn is running. Return and confirm the
   transcript, queue, model and agent belong to the right session.
9. Answer a permission or form from a child session while viewing its parent;
   confirm a same-id request on another server is untouched.
10. Reconnect a remote server. Confirm the other server stays usable and the
    reconnected catalog does not contain an old-epoch creation.
11. Delete a session while it has an operation in flight. Confirm the late result
    does not recreate it.
12. Quit Sandcat with sessions running. Confirm the OpenCode sessions continue
    and the database file is released on the next start.

Record the date, OpenCode version, server topology and observed result for each
item. A failure in real use should become a deterministic regression scenario
here before it is fixed.
