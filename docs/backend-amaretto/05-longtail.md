# The Amaretto Long Tail: Dropped Data, Mapped or Named

The adapter used to drop a specific set of daemon facts on the floor.
Each one below now either rides a neutral surface with a fake-daemon
test pinning it, or carries the reason it cannot, stated in the code
and here. The rule throughout is the same one the rest of the adapter
follows: a fact the daemon never claimed is never invented to fill a
neutral slot, and a fact it did claim does not get silently discarded.

## Status fields on the session record

SessionStatusDetail now rides SessionRecord.status_detail, filled from
the Status frame by catalog::status_detail_of. The wait summary and
deadline arrive as SessionWait (id, summary, deadline_ms). The goal
line arrives verbatim as goal_line; the structured goal frames still
own the goal itself, and this is only the one-line summary the daemon
puts in /status. Background counts (shells, repls, agents, MCP ready
and failed) arrive as they were counted. Checkpoint availability maps
the daemon's on/off/unavailable words to Enabled, Disabled and
Unavailable, and any other word to Unknown rather than enabled. The
usable context limit and estimated context tokens ride along too,
because they are the same frame's facts and a zero or negative wire
value becomes None (unknown), never a reported zero.

Cache is carried as cache_read_last and cache_write_last: the usage of
the last assistant message, which is all Status reports, labelled as
last. No cache-hit rate is computed. Status offers no input-token
count for that last message (only cumulative totals), so a hit ratio
built from it would be a made-up number wearing a measured one's
clothes.

A record whose session reported no status carries status_detail None,
which means unknown, not zero counts. The tests are
session_status_detail_rides_the_record and
session_without_a_status_has_no_detail_not_zero_counts in
tests/catalog_surfaces.rs.

The remaining Status fields stay dropped, deliberately: the
autocompact trigger is core compaction policy rather than client
state; settings provenance explains where /status text came from and
means nothing outside it; mode of operation and tool style have no
neutral slot and travel with the agent definition; the steer and
deferred counts duplicate what the queue inbox already lists
authoritatively, and a copied count can only go stale.

## Model name, kind and limit: documented, not mapped

ModelInfo.name, kind and limit stay None for Amaretto. This is not an
oversight that a fuller daemon.status reply would fix. The wire type
carries the ref, variant names, the autocompact trigger, prompt
caching, vision and pdf, and nothing else. The daemon resolves a
context window internally when it builds the catalog and then does
not serialize it into daemon.status, and no display name or model
kind exists anywhere in the frame. Filling the name from the id
segment, or the limit from the autocompact trigger (a compaction
threshold, not a context window), would invent facts. The per-session
context limit does arrive on the session Status frame and is carried
in the status detail above, which is the honest place for a
session-scoped number. The pinned test is in
model_variants_ride_the_catalog_and_the_session_record, which now
asserts all three fields are None.

## Events that projected to nothing

Committed events now map live, and the undo, rewind, plan and
core-exit kinds also project into history. The live test is
dropped_daemon_events_map_to_neutral_changes and the history test is
checkpoint_family_projects_to_history_entries, both in
tests/fidelity.rs.

| Daemon event | Live neutral change | History entry |
|---|---|---|
| mcp-server-state | McpServerChanged (state word, detail, tool count) | none: the MCP catalog re-read owns the state |
| resource-started / resource-ended (proc, worktree) | ResourceChanged (kind, id, name or outcome) | none: the jobs list re-read owns it |
| resource-* (child) | ToolCalled / ToolFinished hint, as before | none |
| turn-note | TurnNote (source, reference, text) | none: a system-to-agent note, not transcript content |
| plan-proposed | PlanProposed (plan id, text, tool call) | System entry carrying the plan text |
| checkpoint | CheckpointTaken | none: snapshot bookkeeping; availability and the list carry it |
| undo (and redo) | CheckpointRestored | System entry naming the checkpoint restored |
| rewind | SessionRewound (turn, fork seq, new session, checkpoint) | System entry naming the turn and fork |
| sys.core-exited | CoreExited (exit code or signal, during_turn) | System entry naming the exit |
| sys.core-started | Reload | none |

Two kinds stay without a neutral event, named here rather than
papered over. plan-resolved has no slot: the proposal already reached
the client as PlanProposed, and its resolution is the outcome of the
proposal prompt, not a further transcript fact, so it remains an
Unknown live change. History projection likewise keeps turn-notes,
checkpoints, MCP state and resource starts out of the transcript on
purpose; each is carried live above, and each malformed payload still
becomes a diagnostic.

## Job identity and the forgettable shell

Bare daemon job ids repeat across sessions (p1 in each), so a listed
job now carries a session-qualified id, session#job, plus
JobInfo.session_id naming the owner. Cancel accepts the qualified
form and addresses the kill to that session directly, however many
other sessions hold the same bare id; a bare id is still accepted and
still refuses with a conflict when more than one session holds it.
Shell output and shell removal accept either form and strip the
qualifier for the daemon frame, whose shell_id stays bare. Subagent
jobs keep the child session id as their job id (already globally
unique) and gain the same session_id. The tests are in
jobs_shells_background_and_detach_lifecycle and
cancel_with_duplicate_job_ids_refuses_instead_of_guessing, the latter
now also cancelling by qualified id and proving the other session's
p1 survives.

A finished shell is not forgettable, and that is the daemon's call,
not the adapter's omission. The proto frame catalogue offers jobs
list, output, kill and detach, and shell run and kill, with no
forget, remove or purge frame anywhere in it. Sending an invented
frame name to get one would be worse than honest. A killed or
finished shell therefore stays listed as a finished job, exactly as
remove_shell already documented; when a forget frame lands upstream,
this is the one-line place it plugs in.
