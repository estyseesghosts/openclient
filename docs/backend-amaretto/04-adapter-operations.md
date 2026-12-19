# Adapter Operations: Diffs, Rewinds, Jobs, Shells and Session Editing

Every operation in this note is advertised only where the
behaviour is real and tested. That rule did most of the work.
Amaretto now answers diffs, checkpoints, rewinding, jobs,
shells and session editing with structured frames, and those
frames map onto the harness contract without scraping a single
rendered view. Where the contract is narrower than the frame,
the loss is named below instead of being papered over.

## Diff: advertised

`session.diff` answers with resolved checkpoint ends, per-file
status and counts, and structured hunks. The adapter sends the
message boundaries the harness names as a seq range, resolved
from a replay attach, and translates each file into a
`FileDiff`. The patch text is rendered locally from the
frame's own hunk headers and line kinds. That is the inverse
of parsing the `/diff` view, and nothing is scraped.

Two honest losses live here. Renames and type changes have no
word in the harness status enum, so they report `Unknown`
rather than claiming a plain modification. And when the daemon
truncates a patch at its size cap, files past the cut carry no
hunks while the file at the cut may carry only part of its
hunks; the frame has no per-file cut flag, so every
non-binary file in a truncated result reports `more: true`
rather than claiming completeness it cannot prove.

The test is `diff_maps_structured_hunks_and_unknown_shapes`
in `crates/backend-amaretto/tests/operations.rs`. It covers
the happy path, a boundary message resolved to `from_seq` in
the request frame, an unknown boundary refused as `NotFound`
before any diff frame is sent, and an unscripted session
answering unavailable as a server failure rather than an
invented empty diff.

## Rewind: advertised, as a fork

Amaretto rewinds by forking. There is no in-place restore and
no staged file revert on the daemon, so the connection reports
`RewindModel::ForkCheckpoint` and never pretends to stage
files. The harness staged words map onto adapter memory
instead. Stage resolves the reader's boundary message to the
first checkpoint of its turn and remembers it. Commit sends
that checkpoint to `session.checkpoint.rewind`. Clear forgets
it. A conflicting commit refuses with the blocking files
named, keeps the stage, and forks nothing.

The fork is never hidden, and it is also never an
invalidation. Commit attaches the forked session and folds in
its snapshot, even when this connection was never attached to
the source, and an attach failure surfaces as an error on a
fork that did happen rather than a successful outcome naming
no session. The daemon's `session.switch` notification
surfaces as `SessionCreated`, the closest honest harness
signal, so the runtime re-lists and the new session appears.
The source session stays live and readable under its old key,
exactly as fork semantics promise; the switch tells clients
where the rewound conversation continued, it does not retire
the original. What the harness cannot express is an
instructed switch to a specific session; there is no such
change variant, and inventing one here would claim the
runtime follows it.

Checkpoint listing has no harness trait method, so the
adapter offers it directly as `list_checkpoints` on the
connection, alongside `rewind_to_checkpoint` for callers that
hold a checkpoint id rather than a boundary. Both return the
daemon's own fields and outcome, conflicts included.

One limitation is worth stating plainly. The generic staged
confirmation flow in client-core prepares stages only for
harnesses whose rewind model stages files, so this adapter's
rewind is driven at the trait level and through its direct
methods, not through that confirmation UI. The diff preview
that UI shows does work here, since it rides on `Diff` above.

History revert is a separate seam, and this rewind is not it.
Conversation revert drops later turns and leaves every file alone,
advertised as `Feature::HistoryRevert` and served by
`ManagementBackend::revert_history`. Amaretto's rewind forks the
session and restores a checkpoint, which changes files, so it must
never be mapped to that operation. The daemon exposes no
conversation-only revert frame, so the adapter leaves the feature
unadvertised. If one appears, implement `revert_history` against it
and keep the fork-checkpoint rewind under `Feature::Rewind`.

The tests are `rewind_stage_commit_forks_and_the_switch_is_visible`
and `rewind_conflicts_keep_the_stage_until_cleared`, plus the
inherent listing and direct rewind test in the adapter's own
unit tests. Together they cover staging, the reported staged
state, the fork landing in the session list beside its source,
the switch event, a consumed stage refusing a second commit,
conflicts keeping the stage until cleared, and unknown
checkpoints and boundaries refused without guessing.

## Jobs and background tools: advertised

`session.jobs.list`, `session.jobs.output` and
`session.jobs.kill` map directly. Job status follows the exit
the daemon recorded: running, completed, cancelled for a
kill or signal, and error for a timeout or an unrecorded exit.
A finished job with no exit is an error, never a completion,
because some daemon deaths leave exactly that row behind.

Cancel carries one wart, and it is in the contract rather
than the daemon. `JobBackend::cancel` names only a job id,
while Amaretto addresses jobs per session and ids like `p1`
repeat in every session. The adapter remembers the set of
sessions holding each running job on this connection, and
more than one holder is a conflict: there is no qualified
target to kill, and guessing one would kill a stranger's job
silently. When it does not know, it probes the sessions it is
attached to, with the same rule, and a probe failure other
than a deleted session surfaces as that error instead of a
false `NotFound`. Finished jobs are pruned from the map when
observed finished, so it cannot grow forever or shadow a
later running job reusing the id.

Backgrounding tools rides the same detach frame the daemon
uses for its own promotion. `background_tools` lists running
jobs and detaches each still-running call by its numeric spawn
id. A job that is already a background job is left alone, and
backgrounding twice sends no second detach. There is no
separate per-call detach in the harness contract; that
blanket call is the trait method the contract offers, and it
is wired to `session.jobs.detach` as specified.

Subagents are jobs too, and the daemon's job list does not name
them. Its `session.jobs.list` answers only shells and calls, so
`list` appends the parent's child sessions, read from
`session.list` with the parent filter. Each becomes a job of kind
`subagent` whose id is the child's session id, whose title is the
child's label, and whose `child_session_id` names the child, so
the runtime's child watch and the client's open-child action use
it as they use an OpenCode subagent. Status comes from the
child's own state. A child whose core is starting, or whose turn
is running, waiting for an answer, or waiting on a registered
wait, is `running`. An idle child reports the reason its last
turn ended: `end_turn` is `completed`, `error` is `error`,
`interrupted` is `cancelled`, and any other reason is `unknown`,
never a guessed outcome. A child the connection is not subscribed
to is attached once to read that state, which subscribes it; a
subscribed child's live state is trusted, and its last turn is
read again only when its event seq has moved. Cancelling a
subagent job interrupts that child session, and the daemon
answers with an `interrupted` turn end for it. The daemon's
`resource-started` and `resource-ended` events for a child are
the spawn and end hints: they map to the same `ToolCalled` and
`ToolFinished` changes a tool call gives, so the parent's job
list is re-read at those moments. Other resource kinds, such as
processes, carry no job change.

The tests are `jobs_shells_background_and_detach_lifecycle`,
covering the list mapping, output paging by daemon offset,
unknown jobs as `NotFound`, cancelling a running shell and
the typed success of cancelling a finished one, and both
backgrounding passes, plus
`cancel_with_duplicate_job_ids_refuses_instead_of_guessing`,
which lists `p1` in two sessions and asserts the cancel
conflicts with zero kill frames sent. The subagent cases are
`subagent_children_list_as_jobs_with_their_lifecycle_word`,
`a_running_child_that_finishes_is_relisted_as_completed`,
`cancelling_a_child_job_interrupts_that_child` and
`child_spawn_and_end_are_the_parents_job_re_read_hints`.

## Shell: advertised, with a kill caveat

`session.shell.run` starts a user command as an ordinary
session job, and its output is read back through
`session.jobs.output`, exactly as for an agent-started shell.
Empty commands refuse before any frame is sent. Reads and
kills are session-addressed, so the directory argument the
contract passes is not consulted and says so in the code.

The caveat is removal. The contract's `remove_shell` promises
kill-and-forget, and Amaretto has no forget frame. The adapter
maps it to `session.shell.kill`, and the killed shell stays
listed as a finished job, because inventing a second list to
erase it from would be a lie the next list call exposes. The
test above asserts that finished row explicitly.

## Session editing: advertised

Rename, archive, unarchive and delete map onto their frames,
and the archived state is carried honestly. The harness
session filter has no archived flag, so the adapter asks the
daemon to include archived rows and reports `archived_at` as
`SessionRecord.archived` rather than hiding archived sessions
where nobody can see or restore them. Archived sessions
refuse attach with busy on the real daemon, so reading one
falls back to the list row that carries its metadata.

Archive and delete refuse on the daemon while any client is
attached, including this one. The adapter detaches its own
attachment first, which is the only attachment it may move,
and checks that detach result instead of assuming it. When
the daemon then refuses for another reason, a busy turn or a
second client still attached, the adapter re-attaches before
returning the refusal, so live events do not silently stop
for a session that was never archived or deleted. Everything
else refusal-shaped still surfaces as typed errors: a running
turn answers busy, and deleting a session that still has
children answers invalid request before anything is removed.

One partial success has no channel. Delete can commit and
still warn that a checkpoint shadow directory was orphaned.
The trait returns unit, so the warning cannot travel; the
delete itself did commit, and the doc here says so instead of
the code inventing an error for a deletion that happened.

The tests are `session_editing_rename_archive_unarchive_delete`
and `archive_and_delete_refused_by_another_client_reattach`.
The first covers the child refusal, a trimmed rename landing,
an empty rename refused with no frame sent, the detach frame
sent before archiving, archive and unarchive round-tripping
through the list and the busy-attach fallback, and a delete
that removes the session from the list and answers `NotFound`
afterwards. The second attaches a second client, asserts the
detach and re-attach frames around both refusals, and proves
the re-attachment is registered by receiving a broadcast.

## Refused: everything else

Agents, MCP, model and agent selection, inbox delivery
changes, file search, goals, native review, history revert
and usage limits stay unadvertised. Amaretto now has frames
for some of these, but each belongs to the conversation
surfaces another workstream owns, and advertising a feature
ahead of its tested mapping is the failure this note exists
to prevent. The refusal side is asserted in
`advertised_features_match_the_tested_surfaces`, which also
pins the fork-checkpoint rewind model.