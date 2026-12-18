# Unwrapping Amaretto Script Calls into Canonical Tool Calls

Unwrap Amaretto nested calls as sibling tool calls next to the
`execute` parent, keyed by a synthetic id built from the three
ids Amaretto already guarantees. That is the design. The parent
row stays, the nested calls become first-class canonical calls
in the same assistant entry, and projection's existing adjacency
folding does the grouping for free. The alternative, hiding
nested calls inside the parent's metadata, would fight every
consumer projection already has: classification, labels, diffs,
the inspector, and search all read flat tool calls.

The evidence lines up cleanly. Amaretto's core logs
`script-call-started` and `script-call-result` events that are
never `tool-started` or `tool-result` (decision D4 in
`amaretto/crates/proto/src/events.rs:618`). Nested calls are,
by design, not transcript events in Amaretto's own client: they
live in the live region only, never reach scrollback
(`crates/client/src/render/events.rs:450`), and collapse into a
one-line tally on the `execute` result (`:919`). OpenClient
wants the opposite default. A Margarita reader should see that
the script read three files and ran one shell command, with the
same rows an OpenCode session would produce. So the adapter
unwraps.

## Inputs the adapter actually has

`ScriptCallStartedPayload` carries `parent_call_id`,
`script_id`, `call_id` (`sc-<n>`, counting from 1 per script),
`name`, and `ui` title and summary
(`amaretto/crates/proto/src/events.rs:621`).
`ScriptCallResultPayload` adds `is_error`, `content` (preview
text, capped at 16 KiB by the writer), `synthetic`,
`duration_ms`, and a result `ui` with summary, body kind, and
body (`:637`). Two absences shape the whole design. There are
no call arguments on either event. And `call_id` alone
identifies nothing: the same `sc-1` in two scripts is two calls,
which Amaretto's own invariant checker had to learn explicitly
(`events.rs:1182`).

## Identity, ordering, and the exactly-one-result rule

The synthetic tool call id is
`{parent_call_id}/{script_id}/{call_id}`, verbatim. All three
parts are persisted in the event log, so the id is stable across
replay, reconnect, and history reload. That stability is the
hard requirement. Projection keys rows by transcript item
identity derived from message and tool ids, and `content_rev`
is a fingerprint of row content (`projection/src/projector.rs`),
so a nested row whose id changed between live delivery and
replay would read as one row removed and another inserted.

Ordering is event sequence order, which for nested calls means
`script-call-started` order. Results can complete out of order
when a script runs parallel-safe calls concurrently, and that
must not reorder rows. The native client gets this right by
appending on start and only marking status on result
(`amaretto/crates/client/src/app.rs:537`). The adapter does the
same: a nested call enters the entry at its started seq, and
its result only settles it.

Exactly one result per nested call is Amaretto's own invariant,
and the adapter should enforce the same reading the proto
validator uses. Pair on `(script_id, call_id)`. The first
result wins. A second result for the same pair is a
`DuplicateScriptCallResult` violation in Amaretto's checker
(`events.rs:1211`), and in canonical terms it becomes a
`Diagnostic` entry, never a second settled row. A started call
with no result when the parent `execute` result arrives settles
as failed and synthetic, with content "Interrupted before this
call completed." That mirrors what Amaretto's core itself logs
on interrupt, so adapter and core agree even if the adapter
sees the parent end first. A result with no started call, which
happens when a client attaches mid-script, synthesizes the row
from the result alone, as the native client does
(`app.rs:562`), and marks provenance in metadata. A nested call
outside its parent's started-to-result window is a
`ScriptCallOutsideParent` violation upstream and a diagnostic
downstream, not a row.

## Status and content mapping

`is_error: false` becomes a completed canonical call whose
content is the result `content` text. `is_error: true` becomes
`ToolState::Error`, with the error message taken from `content`
first and `ui.summary` second, because `content` is the
model-visible text and the summary is the one-liner. The
`synthetic` flag rides along in metadata rather than changing
the status: a synthetic success is still a success the reader
saw, and a synthetic failure is still a failure, but the
inspector should be able to say it was manufactured during
recovery. `duration_ms` goes into metadata too. Projection
already renders duration for shell rows from a sibling field,
and stuffing Amaretto's number into the canonical call keeps
the door open without inventing a schema.

The parent `execute` call keeps its own `tool-result` row,
category `Code`, exactly as `classify("execute")` already maps
it (`projection/src/tools.rs:137`). Its body stays the script
source and outcome summary, which is what Amaretto's native
client renders. One wrinkle deserves a decision. Projection
summarizes by category over all children, so an unwrapped
execute with three reads and a shell summarizes as "Ran 1 code
script, read 3 files, ran 1 shell command." That is honest and
arguably ideal. The cost is that the code-script count is
noise next to the real work. The recommendation is to accept
it. Suppressing the parent from the summary would need a
projection special case, and special cases in the summarizer
are how counts start lying in other sessions.

## The missing-arguments problem

Neither script-call event carries arguments, and projection's
value extraction reads arguments everywhere: `tool_path` looks
for `filePath`, `path`, `file`, `fileName` (`tools.rs` at
`tool_path`), labels read `command`, `pattern`, or `path` by
category, and `edit_diff` synthesizes a patch from `oldString`
and `newString` input keys or takes a server patch from
metadata. An unwrapped nested call with null input gets a bare
label like "read_file" and no diff.

Amaretto now sends the diff as a typed value. The result frame's
`ui.diff` (amaretto nuvywxuu) carries the file changes, and the
adapter maps it straight to `FileDiff` values with no text
parsing. Nothing rebuilds a diff from the display `ui.body`, so
the old `parse_edit_diff` route is gone, and the `@@ <rel>` body
is display text only.

Input is the part Amaretto does not type. Neither script-call
event carries arguments, so the adapter synthesizes a minimal
input object for nested calls and for the started input of a
top-level call. `synthesized_input` recovers only `path`,
`pattern`, or `command` from `ui.summary`, and it never builds
`oldString` or `newString` from the body. A summary that reads
"edited <rel> (+n -m)" gives its path, and a started summary is
the path itself. Anything else is left empty rather than guessed.

This is a known gap, not a fix. Amaretto sends no typed nested
input, so the summary is the only source, and a nested call
shows a path or command label and nothing more. Closing it needs
the server to type the nested arguments; it is tracked as ledger
item B3.

The same argument-translation duty applies, with real arguments
this time, to top-level Amaretto calls translated from history.
Amaretto's `edit_file` takes `old_string` and `new_string`.
Projection reads `oldString` and `newString`. The adapter
renames keys when it builds canonical input. `read_file`,
`write_file`, and `shell` survive unchanged because `path`,
`content`, and `command` already match.

## Name mapping

Projection classifies by exact tool name, lowercased
(`tools.rs:137`). Amaretto's catalogue names
(`amaretto/lisp/plugins/*.lisp`, `:name` declarations) mostly
do not match. The adapter renames at translation time and
records the original in metadata as `amaretto_name`, so the
inspector can always show what the harness actually called it.

| Amaretto catalogue name | Canonical name | Category after rename |
|---|---|---|
| `read_file` | `read` | Read |
| `write_file` | `write` | Edit |
| `edit_file` | `edit` | Edit |
| `glob` | `glob` | Search (already matches) |
| `grep` | `grep` | Search (already matches) |
| `shell` | `shell` | Shell (already matches) |
| `webfetch` | `webfetch` | Web (already matches) |
| `agent` | `agent` | Delegate (already matches) |
| `ask_user` | `ask_user` | Other |
| `wait` | `wait` | Other |
| `read_tool_result` | `read_tool_result` | Other |
| `shell_output`, `shell_list`, `shell_kill` | unchanged | Other |
| `repl_start`, `repl_send`, `repl_read`, `repl_stop` | unchanged | Other |
| `compact`, `diff`, `undo`, `redo`, `rewind`, `propose_plan`, `skill` | unchanged | Other |
| MCP tools (`mcp.<server>.<tool>` path, catalogue entry name) | entry name unchanged | Other, unless the server is in the known-servers set |

Four names degrade to `Other` in ways that will be visible.
`ask_user` is the worst: a nested question is a first-class
interaction in Amaretto, relayed through `question-asked` and
`question-answered` events with their own prompt ids, so the
tool row degrading is acceptable only because the question
itself arrives through the interaction channel. The `shell_*`
family reads as miscellaneous other tools when it is really
shell work inspecting background processes, and the `repl_*`
family likewise. And `read_tool_result` is a read of a spilled
result blob, which a reader will experience as an unexplained
other-tool row.

Widening `classify` with prefix rules (`shell_*` to Shell,
`repl_*` to Shell, `read_tool_result` to Read) would fix three
of those at once. The recommendation is to widen it, carefully:
exact matches first, then the three Amaretto prefixes, with a
test per prefix. The summarizer's MCP attribution already shows
the pattern for handling a name that is really a namespace.
What should not happen is renaming `ask_user` or `wait` into a
category they do not belong to. They are Other because
OpenClient has no questionnaire or wait category, and that is a
vocabulary gap to record, not to paper over.

One more boundary. The catalogue excludes `execute`,
`mcp_call`, and `mcp_search` by construction, and MCP entries
reach scripts as `tools.mcp.<server>.<tool>` while the event
always carries the catalogue entry name, never the JS path.
So the adapter never sees `mcp.…` dotted paths in `name`, and
the MCP row in the table above is priced on the entry name plus
the known-servers set, the same rule `summarize_with` already
applies to top-level calls.

## Recommendation

Unwrap in the adapter, at event translation, into sibling
canonical calls with ids `{parent}/{script}/{call}`, ordered by
started seq, settled by first result, renamed through the
table above, with synthesized `path` and `oldString`/`newString`
input for nested edits. Keep the parent `execute` row as Code
and accept its summary count. Widen `classify` for the `shell_*`,
`repl_*`, and `read_tool_result` names. The result is that an
Amaretto script session and an OpenCode session with the same
tool activity produce the same transcript, which was the point
of a shared projection in the first place.
