# Live State: Streamed Content Is Transcript Content

Amaretto's streamed frames are transcript content, not a separate
live channel. ADR-0007 (`adr/0007-streamed-content-identity.md`)
decides this: streamed text, reasoning, tool input and tool output
fold into identified transcript parts, and committed content replaces
them by identity. Provisional rows survive only for old cores that
send no message ids, and they are removed when the turn commits.

## What Amaretto sends

Live frames ride inside `live` notifications and have no
message or part identity (`proto/src/live.rs:10`).
`stream.start` begins a response. `stream.delta` appends text
to a block addressed only by `block_index` within that
response, with `block_type` of `text`, `thinking`, or
`tool_use`, the last carrying partial JSON and a tool name.
`stream.reset` discards everything since `stream.start` and is
used on retry. `tool.output` appends daemon-synthesized output
chunks for a running tool, capped at a 4 KiB tail.
`task.activity` sets or clears a background task line, eight
entries maximum. Blocks are capped at 256 KiB, tail-kept with
an ellipsis prefix. The fold lives in the proto crate precisely
so the daemon and every client keep identical state and cannot
drift, and the daemon sends the folded `LiveState` snapshot to
a client that attaches mid-stream, which its tests assert is
equal to the state attached clients accumulated
(`amaretto/crates/daemon/src/core_router.rs:656`). Live state
is never stored in SQLite. It is, by construction, not history.

## How OpenCode streaming works instead

Backend-opencode maps SSE deltas straight into the canonical
store. `server_events.rs` builds a `ContentUpdate` with
`streamed: true` for text, reasoning, and tool-input deltas,
carrying a translated `ConversationChange::TextDelta` or
`ToolInputDelta` addressed by session, message, and part. The
runtime applies it to the conversation store
(`runtime/src/supervisor/events.rs:573`), refreshes projection
incrementally, and even persists the message, because the
streamed fragment is addressed into a canonical part that
history will later finalize under the same identity.
Projection's `content_rev` is a fingerprint over the row's
heading, body, and status, so each delta moves the revision,
the row updates in place under `same_shape`, and renderers
repaint one row. The whole pipeline rests on identity:
OpenCode names the message and part up front, and the final
record fills in exactly that slot.

A `stream.delta` carries a block index and no id, so the adapter
addresses each streamed part by its message id and block index.
Once a core sends message ids, the committed `assistant-message`
replaces the same part by identity, not by a clearing rule. Cores
without message ids still need a row to stream into, so the
adapter creates provisional rows for them. Each one is removed at
commit and replaced by the committed entry. That removal is the
cost of the old-core path only, not of the happy path.

## The reset and retry cases

Walk the retry sequence through the identified design. The core
streams "Hel", resets, and streams "Hello" before committing.

`stream.reset` removes the in-flight parts of the attempt it
discards, by identity. The retry's parts carry the identity of
the message they belong to, so the discarded attempt is removed
rather than rewritten, and the reader never sees "Hel" replaced
in place under a reused identity. Because the parts live in the
canonical store, a client that attaches after the reset receives
the transcript with only "Hello" in it.

The commit case works the same way. `assistant-message` emits
`EntryReplaced` for the same message id, so committed blocks
take the slots of the streamed parts. Old cores without message
ids remove their provisional rows at commit, as described above.

`tool.output` maps to `ToolOutputDelta`, addressed by its tool
call id, as ADR-0007 revives that variant. `task.activity` is not
transcript content. It sets the session status line, outside the
transcript, and keeps its eight-entry cap in the adapter.

## Recommendation

Follow ADR-0007. In `backend-amaretto`, fold streamed deltas into
identified transcript parts keyed by message id and block index,
and emit the existing `ConversationChange` variants for them. Keep
the caps the proto fold sets: 256 KiB per block, 4 KiB of tool
output tail, and eight task activity lines. Projection and the
conversation store see streamed content as ordinary transcript
content, and persistence stores it like any other entry.

Two consequences follow. First, the adapter still folds inbound
frames, because Amaretto's daemon sends folded state on attach and
the adapter is that daemon's client. Second, anything Amaretto
commits to its log is canonical. A frame that carries a message id
is transcript content with identity. A frame without one is a
provisional row for an old core, and it is removed at commit.

## Addendum: the neutral live surface as implemented

This addendum records the neutral live surface as it was built. ADR-0007
(Decision 2) removes the `Live*` variants it describes from `ServerChange`,
so read it as history. The adapter folds live frames as before, and
each frame also becomes one ephemeral `ServerChange` in arrival
order, carrying the running turn when a turn-started event named
one and None after attaching mid-turn or after the turn ends.
Nothing here enters projection, the conversation store, or
persistence; a consumer paints a live region from these and the
committed entry replaces it. Wiring the runtime snapshot and
the Margarita live region is a separate workstream.

activity maps to LiveActivity, with None clearing the line.
stream.start maps to LiveStreamStarted and stream.reset to
LiveStreamReset. A stream.delta with block type text maps to
LiveTextDelta as answer, thinking maps to LiveTextDelta as
reasoning, and tool_use maps to LiveToolInputDelta carrying the
partial input and tool name when sent. There is no live tool
started or finished frame and no live usage figure in any
variant: the committed tool events settle the call and the
committed assistant entry carries usage. tool.output maps to
LiveToolOutput under its native tool call id, and task.activity
maps to LiveTaskActivity, with None clearing that task. The two
compaction frames keep their existing compaction changes.

Two cases stay deliberately unmapped, and both are tested. A
stream.delta whose block type is none of text, thinking, or
tool_use becomes Other: no neutral kind renders it, the adapter
fold still tracks it, and the committed entry carries it
canonically. A live or view frame that decodes to no session,
or a live kind this build does not know, becomes Undecodable
instead of reading as success.

View frames follow the same shape. A diff view with a known
running turn and a non-empty body is that turn's TurnDiff.
Every other view, text views included, becomes CommandOutput
with its kind, title, body, and metadata in neutral form, so a
core command answering with a text view still reaches the
client. A diff view naming no known turn is CommandOutput of
kind Diff rather than an invented turn.
