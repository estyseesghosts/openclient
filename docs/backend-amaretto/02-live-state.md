# Live State: Adapter Folding, Not Provisional Projection Rows

Amaretto's ephemeral live frames should be folded inside the
adapter and surfaced as ephemeral snapshot state, never as
provisional entries in projection. That is the decision. The
live fold already exists, is shared, and is capped
(`amaretto/crates/proto/src/live.rs`). Projection has no concept
that matches it, and forcing one in would corrupt the two
invariants projection depends on: stable row identity and a
persisted canonical store.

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

Amaretto names nothing up front. A `stream.delta` has a block
index and no id. The committed `assistant-message` that ends
the stream carries its own IR blocks with provider-assigned
identities the adapter cannot predict from live frames. So
provisional projection entries would be invented ids that the
committed row cannot reuse. At commit, every provisional row
is removed and a differently-identified row inserted. That is
flicker, scroll movement, and broken copy and search anchors,
every turn, forever. It is the entire cost of the provisional
option, paid on the happy path.

## The reset and retry cases

Walk the retry sequence through both designs. The core streams
"Hel", resets, and streams "Hello" before committing.

Under adapter folding, `stream.reset` clears the block list in
the folded state, the next delta rebuilds block zero, and the
snapshot the client renders simply stops showing "Hel". No
row ever existed, so nothing is retracted, nothing was
persisted, and a client attaching after the reset receives the
folded state with only "Hello" in it. This is exactly the
proto fold's tested behavior
(`live.rs` test `stream_reset_discards_the_first_attempt`).

Under provisional projection, the "Hel" delta creates a
provisional row. The reset has no canonical expression: there
is no retract-a-part change, only `EntryRemoved` or
`TextFinalized` with replacement text. Emitting a removal
makes the row vanish and reappear under a new identity for the
second attempt, and if the entry was persisted on the way in,
as OpenCode's streamed path persists, the discarded attempt
can leak into the local store and search until a history
re-read reconciles it. The `content_rev` fingerprint makes
this worse, not better: replacement text under the same
identity would silently rewrite what the reader already saw,
which is precisely what a retry is telling the truth about not
having happened.

The commit case is the mirror image. `assistant-message`
clears blocks and activity in the fold, `tool-result` drops
that tool's tail, and `turn-ended` clears everything
(`proto/src/live.rs` `on_event`). Adapter folding applies
those clearing rules to ephemeral snapshot state, and the
canonical rows arrive through the normal committed-event path
with proper identities. Provisional entries would need the
same clearing expressed as removals, synchronized against
insertions, for every turn ending.

`tool.output` and `task.activity` split the same way.
`tool.output` is a tail of a running tool whose canonical
identity exists, so in principle it could map to
`ToolOutputDelta`. But its 4 KiB tail cap is a live-state
rule, and the canonical store would accumulate the full output
append by append, with projection clipping display to 2,400
characters while the store retains everything. Folding keeps
the cap where Amaretto put it. `task.activity` has no
canonical counterpart at all. It is an activity line, eight at
most. Provisional projection would need a new item kind to
hold it, and then a removal rule for when the task ends.

## Recommendation

Fold inside `backend-amaretto`, reimplementing the proto fold
rules exactly: block append by index, tail caps at 256 KiB and
4 KiB, task activity capped at eight with oldest dropped,
`stream.start` and `stream.reset` clearing blocks, and the
`on_event` clearing side effects on commit. Expose the result
as ephemeral state on the session view snapshot, next to
`revision` and `transcript_revision`
(`runtime/src/snapshot.rs:461`), driven by a new neutral
`ServerChange` variant or an adapter-owned live channel, and
gone when the connection epoch changes. Renderers may paint a
live region from it or ignore it. Projection, the conversation
store, and persistence never see a live frame.

Two consequences are worth stating plainly. First, the adapter
must fold anyway, because Amaretto's daemon sends folded state
on attach and the adapter is the client of that daemon. The
provisional option would not remove the fold, it would
duplicate it in projection with worse semantics. Second, the
exceptions prove the rule: delegated prompts and approvals
already travel as committed `ServerChange` events in both
harnesses, and `question-asked` inside a script is a committed
event too. Anything Amaretto commits to its log is canonical.
Anything it frames as live is not, and the word "live" in its
protocol is doing honest work. Believe it.
## Addendum: the neutral live surface as implemented

The recommendation above is now implemented up to the neutral
event surface. The adapter folds live frames as before, and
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
