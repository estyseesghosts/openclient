# Streamed content ordinals (A1)

## Cause

OpenCode's stream publisher (`packages/core/src/session/runner/publish-stream-event.ts`)
numbers text fragments and reasoning fragments with **independent** counters:
`text` and `reasoning` each own a `fragments(...)` instance with its own
`nextOrdinal`. Both kinds therefore legitimately start at ordinal 0 for the
same assistant message, and their deltas interleave in arrival order
(`session.reasoning.started` ordinal 0, then `session.text.started` ordinal 0,
then deltas for both).

The canonical store assumed one shared ordinal space across kinds, so the
second kind at ordinal 0 was rejected as
`content ordinal 0 has an inconsistent part kind`, the runtime set
`last_error`, and a history-tail reconcile was spent mid-stream. The final
text was correct, but the user saw a red error notice.

Turn-qualified items (Codex) use a single shared counter across kinds
(`summaryIndex`), so their ordinal names the parts slot directly and keeps
the original strict behaviour.

## Fix

`ConversationStore` resolves a streamed fragment through a per-kind ordinal
map for message-identified items: each kind's ordinal sequence owns slots in
the parts vector in arrival order, and snapshot replacement rebuilds the map
from the canonical parts (the k-th part of a kind owns ordinal k). Bounded
gaps within one counter still fill unknown slots; `SparsePartGap` and
`OrdinalTooLarge` bounds are unchanged. A tool event over streaming text is
still rejected and still reconciles through the history tail; when that tail
succeeds, the stale `conversation update rejected` text is cleared from
`last_error`.

## Diagnosis

Set `OPENCLIENT_RECORD_EVENTS=<path>` (and optionally
`OPENCLIENT_RECORD_SESSION=<sessionID>`) before starting a client to append
raw `protocol_v2::EventEnvelope` JSON lines for one session to a file.
Recording is off by default and writes only to the named path; treat the
file as private transcript data.
