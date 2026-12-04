# Phase A: conversation mapping analysis

This is design analysis for A3, not an implementation or an assertion of
parity. The existing store and its consumers still use OpenCode DTOs. The
required extraction and its acceptance conditions are in
[`phase-a-decoupling.md`](../../docs/codex-refactor/phase-a-decoupling.md).
The [general review standard](https://github.com/estyseesghosts/style-guides/blob/e20629c942d3d29ce5301bb417f07da60ff344ca/README.md),
[Rust guide](https://github.com/estyseesghosts/style-guides/blob/e20629c942d3d29ce5301bb417f07da60ff344ca/rust-style-guide.md)
and [Google Rust guide](https://google.github.io/styleguide/rust/) apply.

## Existing messages and required retained data

The source for the following mapping is
[`protocol-v2/src/message.rs`](../crates/protocol-v2/src/message.rs). Every
known message carries a native message ID and `MessageTime`: created,
first-token, streamed, completed and ran timestamps. The values are `f64`,
with all but created optional. Preserve the original values when translating;
`Message::created_ms` converts to integer milliseconds and is not a lossless
substitute.

| Wire family | Fields the semantic record must retain in addition to ID and time |
| --- | --- |
| User | Text and ordered attachment descriptors (`files`, currently arbitrary JSON). |
| Synthetic and system | Separate family, text and optional description. |
| Skill | Skill ID, display name and activating text. |
| Shell | Shell ID, command, status, optional exit value (currently arbitrary JSON), and optional output with text, cursor, size and truncation flag. |
| Assistant | Optional agent and model; ordered content; finish and raw finish; structured error; cost and usage. Model includes provider ID, model ID and optional variant. |
| Compaction | Status, reason, optional summary, structured error, cost, usage and flattened extra fields. |
| Idle | Outcome and optional structured error. |
| Agent selected | Current and optional previous agent. |
| Model selected and location switched | Distinct family and the common ID/time. |

Assistant content retains the exact part order. Text carries text; reasoning
carries text and optional created/completed timestamps; tool carries ID, name,
executed flag, state and time. Streaming retains partial input; running retains
input and metadata; completion retains input, ordered content and metadata;
error retains input, structured error, ordered content and metadata. Tool
content distinguishes text, file URI/MIME/optional name, and unknown. A tool
ID is unique within the message, not globally.

[`session.rs`](../crates/protocol-v2/src/session.rs) defines model identity,
usage (input, output, reasoning, cache read/write), and idle outcome.
[`error.rs`](../crates/protocol-v2/src/error.rs) defines structured error kind,
message, optional HTTP status, response body and retry delay.
[`compaction.rs`](../crates/protocol-v2/src/compaction.rs) defines compaction
status and reason. These semantics need neutral representations; importing the
wire definitions into the new store would leave the dependency in place.

## Reconciliation invariants

[`store.rs`](../crates/conversations/src/store.rs) owns an ordered vector,
message index, per-entry content revision, bounded native-event history and
dirty payload accounting. [`snapshot.rs`](../crates/conversations/src/snapshot.rs)
preserves locally newer entries when a read ticket predates streaming and keeps
the loaded prefix before the first overlap with a tail page. The native-event
deduplication identity, domain revision and read ticket have different jobs and
must not be conflated.

[`event.rs`](../crates/conversations/src/event.rs) applies text and reasoning
starts, deltas and final replacements by message and ordinal, plus tool input
and lifecycle changes by tool identity. A final text event replaces the
accumulated text. Preserve stable ordering and IDs through history reads,
streaming and deletion, and do not turn a turn-start into a visible assistant
item. Existing tests in [`tests.rs`](../crates/conversations/src/tests.rs)
cover delayed snapshots, ordering and tool lifecycle and must remain meaningful
after conversion.

## Choices to resolve before replacing the store

- User attachments, shell exit, tool input/metadata and compaction extras are
  arbitrary `serde_json::Value` today. A display string or a narrowed set of
  guessed fields would lose information. Choose a neutral typed value tree or
  a bounded opaque representation with explicit failure and truncation
  semantics; verify what consumers and persistence need before choosing bounds.
- Existing `Message::Unknown` and `AssistantPart::Unknown` variants discard
  their raw contents during decoding. Capture bounded diagnostic source data at
  the adapter boundary before this loss, without inventing transcript text.
  Decide how to identify an unknown record that has no valid native ID.
- Define item-to-message and optional turn membership so constructors and
  deserialization cannot combine identities from different sessions or turns.
  Several assistant items may belong to one turn and each needs its own
  identity and content revision.
- Specify how provider timestamps, errors, attachments and model settings map
  to neutral types without conflating absent, unknown and zero. Do not infer a
  provider model variant to be a different harness's reasoning effort.
- Add parity fixtures for every message family, multi-part order, event/read
  interleaving, stale tickets, duplicate IDs, missing starts, tool completion
  before input end, deletion, truncation, reconnect and retention. Measure the
  existing long-history and burst paths before and after; do not rebuild or
  clone the entire transcript per event.

No proposed mapping here establishes that an adapter, canonical domain store,
or serialization migration exists. A3 remains open until the source, tests,
and measurements demonstrate those outcomes.

## Initial translation boundary

`harness-api/src/conversation.rs` defines serializable conversation records and
qualified event targets; `backend-opencode/src/conversation.rs` translates raw
history rows and existing decoded transcript events. Focused tests cover the
known history and event families, unknown diagnostics, final replacement and
cross-server qualification. This code is not connected to HTTP, the existing
store, projection or runtime. Unknown enum spellings in otherwise known DTOs
and unmodeled fields are still lost, and this is not an A3 parity or extraction
claim. Complete the integration and the acceptance cases listed above before
using it as the authoritative conversation path.
