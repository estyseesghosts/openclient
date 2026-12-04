# ADR 0004 - Incremental transcript refresh

- **Status:** accepted (approved 2026-11-27; see the approval review below)
- **Date:** 2026-11-27

## Problem

A single streamed text delta on a 10,000-message conversation costs 74-82 ms
p50 (`streamed_delta_10k`). The audit assumed `Projection::refresh` dominated
that time. The 8a isolation does not support that premise
(`docs/bench-cleanup2-8a.txt`, release, 64 iterations):

| Step | p50 | Share |
|---|---:|---:|
| `apply_event` + `Projection::refresh` | 31.77 ms | 38.6% |
| published-slice copy | 0.32 ms | 0.4% |
| presentation pass (residual) | 50.18 ms | 61.0% |

`refresh` still walks every message, rebuilds the index and the removal set,
and re-runs the tool merge over the whole item collection. The presentation
pass is larger because `TranscriptState::apply` clones the retained row prefix
(`self.rows[..cut.row].to_vec()`) and rebuilds the 10,000-entry signature cache
and source set on every delta, although only two rows are rebuilt.

`ConversationStore` exposes only a whole-store revision, a full message
iterator and per-message revisions (`crates/conversations/src/store.rs:55`,
`:67`, `:82`). There is no way for a consumer to learn which messages changed
without walking every message.

## Decision

1. **Store change log.** `ConversationStore` gains one additive reader:

   ```rust
   pub struct StoreChanges {
       /// Messages whose canonical content changed since the last drain.
       pub updated: Vec<MessageId>,
       /// Messages whose position in the store changed.
       pub moved: Vec<MessageId>,
       /// A change the log cannot express; the reader must walk the store.
       pub full_rebuild: bool,
   }

   pub fn drain_changes(&mut self) -> StoreChanges;
   ```

   The log is append-only between drains and monotonic per store. Every
   mutation records its own effect (`apply_event`, `apply_snapshot`,
   `deliver_message`, reorder). Duplicate events add no entry. A snapshot
   merge, a reorder or any bulk replacement sets `full_rebuild`, because
   order is part of the projection's contract. The runtime actor is the only
   drainer, on its own thread; there is no shared mutable log.

2. **Per-message row ranges.** `Projection` keeps
   `message_rows: HashMap<MessageId, Range<usize>>` beside the published
   item vector. `drain_changes` yields the messages to re-project; their
   cached rows are replaced and spliced at the recorded range, and every
   later range is shifted by the length delta. Untouched rows keep their
   `Arc` and their index entry. Messages without an id still rebuild on
   every refresh; 8a did not isolate them, so they are out of scope here.

3. **Tool-run merging at the boundary.** A merge run spans only rows whose
   tool-only messages are adjacent, so a splice recomputes exactly the run
   that contains the changed row: walk backwards and forwards from the splice
   point while rows are mergeable `ToolGroup`s, then emit that run once with
   the rule 8b implementation. A run of one keeps its original `Arc`.

4. **Publication copy.** `supervisor::refresh_projection` may keep
   `Arc::from(projection.items().to_vec())`. It measured 0.32 ms (0.4%), and
   an immutable `ActiveConversation` slice is the renderer contract. Sharing
   slices across publications would require a chunked or rope-like item
   container; that is not justified by the measurement.

5. **Presentation reuse (required companion).** The projection change alone
   leaves the dominant cost untouched. `TranscriptState` must stop cloning
   untouched rows: store rows as `Arc<PresentationRow>` (row content is
   already immutable between applies) so the retained prefix copy is a
   reference-count increment, and update the signature cache and source set
   incrementally from the same `ChangeSet` it already receives. **Already
   satisfied in the current tree:** `crates/presentation/src/transcript.rs:310`
   stores `Vec<Arc<PresentationRow>>`; what remains is the signature/source-set
   update and the removal of the prefix clone at
   `crates/presentation/src/transcript.rs:549`. This is a
   `crates/presentation` boundary change and lands as its own reviewed
   commit after the projection change.

## Alternatives considered

| Alternative | Why not |
|---|---|
| Keep the full walk and optimize constants | The walk is O(transcript) per delta by construction; the measured 31.77 ms is already the cheap path. |
| Cache by `Arc` pointer identity only | A streamed delta replaces the message's parts in place; pointer identity does not reveal content change, and a missed update leaves a stale row. |
| Rebuild only the last message | A late event, a reconciliation merge or an older-page prepend can change any message; correctness would depend on arrival order. |
| Rope/chunked item container for publication | Removes a 0.32 ms copy at the cost of a new container type and every consumer; not justified. |
| Watch the store revision and diff snapshots | Still O(n) and allocates a second transcript; the store already knows what changed. |

## Consequences

- `conversations`, `projection`, `runtime` and `presentation` change together.
  `runtime` keeps its single serialized actor; nothing new is shared.
- `ChangeSet` contents, `TranscriptItemId` and `content_rev` semantics are
  unchanged, so `PROJECT-RULES.md` rule 14 and the conformance trace stay
  valid.
- A bug in the log (missing entry) would show stale rows. The `full_rebuild`
  escape hatch and the conformance replay are the safety net; the log is
  derived from the same mutations that already bump revisions.

## Rollback

The log is additive. Reverting `Projection::refresh` to the full walk (and
ignoring `drain_changes`) restores today's behavior with no stored-format
change; the store log then goes unused. The presentation companion is a
separate commit and reverts independently.

## Tests

- Rule 14: update one part of one message; assert every other published row
  is `Arc::ptr_eq` with its previous row and that only the changed row's
  revision moves.
- Append, prepend (older page), remove and reorder: each splices the expected
  ranges; `full_rebuild` reproduces the conformance trace exactly.
- Duplicate and out-of-order events: the log entry is idempotent or forces a
  rebuild; no row is emitted twice.
- Reconcile after an overflow: the rebuild path publishes the same items as
  the full walk on the same fixture.
- `merge_tool_run_1k` stays at its 1.46 ms p50 and a delta inside a 1,000-row
  run recomputes one run, not the transcript.
- Acceptance on the reference machine: `streamed_delta_10k` p50 below 30 ms
  (refresh below 5 ms, presentation below 10 ms, copy unchanged), measured
  with `docs/bench-cleanup2-8a.txt` as the baseline.

## Approval review

Reviewed against the working tree before implementation:

- `TranscriptState` already stores `Vec<Arc<PresentationRow>>`; the remaining
  defect is the prefix `to_vec()` plus rebuilding `item_cache` (the signature
  cache) and `all_sources` on every apply.
- `item_signature` hashes every child id/status. A changed child always changes
  the owning message's `content_rev` fingerprint, so the cache can store
  `content_rev` directly and skip the per-row hash. Shell-output and detailed
  mode already disable the incremental cut.
- `Projection::refresh` already reuses per-message rows by
  `ConversationRevision`, but clones each cached row vector and re-merges the
  whole transcript on every refresh. The change log therefore targets the
  remaining walk and merge.
- Store ordering is server order. A `moved` entry is treated as a full-rebuild
  fallback in the first implementation; correctness outranks a rare prepend
  optimization. The conformance replay and existing revision tests remain the
  safety net.
- The 0.32 ms publication copy stays as-is, as the ADR requires.

## Measured basis

`docs/bench-cleanup2-8a.txt` (split) and `docs/bench-cleanup2-8b.txt` (merge
fix). Both used the fixed `coding_messages(10_000)` fixture, release profile
and 64 iterations on the same machine as the cleanup-2 baseline.

## Amendment 2026-12-03 - chunked publication

Workstream 01 (S9) requires replacing all-row publication with changed chunks.
That supersedes decision 4 and the "rope/chunked item container" row in the
alternatives table above. The earlier estimate treated the copy as 0.4% of one
delta, but it is paid on every publication, including a single streamed token,
and it grows with transcript length: 0.300 ms p50 / 0.338 ms p95 for 10,000
rows, measured in `docs/shared-core-repair-ledger.md`.

`supervisor::refresh_projection` now publishes
`projection::TranscriptRows`, a chunked immutable row sequence. A one-row change
rebuilds at most one 256-row chunk and reuses the rest; unchanged publications
keep the same revision identity. This is a breaking change to the public
`ActiveConversation::items` and `SessionViewSnapshot::items` fields. The client
migration is specified in
[`docs/chunked-row.md`](../../docs/chunked-row.md); the core stays
renderer-free.

The unchanged parts of decisions 1-3 and 5, and every row identity, ordering and
`content_rev` guarantee, remain as accepted.

