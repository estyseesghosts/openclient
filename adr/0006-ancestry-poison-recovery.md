# 0006: Ancestry poison recovery

## Decision

`AncestryVerifier::lock` recovers a poisoned mutex with
`PoisonError::into_inner` instead of propagating poison. This is an
exception to the Rust style guide rule "never reach inside a poisoned
mutex", recorded here per PROJECT-RULES.md rule 15.

## Problem

The verifier cache (`evidence` and `in_flight` maps) is shared across
concurrent `verify` callers behind one `std::sync::Mutex`. If a caller
panics while holding the lock, every later caller would fail forever if
poison were propagated, even though the panic did not corrupt the maps:
critical sections only insert, remove or look up whole entries, and no
section maintains an invariant spanning two entries unsafely.

## Alternatives

- Propagate poison as `Unresolved`. `invalidate` and `clear` have no
  error channel, so this would need a new public verdict variant and
  would still leave those sync methods unable to forget evidence.
- Use a lock crate without poisoning. This changes the dependency
  surface for one guard site and does not match the rest of the crate.
- Recover with `into_inner`, guarded by the checks below.

## Tradeoffs and safeguards

Recovery is safe here only because: evidence is tagged with its
connection epoch and re-checked on every use, so a half-written entry
from the wrong epoch is discarded; and caching after a read is gated
on the in-flight cell still being named (`insert_proven`), so entries
left by a panicking caller cannot resurrect invalidated evidence. The
cost is that a panicking caller's partial update is accepted rather
than surfaced; ancestry verdicts can only become Unresolved, never
Verified, from such state.

## Rollback

Replace `into_inner` recovery with a poison-propagating lock: `link`
returns `Unresolved`, and `invalidate`/`clear` become best-effort
no-ops on poison (or gain a fallible variant). No persisted state
depends on the recovery choice.

## Tests

`insert_proven` unit tests in `crates/runtime/src/ancestry.rs` pin the
generation gate that makes recovery safe. The poison path itself is
the documented exception and has no dedicated test.
