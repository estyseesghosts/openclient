# Repair Gates for the Amaretto Dialect

Most of the gating this note describes was already on `main` when the
repair started. The `MentionDialect` and `PromptPolicy` values, the
`RewindModel` split, `resolve_with_inbox`, the `Feature::Inbox` refusal
in the coordinator, and the `/effort` and `/queue` hiding rules all
landed with the earlier classification work. What was left was the
ungated residue: unconditional entry points that still let a caller
build another harness' wire data, a staged confirmation living in the
neutral crate, a queue constructor with no gate on it, and a local
command list that hid `/effort` and `/queue` but showed `/rewind` and
`/revert` on every harness. That residue is what this stack removes.

## The mention stack

The tokenizer, the path ranking, and the byte and UTF-16 offset
conversions stay in `client-core`, exactly as classified. Everything
that turns a typed reference into server wire data now takes the
harness' reported dialect: `reference_uri_with_dialect` and
`draft_references_with_policy` are the only public doors, and the
unconditional `reference_uri` and `draft_references` wrappers
are gone, and `server_file_uri` lost its crate re-export.
`with_line_range` is crate-private now, since appending
OpenCode's `start`/`end` query is OpenCode dialect and nothing
outside the crate needs to do it.

A plain-text harness fails closed on every door. Building a URI under
`MentionDialect::PlainText` is a `NoUriDialect` error, extracting
references yields nothing, and `server_file_uri_with_dialect` returns
`None`, so the caller sends the typed text unchanged and attachments
travel as blobs. The tests pin both sides: the plain-text policy
extracts no files and no agents, and the policy the OpenCode backend
reports still builds URIs with the line-range query and UTF-16 spans.

## Rewind

`rewind.rs` in `client-core` keeps only the neutral half now. It
holds the boundaries, the selection, and the read-only preview, and
it reports a revision token plus whether the preview has been shown.
It carries no harness model and captures no confirmation.

The staged half moved to `backend-opencode` as `StagedConfirmation`.
Capturing one requires a shown preview and a staged-files rewind
model, and a captured confirmation stops holding as soon as the
revision or the selection moves. A fork-checkpoint harness like
Amaretto has no stage behind its confirmation, so it simply never
captures one. The coordinator does not take the confirmation's word
for any of this. `prepare_revert_stage` re-checks the review, the
boundary, the shown preview, and the harness' reported rewind model
before preparing, and refuses outright on a model that does not
stage files, even one that also reports `Feature::Rewind`. Commit
and clear go through the same model gate. The caller still captures
the confirmation from the OpenCode backend, which is the shape a
frontend follows, but preparation holds its own line. `redo_clears`
in `history_choice` was already gated on the staged-files model and
stays as it was.

## The queue family

The coordinator prepares queue mutations behind one gate, the
`Feature::Inbox` refusal in `require_feature`. The plain
constructor is crate-private and reachable only past that gate, and
the public `new_gated` remains the gate for anyone constructing
directly. `OperationKind` and
`QueueMutation` already named their gates, and `composer_action`
already collapsed Queue onto Steer without an inbox, so those needed
tests rather than surgery.

One deliberate exception, and it is worth stating plainly. `/steer`
is not gated on `Feature::Inbox`. Steering into the running turn is
the operation a harness without a durable inbox performs instead of
queueing, so hiding it there would hide the one delivery path
Amaretto has. `/queue` is the gated command, and the tests now
assert both halves: with no inbox, `/queue` hides and refuses while
`/steer` stays in the list and still classifies.

## The local command list

`CommandVisibility` gained `has_rewind`, so `/rewind` and `/revert`
hide until the harness reports staged rewind, the same conservative
default `/effort` and `/queue` already had. The default visibility
now hides all four, and a harness that reports variants, an inbox,
and rewind shows all four. The feature each command names was
already recorded on `LocalCommand::feature`, and classification and
`supported_commands` already refused on it, so the list, the
classifier, and the visibility facts now agree. `/goal` stays out of
the local vocabulary entirely: it belongs to the server catalog,
shown only when the harness reports a native goal model.

## What this stack touched beyond the two crates

`tools/core-consumer` is a test consumer of these crates, and two of
its scenarios used the APIs that moved, so it follows the new
composition explicitly. That is the only change outside
`crates/client-core`, `crates/backend-opencode`, and this note. No
harness-api type moved, because the types the gates needed were
already there. `backend-amaretto` is untouched, as instructed, and
it needed nothing: it already reports a plain-text prompt policy and
offers neither the inbox nor staged rewind, so every gate above
already fails closed for it.

## Known pre-existing failures

Three failures pre-date this stack and reproduce on clean `main`.
Workspace clippy with `-D warnings` fails on dead-code errors in
`platform-api`. Four `local-service` CLI-detection tests fail.
And under `--no-fail-fast`, `protocol-v2`'s
`operations::tests::retained_v230_fixture_keeps_its_original_hash`
fails. None of those crates is touched here, and none is fixed here,
because each belongs to its own owner. Everything this stack
touched verifies clean.
