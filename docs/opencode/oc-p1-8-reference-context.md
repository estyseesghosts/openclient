# OC-P1-8: reference and context sources

**Status:** decided, documentation only. **Gate:** Decision. **Date:**
2026-12-19. **Base:** `rmzvtnmk` (OpenClient workspace).

## Verdict

`fs.find` is the canonical reference source for composer suggestions.
`session.context` stays wire-only.

No second neutral reference API is added, and no code changes are needed.

## Why `fs.find`

One path already reaches the composer; the other stops at the transport.
`fs.find` has a neutral model, `FsEntry` in
`crates/harness-api/src/session_values.rs:326`, an
`InspectionBackend::find_files` method
(`crates/harness-api/src/backend.rs:963`), a runtime command and supervisor
caller (`crates/runtime/src/commands.rs:801`,
`crates/runtime/src/supervisor/shell.rs:242`), adapter mappings in Amaretto,
Codex and OpenCode, and fake-server coverage. `reference.list` has only
`OpenCodeClient::list_references`
(`crates/transport/src/client.rs:1080`) and `ReferenceInfo` in
`crates/protocol-v2/src/discovery.rs:20`.

The payloads settle the rest. `fs.find` takes a query and a limit and returns
paths plus `file`/`directory`, which is exactly what a composer completion
needs. `reference.list` takes only a location and returns every reference
with a display name, an absolute path and a source tag. It is a catalog, not a
search. A composer that used it would filter locally and still lack the entry
kind.

`ReferenceInfo` is not a neutral model. It lives in protocol-v2 and is
re-exported through transport, a wire type wearing a harness coat. Promoting it
would mean a second neutral file-reference type beside `FsEntry`, plus an
adapter and runtime path, for less data. That is the duplicate this gate
forbids.

## Why `session.context` stays wire-only

`session_context` returns `Vec<Message>` and nothing identifies the model
that produced them (`crates/transport/src/client.rs:789`). The transport doc
says it is not the canonical transcript and must never replace it. The neutral
usage path is already `SessionViewSnapshot::usage` with
`usage_snapshot(overview, detail)`, and the context array is never copied into
transcript history.

A neutral caller would have to invent a model identity the wire does not carry,
or expose a second message list beside the canonical one. Neither is worth it
today. Keep the route declared and the transport method available for
diagnostics; expose no neutral API.

## Reopening

Reopen the first decision if `reference.list` grows a query, an entry kind or
a neutral caller that `fs.find` cannot serve. Reopen the second if the server
starts carrying the caller model in the context response, or a frontend needs
compaction inspection that the usage snapshot cannot answer.

## Files

This note, plus corrections to `capability-matrix.md` and `server-api.md`.
No adapter or fake-server test is added: the chosen reference source already has
both.
