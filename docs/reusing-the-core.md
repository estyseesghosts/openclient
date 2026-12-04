# Reusing the core: responses, copy, references, model choice, drafts and pairing

This guide is for anyone writing a new client of the shared core, such as
Margarita, a second Sandcat window or a headless tool. It covers the portable
contracts added in cleanup-9 Tasks 15–21. For each one it gives:

- what the contract decides;
- which crate owns it;
- how a client calls it;
- what the client must still do itself.

Every module named here is renderer-free. The boundary test in
`tools/core-consumer/tests/dependency_boundary.rs` fails if any of them gains
a GPUI, Silvestris, Makepad or Ratatui dependency.

All of them follow the same rules:

- **Session identity.** A session is a `SessionKey`, meaning the server plus
  the upstream session ID. Nothing here takes a bare session ID or a "current
  session".
- **Server truth.** What OpenCode admitted, answered or offers comes from
  runtime snapshots. Local storage holds only what this client typed, chose or
  pinned.
- **No guessing.** Unknown, stale, unloaded and incomplete states are their
  own outcomes. They never collapse into success, and nothing is resent
  automatically.

`tools/core-consumer` drives every contract below without a renderer, so its
scenarios double as usage examples:

```sh
cargo run -p core-consumer
```

## 1. Responses and turn state

**Owner:** `projection::responses` and `client_core::turn`.

`ResponseIndex::build(messages, history_incomplete)` splits canonical messages
into *executions*. An execution runs from one user prompt to the next `idle`
record. The index answers these questions:

| Call | Answers |
| --- | --- |
| `latest()` | Is the newest execution in progress, complete, or ended incomplete? |
| `last_complete_response()` | The newest complete answer, and whether a newer execution exists. |
| `response_for_admitted_message(id)` | The answer to one admitted prompt. |
| `complete_responses()` | Every complete answer, oldest first. |

You do not normally build an index yourself. Each resident session publishes
one in `ActiveConversation::responses` and `ResidentConversation::responses`.
The runtime caches it by conversation revision, so reading it costs nothing.

Clients use these on top of it:

- `TurnObserver::observe(&index)` reports whether a prompt's turn has
  finished. Use it to stop a spinner or to finish `--print` output.
- `last_response_for_copy(&index, &activity)` returns one of:
  - `Ready(text)`;
  - `Running { previous }`, while a newer answer is still streaming;
  - `LatestIncomplete { previous }`, when the newest turn failed.

  It never returns a half-written answer as `Ready`.

Pass `history_incomplete = true` when older pages are not loaded. Otherwise
the first loaded execution could be mistaken for a whole one.

## 2. Inspecting, copying and exporting any resident session

**Owner:** `runtime` (inspection) and `projection::copy`.

These calls are what let one reader show A while acting on B. That is the
"keep recent sessions hot" case:

- `ServerHandle::inspect_item(target, item)` reads the full content of a row.
- `ServerHandle::export_session` exports a whole session.
- `ServerHandle::diff` reads a session's diff.

Each takes an `OperationTarget` for the session it acts on, not for the one on
screen. It works for any session that has a resident view.

- A view that has been released but is still resident stays inspectable.
- A target from an older connection epoch is refused.

`InspectionOutcome::Content` reports two things:

- `source`: a `SourceCompleteness`, either complete, truncated by the server
  or partially loaded;
- `retained_bytes`: how much was kept.

Show both whenever the content is not complete.

To copy from a row:

- `copy_candidates(items, responses, row)` lists what a row can copy: the
  message, the whole response, a code fence or a tool's output. Each candidate
  has a `CopyCandidateId`, qualified by session, item, ordinal and kind.
- Store the ID, not the text. `resolve_candidate(items, responses, session,
  id)` turns it back into a candidate. It refuses a candidate from another
  session and one whose row is gone, so a menu left open across a session
  switch cannot copy the wrong text.

The client's job is the clipboard. The core never touches it.

## 3. `@` references and attachments

**Owner:** `client_core::file_reference` and `client_core::attachment`.

`file_reference` parses the same grammar as Margarita:

| Form | Meaning |
| --- | --- |
| `@path` | A bare path. |
| `@"quoted path"`, `` @`…` ``, `@'…'` | A path containing spaces or punctuation. |
| `@path#12-30` | A one-based line range. |
| `@agent` | An agent mention, when the name is a known agent. |

Positions are byte offsets. Convert at the boundary:

- `utf16_to_byte` and `byte_to_utf16` for OpenCode's JS offsets and for
  editors that count UTF-16;
- `char_to_byte` and `byte_to_char` for editors that count characters.

| Need | Call |
| --- | --- |
| Completion at the caret, anywhere in the draft | `active_mention(text, cursor_byte)` gives the token's `start..end` and its path so far. Replace only that range. |
| The token to insert | `client_core::mention_token(name)` quotes only when bare parsing would change the name. |
| Ranking file results | `rank_paths(candidates, partial, limit)` |
| Building the prompt | `draft_references(text, directory, &agents)` returns every file URI and agent mention, with UTF-16 spans. It refuses the whole draft (a `Box<RefusedReference>`) on an invalid range, a `..` traversal or a path outside the project. |
| One URI | `reference_uri(directory, &mention)` |

URIs follow the **server's** path syntax, not the client's. A Windows server
gets `file:///D:/…` even when the client runs on Linux, and the other way
round. Ranges become `?start=&end=`, which OpenCode reads only when both
values are positive.

`attachment::admit_bytes(name, bytes)` handles attachments:

- it sniffs the content type instead of trusting the extension;
- it rejects empty payloads and anything over OpenCode's 20 MB
  (`MAX_ATTACHMENT_BYTES`);
- it returns `Admitted` or a displayable `AdmissionError`.

The client reads the file or clipboard itself. That is host I/O and stays out
of the core.

## 4. Model selection, pins and recent choices

**Owner:** `client_core::model_choice`, `client_core::session_choice` and
`protocol_v2::check_model`.

There are five separate pieces of state. Only the first two are written by a
client:

| State | Where it lives | Written when |
| --- | --- | --- |
| Pinned new-session default | Storage, per `PinScope` | Only by an explicit "save as default" or "clear" command |
| Recent choices | Storage, `RECENT_MODELS_KEY` | Every successful model switch |
| Current session's model and agent | Server | `switch_model` |
| A project's last confirmed model | Server (the newest session reports it) | Never stored |
| Server default | Server (`default_model`) | Never stored |

**Precedence for a new session.** Explicit choice, then project pin, then
application pin, then server default. The model and the agent are resolved
separately:

```rust
let resolved = resolve_session_choice(
    &explicit,
    project_pin.as_ref(),
    application_pin.as_ref(),
    snapshot
        .catalog_for_location(&directory)
        .and_then(|catalog| catalog.models.loaded()),
    &snapshot.agents,
);
```

Always pass the **created** location's catalog, never the one on screen.

- If that catalog has not loaded, pass `None`. The pinned model is then kept
  unchecked and not swapped for another.
- The runtime refuses `CreateSession` until the catalog confirms the model
  and its variant. That refusal also starts the catalog read, so retrying
  afterwards succeeds.
- No layer ever silently falls back to a different paid model.

`check_model(model, catalog)` is the single test of whether a catalog offers
a model. It returns one of:

- `CatalogNotLoaded`;
- `Unknown`;
- `Disabled`;
- `UnknownVariant(variant)`.

`switch_model` and `CreateSession` use it, and so does the recent list. A
variant is checked against the model it is paired with and never dropped.

**Pins.** Each scope's record is a `PinRecord { revision, value }`, and a
cleared pin is kept as a tombstone. Write a pin like this:

```rust
storage
    .update_preference(scope.key(), move |stored| write_pin(stored.as_deref(), value))
    .await?;
```

`update_preference` runs the read and the write in one redb transaction.
Combined with revisions, this means:

- an older process cannot bring back a cleared pin;
- an older process cannot overwrite another project's pin;
- the same directory on two servers is two scopes.

Records from earlier releases decode as revision 0 and are rewritten only by
the next explicit write. Read pins with `PinRecord::decode(stored)?.value`.

**Recent choices.** `RecentModels` keeps a per-server, bounded, deduplicated
list with use times:

- record a choice with `remember(server, model, now_ms)`;
- save with `update_preference(RECENT_MODELS_KEY, |s| mine.merge_into_stored(s.as_deref()))`.
  This merges, so two processes keep both lists;
- offer only `available(server, catalog)`, the entries whose model and variant
  the catalog still offers.

## 5. Drafts and recovery across clients

**Owner:** `client_core::draft_recovery`, on top of `storage-redb`'s
revisioned draft and submission records.

**Scope.** A draft belongs to a `DraftScope`, which is the `SessionKey` plus
the `DraftOrigin` that typed it:

- `DraftOrigin::Desktop` uses the bare session ID, which keeps drafts from
  earlier releases.
- Any other reader uses `DraftOrigin::Reader("margarita")` or similar. Its key
  is `ses_x@margarita`.

The name must be stable across restarts so the reader's drafts come back. One
reader sending or clearing its composer never removes another reader's draft
of the same session. Cursor, selection and focus are per reader and are never
stored.

**Writes.** Take a revision from `StorageHandle::next_draft_revision()` when
the content changes, not when the write runs. The storage calls then behave
like this:

- `write_draft` and `remove_draft` reject an older revision with
  `CachePut::Stale`, so a delayed autosave cannot undo a newer edit or a
  clear.
- `submit_draft` records the sent prompt and retires the draft in one
  transaction.
- `settle_submission` forgets a prompt once it is accepted.
- `recover_submission` turns a failed prompt back into a draft.

**Restoring.** Capture the composer before the read starts, then decide when
the read returns:

```rust
let captured = ComposerCapture::new(session.clone(), generation, &content);
let stored = StoredComposer {
    draft: storage.read_draft(server, scope.key()).await?,
    submissions: storage.read_submissions(server, scope.key()).await?,
};
let now = ComposerCapture::new(shown_session, current_generation, &current_content);
match decide_recovery(stored, &captured, &now, composer_empty, &in_flight_revisions, |sent| {
    shown_in_transcript(&session, sent, &loaded_items)
}) {
    Recovery::Restore(draft) => { /* load it; name recovery.reattach() */ }
    Recovery::RequiresReview(sent) => { /* show it with a warning; then recover_submission */ }
    Recovery::AlreadyConfirmed(sent) => { /* settle_submission; do not restore */ }
    Recovery::KeepCurrent | Recovery::Nothing => {}
}
```

The policy works as follows:

- It never resends. A prompt whose admission was never proven, for example
  after a crash between sending and acknowledgement, comes back for the user
  to review.
- Typing, or switching to another session, while the read runs gives
  `KeepCurrent`. Recovery never overwrites a live edit.
- `shown_in_transcript` settles a prompt only when the session's own loaded
  transcript has a user message with the same text, created no earlier than
  the send (allowing for `CLOCK_SKEW_MS`). An older identical prompt does not
  count.
- Attachment bytes are never stored, only `AttachmentDescriptor`s.
  `Recovery::reattach()` lists the names to ask the user to attach again.

**External editors.** Capture the composer when handing text to an editor.
Apply the result only when `editor_result_applies(&handed_out, &now)` holds,
and otherwise stash it for its own session. A late editor result therefore
never lands in another conversation.

## 6. Pairing remote servers and storing credentials

**Owner:** `profiles::pair`, `transport::PairingLink` and
`platform_api::PlatformSecretStore`.

One async call pairs, re-pairs or reconnects a server for any client:

```rust
let secrets = PlatformSecretStore::open()?; // fails closed; report it
let outcome = profiles::pair(
    &store,
    &secrets,
    PairRequest::Link(pasted_link),          // from `opencode pair`
    // PairRequest::Manual { url, password }  // password None = anonymous
    // PairRequest::Existing(server)          // reconnect, changes nothing
    &PairOptions::default(),
)
.await?;
start_supervisor(outcome.resolved);
```

`pair` works in this order. Nothing is stored until the last step succeeds:

1. **Parse.** The input is parsed and normalized:
   - credentials embedded in the URL, a query or a fragment are refused;
   - a reverse-proxy prefix such as `https://host/opencode` is kept;
   - a trailing slash is dropped.
2. **Transport.** Plain HTTP is accepted only for loopback hosts. Any other
   host needs `PairOptions::allow_insecure_http`. Offer that only behind a
   warned, explicit choice.
3. **Redeem** (links only). `GET /auth/connect/{code}` consumes the one-use
   code (five minutes, single use) and returns a session token. OpenCode
   accepts the token as the Basic password for user `opencode`. It does not
   accept a Bearer header.
4. **Verify.** `GET /api/info` must succeed with that credential and report a
   `2.x` server. The outcomes are:
   - `PairError::Unauthorized`: a wrong password or an expired or replayed
     code. OpenCode returns 401 for all three, so the error says so.
   - `Incompatible`: the server is not `2.x`.
   - `Transport`: the server is unreachable or answered with an error.
5. **Commit.** The secret is written to the `SecretStore`, then the profile.
   If the profile write fails, the previous secret is restored.
   - A remote profile with the same endpoint keeps its `ServerId`, name and
     pairing time. Re-pairing therefore never orphans drafts or cache.
   - A name already used by another server gets a ` (2)` suffix.

Redirects are never followed, by any `OpenCodeClient`. A redirect could carry
the credential or the code to another origin.

The rest of the lifecycle is synchronous and lives in `profiles`:
`stored_servers`, `rename_server`, `unpair_server` (which deletes the secret
first) and `select_server`. The test
`pairing::tests::two_hosts_pair_rename_unpair_and_reconnect` runs all of them
against two fake servers.

**Credentials.** Profiles hold only a `SecretRef`, and the secret lives only
in `PlatformSecretStore`:

- **Windows:** the Credential Manager.
- **Linux:** the freedesktop Secret Service through `secret-tool`. See
  `platform-support.md`.
- **Elsewhere:** a store that refuses everything.

`open()` fails closed. A client that cannot open the store should say so. It
must never fall back to a file. It may pair for the current process only,
with `MemorySecretStore`.

## 7. Attaching to, or starting, the local service

**Owner:** `profiles::attach` (pure policy) and the `local-service` crate,
which is the only core code that runs an OpenCode process.

The policy is shell-first. Attaching is the default, and starting a process
must be asked for:

| Request | Use |
| --- | --- |
| `ConnectSaved { server, local }` | Reconnect a stored profile. A remote profile goes to `profiles::pair(PairRequest::Existing)`. |
| `AttachUrl` | An address. Always remote, even for loopback; use `profiles::pair`. |
| `DiscoverLocal` | Attach if a validated local service is running. Never starts one. |
| `EnsureLocal` | Attach, starting the service if it is not running, but only with `StartPermission::Allowed`. |
| `RepairLocal` | `opencode service restart`, then attach. Explicit repair only. |

The pure functions `plan_attach(request, permission)` and
`after_probe(request, permission, state, started)` return the next
`AttachStep`. Their tests in `profiles/src/attach/tests.rs` pin these rules:

- `StartPermission::Forbidden`, which is a CLI's `--no-start-server` and the
  default, never yields a start or restart step.
- A remote selection never reaches a local start.
- A healthy registered service is attached, never restarted.
- A service another frontend is starting is waited for, not raced.
- A registration with the wrong PID, unsafe permissions, an incompatible
  server or a missing protected credential is reported. Starting would not
  fix any of these.
- At most one start per attempt.
- There is no stop step. Leaving a frontend never stops the shared service.

`local_service::attach_local` carries the steps out:

```rust
static COORDINATOR: OnceLock<EnsureCoordinator> = OnceLock::new();
let attached = local_service::attach_local(LocalAttach {
    request: AttachRequest::EnsureLocal,
    permission: if user_allowed_start { StartPermission::Allowed } else { StartPermission::Forbidden },
    source: ServiceRegistrationFile::from_environment(ServiceChannel::Default)?.source(),
    store: &store,
    secrets: &secrets,
    cli: match LocalOpenCodeCli::from_environment().detect() {
        CliStatus::Found { command, .. } => Some(command),
        _ => None,
    },
    coordinator: COORDINATOR.get_or_init(EnsureCoordinator::new),
    runner: Arc::new(SystemEnsureRunner),
    timeout: ENSURE_TIMEOUT,
})
.await?;
start_supervisor(attached.resolved);
```

A start is never trusted on its own. `EnsureCoordinator` runs `opencode
service start` once for all concurrent callers in the process. Success means
the registration was rediscovered and validated, and `/api/info` reported the
registered PID. The command's exit status and output do not count.

The existing local trust rules are unchanged: a Windows ACL-checked
registration, a 0600 Unix mode, an installation binding and a stored
credential. `sandcat-cli` (`apps/cli/src/connect.rs`) is a complete headless
caller. Its `--start-server` maps to `Allowed`, and its default and
`--no-start-server` map to `Forbidden`. Margarita or another separate
process makes the same call with its own store and needs no desktop code.

## 8. Storage primitives

`storage-redb` provides the persistence the contracts above build on:

| Call | Guarantee |
| --- | --- |
| `update_preference(name, f)` | Read-modify-write of one preference in one transaction. `f` returns `None` to leave the value as it is. |
| Draft and submission calls | Revisioned and tombstoned, as described in section 5. |
| `put_preference` | A blind overwrite. Use it only for values that one process owns completely. |

## Where Sandcat's desktop plugs in

`../../sandcat/docs/desktop-ownership.md`, under "Shared-core adapters",
lists each desktop file that calls these contracts and what it keeps local.
It is a worked example of a GPUI client. A terminal client makes the same
calls from its own event loop.
