# Independent core conformance consumer (cleanup-4 Task 13)

`tools/core-consumer` is a headless Rust client that proves Sandcat's shared
application core through its public APIs. It is not a second application and it
is not a benchmark: every scenario is a deterministic failure or ownership case
against `fake-opencode`.

Run the suite:

```sh
cargo test -p core-consumer --locked
cargo run -p core-consumer --locked
```

Each scenario has its own test, so a failure names the guarantee that broke.
`run()` executes the same scenarios in a stable order for the binary.

## Harness structure

The former single `lib.rs` script is split by responsibility:

| File | Owns |
| --- | --- |
| `src/lib.rs` | crate documentation and the `run()` entry point |
| `src/harness.rs` | storage worker, registry, fake servers, broadcast receiver, coordinator, bounded waits and shutdown |
| `src/fixtures.rs` | two-server duplicate identities, three-session server, long conversation with tools/shell/attachment metadata |
| `src/scenarios/isolation.rs` | cross-server identity, concurrent non-displayed sessions, permission/form ownership |
| `src/scenarios/admission.rs` | prompt admission, lost prompt/command acknowledgements, out-of-order settlement, draft ownership |
| `src/scenarios/catalog.rs` | creation during reconnect, move during list refresh, transcript reorder, navigation route generation |
| `src/scenarios/lifecycle.rs` | inbox freshness, disconnect, shutdown, long history, deletion and outstanding work |

The harness uses `runtime` to construct servers, inject faults and inspect
authoritative snapshots. It uses `client_core::ClientCoordinator` for every
application decision: prompt preparation and settlement, drafts, model/agent
validation, permission/form replies, navigation generations and the overview.

## Shared API usage

```rust
let mut client = client_core::ClientCoordinator::<String>::new();
client.attach(registry.handle(server).expect("registered"));
client.select_server(server)?;
client.select(client_core::SessionSelection::new(server, session.clone())?)?;

let prepared = client.prepare_prompt(
    &session,
    client_core::ComposerAction::Send,
    draft_text,
    prompt,
)?;
let outcome = prepared.dispatch().await;
let disposition = match client.settle_prompt(outcome, Some(&session), true) {
    client_core::PromptSettlement::Finished(finished) => finished.disposition,
    _ => client_core::DraftDisposition::Keep,
};

client
    .overview_mut()
    .set_locality(server, client_core::ServerLocality::Local);
client.refresh_overview();
let rows = client.overview().filtered(client_core::OverviewFilter::NeedsInput);
```

The coordinator resolves each target from the intended session's owning server.
The displayed conversation is not used as an authorization boundary.

## Scenario matrix

| Scenario | Guarantee |
| --- | --- |
| `pair_identity_and_event_isolation` | identical upstream ids on two servers stay distinct; deltas, status, models, agents and catalogs do not leak |
| `concurrent_sessions_on_one_server` | A can be displayed while B is prompted and interrupted and C is queued; each queue and status stays with its session |
| `interaction_ownership` | permission/form replies use the request's target; identical ids on two servers cannot cross; a request for B stays attached to B |
| `prompt_admission_and_out_of_order_settlement` | acceptance removes exactly its draft, unknown keeps it, reverse settlement matches each operation; attachments reach the server |
| `stopped_supervisor_preserves_other_submissions` | detaching clears only the affected route and overview rows, a stopped supervisor returns its complete draft, and the other server still accepts its operation |
| `lost_command_acknowledgement` | a shared command sent to the other server stays there, and its dropped response returns `Unknown` without a resend |
| `drafts_follow_sessions` | navigating away and back restores the outgoing draft; an in-flight unknown stays with its own session; deletion discards rather than transfers |
| `reconnect_during_creation` | an acknowledged in-flight creation is returned to its caller after reconnect, while a prepared creation that has yet to dispatch is refused on the replacement connection |
| `session_move_during_list_refresh` | a newer per-session move survives an older in-flight list response |
| `transcript_reorder` | a structural reorder advances `transcript_revision` and republishes the new item order |
| `navigation_route_generation` | A → B → A invalidates an older create/fork navigation intent while the creation itself still succeeds |
| `unloaded_inbox_is_unknown` | an unread queue is not reported as an authoritative empty queue |
| `one_server_disconnect_leaves_the_other_operational` | one host can disappear while the other remains ready, prompts and reconnects independently |
| `shutdown_leaves_server_sessions_running` | client shutdown closes supervisors and storage without deleting or interrupting server sessions |
| `long_transcript_is_on_demand` | tail loading, paging during a delta, grouped tools, full inspection, shell tails and release of the unselected transcript |
| `deleted_session_rejects_a_late_result` | a prompt acknowledged after deletion cannot recreate the session or its resource state |
| `shutdown_with_outstanding_work` | dispatched work settles as a classified outcome and every issued request retires |

## Test evidence

`cargo test -p core-consumer --locked` runs 17 tests, one per scenario. Every
test creates its own database and fake servers, waits with bounded deadlines and
asserts on the authoritative snapshot rather than only the returned enum.

The binary prints one line per scenario and finishes with:

```text
core-consumer: conformance suite completed
```

## Dependency evidence

`docs/core-consumer-dependencies.txt` records the direct dependencies and the
forbidden-toolkit search. There are no `gpui`, `silvestris`, `makepad` or
`ratatui` matches, and no desktop application module is linked.

For the full completion claim, the distinction between automated proof, manual
checking and unproved real-world behaviour is recorded in
[`docs/core-consumer-report.md`](core-consumer-report.md).
