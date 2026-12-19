# Adapter Features for the Amaretto Backend

The amaretto adapter now advertises models with variants,
agents, MCP servers, goals, the queue inbox and file search.
Each one is backed by a structured daemon frame and a test
against the scriptable fake daemon, and the one surface
amaretto cannot honestly answer, usage limits, stays
unadvertised. The test file is
`crates/backend-amaretto/tests/catalog_surfaces.rs` unless a
section names another one.

## Models and variants

`Feature::Models` was already advertised. It now carries
variants. Each `daemon.status` model entry lists the variant
names that model defines, and those names ride into
`ModelInfo::variants` in the daemon's sorted order. A model
that defines none stays a plain entry with an empty list. The
active variant also surfaces on the session record: the
persisted `provider/model#variant` suffix wins, and the
status frame's `variant` field fills in when the meta ref
carries no suffix. The scripted-daemon test
`hello_catalog_sessions_and_commands` pins the catalog half,
and `model_variants_ride_the_catalog_and_the_session_record`
plus `status_variant_fills_a_session_record_without_a_suffix`
pin both record paths.

`Feature::ModelSelection` is advertised over
`session.model.set`, with the same deferred semantics as
agent switching: the daemon records the selection and the
core applies it with the next user message, so the reply
names either the recorded reference or, when it equals the
active one, the active reference. A reply naming anything
else is a conflict rather than a silent success. Session
creation also accepts a variant-bearing model ref, so a
variant can be chosen at birth today.

## Agents and agent selection

`Feature::Agents` and `Feature::AgentSelection` are
advertised. `session.agents.list` maps each definition into
the catalog, primary and subagent kinds becoming the neutral
modes, and a pinned model becoming a `ModelRef` with its
variant. `session.agent.set` switches the primary agent and
then checks the reply names the agent that was asked for, so
a switch to somewhere else is a conflict rather than a
silent success. Unknown names and subagent-only definitions
come back as the daemon's `bad_request` and surface as
invalid requests.

Two honest gaps ride along. A definition's mode of
operation, permission mode and tool restrictions have no
neutral slot, so they are dropped, and switching carries the
mode with the definition, so there is no separate
`Feature::CollaborationMode` to advertise. Agent selection
at session creation is still refused too, because
`session.create` takes no agent field. The test is
`agents_catalog_maps_definitions_and_switching_is_exact`.

## MCP servers

`Feature::Mcp` is advertised over `session.mcp.list`. The
state words map without renaming their meaning: `ready` is
connected, `starting` is pending, and `failed` is failed,
with a neutral sentence standing in for the failure text
amaretto does not report. `stopped` means configured but not
started yet, which is neither disabled nor connected, so it
stays unknown rather than being relabelled. Any state word
this build does not know is likewise unknown, never
connected. When the MCP plugin is not mounted the daemon
answers `unknown_type`, and the adapter surfaces that as an
incompatible error instead of an empty catalog that would
read as "no servers configured". Both tests are
`mcp_catalog_maps_each_state_word_honestly` and
`mcp_plugin_unmounted_is_an_error_not_an_empty_catalog`. MCP mutation and
MCP connection are not advertised: the daemon exposes neither route.

## Goals

`Feature::Goals` is advertised, with the rounds goal model.
Amaretto strikes are its continuation rounds, each unmet
check counted against the strike backstop, and resume resets
both, so strikes ride in the neutral rounds slot. The get
frame maps `active` and `paused` directly. A snapshot with
no text means no goal stands, including `achieved`, because
a met goal was cleared by its check and the cleared text is
not the adapter's to resurrect. The frames carry no goal id,
so the neutral id names the session's one goal slot, which
is all a session can hold.

Set, pause, resume and clear each reply with the snapshot
after the operation, so the reply is the readback and no
second read is invented. A set with a token budget is
refused outright, since amaretto goals have no budget and
dropping one silently would lie. The structured set takes
its text literally, whitespace included, unlike the slash
command where `pause`, `resume` and `clear` are
subcommands, so a goal whose whole text is `pause` can be
set through the frame. The daemon trims only for its
emptiness check and forwards the original text, and the
adapter passes the objective through the same way. An unmounted
goal plugin answers `unknown_type` and surfaces as an error,
never as a made-up `none`. The tests are
`goal_lifecycle_round_trips_through_the_structured_frames`,
`an_achieved_goal_reads_as_no_standing_goal` and
`goal_plugin_unmounted_is_an_error_not_a_none_goal`.

## Queue inbox

`Feature::Inbox` is advertised over `session.queue.list`
and `session.queue.cancel`. Steers list as steer deliveries
and deferred entries as queued ones, oldest first in each
queue, which is the order the daemon returns them. The text
is the core's 120-character preview, not the admitted
message, and it rides in the payload labelled by what it is.
Attachments keep their order and count, with a reported
`name` surfacing where the core sent one. Queue entries
carry no admission time, so `created` is stamped at listing
time, the one timestamp the translation actually knows.

Cancelling an unknown or already-delivered id is the
daemon's documented no-op, and the adapter treats the false
reply that way rather than as a failure. Moving an entry
between the queues has no frame at all, so `update_delivery`
stays unsupported even though the inbox itself is real. The
test is
`inbox_lists_both_queues_and_cancel_is_a_no_op_for_unknown_ids`.

## File search

`Feature::FileSearch` is advertised over
`session.files.search`. The daemon's walk enumerates files,
so every returned path is a `file` entry in the daemon's own
ranking. No matches is an empty list, never an error. A
zero limit asks for nothing and never reaches the wire,
because the daemon would read zero as its default page. The
reply's truncation flag has no neutral slot and is dropped.
The test is `file_search_returns_daemon_paths_as_files`.

One bridge serves the three location-keyed surfaces above.
Agents, MCP and file search are session frames in amaretto,
while the catalog contract asks by directory, so the
adapter asks through a session in that directory, a cached
one first and otherwise the newest the daemon lists there.
With no session in the directory there is no honest answer,
and the read fails as not found. The test is
`directory_catalogs_without_a_session_there_are_not_found`.

## Usage limits

`Feature::UsageLimits` stays unadvertised, and this is the
refusal that matters most to state plainly. The
`session.usage` frame exists and the fake daemon answers it,
but amaretto tracks no provider rate-limit windows anywhere
in the system. The frame carries token totals and cost,
reshaped from the last status. A usage-limit bar built from
it would be a made-up number, so `usage_limits` keeps the
contract's unsupported answer. The test is
`usage_limits_stay_unadvertised_because_amaretto_tracks_no_windows`.

## Transfer, logs and statistics

The daemon catalogue has no export, import, session log or statistics frame.
`Feature::SessionExport` is advertised because the adapter can still page
neutral history into a client-side export, labelled as a conversation export
rather than a server transcript. `Feature::SessionImport`,
`Feature::SessionLog` and `Feature::SessionStats` stay unadvertised and answer
unsupported. `session.usage` is the current session's token totals, not an
aggregate statistics range, so it does not stand in for the statistics route.
The test is `transfer_features_split_the_client_export_from_server_routes`.
