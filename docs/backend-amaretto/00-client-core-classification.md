# Client-core Classification for an Amaretto Primary Harness

Most of `client-core` is already harness-neutral, and the dialect
is concentrated in a handful of modules. That is the finding. The
coordinators, admission lifecycle, draft ownership, navigation,
selection, settlement, and session indexing carry no OpenCode
assumptions beyond the neutral `ServerHandle` and `OperationTarget`
contracts in `runtime` and `identity`. What does carry OpenCode
semantics is narrower: attachment limits, mention URIs, the staged
rewind model, the durable inbox and queue vocabulary, model
variants, and the closed local-command list. Those pieces need
parameterisation or a move, not a rewrite of the crate.

The labels below mean three things. *Invariant* means the module
can serve Amaretto unchanged. *Parameterised* means the mechanism
is neutral and only policy is injected, either through the
existing `Capabilities` and `Feature` machinery
(`crates/harness-api/src/backend.rs:739`) or through a small new
policy value. *Dialect* means the module encodes one harness'
wire or session model, and the harness-specific half must move
to that harness' backend crate or behind a profile.

## Classification

| Module | Kind | Reason | Action |
|---|---|---|---|
| `lib.rs` | Invariant | Facade and re-exports only. One stale comment says "runtime still sends OpenCode commands" (`coordinator.rs:16`). | Keep; fix the comment when Amaretto lands. |
| `action_coordinator.rs` | Invariant | Prepared-action capture and dispatch against `OperationTarget`. No harness vocabulary. | Keep. |
| `action_origin.rs` | Invariant | Draft generation and epoch identity for named commands. | Keep. |
| `active_family.rs` | Invariant | Derives one session plus descendants from a snapshot. | Keep. |
| `admission.rs` | Invariant | Prompt admission, `Accepted`/`NotAdmitted`/`Unknown` settlement, queue ordering. | Keep. |
| `ancestry.rs` | Parameterised | The bounded parent walk is neutral, but it assumes the catalog publishes parent links. OpenCode reports child-session requests against a parent the reader may be viewing (`ancestry.rs:3`). Amaretto relays subagent prompts with `via_parent` instead, so the verifier input differs. | Keep the walk; feed it Amaretto parent links, and expect the runtime `AncestryVerifier` path to do more work. |
| `attachment.rs` | Parameterised | Content sniffing, empty rejection, and image-extension checks are neutral. The limit is not: `MAX_ATTACHMENT_BYTES` is OpenCode's 20 MB (`attachment.rs:11`). Amaretto uploads blobs at 32 MiB (`MAX_UPLOAD_BYTES`, amaretto `client/src/conn.rs:359`) and the daemon re-validates the stored media type, so both limit and admitted media set differ. | Parameterise into an attachment policy (limit plus admitted kinds) supplied by the profile; the sniffing stays. |
| `composer_action.rs` | Parameterised | Send/Queue/Steer assumes a durable queue behind a busy turn. Amaretto has `session.steer` (the daemon decides steer versus input) and a `steer_queued` count, but no inbox list to queue into. | Keep the decision; disable `Queue` under Amaretto capabilities so Send and Steer collapse onto the steer request. |
| `composer_intent.rs` | Parameterised | Classification already takes `IntentContext` with capabilities and a command catalog. The `/server` escape and the `resume` alias (`RESUME_ALIAS`) are OpenCode-shaped spellings. | Keep; drive the alias and escape from the profile, not from constants. |
| `connection_readiness.rs` | Parameterised | `ExecutableMissing` and `Incompatible` assume a locally spawned executable. That fits Amaretto's daemon too, but a remote or socket harness will never produce them. | Keep; the variants are already reachable only when the host reports them. |
| `coordinator.rs` | Parameterised | The facade is neutral. Its location-form reply and location-catalog paths assume OpenCode location ownership. | Keep; gate location-form actions on `Feature::LocationForms`. |
| `coordinator/command_intent.rs` | Parameterised | Reads the command catalog and capabilities from the snapshot. Neutral once the snapshot is populated by any backend. | Keep. |
| `coordinator/session_operations.rs` | Parameterised | Session mutations, compaction, jobs. Its revert preparation assumes the staged model (see `rewind.rs`). | Keep; gate revert preparation on the rewind feature. |
| `diff_review.rs` | Invariant | Ticket and generation mechanics for overlapping diff requests. The `from.is_some()` caching rule is a client policy, not a wire rule. | Keep. |
| `directory_groups.rs` | Invariant | Explicitly multi-harness: local projects merge by directory, remote ones never merge. | Keep. |
| `dispatch_guard.rs` | Invariant | Retirement ledger for dropped dispatch futures. | Keep. |
| `draft_coordinator.rs` | Invariant | Session-qualified drafts and admission lifecycle. | Keep. |
| `draft_recovery.rs` | Parameterised | Restore policy is neutral and never resends. `DraftOrigin` enumerates today's clients, with the desktop's bare-session-id scope kept for stored legacy drafts. | Keep the policy; add an Amaretto origin variant when the client ships. |
| `family_cache.rs` | Invariant | Revision-keyed cache over `SessionIndex` and `ActiveFamily`. | Keep. |
| `file_reference.rs` | Dialect (split) | The tokenizer, path ranking, and byte-offset arithmetic are neutral. The submission half is OpenCode dialect: `reference_uri` builds the server `file:` URI OpenCode reads (`file_reference.rs:436`), `with_line_range` appends its one-based `start`/`end` query (`:331`), and `draft_references` serializes mention spans in UTF-16 code units because that is what OpenCode's clients send (`:490`). Amaretto `session.input` is plain text plus blob attachments. It has no mention spans and no file URIs. | Split. Keep tokenizer, ranking, and offset conversion in `client-core`. Move URI building, line-range query, and span-unit choice into the backend or profile (`MentionDialect`), failing closed for Amaretto by sending the typed text unchanged. |
| `goal_plan.rs` | Invariant | Deliberately client-local. Nothing here is sent to the server, and the stored plan is separate from any native goal (`goal_plan.rs:3`). | Keep. |
| `history_choice.rs` | Parameterised | Fork, undo, and redo boundary rules are mostly neutral and use canonical messages. `redo_clears(staged)` assumes a server staged-revert flag. Amaretto fork exists (`session.fork`), but its undo and redo are checkpoint restores, not staged clears. | Keep fork and boundary selection; gate `redo_clears` behind the rewind feature. |
| `history_revert.rs` | Parameterised | Conversation-only revert, no file changes, is gated by `Feature::HistoryRevert` alone; the rewind model does not decide it. Amaretto `rewind` forks and restores a checkpoint, so it is not this operation. | Keep; report unsupported until an Amaretto conversation-only revert frame exists. |
| `hot_sessions.rs` | Invariant | Bounded subscription set with prewarm. Talks only to `ServerHandle`. | Keep. |
| `local_command.rs` | Parameterised | The closed Sandcat vocabulary is client-owned, which is invariant as a concept. The entries are not: `/rewind` and `/revert` map to `Feature::Rewind`, `/queue` to `Feature::Inbox`, `/effort` assumes a model variant, and `/goal` is absent precisely because it is a native OpenCode command (`local_command.rs:4`). | Keep the list; drive each entry from capabilities, hide `/effort` when variants unsupported, and let the Amaretto server catalog own `/goal` equivalents. |
| `mention.rs` | Dialect (split) | `mention_token` quoting is neutral grammar. `server_file_uri` builds `file://` URLs in server spelling, Windows drive forms included. That is the same OpenCode URI dialect as `file_reference.rs`. | Keep quoting here; move `server_file_uri` with the URI half of `file_reference.rs`. |
| `model_choice.rs` | Parameterised | Pin scopes and recents are neutral client state. The stored choice carries a model `variant`, and variants are offered only with a model that still has one. Amaretto models are `provider/model` strings with agent definition names and no variant concept. | Keep; make variant an empty set under Amaretto so pins and recents degrade to model-only. |
| `navigation.rs` | Invariant | Route generations and stale-navigation eligibility. | Keep. |
| `navigation_coordinator.rs` | Invariant | Selected route ownership. | Keep. |
| `notice.rs` | Invariant | Severity plus text. Renderers never classify by English text. | Keep. |
| `operation.rs` | Parameterised | Identity and settlement are neutral. `OperationKind` names operations Amaretto may not offer: staged `Revert`, `SideQuestion`, `QueueMutation`, `JobCancel`. The enum is non-exhaustive, but the constructors in `client-core` must not prepare them. | Keep; gate each constructor on its feature. |
| `overview.rs` | Invariant | Snapshot-driven portable overview. Locality is a platform-supplied fact, already injected. | Keep. |
| `overview_coordinator.rs` | Invariant | Applies snapshots to the overview. | Keep. |
| `portable_actions.rs` | Parameterised | The prepared-action capture pattern is neutral. The kinds are a mixed bag: compaction and named commands exist in Amaretto, staged revert and durable queue mutation do not, and shell and job-cancel need Amaretto equivalents confirmed. | Keep the pattern; gate each `Prepared*` kind on its feature. |
| `prompt_history.rs` | Invariant | Browsing accepted prompts without losing the draft. | Keep. |
| `queue.rs` | Invariant | One generic selection rule over a caller-supplied id accessor. It does nothing unless an inbox exists. | Keep; reachable only under `Feature::Inbox`. |
| `read_receipt.rs` | Parameterised | Eligibility depends on a server-reported idle transition (`idle_ms`). Amaretto turns end with `turn-ended` reasons, and no idle-viewed transition has been confirmed. | Keep; gate on `Feature::ReadReceipts` and tolerate `idle_ms: None` forever. |
| `rewind.rs` | Dialect | The whole module encodes OpenCode's staged-file model: preview later-turn diffs, confirm, then stage a revert that a later commit applies (`StageConfirmation`, `RewindReview::confirm` requiring a shown preview). Amaretto has no stage. Its `rewind` event forks at `fork_seq`, opens a new session, and restores a checkpoint in one step, and its `undo` and `redo` restore checkpoint trees directly. | Move the staged half to `backend-opencode`. Keep `Boundary` selection only if an Amaretto checkpoint picker needs it, re-pointed at checkpoint ids rather than stage confirmations. |
| `selection.rs` | Invariant | Exact server plus session selection and readiness blockers. | Keep. |
| `server_set.rs` | Invariant | Attached handles and authoritative resolution. Detaching never stops a server. | Keep. |
| `session_access.rs` | Invariant | Captured history, inspection, and child operations against one target. | Keep. |
| `session_actions.rs` | Parameterised | Capture-against-target discipline is neutral. `SessionMutation` offers rename, archive, delete, and fork-before-message. Amaretto fork is confirmed; archive and delete need a wire equivalent before they can be offered. | Keep; gate each mutation variant on capabilities. |
| `session_choice.rs` | Parameterised | Preference versus server default versus recent resolution is neutral client policy. It resolves through `ModelRef`, variants included. | Keep, with the same variant-empty degradation as `model_choice.rs`. |
| `session_index.rs` | Invariant | One-pass family hierarchy over qualified session keys. | Keep. |
| `settlement.rs` | Invariant | Which session an async result may paint, and which in-flight marker it retires. | Keep. |
| `side_question.rs` | Parameterised | `/btw` parsing is client-local and never forwarded as a prompt. Dispatch, though, needs a transient side-question transport (`Feature::SideQuestions`), which Amaretto's client protocol does not expose. | Keep the parser; report unsupported until the adapter can run a question without admitting a turn. |
| `turn.rs` | Parameterised | Turn following over `ResponseIndex` is neutral, but it leans on server `idle` records to know a turn ended correctly. Amaretto ends turns with `turn-ended` reasons instead. | Keep; source the idle signal from the Amaretto adapter's turn-ended mapping. |
| `usage.rs` | Parameterised | The selector is neutral and already tolerates missing context limits. It reads provider and model from the snapshot catalog, which any backend must populate. | Keep; Amaretto reports usage on compaction and status frames, so the adapter owes the catalog a limit or an honest `None`. |

## What the split amounts to

Three modules need surgery, and the rest is policy plumbing.

First, the mention stack. `file_reference.rs` and `mention.rs`
share one tokenizer and one URI builder. The tokenizer, the
ranking, and the byte and UTF-16 offset conversions are worth
keeping exactly as they are. Everything that turns a typed
reference into a server URI, appends `start`/`end`, or serializes
a span in UTF-16 units is OpenCode dialect and belongs with
`backend-opencode`, selected by a small `MentionDialect` profile
value. For Amaretto the dialect is degenerate: text goes through
unchanged and attachments travel as blobs, so the failing-closed
OpenCode path must never run there.

Second, `rewind.rs`. This is the one module whose state machine
is wrong for Amaretto rather than merely tuned differently.
Confirmation in OpenCode buys a staged revert. Confirmation in
Amaretto buys a fork plus a checkpoint restore, atomically, from
the `rewind` event payload itself. `diff_review.rs` survives the
move because tickets and generations are backend-agnostic, and
`history_choice.rs` survives with `redo_clears` gated off.

Third, the queue family: `composer_action.rs`, `queue.rs`,
`portable_actions.rs` queue mutation, and the `/queue` and
`/steer` local commands. Amaretto steers. It does not queue into
a durable inbox. The existing `Feature::Inbox` gate already
exists for exactly this, so the work is wiring capabilities
through constructors that today prepare unconditionally.

## Recommendation

Treat `client-core` as invariant except for those three moves.
Parameterise `attachment.rs` with a limit and media policy,
parameterise the local-command and operation constructors
behind the `Feature` flags that already exist, and split
`file_reference.rs`, `mention.rs`, and `rewind.rs` along the
lines above. Nothing in the draft, admission, navigation, or
settlement machinery needs to know that Amaretto exists. That is
a good sign, and it is worth protecting: the moment a second
harness needs a new coordinator, the extraction has gone wrong.
