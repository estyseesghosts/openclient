# Phase A: persistence inventory

This is an A1 source inventory, not proof that the A4 migration has been
implemented or tested. Paths are relative to `core/`. The required destination
is the restart-safe migration in `../../docs/codex-refactor/phase-a-decoupling.md`;
the [review standard](https://github.com/estyseesghosts/style-guides/blob/e20629c942d3d29ce5301bb417f07da60ff344ca/README.md)
and [Rust guide](https://github.com/estyseesghosts/style-guides/blob/e20629c942d3d29ce5301bb417f07da60ff344ca/rust-style-guide.md)
apply.

## Tables and records

`crates/storage-redb/src/store.rs:53` declares these tables. `record.rs:1`
specifies a big-endian `u16` record version followed by JSON. Table keys and
indexes must retain their identity semantics during migration; this inventory
does not assert their byte-level format, which is implemented in `keys.rs`.

| Table | Current role and evidence | A4 destination |
| --- | --- | --- |
| `schema_metadata` | Schema version, checked and initialized in `store.rs:168`. | Versioned, transactional migration; reject newer schema safely. |
| `server_profiles` | `ServerProfile` (`record.rs:72`) stores sanitized endpoint, alias, local trust source, credential reference and plaintext decision, without the credential itself. | Explicit OpenCode discriminant for old profiles, retaining IDs, trust and secret references. |
| `session_records`, `session_by_project` | `SessionRecord` (`record.rs:127`) and project index store location spelling, ancestry, title and revision. | Preserve session identity and project indexes; cached records remain advisory. |
| `message_records`, `message_by_session` | `MessageRecord` (`record.rs:148`) stores server payload, ordering, observed time and revision; separate index groups messages by session. | Losslessly convert canonical cache or invalidate freshness explicitly and rebuild. |
| `draft_records` | `DraftRecord` (`record.rs:167`) contains text, revision, removal marker, agent mentions and attachment descriptors; no attachment bytes. | Preserve recoverable drafts and stale-write protection. |
| `submission_records` | `SubmissionRecord` (`record.rs:204`) separates unsettled sent text from newer drafts. | Preserve unknown admission recovery and avoid automatic resend. |
| `view_state` | `ViewStateRecord` (`record.rs:223`) stores anchor, follow-tail and timestamp. | Preserve reading anchors. |
| `preferences` | Versioned string values (`store.rs:1050`). | Preserve preferences and model pins. |
| `plan_records` | `PlanRecord` (`record.rs:51`) contains revision and encoded document; `PlanWrite` describes CAS results. | Preserve session plan and compare-and-swap behavior. |
| `history_records` | Versioned prompt history, read and appended in `store.rs:897`. | Preserve prompt history and scope. |

## Existing version and write behavior

`record.rs:19` defines schema version 1, profile and draft version 2, and
version 1 for sessions, messages, submissions, view state, preferences,
history and plans. Profile v1 decodes with missing `local_source`; discovery
later validates it. Draft v1 defaults revision and added fields. The decoder
rejects newer records and malformed headers (`record.rs:246`); older payloads
still must deserialize successfully. `Store::check_schema` creates all tables
in one write transaction and rejects a newer schema (`store.rs:168`); it does
not establish that the requested harness-discriminant migration exists.

`worker.rs:1` describes a single worker, bounded cache batching and critical
write acknowledgement. `StorageHandle` exposes drafts and submission recovery,
history, plans, view state and preferences (`worker.rs:201` onward); preserve
these semantics when changing records. Cache eviction must not erase critical
drafts or profiles. `docs/redb.md:123` describes a migration acceptance goal,
not evidence that interruption and failure tests for Phase A already exist.

## Remaining evidence

Inventory exact binary key layouts and every preference consumer, trace profile
creation and migration through `profiles`, and verify export format compatibility.
Implement and test the explicit harness discriminant, copied old-store fixtures,
failure injection and interrupted migration, without deleting the database.
Confirm cache freshness and view anchors after restart and measure rewrite
amplification. No live credentials or responder handles should be persisted.
