# redb persistence: schema, write ownership, recovery and privacy

**Decision: use redb, not SQLite.** This client's durable data is largely key-value state and a server-scoped local cache. SQLite is not justified unless measured requirements demonstrate missing query/index features. As of 2026-11-22, redb 5.0.0 is current; pin the chosen version, review the [5.0 change log](https://docs.rs/redb/latest/redb/) before committing and test the public API against that exact release. Sources: [redb docs](https://docs.rs/redb/latest/redb/), [write transactions](https://docs.rs/redb/latest/redb/struct.WriteTransaction.html), [design](https://github.com/cberner/redb/blob/master/docs/design.md).

## Implementation status (2026-11-22)

`crates/storage-redb` implements the local store against redb 5.0.0:

- versioned `[u16 BE][JSON]` records with newer-version rejection;
- server-first, length-prefixed binary keys (`keys.rs`) with collision and
  ordering tests;
- `schema_metadata`, `server_profiles`, `pending_unpair`,
  `profile_identities`, `credential_journal`, `session_records`,
  `session_by_project`, `message_records`, `message_by_session`,
  `draft_records`, `submission_records`, `view_state`, `preferences`,
  `plan_records`, `queue_records` and `history_records` tables, all
  created at open;
- profiles store the local installation binding and a credential reference,
  never the secret itself;
- atomic session move that removes the old project index entry and writes the
  new one in the same transaction;
- stale session/message revisions rejected without touching indexes;
- byte-budget eviction that deletes payload and index together;
- `clear_cache` that keeps profiles, sessions, drafts, view state and
  preferences;
- Windows path/UTF-8/empty-value roundtrips, reopen persistence, second-writer
  a second handle and a second process sharing an open file, and
  newer-schema refusal.

Byte accounting is derived from `message_records`; there is no `cache_index`
table, so a derived total cannot disagree with the payloads after an interrupted
write. The storage worker is implemented (see below). Session transcript export
exists (`crates/runtime/src/export.rs`), but there is still no profile/draft
backup command, no disk-full/permission-denied test suite and no explicit
freshness column (`confirmed/stale/unknown`, `observed_at`) on session records.
Those remain open tasks, not claimed behavior.

## Storage worker

`storage-redb::StorageWorker` owns the database after profile setup:

- one task performs every redb call; callers hold a cloneable `StorageHandle`;
- several processes may open the same file at once (two Margarita windows on
  one server, say). The store opens in redb's `ConcurrencyMode::MultiWriter`,
  which serializes write transactions across processes; each opening still
  takes its own draft epoch in a write transaction, so draft revisions from
  different processes never collide;
- session and message cache records are coalesced by key (a newer revision
  replaces a pending older one) and committed together;
- message revisions are a caller-supplied monotonic sequence scoped to one
  server and session. Runtime seeds it from `latest_message_revision`, so a
  restart or wall-clock change cannot lower it; `observed_ms` remains metadata
  and never decides correctness;
- batches flush on a 50 ms timer, 128 records, or 1 MiB estimated payload;
  the timer starts one full interval after the worker begins, so the first
  cached record waits and coalesces instead of committing alone;
- `max_cache_bytes` (default 512 MiB) bounds retained message payloads. The
  worker trims after any batch that wrote messages and on
  `cache_budget_interval` (default 30 s) even when idle; `0` disables it.
  Eviction removes payloads and their session index entries in one transaction
  and never touches profiles, drafts, view state or session summaries;
- the command channel is bounded to 64 commands, and pending bytes are
  capped at eight times `batch_max_bytes` (the default 1 MiB batch limit
  gives an 8 MiB pending cap; a zero batch limit falls back to a 1 MiB
  cap), evicting oldest-arrival records under sustained failure; cache
  offers use `try_send` so a full queue drops cache rather than stalling
  the UI;
- profiles, drafts, view state and preferences are critical writes: pending
  cache is flushed, the critical record commits, and only then does the caller
  receive success;
- disconnect and forget are distinct: disconnecting a supervisor leaves the
  profile and cache, while `Store::forget_server` deletes the profile, session
  records and indexes, message records and indexes, drafts and server-scoped
  view state in one transaction. Platform credential removal is the caller's
  separate step; redb never holds a credential;
- a failed cache commit puts the whole batch back in the pending queue and
  records an unhealthy state; one initial attempt plus two retries use 25 ms
  and 100 ms backoff, and a later flush drains the retained batch;
- `StorageHandle::health()` reports `healthy`, consecutive and total failures,
  the last safe error, and retained pending records/bytes; a critical write
  fails clearly while storage is unhealthy and is never acknowledged;
- reads such as `read_draft` also run on the worker task, so one process keeps
  one database handle;
- `shutdown()` flushes pending records, replies with counters, and joins the
  worker. Dropping the worker still requests a shutdown; redb transactions are
  atomic either way.

`runtime` accepts an optional handle and offers session summaries and messages
loaded from the authoritative page. It does not enqueue every SSE token: the
message cache is refreshed when a session is loaded/reloaded. The desktop opens
the worker on `profiles.redb` before starting the supervisor.

## Deliverables

- One database file per local client profile. Separate from remote OpenCode's own storage; never write directly into OpenCode's database. One app-controlled `StorageWorker` owns opening, migrations, write batching and compaction.
- Stable versioned byte keys with explicit prefix encoding, endianness and lengths; **server ID must be first in every server-scoped key**. Do not let serialized JSON string representations become unstable primary keys.
- Tables implemented in `crates/storage-redb/src/store.rs`: `schema_metadata`,
  `server_profiles`, `pending_unpair`, `profile_identities`,
  `credential_journal`, `session_records`, `session_by_project`,
  `message_records`, `message_by_session`, `draft_records`,
  `submission_records`, `view_state`, `preferences`, `plan_records`,
  `queue_records`, `history_records`. There is no
  `project_records` or `cache_index` table; project association lives on the
  session record and byte totals are derived from `message_records`. Adjust
  table names only with documented migrations.
- Secondary indices maintained transactionally. Move project binding = delete old index + insert new index + update session record in one write transaction. Message eviction = delete payload and index/size metadata atomically.
- Versioned records (`schema_version`, `record_version`, `payload`) using explicit serde/postcard/CBOR contract; store noncritical unknown versions as recoverable cache misses, not as process-wide failure. For critical user drafts/profiles, use migration or safe read-only mode with export diagnostics.
- Credential references only. Never persist Basic/Bearer/session passwords or pairing codes in redb. Treat cached transcripts as sensitive local data; make retention/clear-cache behavior user-visible.
- Storage queue bounded by count **and bytes**. Coalesce low-value message cache writes; persist drafts/profiles/settings with stronger durability. Keep a measurable last-committed revision for critical writes.
- Crash/kill test harness, database open/repair diagnostics, backup/export of profile/draft data, size budget plus eviction policy. Do not write each SSE delta in a transaction.

## Key format (illustrative)

```text
server_profiles:    [ServerUUID] -> ServerProfileVn
session_records:   [ServerUUID][SessionIDLength][SessionID] -> SessionVn
session_by_project:[ServerUUID][ProjectKey][SortTime][SessionID] -> ()
message_records:   [ServerUUID][SessionID][MessageID] -> MessageVn
message_by_session:[ServerUUID][SessionID][OrderingKey][MessageID] -> ()
draft_records:     [ServerUUID][DraftScopeKey] -> DraftVn
view_state:        [DeviceInstallationId][ServerUUID][SessionID][WindowKey] -> ViewVn
```

Use length prefixes or another unambiguous binary encoding; concatenating arbitrary strings without delimiters leads to key collisions. Keep host location paths as data, not normalized with the frontend OS's filesystem rules. Use server-authoritative ordering cursor/sequence when available; if unavailable, retain explicit index/tie-breaker and document limitations rather than claiming timestamp order is authoritative.

## Transaction model

redb supports multiple concurrent readers, and this store opens in `ConcurrencyMode::MultiWriter`, so write transactions serialize across processes. Keep reads short; don't retain table access guards across awaits or long UI work. Execute blocking redb calls inside the dedicated storage worker; it may use `spawn_blocking`, but avoid unbounded blocking tasks.

- Define commands `Get`, `ScanPrefix`, `CommitBatch`, `WriteCritical`, `Compact`, `Export`, `ClearCache`, `Migrate`; typed application services should not construct raw database keys at arbitrary call sites.
- Batches preserve source revision; a late stale snapshot cannot overwrite newer cache revision. Freshness (`confirmed/stale/unknown`, `observed_at`, optional server revision) is data, not inferred from cache presence.
- For schema migration, take backup first or use atomic transformation pattern with a migration state marker; failure returns to last good schema or read-only export mode. No "delete entire DB" shortcut for recoverable user drafts.
- Bound cache by **bytes**, not just session counts. Separate summary, parsed-text, raw tool result, decoded media and thumbnail budgets; cache huge results only when explicitly needed, ideally fetch on demand.
- This store deliberately uses redb 5 multi-writer mode (`ConcurrencyMode::MultiWriter` in `Store::open`): several processes may open the same file, redb serializes their write transactions, and per-opening draft epochs keep revisions distinct. Do not add a writer outside the storage worker task; competing writers inside one process would defeat the single task that owns every redb call.

## Suggested record-level migration contract

Each critical record must have roundtrip tests (UTF-8, Windows paths, empty values, corruption). Test `v1 -> v2` migration using actual old fixtures and a clean-install path. Write schema hashes/versions to a small `schema_metadata` record. Reject unsupported newer schema cleanly, no best-effort destructive downgrade.

## Privacy

Default data collection: none. Provide controls to disable persistent transcript cache while preserving app preferences. Don't assume OS app sandbox encryption means redb file encryption. Document that persisted history is local plaintext unless OS volume encryption is active. Use secure storage for secrets and explicit delete semantics for caches/drafts.

## Avoidables / traps / regression tests

**Avoid:** SQL added preemptively, one redb transaction per token, huge serialized transcript blobs, long-lived read transactions, storing auth headers, positional IDs as primary keys, implicit destructive repair, multi-process writes without coordination.

**Traps:** process killed halfway through commit; user upgrades to a schema newer binary can't read; session moved between projects but index not updated; disk full during draft flush; old response overwrites cached newer revision; path casing changed by Windows frontend for Linux server; cache-clearing deletes drafts.

**Acceptance:** kill process at randomized points of migration/commit, reopen and verify ACID atomicity; 10k-message cache; disk full/permission denied, concurrent reader stress, old schema roundtrip, old-version launch, server-ID collision tests, privacy scan of file bytes and logs for secrets.
