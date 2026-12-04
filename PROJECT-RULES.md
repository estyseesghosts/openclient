# OpenClient project invariants

## Identity and authority

1. Every server-scoped operation names its `ServerId`; session and project
   operations use qualified keys.
2. Session identity is not a project path. A moved session updates its
   revisioned location binding without changing identity.
3. There is no default-server or default-model fallback after a captured target
   becomes stale. Fail closed rather than retargeting.
4. Server aliases, URLs, and credentials are not identities. Pairing and
   endpoint changes require explicit trust and invalidate the connection epoch.
5. OpenCode and Codex remain authoritative for their sessions, messages,
   permissions, and queues. Local persistence is bounded and records freshness.
6. Never retry an uncertain mutation unless the protocol proves retry safety.
   Reconcile authoritative state after a lost acknowledgement.

## Concurrency and data

7. Independent harness/server supervisors must not block or overwrite one
   another. Stale responses cannot replace newer revisions; duplicate events
   are idempotent.
8. Canonical conversations, projections, and renderer-owned widgets are
   separate layers. OpenClient does not depend on a renderer.
9. Storage schemas, IDs, credentials, profile locations, service registration,
   and transcript export identifiers are compatibility surfaces. Repository
   extraction is not a data migration.
10. Do not log prompts, responses, credentials, pairing codes, or full tool
    output by default. TLS verification remains enabled; remote plaintext
    credential transmission is never automatic.
11. Keep persistence bounded, versioned, and explicitly migrated. Credentials
    stay in OS-provided secure storage.

## Engineering

12. Follow `CODE-STYLE.md`, project Rust style, and Google's Rust guide.
13. Pin external build inputs and document source/license provenance.
14. When protocol behavior is uncertain, inspect the pinned source and mark
    uncertainty; do not infer behavior from an unrelated protocol version.
15. Exceptions require an ADR describing the problem, alternatives, tradeoffs,
    rollback, tests, and a regression test for the revised boundary.
