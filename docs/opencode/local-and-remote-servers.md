# Local and remote servers — identity, trust and capabilities

**Rule:** local service is an ordinary `ServerConnection` whose **trusted platform adapter** may grant narrowly scoped extra capabilities. Do not create a second protocol stack or global `local` fallback. Sources: [OpenCode client/service documentation](https://opencode.ai/docs/build/client), [v2 pairing API](https://opencode.ai/docs/api), [Margarita remote connection contract](https://github.com/estyseesghosts/margarita/blob/main/docs/remote-servers.md), [Margarita server manager](https://github.com/estyseesghosts/margarita/blob/main/src/adapter/server-manager.ts).

> **Current tree (0.1.8):** `ServerConnection` and `ConnectionRegistry` are
> design names. The implementation uses `ServerRegistry`, `ServerHandle`,
> `ServerSnapshot` (`crates/runtime/src/registry.rs`) and qualified
> `OperationTarget`s. Local discovery is `platform_api::bind_local_service` /
> `load_local_service`, gated `cfg(windows)` with explicit unverified stubs on
> macOS/iOS. There is no pairing-code redemption flow and no per-host HTTP
> concurrency semaphore. See [ARCHITECTURE.md](../../../sandcat/docs/ARCHITECTURE.md).

## Deliverables

- Durable `ServerProfile { id: ServerId, alias, endpoint, auth_ref, origin, user_trust, ... }`. `ServerId` is locally generated, persisted and never derived solely from a URL or label. Support explicitly pairing two profiles to the same endpoint without collapsing their identities.
- `ConnectionRegistry` maps profiles to independently supervised runtimes with immutable `ConnectionEpoch`/registration tokens. Replace/remove invalidates old tokens and cancels affected tasks; pending old results cannot update current state.
- `PlatformLocalService` interface only compiled/installed on desktop. Responsibilities: discover installed OpenCode v2 service, report health/version, explicitly start service **after user action**, optionally open server files with per-action confirmation. It does **not** own server sessions, dispatch prompts or stop server when UI exits.
- Remote flow: add server by pairing link or manual HTTPS endpoint; verify server identity/readiness, show host and certificate details where appropriate, redeem single-use code, securely store credential, probe API capabilities. Treat codes and tokens as high sensitivity.
- Server availability states: `Unpaired`, `Connecting`, `Online`, `Offline`, `Unauthorized`, `Incompatible`, `TrustChanged`; UI must differentiate each and retain clearly marked stale cached overviews.
- One independent event stream and per-host concurrency budget per connected server; unified cross-server overview is an aggregation of qualified snapshots, not a combined mutable global session map.
- Lifecycle: `Connect`, `Disconnect`, `ReplaceEndpoint`, `Reauthorize`, `ForgetProfile`, `RevokeRemoteAccessIfSupported`; "forget" and "revoke" are explicitly different.

## Identity design (illustrative API, not executable code)

```rust
struct ServerId(uuid::Uuid);
struct ConnectionEpoch(u64);
struct ServerProfile { id: ServerId, alias: String, endpoint: ServerEndpoint, auth: CredentialRef }
struct SessionKey { server: ServerId, upstream_session_id: String }
struct ProjectKey { server: ServerId, upstream_project_id: Option<String>, location: LocationKey }
struct OperationTarget { session: SessionKey, observed_binding: BindingRevision, epoch: ConnectionEpoch }
```

`ProjectKey` may need to preserve multiple server-reported identifiers because some operations are location-scoped and some project-ID-scoped. Define canonical normalization per server OS; if host platform is unknown, compare conservatively, preserving case. Do not apply Windows path folding to a Linux host because the frontend runs on Windows.

## Local privileges, explicitly separated

| Capability | Remote server | Trusted same-machine server |
|---|---|---|
| HTTP/SSE/session control | Yes | Yes |
| Read remote project data through OpenCode API | Yes | Yes |
| Discover installed local service/installation | No | Yes |
| Start local service on request | No | Yes, opt-in |
| Inspect local process health | No | Yes, permission permitting |
| Open actual desktop filesystem path | No | Yes, opt-in and sandboxed |
| Stop service on UI close | Never | Never |

Presence at `127.0.0.1`, `localhost` or Unix socket is **not** sufficient for trusted local status: SSH port forwarding, containers, VPNs and emulators can all change locality. Local privilege comes from a platform service discovery record and explicit binding to that installation. Mobile has no local-service adapter, even if the server URL points to loopback.

## Pairing security and UX

- Accept only `https://` for remote credentials by default; allow HTTP only to a **verified safe local transport**, with a separate conscious override if ever supported. Do not trust `X-Forwarded-*` headers as local privilege evidence.
- Parse pairing URLs structurally (`/auth/connect/{code}` at the server's URL prefix); reject malformed hosts, embedded userinfo, fragments and unexpected redirects. Never automatically follow a redirect to a different origin while attaching credentials.
- Show a server summary before saving it; prompt to confirm changes to an already trusted endpoint's scheme, host, port or TLS identity. Re-pair rather than silently migrating credentials.
- Store credential *reference* in redb; secret bytes in OS credential store (Windows DPAPI/credential manager, Linux Secret Service or an explicitly declared fallback, Android Keystore-backed app secret, Apple Keychain).
- Separate server permission to operate within its own project from client's permission to read local user files. A remote path like `C:\work\repo` is not local on Windows unless the local adapter proves it.
- Unpairing forgets local data/credentials and stops only that profile's tasks. Revoke remote token only when a documented API permits; never claim remote revocation merely from client deletion.

## Isolation guarantees

- Every async task captures `ServerId`, `ConnectionEpoch` and operation target; callbacks must resolve current registry before applying results.
- Per-server circuit/reconnect policy: stagger retries with jitter; one dead server cannot saturate CPU, connections or network tasks.
- A session appearing in unified "Needs input" must retain its actual owning server and session when clicked, despite reordered sort/grouping.
- Server output must never be allowed to create privileged local file actions or dispatch another server's commands.

## Avoidables and regression traps

**Avoid:** URL-derived identity as sole key, `defaultServer`, `selectedServer` lookup inside a queued effect, merging project rows by display path, unconditional `ensure()` service startup, insecure remote authorization, and shared mutable credential maps without scoping.

**Traps:** a server can report the same project ID/session ID as another; a session can move projects; an endpoint can be re-paired during an old request; a stale cached server may look online in the overview; a tunnel to localhost is still remote by privilege model.

**Acceptance:** three profiles with overlapping names/IDs; rapid connect/disconnect; expired pairing; 401/409; server replaced while prompt pending; remote Windows path on Linux frontend; local process exit while sessions still exist; multi-window close without shutting server. Test that no action ever lands on the wrong server.
