# Platform API: local service trust and credentials

`crates/platform-api` is the renderer-free boundary between a server profile and
the operating system. It exists so that "this server is on my machine" is proven
by a platform record, not inferred from a URL.

## Trust model

Local privileges require two independent facts:

1. **A validated registration record** written by the local service into the
   user's OpenCode state directory. The shape is the real client contract in
   `packages/client/src/effect/service.ts`: `{ id, version, url, pid, password }`,
   with `id`, `version` and `password` optional.
2. **An explicit `LocalBinding`** in the profile that names the same
   `ServerId` and the same installation identifier.

`grant(server, local, binding)` returns the local capability set only when both
match. A loopback endpoint, an SSH tunnel, a container forward, an emulator, or
a server claiming to be local never reaches that branch on its own. Remote
profiles still receive `SessionControl` and `ReadProjectData`; they never
receive discovery, process inspection, service start or local file opening.

This is the rule in
[`docs/opencode/local-and-remote-servers.md`](opencode/local-and-remote-servers.md):
presence at `127.0.0.1` is not sufficient, and mobile has no local-service
adapter even when its endpoint is loopback.

## Registration validation

`ServiceRegistrationFile` looks under `$XDG_STATE_HOME/opencode`, falling back to
`~/.local/state/opencode`, for `service-local.json` (local channel) or
`service.json` (released channel). Before a record becomes a
`TrustedLocalInstallation`:

- the containing directory and the file must be real filesystem objects, not
  symlinks or Windows reparse points; the final open uses
  `FILE_FLAG_OPEN_REPARSE_POINT` on Windows and `O_NOFOLLOW` on Linux/Android so
  the checked object is the object read;
- the file must be a regular file no larger than 16 KiB;
- on Unix the file must not be group- or world-accessible;
- on Windows both the file and its containing directory must have a DACL whose
  owner is the current user, SYSTEM or Administrators. Another principal may
  hold read/execute access — the registration already exposes that read — but
  no allow entry may grant write, delete or owner/DACL rights. NULL and absent
  DACLs are rejected, so
  a permissive inherited ACL fails closed instead of being trusted. The check
  reads the owner and a NULL/empty/populated DACL state through
  `win-authorization-sys` and the entries through `windows-acl`; both are safe
  wrappers, so the workspace keeps `unsafe_code = "forbid"`;
- `id` and `version` must be non-empty printable ASCII within bounds;
- `pid` must be greater than zero;
- `password`, when non-empty, must be printable ASCII within bounds, space
  included;
- `url` must parse as absolute HTTP(S), name an explicit port, sit at the
  root path, contain no userinfo, fragment or query, and resolve to a loopback
  address (`127.0.0.0/8`, `::1`, or the name `localhost`);
- a record without `id` is accepted. OpenCode declares the identifier
  optional and regenerates it on every daemon start, so trust is keyed by the
  validated registration source, not by that transient identifier.

Unknown JSON fields are ignored for forward compatibility, matching how the
OpenCode client decodes the record.

`ServiceRegistration::read` returns `None` for an absent record and an error for
a corrupt or unsafe one. "No service registered" and "a service registered
something untrustworthy" are different UI states.

## Credentials

Profiles persist only a `SecretRef` such as `server-<uuid>-auth`; the credential
is a generic credential in the Windows Credential Manager, reached through
`keyring-core` and `windows-native-keyring-store`. Those crates provide safe
wrappers, so the workspace keeps `unsafe_code = "forbid"`.

On Linux the adapter is `SecretServiceStore`, which drives `secret-tool`
against the freedesktop Secret Service. It fails closed when no service is
reachable, sends the secret only over the child's stdin, and bounds every
call with a timeout, so a locked collection reports unavailable instead of
blocking pairing forever.

`SecretString` lives in `crates/secrets` and is shared with the transport. Its
`Debug` is redacted and its buffer is zeroed on drop. `MemorySecretStore` exists
for tests and ephemeral sessions; it does not persist and production profiles do
not use it as a fallback.

`SecretRef` is validated to `[A-Za-z0-9._-]`, so it is safe in logs and in the
profile record. It is scoped by `ServerId`, so two profiles with the same alias
or endpoint cannot read each other's secret.

## Desktop profile flow

`crates/profiles` owns the step from discovery to a connection:

1. `ensure_local_server_id` stores one `ServerId` in the database preferences;
   it does not change when an alias or port changes. Each manual pairing gets a
   new `ServerId`, and `stored_servers` lists every pairing.
2. `discover_local_candidate` checks the released `service.json` channel first,
   then `service-local.json`. Wildcard bind addresses are rewritten to loopback.
3. `resolve_local` with `BindingPolicy::BindIfMissing` may bind only when no
   profile exists yet; with `BindingPolicy::ExistingOnly`, it requires the stored
   `local_installation` and never rebinds implicitly.
4. `bind_local_service`/`load_local_service` write and read the credential
   through the supplied `SecretStore`, then verify `grant` before returning a
   local capability set.
5. `resolve_local` persists `local_installation` and `auth_ref` in
   `ServerProfile`; the secret itself is never written to redb. Manual pairing
   (`pair_manual`) persists `allow_plaintext`, the endpoint and an `auth_ref`,
   and writes the password to the same store.

The desktop shell uses this automatically on first launch. If no record exists,
it opens a setup panel that pairs a URL and password; the result is saved and
selected for later launches. There is no environment switch required.
`SANDCAT_SERVER_URL` and `SANDCAT_USE_LOCAL_SERVICE=1` remain explicit overrides
for development.

## Verified

- `platform-api` unit tests: capability fail-closed cases, endpoint and field
  rejection, oversized and symlinked records, missing identifiers, discovery of
  a valid record, secret-reference validation, memory-store isolation, and a
  live Credential Manager write/overwrite/read/delete round trip.
- `profiles` integration tests: first-use bind and persisted reconnect, replaced
  installation reported as `TrustChanged` with no local capability, unbound
  record producing no capability, manual profile not rebound implicitly,
  missing stored credential failing closed, password rotation updating the
  store, password removal clearing `auth_ref`, port change preserving the
  binding, and invalid stored server identifiers.
- A Windows-only integration test runs the same flow through the real
  `WindowsSecretStore` and proves a replaced installation fails closed.
- The desktop local path was run against a synthetic registration pointing at
  the fake server; it connected with the persisted server id and created the
  profile database.
- `cargo test --workspace --locked` and
  `cargo clippy --workspace --all-targets --locked -- -D warnings` pass.

## macOS and iOS build stubs

`PlatformSecretStore` is the application-facing name for the credential store.
On Windows it resolves to the tested `WindowsSecretStore`, and on Linux to
`SecretServiceStore`. On macOS and iOS it resolves to `UnverifiedSecretStore`,
which fails closed on every operation and reports `PLATFORM_STATUS` for
diagnostics. Registration discovery is shared validated file reading on every
target, released channel first, but binding still needs a working secret
store, so those builds require manual pairing. The stubs exist so the
workspace surface stays honest and buildable, not as a supported product.

These stubs have **not** been compiled for macOS or iOS in this environment:
the Rust target toolchains are not installed. Treat the target build as
unverified until native hardware testing is recorded in the release checklist.

## Not verified or not implemented

- macOS and iOS have no native credential, discovery or window adapter; the
  fail-closed stub above is the entire implementation.
- A live discovery run against a real OpenCode 2.3.0 `service.json` is recorded
  in `README.md` (2026-11-23), including a clean profile and an empty Credential
  Manager namespace. Automated tests still use records in temporary state
  directories. Live probing is opt-in and must not start, stop or reconfigure
  the user's service.
- The first-launch setup panel pairs a manual URL. Preferences now offers a
  Servers table and an Add Server sheet; removing a paired server is still not
  available in this build.
- Windows file ACLs are read (owner and DACL entries via `win-authorization-sys`
  and `windows-acl`) but never rewritten. The record must be in the user's
  profile, and the regular-file and reparse-point checks are also enforced.
- A concurrent same-user swap of an ancestor directory between the directory
  check and the open is not fully eliminated. The opened final component is
  checked again, and the state directory is user-private, but this is not a
  kernel-enforced directory-relative walk.
- No macOS credential adapter; the fail-closed stub above is the entire
  implementation there. Linux has `SecretServiceStore`, exercised against a
  recording stand-in for `secret-tool` rather than a live session keyring in
  routine tests. Android has no local-service adapter.
