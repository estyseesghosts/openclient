# Platform support matrix (cleanup-3 Task 16)

The shared crates are renderer-free. They must build and run on Windows and
Linux without GPUI, Silvestris, clipboard, terminal input or a second network
stack.

| Capability | Windows | Linux | macOS / iOS | Android |
|---|---|---|---|---|
| `platform-api` build | yes | yes | stub | stub |
| Secret storage | Windows Credential Manager (`WindowsSecretStore`) | Secret Service via `secret-tool` (`SecretServiceStore`), fail-closed | fail-closed | fail-closed |
| Local-service discovery | tested Windows adapter | reports `None` | reports `None` | reports `None` |
| External URL open | Windows adapter | reports unsupported | reports unsupported | reports unsupported |
| Transport TLS | Schannel (native-tls) | OpenSSL (native-tls) | OpenSSL/native-tls | rustls + ring |
| Manual endpoint pairing | yes | yes | yes | yes |
| Persistent pairing claim | yes | yes, when a Secret Service is unlocked | no | no |

## Linux secret storage (cleanup-9 Task 20)

On Linux `PlatformSecretStore` is `SecretServiceStore`
(`crates/platform-api/src/secret_service.rs`). It runs libsecret's
`secret-tool`, so it works with any freedesktop Secret Service provider:
GNOME Keyring, KWallet 5.97+ or KeePassXC with its Secret Service
integration enabled. Install `libsecret` (Fedora) or `libsecret-tools`
(Debian/Ubuntu).

- Items carry `service=sandcat` and `reference=<SecretRef>`. Lookups match
  both, so profiles are isolated from each other and from other apps.
- The secret goes over the child's stdin and comes back on stdout. It is
  never an argument or an environment variable. A test checks the logged
  argument list.
- `secret-tool` 0.21 exits 0 even after "Cannot create an item in a locked
  collection". The adapter treats any stderr output as failure and reads
  every write back, so a write that did not persist is an error.
- **Fail closed.** `open()` fails if `secret-tool` is missing or no session
  bus is reachable (SSH, containers, a bare TTY). Writes fail if the
  collection is locked. Nothing ever falls back to a plaintext file.

Alternatives considered: the `keyring` crate's Secret Service backend and a
direct `zbus` client. Both add a D-Bus stack to the core. `secret-tool` is the
reference client and is already on every desktop that has a Secret Service.

Other non-Windows targets keep `UnverifiedSecretStore`, whose `open()` and
every operation fail. `PLATFORM_STATUS` states that limitation.

## Trust boundary

- Profile persistence stores a `SecretRef`; the value never appears in a URL,
  command line or log.
- `SecretRef::for_server` scopes every credential to its `ServerId`, so two
  profiles cannot read each other's secret.
- Local discovery is a platform adapter concern. On Linux the stub returns
  `None`, so loopback is never treated as proof of local ownership.
- The portable core does not start, stop or update OpenCode.
- Manual endpoints stay available; TLS verification is not disabled.

## Linux verification

Run in WSL (Fedora, `rustc 1.98.1`), from the repository root:

```sh
export CARGO_TARGET_DIR=/tmp/sandcat-linux-target
export CARGO_BUILD_BUILD_DIR=/tmp/sandcat-linux-build
cargo test -p platform-api -p profiles -p client-core -p transport --locked
# Opt-in: writes and removes one item in the session keyring.
SANDCAT_SECRET_SERVICE_TEST=1 cargo test -p platform-api --locked session_secret_service
```

Task 20 evidence (WSL Fedora 44, 2026-11-29): `platform-api` 65 tests and
`profiles` 18 + 15 tests pass. The opt-in keyring test fails closed as
designed, because WSL's default collection is locked and has no unlock
prompt: `Backend { operation: "write", message: "secret-tool: Cannot create
an item in a locked collection" }`. A desktop session with an unlocked
keyring is needed to see the round trip pass.

Evidence from this pass:

- `platform-api`: 58 tests pass, including the fail-closed store tests that
  previously only compiled on macOS/iOS.
- `profiles`: 11 unit tests and 15 local-profile integration tests pass.
- `client-core`: 62 tests pass.
- `transport`: 27 + 18 + 1 tests pass, including
  `a_tls_only_endpoint_refuses_a_plaintext_server_without_falling_back`.
- `registration` now defines the Unix ACL stage (mode checked before open) so
  Linux compiles without weakening the Windows ACL path.
- Linux test fixtures create registration files with mode `0600`; production
  discovery still rejects group/other permission bits (`InsecurePermissions`).

## TLS review

On Linux, `transport` selects `reqwest` with `native-tls`; the build links
OpenSSL and completes against the distro toolchain. TLS verification remains
enabled. A `TlsOnly` endpoint pointed at a plaintext listener fails closed as a
transport error and never retries over HTTP. Android keeps its rustls/ring
configuration. Windows keeps Schannel.

## Not claimed

Linux local-service discovery is a follow-up. The Secret Service round trip
against an unlocked desktop keyring has not been recorded yet. The fake-tool
tests cover the protocol, and the locked-keyring run covers failing closed.
