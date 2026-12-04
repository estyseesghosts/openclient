# ADR 0003 - Target-specific TLS backends

- **Status:** accepted for Windows; Android path declared unverified
- **Date:** 2026-11-22
- **Affects:** `crates/transport/Cargo.toml`, `Cargo.toml`

## Problem

`crates/transport` needs HTTPS and SSE over TLS on two very different
toolchains. A single backend failed on this host:

1. **rustls with the `aws-lc-rs` provider** pulls `aws-lc-sys`, whose C build
   failed under the Windows GNU host because the generated include path was
   rendered as an 8.3 short path (`CARGO~1\...\AWS-LC~2.0`) and the expected
   header was not found.
2. **rustls with the `ring` provider** compiled but the GNU link failed with
   undefined `ring_core_0_17_14__fiat_curve25519_adx_mul` symbols.
3. **OpenSSL** is not a dependency this project wants to require on Android.

## Decision

Select the backend per target in `crates/transport/Cargo.toml`:

| Target | Backend | Why |
|---|---|---|
| `cfg(windows)` | `reqwest` + `native-tls` (Schannel) | Uses the OS trust store and the OS TLS stack; no C toolchain build, no GNU link problem. |
| `cfg(target_os = "android")` | `reqwest` (`rustls-no-provider`) + `rustls` with the `ring` provider | Pure-Rust crypto, no OpenSSL cross-compile; Android ships a modern enough linker for ring. |
| other | `native-tls` | Only a placeholder until that platform is actually targeted; no claim is made. |

Both paths keep the transport's public API identical; `ServerEndpoint`,
credential handling, error taxonomy and SSE parsing are backend-agnostic.

## Alternatives considered

| Alternative | Why not |
|---|---|
| Force `rustls`+`ring` everywhere | Link failure on Windows GNU; could be fixed with link flags but that would be a local workaround for a crypto backend the platform already provides. |
| Force `native-tls` everywhere | Android would require an OpenSSL cross-build and a bundled CA story. |
| Disable TLS verification | Violates `PROJECT-RULES.md` rule 23. |
| Vendor a patched `aws-lc-sys` | A large C dependency and an upstream patch for a problem Schannel does not have. |

## Consequences

- Trust roots differ per platform: Schannel uses the Windows certificate store;
  the Android path must be given a trust configuration when it is built.
- The TLS backend is not part of the wire contract, so fixtures and tests do not
  change.
- The Android backend is **compiled nowhere yet**. Until an APK is built and
  pointed at a TLS server, `docs/android.md` must not claim TLS support.

## Rollback

When a single backend builds and links on both targets (for example a future
`rustls` release without the aws-lc include-path issue), collapse the
`[target.*]` sections into one dependency. Re-run the transport integration
tests and one HTTPS probe per platform.

## Tests

- Windows: `cargo test -p transport --test fake_server` (loopback HTTP) plus
  `cargo build --workspace --locked` prove the native-tls path links.
- Plaintext is refused unless explicitly allowed: covered by
  `endpoint::tests::*` in `crates/transport/src/endpoint.rs`.
- Android: not yet verified; see `docs/android.md`.
