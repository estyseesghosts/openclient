# Compatibility contract

The repository rename and extraction do not migrate user data or protocol
identity. Keep these existing interfaces stable:

- `ServerId`, qualified session/project identities, connection epochs, and
  profile identity remain as defined by `identity` and `profiles`.
- Persisted redb schemas, credential references, keyring namespaces, and the
  shared `profiles.redb` location are unchanged. Margarita continues to use
  Sandcat's existing profile database (`%LOCALAPPDATA%\sandcat\profiles.redb`
  on Windows and the existing `sandcat` data directory on Unix-like systems),
  while its separate local application state remains under `margarita`.
- Environment variable names and the `sandcat-cli` package/binary name remain
  unchanged.
- Transcript export continues to read `sandcat.transcript.v1` and
  `sandcat.transcript.v2`; new exports keep the existing schema identifier.
- Existing transport user-agent and service registration spellings are
  compatibility surfaces, not opportunities for bulk renaming.

The repository boundary does not authorize a database reset, server re-pairing,
credential migration, or session re-identification. Existing profile and
storage migration tests remain part of the workspace suite.
