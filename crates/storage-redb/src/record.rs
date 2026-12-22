//! Versioned record envelopes and the record types stored in redb.
//!
//! Every stored value is `[record_version: u16 BE][JSON payload]`. Unknown
//! newer versions are reported to the caller, which decides whether that is a
//! recoverable cache miss or a critical failure. Nothing is ever "repaired" by
//! discarding data silently.
//!
//! Records hold no credentials and no endpoint credentials. An endpoint is the
//! sanitized base URL that `transport::ServerEndpoint` already validated; the
//! secret lives in the platform credential store.

use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde::Serialize;

use crate::StorageError;

/// Current schema version written to `schema_metadata`.
pub(crate) const SCHEMA_VERSION: u64 = 3;

/// Persistent namespace and revision for a server, including after unpair.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ProfileIdentity {
    /// Immutable harness namespace.
    pub harness: crate::HarnessKind,
    /// Revision advanced by each profile change and deletion.
    pub generation: u64,
}

/// A profile and its atomic revision, suitable for a later compare-and-set.
#[derive(Clone, Debug, PartialEq)]
pub struct ProfileSnapshot {
    /// Persisted profile, absent after unpair.
    pub profile: Option<ServerProfile>,
    /// Identity retained even after unpair, or absent for a never-used ID.
    pub identity: Option<ProfileIdentity>,
}

/// Supported version of the server-profile record.
///
/// Version 2 adds [`ServerProfile::local_source`]. Version 3 adds the harness
/// discriminator; versions 1 and 2 decode as OpenCode. Version 3 requires
/// the discriminator. Schema version 3 adds the unpair journal and profile generations.
/// Version 4 adds [`ServerProfile::amaretto`]; versions 1 to 3 decode with it
/// absent, and version 4 requires the harness discriminator like version 3.
pub(crate) const PROFILE_VERSION: u16 = 4;

/// Durable profile-removal intent. Secrets remain in the platform store.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum UnpairPhase {
    /// Profile is reserved; the original credential has not been removed.
    Preparing,
    /// A protected backup exists; the original may have been removed.
    BackupReady,
    /// Original credential was restored; backup cleanup remains.
    Restored,
    /// Profile and scoped data were removed; backup cleanup remains.
    Detached,
}

/// Restart-surviving intent for one unpair operation.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct PendingUnpair {
    /// Unique operation identifier, never reused for this server.
    pub operation: identity::ServerId,
    /// Profile captured before unpair; used for compare-and-set.
    pub profile: ServerProfile,
    /// Namespace and generation captured with the profile.
    pub identity: ProfileIdentity,
    /// Unique credential-store backup reference.
    pub backup_ref: Option<String>,
    /// Last durably confirmed step.
    pub phase: UnpairPhase,
}
/// Supported version of the session record.
pub(crate) const SESSION_VERSION: u16 = 1;
/// Supported version of the message record.
pub(crate) const MESSAGE_VERSION: u16 = 1;
/// Supported version of the draft record.
///
/// Version 2 adds the write revision, attachment descriptors, agent mentions
/// and the removal marker. Version 1 records decode with revision 0, so any
/// revision this build issues supersedes them.
pub(crate) const DRAFT_VERSION: u16 = 2;
/// Supported version of the submitted-prompt record.
pub(crate) const SUBMISSION_VERSION: u16 = 1;
/// Supported version of the view-state record.
pub(crate) const VIEW_STATE_VERSION: u16 = 1;
/// Supported version of the preference record.
pub(crate) const PREFERENCE_VERSION: u16 = 1;

/// Supported version of the prompt history record.
pub(crate) const HISTORY_VERSION: u16 = 1;
/// Supported version of the plan record.
pub(crate) const PLAN_VERSION: u16 = 1;
/// Queue record schema.
pub(crate) const QUEUE_VERSION: u16 = 1;

/// One session's plan document. Its meaning belongs to the client core.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PlanRecord {
    /// Write revision, starting at 1.
    pub revision: u64,
    /// The encoded document.
    pub body: String,
}

/// Result of a compare-and-swap plan write.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PlanWrite {
    /// Stored at this revision.
    Written(u64),
    /// Someone else wrote first; this is what is stored now.
    Conflict(Option<PlanRecord>),
}

/// A configured server. Credentials are deliberately absent.
///
/// All-public fields are a deliberate record-literal convention in this
/// workspace, so this struct intentionally carries no non_exhaustive
/// attribute.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ServerProfile {
    /// Harness family fixed for this server identity.
    #[serde(default = "legacy_harness")]
    pub harness: crate::HarnessKind,
    /// User-visible alias, if the user named the server.
    pub alias: Option<String>,
    /// Sanitized base URL (scheme, host, port, optional path prefix).
    pub endpoint: String,
    /// Whether trusted platform discovery reported a same-machine service.
    /// This is a recorded claim, not a live capability grant.
    pub local: bool,
    /// Deprecated generation identifier from profile version 1.
    ///
    /// OpenCode regenerates this value on every daemon start, so it is not an
    /// installation identity. It is retained only to migrate a version 1
    /// profile; new writes never use it as a trust key.
    #[serde(default)]
    pub local_installation: Option<String>,
    /// The validated local registration source this profile trusts.
    ///
    /// `None` for remote profiles and for a version 1 local profile that has
    /// not migrated yet.
    #[serde(default)]
    pub local_source: Option<LocalSourceRecord>,
    /// Platform credential-store reference. The secret itself is never here.
    #[serde(default)]
    pub auth_ref: Option<String>,
    /// Whether this profile may use plaintext HTTP.
    ///
    /// Recorded at pairing time from the caller's explicit decision (a
    /// validated local service or `SANDCAT_ALLOW_INSECURE`). A remote profile
    /// is TLS-only unless this is true.
    #[serde(default)]
    pub allow_plaintext: bool,
    /// When the profile was paired, milliseconds since the epoch.
    pub paired_at_ms: i64,
    /// How to start Codex. Present exactly for Codex profiles, whose
    /// [`Self::endpoint`] is empty: Codex is a child process, not an address.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codex: Option<CodexLaunchRecord>,
    /// How to reach Amaretto. Present exactly for Amaretto profiles, whose
    /// [`Self::endpoint`] is empty: Amaretto is a local daemon socket, not
    /// an address.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub amaretto: Option<AmarettoLaunchRecord>,
}

/// The Amaretto daemon a person chose. It holds no credential.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct AmarettoLaunchRecord {
    /// Absolute path of the daemon Unix socket.
    pub socket: String,
    /// Directory a started session would use.
    #[serde(default)]
    pub working_directory: String,
}

/// The Codex installation a person chose. It holds no credential.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct CodexLaunchRecord {
    /// Absolute path of the executable.
    pub executable: String,
    /// Directory the process starts in.
    #[serde(default)]
    pub working_directory: Option<String>,
    /// Variables added to the inherited environment, such as `CODEX_HOME`.
    #[serde(default)]
    pub environment: std::collections::BTreeMap<String, String>,
}

fn legacy_harness() -> crate::HarnessKind {
    crate::HarnessKind::OpenCode
}

/// Which registration channel and validated path a local profile trusts.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LocalSourceRecord {
    /// `default` for `service.json`, `local` for `service-local.json`.
    pub channel: String,
    /// Absolute path of the validated registration file.
    pub path: String,
}

impl LocalSourceRecord {
    /// Records the channel and path.
    #[must_use]
    pub fn new(channel: impl Into<String>, path: impl Into<String>) -> Self {
        Self {
            channel: channel.into(),
            path: path.into(),
        }
    }
}

/// One session summary. Identity fields are stored as validated strings and
/// must be revalidated when read.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SessionRecord {
    /// Upstream session identifier.
    pub session_id: String,
    /// Upstream project identifier.
    pub project_id: String,
    /// Server's own location spelling. Never normalized.
    pub location: String,
    /// Display title.
    pub title: String,
    /// Parent session for subagent sessions.
    pub parent_session_id: Option<String>,
    /// Server update time, milliseconds since the epoch.
    pub updated_ms: i64,
    /// Whether the session is archived.
    pub archived: bool,
    /// Monotonic local revision of this record. Older writes are rejected.
    pub revision: u64,
}

/// One cached message payload.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct MessageRecord {
    /// Upstream message identifier.
    pub message_id: String,
    /// Owning session, repeated here so cache eviction can remove the index
    /// entry without decoding the binary key.
    pub session_id: String,
    /// Server order key (message creation time in milliseconds, or the
    /// authoritative cursor when one exists).
    pub order_ms: i64,
    /// Canonical message as received, before projection.
    pub payload: serde_json::Value,
    /// Local revision of this payload. A lower revision is stale and ignored.
    pub revision: u64,
    /// When the client observed the payload.
    pub observed_ms: i64,
}

/// A durable prompt draft: composer content that has not been sent.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct DraftRecord {
    /// Exact draft text.
    pub text: String,
    /// Last edit time, milliseconds since the epoch. Informational only;
    /// ordering uses `revision`.
    pub updated_ms: i64,
    /// Monotonic write revision issued by the storage worker.
    #[serde(default)]
    pub revision: u64,
    /// What was attached. The file bytes are never stored.
    #[serde(default)]
    pub attachments: Vec<AttachmentDescriptor>,
    /// Durable file references transferred from a queue entry.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recalled_files: Vec<crate::queue::QueuedFile>,
    /// Mentioned agent names.
    #[serde(default)]
    pub agents: Vec<String>,
    /// Marks a removal, so a delayed older write cannot bring the text back.
    #[serde(default)]
    pub removed: bool,
}

/// The safe, restart-surviving description of one attachment.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AttachmentDescriptor {
    /// Display name. Never a local path.
    pub name: String,
    /// Sniffed MIME type.
    pub mime: String,
    /// Size in bytes.
    pub bytes: u64,
}

/// A prompt handed to the server whose outcome is not yet settled.
///
/// Kept apart from [`DraftRecord`] so accepting one prompt can never delete
/// newer unsent text, and so an unknown outcome survives a restart without
/// being sent again.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct SubmissionRecord {
    /// Draft revision at the moment of sending; unique across restarts.
    pub revision: u64,
    /// The client operation that carried it. Unique only within one run.
    pub operation: u64,
    /// Exact submitted text.
    pub text: String,
    /// Send time, milliseconds since the epoch.
    pub updated_ms: i64,
    /// What was attached.
    #[serde(default)]
    pub attachments: Vec<AttachmentDescriptor>,
    /// Mentioned agent names.
    #[serde(default)]
    pub agents: Vec<String>,
}

/// Per-window, per-session reading state.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ViewStateRecord {
    /// Stable transcript item the reader anchored to.
    pub anchor_item: Option<String>,
    /// Whether the view was following the tail.
    pub follow_tail: bool,
    /// When this state was last written.
    pub updated_ms: i64,
}

/// Whether a cache write was applied or rejected as stale.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CachePut {
    /// The record was written.
    Written,
    /// A newer revision is already cached.
    Stale,
}

/// Decodes a profile, allowing the implicit OpenCode kind only for legacy versions.
pub(crate) fn decode_profile(bytes: &[u8]) -> Result<ServerProfile, StorageError> {
    let profile: ServerProfile = decode("server_profiles", PROFILE_VERSION, bytes)?;
    let version = u16::from_be_bytes([bytes[0], bytes[1]]);
    if version >= 3 {
        #[derive(Deserialize)]
        struct RequiredHarness {
            harness: crate::HarnessKind,
        }
        let required: RequiredHarness =
            serde_json::from_slice(&bytes[2..]).map_err(StorageError::Decode)?;
        debug_assert_eq!(required.harness, profile.harness);
    }
    Ok(profile)
}

/// Encodes a record with its schema version.
pub(crate) fn encode<T: Serialize>(version: u16, record: &T) -> Result<Vec<u8>, StorageError> {
    let payload = serde_json::to_vec(record).map_err(StorageError::Encode)?;
    let mut bytes = Vec::with_capacity(payload.len() + 2);
    bytes.extend_from_slice(&version.to_be_bytes());
    bytes.extend_from_slice(&payload);
    Ok(bytes)
}

/// Decodes a record, rejecting versions this build does not understand.
pub(crate) fn decode<T: DeserializeOwned>(
    table: &'static str,
    supported: u16,
    bytes: &[u8],
) -> Result<T, StorageError> {
    let (header, payload) = bytes
        .split_first_chunk::<2>()
        .ok_or(StorageError::Corrupt {
            table,
            reason: "record is shorter than its version header",
        })?;
    let version = u16::from_be_bytes(*header);
    if version > supported {
        return Err(StorageError::NewerRecord {
            table,
            found: version,
            supported,
        });
    }
    serde_json::from_slice(payload).map_err(StorageError::Decode)
}

/// Reads only a message record's revision without materializing its payload.
///
/// The revision seeds the durable sequence; the body is a large, advisory
/// transcript snapshot that this caller never needs. Unknown fields are
/// skipped by the deserializer rather than decoded into a value tree.
pub(crate) fn decode_message_revision(bytes: &[u8]) -> Result<u64, StorageError> {
    let (header, payload) = bytes
        .split_first_chunk::<2>()
        .ok_or(StorageError::Corrupt {
            table: "message_records",
            reason: "record is shorter than its version header",
        })?;
    let version = u16::from_be_bytes(*header);
    if version > MESSAGE_VERSION {
        return Err(StorageError::NewerRecord {
            table: "message_records",
            found: version,
            supported: MESSAGE_VERSION,
        });
    }
    #[derive(Deserialize)]
    struct RevisionOnly {
        revision: u64,
    }
    let record: RevisionOnly = serde_json::from_slice(payload).map_err(StorageError::Decode)?;
    Ok(record.revision)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn newer_record_versions_are_reported_not_discarded() {
        let bytes = encode(
            DRAFT_VERSION + 1,
            &DraftRecord {
                text: "future".into(),
                updated_ms: 1,
                ..DraftRecord::default()
            },
        )
        .expect("encode");

        let error = decode::<DraftRecord>("draft_records", DRAFT_VERSION, &bytes)
            .expect_err("newer record must fail");
        assert!(matches!(
            error,
            StorageError::NewerRecord { found, supported, .. }
                if found == DRAFT_VERSION + 1 && supported == DRAFT_VERSION
        ));
    }

    #[test]
    fn truncated_records_are_corruption_not_empty_values() {
        let error = decode::<DraftRecord>("draft_records", DRAFT_VERSION, &[0])
            .expect_err("truncated record must fail");
        assert!(matches!(error, StorageError::Corrupt { .. }));
    }

    #[test]
    fn records_roundtrip_exact_text() {
        let draft = DraftRecord {
            text: "C:\\ Répo\\文件\\🙂\n\ttabs".into(),
            updated_ms: 99,
            ..DraftRecord::default()
        };
        let bytes = encode(DRAFT_VERSION, &draft).expect("encode");
        let decoded: DraftRecord = decode("draft_records", DRAFT_VERSION, &bytes).expect("decode");
        assert_eq!(decoded, draft);
    }
}

#[cfg(test)]
mod profile_version_tests {
    use super::*;

    #[test]
    fn a_version_one_profile_decodes_without_a_local_source() {
        let legacy = serde_json::json!({
            "alias": "Local OpenCode",
            "endpoint": "http://127.0.0.1:4096/",
            "local": true,
            "local_installation": "generation-a",
            "auth_ref": null,
            "allow_plaintext": true,
            "paired_at_ms": 7
        });
        let bytes = encode(1, &legacy).expect("encode v1");
        let decoded: ServerProfile = decode_profile(&bytes).expect("v1 decodes");
        assert_eq!(decoded.harness, crate::HarnessKind::OpenCode);
        assert_eq!(decoded.local_source, None);
        assert_eq!(decoded.local_installation.as_deref(), Some("generation-a"));
        assert!(decoded.local);
    }

    #[test]
    fn current_profile_rejects_missing_harness() {
        let legacy = serde_json::json!({"alias": null, "endpoint": "https://example.test", "local": false, "paired_at_ms": 1});
        let bytes = encode(PROFILE_VERSION, &legacy).expect("encode");
        assert!(decode_profile(&bytes).is_err());
        let old = encode(2, &legacy).expect("encode legacy");
        assert_eq!(
            decode_profile(&old).expect("legacy").harness,
            crate::HarnessKind::OpenCode
        );
    }

    #[test]
    fn the_profile_version_bumps_without_changing_the_schema_version() {
        assert_eq!(PROFILE_VERSION, 4);
        assert_eq!(SCHEMA_VERSION, 3, "profile generations add a table");
    }

    #[test]
    fn amaretto_profile_roundtrips_at_version_four() {
        let profile = ServerProfile {
            harness: crate::HarnessKind::Amaretto,
            alias: Some("Amaretto".into()),
            endpoint: String::new(),
            local: true,
            local_installation: None,
            local_source: None,
            auth_ref: None,
            allow_plaintext: false,
            paired_at_ms: 11,
            codex: None,
            amaretto: Some(AmarettoLaunchRecord {
                socket: "/run/user/1000/amaretto.sock".into(),
                working_directory: "/home/terezi/work".into(),
            }),
        };
        let bytes = encode(PROFILE_VERSION, &profile).expect("encode");
        let decoded = decode_profile(&bytes).expect("decode");
        assert_eq!(decoded, profile);
    }

    #[test]
    fn legacy_profiles_decode_without_an_amaretto_record() {
        let legacy = serde_json::json!({
            "harness": "open_code",
            "alias": "Local OpenCode",
            "endpoint": "http://127.0.0.1:4096/",
            "local": true,
            "paired_at_ms": 7
        });
        for version in [1u16, 2, 3] {
            let bytes = encode(version, &legacy).expect("encode legacy");
            let decoded = decode_profile(&bytes).expect("legacy decodes");
            assert_eq!(decoded.harness, crate::HarnessKind::OpenCode);
            assert_eq!(decoded.amaretto, None);
            assert_eq!(decoded.codex, None);
        }
    }
}
