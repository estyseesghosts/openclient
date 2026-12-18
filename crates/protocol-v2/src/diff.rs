//! Server-reported session diff types.
//!
//! The server is authoritative: patches come from `GET /api/session/{id}/diff`
//! and are never reconstructed from tool cards.

use serde::Deserialize;
use serde::Serialize;

/// One changed file reported for a turn or range.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct FileDiff {
    /// Server-relative path.
    pub file: String,
    /// Unified patch text, or the server's truncation marker text.
    pub patch: String,
    /// Added line count.
    pub additions: u64,
    /// Deleted line count.
    pub deletions: u64,
    /// Change kind. A missing status deserializes as [`FileStatus::Unknown`],
    /// matching harness-api, rather than guessing `Modified`.
    #[serde(default = "FileStatus::unknown")]
    pub status: FileStatus,
    /// Whether the server truncated or omitted further changes.
    #[serde(default)]
    pub more: bool,
}

/// Change kind for one file.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum FileStatus {
    /// New file.
    Added,
    /// Removed file.
    Deleted,
    /// Existing file changed.
    Modified,
    /// A future status this client does not interpret, or none reported.
    #[serde(other)]
    Unknown,
}

impl FileStatus {
    /// The status used when the wire omits one.
    fn unknown() -> Self {
        Self::Unknown
    }
}

/// `GET /api/session/{id}/diff` response body.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SessionDiff {
    /// Changed files.
    pub data: Vec<FileDiff>,
}

#[cfg(test)]
mod tests {
    use super::FileStatus;
    use super::SessionDiff;

    #[test]
    fn a_diff_page_preserves_counts_truncation_and_unknown_status() {
        let raw = r#"{"data":[{
            "file":"src/lib.rs","patch":"@@ -1 +1 @@\n-old\n+new",
            "additions":1,"deletions":1,"status":"modified","more":true
        },{
            "file":"new.rs","patch":"+new","additions":1,"deletions":0,"status":"copied"
        }]}"#;
        let diff: SessionDiff = serde_json::from_str(raw).expect("diff");
        assert_eq!(diff.data[0].status, FileStatus::Modified);
        assert!(diff.data[0].more);
        assert_eq!(diff.data[1].status, FileStatus::Unknown);
    }
}
