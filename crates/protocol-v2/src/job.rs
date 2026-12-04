//! Background job records (`experimental.job.list`).

use identity::SessionId;
use serde::Deserialize;
use serde::Serialize;

/// `GET /api/experimental/job` response body.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct JobList {
    /// Jobs the server currently knows about.
    pub data: Vec<JobInfo>,
}

/// One background job.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct JobInfo {
    /// Job identity.
    pub id: String,
    /// What kind of work this is.
    pub kind: JobKind,
    /// Owning session.
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    /// Lifecycle status as of this read.
    pub status: JobStatus,
    /// Optional display title.
    #[serde(default)]
    pub title: Option<String>,
    /// Shell identity, for shell jobs.
    #[serde(rename = "shellID", default)]
    pub shell_id: Option<String>,
    /// Command line, for shell jobs.
    #[serde(default)]
    pub command: Option<String>,
    /// Child session, for subagent jobs.
    #[serde(rename = "childSessionID", default)]
    pub child_session_id: Option<SessionId>,
    /// Agent name, for subagent jobs.
    #[serde(default)]
    pub agent: Option<String>,
    /// Task description, for subagent jobs.
    #[serde(default)]
    pub description: Option<String>,
}

/// Background job family. Newer servers add families.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum JobKind {
    /// A shell command.
    Shell,
    /// A child agent session.
    Subagent,
    /// A family this build does not interpret.
    #[serde(other)]
    Other,
}

/// Background job lifecycle.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum JobStatus {
    /// Still running.
    Running,
    /// Finished successfully.
    Completed,
    /// Failed.
    Error,
    /// Cancelled.
    Cancelled,
    /// A status this build does not interpret.
    #[serde(other)]
    Unknown,
}

#[cfg(test)]
mod tests {
    use super::JobKind;
    use super::JobList;
    use super::JobStatus;

    #[test]
    fn shell_and_future_job_families_decode() {
        let list: JobList = serde_json::from_str(
            r#"{"data":[
              {"kind":"shell","id":"job_1","sessionID":"ses_1","status":"running",
               "time":{"started":1},"shellID":"sh_1","command":"cargo test"},
              {"kind":"codemode","id":"job_2","sessionID":"ses_1","status":"paused",
               "time":{"started":1}}
            ]}"#,
        )
        .expect("jobs");
        assert_eq!(list.data[0].kind, JobKind::Shell);
        assert_eq!(list.data[0].shell_id.as_deref(), Some("sh_1"));
        assert_eq!(list.data[1].kind, JobKind::Other);
        assert_eq!(list.data[1].status, JobStatus::Unknown);
    }

    #[test]
    fn a_job_without_an_owner_is_rejected() {
        let raw = r#"{"data":[{"kind":"shell","id":"job_1","status":"running"}]}"#;
        assert!(serde_json::from_str::<JobList>(raw).is_err());
    }
}
