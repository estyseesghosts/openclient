//! Bulk status reads: the server's running-session list and its job list.
//!
//! Each read answers for every session of the server in one request. The
//! catalog alone says nothing about what runs, so these reads supply the
//! authoritative activity and background state of sessions nobody has opened.
//! A complete answer is authoritative: a session missing from the running
//! list is not running, and a session missing from the job list has no jobs.
//! An error keeps the last known state instead of inventing one.

use std::collections::HashMap;
use std::collections::HashSet;
use std::time::Duration;

use harness_api::BackendError;
use harness_api::JobInfo;
use identity::ConnectionEpoch;
use identity::SessionId;
use identity::SessionKey;

use super::Actor;
use super::Completion;
use crate::snapshot::JobsState;
use crate::snapshot::SessionActivity;
use crate::snapshot::SessionSummary;

/// Pause between status refreshes while connected. Lifecycle events cover
/// most changes at once; this bounds how long a missed event can stay wrong.
pub(super) const STATUS_REFRESH: Duration = Duration::from_secs(15);

/// Background jobs grouped by their owning session. A job without an owner
/// cannot be attributed to any catalog row, so it is dropped here.
pub(super) fn group_jobs_by_owner(jobs: Vec<JobInfo>) -> HashMap<SessionId, Vec<JobInfo>> {
    let mut grouped: HashMap<SessionId, Vec<JobInfo>> = HashMap::new();
    for job in jobs {
        if let Some(owner) = job.session_id.clone() {
            let owner = SessionId::try_new(owner.as_str()).ok();
            if let Some(owner) = owner {
                grouped.entry(owner).or_default().push(job);
            }
        }
    }
    grouped
}

/// Whether a session appears in a complete running-session list.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Listing {
    Listed,
    Unlisted,
}

/// The activity a complete running-session list implies for one catalog row.
/// `None` when the row is already consistent with the list.
pub(super) fn implied_activity(
    listing: Listing,
    current: &SessionActivity,
) -> Option<SessionActivity> {
    match (listing, current) {
        (Listing::Listed, current) if !current.is_working() => Some(SessionActivity::Busy),
        (Listing::Unlisted, SessionActivity::Idle) => None,
        (Listing::Unlisted, _) => Some(SessionActivity::Idle),
        (Listing::Listed, _) => None,
    }
}

fn listing_of(listed: bool) -> Listing {
    if listed {
        Listing::Listed
    } else {
        Listing::Unlisted
    }
}

/// Which catalog rows a running-session list may still change: those whose
/// activity was not observed after the read began.
pub(super) fn rows_open_to_list(
    summaries: &[SessionSummary],
    observed_after: impl Fn(&SessionKey) -> bool,
) -> Vec<SessionKey> {
    summaries
        .iter()
        .filter(|summary| !observed_after(&summary.key))
        .map(|summary| summary.key.clone())
        .collect()
}

impl Actor {
    /// Reads the running-session list. Coalesced: one read in flight, and a
    /// trigger during it schedules exactly one follow-up.
    pub(super) fn request_running_sessions(&mut self) {
        let Some(client) = self.connection.client.clone() else {
            return;
        };
        if self.jobs.running_in_flight.is_some() {
            self.jobs.running_again = true;
            return;
        }
        let epoch = self.connection.epoch;
        let started_generation = self.current_catalog_generation();
        let id = self.next_request();
        self.jobs.running_in_flight = Some(id);
        self.spawn_bulk_request(id, async move {
            let result = super::bounded_request(client.running_sessions()).await;
            Completion::RunningSessions {
                epoch,
                started_generation,
                result,
            }
        });
    }

    /// Reads every job of the server in one request. Coalesced like
    /// [`Self::request_running_sessions`].
    pub(super) fn request_all_jobs(&mut self) {
        if !self.supports(harness_api::Feature::Jobs) {
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            return;
        };
        if self.jobs.all_jobs_in_flight.is_some() {
            self.jobs.all_jobs_again = true;
            return;
        }
        let epoch = self.connection.epoch;
        let id = self.next_request();
        self.jobs.all_jobs_in_flight = Some(id);
        self.spawn_bulk_request(id, async move {
            let result = super::bounded_request(client.jobs().list_all()).await;
            Completion::AllJobs { epoch, result }
        });
    }

    /// Both bulk reads, as one refresh.
    pub(super) fn refresh_status(&mut self) {
        self.jobs.last_status_refresh = Some(std::time::Instant::now());
        self.request_running_sessions();
        self.request_all_jobs();
    }

    /// Refreshes both bulk reads when the periodic interval has elapsed. The
    /// actor's shell tick calls this, so the refresh owns no timer of its own
    /// and never counts as a request in flight while it waits.
    pub(super) fn status_tick(&mut self) {
        let due = self
            .jobs
            .last_status_refresh
            .is_none_or(|at| at.elapsed() >= STATUS_REFRESH);
        if due && self.connection.client.is_some() {
            self.refresh_status();
        }
    }

    pub(super) fn complete_running_sessions(
        &mut self,
        epoch: ConnectionEpoch,
        started_generation: u64,
        result: Result<Vec<SessionId>, BackendError>,
    ) {
        if epoch != self.connection.epoch {
            return;
        }
        self.jobs.running_in_flight = None;
        if std::mem::take(&mut self.jobs.running_again) {
            self.request_running_sessions();
        }
        let Ok(running) = result else {
            // Keep the last known activity; an error is not an empty list.
            self.publish();
            return;
        };
        let listed: HashSet<SessionId> = running.into_iter().collect();
        let open = rows_open_to_list(&self.sessions.all, |key| {
            self.sessions
                .observations
                .get(key)
                .is_some_and(|observation| observation.activity > started_generation)
        });
        let mut changes: Vec<(SessionKey, SessionActivity)> = Vec::new();
        for key in open {
            let Some(summary) = self.sessions.all.iter().find(|summary| summary.key == key) else {
                continue;
            };
            if let Some(activity) = implied_activity(
                listing_of(listed.contains(key.session())),
                &summary.activity,
            ) {
                changes.push((key, activity));
            }
        }
        if changes.is_empty() {
            self.publish();
            return;
        }
        for (key, activity) in changes {
            if let Some(summary) = self
                .sessions
                .all
                .iter_mut()
                .find(|summary| summary.key == key)
            {
                summary.busy = activity.is_working();
                summary.activity = activity;
            }
            self.stamp_activity_observed(&key);
        }
        self.publication.sessions_revision = self.publication.sessions_revision.wrapping_add(1);
        self.publish();
    }

    pub(super) fn complete_all_jobs(
        &mut self,
        epoch: ConnectionEpoch,
        result: Result<Vec<JobInfo>, BackendError>,
    ) {
        if epoch != self.connection.epoch {
            return;
        }
        self.jobs.all_jobs_in_flight = None;
        if std::mem::take(&mut self.jobs.all_jobs_again) {
            self.request_all_jobs();
        }
        match result {
            Ok(jobs) => {
                let mut grouped = group_jobs_by_owner(jobs);
                for summary in &self.sessions.all {
                    let owned = grouped.remove(summary.key.session()).unwrap_or_default();
                    self.jobs
                        .sessions
                        .insert(summary.key.clone(), JobsState::Confirmed(owned));
                }
            }
            Err(error) => {
                for summary in &self.sessions.all {
                    let state = match self.jobs.sessions.remove(&summary.key) {
                        _ if error.status == Some(404) => JobsState::Unsupported,
                        Some(JobsState::Confirmed(jobs) | JobsState::Stale(jobs)) => {
                            JobsState::Stale(jobs)
                        }
                        Some(JobsState::Unsupported) => JobsState::Unsupported,
                        _ => JobsState::Unavailable,
                    };
                    self.jobs.sessions.insert(summary.key.clone(), state);
                }
            }
        }
        self.publish_child_watch();
        self.publish();
    }
}

#[cfg(test)]
mod tests {
    use harness_api::JobInfo;
    use identity::SessionId;

    use super::group_jobs_by_owner;
    use super::implied_activity;
    use super::Listing;
    use crate::snapshot::SessionActivity;

    fn job(id: &str, owner: Option<&str>) -> JobInfo {
        JobInfo {
            id: id.into(),
            session_id: owner.map(|owner| SessionId::try_new(owner).expect("owner")),
            kind: "shell".into(),
            status: "running".into(),
            title: None,
            command: None,
            description: None,
            shell_id: None,
            child_session_id: None,
        }
    }

    #[test]
    fn a_complete_running_list_is_authoritative_for_every_row() {
        let retry = SessionActivity::Retry {
            attempt: 1,
            message: "x".into(),
            next_ms: 0,
        };
        assert_eq!(
            implied_activity(Listing::Listed, &SessionActivity::Unknown),
            Some(SessionActivity::Busy)
        );
        assert_eq!(
            implied_activity(Listing::Listed, &SessionActivity::Idle),
            Some(SessionActivity::Busy)
        );
        assert_eq!(
            implied_activity(Listing::Listed, &SessionActivity::Busy),
            None
        );
        assert_eq!(
            implied_activity(Listing::Listed, &retry),
            None,
            "a retry is already working"
        );
        assert_eq!(
            implied_activity(Listing::Unlisted, &SessionActivity::Unknown),
            Some(SessionActivity::Idle),
            "an unlisted session is idle, never left unknown"
        );
        assert_eq!(
            implied_activity(Listing::Unlisted, &SessionActivity::Busy),
            Some(SessionActivity::Idle)
        );
        assert_eq!(
            implied_activity(Listing::Unlisted, &SessionActivity::Idle),
            None
        );
    }

    #[test]
    fn jobs_group_by_owner_and_an_unowned_job_is_not_attributed() {
        let grouped = group_jobs_by_owner(vec![
            job("a", Some("ses_one")),
            job("b", Some("ses_two")),
            job("c", Some("ses_one")),
            job("orphan", None),
        ]);
        let one = SessionId::try_new("ses_one").expect("id");
        let two = SessionId::try_new("ses_two").expect("id");
        assert_eq!(grouped.get(&one).map(Vec::len), Some(2));
        assert_eq!(grouped.get(&two).map(Vec::len), Some(1));
        assert_eq!(grouped.len(), 2, "the unowned job is listed for nobody");
    }
}
