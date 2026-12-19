//! Portable session overview across several servers.
//!
//! Margarita's overview needs server/project/session identity, activity,
//! pending input and freshness without opening a transcript. This module derives
//! that from published `ServerSnapshot`s and reuses [`SessionIndex`] for family
//! relationships. It owns no layout, row width, colour or input handling.
//!
//! Refresh is revision-driven: a transcript token changes
//! `transcript_revision`, not the session list or connection status, so it does
//! not rebuild the overview index.

use std::collections::HashMap;

use identity::ConnectionEpoch;
use identity::ProjectId;
use identity::ServerId;
use identity::SessionKey;
use runtime::ConnectionStatus;
use runtime::ExecutionResult;
use runtime::ServerSnapshot;
use runtime::SessionActivity;

use crate::session_index::SessionIndex;

/// Whether a server is on this machine or reached remotely.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ServerLocality {
    /// A trusted local service.
    Local,
    /// A manually paired remote service.
    Remote,
    /// Not classified yet. Rows of an unclassified server match neither
    /// the local nor the remote filter until the platform says which it is.
    Unknown,
}

/// Freshness of one server's cached view.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OverviewFreshness {
    /// The connection is live and the data is current.
    Live,
    /// A connection attempt is in progress; rows are cached.
    Connecting,
    /// The connection is offline; rows are cached, not current.
    Offline,
    /// The credential was rejected.
    Unauthorized,
    /// The server does not speak the pinned contract.
    Incompatible,
    /// The supervisor stopped.
    Stopped,
}

impl OverviewFreshness {
    fn from_status(status: ConnectionStatus) -> Self {
        match status {
            ConnectionStatus::Ready => Self::Live,
            ConnectionStatus::Connecting => Self::Connecting,
            ConnectionStatus::Offline => Self::Offline,
            ConnectionStatus::Unauthorized => Self::Unauthorized,
            ConnectionStatus::Incompatible => Self::Incompatible,
            ConnectionStatus::Stopped => Self::Stopped,
        }
    }

    /// Whether cached rows may be presented as current.
    #[must_use]
    pub const fn is_live(self) -> bool {
        matches!(self, Self::Live)
    }
}

/// One server snapshot plus the locality fact only the platform layer knows.
#[derive(Clone, Copy, Debug)]
pub struct OverviewInput<'a> {
    /// Published server snapshot.
    pub snapshot: &'a ServerSnapshot,
    /// Trusted locality classification for that server.
    pub locality: ServerLocality,
}

/// Authoritative value of one session's undelivered prompt queue.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueuedMessages {
    /// The active session's queue was read; zero is authoritative.
    Loaded(usize),
    /// The queue was never read for this session, so its length is unknown.
    NotLoaded,
}

impl QueuedMessages {
    /// The authoritative count, when one is known.
    #[must_use]
    pub const fn count(self) -> Option<usize> {
        match self {
            Self::Loaded(count) => Some(count),
            Self::NotLoaded => None,
        }
    }
}

/// Pending permission and form requests observed for one session.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PendingInput {
    /// Permissions known for this session, including cached ones.
    pub permissions: usize,
    /// Forms known for this session, including cached ones.
    pub forms: usize,
    /// Whether at least one fresh request can be answered on a live
    /// connection right now. Cached, offline and stale requests stay visible
    /// as historical state but are never actionable.
    pub actionable: bool,
}

impl PendingInput {
    /// Total known requests, whether or not they are actionable.
    #[must_use]
    pub const fn total(self) -> usize {
        self.permissions + self.forms
    }

    /// Whether the reader can answer at least one request now.
    #[must_use]
    pub const fn needs_input(self) -> bool {
        self.actionable
    }
}

/// One session row in the overview.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OverviewSession {
    /// Exact qualified session identity.
    pub key: SessionKey,
    /// Display title.
    pub title: String,
    /// Server project identity.
    pub project_id: ProjectId,
    /// Opaque server location spelling; never interpreted as a local path.
    pub location: String,
    /// Parent upstream session, when this is a child.
    pub parent: Option<identity::SessionId>,
    /// Direct child count.
    pub child_count: usize,
    /// Working descendants at any depth on the same server. Counted for every
    /// session, from the catalog's own activity, so a root with a busy child
    /// is never shown as idle work.
    pub busy_descendant_count: usize,
    /// Authoritative server activity.
    pub activity: SessionActivity,
    /// Terminal result of the last execution.
    pub last_execution: Option<ExecutionResult>,
    /// Server-reported last activity, in server clock milliseconds.
    pub updated_ms: i64,
    /// Pending permission and form requests for this exact session.
    pub pending_input: PendingInput,
    /// Undelivered queued prompts, authoritative only for the active session.
    pub queued: QueuedMessages,
    /// Running background jobs from the server's job list for this session.
    /// `None` when that list was not read on a live connection; never zero by
    /// default.
    pub running_jobs: Option<usize>,
    /// Whether the session is archived.
    pub archived: bool,
    /// Local or remote server.
    pub locality: ServerLocality,
    /// Freshness of the row's source.
    pub freshness: OverviewFreshness,
}

/// What one session row is doing, as one explicit state.
///
/// [`OverviewSession::state`] picks exactly one, in this precedence. A row
/// whose source is not live is classified by its last known data; its
/// [`OverviewFreshness`] says the data may be out of date.
///
/// 1. `NeedsInput`: a live, actionable permission or form. The reader must act,
///    so it outranks everything else.
/// 2. `Idle` for an archived row. Archived rows never count as working.
/// 3. `Working`: the session's own activity is busy or retrying.
/// 4. `WorkingInBackground`: the session's own activity is not busy (idle or
///    unknown), but a working descendant or a running background job remains.
///    Work still in progress outranks a failed last execution.
/// 5. `Unknown`: no authoritative activity observation on this connection.
///    Unknown is never presented as `Idle`.
/// 6. `Errored`: the last execution failed and nothing has run since.
/// 7. `Idle`: observed idle, with nothing above applying.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionState {
    /// Observed idle with no background work.
    Idle,
    /// Executing now.
    Working,
    /// Not executing itself, but a descendant or a background job is running.
    WorkingInBackground,
    /// Waiting for a live permission or form answer from the reader.
    NeedsInput,
    /// The last execution failed and nothing has run since.
    Errored,
    /// Not known: no live observation, or no activity read on this connection.
    Unknown,
}

impl OverviewSession {
    /// Whether this row needs the reader's input right now.
    #[must_use]
    pub const fn needs_input(&self) -> bool {
        self.pending_input.needs_input()
    }

    /// Whether the row's last known state is work, in the foreground or in
    /// background, independent of freshness and of whether it also waits on
    /// the reader. The sidebar lists these rows even while their server is
    /// connecting or offline, labelled as last known.
    #[must_use]
    pub fn last_known_working(&self) -> bool {
        !self.archived
            && (self.activity.is_working()
                || self.busy_descendant_count > 0
                || matches!(self.running_jobs, Some(count) if count > 0))
    }

    /// Whether the session is working now: [`Self::last_known_working`] on a
    /// live source. This is the membership rule of [`OverviewFilter::Active`].
    /// It is not the display state: a busy session blocked on a permission is
    /// `NeedsInput` for display and still belongs to the working view.
    #[must_use]
    pub fn is_working(&self) -> bool {
        self.freshness.is_live() && self.last_known_working()
    }

    /// The one state of this row, by the precedence documented on
    /// [`SessionState`]. A row whose source is not live reports its last known
    /// state; [`Self::freshness`] says that it is not current.
    #[must_use]
    pub fn state(&self) -> SessionState {
        if self.needs_input() {
            return SessionState::NeedsInput;
        }
        if self.archived {
            return SessionState::Idle;
        }
        if self.activity.is_working() {
            return SessionState::Working;
        }
        if self.busy_descendant_count > 0 || matches!(self.running_jobs, Some(count) if count > 0) {
            return SessionState::WorkingInBackground;
        }
        if matches!(self.activity, SessionActivity::Unknown) {
            return SessionState::Unknown;
        }
        if self.last_execution == Some(ExecutionResult::Failed) {
            return SessionState::Errored;
        }
        SessionState::Idle
    }
}

/// Sessions grouped by one qualified server/project/location.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OverviewProject {
    /// Owning server.
    pub server: ServerId,
    /// Server project identity.
    pub project_id: ProjectId,
    /// Opaque location spelling.
    pub location: String,
    /// Sessions in the server's original list order.
    pub sessions: Vec<OverviewSession>,
    /// Freshness of every row in this project.
    pub freshness: OverviewFreshness,
    /// Local or remote server.
    pub locality: ServerLocality,
}

/// Overview filters shared by every client.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OverviewFilter {
    /// Every session, including archived and cached rows.
    All,
    /// Sessions on trusted local servers.
    Local,
    /// Sessions on paired remote servers.
    Remote,
    /// Live sessions currently working, in the foreground or in background:
    /// [`SessionState::Working`] or [`SessionState::WorkingInBackground`].
    /// Cached busy rows do not qualify.
    Active,
    /// Sessions with pending permissions or forms.
    NeedsInput,
}

/// Revision identity of one overview source.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SourceRevision {
    server: ServerId,
    epoch: ConnectionEpoch,
    sessions_revision: u64,
    resources_revision: u64,
    connection_revision: u64,
    interactions_revision: u64,
    inbox_revision: u64,
    locality: ServerLocality,
}

/// A derived, renderer-independent overview.
#[derive(Debug, Default)]
pub struct SessionOverview {
    revision: u64,
    sources: Vec<SourceRevision>,
    projects: Vec<OverviewProject>,
    by_key: HashMap<SessionKey, (usize, usize)>,
}

impl SessionOverview {
    pub(crate) fn invalidate_server(&mut self, server: ServerId) {
        self.sources.retain(|source| source.server != server);
        let published = self.projects.len();
        self.projects.retain(|project| project.server != server);
        if self.projects.len() != published {
            let mut projects = std::mem::take(&mut self.projects);
            Self::reindex(&mut projects, &mut self.by_key);
            self.projects = projects;
            self.revision = self.revision.wrapping_add(1);
        }
    }

    /// Creates an empty overview.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Rebuilds the overview if any source's catalog, connection, pending-input
    /// or inbox revision changed. Returns `true` only when rows were rebuilt.
    ///
    /// Transcript-only publications leave those revisions unchanged, so a
    /// streamed text token does not rebuild the index.
    pub fn refresh(&mut self, inputs: &[OverviewInput<'_>]) -> bool {
        let next_sources: Vec<SourceRevision> = inputs
            .iter()
            .map(|input| SourceRevision {
                server: input.snapshot.server,
                epoch: input.snapshot.epoch,
                sessions_revision: input.snapshot.sessions_revision,
                resources_revision: input.snapshot.resources_revision,
                connection_revision: input.snapshot.connection_revision,
                interactions_revision: input.snapshot.interactions_revision,
                inbox_revision: input.snapshot.inbox_revision,
                locality: input.locality,
            })
            .collect();
        if next_sources == self.sources {
            return false;
        }

        let mut projects = Vec::new();
        let mut by_key = HashMap::new();
        for input in inputs {
            self.rebuild_server(input, &mut projects, &mut by_key);
        }
        // Project order is deterministic and independent of arrival order.
        projects.sort_by(|left, right| {
            (
                left.server,
                left.project_id.as_str(),
                left.location.as_str(),
            )
                .cmp(&(
                    right.server,
                    right.project_id.as_str(),
                    right.location.as_str(),
                ))
        });
        Self::reindex(&mut projects, &mut by_key);

        self.sources = next_sources;
        self.projects = projects;
        self.by_key = by_key;
        self.revision = self.revision.wrapping_add(1);
        true
    }

    fn rebuild_server(
        &self,
        input: &OverviewInput<'_>,
        projects: &mut Vec<OverviewProject>,
        by_key: &mut HashMap<SessionKey, (usize, usize)>,
    ) {
        let snapshot = input.snapshot;
        let freshness = OverviewFreshness::from_status(snapshot.status);
        let waiting: Vec<SessionKey> = snapshot
            .permissions
            .iter()
            .map(|view| view.request.session_id.clone())
            .chain(
                snapshot
                    .forms
                    .iter()
                    .map(|view| view.form.session_id.clone()),
            )
            .map(|session| SessionKey::new(snapshot.server, session))
            .collect();
        let index = SessionIndex::build(&snapshot.sessions, waiting);
        let mut pending_inputs: HashMap<SessionKey, PendingInput> = HashMap::new();
        for view in snapshot.permissions.iter() {
            let key = SessionKey::new(snapshot.server, view.request.session_id.clone());
            let pending = pending_inputs.entry(key).or_default();
            pending.permissions += 1;
            if !view.stale && freshness.is_live() {
                pending.actionable = true;
            }
        }
        for view in snapshot.forms.iter() {
            let key = SessionKey::new(snapshot.server, view.form.session_id.clone());
            let pending = pending_inputs.entry(key).or_default();
            pending.forms += 1;
            if !view.stale && freshness.is_live() {
                pending.actionable = true;
            }
        }

        let mut resources = HashMap::new();
        for resource in snapshot.resources.iter() {
            resources.entry(&resource.key).or_insert(resource);
        }
        let busy_descendants = busy_descendant_counts(snapshot);
        let mut project_lookup: HashMap<(String, String), usize> = HashMap::new();
        for summary in snapshot.sessions.iter() {
            let group = (
                summary.project_id.as_str().to_owned(),
                summary.location.clone(),
            );
            let project_index = *project_lookup.entry(group.clone()).or_insert_with(|| {
                projects.push(OverviewProject {
                    server: snapshot.server,
                    project_id: summary.project_id.clone(),
                    location: summary.location.clone(),
                    sessions: Vec::new(),
                    freshness,
                    locality: input.locality,
                });
                projects.len() - 1
            });
            let row = OverviewSession {
                key: summary.key.clone(),
                title: summary.title.clone(),
                project_id: summary.project_id.clone(),
                location: summary.location.clone(),
                parent: summary.parent.clone(),
                child_count: index.child_count(&summary.key),
                busy_descendant_count: busy_descendants
                    .get(&summary.key)
                    .copied()
                    .unwrap_or_default(),
                activity: summary.activity.clone(),
                last_execution: summary.last_execution,
                updated_ms: summary.updated_ms,
                pending_input: pending_inputs
                    .get(&summary.key)
                    .copied()
                    .unwrap_or_default(),
                queued: resources
                    .get(&summary.key)
                    .and_then(|resource| {
                        (resource.inbox == runtime::InboxState::Loaded)
                            .then_some(resource.queued)
                            .flatten()
                    })
                    .map_or(QueuedMessages::NotLoaded, QueuedMessages::Loaded),
                running_jobs: resources
                    .get(&summary.key)
                    .and_then(|resource| resource.running_jobs),
                archived: summary.archived,
                locality: input.locality,
                freshness,
            };
            let session_index = projects[project_index].sessions.len();
            if let Some(project) = projects.get_mut(project_index) {
                project.sessions.push(row);
            }
            by_key.insert(summary.key.clone(), (project_index, session_index));
        }
    }

    fn reindex(projects: &mut [OverviewProject], by_key: &mut HashMap<SessionKey, (usize, usize)>) {
        by_key.clear();
        for (project_index, project) in projects.iter().enumerate() {
            for (session_index, session) in project.sessions.iter().enumerate() {
                by_key.insert(session.key.clone(), (project_index, session_index));
            }
        }
    }

    /// Monotonic model revision, bumped only by a rebuild.
    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }

    /// Projects in deterministic qualified order.
    pub fn projects(&self) -> impl Iterator<Item = &OverviewProject> {
        self.projects.iter()
    }

    /// Every session row in project and server order.
    pub fn sessions(&self) -> impl Iterator<Item = &OverviewSession> {
        self.projects
            .iter()
            .flat_map(|project| project.sessions.iter())
    }

    /// One session by exact qualified identity.
    #[must_use]
    pub fn session(&self, key: &SessionKey) -> Option<&OverviewSession> {
        let (project, session) = self.by_key.get(key)?;
        self.projects
            .get(*project)
            .and_then(|project| project.sessions.get(*session))
    }

    /// Rows matching one overview filter, preserving project/session order.
    pub fn filtered(&self, filter: OverviewFilter) -> impl Iterator<Item = &OverviewSession> {
        self.sessions().filter(move |session| match filter {
            OverviewFilter::All => true,
            OverviewFilter::Local => session.locality == ServerLocality::Local,
            OverviewFilter::Remote => session.locality == ServerLocality::Remote,
            OverviewFilter::Active => session.is_working(),
            OverviewFilter::NeedsInput => session.needs_input(),
        })
    }
}

/// Counts, for every session, the working descendants at any depth on its
/// server. Each working session credits every ancestor it can reach, so a busy
/// grandchild counts for its root. The parent walk keeps a visited set, so a
/// parent cycle credits each ancestor once and stops.
fn busy_descendant_counts(snapshot: &ServerSnapshot) -> HashMap<SessionKey, usize> {
    let parents: HashMap<&SessionKey, Option<SessionKey>> = snapshot
        .sessions
        .iter()
        .map(|summary| {
            let parent = summary
                .parent
                .clone()
                .map(|parent| SessionKey::new(snapshot.server, parent));
            (&summary.key, parent)
        })
        .collect();
    let mut counts: HashMap<SessionKey, usize> = HashMap::new();
    for summary in snapshot.sessions.iter() {
        if !summary.activity.is_working() || summary.archived {
            continue;
        }
        let mut visited = std::collections::HashSet::new();
        visited.insert(summary.key.clone());
        let mut ancestor = parents.get(&summary.key).cloned().flatten();
        while let Some(key) = ancestor {
            if !visited.insert(key.clone()) {
                break;
            }
            *counts.entry(key.clone()).or_default() += 1;
            ancestor = parents.get(&key).cloned().flatten();
        }
    }
    counts
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use identity::ConnectionEpoch;
    use identity::ProjectId;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;
    use runtime::Capabilities;
    use runtime::ConnectionStatus;
    use runtime::ServerSnapshot;
    use runtime::SessionActivity;
    use runtime::SessionSummary;

    use super::OverviewFilter;
    use super::OverviewInput;
    use super::OverviewSession;
    use super::ServerLocality;
    use super::SessionOverview;
    use super::SessionState;

    fn session(server: ServerId, name: &str, project: &str, busy: bool) -> SessionSummary {
        SessionSummary {
            permission_policy: None,
            permission_mode: None,
            revert: None,
            key: SessionKey::new(server, SessionId::try_new(name).expect("session id")),
            title: name.into(),
            project_id: ProjectId::try_new(project).expect("project id"),
            location: format!("/srv/{project}"),
            parent: None,
            updated_ms: 0,
            agent: None,
            model: None,
            pending_agent: None,
            pending_model: None,
            cost: None,
            tokens: harness_api::Usage::default(),
            outcome: None,
            viewed: false,
            idle_ms: None,
            busy_ms: None,
            activity: if busy {
                SessionActivity::Busy
            } else {
                SessionActivity::Idle
            },
            last_execution: None,
            status_observed_ms: 0,
            busy,
            archived: false,
            binding: identity::BindingRevision::INITIAL,
        }
    }

    fn snapshot(
        server: ServerId,
        sessions: Vec<SessionSummary>,
        sessions_revision: u64,
        transcript_revision: u64,
        status: ConnectionStatus,
    ) -> ServerSnapshot {
        let resources: Vec<runtime::SessionResource> = sessions
            .iter()
            .map(|summary| runtime::SessionResource {
                key: summary.key.clone(),
                binding: summary.binding,
                activity: summary.activity.clone(),
                transcript: runtime::TranscriptState::Summarized,
                history_error: None,
                inbox: runtime::InboxState::NotLoaded,
                queued: None,
                running_jobs: None,
                pending_permissions: 0,
                pending_forms: 0,
                pending_reads: runtime::PendingReads::default(),
                unresolved_work: false,
                readiness: runtime::SessionReadiness::Ready,
            })
            .collect();
        ServerSnapshot {
            server,
            epoch: ConnectionEpoch::new(1),
            status,
            version: None,
            server_now_ms: 0,
            sessions: Arc::from(sessions),
            resources: resources.into(),
            models: Arc::from(Vec::new()),
            agents: Arc::from(Vec::new()),
            commands: Arc::from(Vec::new()),
            mcp_servers: Arc::from(Vec::new()),
            location_catalogs: std::sync::Arc::from(Vec::new()),
            capabilities: Capabilities::default(),
            prompt_policy: harness_api::PromptPolicy::default(),
            inbox: Arc::from(Vec::new()),
            compaction: None,
            goal: Default::default(),
            revert_phase: None,
            jobs: Default::default(),
            queue: None,
            turn_work: None,
            live: None,
            live_revision: 0,
            active: None,
            permissions: Arc::from(Vec::new()),
            forms: Arc::from(Vec::new()),
            location_forms: Arc::from(Vec::new()),
            shell_outputs: Arc::from(Vec::new()),
            last_error: None,
            diagnostics: Arc::from(Vec::new()),
            child_activity: std::collections::BTreeMap::new(),
            transcript_revision,
            sessions_revision,
            resources_revision: 0,
            interactions_revision: 0,
            inbox_revision: 0,
            catalog_revision: 0,
            shell_output_revision: 0,
            connection_revision: 0,
            publication_revision: 1,
        }
    }

    #[test]
    fn identical_upstream_ids_on_two_servers_stay_separate() {
        let first = ServerId::new();
        let second = ServerId::new();
        let first_snapshot = snapshot(
            first,
            vec![session(first, "ses_shared", "prj", false)],
            1,
            1,
            ConnectionStatus::Ready,
        );
        let second_snapshot = snapshot(
            second,
            vec![session(second, "ses_shared", "prj", false)],
            1,
            1,
            ConnectionStatus::Ready,
        );
        let mut overview = SessionOverview::new();
        assert!(overview.refresh(&[
            OverviewInput {
                snapshot: &first_snapshot,
                locality: ServerLocality::Local,
            },
            OverviewInput {
                snapshot: &second_snapshot,
                locality: ServerLocality::Remote,
            },
        ]));
        assert_eq!(overview.projects().count(), 2);
        assert_eq!(overview.sessions().count(), 2);
        assert_eq!(overview.filtered(OverviewFilter::Local).count(), 1);
        assert_eq!(overview.filtered(OverviewFilter::Remote).count(), 1);
    }

    #[test]
    fn invalidating_a_server_drops_its_rows_and_they_stay_dropped() {
        let gone = ServerId::new();
        let kept = ServerId::new();
        let gone_snapshot = snapshot(
            gone,
            vec![session(gone, "ses_gone", "prj", false)],
            1,
            1,
            ConnectionStatus::Ready,
        );
        let kept_snapshot = snapshot(
            kept,
            vec![session(kept, "ses_kept", "prj", false)],
            1,
            1,
            ConnectionStatus::Ready,
        );
        let mut overview = SessionOverview::new();
        assert!(overview.refresh(&[
            OverviewInput {
                snapshot: &gone_snapshot,
                locality: ServerLocality::Local,
            },
            OverviewInput {
                snapshot: &kept_snapshot,
                locality: ServerLocality::Remote,
            },
        ]));
        assert_eq!(overview.sessions().count(), 2);
        let revision = overview.revision();

        overview.invalidate_server(gone);
        assert_eq!(
            overview.sessions().count(),
            1,
            "rows of the gone server stay published"
        );
        assert!(overview
            .session(&SessionKey::new(
                gone,
                SessionId::try_new("ses_gone").expect("session id"),
            ))
            .is_none());
        assert!(
            overview.revision() > revision,
            "dropping rows bumps the revision"
        );

        // A later refresh that omits the invalidated server must not
        // resurrect its rows, even though every remaining source matches.
        assert!(!overview.refresh(&[OverviewInput {
            snapshot: &kept_snapshot,
            locality: ServerLocality::Remote,
        }]));
        assert_eq!(overview.sessions().count(), 1);
    }

    #[test]
    fn a_transcript_token_does_not_rebuild_the_overview() {
        let server = ServerId::new();
        let first = snapshot(
            server,
            vec![session(server, "ses_a", "prj", false)],
            1,
            1,
            ConnectionStatus::Ready,
        );
        let mut overview = SessionOverview::new();
        let input = OverviewInput {
            snapshot: &first,
            locality: ServerLocality::Local,
        };
        assert!(overview.refresh(&[input]));
        let revision = overview.revision();

        for token in 2..1002 {
            let next = snapshot(
                server,
                vec![session(server, "ses_a", "prj", false)],
                1,
                token,
                ConnectionStatus::Ready,
            );
            assert!(
                !overview.refresh(&[OverviewInput {
                    snapshot: &next,
                    locality: ServerLocality::Local,
                }]),
                "a transcript token must not rebuild the catalog index"
            );
        }
        assert_eq!(overview.revision(), revision);
    }

    #[test]
    fn a_session_list_change_rebuilds_and_moves_regroup() {
        let server = ServerId::new();
        let first = snapshot(
            server,
            vec![session(server, "ses_a", "prj_a", false)],
            1,
            1,
            ConnectionStatus::Ready,
        );
        let mut overview = SessionOverview::new();
        overview.refresh(&[OverviewInput {
            snapshot: &first,
            locality: ServerLocality::Local,
        }]);
        let moved = session(server, "ses_a", "prj_b", false);
        let second = snapshot(server, vec![moved], 2, 1, ConnectionStatus::Ready);
        assert!(overview.refresh(&[OverviewInput {
            snapshot: &second,
            locality: ServerLocality::Local,
        }]));
        assert_eq!(overview.projects().count(), 1);
        assert_eq!(
            overview
                .projects()
                .next()
                .expect("project")
                .project_id
                .as_str(),
            "prj_b"
        );
    }

    #[test]
    fn cached_busy_is_not_active_when_the_server_is_offline() {
        let server = ServerId::new();
        let offline = snapshot(
            server,
            vec![session(server, "ses_a", "prj", true)],
            1,
            1,
            ConnectionStatus::Offline,
        );
        let mut overview = SessionOverview::new();
        overview.refresh(&[OverviewInput {
            snapshot: &offline,
            locality: ServerLocality::Local,
        }]);
        assert_eq!(overview.filtered(OverviewFilter::Active).count(), 0);
        assert_eq!(overview.filtered(OverviewFilter::All).count(), 1);
    }

    #[test]
    fn archived_sessions_remain_representable() {
        let server = ServerId::new();
        let mut summary = session(server, "ses_archived", "prj", false);
        summary.archived = true;
        let input_snapshot = snapshot(server, vec![summary], 1, 1, ConnectionStatus::Ready);
        let mut overview = SessionOverview::new();
        overview.refresh(&[OverviewInput {
            snapshot: &input_snapshot,
            locality: ServerLocality::Local,
        }]);
        let row = overview.sessions().next().expect("archived row");
        assert!(row.archived);
        assert_eq!(overview.filtered(OverviewFilter::All).count(), 1);
        assert_eq!(overview.filtered(OverviewFilter::Active).count(), 0);
    }

    #[test]
    fn an_archived_busy_row_is_kept_in_all_but_never_counted_active() {
        let server = ServerId::new();
        let mut archived = session(server, "ses_archived", "prj", true);
        archived.archived = true;
        let active = session(server, "ses_active", "prj", true);
        let input = snapshot(
            server,
            vec![archived, active],
            1,
            1,
            ConnectionStatus::Ready,
        );
        let overview = refreshed(&input);

        assert_eq!(overview.filtered(OverviewFilter::All).count(), 2);
        let active_rows: Vec<_> = overview.filtered(OverviewFilter::Active).collect();
        assert_eq!(active_rows.len(), 1);
        assert_eq!(active_rows[0].key.session().as_str(), "ses_active");
        assert_eq!(
            row(&overview, server, "ses_archived").state(),
            SessionState::Idle
        );
    }

    #[test]
    fn thousands_of_sessions_build_deterministically() {
        let first = ServerId::new();
        let second = ServerId::new();
        let mut first_sessions = Vec::new();
        let mut second_sessions = Vec::new();
        for index in 0..1_000 {
            first_sessions.push(session(
                first,
                &format!("ses_{index}"),
                &format!("prj_{}", index % 10),
                index % 3 == 0,
            ));
            second_sessions.push(session(
                second,
                &format!("ses_{index}"),
                &format!("prj_{}", index % 10),
                index % 3 == 0,
            ));
        }
        let first_snapshot = snapshot(first, first_sessions, 1, 1, ConnectionStatus::Ready);
        let second_snapshot = snapshot(second, second_sessions, 1, 1, ConnectionStatus::Ready);
        let mut overview = SessionOverview::new();
        overview.refresh(&[
            OverviewInput {
                snapshot: &first_snapshot,
                locality: ServerLocality::Local,
            },
            OverviewInput {
                snapshot: &second_snapshot,
                locality: ServerLocality::Remote,
            },
        ]);
        assert_eq!(overview.sessions().count(), 2_000);
        assert_eq!(overview.projects().count(), 20);
        assert_eq!(overview.filtered(OverviewFilter::Local).count(), 1_000);
        let keys: Vec<&SessionKey> = overview.sessions().map(|row| &row.key).collect();
        let unique: std::collections::HashSet<_> = keys.iter().collect();
        assert_eq!(unique.len(), 2_000);
    }

    fn permission(server: ServerId, session: &str, id: &str) -> runtime::PermissionView {
        let session = SessionId::try_new(session).expect("session id");
        runtime::PermissionView {
            request: harness_api::PermissionRequest {
                id: identity::PermissionId::try_new(id).expect("permission id"),
                session_id: session.clone(),
                action: "edit".into(),
                resources: Vec::new(),
                save: Vec::new(),
                message: None,
                decisions: vec![harness_api::PermissionReply::Once],
                remember_scope: None,
            },
            target: identity::OperationTarget::new(
                SessionKey::new(server, session),
                identity::BindingRevision::INITIAL,
                ConnectionEpoch::new(1),
            ),
            stale: false,
        }
    }

    fn form(server: ServerId, session: &str, id: &str) -> runtime::FormView {
        let session = SessionId::try_new(session).expect("session id");
        runtime::FormView {
            form: harness_api::FormInfo {
                id: identity::FormId::try_new(id).expect("form id"),
                session_id: session.clone(),
                title: "form".into(),
                fields: Vec::new(),
            },
            target: identity::OperationTarget::new(
                SessionKey::new(server, session),
                identity::BindingRevision::INITIAL,
                ConnectionEpoch::new(1),
            ),
            stale: false,
        }
    }

    fn inbox(session: &str, id: &str) -> harness_api::InboxUser {
        harness_api::InboxUser {
            id: identity::MessageId::try_new(id).expect("message id"),
            session_id: SessionId::try_new(session).expect("session id"),
            time: harness_api::InboxTime { created: 1.0 },
            payload: harness_api::InboxUserPayload {
                text: "queued".into(),
                files: Vec::new(),
            },
            delivery: harness_api::Delivery::Queue,
        }
    }

    fn active_conversation(server: ServerId, session: &str) -> runtime::ActiveConversation {
        let key = SessionKey::new(server, SessionId::try_new(session).expect("session id"));
        runtime::ActiveConversation {
            target: identity::OperationTarget::new(
                key.clone(),
                identity::BindingRevision::INITIAL,
                ConnectionEpoch::new(1),
            ),
            key,
            items: projection::TranscriptRows::new(),
            older_available: false,
            usage: Default::default(),
            responses: std::sync::Arc::default(),
            requires_reconciliation: false,
        }
    }

    #[test]
    fn a_permission_appears_without_a_session_list_change() {
        let server = ServerId::new();
        let mut input_snapshot = snapshot(
            server,
            vec![session(server, "ses_a", "prj", false)],
            1,
            1,
            ConnectionStatus::Ready,
        );
        let mut overview = SessionOverview::new();
        overview.refresh(&[OverviewInput {
            snapshot: &input_snapshot,
            locality: ServerLocality::Local,
        }]);
        let key = SessionKey::new(server, SessionId::try_new("ses_a").expect("session id"));
        assert_eq!(
            overview.session(&key).expect("row").pending_input.total(),
            0
        );

        // Only the interaction revision changes; the session list is identical.
        input_snapshot.interactions_revision = 1;
        input_snapshot.permissions = vec![permission(server, "ses_a", "perm_1")].into();
        assert!(
            overview.refresh(&[OverviewInput {
                snapshot: &input_snapshot,
                locality: ServerLocality::Local,
            }]),
            "a new permission must rebuild the overview"
        );
        let row = overview.session(&key).expect("row");
        assert_eq!(row.pending_input.permissions, 1);
        assert!(row.pending_input.actionable);
        assert!(row.needs_input());
        assert_eq!(overview.filtered(OverviewFilter::NeedsInput).count(), 1);
    }

    #[test]
    fn a_settled_permission_leaves_the_actionable_filter() {
        let server = ServerId::new();
        let mut input_snapshot = snapshot(
            server,
            vec![session(server, "ses_a", "prj", false)],
            1,
            1,
            ConnectionStatus::Ready,
        );
        input_snapshot.interactions_revision = 1;
        input_snapshot.permissions = vec![permission(server, "ses_a", "perm_1")].into();
        let mut overview = SessionOverview::new();
        overview.refresh(&[OverviewInput {
            snapshot: &input_snapshot,
            locality: ServerLocality::Local,
        }]);
        assert_eq!(overview.filtered(OverviewFilter::NeedsInput).count(), 1);

        input_snapshot.interactions_revision = 2;
        input_snapshot.permissions = Vec::new().into();
        assert!(overview.refresh(&[OverviewInput {
            snapshot: &input_snapshot,
            locality: ServerLocality::Local,
        }]));
        let key = SessionKey::new(server, SessionId::try_new("ses_a").expect("session id"));
        let row = overview.session(&key).expect("row");
        assert_eq!(row.pending_input.total(), 0);
        assert!(!row.needs_input());
        assert_eq!(overview.filtered(OverviewFilter::NeedsInput).count(), 0);
    }

    #[test]
    fn a_stale_permission_is_historical_but_not_actionable() {
        let server = ServerId::new();
        let mut input_snapshot = snapshot(
            server,
            vec![session(server, "ses_a", "prj", false)],
            1,
            1,
            ConnectionStatus::Ready,
        );
        input_snapshot.interactions_revision = 1;
        let mut stale = permission(server, "ses_a", "perm_old");
        stale.stale = true;
        input_snapshot.permissions = vec![stale].into();
        let mut overview = SessionOverview::new();
        overview.refresh(&[OverviewInput {
            snapshot: &input_snapshot,
            locality: ServerLocality::Local,
        }]);

        let key = SessionKey::new(server, SessionId::try_new("ses_a").expect("session id"));
        let row = overview.session(&key).expect("row");
        assert_eq!(row.pending_input.permissions, 1);
        assert!(
            !row.pending_input.actionable,
            "a stale request must not be offered as actionable"
        );
        assert!(!row.needs_input());
        assert_eq!(overview.filtered(OverviewFilter::NeedsInput).count(), 0);
    }

    #[test]
    fn cached_input_is_not_actionable_while_offline_and_recovers_on_reconnect() {
        let server = ServerId::new();
        let mut input_snapshot = snapshot(
            server,
            vec![session(server, "ses_a", "prj", false)],
            1,
            1,
            ConnectionStatus::Offline,
        );
        input_snapshot.interactions_revision = 1;
        input_snapshot.permissions = vec![permission(server, "ses_a", "perm_1")].into();
        let mut overview = SessionOverview::new();
        overview.refresh(&[OverviewInput {
            snapshot: &input_snapshot,
            locality: ServerLocality::Local,
        }]);
        let key = SessionKey::new(server, SessionId::try_new("ses_a").expect("session id"));
        let row = overview.session(&key).expect("row");
        assert_eq!(row.freshness, super::OverviewFreshness::Offline);
        assert_eq!(row.pending_input.permissions, 1);
        assert!(!row.pending_input.actionable);
        assert_eq!(overview.filtered(OverviewFilter::NeedsInput).count(), 0);

        // Reconnect with the same pending request; it becomes actionable.
        input_snapshot.status = ConnectionStatus::Ready;
        input_snapshot.connection_revision = 2;
        assert!(overview.refresh(&[OverviewInput {
            snapshot: &input_snapshot,
            locality: ServerLocality::Local,
        }]));
        let row = overview.session(&key).expect("row");
        assert_eq!(row.freshness, super::OverviewFreshness::Live);
        assert!(row.pending_input.actionable);
        assert_eq!(overview.filtered(OverviewFilter::NeedsInput).count(), 1);
    }

    #[test]
    fn a_form_replacing_another_instance_updates_the_counts() {
        let server = ServerId::new();
        let mut input_snapshot = snapshot(
            server,
            vec![session(server, "ses_a", "prj", false)],
            1,
            1,
            ConnectionStatus::Ready,
        );
        input_snapshot.interactions_revision = 1;
        input_snapshot.forms = vec![form(server, "ses_a", "form_1")].into();
        let mut overview = SessionOverview::new();
        overview.refresh(&[OverviewInput {
            snapshot: &input_snapshot,
            locality: ServerLocality::Local,
        }]);
        let key = SessionKey::new(server, SessionId::try_new("ses_a").expect("session id"));
        assert_eq!(overview.session(&key).expect("row").pending_input.forms, 1);

        // The server replaces the form with a different instance.
        input_snapshot.interactions_revision = 2;
        input_snapshot.forms = vec![form(server, "ses_a", "form_2")].into();
        assert!(overview.refresh(&[OverviewInput {
            snapshot: &input_snapshot,
            locality: ServerLocality::Local,
        }]));
        let row = overview.session(&key).expect("row");
        assert_eq!(
            row.pending_input.forms, 1,
            "a replacement is still one form"
        );
        assert_eq!(row.pending_input.permissions, 0);
        assert!(row.pending_input.actionable);
    }

    #[test]
    fn an_unclassified_server_is_neither_local_nor_remote() {
        let server = ServerId::new();
        let input_snapshot = snapshot(
            server,
            vec![session(server, "ses_a", "prj", false)],
            1,
            1,
            ConnectionStatus::Ready,
        );
        let mut overview = SessionOverview::new();
        overview.refresh(&[OverviewInput {
            snapshot: &input_snapshot,
            locality: ServerLocality::Unknown,
        }]);
        let row = overview
            .sessions()
            .next()
            .expect("unclassified rows still show");
        assert_eq!(row.locality, ServerLocality::Unknown);
        assert_eq!(overview.filtered(OverviewFilter::Local).count(), 0);
        assert_eq!(overview.filtered(OverviewFilter::Remote).count(), 0);
        assert_eq!(overview.filtered(OverviewFilter::All).count(), 1);
    }

    #[test]
    fn queued_messages_follow_resource_state_not_the_selection() {
        let server = ServerId::new();
        let mut input_snapshot = snapshot(
            server,
            vec![
                session(server, "ses_a", "prj", false),
                session(server, "ses_b", "prj", false),
            ],
            1,
            1,
            ConnectionStatus::Ready,
        );
        input_snapshot.active = Some(Arc::new(active_conversation(server, "ses_a")));
        input_snapshot.inbox = vec![inbox("ses_a", "msg_1"), inbox("ses_a", "msg_2")].into();
        input_snapshot.inbox_revision = 1;
        let a = SessionKey::new(server, SessionId::try_new("ses_a").expect("session id"));
        let b = SessionKey::new(server, SessionId::try_new("ses_b").expect("session id"));
        let with_queue =
            |snapshot: &mut ServerSnapshot, key: &SessionKey, queued: Option<usize>| {
                let resources: Vec<runtime::SessionResource> = snapshot
                    .resources
                    .iter()
                    .cloned()
                    .map(|mut resource| {
                        if &resource.key == key {
                            resource.inbox = if queued.is_some() {
                                runtime::InboxState::Loaded
                            } else {
                                runtime::InboxState::NotLoaded
                            };
                            resource.queued = queued;
                        }
                        resource
                    })
                    .collect();
                snapshot.resources = resources.into();
                snapshot.resources_revision += 1;
                snapshot.inbox_revision += 1;
            };
        with_queue(&mut input_snapshot, &a, Some(2));
        let mut overview = SessionOverview::new();
        overview.refresh(&[OverviewInput {
            snapshot: &input_snapshot,
            locality: ServerLocality::Local,
        }]);
        assert_eq!(
            overview.session(&a).expect("a").queued,
            super::QueuedMessages::Loaded(2)
        );
        assert_eq!(
            overview.session(&b).expect("b").queued,
            super::QueuedMessages::NotLoaded,
            "an unloaded queue is unknown, not an authoritative zero"
        );

        // A retained, authoritative queue for an inactive session is usable.
        with_queue(&mut input_snapshot, &b, Some(3));
        overview.refresh(&[OverviewInput {
            snapshot: &input_snapshot,
            locality: ServerLocality::Local,
        }]);
        assert_eq!(
            overview.session(&b).expect("b").queued,
            super::QueuedMessages::Loaded(3)
        );

        // Selection alone never proves a queue was read.
        with_queue(&mut input_snapshot, &a, None);
        overview.refresh(&[OverviewInput {
            snapshot: &input_snapshot,
            locality: ServerLocality::Local,
        }]);
        assert_eq!(
            overview.session(&a).expect("a").queued,
            super::QueuedMessages::NotLoaded,
            "the active session's empty published slice is not an authoritative read"
        );

        // A loaded inbox whose resource carries no queued count is still
        // unknown for that session; the active inbox belongs to ses_a and
        // must not lend its length to ses_b.
        {
            let resources: Vec<runtime::SessionResource> = input_snapshot
                .resources
                .iter()
                .cloned()
                .map(|mut resource| {
                    if resource.key == b {
                        resource.inbox = runtime::InboxState::Loaded;
                        resource.queued = None;
                    }
                    resource
                })
                .collect();
            input_snapshot.resources = resources.into();
            input_snapshot.resources_revision += 1;
        }
        overview.refresh(&[OverviewInput {
            snapshot: &input_snapshot,
            locality: ServerLocality::Local,
        }]);
        assert_eq!(
            overview.session(&b).expect("b").queued,
            super::QueuedMessages::NotLoaded,
            "Loaded with no queued count must not fall back to the active inbox length"
        );

        // An authoritative empty read is different from "never loaded".
        input_snapshot.inbox = Vec::new().into();
        input_snapshot.inbox_revision = 2;
        with_queue(&mut input_snapshot, &a, Some(0));
        assert!(overview.refresh(&[OverviewInput {
            snapshot: &input_snapshot,
            locality: ServerLocality::Local,
        }]));
        assert_eq!(
            overview.session(&a).expect("a").queued,
            super::QueuedMessages::Loaded(0)
        );
    }

    #[test]
    fn child_counts_and_pending_input_stay_with_the_exact_session() {
        let server = ServerId::new();
        let mut parent = session(server, "ses_parent", "prj", false);
        let mut child = session(server, "ses_child", "prj", true);
        child.parent = Some(SessionId::try_new("ses_parent").expect("parent id"));
        child.activity = SessionActivity::Busy;
        parent.activity = SessionActivity::Idle;
        let mut input_snapshot =
            snapshot(server, vec![parent, child], 1, 1, ConnectionStatus::Ready);
        input_snapshot.permissions = vec![permission(server, "ses_child", "perm_1")].into();
        let mut overview = SessionOverview::new();
        overview.refresh(&[OverviewInput {
            snapshot: &input_snapshot,
            locality: ServerLocality::Local,
        }]);

        let parent_row = overview
            .session(&SessionKey::new(
                server,
                SessionId::try_new("ses_parent").expect("parent"),
            ))
            .expect("parent row");
        let child_row = overview
            .session(&SessionKey::new(
                server,
                SessionId::try_new("ses_child").expect("child"),
            ))
            .expect("child row");
        assert_eq!(parent_row.child_count, 1);
        assert_eq!(child_row.child_count, 0);
        assert_eq!(parent_row.pending_input.permissions, 0);
        assert_eq!(child_row.pending_input.permissions, 1);
        assert_eq!(child_row.pending_input.total(), 1);
        assert!(child_row.pending_input.actionable);
        assert!(child_row.needs_input());
        assert!(!parent_row.needs_input());
        assert_eq!(child_row.state(), SessionState::NeedsInput);
        // The parent is idle itself, but its busy child keeps it in background work.
        assert_eq!(parent_row.state(), SessionState::WorkingInBackground);
        assert_eq!(overview.filtered(OverviewFilter::NeedsInput).count(), 1);
        // The busy child waits on the reader and is still working.
        assert_eq!(overview.filtered(OverviewFilter::Active).count(), 2);
    }

    fn child_of(server: ServerId, name: &str, parent: &str, busy: bool) -> SessionSummary {
        let mut summary = session(server, name, "prj", busy);
        summary.parent = Some(SessionId::try_new(parent).expect("parent id"));
        summary
    }

    fn row<'a>(overview: &'a SessionOverview, server: ServerId, name: &str) -> &'a OverviewSession {
        overview
            .session(&SessionKey::new(
                server,
                SessionId::try_new(name).expect("session id"),
            ))
            .expect("overview row")
    }

    fn refreshed(snapshot: &ServerSnapshot) -> SessionOverview {
        let mut overview = SessionOverview::new();
        overview.refresh(&[OverviewInput {
            snapshot,
            locality: ServerLocality::Local,
        }]);
        overview
    }

    /// Sets one session's background job count, as the runtime publishes it.
    fn set_running_jobs(snapshot: &mut ServerSnapshot, name: &str, count: Option<usize>) {
        let mut resources: Vec<runtime::SessionResource> =
            snapshot.resources.iter().cloned().collect();
        for resource in &mut resources {
            if resource.key.session().as_str() == name {
                resource.running_jobs = count;
            }
        }
        snapshot.resources = resources.into();
    }

    /// Sets one session's last execution result, as the catalog publishes it.
    fn set_last_execution(
        snapshot: &mut ServerSnapshot,
        name: &str,
        result: Option<runtime::ExecutionResult>,
    ) {
        let mut sessions: Vec<SessionSummary> = snapshot.sessions.iter().cloned().collect();
        for summary in &mut sessions {
            if summary.key.session().as_str() == name {
                summary.last_execution = result;
            }
        }
        snapshot.sessions = sessions.into();
    }

    #[test]
    fn a_root_with_a_busy_child_is_in_the_currently_working_filter() {
        // Regression: the filter used to list only the busy child, so an idle
        // root whose subagent was running vanished from "currently working".
        let server = ServerId::new();
        let input = snapshot(
            server,
            vec![
                session(server, "ses_root", "prj", false),
                child_of(server, "ses_child", "ses_root", true),
            ],
            1,
            1,
            ConnectionStatus::Ready,
        );
        let overview = refreshed(&input);
        let root = row(&overview, server, "ses_root");
        assert_eq!(root.busy_descendant_count, 1);
        assert_eq!(root.state(), SessionState::WorkingInBackground);
        let working: Vec<&str> = overview
            .filtered(OverviewFilter::Active)
            .map(|session| session.key.session().as_str())
            .collect();
        assert_eq!(working, ["ses_root", "ses_child"]);
    }

    #[test]
    fn a_running_background_job_keeps_an_idle_root_in_the_working_filter() {
        // Regression: background jobs were dropped from the overview, so an
        // idle root with a running shell was not working anywhere.
        let server = ServerId::new();
        let mut input = snapshot(
            server,
            vec![session(server, "ses_root", "prj", false)],
            1,
            1,
            ConnectionStatus::Ready,
        );
        set_running_jobs(&mut input, "ses_root", Some(2));
        let overview = refreshed(&input);
        let root = row(&overview, server, "ses_root");
        assert_eq!(root.running_jobs, Some(2));
        assert_eq!(root.state(), SessionState::WorkingInBackground);
        assert_eq!(overview.filtered(OverviewFilter::Active).count(), 1);
    }

    #[test]
    fn a_confirmed_empty_job_list_and_an_unread_one_are_not_background_work() {
        let server = ServerId::new();
        let mut input = snapshot(
            server,
            vec![session(server, "ses_a", "prj", false)],
            1,
            1,
            ConnectionStatus::Ready,
        );
        set_running_jobs(&mut input, "ses_a", Some(0));
        let confirmed_empty = refreshed(&input);
        assert_eq!(
            row(&confirmed_empty, server, "ses_a").state(),
            SessionState::Idle
        );

        set_running_jobs(&mut input, "ses_a", None);
        let unread = refreshed(&input);
        assert_eq!(row(&unread, server, "ses_a").state(), SessionState::Idle);
        assert_eq!(unread.filtered(OverviewFilter::Active).count(), 0);
    }

    #[test]
    fn unknown_activity_is_never_presented_as_idle() {
        let server = ServerId::new();
        let mut summary = session(server, "ses_a", "prj", false);
        summary.activity = SessionActivity::Unknown;
        let input = snapshot(server, vec![summary], 1, 1, ConnectionStatus::Ready);
        let overview = refreshed(&input);
        assert_eq!(
            row(&overview, server, "ses_a").state(),
            SessionState::Unknown
        );
        assert_eq!(overview.filtered(OverviewFilter::Active).count(), 0);
    }

    #[test]
    fn a_failed_last_execution_is_errored_until_work_resumes_or_continues() {
        let server = ServerId::new();
        let mut input = snapshot(
            server,
            vec![
                session(server, "ses_failed", "prj", false),
                session(server, "ses_busy", "prj", true),
                session(server, "ses_parent", "prj", false),
                child_of(server, "ses_child", "ses_parent", true),
            ],
            1,
            1,
            ConnectionStatus::Ready,
        );
        for name in ["ses_failed", "ses_busy", "ses_parent"] {
            set_last_execution(&mut input, name, Some(runtime::ExecutionResult::Failed));
        }
        let overview = refreshed(&input);
        assert_eq!(
            row(&overview, server, "ses_failed").state(),
            SessionState::Errored
        );
        // Running now outranks the earlier failure.
        assert_eq!(
            row(&overview, server, "ses_busy").state(),
            SessionState::Working
        );
        // Background work still in progress outranks the earlier failure too.
        assert_eq!(
            row(&overview, server, "ses_parent").state(),
            SessionState::WorkingInBackground
        );
    }

    #[test]
    fn an_interrupted_or_unknown_last_execution_is_not_an_error() {
        let server = ServerId::new();
        let mut input = snapshot(
            server,
            vec![
                session(server, "ses_interrupted", "prj", false),
                session(server, "ses_unknown", "prj", false),
            ],
            1,
            1,
            ConnectionStatus::Ready,
        );
        set_last_execution(
            &mut input,
            "ses_interrupted",
            Some(runtime::ExecutionResult::Interrupted),
        );
        set_last_execution(
            &mut input,
            "ses_unknown",
            Some(runtime::ExecutionResult::Unknown),
        );
        let overview = refreshed(&input);
        assert_eq!(
            row(&overview, server, "ses_interrupted").state(),
            SessionState::Idle
        );
        assert_eq!(
            row(&overview, server, "ses_unknown").state(),
            SessionState::Idle
        );
    }

    #[test]
    fn cached_rows_keep_their_last_known_state_but_are_not_current() {
        let server = ServerId::new();
        let mut waiting = session(server, "ses_waiting", "prj", false);
        waiting.parent = None;
        let input = snapshot(
            server,
            vec![
                session(server, "ses_idle", "prj", false),
                session(server, "ses_busy", "prj", true),
                waiting,
            ],
            1,
            1,
            ConnectionStatus::Offline,
        );
        let mut input = input;
        set_running_jobs(&mut input, "ses_waiting", Some(1));
        let overview = refreshed(&input);
        let busy = row(&overview, server, "ses_busy");
        assert_eq!(
            busy.state(),
            SessionState::Working,
            "last known, not current"
        );
        assert!(busy.last_known_working());
        assert!(!busy.is_working(), "not live, so not working now");
        assert_eq!(
            row(&overview, server, "ses_idle").state(),
            SessionState::Idle
        );
        assert_eq!(
            row(&overview, server, "ses_waiting").state(),
            SessionState::WorkingInBackground
        );
        assert_eq!(overview.filtered(OverviewFilter::Active).count(), 0);
        assert_eq!(
            overview
                .sessions()
                .filter(|session| session.last_known_working())
                .count(),
            2,
            "the busy and the background rows stay visible as last known"
        );
    }

    #[test]
    fn a_connecting_server_is_not_current_either() {
        let server = ServerId::new();
        let input = snapshot(
            server,
            vec![session(server, "ses_busy", "prj", true)],
            1,
            1,
            ConnectionStatus::Connecting,
        );
        let overview = refreshed(&input);
        assert!(!row(&overview, server, "ses_busy").is_working());
        assert!(row(&overview, server, "ses_busy").last_known_working());
    }

    #[test]
    fn an_archived_busy_session_is_idle_and_not_working() {
        let server = ServerId::new();
        let mut summary = session(server, "ses_old", "prj", true);
        summary.archived = true;
        let input = snapshot(server, vec![summary], 1, 1, ConnectionStatus::Ready);
        let overview = refreshed(&input);
        assert_eq!(
            row(&overview, server, "ses_old").state(),
            SessionState::Idle
        );
        assert_eq!(overview.filtered(OverviewFilter::Active).count(), 0);
    }

    #[test]
    fn a_busy_session_waiting_on_the_reader_shows_needs_input_and_stays_working() {
        let server = ServerId::new();
        let mut input = snapshot(
            server,
            vec![session(server, "ses_a", "prj", true)],
            1,
            1,
            ConnectionStatus::Ready,
        );
        input.permissions = vec![permission(server, "ses_a", "perm_1")].into();
        let overview = refreshed(&input);
        let busy = row(&overview, server, "ses_a");
        // Display precedence: the reader's action is the one thing to show.
        assert_eq!(busy.state(), SessionState::NeedsInput);
        // Membership is separate: the session is still doing work.
        assert!(busy.is_working());
        assert_eq!(overview.filtered(OverviewFilter::Active).count(), 1);
    }

    #[test]
    fn descendant_counts_reach_the_root_through_a_grandchild_and_stop_on_a_cycle() {
        let server = ServerId::new();
        let input = snapshot(
            server,
            vec![
                session(server, "ses_root", "prj", false),
                child_of(server, "ses_mid", "ses_root", false),
                child_of(server, "ses_leaf", "ses_mid", true),
                // A two-session parent cycle with a busy member must terminate.
                child_of(server, "ses_a", "ses_b", false),
                {
                    let mut b = session(server, "ses_b", "prj", false);
                    b.parent = Some(SessionId::try_new("ses_a").expect("id"));
                    b
                },
                child_of(server, "ses_cycle_busy", "ses_a", true),
            ],
            1,
            1,
            ConnectionStatus::Ready,
        );
        let overview = refreshed(&input);
        assert_eq!(row(&overview, server, "ses_root").busy_descendant_count, 1);
        assert_eq!(row(&overview, server, "ses_mid").busy_descendant_count, 1);
        assert_eq!(row(&overview, server, "ses_leaf").busy_descendant_count, 0);
        // Each ancestor is credited once despite the cycle.
        assert_eq!(row(&overview, server, "ses_a").busy_descendant_count, 1);
        assert_eq!(row(&overview, server, "ses_b").busy_descendant_count, 1);
    }

    #[test]
    fn a_rapid_burst_of_transcript_events_rebuilds_at_most_once_per_catalog_change() {
        let server = ServerId::new();
        let mut overview = SessionOverview::new();
        let mut rebuilds = 0;
        for token in 1..=100 {
            let next = snapshot(
                server,
                vec![session(server, "ses_a", "prj", false)],
                1,
                token,
                ConnectionStatus::Ready,
            );
            if overview.refresh(&[OverviewInput {
                snapshot: &next,
                locality: ServerLocality::Local,
            }]) {
                rebuilds += 1;
            }
        }
        assert_eq!(rebuilds, 1, "one catalog revision, one rebuild");

        // A real catalog change after the burst still rebuilds immediately.
        let changed = snapshot(
            server,
            vec![
                session(server, "ses_a", "prj", false),
                session(server, "ses_b", "prj", false),
            ],
            2,
            100,
            ConnectionStatus::Ready,
        );
        assert!(overview.refresh(&[OverviewInput {
            snapshot: &changed,
            locality: ServerLocality::Local,
        }]));
        assert_eq!(overview.sessions().count(), 2);
    }

    #[test]
    fn harnesses_in_one_local_directory_interleave_and_remote_ones_stay_apart() {
        let first = ServerId::new();
        let second = ServerId::new();
        let rows = |server, names: [(&str, i64); 2]| {
            let sessions = names
                .into_iter()
                .map(|(name, updated_ms)| {
                    let mut summary = session(server, name, "app", false);
                    summary.updated_ms = updated_ms;
                    summary
                })
                .collect();
            snapshot(server, sessions, 1, 1, ConnectionStatus::Ready)
        };
        let one = rows(first, [("d", 40), ("b", 20)]);
        let two = rows(second, [("c", 30), ("a", 10)]);
        let build = |locality| {
            let mut overview = SessionOverview::new();
            overview.refresh(&[
                OverviewInput {
                    snapshot: &one,
                    locality,
                },
                OverviewInput {
                    snapshot: &two,
                    locality,
                },
            ]);
            overview
        };

        let local = build(ServerLocality::Local);
        let groups = local.directory_groups();
        assert_eq!(groups.len(), 1);
        let titles: Vec<&str> = groups[0]
            .sessions()
            .iter()
            .map(|session| session.title.as_str())
            .collect();
        assert_eq!(titles, ["d", "c", "b", "a"]);

        assert_eq!(build(ServerLocality::Remote).directory_groups().len(), 2);
    }
}
