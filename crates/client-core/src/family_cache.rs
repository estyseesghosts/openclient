//! Cached active-family derivation keyed by the published source revision.
//!
//! `SandcatApp` replaces its snapshot on every publication, including
//! transcript-only deltas that cannot change the session hierarchy. Rebuilding
//! [`SessionIndex`] and [`ActiveFamily`] for each of those tokens is wasted work
//! proportional to the session count. This cache stores the derived family with
//! the exact source revision it came from and rebuilds only when that revision
//! changes.

use identity::ConnectionEpoch;
use identity::ServerId;
use identity::SessionKey;
use runtime::ServerSnapshot;

use crate::ActiveFamily;
use crate::SessionIndex;

/// The parts of a snapshot that can change the derived family.
///
/// Session membership and parent links change `sessions_revision`; switching
/// conversation changes the active key without changing the list. Server and
/// epoch separate one connection's data from a replacement's.
#[derive(Clone, Debug, Eq, PartialEq)]
struct FamilySource {
    server: ServerId,
    epoch: ConnectionEpoch,
    sessions_revision: u64,
    active: Option<SessionKey>,
}

/// An [`ActiveFamily`] plus the source revision that produced it.
#[derive(Debug, Default)]
pub struct FamilyCache {
    source: Option<FamilySource>,
    family: ActiveFamily,
    rebuilds: u64,
}

impl FamilyCache {
    /// Creates an empty cache.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Applies one published snapshot, rebuilding only when the source changed.
    ///
    /// Returns `true` when the family was rebuilt or cleared. A transcript-only
    /// publication keeps the same `sessions_revision` and active key and
    /// therefore returns `false`.
    pub fn update(&mut self, snapshot: Option<&ServerSnapshot>) -> bool {
        let Some(snapshot) = snapshot else {
            let changed = self.source.is_some() || self.family != ActiveFamily::default();
            self.source = None;
            self.family = ActiveFamily::default();
            return changed;
        };
        let source = FamilySource {
            server: snapshot.server,
            epoch: snapshot.epoch,
            sessions_revision: snapshot.sessions_revision,
            active: snapshot.active.as_ref().map(|active| active.key.clone()),
        };
        if self.source.as_ref() == Some(&source) {
            return false;
        }
        let index = SessionIndex::build(&snapshot.sessions, std::iter::empty());
        self.family = ActiveFamily::build(&index, source.active.as_ref());
        self.source = Some(source);
        self.rebuilds = self.rebuilds.wrapping_add(1);
        true
    }

    /// The currently derived family.
    #[must_use]
    pub const fn family(&self) -> &ActiveFamily {
        &self.family
    }

    /// How many times the family has been rebuilt.
    ///
    /// Exposed so tests and diagnostics can prove that transcript-only
    /// publications do not rebuild the hierarchy.
    #[must_use]
    pub const fn rebuilds(&self) -> u64 {
        self.rebuilds
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use identity::BindingRevision;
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

    use super::FamilyCache;

    fn session(server: ServerId, name: &str) -> SessionSummary {
        SessionSummary {
            revert: None,
            key: SessionKey::new(server, SessionId::try_new(name).expect("session id")),
            title: name.into(),
            project_id: ProjectId::try_new("prj").expect("project id"),
            location: "/srv/repo".into(),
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
            activity: SessionActivity::Idle,
            last_execution: None,
            status_observed_ms: 0,
            busy: false,
            archived: false,
            binding: BindingRevision::INITIAL,
        }
    }

    fn snapshot(
        server: ServerId,
        sessions: Vec<SessionSummary>,
        sessions_revision: u64,
        transcript_revision: u64,
        active: Option<SessionKey>,
    ) -> ServerSnapshot {
        let active = active.map(|key| runtime::ActiveConversation {
            target: identity::OperationTarget::new(
                key.clone(),
                BindingRevision::INITIAL,
                ConnectionEpoch::INITIAL,
            ),
            key,
            items: projection::TranscriptRows::new(),
            older_available: false,
            usage: Default::default(),
            responses: std::sync::Arc::default(),
            requires_reconciliation: false,
        });
        ServerSnapshot {
            server,
            epoch: ConnectionEpoch::INITIAL,
            status: ConnectionStatus::Ready,
            version: None,
            server_now_ms: 0,
            sessions: Arc::from(sessions),
            resources: Arc::from(Vec::new()),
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
            active: active.map(Arc::new),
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
    fn a_thousand_transcript_tokens_rebuild_the_family_once() {
        let server = ServerId::new();
        let root = SessionKey::new(server, SessionId::try_new("ses_root").expect("root"));
        let sessions = vec![session(server, "ses_root"), session(server, "ses_child")];
        let mut cache = FamilyCache::new();
        assert!(cache.update(Some(&snapshot(
            server,
            sessions.clone(),
            1,
            1,
            Some(root.clone()),
        ))));

        for transcript in 2..=1_000 {
            let next = snapshot(server, sessions.clone(), 1, transcript, Some(root.clone()));
            assert!(
                !cache.update(Some(&next)),
                "a transcript token must not rebuild the family"
            );
        }
        assert_eq!(cache.rebuilds(), 1);
        assert!(cache.family().contains(&root));
    }

    #[test]
    fn membership_or_active_identity_changes_rebuild() {
        let server = ServerId::new();
        let root = SessionKey::new(server, SessionId::try_new("ses_root").expect("root"));
        let child = SessionKey::new(server, SessionId::try_new("ses_child").expect("child"));
        let mut cache = FamilyCache::new();
        cache.update(Some(&snapshot(
            server,
            vec![session(server, "ses_root")],
            1,
            1,
            Some(root.clone()),
        )));
        assert_eq!(cache.rebuilds(), 1);

        // A new session list revision rebuilds even with the same active key.
        cache.update(Some(&snapshot(
            server,
            vec![session(server, "ses_root"), session(server, "ses_child")],
            2,
            1,
            Some(root.clone()),
        )));
        assert_eq!(cache.rebuilds(), 2);

        // Switching conversation rebuilds even though the list is unchanged.
        cache.update(Some(&snapshot(
            server,
            vec![session(server, "ses_root"), session(server, "ses_child")],
            2,
            1,
            Some(child.clone()),
        )));
        assert_eq!(cache.rebuilds(), 3);
        assert!(cache.family().contains(&child));
    }

    #[test]
    fn clearing_the_snapshot_clears_the_derived_state() {
        let server = ServerId::new();
        let root = SessionKey::new(server, SessionId::try_new("ses_root").expect("root"));
        let mut cache = FamilyCache::new();
        assert!(cache.update(Some(&snapshot(
            server,
            vec![session(server, "ses_root")],
            1,
            1,
            Some(root.clone()),
        ))));
        assert!(cache.family().contains(&root));

        assert!(cache.update(None));
        assert!(!cache.family().contains(&root));
        assert!(!cache.update(None), "clearing twice is a no-op");
    }
}
