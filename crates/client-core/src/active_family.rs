//! The active session and every descendant, derived from one snapshot.
//!
//! The desktop asks for family-scoped counts while painting the bottom bar.
//! Re-deriving the family there with full session-list scans repeated that work
//! and produced a second owner of the hierarchy. This value is built once from
//! a [`SessionIndex`] whenever the published snapshot is replaced, and is never
//! updated in place.

use std::collections::BTreeSet;

use identity::SessionKey;

use crate::SessionIndex;

/// The active session and every descendant, derived from one snapshot.
///
/// Owned (no borrow of the snapshot) so the desktop can store it next to the
/// `Arc<ServerSnapshot>` it was built from. Rebuild it whenever that snapshot
/// is replaced; it is never updated in place.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ActiveFamily {
    members: BTreeSet<SessionKey>,
    busy_descendants: usize,
}

impl ActiveFamily {
    /// Builds the family for one active session.
    ///
    /// The active session is a member of its own family, matching the previous
    /// desktop derivation. `busy_descendants` deliberately excludes it: the
    /// bottom bar reports the active session's own activity separately.
    #[must_use]
    pub fn build(index: &SessionIndex<'_>, active: Option<&SessionKey>) -> Self {
        let Some(active) = active else {
            return Self::default();
        };
        let descendants = index.descendants(active);
        let busy_descendants = descendants.iter().filter(|summary| summary.busy).count();
        let mut members = BTreeSet::new();
        members.insert(active.clone());
        for summary in descendants {
            members.insert(summary.key.clone());
        }
        Self {
            members,
            busy_descendants,
        }
    }

    /// Whether `key` is the active session or one of its descendants.
    #[must_use]
    pub fn contains(&self, key: &SessionKey) -> bool {
        self.members.contains(key)
    }

    /// Number of busy descendants; the active session itself is not counted.
    #[must_use]
    pub const fn busy_descendants(&self) -> usize {
        self.busy_descendants
    }
}

#[cfg(test)]
mod tests {
    use harness_api::Usage;
    use identity::ProjectId;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;
    use runtime::SessionSummary;

    use super::ActiveFamily;
    use crate::SessionIndex;

    fn session(server: ServerId, name: &str, parent: Option<&str>, busy: bool) -> SessionSummary {
        SessionSummary {
            permission_policy: None,
            permission_mode: None,
            revert: None,
            key: SessionKey::new(server, SessionId::try_new(name).expect("session id")),
            title: name.into(),
            project_id: ProjectId::try_new("prj").expect("project id"),
            location: "/srv/repo".into(),
            parent: parent.map(|name| SessionId::try_new(name).expect("parent id")),
            updated_ms: 0,
            agent: None,
            model: None,
            pending_agent: None,
            pending_model: None,
            cost: None,
            tokens: Usage::default(),
            outcome: None,
            viewed: false,
            idle_ms: None,
            busy_ms: None,
            busy,
            activity: if busy {
                runtime::SessionActivity::Busy
            } else {
                runtime::SessionActivity::Idle
            },
            last_execution: None,
            status_observed_ms: 0,
            archived: false,
            binding: identity::BindingRevision::INITIAL,
        }
    }

    #[test]
    fn the_family_contains_the_active_session_and_every_descendant() {
        let server = ServerId::new();
        let sessions = vec![
            session(server, "ses_root", None, true),
            session(server, "ses_child", Some("ses_root"), true),
            session(server, "ses_grandchild", Some("ses_child"), false),
            session(server, "ses_other", None, true),
        ];
        let index = SessionIndex::build(&sessions, []);
        let root = SessionKey::new(server, SessionId::try_new("ses_root").unwrap());
        let family = ActiveFamily::build(&index, Some(&root));

        assert!(family.contains(&root), "the active session belongs to it");
        assert!(family.contains(&SessionKey::new(
            server,
            SessionId::try_new("ses_grandchild").unwrap()
        )));
        assert!(!family.contains(&SessionKey::new(
            server,
            SessionId::try_new("ses_other").unwrap()
        )));
    }

    #[test]
    fn busy_descendants_exclude_the_active_session() {
        let server = ServerId::new();
        let sessions = vec![
            session(server, "ses_root", None, true),
            session(server, "ses_child", Some("ses_root"), true),
            session(server, "ses_grandchild", Some("ses_child"), true),
        ];
        let index = SessionIndex::build(&sessions, []);
        let root = SessionKey::new(server, SessionId::try_new("ses_root").unwrap());
        let family = ActiveFamily::build(&index, Some(&root));

        assert_eq!(family.busy_descendants(), 2);
    }

    #[test]
    fn no_active_session_produces_an_empty_family() {
        let server = ServerId::new();
        let sessions = vec![session(server, "ses_root", None, true)];
        let index = SessionIndex::build(&sessions, []);
        let family = ActiveFamily::build(&index, None);

        assert_eq!(family, ActiveFamily::default());
        assert_eq!(family.busy_descendants(), 0);
        assert!(!family.contains(&SessionKey::new(
            server,
            SessionId::try_new("ses_root").unwrap()
        )));
    }
}
