//! One indexed session-family model derived from the server's session list.
//!
//! A renderer re-derives sidebar counts and the subagent tree frequently. Doing
//! that with repeated full-list scans is O(n²) as a session family grows. This
//! index walks `SessionSnapshot.sessions` once and answers roots, children,
//! child counts and direct lookup without rescanning.
//!
//! The model is deliberately free of `SourceNode`, `TableView`, colours and any
//! rendering concept. It is derived state: never persisted, never recursive in
//! storage.

use std::collections::HashMap;
use std::collections::HashSet;

use identity::SessionKey;
use runtime::SessionSummary;

/// A borrowed index over one server's session summaries.
///
/// Parent links are qualified by the session's own server, so two servers that
/// reuse the same upstream session id never cross-link. A parent that is absent
/// from the index (or names the session itself) makes the session a root; a
/// cycle cannot create a root and callers should still guard recursion with a
/// `seen` set.
#[derive(Debug)]
pub struct SessionIndex<'a> {
    sessions: &'a [SessionSummary],
    by_key: HashMap<SessionKey, usize>,
    children: HashMap<SessionKey, Vec<usize>>,
    roots: Vec<usize>,
    waiting: HashSet<SessionKey>,
}

impl<'a> SessionIndex<'a> {
    /// Builds the index in one pass over `sessions`.
    ///
    /// `waiting` overlays sessions that currently have a pending interaction;
    /// it does not change the hierarchy.
    #[must_use]
    pub fn build(
        sessions: &'a [SessionSummary],
        waiting: impl IntoIterator<Item = SessionKey>,
    ) -> Self {
        // First occurrence wins: a duplicated key in untrusted wire
        // data is skipped in every collection, so lookup, roots and
        // children stay consistent with each other.
        let mut by_key = HashMap::with_capacity(sessions.len());
        for (index, summary) in sessions.iter().enumerate() {
            by_key.entry(summary.key.clone()).or_insert(index);
        }

        let mut children: HashMap<SessionKey, Vec<usize>> = HashMap::new();
        let mut roots = Vec::new();
        for (index, summary) in sessions.iter().enumerate() {
            if by_key.get(&summary.key) != Some(&index) {
                continue;
            }
            let parent_key = summary.parent.as_ref().and_then(|parent| {
                let parent_key = SessionKey::new(summary.key.server(), parent.clone());
                by_key.contains_key(&parent_key).then_some(parent_key)
            });
            match parent_key {
                Some(parent_key) if parent_key != summary.key => {
                    children.entry(parent_key).or_default().push(index);
                }
                Some(_) | None => roots.push(index),
            }
        }

        Self {
            sessions,
            by_key,
            children,
            roots,
            waiting: waiting.into_iter().collect(),
        }
    }

    /// Every summary in server order.
    #[must_use]
    pub fn summaries(&self) -> &'a [SessionSummary] {
        self.sessions
    }

    /// Direct lookup by qualified identity.
    #[must_use]
    pub fn get(&self, key: &SessionKey) -> Option<&'a SessionSummary> {
        self.by_key
            .get(key)
            .and_then(|index| self.sessions.get(*index))
    }

    /// Root sessions (no parent, missing parent, or a self-parent) in server
    /// order. Archived roots are included; callers filter presentation.
    pub fn roots(&self) -> impl Iterator<Item = &'a SessionSummary> + '_ {
        self.roots
            .iter()
            .filter_map(|index| self.sessions.get(*index))
    }

    /// Direct children of `parent` in server order.
    pub fn children_of(
        &self,
        parent: &SessionKey,
    ) -> impl Iterator<Item = &'a SessionSummary> + '_ {
        self.children
            .get(parent)
            .into_iter()
            .flatten()
            .filter_map(|index| self.sessions.get(*index))
    }

    /// Number of direct children, archived included.
    #[must_use]
    pub fn child_count(&self, parent: &SessionKey) -> usize {
        self.children.get(parent).map_or(0, Vec::len)
    }

    /// Whether `key` has any direct child.
    #[must_use]
    pub fn has_children(&self, key: &SessionKey) -> bool {
        self.children
            .get(key)
            .is_some_and(|children| !children.is_empty())
    }

    /// Whether the session currently has a pending interaction.
    #[must_use]
    pub fn is_waiting(&self, key: &SessionKey) -> bool {
        self.waiting.contains(key)
    }

    /// Every descendant of `root` — children, grandchildren and so on — in a
    /// deterministic depth-first order. The root itself is excluded. A summary
    /// whose parent chain loops is visited once and cannot hang the walk.
    #[must_use]
    pub fn descendants(&self, root: &SessionKey) -> Vec<&'a SessionSummary> {
        let mut visited: HashSet<&SessionKey> = HashSet::new();
        visited.insert(root);
        let mut stack: Vec<&SessionKey> = vec![root];
        let mut descendants = Vec::new();
        while let Some(parent) = stack.pop() {
            let Some(children) = self.children.get(parent) else {
                continue;
            };
            for index in children {
                let Some(summary) = self.sessions.get(*index) else {
                    continue;
                };
                if !visited.insert(&summary.key) {
                    continue;
                }
                descendants.push(summary);
                stack.push(&summary.key);
            }
        }
        descendants
    }
}

#[cfg(test)]
mod tests {
    use super::SessionIndex;
    use harness_api::Usage;
    use identity::ProjectId;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;
    use runtime::SessionSummary;

    fn session(server: ServerId, name: &str, parent: Option<&str>) -> SessionSummary {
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
            busy: false,
            activity: runtime::SessionActivity::Idle,
            last_execution: None,
            status_observed_ms: 0,
            archived: false,
            binding: identity::BindingRevision::INITIAL,
        }
    }

    #[test]
    fn identical_upstream_ids_on_two_servers_never_cross_link() {
        let first = ServerId::new();
        let second = ServerId::new();
        let sessions = vec![
            session(first, "ses_root", None),
            session(second, "ses_root", None),
            session(first, "ses_child", Some("ses_root")),
            session(second, "ses_child", Some("ses_root")),
        ];
        let index = SessionIndex::build(&sessions, []);
        let first_root = SessionKey::new(first, SessionId::try_new("ses_root").unwrap());
        let second_root = SessionKey::new(second, SessionId::try_new("ses_root").unwrap());
        assert_eq!(index.child_count(&first_root), 1);
        assert_eq!(index.child_count(&second_root), 1);

        let first_child = SessionKey::new(first, SessionId::try_new("ses_child").unwrap());
        let child = index.get(&first_child).expect("first child");
        assert_eq!(child.key.server(), first);
    }

    #[test]
    fn deep_ancestry_and_missing_parents_are_indexed_once() {
        let server = ServerId::new();
        let sessions = vec![
            session(server, "ses_root", None),
            session(server, "ses_a", Some("ses_root")),
            session(server, "ses_b", Some("ses_a")),
            session(server, "ses_orphan", Some("ses_missing")),
        ];
        let index = SessionIndex::build(&sessions, []);
        let a = SessionKey::new(server, SessionId::try_new("ses_a").unwrap());
        let b = SessionKey::new(server, SessionId::try_new("ses_b").unwrap());
        assert_eq!(index.child_count(&a), 1);
        assert!(index.has_children(&a));
        assert!(index.children_of(&a).any(|child| child.key == b));
        // The orphan is a root because its parent is absent.
        assert!(index.roots().any(|summary| summary.key
            == SessionKey::new(server, SessionId::try_new("ses_orphan").unwrap())));
    }

    #[test]
    fn a_self_parent_is_a_root_and_a_cycle_does_not_panic() {
        let server = ServerId::new();
        let sessions = vec![
            session(server, "ses_self", Some("ses_self")),
            session(server, "ses_a", Some("ses_b")),
            session(server, "ses_b", Some("ses_a")),
        ];
        let index = SessionIndex::build(&sessions, []);
        let self_key = SessionKey::new(server, SessionId::try_new("ses_self").unwrap());
        assert!(index.roots().any(|summary| summary.key == self_key));
        // Cycles are represented as children; the caller's seen-set guards
        // traversal, but building and querying must stay safe.
        let a = SessionKey::new(server, SessionId::try_new("ses_a").unwrap());
        assert_eq!(index.child_count(&a), 1);
    }

    #[test]
    fn archived_children_are_still_counted_but_remain_distinguishable() {
        let server = ServerId::new();
        let mut child = session(server, "ses_child", Some("ses_root"));
        child.archived = true;
        let sessions = vec![session(server, "ses_root", None), child];
        let index = SessionIndex::build(&sessions, []);
        let root = SessionKey::new(server, SessionId::try_new("ses_root").unwrap());
        assert_eq!(index.child_count(&root), 1);
        assert!(index.children_of(&root).all(|summary| summary.archived));
    }

    #[test]
    fn a_duplicate_session_key_is_indexed_once_first_occurrence_wins() {
        let server = ServerId::new();
        let mut duplicate = session(server, "ses_root", None);
        duplicate.title = "second copy".into();
        let sessions = vec![
            session(server, "ses_root", None),
            session(server, "ses_child", Some("ses_root")),
            duplicate,
        ];
        let index = SessionIndex::build(&sessions, []);
        let root = SessionKey::new(server, SessionId::try_new("ses_root").unwrap());
        assert_eq!(
            index.get(&root).expect("root").title,
            "ses_root",
            "the first occurrence wins for lookup"
        );
        assert_eq!(
            index.roots().count(),
            1,
            "the duplicate is not a second root"
        );
        assert_eq!(index.child_count(&root), 1);
        assert_eq!(index.children_of(&root).count(), 1);
    }

    #[test]
    fn waiting_is_overlaid_from_interaction_state() {
        let server = ServerId::new();
        let sessions = vec![session(server, "ses_root", None)];
        let root = SessionKey::new(server, SessionId::try_new("ses_root").unwrap());
        let index = SessionIndex::build(&sessions, [root.clone()]);
        assert!(index.is_waiting(&root));
    }

    #[test]
    fn descendants_exclude_the_root_but_walk_two_levels() {
        let server = ServerId::new();
        let sessions = vec![
            session(server, "ses_root", None),
            session(server, "ses_child", Some("ses_root")),
            session(server, "ses_grandchild", Some("ses_child")),
            session(server, "ses_unrelated", None),
        ];
        let index = SessionIndex::build(&sessions, []);
        let root = SessionKey::new(server, SessionId::try_new("ses_root").unwrap());
        let keys: Vec<&str> = index
            .descendants(&root)
            .iter()
            .map(|summary| summary.key.session().as_str())
            .collect();
        assert_eq!(keys.len(), 2, "root and unrelated sessions are excluded");
        assert!(keys.contains(&"ses_child"));
        assert!(keys.contains(&"ses_grandchild"));
    }

    #[test]
    fn a_session_without_children_has_no_descendants() {
        let server = ServerId::new();
        let sessions = vec![session(server, "ses_root", None)];
        let index = SessionIndex::build(&sessions, []);
        let root = SessionKey::new(server, SessionId::try_new("ses_root").unwrap());
        assert!(index.descendants(&root).is_empty());
    }

    #[test]
    fn descendants_of_a_cyclic_family_terminate() {
        let server = ServerId::new();
        let sessions = vec![
            session(server, "ses_a", Some("ses_b")),
            session(server, "ses_b", Some("ses_a")),
        ];
        let index = SessionIndex::build(&sessions, []);
        let a = SessionKey::new(server, SessionId::try_new("ses_a").unwrap());
        let descendants = index.descendants(&a);
        assert_eq!(descendants.len(), 1, "the cycle is visited exactly once");
        assert_eq!(descendants[0].key.session().as_str(), "ses_b");
    }

    #[test]
    fn an_unknown_root_has_no_descendants() {
        let server = ServerId::new();
        let sessions = vec![session(server, "ses_known", None)];
        let index = SessionIndex::build(&sessions, []);
        let unknown = SessionKey::new(server, SessionId::try_new("ses_missing").unwrap());
        assert!(index.descendants(&unknown).is_empty());
    }

    #[test]
    fn a_large_family_builds_and_answers_in_constant_time() {
        let server = ServerId::new();
        let mut sessions = vec![session(server, "ses_root", None)];
        for index in 0..10_000 {
            sessions.push(session(
                server,
                &format!("ses_child_{index}"),
                Some("ses_root"),
            ));
        }
        let index = SessionIndex::build(&sessions, []);
        let root = SessionKey::new(server, SessionId::try_new("ses_root").unwrap());
        assert_eq!(index.child_count(&root), 10_000);
        assert!(index.has_children(&root));
        assert_eq!(index.children_of(&root).count(), 10_000);
    }
}
