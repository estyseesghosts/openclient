//! Qualified ancestry for child-session permission and form requests.
//!
//! OpenCode may report a pending request for a subagent session while the
//! reader is looking at its parent. The client may show and answer it only when
//! the request's session is the displayed session or one of its descendants on
//! the same server.
//!
//! The catalog is a bounded, server-owned list. When the chain cannot be
//! completed inside the bound, or a parent link is missing from the catalog,
//! the result is [`RequestOwnership::Unknown`]; it never defaults to "the
//! current session".

use std::collections::BTreeMap;

use identity::SessionId;
use identity::SessionKey;
use runtime::SessionSummary;

/// Maximum number of parent links inspected for one request.
pub const MAX_ANCESTRY_DEPTH: usize = 16;

/// Why an ancestry chain could not be established.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AncestryGap {
    /// The request is nested deeper than [`MAX_ANCESTRY_DEPTH`].
    DepthLimit,
    /// The catalog names a parent that is not present in the published list.
    MissingParent(SessionId),
    /// The request session itself is not in the catalog.
    MissingRequest(SessionId),
}

/// Relationship between a displayed session and a request's owning session.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RequestOwnership {
    /// The request belongs to the displayed session.
    Direct,
    /// The request belongs to a descendant of the displayed session.
    Descendant {
        /// Number of parent links between the displayed session and the
        /// request's owner.
        depth: usize,
    },
    /// The request names a session on another server.
    ForeignServer,
    /// The request names a session that is not a descendant.
    ForeignSession,
    /// The catalog does not prove either relationship.
    Unknown {
        /// What prevented the proof.
        gap: AncestryGap,
    },
}

impl RequestOwnership {
    /// Whether the displayed session may show and answer this request.
    #[must_use]
    pub const fn is_owned(&self) -> bool {
        matches!(self, Self::Direct | Self::Descendant { .. })
    }

    /// Whether more catalog data could change the answer.
    #[must_use]
    pub const fn is_unknown(&self) -> bool {
        matches!(self, Self::Unknown { .. })
    }
}

/// Classifies one request against the displayed session.
///
/// Only summaries on the displayed session's server are consulted, so a
/// mixed catalog cannot reparent a chain onto a foreign session that reuses
/// an upstream id. When the catalog lists one session id twice, the first
/// summary wins and later duplicates are ignored. A cross-server request is
/// classified as [`RequestOwnership::ForeignServer`] before any identifier
/// is compared, so identical upstream session ids on two hosts can never be
/// confused.
#[must_use]
pub fn request_ownership(
    displayed: &SessionKey,
    sessions: &[SessionSummary],
    request: &SessionKey,
) -> RequestOwnership {
    if displayed.server() != request.server() {
        return RequestOwnership::ForeignServer;
    }
    if displayed == request {
        return RequestOwnership::Direct;
    }
    let mut by_id: BTreeMap<&SessionId, &SessionSummary> = BTreeMap::new();
    for summary in sessions {
        if summary.key.server() != displayed.server() {
            continue;
        }
        by_id.entry(summary.key.session()).or_insert(summary);
    }
    let mut current = request.clone();
    for depth in 1..=MAX_ANCESTRY_DEPTH {
        let Some(summary) = by_id.get(&current.session()) else {
            let gap = if depth == 1 {
                AncestryGap::MissingRequest(current.session().clone())
            } else {
                AncestryGap::MissingParent(current.session().clone())
            };
            return RequestOwnership::Unknown { gap };
        };
        let Some(parent) = summary.parent.as_ref() else {
            return RequestOwnership::ForeignSession;
        };
        let parent_key = SessionKey::new(displayed.server(), parent.clone());
        if &parent_key == displayed {
            return RequestOwnership::Descendant { depth };
        }
        current = parent_key;
    }
    RequestOwnership::Unknown {
        gap: AncestryGap::DepthLimit,
    }
}

#[cfg(test)]
mod tests {
    use identity::ProjectId;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;
    use runtime::SessionActivity;
    use runtime::SessionSummary;

    use super::request_ownership;
    use super::AncestryGap;
    use super::RequestOwnership;
    use super::MAX_ANCESTRY_DEPTH;

    fn session(server: ServerId, name: &str) -> SessionKey {
        SessionKey::new(server, SessionId::try_new(name).expect("session id"))
    }

    fn summary(key: &SessionKey, parent: Option<&str>) -> SessionSummary {
        SessionSummary {
            permission_policy: None,
            permission_mode: None,
            revert: None,
            key: key.clone(),
            title: key.session().as_str().to_owned(),
            project_id: ProjectId::try_new("project").expect("project id"),
            location: "/work".into(),
            parent: parent.map(|parent| SessionId::try_new(parent).expect("parent id")),
            updated_ms: 0,
            agent: None,
            model: None,
            pending_agent: None,
            pending_model: None,
            cost: None,
            tokens: Default::default(),
            outcome: None,
            viewed: false,
            idle_ms: None,
            busy_ms: None,
            activity: SessionActivity::Idle,
            last_execution: None,
            status_observed_ms: 0,
            busy: false,
            archived: false,
            binding: Default::default(),
        }
    }

    #[test]
    fn the_displayed_session_owns_its_own_request() {
        let server = ServerId::new();
        let root = session(server, "ses_root");
        assert_eq!(
            request_ownership(&root, &[], &root),
            RequestOwnership::Direct
        );
    }

    #[test]
    fn a_child_and_grandchild_are_owned_with_their_depth() {
        let server = ServerId::new();
        let root = session(server, "ses_root");
        let child = session(server, "ses_child");
        let grandchild = session(server, "ses_grandchild");
        let catalog = vec![
            summary(&root, None),
            summary(&child, Some("ses_root")),
            summary(&grandchild, Some("ses_child")),
        ];
        assert_eq!(
            request_ownership(&root, &catalog, &child),
            RequestOwnership::Descendant { depth: 1 }
        );
        assert_eq!(
            request_ownership(&root, &catalog, &grandchild),
            RequestOwnership::Descendant { depth: 2 }
        );
    }

    #[test]
    fn an_unrelated_session_is_foreign_not_a_descendant() {
        let server = ServerId::new();
        let root = session(server, "ses_root");
        let other = session(server, "ses_other");
        let catalog = vec![summary(&root, None), summary(&other, None)];
        assert_eq!(
            request_ownership(&root, &catalog, &other),
            RequestOwnership::ForeignSession
        );
    }

    #[test]
    fn identical_ids_on_another_server_stay_foreign() {
        let root = session(ServerId::new(), "ses_root");
        let foreign = session(ServerId::new(), "ses_root");
        assert_eq!(
            request_ownership(&root, &[], &foreign),
            RequestOwnership::ForeignServer
        );
    }

    #[test]
    fn a_foreign_summary_cannot_reparent_a_chain() {
        let server = ServerId::new();
        let foreign_server = ServerId::new();
        let root = session(server, "ses_root");
        let child = session(server, "ses_child");
        let foreign_child = session(foreign_server, "ses_child");
        // The foreign duplicate (listed last, so it would have won a
        // last-wins map) claims the displayed session as its parent.
        let catalog = vec![
            summary(&root, None),
            summary(&child, None),
            summary(&foreign_child, Some("ses_root")),
        ];
        assert_eq!(
            request_ownership(&root, &catalog, &child),
            RequestOwnership::ForeignSession
        );
    }

    #[test]
    fn the_first_duplicate_summary_wins() {
        let server = ServerId::new();
        let root = session(server, "ses_root");
        let child = session(server, "ses_child");
        let catalog = vec![
            summary(&child, Some("ses_root")),
            summary(&child, None),
            summary(&root, None),
        ];
        assert_eq!(
            request_ownership(&root, &catalog, &child),
            RequestOwnership::Descendant { depth: 1 }
        );
    }

    #[test]
    fn a_missing_parent_is_explicitly_unknown() {
        let server = ServerId::new();
        let root = session(server, "ses_root");
        let orphan = session(server, "ses_orphan");
        let catalog = vec![summary(&root, None), summary(&orphan, Some("ses_missing"))];
        assert_eq!(
            request_ownership(&root, &catalog, &orphan),
            RequestOwnership::Unknown {
                gap: AncestryGap::MissingParent(session(server, "ses_missing").session().clone()),
            }
        );
    }

    #[test]
    fn a_chain_deeper_than_the_bound_is_unknown() {
        let server = ServerId::new();
        let root = session(server, "ses_0");
        let mut catalog = vec![summary(&root, None)];
        for index in 1..=MAX_ANCESTRY_DEPTH {
            let key = session(server, &format!("ses_{index}"));
            let parent = format!("ses_{}", index - 1);
            catalog.push(summary(&key, Some(&parent)));
        }
        let leaf = session(server, &format!("ses_{MAX_ANCESTRY_DEPTH}"));
        // The leaf is exactly at the depth limit, so it is still provable.
        assert_eq!(
            request_ownership(&root, &catalog, &leaf),
            RequestOwnership::Descendant {
                depth: MAX_ANCESTRY_DEPTH
            }
        );

        let deeper = session(server, &format!("ses_{}", MAX_ANCESTRY_DEPTH + 1));
        catalog.push(summary(&deeper, Some(leaf.session().as_str())));
        assert_eq!(
            request_ownership(&root, &catalog, &deeper),
            RequestOwnership::Unknown {
                gap: AncestryGap::DepthLimit
            }
        );
    }
}
