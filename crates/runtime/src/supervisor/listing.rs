use harness_api::BackendError;
use harness_api::Connection;
use harness_api::SessionFilter;
use identity::ServerId;
use identity::SessionKey;

use super::config::ACTOR_NETWORK_TIMEOUT;
use super::config::MAX_SESSION_PAGES;
use super::config::SESSION_PAGE_LIMIT;
use super::sessions::summary_from_info;
use crate::snapshot::SessionSummary;

/// Root session listing. `complete` is false when the page cap stopped the
/// walk, so a root missing from `sessions` proves nothing.
pub(super) struct SessionListing {
    pub(super) sessions: Vec<SessionSummary>,
    pub(super) complete: bool,
}

/// Lists every session by following the server's page cursor.
///
/// The cap keeps a misbehaving server from making discovery unbounded; ten
/// pages of two hundred is far beyond the product target, and hitting the cap
/// still leaves a usable, explicitly partial list marked incomplete.
pub(super) async fn fetch_sessions(
    client: &dyn Connection,
    server: ServerId,
    deadline: std::time::Instant,
    filter: &SessionFilter,
) -> Result<SessionListing, BackendError> {
    let mut sessions = Vec::new();
    let mut cursor = None;
    for _ in 0..MAX_SESSION_PAGES {
        let query = page_filter(filter, SESSION_PAGE_LIMIT, cursor.clone());
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            return Err(harness_api::BackendError::new(
                harness_api::ErrorKind::Timeout,
                "listing sessions timed out",
            ));
        }
        let page = match tokio::time::timeout(remaining, client.list_sessions(&query)).await {
            Ok(page) => page?,
            Err(_) => {
                return Err(harness_api::BackendError::new(
                    harness_api::ErrorKind::Timeout,
                    "listing sessions timed out",
                ));
            }
        };
        sessions.extend(
            page.sessions
                .into_iter()
                .map(|session| summary_from_info(server, session)),
        );
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    Ok(SessionListing {
        sessions,
        complete: cursor.is_none(),
    })
}

/// One page request that keeps the caller's filters and overrides only what
/// the paging walk owns: the page size and the cursor.
fn page_filter(base: &SessionFilter, limit: u32, cursor: Option<String>) -> SessionFilter {
    SessionFilter {
        limit: Some(limit),
        cursor,
        ..base.clone()
    }
}

/// Lists direct children of one session, following server cursors.
/// Children of one parent. `complete` is false when the page cap stopped the
/// walk, so a child missing from `sessions` proves nothing.
pub(super) struct ChildListing {
    pub(super) sessions: Vec<SessionSummary>,
    pub(super) complete: bool,
}

pub(super) async fn fetch_children(
    client: &dyn Connection,
    server: ServerId,
    parent: &SessionKey,
    filter: &SessionFilter,
) -> Result<ChildListing, BackendError> {
    let mut sessions = Vec::new();
    let mut cursor = None;
    for _ in 0..MAX_SESSION_PAGES {
        let query = SessionFilter {
            parent: Some(parent.session().clone()),
            ..page_filter(filter, SESSION_PAGE_LIMIT, cursor.clone())
        };
        let page =
            match tokio::time::timeout(ACTOR_NETWORK_TIMEOUT, client.list_sessions(&query)).await {
                Ok(page) => page?,
                Err(_) => {
                    return Err(harness_api::BackendError::new(
                        harness_api::ErrorKind::Timeout,
                        "listing sessions timed out",
                    ));
                }
            };
        sessions.extend(
            page.sessions
                .into_iter()
                .map(|session| summary_from_info(server, session)),
        );
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    Ok(ChildListing {
        sessions,
        complete: cursor.is_none(),
    })
}

#[cfg(test)]
mod tests {
    use super::page_filter;
    use harness_api::PageOrder;
    use harness_api::SessionFilter;
    use identity::ProjectId;

    #[test]
    fn a_page_keeps_every_caller_filter_and_sets_only_limit_and_cursor() {
        let base = SessionFilter {
            archived: Some(true),
            search: Some("needle".into()),
            directory: Some("/srv/work".into()),
            project: Some(ProjectId::try_new("prj_one").expect("project id")),
            order: Some(PageOrder::Ascending),
            ..SessionFilter::default()
        };
        let page = page_filter(&base, 200, Some("cursor-1".into()));
        assert_eq!(page.limit, Some(200));
        assert_eq!(page.cursor.as_deref(), Some("cursor-1"));
        assert_eq!(page.archived, Some(true));
        assert_eq!(page.search.as_deref(), Some("needle"));
        assert_eq!(page.directory.as_deref(), Some("/srv/work"));
        assert_eq!(page.project.as_ref().expect("project").as_str(), "prj_one");
        assert_eq!(page.order, Some(PageOrder::Ascending));
        assert_eq!(page.parent, None);
    }
}
