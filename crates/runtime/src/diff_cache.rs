//! Bounded cache of settled session diffs.
//!
//! The key is the full `(session, from, to, context)` range. The context
//! changes the returned hunks, so different contexts never share an entry.
//! Only explicitly settled
//! ranges are stored; the newest/volatile turn is always refreshed from the
//! server by the caller.
//!
//! The cache is bounded at [`MAX_ENTRIES`]. When full, the next settled range
//! clears it before inserting rather than growing an unbounded map. It is
//! cleared on a session switch, a session delete and a connection replacement,
//! because those events can change what a range means.

use std::collections::HashMap;

use harness_api::FileDiff;
use identity::MessageId;
use identity::SessionKey;

/// Documented maximum number of settled ranges retained per supervisor.
pub(crate) const MAX_ENTRIES: usize = 128;

/// One qualified diff range.
pub(crate) type DiffKey = (
    SessionKey,
    Option<MessageId>,
    Option<MessageId>,
    Option<u32>,
);

/// The sole owner of server-derived settled diffs.
#[derive(Default)]
pub(crate) struct DiffCache {
    entries: HashMap<DiffKey, Vec<FileDiff>>,
}

impl DiffCache {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn get(&self, key: &DiffKey) -> Option<&Vec<FileDiff>> {
        self.entries.get(key)
    }

    /// Estimates retained cache bytes, including table slots and file payloads.
    ///
    /// Table control bytes and allocator metadata are implementation details;
    /// identifier lengths stand in for their private string capacities.
    pub(crate) fn estimated_retained_bytes(&self) -> usize {
        let mut bytes = self
            .entries
            .capacity()
            .saturating_mul(std::mem::size_of::<(DiffKey, Vec<FileDiff>)>() + 1);
        for ((session, from, to, context), files) in &self.entries {
            bytes = bytes.saturating_add(session.session().as_str().len());
            for id in [from, to].into_iter().flatten() {
                bytes = bytes.saturating_add(id.as_str().len());
            }
            bytes = bytes.saturating_add(context.map_or(0, |value| value.to_string().len()));
            bytes = bytes.saturating_add(
                files
                    .capacity()
                    .saturating_mul(std::mem::size_of::<FileDiff>()),
            );
            for file in files {
                bytes = bytes.saturating_add(file.file.capacity());
                bytes = bytes.saturating_add(file.patch.capacity());
            }
        }
        bytes
    }

    /// Stores one settled range. A full cache is cleared first so the bound is
    /// exact and no eviction policy can retain a stale generation.
    pub(crate) fn remember(&mut self, key: DiffKey, files: Vec<FileDiff>) {
        if self.entries.len() >= MAX_ENTRIES {
            self.entries.clear();
        }
        self.entries.insert(key, files);
    }

    /// Forgets every range. Used by the cache's own lifetime tests; a released
    /// conversation view drops its cache with the rest of the detailed state.
    #[cfg(test)]
    pub(crate) fn clear(&mut self) {
        self.entries.clear();
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }
}

#[cfg(test)]
mod tests {
    use harness_api::FileDiff;
    use harness_api::FileStatus;
    use identity::MessageId;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::DiffCache;
    use super::MAX_ENTRIES;

    fn session(server: ServerId, name: &str) -> SessionKey {
        SessionKey::new(server, SessionId::try_new(name).expect("session id"))
    }

    fn message(name: &str) -> MessageId {
        MessageId::try_new(name).expect("message id")
    }

    #[test]
    fn retained_byte_estimate_includes_large_patch_payloads() {
        let mut cache = DiffCache::new();
        let key = (
            session(ServerId::new(), "ses_1"),
            Some(message("m1")),
            None,
            None,
        );
        cache.remember(key.clone(), Vec::new());
        let empty_range_bytes = cache.estimated_retained_bytes();
        let patch = "x".repeat(2 * 1024 * 1024);
        let patch_bytes = patch.capacity();
        cache.remember(
            key,
            vec![FileDiff {
                file: "src/lib.rs".into(),
                patch,
                additions: 0,
                deletions: 0,
                status: FileStatus::Modified,
                more: false,
            }],
        );
        assert!(
            cache.estimated_retained_bytes() >= empty_range_bytes + patch_bytes,
            "a multi-megabyte patch must contribute to the residency budget"
        );
    }

    #[test]
    fn settled_ranges_are_retained_and_looked_up_by_full_range() {
        let mut cache = DiffCache::new();
        let key = (
            session(ServerId::new(), "ses_1"),
            Some(message("m1")),
            None,
            None,
        );
        cache.remember(key.clone(), Vec::new());
        assert!(cache.get(&key).is_some());
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn the_cache_never_exceeds_its_documented_bound() {
        let mut cache = DiffCache::new();
        let server = ServerId::new();
        let session = session(server, "ses_1");
        for index in 0..MAX_ENTRIES {
            cache.remember(
                (
                    session.clone(),
                    Some(message(&format!("from_{index}"))),
                    None,
                    None,
                ),
                Vec::new(),
            );
        }
        assert_eq!(cache.len(), MAX_ENTRIES);

        let newest = (session.clone(), Some(message("newest")), None, None);
        cache.remember(newest.clone(), Vec::new());
        assert_eq!(
            cache.len(),
            1,
            "a full cache is cleared before the newest range is stored"
        );
        assert!(cache.get(&newest).is_some());
    }

    #[test]
    fn switching_or_deleting_a_session_forgets_every_range() {
        let mut cache = DiffCache::new();
        let server = ServerId::new();
        let first = session(server, "ses_1");
        let second = session(server, "ses_2");
        cache.remember((first.clone(), Some(message("m1")), None, None), Vec::new());
        cache.remember(
            (second.clone(), Some(message("m2")), None, None),
            Vec::new(),
        );
        cache.clear();
        assert_eq!(cache.len(), 0);
        assert!(cache
            .get(&(first, Some(message("m1")), None, None))
            .is_none());
        assert!(cache
            .get(&(second, Some(message("m2")), None, None))
            .is_none());
    }

    #[test]
    fn equal_range_ids_on_different_servers_never_collide() {
        let mut cache = DiffCache::new();
        let first = session(ServerId::new(), "ses_1");
        let second = session(ServerId::new(), "ses_1");
        let range = (Some(message("m1")), Some(message("m2")));
        cache.remember(
            (first.clone(), range.0.clone(), range.1.clone(), None),
            Vec::new(),
        );
        cache.remember(
            (second.clone(), range.0.clone(), range.1.clone(), None),
            Vec::new(),
        );
        assert_eq!(cache.len(), 2);
        assert!(cache
            .get(&(first, range.0.clone(), range.1.clone(), None))
            .is_some());
        assert!(cache.get(&(second, range.0, range.1, None)).is_some());
    }

    #[test]
    fn different_contexts_never_share_a_cached_range() {
        let mut cache = DiffCache::new();
        let server = ServerId::new();
        let session = session(server, "ses_1");
        let wide = (session.clone(), Some(message("m1")), None, Some(3));
        let narrow = (session.clone(), Some(message("m1")), None, Some(0));
        cache.remember(wide.clone(), Vec::new());
        assert!(cache.get(&wide).is_some());
        assert!(cache.get(&narrow).is_none());
        cache.remember(narrow.clone(), Vec::new());
        assert_eq!(cache.len(), 2);
    }
}
