//! Transcript rows shared as immutable chunks.
//!
//! A conversation can hold tens of thousands of rows. Rebuilding one flat
//! pointer slice for every streamed token copies the whole list. Instead, rows
//! are stored in fixed-size chunks: a change rebuilds only the chunks whose
//! row pointers changed, while every other chunk keeps its allocation.
//!
//! The public shape is a row sequence, not a slice. A consumer that needs a
//! contiguous slice must collect one explicitly; that allocation is visible at
//! the call site rather than hidden in the publisher.

use std::ops::Index;
use std::sync::Arc;

use crate::model::TranscriptItem;

/// Rows per shared chunk. A one-row change costs at most this many pointers.
pub const ROW_CHUNK: usize = 256;

/// Immutable transcript rows with structural sharing between revisions.
#[derive(Clone, Debug, Default)]
pub struct TranscriptRows {
    chunks: Arc<[Arc<[Arc<TranscriptItem>]>]>,
    len: usize,
}

impl TranscriptRows {
    /// Creates an empty row sequence.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Builds rows without a previous revision to share with.
    #[must_use]
    pub fn from_items(items: &[Arc<TranscriptItem>]) -> Self {
        Self::reconcile(&Self::default(), items)
    }

    /// Builds the next revision, reusing every chunk whose rows are unchanged.
    ///
    /// `items` must be the whole transcript in order. When nothing changed the
    /// same outer identity is returned, so callers can compare [`Self::same`]
    /// without walking the rows again.
    #[must_use]
    pub fn reconcile(previous: &Self, items: &[Arc<TranscriptItem>]) -> Self {
        if previous.len == items.len()
            && previous
                .iter()
                .zip(items)
                .all(|(before, after)| Arc::ptr_eq(before, after))
        {
            return previous.clone();
        }
        let count = items.len().div_ceil(ROW_CHUNK);
        let mut chunks = Vec::with_capacity(count);
        for index in 0..count {
            let start = index * ROW_CHUNK;
            let end = (start + ROW_CHUNK).min(items.len());
            let slice = &items[start..end];
            let reused = previous.chunks.get(index).filter(|before| {
                before.len() == slice.len()
                    && before
                        .iter()
                        .zip(slice)
                        .all(|(before, after)| Arc::ptr_eq(before, after))
            });
            chunks.push(reused.cloned().unwrap_or_else(|| Arc::from(slice)));
        }
        Self {
            chunks: Arc::from(chunks),
            len: items.len(),
        }
    }

    /// Number of rows.
    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether there are no rows.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// One row by position.
    #[must_use]
    pub fn get(&self, index: usize) -> Option<&Arc<TranscriptItem>> {
        if index >= self.len {
            return None;
        }
        self.chunks.get(index / ROW_CHUNK)?.get(index % ROW_CHUNK)
    }

    /// The first row.
    #[must_use]
    pub fn first(&self) -> Option<&Arc<TranscriptItem>> {
        self.get(0)
    }

    /// The last row.
    #[must_use]
    pub fn last(&self) -> Option<&Arc<TranscriptItem>> {
        self.get(self.len.checked_sub(1)?)
    }

    /// Rows in order, supporting reverse iteration.
    #[must_use]
    pub fn iter(&self) -> Iter<'_> {
        Iter {
            rows: self,
            front: 0,
            back: self.len,
        }
    }

    /// A contiguous copy for a consumer that genuinely needs a slice.
    ///
    /// This allocates one pointer per row; prefer [`Self::iter`].
    #[must_use]
    pub fn to_vec(&self) -> Vec<Arc<TranscriptItem>> {
        self.iter().cloned().collect()
    }

    /// Whether both values are the same published revision.
    #[must_use]
    pub fn same(&self, other: &Self) -> bool {
        self.len == other.len && Arc::ptr_eq(&self.chunks, &other.chunks)
    }
}

impl Index<usize> for TranscriptRows {
    type Output = Arc<TranscriptItem>;

    fn index(&self, index: usize) -> &Self::Output {
        self.get(index)
            .expect("transcript row index is within the published rows")
    }
}

impl From<Vec<Arc<TranscriptItem>>> for TranscriptRows {
    fn from(items: Vec<Arc<TranscriptItem>>) -> Self {
        Self::from_items(&items)
    }
}

impl<'a> IntoIterator for &'a TranscriptRows {
    type Item = &'a Arc<TranscriptItem>;
    type IntoIter = Iter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Forward or reverse iteration over [`TranscriptRows`].
#[derive(Clone, Debug)]
pub struct Iter<'a> {
    rows: &'a TranscriptRows,
    front: usize,
    back: usize,
}

impl<'a> Iterator for Iter<'a> {
    type Item = &'a Arc<TranscriptItem>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        let row = self.rows.get(self.front);
        self.front += 1;
        row
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = self.back - self.front;
        (remaining, Some(remaining))
    }
}

impl DoubleEndedIterator for Iter<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        self.back -= 1;
        self.rows.get(self.back)
    }
}

impl ExactSizeIterator for Iter<'_> {
    fn len(&self) -> usize {
        self.back - self.front
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use harness_api::ItemId;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::TranscriptRows;
    use super::ROW_CHUNK;
    use crate::model::ItemKind;
    use crate::model::ItemStatus;
    use crate::model::TranscriptItem;
    use crate::model::TranscriptItemId;

    fn item(id: usize, body: &str) -> Arc<TranscriptItem> {
        let session = SessionKey::new(
            ServerId::new(),
            SessionId::try_new("ses_rows").expect("session id"),
        );
        let native = ItemId::try_new(session.clone(), None, format!("row-{id}")).expect("item id");
        Arc::new(TranscriptItem {
            level: None,
            background: None,
            id: TranscriptItemId::entry(&native, None, "text"),
            session,
            message: None,
            item: native,
            kind: ItemKind::AssistantText,
            content_rev: 0,
            heading: String::new(),
            body: body.into(),
            status: ItemStatus::None,
            has_full_content: false,
            truncated: false,
            shell_id: None,
            model: None,
            children: Vec::new(),
            diffs: Vec::new(),
            created_ms: None,
            duration_ms: None,
            exit_code: None,
            shell_end: None,
            marker: None,
        })
    }

    fn rows(count: usize) -> Vec<Arc<TranscriptItem>> {
        (0..count).map(|index| item(index, "body")).collect()
    }

    #[test]
    fn one_changed_row_rebuilds_only_its_chunk() {
        let first = TranscriptRows::from_items(&rows(ROW_CHUNK * 3));
        let mut changed = first.to_vec();
        changed[ROW_CHUNK + 7] = item(ROW_CHUNK + 7, "different");
        let second = TranscriptRows::reconcile(&first, &changed);

        assert!(!first.same(&second));
        assert_eq!(second.len(), changed.len());
        assert_eq!(second[ROW_CHUNK + 7].body, "different");
        assert!(Arc::ptr_eq(&second.chunks[0], &first.chunks[0]));
        assert!(!Arc::ptr_eq(&second.chunks[1], &first.chunks[1]));
        assert!(Arc::ptr_eq(&second.chunks[2], &first.chunks[2]));
    }

    #[test]
    fn an_appended_row_reuses_every_full_chunk() {
        let first = TranscriptRows::from_items(&rows(ROW_CHUNK * 2));
        let mut appended = first.to_vec();
        appended.push(item(ROW_CHUNK * 2, "appended"));
        let second = TranscriptRows::reconcile(&first, &appended);

        assert!(!first.same(&second));
        assert_eq!(second.len(), ROW_CHUNK * 2 + 1);
        assert!(Arc::ptr_eq(&second.chunks[0], &first.chunks[0]));
        assert!(Arc::ptr_eq(&second.chunks[1], &first.chunks[1]));
        assert_eq!(second.last().map(|row| row.body.as_str()), Some("appended"));
    }

    #[test]
    fn row_accessors_match_the_flat_copy() {
        let items = rows(ROW_CHUNK + 5);
        let rows = TranscriptRows::from_items(&items);
        assert!(rows.first().is_some_and(|row| Arc::ptr_eq(row, &items[0])));
        assert!(rows
            .last()
            .is_some_and(|row| Arc::ptr_eq(row, &items[items.len() - 1])));
        assert!(rows.get(items.len()).is_none());
        assert_eq!(rows.to_vec().len(), items.len());
        assert!(TranscriptRows::new().is_empty());
    }

    #[test]
    fn an_unchanged_revision_keeps_the_same_identity() {
        let first = TranscriptRows::from_items(&rows(ROW_CHUNK + 3));
        let same = TranscriptRows::reconcile(&first, &first.to_vec());
        assert!(first.same(&same));
    }

    #[test]
    fn iteration_matches_order_in_both_directions() {
        let items = rows(ROW_CHUNK + 9);
        let rows = TranscriptRows::from_items(&items);
        let forward: Vec<_> = rows.iter().map(|row| row.id.clone()).collect();
        let expected: Vec<_> = items.iter().map(|row| row.id.clone()).collect();
        assert_eq!(forward, expected);
        let backward: Vec<_> = rows.iter().rev().map(|row| row.id.clone()).collect();
        let mut reversed = expected;
        reversed.reverse();
        assert_eq!(backward, reversed);
        assert_eq!(rows.iter().len(), rows.len());
        assert_eq!(TranscriptRows::new().iter().next(), None);
    }
}
