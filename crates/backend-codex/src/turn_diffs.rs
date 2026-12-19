//! Per-turn file changes retained for the session diff.
//!
//! Codex has no session-diff method. A turn's file changes live in its items,
//! and the daemon streams their aggregate as `turn/diff/updated`; this module
//! keeps both reports per turn, bounded, so one selected turn or a range of
//! them can be answered without replaying the thread.
//!
//! A turn's report has two layers. The item layer is what `fileChange` items
//! said, and survives a reconnect because it comes from stored history. The
//! live layer is the daemon's own aggregated unified diff, which only exists
//! while the connection is open. The live layer wins when it is present, so a
//! late history page cannot overwrite a newer streamed report.
//!
//! Empty and missing stay distinct: `None` means no report for the turn yet,
//! and `Some(empty)` means the turn was asked and reported no changes. A
//! selection that lands on `None` is refused rather than answered as empty.

use std::collections::VecDeque;

use harness_api::FileDiff;
use harness_api::FileStatus;

/// Turns retained per connection, oldest dropped first.
const MAX_TURNS: usize = 256;
/// Patch bytes retained per connection across both layers.
const MAX_PATCH_BYTES: usize = 4 * 1024 * 1024;

/// Why a message range has no answer.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum DiffRangeError {
    /// Nothing has been read for the session yet.
    NoTurns,
    /// The message names no retained turn.
    UnknownMessage(String),
    /// The range starts after it ends.
    Reversed,
    /// The selected turn has no reported diff.
    Unreported(String),
}

/// Where a recorded history page sits relative to what is retained.
///
/// A descending read answers with older turns first, so each page is
/// recorded in front of the retained block to keep chronological order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PageOrder {
    /// The page continues after what is retained.
    Back,
    /// The page is older than what is retained.
    Front,
}

/// The retained diff of every turn this connection has read.
#[derive(Debug, Default)]
pub(crate) struct TurnDiffs {
    entries: VecDeque<TurnEntry>,
}

#[derive(Debug)]
struct TurnEntry {
    turn: String,
    /// File changes by item, in first-seen order. A later report for the
    /// same item replaces the earlier one, so a started item and its
    /// completion never count twice.
    items: Vec<(String, Vec<FileDiff>)>,
    /// Whether a whole-turn report (a stored read or a finished turn)
    /// covers the turn, so an empty aggregate means no changes rather
    /// than no report yet.
    stored: bool,
    /// The turn-level unified diff from `turn/diff/updated`, when it parsed.
    live: Option<Vec<FileDiff>>,
}

impl TurnEntry {
    fn files(&self) -> Option<Vec<FileDiff>> {
        if let Some(live) = &self.live {
            return Some(live.clone());
        }
        if !self.items.is_empty() {
            let mut merged = Vec::new();
            for (_, files) in &self.items {
                merge(&mut merged, files);
            }
            return Some(merged);
        }
        if self.stored {
            return Some(Vec::new());
        }
        None
    }

    fn patch_bytes(&self) -> usize {
        self.files()
            .map_or(0, |files| files.iter().map(|file| file.patch.len()).sum())
    }
}

impl TurnDiffs {
    /// Records the report of one stored turn.
    ///
    /// `order` says where the page sits: `Front` when it is older than what
    /// is already retained (a descending read), so the block keeps
    /// chronological order. `None` keeps whatever item reports were already
    /// kept for the turn.
    pub(crate) fn record_history(
        &mut self,
        turn: &str,
        files: Option<Vec<FileDiff>>,
        order: PageOrder,
    ) {
        let entry = self.upsert(turn, order == PageOrder::Front);
        if let Some(files) = files {
            entry.items.clear();
            entry.items.push((String::new(), files));
            entry.stored = true;
        }
        self.trim();
    }

    /// Records changes one item (or one patch update) reported.
    pub(crate) fn record_items(&mut self, turn: &str, item: &str, files: &[FileDiff]) {
        if files.is_empty() {
            return;
        }
        let entry = self.upsert(turn, false);
        if let Some((_, existing)) = entry.items.iter_mut().find(|(id, _)| id == item) {
            *existing = files.to_vec();
        } else {
            entry.items.push((item.to_owned(), files.to_vec()));
        }
        self.trim();
    }

    /// Records the daemon's aggregated unified diff for one turn.
    ///
    /// Empty text is a reported empty diff. Text that names no file is kept
    /// only in the `TurnDiff` event and does not replace a real report.
    pub(crate) fn record_live(&mut self, turn: &str, text: &str) {
        let files = parse_unified(text);
        let entry = self.upsert(turn, false);
        if text.trim().is_empty() {
            entry.live = Some(Vec::new());
        } else if !files.is_empty() {
            entry.live = Some(files);
        }
        self.trim();
    }

    /// A finished turn with no report had no file changes.
    pub(crate) fn record_end(&mut self, turn: &str) {
        self.upsert(turn, false).stored = true;
        self.trim();
    }

    /// The merged changes of the turns between two message identities.
    ///
    /// A message identity is `{turn}:{item}`, so its turn is the prefix
    /// before the first colon. `None` on either side means the oldest or the
    /// newest retained turn.
    ///
    /// # Errors
    ///
    /// Returns [`DiffRangeError::NoTurns`] before any turn was read,
    /// [`DiffRangeError::UnknownMessage`] when a message names no retained
    /// turn, [`DiffRangeError::Reversed`] when the range is backwards, and
    /// [`DiffRangeError::Unreported`] when the selected turn has no diff.
    pub(crate) fn range(
        &self,
        from: Option<&str>,
        to: Option<&str>,
    ) -> Result<Vec<FileDiff>, DiffRangeError> {
        if self.entries.is_empty() {
            return Err(DiffRangeError::NoTurns);
        }
        let start = match from {
            None => 0,
            Some(message) => self
                .position(message)
                .ok_or_else(|| DiffRangeError::UnknownMessage(message.to_owned()))?,
        };
        let end = match to {
            None => self.entries.len() - 1,
            Some(message) => self
                .position(message)
                .ok_or_else(|| DiffRangeError::UnknownMessage(message.to_owned()))?,
        };
        if start > end {
            return Err(DiffRangeError::Reversed);
        }
        let selected = self.entries.get(start).expect("start is in range");
        if selected.files().is_none() {
            return Err(DiffRangeError::Unreported(selected.turn.clone()));
        }
        let mut merged: Vec<FileDiff> = Vec::new();
        let mut unreported: Option<&str> = None;
        for entry in self.entries.range(start..=end) {
            match entry.files() {
                Some(files) => merge(&mut merged, &files),
                None => {
                    if unreported.is_none() {
                        unreported = Some(entry.turn.as_str());
                    }
                }
            }
        }
        if unreported.is_some() {
            // A partial range still answers, but says so on every file.
            for file in &mut merged {
                file.more = true;
            }
        }
        Ok(merged)
    }

    fn position(&self, message: &str) -> Option<usize> {
        let turn = message.split_once(':').map_or(message, |(turn, _)| turn);
        self.entries.iter().position(|entry| entry.turn == turn)
    }

    fn upsert(&mut self, turn: &str, front: bool) -> &mut TurnEntry {
        if let Some(index) = self.entries.iter().position(|entry| entry.turn == turn) {
            return self.entries.get_mut(index).expect("found above");
        }
        let entry = TurnEntry {
            turn: turn.to_owned(),
            items: Vec::new(),
            stored: false,
            live: None,
        };
        if front {
            self.entries.push_front(entry);
            self.entries.front_mut().expect("just pushed")
        } else {
            self.entries.push_back(entry);
            self.entries.back_mut().expect("just pushed")
        }
    }

    fn trim(&mut self) {
        while self.entries.len() > MAX_TURNS
            || (self.entries.len() > 1 && self.patch_bytes() > MAX_PATCH_BYTES)
        {
            self.entries.pop_front();
        }
    }

    fn patch_bytes(&self) -> usize {
        self.entries.iter().map(TurnEntry::patch_bytes).sum()
    }
}

/// Merges per-file changes, keeping first-seen order.
///
/// A file reported twice keeps one row: its patches follow one another and
/// its counts add up, because the row is a patch sequence for the file, not a
/// re-derived unified diff. The latest change kind wins.
pub(crate) fn merge(into: &mut Vec<FileDiff>, files: &[FileDiff]) {
    for file in files {
        if let Some(existing) = into.iter_mut().find(|existing| existing.file == file.file) {
            if !existing.patch.is_empty() && !file.patch.is_empty() {
                existing.patch.push('\n');
            }
            existing.patch.push_str(&file.patch);
            existing.additions = existing.additions.saturating_add(file.additions);
            existing.deletions = existing.deletions.saturating_add(file.deletions);
            existing.status = file.status;
            existing.more |= file.more;
        } else {
            into.push(file.clone());
        }
    }
}

#[derive(Debug)]
struct Section {
    old: Option<String>,
    new: Option<String>,
    git: Option<String>,
    patch: String,
    additions: u64,
    deletions: u64,
}

impl Section {
    fn new(preamble: &str) -> Self {
        Self {
            old: None,
            new: None,
            git: None,
            patch: preamble.to_owned(),
            additions: 0,
            deletions: 0,
        }
    }

    fn finish(self, files: &mut Vec<FileDiff>) {
        let named = |path: &Option<String>| {
            path.clone()
                .filter(|path| !path.is_empty() && path != "/dev/null")
        };
        let Some(file) = named(&self.new).or_else(|| named(&self.old)).or(self.git) else {
            return;
        };
        let status = match (self.old.as_deref(), self.new.as_deref()) {
            (_, Some("/dev/null")) => FileStatus::Deleted,
            (Some("/dev/null"), _) => FileStatus::Added,
            (Some(_), Some(_)) => FileStatus::Modified,
            _ => FileStatus::Unknown,
        };
        files.push(FileDiff {
            file,
            patch: self.patch,
            additions: self.additions,
            deletions: self.deletions,
            status,
            more: false,
        });
    }
}

/// A header path with its prefix and any tab-separated suffix removed.
fn clean(path: &str) -> String {
    let path = path.trim();
    let path = path.split('\t').next().unwrap_or(path);
    let path = path
        .strip_prefix("a/")
        .or_else(|| path.strip_prefix("b/"))
        .unwrap_or(path);
    path.to_owned()
}

/// The new path of a `diff --git` line, when it names one.
fn git_path(line: &str) -> Option<String> {
    let rest = line.strip_prefix("diff --git ")?;
    let path = rest.split_whitespace().last()?;
    Some(clean(path))
}

/// Hunk counts from `@@ -a[,b] +c[,d] @@`, as (old, new).
fn hunk_counts(line: &str) -> Option<(u64, u64)> {
    let rest = line.strip_prefix("@@ ")?;
    let header = rest.split(" @@").next()?;
    let mut parts = header.split_whitespace();
    let old = parts.next()?.strip_prefix('-')?;
    let new = parts.next()?.strip_prefix('+')?;
    let count = |part: &str| -> Option<u64> {
        match part.split_once(',') {
            Some((_, count)) => count.parse().ok(),
            None => Some(1),
        }
    };
    Some((count(old)?, count(new)?))
}

/// Splits one unified diff into per-file changes.
///
/// Every line of a named file's section stays in its patch verbatim, including
/// lines this parser does not interpret. Text before the first file header is
/// carried into the first section; text naming no file at all yields nothing,
/// so an unattributed body never becomes a made-up file entry.
pub(crate) fn parse_unified(text: &str) -> Vec<FileDiff> {
    let mut files: Vec<FileDiff> = Vec::new();
    let mut section: Option<Section> = None;
    let mut preamble = String::new();
    let mut awaiting_new = false;
    let mut remaining = (0_u64, 0_u64);
    for line in text.split_inclusive('\n') {
        let bare = line.strip_suffix('\n').unwrap_or(line);
        let hunks_left = remaining.0 > 0 || remaining.1 > 0;
        if let Some(path) = git_path(bare) {
            if let Some(done) = section.take() {
                done.finish(&mut files);
            }
            let mut started = Section::new(&preamble);
            preamble.clear();
            started.git = Some(path);
            started.patch.push_str(line);
            section = Some(started);
            awaiting_new = false;
            remaining = (0, 0);
        } else if !hunks_left && bare.starts_with("--- ") {
            if let Some(mut done) = section.take() {
                if awaiting_new || (done.git.is_some() && done.old.is_none() && done.new.is_none())
                {
                    // The header pair of a section already opened by a
                    // `diff --git` line, or a second `---` before its
                    // `+++`: keep it in the same section.
                    done.old = Some(clean(&bare[4..]));
                    done.patch.push_str(line);
                    section = Some(done);
                    awaiting_new = true;
                    continue;
                }
                done.finish(&mut files);
            }
            let mut started = Section::new(&preamble);
            preamble.clear();
            started.old = Some(clean(&bare[4..]));
            started.patch.push_str(line);
            section = Some(started);
            awaiting_new = true;
            remaining = (0, 0);
        } else if !hunks_left && bare.starts_with("+++ ") {
            let started = section.get_or_insert_with(|| Section::new(&preamble));
            if section_is_new(started) {
                preamble.clear();
            }
            started.new = Some(clean(&bare[4..]));
            started.patch.push_str(line);
            awaiting_new = false;
        } else if bare.starts_with("@@ ") {
            if let Some(counts) = hunk_counts(bare) {
                remaining = counts;
            }
            if let Some(started) = section.as_mut() {
                started.patch.push_str(line);
            } else {
                preamble.push_str(line);
            }
        } else if let Some(started) = section.as_mut() {
            if remaining.0 > 0 || remaining.1 > 0 {
                match bare.chars().next() {
                    Some('+') => {
                        started.additions += 1;
                        remaining.1 = remaining.1.saturating_sub(1);
                    }
                    Some('-') => {
                        started.deletions += 1;
                        remaining.0 = remaining.0.saturating_sub(1);
                    }
                    Some(' ') | None => {
                        remaining.0 = remaining.0.saturating_sub(1);
                        remaining.1 = remaining.1.saturating_sub(1);
                    }
                    // " No newline at end of file" and anything else.
                    _ => {}
                }
            }
            started.patch.push_str(line);
        } else {
            preamble.push_str(line);
        }
    }
    if let Some(done) = section.take() {
        done.finish(&mut files);
    }
    files
}

fn section_is_new(section: &Section) -> bool {
    section.new.is_none() && section.old.is_none() && section.git.is_none()
}

#[cfg(test)]
mod tests {
    use super::parse_unified;
    use super::DiffRangeError;
    use super::PageOrder;
    use super::TurnDiffs;
    use harness_api::FileDiff;
    use harness_api::FileStatus;

    fn change(file: &str, patch: &str) -> FileDiff {
        FileDiff {
            file: file.to_owned(),
            patch: patch.to_owned(),
            additions: 1,
            deletions: 0,
            status: FileStatus::Modified,
            more: false,
        }
    }

    #[test]
    fn a_unified_diff_splits_into_named_files() {
        let text =
            "diff --git a/a.rs b/a.rs\n--- a/a.rs\n+++ b/a.rs\n@@ -1,2 +1,2 @@\n ctx\n-old\n+new\n";
        let files = parse_unified(text);
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].file, "a.rs");
        assert_eq!(files[0].additions, 1);
        assert_eq!(files[0].deletions, 1);
        assert_eq!(files[0].status, FileStatus::Modified);
        assert!(files[0].patch.contains(" ctx"));
    }

    #[test]
    fn a_second_file_starts_after_the_first_hunk_is_complete() {
        let text = "--- a/one\n+++ b/one\n@@ -1 +1 @@\n-old\n+new\n--- a/two\n+++ b/two\n@@ -0,0 +1 @@\n+added\n";
        let files = parse_unified(text);
        assert_eq!(files.len(), 2);
        assert_eq!(files[0].file, "one");
        assert_eq!(files[1].file, "two");
        assert_eq!(files[1].status, FileStatus::Modified);
        assert_eq!(files[1].additions, 1);
    }

    #[test]
    fn added_and_deleted_files_keep_their_kind() {
        let added = parse_unified("--- /dev/null\n+++ b/new.rs\n@@ -0,0 +1 @@\n+hi\n");
        assert_eq!(added[0].status, FileStatus::Added);
        let deleted = parse_unified("--- a/old.rs\n+++ /dev/null\n@@ -1 +0,0 @@\n-bye\n");
        assert_eq!(deleted[0].status, FileStatus::Deleted);
    }

    #[test]
    fn uninterpreted_lines_stay_in_the_patch() {
        let text =
            "--- a/a\n+++ b/a\n@@ -1 +1 @@\n-a\n+b\n\\ No newline at end of file\nbinary marker\n";
        let files = parse_unified(text);
        assert!(files[0].patch.contains("binary marker"));
        assert!(files[0].patch.contains("No newline"));
    }

    #[test]
    fn text_naming_no_file_is_not_invented() {
        assert!(parse_unified("+one").is_empty());
        assert!(parse_unified("").is_empty());
    }

    #[test]
    fn a_range_merges_its_turns_and_keeps_empty_distinct_from_missing() {
        let mut diffs = TurnDiffs::default();
        diffs.record_history("t1", Some(vec![change("a", "+a")]), PageOrder::Back);
        diffs.record_history("t2", Some(Vec::new()), PageOrder::Back);
        diffs.record_history("t3", Some(vec![change("b", "+b")]), PageOrder::Back);
        let all = diffs.range(None, None).expect("all turns");
        assert_eq!(all.len(), 2);
        let second = diffs.range(Some("t2:x"), None).expect("from t2");
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].file, "b");
        diffs.record_history("t4", None, PageOrder::Back);
        let selected = diffs.range(Some("t4:x"), None);
        assert_eq!(selected, Err(DiffRangeError::Unreported("t4".into())));
        assert!(matches!(
            diffs.range(Some("unknown:x"), None),
            Err(DiffRangeError::UnknownMessage(_))
        ));
        assert_eq!(
            diffs.range(Some("t3:x"), Some("t1:x")),
            Err(DiffRangeError::Reversed)
        );
    }

    #[test]
    fn a_live_diff_replaces_the_item_layer_and_an_empty_one_is_an_answer() {
        let mut diffs = TurnDiffs::default();
        diffs.record_history("t1", Some(vec![change("item", "+item")]), PageOrder::Back);
        diffs.record_live("t1", "--- a/live\n+++ b/live\n@@ -1 +1 @@\n-a\n+b\n");
        let files = diffs.range(None, None).expect("live");
        assert_eq!(files[0].file, "live");
        diffs.record_live("t2", "");
        let empty = diffs.range(Some("t2:x"), None).expect("empty");
        assert!(empty.is_empty());
    }

    #[test]
    fn the_retained_window_drops_the_oldest_turn() {
        let mut diffs = TurnDiffs::default();
        for index in 0..300 {
            diffs.record_history(&format!("t{index}"), Some(Vec::new()), PageOrder::Back);
        }
        assert!(diffs.range(Some("t0:x"), None).is_err());
        assert!(diffs.range(Some("t299:x"), None).is_ok());
    }
}
