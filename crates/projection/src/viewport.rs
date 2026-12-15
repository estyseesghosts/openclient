//! Renderer-independent transcript virtualization and semantic scroll state.
//!
//! The renderer measures rows; this layer decides which rows a viewport needs,
//! where the spacer before/after them goes, and which semantic item the reader
//! is anchored to. Anchors are item identities plus an offset inside that row,
//! never raw scroll positions, so prepends, expansions and session switches
//! keep the same content in view.

use std::collections::HashMap;
use std::ops::Range;

use identity::SessionKey;

use crate::TranscriptItemId;

/// Viewport dimensions and anchoring tolerances in logical pixels.
#[derive(Clone, Copy, Debug)]
pub struct ViewportConfig {
    /// Visible height of the transcript pane.
    pub viewport_height: f32,
    /// Rows rendered above and below the viewport to hide fast scroll gaps.
    pub overscan: f32,
    /// Distance from the bottom that still counts as following the tail.
    pub bottom_tolerance: f32,
}

impl Default for ViewportConfig {
    fn default() -> Self {
        Self {
            viewport_height: 600.0,
            overscan: 400.0,
            bottom_tolerance: 24.0,
        }
    }
}

/// Whether incoming content should move the viewport.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScrollMode {
    /// The reader is at the live tail.
    Following,
    /// The reader deliberately moved into history.
    Reading,
}

/// One visible item and the offset from its top to the viewport top.
#[derive(Clone, Debug, PartialEq)]
pub struct ScrollAnchor {
    /// Stable semantic item identity.
    pub item: TranscriptItemId,
    /// Pixels from the item's top edge. Non-negative.
    pub offset: f32,
}

/// A measured row supplied by the renderer.
#[derive(Clone, Debug, PartialEq)]
pub struct RowMetric {
    /// Stable semantic item identity.
    pub id: TranscriptItemId,
    /// Measured height in logical pixels.
    pub height: f32,
}

/// The rows a renderer should mount, plus the spacers around them.
#[derive(Clone, Debug, PartialEq)]
pub struct VirtualRows {
    /// Indices into the current row list.
    pub range: Range<usize>,
    /// Height reserved above the first mounted row.
    pub top_spacer: f32,
    /// Height reserved below the last mounted row.
    pub bottom_spacer: f32,
    /// Total transcript height.
    pub total_height: f32,
}

/// One session's viewport state.
#[derive(Debug)]
pub struct Viewport {
    session: SessionKey,
    config: ViewportConfig,
    rows: Vec<RowMetric>,
    starts: Vec<f32>,
    bottoms: Vec<f32>,
    total_height: f32,
    scroll_y: f32,
    mode: ScrollMode,
    anchor: Option<ScrollAnchor>,
}

impl Viewport {
    /// Creates an empty viewport for one session.
    ///
    /// Non-finite or negative config values fall back to the defaults: a
    /// NaN `bottom_tolerance` would make the at-bottom test always false
    /// and a negative one would refuse to resume following at the tail.
    #[must_use]
    pub fn new(session: SessionKey, config: ViewportConfig) -> Self {
        let sane = |value: f32, fallback: f32| {
            if value.is_finite() && value >= 0.0 {
                value
            } else {
                fallback
            }
        };
        let defaults = ViewportConfig::default();
        let config = ViewportConfig {
            viewport_height: sane(config.viewport_height, defaults.viewport_height),
            overscan: sane(config.overscan, defaults.overscan),
            bottom_tolerance: sane(config.bottom_tolerance, defaults.bottom_tolerance),
        };
        Self {
            session,
            config,
            rows: Vec::new(),
            starts: Vec::new(),
            bottoms: Vec::new(),
            total_height: 0.0,
            scroll_y: 0.0,
            mode: ScrollMode::Following,
            anchor: None,
        }
    }

    /// The owned session.
    #[must_use]
    pub const fn session(&self) -> &SessionKey {
        &self.session
    }

    /// Current mode.
    #[must_use]
    pub const fn mode(&self) -> ScrollMode {
        self.mode
    }

    /// Current semantic anchor.
    #[must_use]
    pub const fn anchor(&self) -> Option<&ScrollAnchor> {
        self.anchor.as_ref()
    }

    /// Current scroll offset.
    #[must_use]
    pub const fn scroll_y(&self) -> f32 {
        self.scroll_y
    }

    /// Total height of all measured rows.
    #[must_use]
    pub const fn total_height(&self) -> f32 {
        self.total_height
    }

    /// Current row count.
    #[must_use]
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// Whether no rows are present.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Updates the viewport height, for example after a window resize.
    pub fn set_viewport_height(&mut self, height: f32) {
        if height.is_finite() && height >= 0.0 {
            self.config.viewport_height = height;
            self.clamp_and_anchor();
        }
    }

    /// Replaces the measured rows while preserving the semantic position.
    ///
    /// In [`ScrollMode::Following`] the viewport stays at the live tail. In
    /// [`ScrollMode::Reading`] the anchor item and intra-row offset are kept;
    /// rows inserted above it, removed above it, or resized change the scroll
    /// offset rather than the reading position.
    pub fn set_rows(&mut self, rows: impl IntoIterator<Item = RowMetric>) {
        let new_rows: Vec<RowMetric> = rows
            .into_iter()
            .map(|row| RowMetric {
                id: row.id,
                height: if row.height.is_finite() {
                    row.height.max(0.0)
                } else {
                    0.0
                },
            })
            .collect();
        recompute_offsets(&mut self.starts, &mut self.bottoms, &new_rows);
        self.total_height = self.bottoms.last().copied().unwrap_or(0.0);
        self.rows = new_rows;

        if self.rows.is_empty() {
            self.scroll_y = 0.0;
            self.anchor = None;
            return;
        }

        match self.mode {
            ScrollMode::Following => {
                self.scroll_y = (self.total_height - self.config.viewport_height).max(0.0);
            }
            ScrollMode::Reading => {
                if let Some(anchor) = self.anchor.clone() {
                    if let Some(index) = self.index_of(&anchor.item) {
                        let offset = anchor.offset.min(self.rows[index].height);
                        self.scroll_y = self.starts[index] + offset;
                    }
                }
            }
        }
        self.clamp_and_anchor();
    }

    /// Records a user scroll position and derives the new mode and anchor.
    pub fn scroll_to(&mut self, scroll_y: f32) {
        if !scroll_y.is_finite() {
            return;
        }
        self.scroll_y = scroll_y.clamp(0.0, self.max_scroll());
        let at_bottom = self.max_scroll() - self.scroll_y <= self.config.bottom_tolerance;
        self.mode = if at_bottom {
            ScrollMode::Following
        } else {
            ScrollMode::Reading
        };
        self.anchor = self.anchor_at(self.scroll_y);
    }

    /// Jumps to the live tail and resumes following.
    pub fn scroll_to_bottom(&mut self) {
        self.scroll_y = self.max_scroll();
        self.mode = ScrollMode::Following;
        self.anchor = self.anchor_at(self.scroll_y);
    }

    /// Restores a previously saved semantic anchor.
    ///
    /// Returns `false` when the item is no longer present. The caller can then
    /// fall back to the tail or to another retained anchor.
    pub fn restore_anchor(&mut self, anchor: ScrollAnchor) -> bool {
        let Some(index) = self.index_of(&anchor.item) else {
            return false;
        };
        let offset = if anchor.offset.is_finite() {
            anchor.offset.clamp(0.0, self.rows[index].height)
        } else {
            0.0
        };
        self.scroll_y = (self.starts[index] + offset).clamp(0.0, self.max_scroll());
        self.mode = ScrollMode::Reading;
        self.anchor = Some(ScrollAnchor {
            item: anchor.item,
            offset,
        });
        true
    }

    /// Stores a semantic position observed by a measuring renderer.
    ///
    /// This does not change the current scroll offset; it is used to retain
    /// per-session state when the renderer owns the actual scroll container.
    pub fn remember(&mut self, mode: ScrollMode, anchor: Option<ScrollAnchor>) {
        self.mode = mode;
        self.anchor = anchor;
    }

    /// Rows and spacers the renderer should mount for the current position.
    #[must_use]
    pub fn virtual_rows(&self) -> VirtualRows {
        if self.rows.is_empty() {
            return VirtualRows {
                range: 0..0,
                top_spacer: 0.0,
                bottom_spacer: 0.0,
                total_height: 0.0,
            };
        }
        let overscan = self.config.overscan.max(0.0);
        let window_start = (self.scroll_y - overscan).max(0.0);
        let window_end = self.scroll_y + self.config.viewport_height + overscan;
        let mut start = self
            .bottoms
            .partition_point(|bottom| *bottom <= window_start);
        if start >= self.rows.len() {
            start = self.rows.len() - 1;
        }
        let mut end = self
            .starts
            .partition_point(|top| *top < window_end)
            .max(start + 1)
            .min(self.rows.len());
        if window_end <= window_start {
            end = (start + 1).min(self.rows.len());
        }
        if start > 0 && self.bottoms[start - 1] > window_start {
            start -= 1;
        }
        let top_spacer = self.starts[start];
        let bottom_spacer = (self.total_height - self.bottoms[end - 1]).max(0.0);
        VirtualRows {
            range: start..end,
            top_spacer,
            bottom_spacer,
            total_height: self.total_height,
        }
    }

    /// The semantic anchor at the current scroll offset.
    #[must_use]
    pub fn current_anchor(&self) -> Option<ScrollAnchor> {
        self.anchor.clone()
    }

    fn max_scroll(&self) -> f32 {
        (self.total_height - self.config.viewport_height).max(0.0)
    }

    fn index_of(&self, id: &TranscriptItemId) -> Option<usize> {
        self.rows.iter().position(|row| &row.id == id)
    }

    fn anchor_at(&self, scroll_y: f32) -> Option<ScrollAnchor> {
        if self.rows.is_empty() {
            return None;
        }
        let count = self.starts.partition_point(|top| *top <= scroll_y);
        let index = count.saturating_sub(1).min(self.rows.len() - 1);
        Some(ScrollAnchor {
            item: self.rows[index].id.clone(),
            offset: (scroll_y - self.starts[index]).max(0.0),
        })
    }

    fn clamp_and_anchor(&mut self) {
        self.scroll_y = self.scroll_y.clamp(0.0, self.max_scroll());
        self.anchor = self.anchor_at(self.scroll_y);
    }
}

/// Per-session viewport state.
///
/// Switching away and back restores the session's mode and anchor; the store
/// never shares a viewport between two sessions, even when their upstream IDs
/// match.
#[derive(Debug)]
pub struct ViewportStore {
    config: ViewportConfig,
    sessions: HashMap<SessionKey, Viewport>,
}

impl ViewportStore {
    /// Creates an empty store with the given defaults.
    #[must_use]
    pub fn new(config: ViewportConfig) -> Self {
        Self {
            config,
            sessions: HashMap::new(),
        }
    }

    /// Borrows the viewport for one session, creating it on first use.
    pub fn viewport(&mut self, session: &SessionKey) -> &mut Viewport {
        let config = self.config;
        self.sessions
            .entry(session.clone())
            .or_insert_with(|| Viewport::new(session.clone(), config))
    }

    /// Looks up an existing viewport without creating one.
    #[must_use]
    pub fn get(&self, session: &SessionKey) -> Option<&Viewport> {
        self.sessions.get(session)
    }

    /// Drops one session's viewport.
    pub fn remove(&mut self, session: &SessionKey) {
        self.sessions.remove(session);
    }
}

fn recompute_offsets(starts: &mut Vec<f32>, bottoms: &mut Vec<f32>, rows: &[RowMetric]) {
    starts.clear();
    bottoms.clear();
    starts.reserve(rows.len());
    bottoms.reserve(rows.len());
    let mut top = 0.0;
    for row in rows {
        starts.push(top);
        top += row.height;
        bottoms.push(top);
    }
}

#[cfg(test)]
mod tests {
    use identity::ServerId;
    use identity::SessionId;

    use super::RowMetric;
    use super::ScrollAnchor;
    use super::ScrollMode;
    use super::Viewport;
    use super::ViewportConfig;
    use super::ViewportStore;
    use crate::TranscriptItemId;

    fn session(name: &str) -> identity::SessionKey {
        identity::SessionKey::new(
            ServerId::new(),
            SessionId::try_new(name).expect("session id"),
        )
    }

    fn id(value: &str) -> TranscriptItemId {
        TranscriptItemId::from_encoded(value)
    }

    fn row(value: &str, height: f32) -> RowMetric {
        RowMetric {
            id: id(value),
            height,
        }
    }

    fn viewport(height: f32) -> Viewport {
        Viewport::new(
            session("ses_1"),
            ViewportConfig {
                viewport_height: height,
                overscan: 0.0,
                bottom_tolerance: 10.0,
            },
        )
    }

    fn rows(count: usize, height: f32) -> Vec<RowMetric> {
        (0..count)
            .map(|index| row(&format!("row-{index}"), height))
            .collect()
    }

    #[test]
    fn a_nan_or_negative_bottom_tolerance_still_resumes_following_at_the_tail() {
        for tolerance in [f32::NAN, -5.0] {
            let mut viewport = Viewport::new(
                session("ses_1"),
                ViewportConfig {
                    viewport_height: 100.0,
                    overscan: 0.0,
                    bottom_tolerance: tolerance,
                },
            );
            viewport.set_rows(rows(20, 20.0));
            viewport.scroll_to(0.0);
            assert_eq!(
                viewport.mode(),
                ScrollMode::Reading,
                "tolerance {tolerance}"
            );
            viewport.scroll_to(f32::MAX);
            assert_eq!(
                viewport.mode(),
                ScrollMode::Following,
                "tolerance {tolerance} must not strand the reader in Reading"
            );
        }
    }

    #[test]
    fn restore_anchor_clamps_a_negative_offset_to_the_row() {
        let mut viewport = viewport(100.0);
        viewport.set_rows(rows(10, 20.0));
        let restored = viewport.restore_anchor(ScrollAnchor {
            item: id("row-2"),
            offset: -30.0,
        });
        assert!(restored);
        let anchor = viewport.current_anchor().expect("anchor");
        assert_eq!(anchor.offset, 0.0);
        assert_eq!(anchor.item, id("row-2"));
    }

    #[test]
    fn following_keeps_the_tail_visible_while_text_streams() {
        let mut viewport = viewport(100.0);
        viewport.set_rows(rows(10, 20.0));
        assert_eq!(viewport.mode(), ScrollMode::Following);
        assert_eq!(viewport.scroll_y(), 100.0);

        viewport.set_rows(rows(12, 20.0));
        assert_eq!(viewport.scroll_y(), 140.0);
        assert_eq!(
            viewport.virtual_rows().range.end,
            12,
            "the new tail rows are mounted"
        );
    }

    #[test]
    fn reading_history_is_not_moved_by_appends() {
        let mut viewport = viewport(100.0);
        viewport.set_rows(rows(20, 20.0));
        viewport.scroll_to(80.0);
        let anchor = viewport.current_anchor().expect("anchor");
        assert_eq!(anchor.item, id("row-4"));
        assert_eq!(anchor.offset, 0.0);

        viewport.set_rows(rows(24, 20.0));
        let after = viewport.current_anchor().expect("anchor");
        assert_eq!(after, anchor);
        assert_eq!(viewport.scroll_y(), 80.0);
        assert_eq!(viewport.mode(), ScrollMode::Reading);
    }

    #[test]
    fn a_reader_is_held_across_every_incoming_row_family() {
        let mut viewport = viewport(100.0);
        viewport.set_rows(rows(40, 20.0));
        viewport.scroll_to(300.0);
        let anchor = viewport.current_anchor().expect("anchor");

        // Assistant delta: the last row grows while the reader is away.
        let mut streaming = rows(40, 20.0);
        streaming[39].height = 60.0;
        viewport.set_rows(streaming);
        assert_eq!(viewport.current_anchor(), Some(anchor.clone()));
        assert_eq!(viewport.mode(), ScrollMode::Reading);

        // Shell activity, user delivery and queue changes each append a row.
        for count in [41_usize, 42, 43, 44] {
            let mut next = rows(count, 20.0);
            next[count - 1].height = 60.0;
            viewport.set_rows(next);
            assert_eq!(
                viewport.current_anchor(),
                Some(anchor.clone()),
                "{count} rows must not move the reading anchor"
            );
            assert_eq!(viewport.scroll_y(), 300.0);
        }

        // Manually reaching the bottom resumes following.
        viewport.scroll_to_bottom();
        assert_eq!(viewport.mode(), ScrollMode::Following);
    }

    #[test]
    fn prepending_older_messages_keeps_the_anchor_in_place() {
        let mut viewport = viewport(100.0);
        viewport.set_rows(rows(10, 20.0));
        viewport.scroll_to(40.0);
        let anchor = viewport.current_anchor().expect("anchor");
        assert_eq!(anchor.item, id("row-2"));

        let mut prepended = vec![row("older-1", 20.0), row("older-2", 20.0)];
        prepended.extend(rows(10, 20.0));
        viewport.set_rows(prepended);

        assert_eq!(viewport.scroll_y(), 80.0);
        assert_eq!(viewport.current_anchor(), Some(anchor));
    }

    #[test]
    fn expansion_above_the_anchor_shifts_the_offset_not_the_content() {
        let mut viewport = viewport(100.0);
        viewport.set_rows(rows(10, 20.0));
        viewport.scroll_to(60.0);
        let anchor = viewport.current_anchor().expect("anchor");
        assert_eq!(anchor.item, id("row-3"));

        let mut expanded = rows(10, 20.0);
        expanded[1].height = 120.0;
        viewport.set_rows(expanded);

        assert_eq!(viewport.current_anchor(), Some(anchor));
        assert_eq!(viewport.scroll_y(), 160.0);
    }

    #[test]
    fn expanding_the_anchor_row_keeps_its_top_edge() {
        let mut viewport = viewport(100.0);
        viewport.set_rows(rows(10, 20.0));
        viewport.scroll_to(60.0);
        let anchor = viewport.current_anchor().expect("anchor");
        assert_eq!(anchor.item, id("row-3"));

        let mut expanded = rows(10, 20.0);
        expanded[3].height = 140.0;
        viewport.set_rows(expanded);

        assert_eq!(viewport.scroll_y(), 60.0);
        assert_eq!(viewport.current_anchor(), Some(anchor));
    }

    #[test]
    fn opening_several_inline_rows_above_the_anchor_keeps_the_top_text() {
        let mut viewport = viewport(100.0);
        viewport.set_rows(rows(12, 20.0));
        viewport.scroll_to(100.0);
        let anchor = viewport.current_anchor().expect("anchor");
        assert_eq!(anchor.item, id("row-5"));

        // Two tool rows above the reader's position open their bodies.
        let mut opened = rows(12, 20.0);
        opened[1].height = 220.0;
        opened[3].height = 180.0;
        viewport.set_rows(opened);

        assert_eq!(viewport.current_anchor(), Some(anchor));
        assert_eq!(viewport.scroll_y(), 460.0);
    }

    #[test]
    fn removing_the_anchor_falls_back_to_the_same_location() {
        let mut viewport = viewport(100.0);
        viewport.set_rows(rows(10, 20.0));
        viewport.scroll_to(60.0);
        assert_eq!(
            viewport.current_anchor().map(|anchor| anchor.item),
            Some(id("row-3"))
        );

        let mut remaining = rows(10, 20.0);
        remaining.remove(3);
        viewport.set_rows(remaining);

        assert!(viewport.anchor().is_some());
        assert!(viewport.scroll_y() <= viewport.total_height() - 100.0);
    }

    #[test]
    fn virtualization_mounts_only_the_window_plus_overscan() {
        let mut viewport = Viewport::new(
            session("ses_1"),
            ViewportConfig {
                viewport_height: 100.0,
                overscan: 40.0,
                bottom_tolerance: 10.0,
            },
        );
        viewport.set_rows(rows(1_000, 20.0));
        viewport.scroll_to(4_000.0);

        let window = viewport.virtual_rows();
        assert!(window.range.end - window.range.start <= 9);
        assert!(window.range.start <= 198 && window.range.end >= 199);
        assert!((window.top_spacer - 3_960.0).abs() < 0.01);
        assert!(
            (window.top_spacer
                + 20.0 * (window.range.end - window.range.start) as f32
                + window.bottom_spacer
                - viewport.total_height())
            .abs()
                < 0.01
        );
    }

    #[test]
    fn reaching_the_bottom_returns_to_following() {
        let mut viewport = viewport(100.0);
        viewport.set_rows(rows(20, 20.0));
        viewport.scroll_to(0.0);
        assert_eq!(viewport.mode(), ScrollMode::Reading);

        viewport.scroll_to(300.0);
        assert_eq!(viewport.mode(), ScrollMode::Following);
    }

    #[test]
    fn per_session_viewports_keep_independent_anchors() {
        let first = session("ses_a");
        let second = session("ses_b");
        let mut store = ViewportStore::new(ViewportConfig {
            viewport_height: 100.0,
            overscan: 0.0,
            bottom_tolerance: 10.0,
        });
        store.viewport(&first).set_rows(rows(20, 20.0));
        store.viewport(&first).scroll_to(40.0);
        store.viewport(&second).set_rows(rows(5, 20.0));
        store.viewport(&second).scroll_to(0.0);

        let first_anchor = store.get(&first).and_then(Viewport::current_anchor);
        let second_anchor = store.get(&second).and_then(Viewport::current_anchor);
        assert_eq!(
            first_anchor.as_ref().map(|anchor| &anchor.item),
            Some(&id("row-2"))
        );
        assert_eq!(
            second_anchor.as_ref().map(|anchor| &anchor.item),
            Some(&id("row-0"))
        );

        assert!(store.viewport(&first).restore_anchor(ScrollAnchor {
            item: id("row-2"),
            offset: 0.0
        }));
        assert_eq!(store.get(&first).expect("first viewport").scroll_y(), 40.0);
        assert_eq!(store.get(&second).expect("second viewport").scroll_y(), 0.0);
    }

    #[test]
    fn resizing_preserves_the_anchor_without_changing_content() {
        let mut viewport = viewport(100.0);
        viewport.set_rows(rows(20, 20.0));
        viewport.scroll_to(40.0);
        let anchor = viewport.current_anchor();

        viewport.set_viewport_height(300.0);

        assert_eq!(viewport.current_anchor(), anchor);
        assert_eq!(viewport.scroll_y(), 40.0);
    }

    #[test]
    fn ten_thousand_rows_keep_the_anchor_and_a_bounded_virtual_window() {
        let mut viewport = Viewport::new(
            session("ses_big"),
            ViewportConfig {
                viewport_height: 600.0,
                overscan: 200.0,
                bottom_tolerance: 24.0,
            },
        );
        viewport.set_rows(rows(10_000, 24.0));
        viewport.scroll_to(120_000.0);
        let anchor = viewport
            .current_anchor()
            .expect("an anchor in a long session");

        // A streamed tail row and an older-page prepend arrive together.
        let mut changed = vec![row("older-0", 24.0)];
        changed.extend(rows(10_000, 24.0));
        changed.push(row("tail-new", 24.0));
        viewport.set_rows(changed);

        assert_eq!(viewport.current_anchor(), Some(anchor));
        assert_eq!(viewport.mode(), ScrollMode::Reading);
        let window = viewport.virtual_rows();
        assert!(
            window.range.end - window.range.start <= 50,
            "only the visible window plus overscan is mounted"
        );
    }

    #[test]
    fn font_metric_change_keeps_the_logical_anchor() {
        let mut viewport = viewport(100.0);
        viewport.set_rows(rows(20, 20.0));
        viewport.scroll_to(60.0);
        let anchor = viewport
            .current_anchor()
            .expect("an anchor before the font change");

        // A renderer remeasures every row after a font or theme metric change.
        viewport.set_rows(rows(20, 25.0));

        assert_eq!(viewport.current_anchor(), Some(anchor));
        assert_eq!(viewport.scroll_y(), 75.0);
        assert_eq!(viewport.mode(), ScrollMode::Reading);
    }

    #[test]
    fn keyboard_inset_shrinking_the_transcript_keeps_the_anchor() {
        let mut viewport = viewport(400.0);
        viewport.set_rows(rows(40, 20.0));
        viewport.scroll_to(200.0);
        let anchor = viewport.current_anchor();

        // Opening the IME shrinks the visible pane; closing restores it.
        viewport.set_viewport_height(160.0);
        assert_eq!(viewport.current_anchor(), anchor);
        viewport.set_viewport_height(400.0);
        assert_eq!(viewport.current_anchor(), anchor);
    }
}
