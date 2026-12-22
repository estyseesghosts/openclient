//! Portable transcript presentation state.
//!
//! The canonical projector stays the source of truth for messages, tool
//! boundaries and identity. This module builds the *rows a reader sees*:
//! ordinary content, compact routine summaries (with their change entries),
//! running work and shells. Presentation rows own stable identities derived from their first
//! canonical source, so growing a group refreshes one row instead of replacing
//! the list.
//!
//! Rows, their content revisions, expansion and inspector state change on
//! their own schedule. This module owns them and returns a semantic
//! [`ListPlan`]; a renderer translates that plan into its own list operations
//! and keeps only the framework list state and scroll offsets that need a real
//! viewport.

use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt;

use identity::SessionKey;
use projection::DiffPreview;
use projection::ExpansionSet;
use projection::ItemKind;
use projection::ItemStatus;
use projection::ToolCategory;
use projection::ToolChild;
use projection::TranscriptItem;
use projection::TranscriptItemId;
use runtime::ActiveConversation;
use runtime::ShellOutputView;

/// Full text loaded for one selected tool or shell row.
#[derive(Clone, Debug)]
pub struct InspectedItem {
    /// Row identity this text belongs to.
    pub id: TranscriptItemId,
    /// Unbounded canonical text.
    pub text: String,
}

/// Selection and lazy inspection for the transcript inspector.
#[derive(Debug, Default)]
pub struct InspectorState {
    selected: Option<TranscriptItemId>,
    item: Option<InspectedItem>,
    generation: u64,
    error: Option<String>,
}

impl InspectorState {
    /// Selects a row and starts a new inspection generation.
    ///
    /// Returns the generation a completion must carry to be applied.
    pub fn select(&mut self, id: TranscriptItemId) -> u64 {
        self.generation = self.generation.wrapping_add(1);
        self.selected = Some(id);
        self.item = None;
        self.error = None;
        self.generation
    }

    /// Clears the selection and invalidates in-flight completions.
    pub fn clear(&mut self) {
        self.generation = self.generation.wrapping_add(1);
        self.selected = None;
        self.item = None;
        self.error = None;
    }

    /// Whether a completion still belongs to the current selection.
    #[must_use]
    pub fn is_current(&self, requested: &TranscriptItemId, generation: u64) -> bool {
        generation == self.generation && self.selected.as_ref() == Some(requested)
    }

    /// Stores loaded text for the current selection.
    ///
    /// A completion carrying a stale generation (or a different row) is
    /// ignored, so a late load cannot overwrite a newer selection.
    pub fn complete(&mut self, id: TranscriptItemId, generation: u64, text: String) {
        if !self.is_current(&id, generation) {
            return;
        }
        self.item = Some(InspectedItem { id, text });
        self.error = None;
    }

    /// Records why the selected row could not be loaded.
    ///
    /// A failure carrying a stale generation is ignored for the same reason
    /// as a stale completion.
    pub fn fail(&mut self, generation: u64, reason: String) {
        if generation != self.generation || self.selected.is_none() {
            return;
        }
        self.item = None;
        self.error = Some(reason);
    }

    /// Selected row, if any.
    #[must_use]
    pub fn selected(&self) -> Option<&TranscriptItemId> {
        self.selected.as_ref()
    }

    /// Loaded text for one row, if it is the selected one.
    #[must_use]
    pub fn text_for(&self, id: &TranscriptItemId) -> Option<&str> {
        self.item
            .as_ref()
            .filter(|item| &item.id == id)
            .map(|item| item.text.as_str())
    }

    /// Last inspection error, if any.
    #[must_use]
    pub fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }
}

/// How the GPUI list must be updated to match the semantic rows.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ListPlan {
    /// Nothing changed.
    None,
    /// The session changed or rows were rearranged: reset to this length.
    Reset {
        /// Number of rows to mount.
        len: usize,
        /// Whether the previous session's reading anchor should be restored.
        restore: bool,
    },
    /// Rows were appended at the end and no existing row changed.
    Append {
        /// Number of new rows.
        count: usize,
    },
    /// Older rows were prepended at the start and no existing row changed.
    Prepend {
        /// Number of new rows.
        count: usize,
    },
    /// Existing rows changed content and must be remeasured.
    Refresh {
        /// Row indices to splice one-for-one.
        rows: Vec<usize>,
    },
    /// Rows moved at either edge *and* existing rows changed. The list can
    /// still splice instead of rebuilding everything.
    Splice {
        /// Rows added at the start.
        prepend: usize,
        /// Rows added at the end.
        append: usize,
        /// Changed row indices in the new list.
        refresh: Vec<usize>,
    },
    /// Replace a bounded range and remeasure retained rows whose content changed.
    Replace {
        /// First index of the old range.
        start: usize,
        /// Number of old rows removed.
        removed: usize,
        /// Number of new rows inserted.
        inserted: usize,
        /// Changed retained row indices in the new list.
        refresh: Vec<usize>,
    },
}

/// What one presentation row represents.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum PresentationKind {
    /// One canonical message or marker.
    Content,
    /// Compact summary of routine successful activity, carrying any
    /// edit entries in its burst.
    Routine,
    /// One separately visible activity call (delegation, failure, running).
    Activity,
    /// One server-owned shell message.
    Shell,
}

impl PresentationKind {
    const fn label(self) -> &'static str {
        match self {
            Self::Content => "content",
            Self::Routine => "routine",
            Self::Activity => "activity",
            Self::Shell => "shell",
        }
    }
}

/// Stable presentation-row identity.
///
/// It is derived from the presentation kind and the first canonical item the
/// row represents. Vector position, timestamps and the last child are never
/// part of the identity.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PresentationId(String);

impl PresentationId {
    fn new(kind: PresentationKind, first: &TranscriptItemId) -> Self {
        Self(format!("{}:{}", kind.label(), first.as_str()))
    }
}

impl fmt::Display for PresentationId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// One edit inside a change row.
#[derive(Clone, Debug)]
pub struct ChangeEntry {
    /// Identity of this change: the call identity plus the file position, so
    /// every file of a multi-file call has its own entry.
    pub id: TranscriptItemId,
    /// Canonical child call that made this change.
    pub child: TranscriptItemId,
    /// Position of this file in the call's report, from zero.
    pub file: usize,
    /// Normalized path, when the edit exposed one.
    pub path: Option<String>,
    /// Safe per-edit `+N −M` counts, when a patch was recoverable.
    pub counts: Option<String>,
    /// Bounded unified diff for this edit.
    pub diff: Option<DiffPreview>,
}

/// One running child inside the activity box. It never becomes a second
/// top-level row: its label is part of the box's content revision only.
#[derive(Clone, Debug)]
pub struct RunningActivity {
    pub id: TranscriptItemId,
    pub category: ToolCategory,
    pub label: String,
}

/// One failed child inside the activity box. Failure is a first-class visible
/// state, not a category summary that can hide behind a successful edit.
#[derive(Clone, Debug)]
pub struct ActivityFailure {
    pub id: TranscriptItemId,
    pub category: ToolCategory,
    pub label: String,
    /// Bounded last useful line from the failure body, when one exists.
    pub detail: String,
}

/// The bounded scannable state inside one activity box.
///
/// Each vector is already bounded at projection time; `*_count` preserves the
/// true total so the renderer can show `+N` without inventing names.
#[derive(Clone, Debug, Default)]
pub struct ActivityBurst {
    /// Useful basenames from successful file-touching work.
    pub files: Vec<String>,
    pub file_count: usize,
    /// One or two bounded command descriptions.
    pub commands: Vec<String>,
    pub command_count: usize,
    /// Successful edits with their bounded diff previews.
    pub changes: Vec<ChangeEntry>,
    /// Live routine work, kept inside this box.
    pub running: Vec<RunningActivity>,
    /// Failed work, explicit and adjacent to the settled summaries.
    pub failures: Vec<ActivityFailure>,
}

/// Names shown at once in a compact live/failure line. The count still shows
/// the true total.
const ACTIVITY_VISIBLE_NAMES: usize = 3;

/// One row the desktop transcript can render.
#[derive(Clone, Debug)]
pub struct PresentationRow {
    /// Stable identity for the list and expansion state.
    pub id: PresentationId,
    /// What this row represents.
    pub kind: PresentationKind,
    /// Content fingerprint over everything this row displays.
    pub content_rev: u64,
    /// Canonical items and children this row represents.
    pub sources: Vec<TranscriptItemId>,
    /// Canonical item for content, shell and legacy activity rows.
    pub item: Option<TranscriptItemId>,
    /// Summary or label shown in the collapsed header.
    pub heading: String,
    /// Aggregate status.
    pub status: ItemStatus,
    /// Tool children for a routine or single activity row.
    pub children: Vec<ToolChild>,
    /// Edit entries for a change row.
    pub changes: Vec<ChangeEntry>,
    /// Compact activity-burst categories, present only on `Routine` rows.
    pub burst: Option<ActivityBurst>,
    /// Safe group totals, only when every edit is unique and has a patch.
    pub totals: Option<(usize, usize)>,
    /// Newest complete lines for a running shell (at most three).
    pub shell_tail: Vec<String>,
    /// Whether a running shell has no output yet.
    pub shell_waiting: bool,
    /// Whether the retained shell output is truncated.
    pub shell_truncated: bool,
}

impl PresentationRow {
    /// Whether the row is the compact activity family.
    #[must_use]
    pub fn is_activity(&self) -> bool {
        matches!(
            self.kind,
            PresentationKind::Routine | PresentationKind::Activity | PresentationKind::Shell
        )
    }

    /// First canonical source used as the stable reading anchor.
    #[must_use]
    pub fn first_source(&self) -> Option<&TranscriptItemId> {
        self.sources.first()
    }
}

/// One painted unit of a routine row's calls, in order.
///
/// Ranges index the row's `children`, so a group or tree is described without
/// copying its calls. The row builder decides every boundary here; a painter
/// only walks the nodes it is given.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RowNode {
    /// One call painted on its own row.
    Call(usize),
    /// Consecutive routine calls folded under one summary.
    Group(std::ops::Range<usize>),
    /// Consecutive delegate launches painted as one agent tree.
    Agents(std::ops::Range<usize>),
    /// Consecutive edits painted as one tree, a branch for each changed file.
    Edits(std::ops::Range<usize>),
}

impl PresentationRow {
    /// The painted units of this row's calls. Compact folds routine runs and
    /// delegate trees; Detailed paints every call on its own.
    #[must_use]
    pub fn nodes(&self, detailed: bool) -> Vec<RowNode> {
        row_nodes(&self.children, call_detail(detailed))
    }
}

/// How a row's tool calls are painted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallDetail {
    /// Routine runs fold into groups and delegate launches into trees.
    Grouped,
    /// Every call is painted on its own.
    Itemized,
}

/// Maps the boolean detail flag used by the internal helpers onto [`CallDetail`].
const fn call_detail(detailed: bool) -> CallDetail {
    if detailed {
        CallDetail::Itemized
    } else {
        CallDetail::Grouped
    }
}

/// The one grouping rule for a row's calls. Compact folds each run of
/// foldable routine calls (a run breaks where the edit flag flips, and a
/// failed call or a delegate is never folded) and gathers each run of
/// delegate launches into one tree.
/// Groups one routine row's calls into the nodes a painter walks.
#[must_use]
pub fn row_nodes(children: &[ToolChild], detail: CallDetail) -> Vec<RowNode> {
    if detail == CallDetail::Itemized {
        return (0..children.len()).map(RowNode::Call).collect();
    }
    let runs = folded_runs(children);
    let mut nodes = Vec::new();
    let mut run = 0usize;
    let mut index = 0usize;
    while index < children.len() {
        if let Some(folded) = runs.get(run).filter(|folded| folded.start == index) {
            nodes.push(RowNode::Group(folded.clone()));
            index = folded.end;
            run += 1;
            continue;
        }
        if is_delegate_launch(&children[index]) {
            let start = index;
            while index < children.len() && is_delegate_launch(&children[index]) {
                index += 1;
            }
            if index - start == 1 {
                nodes.push(RowNode::Call(start));
            } else {
                nodes.push(RowNode::Agents(start..index));
            }
            continue;
        }
        let start = index;
        while index < children.len() && is_shown_edit(&children[index]) {
            index += 1;
        }
        if index - start > 1 {
            nodes.push(RowNode::Edits(start..index));
            continue;
        }
        nodes.push(RowNode::Call(start));
        index = start + 1;
    }
    nodes
}

/// Every run of neighbouring foldable calls, in order.
fn folded_runs(children: &[ToolChild]) -> Vec<std::ops::Range<usize>> {
    let mut runs = Vec::new();
    let mut index = 0usize;
    while index < children.len() {
        let start = index;
        while index < children.len() && is_foldable_call(&children[index]) {
            index += 1;
        }
        if index > start {
            runs.push(start..index);
        } else {
            index += 1;
        }
    }
    runs
}

/// Whether a call shares the run's one entry. Shell commands, reads and
/// searches do: the entry names the current call while the agent works and
/// sums the run up afterwards. An edit keeps its own row for its diff, and a
/// failure and a delegation keep theirs.
fn is_foldable_call(child: &ToolChild) -> bool {
    child.status != ItemStatus::Failed
        && !is_delegate_launch(child)
        && ToolCategory::from(child.kind) != ToolCategory::Edit
}

/// Whether a call is an edit that did not fail. A failure keeps its own row.
fn is_shown_edit(child: &ToolChild) -> bool {
    child.status != ItemStatus::Failed
        && !is_delegate_launch(child)
        && ToolCategory::from(child.kind) == ToolCategory::Edit
}

fn is_delegate_launch(child: &ToolChild) -> bool {
    ToolCategory::from(child.kind) == ToolCategory::Delegate
        || child.name.eq_ignore_ascii_case("delegate")
}

/// Rows, expansion and inspector state for the open conversation.
#[derive(Debug)]
pub struct TranscriptState {
    session: Option<SessionKey>,
    rows: Vec<std::sync::Arc<PresentationRow>>,
    ids: Vec<PresentationId>,
    revs: Vec<u64>,
    expanded: ExpansionSet,
    /// Rows the reader explicitly closed.
    collapsed: HashSet<TranscriptItemId>,
    /// Running shell rows that default to open.
    auto_expanded: HashSet<TranscriptItemId>,
    inspector: InspectorState,
    /// Canonical identities present in the retained rows.
    ///
    /// Updated with the retained prefix rather than rebuilt from every item on
    /// a tail delta, so expansion retention stays proportional to changed rows.
    sources: HashSet<TranscriptItemId>,
    /// Canonical identity/revision of the last applied conversation.
    ///
    /// A streamed delta normally changes only the tail, so the stable prefix of
    /// presentation rows can be retained instead of rebuilding the whole
    /// transcript. `content_rev` already fingerprints every child and status
    /// the row builder observes, so it is the cache key directly. This is
    /// derived state and is cleared with the session.
    item_cache: Vec<(TranscriptItemId, u64)>,
    /// Presentation mode used to build the cached rows.
    detailed_cache: bool,
    /// Shell items by server shell id, so a live output delta only looks at
    /// the shells whose view changed instead of walking every row and item.
    /// Each entry records where the item sits and the signature last rendered
    /// into its row.
    shell_index: HashMap<String, Vec<ShellEntry>>,
    /// Reverse lookup from a shell item's identity to its shell id, so an
    /// incremental cut removes the replaced suffix without scanning the index.
    shell_keys: HashMap<TranscriptItemId, String>,
    /// Shell items whose live view was rendered in the last apply. A view
    /// that disappears is noticed by checking only these, not every item.
    watched_shells: HashSet<TranscriptItemId>,
    /// Latest background-result outcome per child session. Kept with the
    /// retained prefix so a tail delta does not rescan every canonical item.
    background_outcomes: HashMap<String, ItemStatus>,
    /// Per-item background notice entry, parallel to `item_cache`.
    background_items: Vec<Option<(String, ItemStatus)>>,
    /// Each session's background notices in transcript order, so replacing a
    /// suffix can restore the outcome reported by an earlier retained notice.
    background_history: HashMap<String, Vec<(usize, ItemStatus)>>,
    /// Presentation rows built by the most recent apply, for work accounting.
    last_rebuilt_rows: usize,
}

/// One shell-bearing canonical item, its position, and the live signature
/// last rendered into its presentation row.
#[derive(Clone, Debug)]
struct ShellEntry {
    id: TranscriptItemId,
    session: SessionKey,
    row: usize,
    item: usize,
    signature: Option<ShellSignature>,
}

/// Cheap signature of everything the row builder observes about an item.
///
/// `content_rev` is an FNV fingerprint of the item's prose, tool children,
/// status and model, so it already catches real child changes. The remaining
/// fields are folded in directly without walking every child, because a row's
/// layout also depends on its kind, status, shell id and child count.
fn item_signature(item: &TranscriptItem) -> u64 {
    use std::hash::Hash;
    use std::hash::Hasher;

    fn status_code(status: ItemStatus) -> u8 {
        match status {
            ItemStatus::None => 0,
            ItemStatus::Running => 1,
            ItemStatus::Completed => 2,
            ItemStatus::Failed => 3,
            ItemStatus::Marker => 4,
            ItemStatus::TimedOut => 5,
            ItemStatus::Unknown => 6,
        }
    }

    let mut hash = std::collections::hash_map::DefaultHasher::new();
    item.content_rev.hash(&mut hash);
    item.kind.hash(&mut hash);
    status_code(item.status).hash(&mut hash);
    item.shell_id.hash(&mut hash);
    item.children.len().hash(&mut hash);
    // Child status changes affect grouping without always moving a fixture's
    // content revision. Fold only the numeric status, never child strings.
    let mut child_statuses = 0_u64;
    for child in &item.children {
        child_statuses = child_statuses
            .wrapping_mul(31)
            .wrapping_add(u64::from(status_code(child.status)));
    }
    child_statuses.hash(&mut hash);
    hash.finish()
}

/// What a shell row last rendered from its live view: shell identity,
/// cursor, size and truncation. The tail text itself is never compared;
/// cursor and size already change when output advances.
type ShellSignature = (String, u64, u64, bool);

fn shell_signature(
    item: &TranscriptItem,
    shell_outputs: &[ShellOutputView],
) -> Option<ShellSignature> {
    let shell_id = item.shell_id.as_ref()?;
    let view = shell_outputs
        .iter()
        .find(|view| view.session == item.session && &view.shell_id == shell_id)?;
    Some((shell_id.clone(), view.cursor, view.size, view.truncated))
}

/// Indexes the shell rows of one row slice that belong to the canonical items
/// starting at `item_start`. `row_start` is the first row's global index.
fn shell_entries_for(
    active: &ActiveConversation,
    rows: &[std::sync::Arc<PresentationRow>],
    shell_outputs: &[ShellOutputView],
    item_start: usize,
    row_start: usize,
) -> Vec<(String, ShellEntry)> {
    let mut shell_items: HashMap<&TranscriptItemId, (usize, &TranscriptItem)> = HashMap::new();
    for (index, item) in active.items.iter().enumerate().skip(item_start) {
        if item.kind == ItemKind::Shell && item.shell_id.is_some() {
            shell_items.insert(&item.id, (index, item));
        }
    }
    let mut entries = Vec::new();
    for (offset, row) in rows.iter().enumerate() {
        if row.kind != PresentationKind::Shell {
            continue;
        }
        let Some(item_id) = row.item.as_ref() else {
            continue;
        };
        let Some((item_index, item)) = shell_items.get(item_id) else {
            continue;
        };
        let Some(shell_id) = item.shell_id.clone() else {
            continue;
        };
        let signature = shell_signature(item, shell_outputs);
        entries.push((
            shell_id,
            ShellEntry {
                id: item.id.clone(),
                session: item.session.clone(),
                row: row_start + offset,
                item: *item_index,
                signature,
            },
        ));
    }
    entries
}

/// A retained row prefix plus the canonical index where rebuilding resumes.
#[derive(Clone, Copy)]
struct IncrementalCut {
    row: usize,
    item: usize,
}

impl Default for TranscriptState {
    fn default() -> Self {
        Self::new()
    }
}

impl TranscriptState {
    /// Creates empty transcript presentation state.
    #[must_use]
    pub fn new() -> Self {
        Self {
            session: None,
            rows: Vec::new(),
            ids: Vec::new(),
            revs: Vec::new(),
            expanded: ExpansionSet::new(),
            collapsed: HashSet::new(),
            auto_expanded: HashSet::new(),
            inspector: InspectorState::default(),
            sources: HashSet::new(),
            item_cache: Vec::new(),
            detailed_cache: false,
            shell_index: HashMap::new(),
            shell_keys: HashMap::new(),
            watched_shells: HashSet::new(),
            background_outcomes: HashMap::new(),
            background_items: Vec::new(),
            background_history: HashMap::new(),
            last_rebuilt_rows: 0,
        }
    }

    /// Shell rows still running in the applied conversation.
    ///
    /// Maintained with the rows each apply replaces, so reading it does not
    /// scan the transcript. These are exactly the rows opened automatically.
    #[must_use]
    pub fn running_shells(&self) -> usize {
        self.auto_expanded.len()
    }

    /// Owning session of the current rows.
    #[must_use]
    pub fn session(&self) -> Option<&SessionKey> {
        self.session.as_ref()
    }

    /// Current row identities in transcript order.
    #[must_use]
    pub fn ids(&self) -> &[PresentationId] {
        &self.ids
    }

    /// One presentation row by list index.
    #[must_use]
    pub fn row(&self, index: usize) -> Option<&std::sync::Arc<PresentationRow>> {
        self.rows.get(index)
    }

    /// Canonical source for a row, used as the viewport anchor.
    #[must_use]
    pub fn canonical_for_row(&self, index: usize) -> Option<TranscriptItemId> {
        self.rows
            .get(index)
            .and_then(|row| row.first_source().cloned())
    }

    /// Whether a canonical row or child is currently presented.
    #[must_use]
    pub fn is_expanded(&self, id: &TranscriptItemId) -> bool {
        if self.collapsed.contains(id) {
            return false;
        }
        self.expanded.contains(id) || self.auto_expanded.contains(id)
    }

    /// Inspector state.
    #[must_use]
    pub fn inspector(&self) -> &InspectorState {
        &self.inspector
    }

    /// Mutable inspector state.
    pub fn inspector_mut(&mut self) -> &mut InspectorState {
        &mut self.inspector
    }

    /// Toggles one canonical row and returns its presentation index when it is
    /// still present.
    #[cfg(test)]
    pub fn toggle(&mut self, id: &TranscriptItemId) -> Option<usize> {
        let index = self.row_index_for(id)?;
        self.toggle_expanded(id);
        Some(index)
    }

    /// Toggles a row or a tool child nested inside a folded row.
    ///
    /// The explicit choice is remembered separately from the running default,
    /// so a manual collapse survives the next output poll.
    pub fn toggle_expanded(&mut self, id: &TranscriptItemId) {
        if self.is_expanded(id) {
            self.expanded.remove(id);
            self.auto_expanded.remove(id);
            self.collapsed.insert(id.clone());
        } else {
            self.collapsed.remove(id);
            self.expanded.toggle(id);
            if !self.expanded.contains(id) {
                self.collapsed.insert(id.clone());
            }
        }
    }

    /// Presentation rows built by the most recent [`Self::apply`].
    ///
    /// Unlike `ids().len()`, this reports the work actually performed: a
    /// tail-only streamed delta retains the stable prefix.
    #[must_use]
    pub fn rows_rebuilt_last(&self) -> usize {
        self.last_rebuilt_rows
    }

    /// Row that owns `id`, including a child nested inside a folded row.
    #[must_use]
    pub fn row_index_for(&self, id: &TranscriptItemId) -> Option<usize> {
        self.rows.iter().position(|row| {
            row.item.as_ref() == Some(id) || row.sources.iter().any(|item| item == id)
        })
    }

    /// The three presentation products are deliberately different, not three
    /// densities of one list:
    ///
    /// - **Compact** answers "what happened?" It groups routine successful
    ///   work into one scannable activity burst between prose boundaries,
    ///   names important paths and commands, and always separates failures,
    ///   running work and delegation. Reasoning and system scaffolding are
    ///   absent; they never split an investigation.
    /// - **Detailed** answers "how did it happen?" It is a chronological work
    ///   log with one stable row per canonical tool child and bounded evidence
    ///   inline. It is never a raw protocol dump and never reuses Compact's
    ///   category groups.
    /// - **Inspector** answers "what exactly is this?" It keeps full retained
    ///   output, subagent and shell state, and session/model/context details
    ///   separate from the visible transcript. Its state is independently
    ///   generation-guarded in `InspectorState`.
    ///
    /// Switching modes changes the presentation row set, not the canonical
    /// conversation. `ListPlan` reconciliation stays the authority; every
    /// grouped row carries all canonical sources it represents so search and
    /// context targets survive the switch.
    ///
    /// Reconciles presentation rows with the published conversation.
    ///
    /// A session change clears expansion and the inspector, because the rows
    /// belong to another conversation. A same-session update preserves both.
    pub fn apply(
        &mut self,
        active: Option<&ActiveConversation>,
        detail: CallDetail,
        shell_outputs: &[ShellOutputView],
    ) -> ListPlan {
        let detailed = detail == CallDetail::Itemized;
        let Some(active) = active else {
            self.session = None;
            self.rows.clear();
            self.ids.clear();
            self.revs.clear();
            self.expanded.clear();
            self.collapsed.clear();
            self.auto_expanded.clear();
            self.inspector.clear();
            self.sources.clear();
            self.item_cache.clear();
            self.detailed_cache = detailed;
            self.shell_index.clear();
            self.shell_keys.clear();
            self.watched_shells.clear();
            self.background_outcomes.clear();
            self.background_items.clear();
            self.background_history.clear();
            self.last_rebuilt_rows = 0;
            return ListPlan::Reset {
                len: 0,
                restore: false,
            };
        };
        let cut = if self.session.as_ref() == Some(&active.key) && self.detailed_cache == detailed {
            self.incremental_cut(active).map(|mut cut| {
                // Widen the cut to the earliest shell row whose live
                // signature changed, so only that shell (and what follows)
                // rebuilds; shells are exactly when updates arrive fastest.
                if let Some(shell_cut) = self.shell_cut(shell_outputs) {
                    if shell_cut.row < cut.row {
                        cut.row = shell_cut.row;
                    }
                    if shell_cut.item < cut.item {
                        cut.item = shell_cut.item;
                    }
                }
                cut
            })
        } else {
            None
        };
        if let Some(cut) = cut {
            self.remove_background_from(cut.item);
            self.add_background_from(active, cut.item);
            let suffix = build_rows_from(
                active,
                detailed,
                shell_outputs,
                cut.item,
                &self.background_outcomes,
            );
            let shell_entries =
                shell_entries_for(active, &suffix, shell_outputs, cut.item, cut.row);
            self.last_rebuilt_rows = suffix.len();

            // Detach the replaced tail and account for it without touching the
            // retained prefix.
            let old_rows = self.rows.split_off(cut.row);
            let old_ids = self.ids.split_off(cut.row);
            let old_revs = self.revs.split_off(cut.row);
            for row in &old_rows {
                for source in &row.sources {
                    self.sources.remove(source);
                }
                if row.kind == PresentationKind::Shell && row.status == ItemStatus::Running {
                    if let Some(item) = &row.item {
                        self.auto_expanded.remove(item);
                    }
                }
            }
            self.remove_shell_entries_from(cut.item);

            let new_ids: Vec<PresentationId> = suffix.iter().map(|row| row.id.clone()).collect();
            let new_revs: Vec<u64> = suffix.iter().map(|row| row.content_rev).collect();
            let plan = reconciliation_from(&old_ids, &old_revs, &new_ids, &new_revs, cut.row);

            for row in &suffix {
                self.sources.extend(row.sources.iter().cloned());
                if row.kind == PresentationKind::Shell && row.status == ItemStatus::Running {
                    if let Some(item) = &row.item {
                        self.auto_expanded.insert(item.clone());
                    }
                }
            }
            self.rows.extend(suffix);
            self.ids.extend(new_ids);
            self.revs.extend(new_revs);
            self.item_cache.truncate(cut.item);
            self.item_cache.extend(
                active
                    .items
                    .iter()
                    .skip(cut.item)
                    .map(|item| (item.id.clone(), item_signature(item))),
            );
            self.detailed_cache = detailed;
            self.insert_shell_entries(shell_entries);
            self.expanded.retain(|id| self.sources.contains(id));
            self.collapsed.retain(|id| self.sources.contains(id));
            return plan;
        }

        self.reset_background_index(active);
        let rows = build_rows_from(
            active,
            detailed,
            shell_outputs,
            0,
            &self.background_outcomes,
        );
        let shell_entries = shell_entries_for(active, &rows, shell_outputs, 0, 0);
        self.last_rebuilt_rows = rows.len();
        self.item_cache = active
            .items
            .iter()
            .map(|item| (item.id.clone(), item_signature(item)))
            .collect();
        self.detailed_cache = detailed;
        self.reset_shell_index(shell_entries);
        let new_ids: Vec<PresentationId> = rows.iter().map(|row| row.id.clone()).collect();
        let new_revs: Vec<u64> = rows.iter().map(|row| row.content_rev).collect();
        let sources = all_sources(active);

        if self.session.as_ref() != Some(&active.key) {
            self.session = Some(active.key.clone());
            self.rows = rows;
            self.ids = new_ids;
            self.revs = new_revs;
            self.sources = sources;
            self.expanded.clear();
            self.collapsed.clear();
            self.auto_expanded.clear();
            self.inspector.clear();
            self.last_rebuilt_rows = self.rows.len();
            self.rebuild_auto_expanded();
            return ListPlan::Reset {
                len: self.ids.len(),
                restore: true,
            };
        }

        let resulting = reconciliation(&self.ids, &self.revs, &new_ids, &new_revs);
        self.rows = rows;
        self.ids = new_ids;
        self.revs = new_revs;
        self.sources = sources;
        self.expanded.retain(|id| self.sources.contains(id));
        self.collapsed.retain(|id| self.sources.contains(id));
        self.rebuild_auto_expanded();
        resulting
    }

    /// Finds a safe canonical cut for a same-session update.
    ///
    /// Anything before the returned index is byte-identical to the previous
    /// apply. The cut is widened backwards over a contiguous activity run so a
    /// status change that merges or splits a burst cannot reuse a stale row.
    fn incremental_cut(&self, active: &ActiveConversation) -> Option<IncrementalCut> {
        if self.rows.is_empty() || self.item_cache.is_empty() {
            return None;
        }
        let common = self.item_cache.len().min(active.items.len());
        let mut first = 0;
        while first < common
            && self.item_cache[first].0 == active.items[first].id
            && self.item_cache[first].1 == item_signature(&active.items[first])
        {
            first += 1;
        }
        if first == common && self.item_cache.len() == active.items.len() {
            return Some(IncrementalCut {
                row: self.rows.len(),
                item: active.items.len(),
            });
        }

        let (mut cut_row, cut_item) = if first < self.item_cache.len() {
            let changed = &self.item_cache[first].0;
            let row = self.rows.iter().position(|row| {
                row.item.as_ref() == Some(changed) || row.sources.iter().any(|id| id == changed)
            })?;
            let item = self.rows[row]
                .sources
                .iter()
                .chain(self.rows[row].item.iter())
                .filter_map(|id| self.item_cache.iter().position(|(cached, _)| cached == id))
                .min()?;
            (row, item)
        } else {
            // Pure append: the new tail may join the final activity burst.
            let last = self.rows.len() - 1;
            if self.rows[last].is_activity() {
                let item = self.rows[last]
                    .sources
                    .iter()
                    .filter_map(|id| self.item_cache.iter().position(|(cached, _)| cached == id))
                    .min()?;
                (last, item)
            } else {
                (self.rows.len(), first)
            }
        };

        // Widen over preceding activity rows, and over marker rows that
        // were flushed before the burst but sit canonically between its
        // items (their source index is at or after the burst's first item).
        // Leaving such a marker in the retained prefix would re-emit it in
        // the rebuilt suffix, duplicating its presentation id.
        let burst_row = cut_row;
        let mut earliest_item = cut_item;
        while cut_row > 0 {
            let previous = &self.rows[cut_row - 1];
            let previous_item = previous
                .sources
                .iter()
                .filter_map(|id| self.item_cache.iter().position(|(cached, _)| cached == id))
                .min();
            if previous.is_activity() {
                earliest_item = earliest_item.min(previous_item.unwrap_or(earliest_item));
                cut_row -= 1;
                continue;
            }
            match previous_item {
                Some(index) if index >= earliest_item => {
                    cut_row -= 1;
                }
                _ => break,
            }
        }
        if cut_row < self.rows.len() {
            let mut item = earliest_item;
            for row in &self.rows[cut_row..=burst_row.min(self.rows.len() - 1)] {
                for source in &row.sources {
                    if let Some(index) = self
                        .item_cache
                        .iter()
                        .position(|(cached, _)| cached == source)
                    {
                        item = item.min(index);
                    }
                }
            }
            return Some(IncrementalCut { row: cut_row, item });
        }
        Some(IncrementalCut {
            row: cut_row,
            item: cut_item,
        })
    }

    /// Earliest shell row whose live signature changed since the last
    /// apply, as an incremental cut. `None` when no watched shell changed.
    fn shell_cut(&self, shell_outputs: &[ShellOutputView]) -> Option<IncrementalCut> {
        let mut earliest: Option<(usize, usize)> = None;
        let mut consider = |entry: &ShellEntry| {
            let candidate = (entry.row, entry.item);
            if earliest.is_none_or(|best| candidate < best) {
                earliest = Some(candidate);
            }
        };
        // Only shells with a view in this apply can have a changed signature.
        // Keep the first view per session and shell id, matching
        // `shell_signature`.
        let mut present: HashSet<(&SessionKey, &str)> = HashSet::new();
        for view in shell_outputs {
            if !present.insert((&view.session, view.shell_id.as_str())) {
                continue;
            }
            let Some(entries) = self.shell_index.get(&view.shell_id) else {
                continue;
            };
            let signature = (
                view.shell_id.clone(),
                view.cursor,
                view.size,
                view.truncated,
            );
            for entry in entries {
                if entry.session != view.session {
                    continue;
                }
                if entry.signature.as_ref() == Some(&signature) {
                    continue;
                }
                consider(entry);
            }
        }
        // A watched view that disappeared also changes the shell's signature
        // from `Some` to `None`; only previously watched shells need checking.
        for item_id in &self.watched_shells {
            let Some(shell_id) = self.shell_keys.get(item_id) else {
                continue;
            };
            let Some(entries) = self.shell_index.get(shell_id) else {
                continue;
            };
            let Some(entry) = entries.iter().find(|entry| &entry.id == item_id) else {
                continue;
            };
            if present.contains(&(&entry.session, shell_id.as_str())) {
                continue;
            }
            consider(entry);
        }
        earliest.map(|(row, item)| IncrementalCut { row, item })
    }

    fn remove_shell_entries_from(&mut self, item_start: usize) {
        let removed: Vec<TranscriptItemId> = self
            .item_cache
            .iter()
            .skip(item_start)
            .map(|(id, _)| id.clone())
            .collect();
        for id in removed {
            self.watched_shells.remove(&id);
            let Some(shell_id) = self.shell_keys.remove(&id) else {
                continue;
            };
            let mut empty = false;
            if let Some(entries) = self.shell_index.get_mut(&shell_id) {
                entries.retain(|entry| entry.id != id);
                empty = entries.is_empty();
            }
            if empty {
                self.shell_index.remove(&shell_id);
            }
        }
    }

    fn insert_shell_entries(&mut self, entries: Vec<(String, ShellEntry)>) {
        for (shell_id, entry) in entries {
            if entry.signature.is_some() {
                self.watched_shells.insert(entry.id.clone());
            }
            self.shell_keys.insert(entry.id.clone(), shell_id.clone());
            self.shell_index.entry(shell_id).or_default().push(entry);
        }
    }

    fn reset_shell_index(&mut self, entries: Vec<(String, ShellEntry)>) {
        self.shell_index.clear();
        self.shell_keys.clear();
        self.watched_shells.clear();
        self.insert_shell_entries(entries);
    }

    fn reset_background_index(&mut self, active: &ActiveConversation) {
        self.background_outcomes.clear();
        self.background_items.clear();
        self.background_history.clear();
        for (index, item) in active.items.iter().enumerate() {
            let entry = background_entry(item);
            if let Some((session, status)) = &entry {
                self.background_history
                    .entry(session.clone())
                    .or_default()
                    .push((index, *status));
                self.background_outcomes.insert(session.clone(), *status);
            }
            self.background_items.push(entry);
        }
    }

    fn remove_background_from(&mut self, item_start: usize) {
        let removed = self.background_items.split_off(item_start);
        for entry in removed.into_iter().rev() {
            let Some((session, _)) = entry else {
                continue;
            };
            let next_status = if let Some(history) = self.background_history.get_mut(&session) {
                history.pop();
                history.last().map(|(_, status)| *status)
            } else {
                None
            };
            if let Some(status) = next_status {
                self.background_outcomes.insert(session, status);
            } else {
                self.background_history.remove(&session);
                self.background_outcomes.remove(&session);
            }
        }
    }

    fn add_background_from(&mut self, active: &ActiveConversation, item_start: usize) {
        for (offset, item) in active.items.iter().skip(item_start).enumerate() {
            let index = item_start + offset;
            let entry = background_entry(item);
            if let Some((session, status)) = &entry {
                self.background_history
                    .entry(session.clone())
                    .or_default()
                    .push((index, *status));
                self.background_outcomes.insert(session.clone(), *status);
            }
            self.background_items.push(entry);
        }
    }

    fn rebuild_auto_expanded(&mut self) {
        let mut auto = HashSet::new();
        for row in &self.rows {
            if row.kind == PresentationKind::Shell && row.status == ItemStatus::Running {
                if let Some(item) = &row.item {
                    auto.insert(item.clone());
                }
            }
        }
        self.auto_expanded = auto;
    }
}

/// Every canonical item and child identity currently present in the snapshot.
fn all_sources(active: &ActiveConversation) -> HashSet<TranscriptItemId> {
    let mut sources = HashSet::new();
    for item in active.items.iter() {
        sources.insert(item.id.clone());
        for child in &item.children {
            sources.insert(child.id.clone());
        }
    }
    sources
}

/// Reconciles only the replaced suffix of an incremental apply.
///
/// The retained prefix is byte-identical, so a change at its boundary can be
/// expressed using indices offset by the retained prefix.
fn reconciliation_from(
    old_ids: &[PresentationId],
    old_revs: &[u64],
    new_ids: &[PresentationId],
    new_revs: &[u64],
    prefix: usize,
) -> ListPlan {
    let new_len = prefix + new_ids.len();
    if prefix == 0 {
        return reconciliation(old_ids, old_revs, new_ids, new_revs);
    }
    match reconciliation(old_ids, old_revs, new_ids, new_revs) {
        ListPlan::None => ListPlan::None,
        ListPlan::Refresh { rows } => ListPlan::Refresh {
            rows: rows.into_iter().map(|row| row + prefix).collect(),
        },
        ListPlan::Append { count } => ListPlan::Append { count },
        ListPlan::Prepend { count } => ListPlan::Replace {
            start: prefix,
            removed: 0,
            inserted: count,
            refresh: Vec::new(),
        },
        ListPlan::Reset { .. } => ListPlan::Reset {
            len: new_len,
            restore: true,
        },
        ListPlan::Splice {
            prepend: 0,
            append,
            refresh,
        } => ListPlan::Splice {
            prepend: 0,
            append,
            refresh: refresh.into_iter().map(|row| row + prefix).collect(),
        },
        ListPlan::Splice {
            prepend,
            append: 0,
            refresh,
        } => ListPlan::Replace {
            start: prefix,
            removed: 0,
            inserted: prepend,
            refresh: refresh.into_iter().map(|row| row + prefix).collect(),
        },
        ListPlan::Splice { .. } => ListPlan::Replace {
            start: prefix,
            removed: old_ids.len(),
            inserted: new_ids.len(),
            refresh: Vec::new(),
        },
        ListPlan::Replace {
            start,
            removed,
            inserted,
            refresh,
        } => ListPlan::Replace {
            start: start + prefix,
            removed,
            inserted,
            refresh: refresh.into_iter().map(|row| row + prefix).collect(),
        },
    }
}

/// Computes the incremental list update for a same-session row set.
fn reconciliation(
    old_ids: &[PresentationId],
    old_revs: &[u64],
    new_ids: &[PresentationId],
    new_revs: &[u64],
) -> ListPlan {
    if old_ids == new_ids {
        let rows: Vec<usize> = old_revs
            .iter()
            .zip(new_revs.iter())
            .enumerate()
            .filter_map(|(index, (old, new))| (old != new).then_some(index))
            .collect();
        return if rows.is_empty() {
            ListPlan::None
        } else {
            ListPlan::Refresh { rows }
        };
    }

    let old_len = old_ids.len();
    let new_len = new_ids.len();
    if new_len > old_len && new_ids.starts_with(old_ids) {
        let appended = new_len - old_len;
        let refresh: Vec<usize> = old_revs
            .iter()
            .zip(new_revs.iter())
            .enumerate()
            .filter_map(|(index, (old, new))| (old != new).then_some(index))
            .collect();
        return if refresh.is_empty() {
            ListPlan::Append { count: appended }
        } else {
            ListPlan::Splice {
                prepend: 0,
                append: appended,
                refresh,
            }
        };
    }
    if new_len > old_len && new_ids.ends_with(old_ids) {
        let prepended = new_len - old_len;
        let refresh: Vec<usize> = old_revs
            .iter()
            .zip(new_revs[prepended..].iter())
            .enumerate()
            .filter_map(|(index, (old, new))| {
                (old != new).then_some(index.saturating_add(prepended))
            })
            .collect();
        return if refresh.is_empty() {
            ListPlan::Prepend { count: prepended }
        } else {
            ListPlan::Splice {
                prepend: prepended,
                append: 0,
                refresh,
            }
        };
    }

    let prefix = old_ids
        .iter()
        .zip(new_ids)
        .take_while(|(old, new)| old == new)
        .count();
    let suffix = old_ids[prefix..]
        .iter()
        .rev()
        .zip(new_ids[prefix..].iter().rev())
        .take_while(|(old, new)| old == new)
        .count();
    let removed = old_len - prefix - suffix;
    let inserted = new_len - prefix - suffix;
    let mut refresh = Vec::new();
    for index in 0..prefix {
        if old_revs[index] != new_revs[index] {
            refresh.push(index);
        }
    }
    for offset in 0..suffix {
        let old_index = old_len - suffix + offset;
        let new_index = new_len - suffix + offset;
        if old_revs[old_index] != new_revs[new_index] {
            refresh.push(new_index);
        }
    }
    ListPlan::Replace {
        start: prefix,
        removed,
        inserted,
        refresh,
    }
}

/// One shared grouping pass feeds both presentations. Only the content of an
/// activity box changes between Compact and Detailed; its identity and its
/// chronological position do not.
#[cfg(test)]
fn build_rows(
    active: &ActiveConversation,
    detailed: bool,
    shell_outputs: &[ShellOutputView],
) -> Vec<std::sync::Arc<PresentationRow>> {
    let outcomes = background_outcomes(&active.items);
    build_rows_from(active, detailed, shell_outputs, 0, &outcomes)
}

/// Builds presentation rows starting at one canonical index.
///
/// `start` is a row-grouping boundary established by [`TranscriptState`]:
/// either zero, or the first canonical item of the trailing activity run whose
/// content changed. Starting with empty grouping state is correct at such a
/// boundary because the preceding row is prose.
fn build_rows_from(
    active: &ActiveConversation,
    detailed: bool,
    shell_outputs: &[ShellOutputView],
    start: usize,
    outcomes: &HashMap<String, ItemStatus>,
) -> Vec<std::sync::Arc<PresentationRow>> {
    fn flush_burst(
        rows: &mut Vec<PresentationRow>,
        burst: &mut Vec<(TranscriptItemId, ToolChild)>,
        owners: &HashMap<TranscriptItemId, TranscriptItemId>,
        detailed: bool,
    ) {
        if burst.is_empty() {
            return;
        }
        // Deterministic source order: each child, then its parent, then the
        // owning canonical group discovered through the one-pass lookup.
        let mut sources = Vec::new();
        let mut seen = HashSet::new();
        for (parent, child) in burst.iter() {
            if seen.insert(child.id.clone()) {
                sources.push(child.id.clone());
            }
            if seen.insert(parent.clone()) {
                sources.push(parent.clone());
            }
        }
        for (_, child) in burst.iter() {
            if let Some(owner) = owners.get(&child.id) {
                if seen.insert(owner.clone()) {
                    sources.push(owner.clone());
                }
            }
        }
        // Move the children out of the burst instead of cloning them again;
        // the row genuinely owns its rendered children.
        let children: Vec<ToolChild> = std::mem::take(burst)
            .into_iter()
            .map(|(_, child)| child)
            .collect();
        let first = children[0].id.clone();
        rows.push(activity_box_row(&first, sources, children, detailed));
    }

    /// Ends the open delegate run, then places the rows that waited behind it.
    fn close_delegates(
        rows: &mut Vec<PresentationRow>,
        delegates: &mut Option<(&TranscriptItem, Vec<ToolChild>)>,
        held: &mut Vec<PresentationRow>,
    ) {
        if let Some((owner, children)) = delegates.take() {
            let mut used_parent = false;
            rows.push(activity_row_for_delegates(
                owner,
                children,
                &mut used_parent,
            ));
        }
        rows.append(held);
    }
    let mut rows: Vec<PresentationRow> = Vec::new();
    // Child -> owning canonical item. Built once per pass so flushing a burst
    // never rescans every canonical item to discover a child's group.
    let mut owners: HashMap<TranscriptItemId, TranscriptItemId> = HashMap::new();
    for item in active.items.iter().skip(start) {
        for child in &item.children {
            owners.insert(child.id.clone(), item.id.clone());
        }
    }
    // Parent identity is kept with each child so search and Inspector can
    // still resolve the canonical tool group that produced the work.
    let mut burst: Vec<(TranscriptItemId, ToolChild)> = Vec::new();
    // The open delegate run: the canonical item where it began, and its
    // launches so far. A run is one agent tree (M8). Reasoning and markers
    // keep their canonical order but wait behind an open run, so the tree
    // stays whole; every other row ends it. Routine calls split bursts (F3).
    let mut delegates: Option<(&TranscriptItem, Vec<ToolChild>)> = None;
    let mut held: Vec<PresentationRow> = Vec::new();

    for item in active.items.iter().skip(start) {
        if matches!(item.kind, ItemKind::ToolGroup | ItemKind::Tool) {
            if item.children.is_empty() {
                close_delegates(&mut rows, &mut delegates, &mut held);
                flush_burst(&mut rows, &mut burst, &owners, detailed);
                rows.push(activity_row(item, Vec::new()));
                continue;
            }
            for child in &item.children {
                if ToolCategory::from(child.kind) == ToolCategory::Delegate {
                    // Delegation is its own long-lived work stream.
                    match delegates.as_mut() {
                        Some((_, children)) => children.push(delegate_row(child, outcomes)),
                        None => {
                            flush_burst(&mut rows, &mut burst, &owners, detailed);
                            delegates = Some((item, vec![delegate_row(child, outcomes)]));
                        }
                    }
                } else {
                    close_delegates(&mut rows, &mut delegates, &mut held);
                    // Completed, running and failed routine work all stay
                    // in the same burst. Status changes content, never the
                    // top-level presentation identity.
                    burst.push((item.id.clone(), child.clone()));
                }
            }
            continue;
        }
        let row = match item.kind {
            ItemKind::Reasoning | ItemKind::Skill => detailed.then(|| content_row(item)),
            ItemKind::System => (detailed
                || item.marker == Some(projection::MarkerKind::BackgroundResult))
            .then(|| content_row(item)),
            // Interruption and cancellation markers are outcome facts the
            // reader must see in Compact too; every other marker stays
            // detailed-only scaffolding.
            ItemKind::Marker => (detailed || item.marker.is_some()).then(|| content_row(item)),
            ItemKind::UserText | ItemKind::AssistantText | ItemKind::Compaction => {
                Some(content_row(item))
            }
            ItemKind::Shell => Some(shell_row(item, shell_outputs)),
            ItemKind::ToolGroup | ItemKind::Tool => None,
        };
        let Some(row) = row else { continue };
        let interruption = matches!(
            item.kind,
            ItemKind::Reasoning | ItemKind::Skill | ItemKind::System | ItemKind::Marker
        );
        if delegates.is_some() && interruption {
            held.push(row);
            continue;
        }
        close_delegates(&mut rows, &mut delegates, &mut held);
        flush_burst(&mut rows, &mut burst, &owners, detailed);
        rows.push(row);
    }
    close_delegates(&mut rows, &mut delegates, &mut held);
    flush_burst(&mut rows, &mut burst, &owners, detailed);
    rows.into_iter().map(std::sync::Arc::new).collect()
}

/// One item's background-result outcome, when it reports a child session.
fn background_entry(item: &TranscriptItem) -> Option<(String, ItemStatus)> {
    let result = item.background.as_ref()?;
    let session = result.session.as_ref()?;
    Some((
        session.clone(),
        projection::background_status(&result.outcome),
    ))
}

/// The status each child session's latest background result reports. A later
/// notice replaces an earlier one, since the items are in transcript order.
#[cfg(test)]
fn background_outcomes(items: &projection::TranscriptRows) -> HashMap<String, ItemStatus> {
    let mut outcomes = HashMap::new();
    for item in items {
        if let Some((session, status)) = background_entry(item) {
            outcomes.insert(session, status);
        }
    }
    outcomes
}

/// A delegate call as its tree row shows it. The launch call finishes as soon
/// as a background child starts, so a settled background launch takes its
/// status from the child's background result instead: running until one
/// arrives. A blocking launch, a failed launch, or a launch whose child the
/// harness did not name keeps the call's own status.
fn delegate_row(child: &ToolChild, outcomes: &HashMap<String, ItemStatus>) -> ToolChild {
    let mut row = child.clone();
    let background = child.delegate.as_ref().filter(|launch| launch.background);
    if let (Some(launch), ItemStatus::Completed) = (background, child.status) {
        if let Some(session) = &launch.child_session {
            row.status = outcomes
                .get(session)
                .copied()
                .unwrap_or(ItemStatus::Running);
        }
    }
    row
}

fn content_row(item: &TranscriptItem) -> PresentationRow {
    PresentationRow {
        id: PresentationId::new(PresentationKind::Content, &item.id),
        kind: PresentationKind::Content,
        content_rev: rev(&[
            item.id.as_str(),
            &format!("{:?}", item.kind),
            &item.content_rev.to_string(),
        ]),
        sources: vec![item.id.clone()],
        item: Some(item.id.clone()),
        heading: item.heading.clone(),
        status: item.status,
        children: Vec::new(),
        changes: Vec::new(),
        burst: None,
        totals: None,
        shell_tail: Vec::new(),
        shell_waiting: false,
        shell_truncated: false,
    }
}

fn activity_row(item: &TranscriptItem, children: Vec<ToolChild>) -> PresentationRow {
    let first = children
        .first()
        .map_or_else(|| item.id.clone(), |child| child.id.clone());
    let heading = if children.len() == 1 {
        children[0].label.clone()
    } else {
        projection::summarize(&children)
    };
    let status = if children.is_empty() {
        item.status
    } else if children
        .iter()
        .any(|child| child.status == ItemStatus::Running)
    {
        ItemStatus::Running
    } else if children
        .iter()
        .any(|child| child.status == ItemStatus::Failed)
    {
        ItemStatus::Failed
    } else {
        ItemStatus::Completed
    };
    let mut material = vec![item.id.as_str().to_owned(), heading.clone()];
    for child in &children {
        push_child_material(&mut material, child);
    }
    let mut sources = vec![item.id.clone()];
    sources.push(first.clone());
    let mut seen: HashSet<TranscriptItemId> = sources.iter().cloned().collect();
    for child in &children {
        if seen.insert(child.id.clone()) {
            sources.push(child.id.clone());
        }
    }
    PresentationRow {
        id: PresentationId::new(PresentationKind::Activity, &first),
        kind: PresentationKind::Activity,
        content_rev: rev_refs(&material),
        sources,
        item: Some(item.id.clone()),
        heading,
        status,
        children,
        changes: Vec::new(),
        burst: None,
        totals: None,
        shell_tail: Vec::new(),
        shell_waiting: false,
        shell_truncated: false,
    }
}

fn activity_row_for_delegates(
    item: &TranscriptItem,
    children: Vec<ToolChild>,
    used_parent: &mut bool,
) -> PresentationRow {
    let sources: Vec<TranscriptItemId> = children.iter().map(|child| child.id.clone()).collect();
    let mut row = activity_row(item, children);
    // The presented row is the child, not the canonical group. Context and
    // inspection must resolve to the child that was clicked.
    row.item = None;
    row.sources = sources;
    if !*used_parent {
        row.sources.push(item.id.clone());
        *used_parent = true;
    }
    row
}

fn shell_row(item: &TranscriptItem, shell_outputs: &[ShellOutputView]) -> PresentationRow {
    let live = item.shell_id.as_ref().and_then(|shell_id| {
        shell_outputs
            .iter()
            .find(|view| view.session == item.session && &view.shell_id == shell_id)
    });
    let text = live.map_or(item.body.as_str(), |view| view.tail.as_str());
    let lines = shell_tail_lines(text);
    let running = item.status == ItemStatus::Running;
    let waiting = running && lines.is_empty();
    let truncated = live.is_some_and(|view| view.truncated) || item.truncated;
    let mut material = vec![
        item.id.as_str().to_owned(),
        item.content_rev.to_string(),
        format!("{:?}", item.status),
        text.to_owned(),
        truncated.to_string(),
    ];
    if let Some(view) = live {
        material.push(view.cursor.to_string());
        material.push(view.size.to_string());
    }
    PresentationRow {
        id: PresentationId::new(PresentationKind::Shell, &item.id),
        kind: PresentationKind::Shell,
        content_rev: rev_refs(&material),
        sources: vec![item.id.clone()],
        item: Some(item.id.clone()),
        heading: item.heading.clone(),
        status: item.status,
        children: Vec::new(),
        changes: Vec::new(),
        burst: None,
        totals: None,
        shell_tail: lines,
        shell_waiting: waiting,
        shell_truncated: truncated,
    }
}

/// Builds the bounded category, live and failure summaries for one box.
fn activity_burst(children: &[ToolChild]) -> ActivityBurst {
    let mut burst = ActivityBurst::default();
    for child in children {
        if child.status == ItemStatus::Running {
            if burst.running.len() < ACTIVITY_VISIBLE_NAMES {
                burst.running.push(RunningActivity {
                    id: child.id.clone(),
                    category: ToolCategory::from(child.kind),
                    label: bounded(subject_of(&child.label), 56),
                });
            }
            continue;
        }
        if child.status == ItemStatus::Failed {
            if burst.failures.len() < ACTIVITY_VISIBLE_NAMES {
                let detail = shell_tail_lines(&child.body)
                    .into_iter()
                    .rev()
                    .find(|line| !line.trim().is_empty())
                    .map_or_else(|| bounded(&child.body, 56), |line| bounded(&line, 56));
                burst.failures.push(ActivityFailure {
                    id: child.id.clone(),
                    category: ToolCategory::from(child.kind),
                    label: bounded(subject_of(&child.label), 56),
                    detail,
                });
            }
            continue;
        }
        match ToolCategory::from(child.kind) {
            ToolCategory::Read | ToolCategory::Web => {
                burst.file_count += 1;
                let name = basename(subject_of(&child.label));
                if burst.files.len() < 3 && !name.is_empty() && !burst.files.contains(&name) {
                    burst.files.push(name);
                }
            }
            ToolCategory::Shell | ToolCategory::Code => {
                burst.command_count += 1;
                if burst.commands.len() < 2 {
                    burst.commands.push(bounded(subject_of(&child.label), 56));
                }
            }
            ToolCategory::Edit => burst.changes.extend(change_entries(child)),
            // Searches and other tools stay represented by their source ids;
            // they do not contribute a named file or command line.
            ToolCategory::Search | ToolCategory::Other | ToolCategory::Delegate => {}
        }
    }
    burst
}

/// Safe `+N −M` totals for a burst's edits, only when every edit touched a
/// distinct path and carries a patch; otherwise `None`, never a guess.
fn change_totals(changes: &[ChangeEntry]) -> Option<(usize, usize)> {
    if changes.is_empty() {
        return None;
    }
    let mut seen_paths = HashSet::new();
    let (mut additions, mut deletions) = (0_usize, 0_usize);
    for entry in changes {
        let path = entry.path.as_ref()?;
        if !seen_paths.insert(path.as_str()) {
            return None;
        }
        let diff = entry.diff.as_ref()?;
        additions = additions.checked_add(diff.additions)?;
        deletions = deletions.checked_add(diff.deletions)?;
    }
    Some((additions, deletions))
}

/// The single top-level activity box for one burst. Compact and Detailed both
/// use this identity; only `detailed` and the child content revision differ.
fn activity_box_row(
    first: &TranscriptItemId,
    sources: Vec<TranscriptItemId>,
    children: Vec<ToolChild>,
    detailed: bool,
) -> PresentationRow {
    let burst = activity_burst(&children);
    let status = if !burst.running.is_empty() {
        ItemStatus::Running
    } else if !burst.failures.is_empty() {
        ItemStatus::Failed
    } else {
        ItemStatus::Completed
    };
    let mut material = vec![if detailed { "detailed" } else { "compact" }.to_owned()];
    for child in &children {
        push_child_material(&mut material, child);
    }
    material.push(format!("{}", burst.file_count));
    material.push(format!("{}", burst.command_count));
    for entry in &burst.changes {
        material.push(entry.id.as_str().to_owned());
        material.push(entry.path.clone().unwrap_or_default());
        material.push(entry.counts.clone().unwrap_or_default());
    }
    // Live and failed work changes this row's content revision, never its ID.
    for running in &burst.running {
        material.push(running.id.as_str().to_owned());
        material.push(format!("{:?}", running.category));
        material.push(running.label.clone());
    }
    for failure in &burst.failures {
        material.push(failure.id.as_str().to_owned());
        material.push(format!("{:?}", failure.category));
        material.push(failure.label.clone());
        material.push(failure.detail.clone());
    }
    let row_changes = burst.changes.clone();
    let totals = change_totals(&row_changes);
    PresentationRow {
        id: PresentationId::new(PresentationKind::Routine, first),
        kind: PresentationKind::Routine,
        content_rev: rev_refs(&material),
        sources,
        item: None,
        heading: "Activity".to_owned(),
        status,
        children,
        changes: row_changes,
        burst: Some(burst),
        totals,
        shell_tail: Vec::new(),
        shell_waiting: false,
        shell_truncated: false,
    }
}

/// The part of a tool label after its category prefix, for example the path in
/// `Read src/app.rs` or the command in `Shell cargo test`.
fn subject_of(label: &str) -> &str {
    label.split_once(' ').map_or(label, |(_, subject)| subject)
}

fn basename(subject: &str) -> String {
    bounded(
        subject
            .trim()
            .rsplit(['/', '\\'])
            .next()
            .unwrap_or_default()
            .trim(),
        28,
    )
}

fn bounded(text: &str, limit: usize) -> String {
    let count = text.chars().count();
    if count <= limit {
        return text.to_owned();
    }
    let mut shortened: String = text.chars().take(limit.saturating_sub(1)).collect();
    shortened.push('\u{2026}');
    shortened
}

/// One change entry per changed file, in report order. A call with no
/// reported file still gets one entry, so its label can name the path.
fn change_entries(child: &ToolChild) -> Vec<ChangeEntry> {
    if child.diffs.is_empty() {
        let path = child
            .label
            .strip_prefix("Edit ")
            .map(str::trim)
            .filter(|path| !path.is_empty())
            .map(normalize_path);
        return vec![ChangeEntry {
            id: child.id.clone(),
            child: child.id.clone(),
            file: 0,
            path,
            counts: None,
            diff: None,
        }];
    }
    child
        .diffs
        .iter()
        .enumerate()
        .map(|(file, diff)| ChangeEntry {
            id: TranscriptItemId::change(&child.id, file),
            child: child.id.clone(),
            file,
            path: diff.path.as_deref().map(normalize_path),
            counts: Some(DiffPreview::counts(diff)),
            diff: Some(diff.clone()),
        })
        .collect()
}

/// Normalizes a path for unique-file counting only. It never rewrites what the
/// row displays.
fn normalize_path(path: &str) -> String {
    let mut normalized = path.trim().replace('\\', "/");
    while normalized.starts_with("./") {
        normalized.drain(..2);
    }
    while normalized.contains("//") {
        normalized = normalized.replace("//", "/");
    }
    normalized
}

/// Newest complete lines for the fixed three-line live area.
///
/// Terminal cursor/title/OSC sequences are removed rather than interpreted;
/// the transcript is not a terminal emulator.
fn shell_tail_lines(text: &str) -> Vec<String> {
    let text = projection::sanitize_terminal_text(text);
    if text.is_empty() {
        return Vec::new();
    }
    let complete = text.ends_with('\n');
    let mut lines: Vec<&str> = text.lines().collect();
    if !complete {
        lines.pop();
    }
    let start = lines.len().saturating_sub(3);
    lines[start..]
        .iter()
        .map(|line| (*line).to_owned())
        .collect()
}

fn push_child_material(material: &mut Vec<String>, child: &ToolChild) {
    material.push(child.id.as_str().to_owned());
    material.push(child.label.clone());
    material.push(child.description.clone().unwrap_or_default());
    material.push(child.command.clone().unwrap_or_default());
    material.push(format!("{:?}", child.status));
    material.push(child.body.clone());
    material.push(if child.truncated { "truncated" } else { "" }.to_owned());
    material.push(if child.has_full_content { "full" } else { "" }.to_owned());
    for diff in &child.diffs {
        material.push(diff.path.clone().unwrap_or_default());
        material.push(diff.counts());
        material.push(diff.hidden.to_string());
        material.push(if diff.numbered { "numbered" } else { "" }.to_owned());
        for line in &diff.lines {
            material.push(line.text.clone());
        }
    }
}

fn rev(parts: &[&str]) -> u64 {
    rev_refs(
        &parts
            .iter()
            .map(|part| (*part).to_owned())
            .collect::<Vec<_>>(),
    )
}

fn rev_refs(parts: &[String]) -> u64 {
    // FNV-1a is intentionally local and deterministic; identities never use it.
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for part in parts {
        for byte in part.as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        hash ^= 0xff;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use identity::OperationTarget;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;
    use projection::DiffPreview;
    use projection::ItemKind;
    use projection::ItemStatus;
    use projection::ToolChild;
    use projection::TranscriptItem;
    use projection::TranscriptItemId;
    use runtime::ActiveConversation;

    use super::call_detail;
    use super::change_entries;
    use super::row_nodes;
    use super::CallDetail;
    use super::ListPlan;
    use super::PresentationId;
    use super::PresentationKind;
    use super::RowNode;
    use super::TranscriptState;

    fn session(name: &str) -> SessionKey {
        SessionKey::new(
            ServerId::new(),
            SessionId::try_new(name).expect("session id"),
        )
    }

    fn row_item() -> harness_api::ItemId {
        harness_api::ItemId::try_new(session("ses_a"), None, "row").expect("item")
    }

    fn item(id: &str, rev: u64) -> Arc<TranscriptItem> {
        Arc::new(TranscriptItem {
            level: None,
            background: None,
            id: TranscriptItemId::from_encoded(id),
            session: session("ses_a"),
            message: None,
            item: row_item(),
            kind: projection::ItemKind::AssistantText,
            heading: String::new(),
            body: format!("body {id}"),
            status: projection::ItemStatus::None,
            content_rev: rev,
            truncated: false,
            has_full_content: false,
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

    fn child(id: &str, kind: harness_api::ToolKind, name: &str, status: ItemStatus) -> ToolChild {
        ToolChild {
            description: None,
            command: None,
            delegate: None,
            mcp_server: None,
            id: TranscriptItemId::from_encoded(id),
            kind,
            name: name.into(),
            label: format!("{name} {id}"),
            status,
            body: String::new(),
            diffs: Vec::new(),
            todos: None,
            has_full_content: true,
            truncated: false,
        }
    }

    fn edit(id: &str, path: &str, additions: usize) -> ToolChild {
        ToolChild {
            description: None,
            command: None,
            delegate: None,
            mcp_server: None,
            id: TranscriptItemId::from_encoded(id),
            name: "edit".into(),
            kind: harness_api::ToolKind::Edit,
            label: format!("Edit {path}"),
            status: ItemStatus::Completed,
            body: String::new(),
            diffs: vec![DiffPreview {
                path: Some(path.into()),
                lines: Vec::new(),
                additions,
                deletions: 1,
                hidden: 0,
                numbered: false,
            }],
            todos: None,
            has_full_content: true,
            truncated: false,
        }
    }

    #[test]
    fn every_short_sequence_folds_all_but_edits_failures_and_launches() {
        use harness_api::ToolKind;
        let variants = [
            (ToolKind::Read, "read", ItemStatus::Completed),
            (ToolKind::Read, "read", ItemStatus::Failed),
            (ToolKind::Edit, "edit", ItemStatus::Completed),
            (ToolKind::Edit, "edit", ItemStatus::Failed),
            (ToolKind::Shell, "bash", ItemStatus::Running),
            (ToolKind::Shell, "bash", ItemStatus::Completed),
            (ToolKind::Delegate, "task", ItemStatus::Completed),
            (ToolKind::Delegate, "task", ItemStatus::Failed),
        ];
        let mut checked = 0usize;
        for length in 0..=5u32 {
            for code in 0..variants.len().pow(length) {
                let children: Vec<ToolChild> = (0..length as usize)
                    .map(|position| {
                        let (kind, name, status) =
                            variants[(code / variants.len().pow(position as u32)) % variants.len()];
                        ToolChild {
                            description: None,
                            command: None,
                            delegate: None,
                            mcp_server: None,
                            id: TranscriptItemId::from_encoded(format!("call-{position}")),
                            name: name.into(),
                            kind,
                            label: format!("{name} {position}"),
                            status,
                            body: String::new(),
                            diffs: Vec::new(),
                            todos: None,
                            has_full_content: false,
                            truncated: false,
                        }
                    })
                    .collect();
                let itemized = row_nodes(&children, call_detail(true));
                let every_call: Vec<RowNode> = (0..children.len()).map(RowNode::Call).collect();
                assert_eq!(itemized, every_call, "length {length}, code {code}");

                let mut next = 0usize;
                let mut after_group = false;
                let mut after_edit = false;
                for node in row_nodes(&children, call_detail(false)) {
                    let edits = matches!(node, RowNode::Edits(_));
                    let (range, group) = match node {
                        RowNode::Edits(range) => {
                            assert!(range.len() > 1, "a lone edit is a call");
                            (range, false)
                        }
                        RowNode::Call(index) => (index..index + 1, false),
                        RowNode::Group(range) => (range, true),
                        RowNode::Agents(range) => {
                            assert!(range.len() > 1, "a lone launch is a call");
                            (range, false)
                        }
                    };
                    assert_eq!(range.start, next, "length {length}, code {code}: a gap");
                    assert!(!(group && after_group), "neighbouring groups must merge");
                    let shown_edit = |call: &ToolChild| {
                        call.kind == ToolKind::Edit && call.status != ItemStatus::Failed
                    };
                    let edit = children[range.clone()].iter().all(shown_edit);
                    assert!(edit || !edits, "only edits join an edit tree");
                    assert!(!(edit && after_edit), "neighbouring edits must join");
                    after_edit = edit;
                    for call in &children[range.clone()] {
                        let folds = matches!(call.kind, ToolKind::Read | ToolKind::Shell)
                            && call.status != ItemStatus::Failed;
                        assert_eq!(group, folds, "length {length}, code {code}: {}", call.label);
                    }
                    next = range.end;
                    after_group = group;
                }
                assert_eq!(
                    next,
                    children.len(),
                    "length {length}, code {code}: a call is lost"
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 1 + 8 + 64 + 512 + 4096 + 32768);
    }

    /// A delegate launch that settled, as a background or blocking child.
    fn settled_launch(
        id: &str,
        child_session: Option<&str>,
        background: bool,
    ) -> Arc<TranscriptItem> {
        let mut call = child(
            id,
            harness_api::ToolKind::Delegate,
            "task",
            ItemStatus::Completed,
        );
        call.delegate = Some(harness_api::DelegateLaunch {
            child_session: child_session.map(str::to_owned),
            background,
        });
        group(&format!("g-{id}"), vec![call])
    }

    /// A background result for one child session, as the adapter types it.
    fn background_notice(
        session: &str,
        outcome: harness_api::BackgroundOutcome,
    ) -> Arc<TranscriptItem> {
        let mut value = Arc::try_unwrap(item("notice", 1)).expect("single owner");
        value.kind = ItemKind::System;
        value.status = ItemStatus::None;
        value.marker = Some(projection::MarkerKind::BackgroundResult);
        value.background = Some(harness_api::BackgroundResult {
            agent: "scout".into(),
            session: Some(session.into()),
            outcome,
            summary: None,
        });
        Arc::new(value)
    }

    fn launch_status(items: Vec<Arc<TranscriptItem>>) -> ItemStatus {
        let rows = super::build_rows(&conversation(session("ses_a"), items), true, &[]);
        rows[0].children[0].status
    }

    #[test]
    fn a_background_launch_reads_running_while_its_child_is_busy() {
        let launch = settled_launch("a", Some("ses_child"), true);
        assert_eq!(launch_status(vec![launch]), ItemStatus::Running);
    }

    #[test]
    fn a_background_result_settles_the_launch_row_with_its_outcome() {
        use harness_api::BackgroundOutcome;
        let finished = launch_status(vec![
            settled_launch("a", Some("ses_child"), true),
            background_notice("ses_child", BackgroundOutcome::Succeeded),
        ]);
        assert_eq!(finished, ItemStatus::Completed);
        let failed = launch_status(vec![
            settled_launch("a", Some("ses_child"), true),
            background_notice("ses_child", BackgroundOutcome::Failed),
        ]);
        assert_eq!(failed, ItemStatus::Failed);
        let progress = launch_status(vec![
            settled_launch("a", Some("ses_child"), true),
            background_notice("ses_child", BackgroundOutcome::Running),
            background_notice("ses_child", BackgroundOutcome::Succeeded),
        ]);
        assert_eq!(
            progress,
            ItemStatus::Completed,
            "the latest notice for the child wins"
        );
    }

    #[test]
    fn a_result_for_another_child_does_not_settle_this_launch() {
        let status = launch_status(vec![
            settled_launch("a", Some("ses_child"), true),
            background_notice("ses_other", harness_api::BackgroundOutcome::Succeeded),
        ]);
        assert_eq!(status, ItemStatus::Running);
    }

    #[test]
    fn blocking_and_unnamed_launches_keep_the_call_status() {
        let blocking = settled_launch("a", Some("ses_child"), false);
        assert_eq!(
            launch_status(vec![
                blocking,
                background_notice("ses_child", harness_api::BackgroundOutcome::Running),
            ]),
            ItemStatus::Completed,
            "a blocking launch is finished when its call settles"
        );
        assert_eq!(
            launch_status(vec![settled_launch("a", None, true)]),
            ItemStatus::Completed,
            "without a child session nothing can be joined"
        );
    }

    #[test]
    fn delegate_launches_across_reasoning_form_one_tree_with_its_failed_launch() {
        let key = session("ses_a");
        let launch = |id: &str, status: ItemStatus| {
            group(
                &format!("g-{id}"),
                vec![child(id, harness_api::ToolKind::Delegate, "task", status)],
            )
        };
        let active = conversation(
            key,
            vec![
                launch("a", ItemStatus::Completed),
                reasoning("r"),
                launch("b", ItemStatus::Failed),
                launch("c", ItemStatus::Completed),
            ],
        );
        let rows = super::build_rows(&active, true, &[]);
        assert_eq!(rows.len(), 2, "one tree, then the reasoning it interrupted");
        let tree = &rows[0];
        let calls: Vec<&str> = tree.children.iter().map(|call| call.id.as_str()).collect();
        assert_eq!(calls.len(), 3, "{calls:?}");
        assert_eq!(
            tree.status,
            ItemStatus::Failed,
            "the failed launch stays in the tree"
        );
        assert!(tree.children[1].failed());
        assert_eq!(
            rows[1].kind,
            PresentationKind::Content,
            "the reasoning still shows"
        );
    }

    #[test]
    fn reasoning_splits_a_run_of_ordinary_tools() {
        let key = session("ses_a");
        let read = |id: &str| {
            group(
                &format!("g-{id}"),
                vec![child(
                    id,
                    harness_api::ToolKind::Read,
                    "read",
                    ItemStatus::Completed,
                )],
            )
        };
        let active = conversation(key, vec![read("a"), reasoning("r"), read("b")]);
        let rows = super::build_rows(&active, true, &[]);
        assert_eq!(
            rows.len(),
            3,
            "[read, reasoning, read] keeps its order and splits"
        );
    }

    #[test]
    fn a_merged_tool_run_keeps_its_mcp_attribution() {
        let issue = |id: &str, server: Option<&str>| {
            let mut call = child(
                id,
                harness_api::ToolKind::Other,
                "github.issue",
                ItemStatus::Completed,
            );
            call.mcp_server = server.map(str::to_owned);
            call
        };
        let attributed = group(
            "g",
            vec![
                issue("issue-a", Some("github")),
                issue("issue-b", Some("github")),
            ],
        );
        let row = super::activity_row(&attributed, attributed.children.clone());
        assert_eq!(row.heading, "Called github 2 times");

        let unattributed = group("g", vec![issue("issue-a", None), issue("issue-b", None)]);
        let row = super::activity_row(&unattributed, unattributed.children.clone());
        assert_eq!(
            row.heading, "Ran 2 other tools",
            "an unknown prefix is never named as a server"
        );
    }

    #[test]
    fn a_failed_call_is_not_folded_but_stays_in_its_row() {
        let key = session("ses_a");
        let read =
            |id: &str, status: ItemStatus| child(id, harness_api::ToolKind::Read, "read", status);
        let active = conversation(
            key,
            vec![group(
                "g",
                vec![
                    read("ok-a", ItemStatus::Completed),
                    read("bad", ItemStatus::Failed),
                    read("ok-b", ItemStatus::Completed),
                ],
            )],
        );
        let rows = super::build_rows(&active, false, &[]);
        assert_eq!(rows.len(), 1, "the failure is shown in the same row");
        assert_eq!(
            rows[0].nodes(false),
            vec![
                super::RowNode::Group(0..1),
                super::RowNode::Call(1),
                super::RowNode::Group(2..3),
            ]
        );
    }

    #[test]
    fn a_growing_run_keeps_the_row_identity_of_its_first_call() {
        let key = session("ses_a");
        let read = |id: &str| {
            group(
                &format!("g-{id}"),
                vec![child(
                    id,
                    harness_api::ToolKind::Read,
                    "read",
                    ItemStatus::Completed,
                )],
            )
        };
        let before = super::build_rows(&conversation(key.clone(), vec![read("a")]), false, &[]);
        let after = super::build_rows(&conversation(key, vec![read("a"), read("b")]), false, &[]);
        assert_eq!(before.len(), 1);
        assert_eq!(after.len(), 1, "the joining call extends the same run");
        assert_eq!(before[0].id, after[0].id);
    }

    #[test]
    fn each_file_of_one_call_resolves_to_its_own_change() {
        let child = ToolChild {
            description: None,
            command: None,
            delegate: None,
            mcp_server: None,
            id: TranscriptItemId::from_encoded("call"),
            name: "edit".into(),
            kind: harness_api::ToolKind::Edit,
            label: "Edit a.rs".into(),
            status: ItemStatus::Completed,
            body: String::new(),
            diffs: ["a.rs", "b.rs"]
                .into_iter()
                .enumerate()
                .map(|(index, path)| DiffPreview {
                    path: Some(path.into()),
                    lines: Vec::new(),
                    additions: index + 1,
                    deletions: 0,
                    hidden: 0,
                    numbered: false,
                })
                .collect(),
            todos: None,
            has_full_content: false,
            truncated: false,
        };
        let entries = change_entries(&child);
        assert_eq!(entries.len(), 2);
        assert_ne!(
            entries[0].id, entries[1].id,
            "each file has its own identity"
        );
        assert!(entries.iter().all(|entry| entry.child == child.id));
        // The command for file 2 reads file 2: its position and its diff agree.
        assert_eq!(entries[1].file, 1);
        assert_eq!(entries[1].path.as_deref(), Some("b.rs"));
        assert_eq!(entries[1].diff.as_ref().map(|diff| diff.additions), Some(2));
        assert_eq!(entries[1].counts.as_deref(), Some("+2 −0"));
    }

    #[test]
    fn child_material_includes_diff_preview_fields() {
        let material = |child: &ToolChild| {
            let mut material = Vec::new();
            super::push_child_material(&mut material, child);
            material
        };
        let base = edit("c1", "file.rs", 1);
        let base_material = material(&base);
        let mut by_path = edit("c1", "other.rs", 1);
        assert_ne!(base_material, material(&by_path));
        let mut by_hidden = edit("c1", "file.rs", 1);
        by_hidden.diffs[0].hidden = 3;
        assert_ne!(base_material, material(&by_hidden));
        let mut by_numbered = edit("c1", "file.rs", 1);
        by_numbered.diffs[0].numbered = true;
        assert_ne!(base_material, material(&by_numbered));
        by_path.diffs.clear();
        assert_ne!(base_material, material(&by_path));
    }

    fn group(id: &str, children: Vec<ToolChild>) -> Arc<TranscriptItem> {
        Arc::new(TranscriptItem {
            level: None,
            background: None,
            id: TranscriptItemId::from_encoded(id),
            session: session("ses_a"),
            message: None,
            item: row_item(),
            kind: ItemKind::ToolGroup,
            heading: "group".into(),
            body: String::new(),
            status: ItemStatus::Completed,
            content_rev: 1,
            truncated: false,
            has_full_content: false,
            shell_id: None,
            model: None,
            children,
            diffs: Vec::new(),
            created_ms: None,
            duration_ms: None,
            exit_code: None,
            shell_end: None,
            marker: None,
        })
    }

    fn interrupted_marker(id: &str) -> Arc<TranscriptItem> {
        let mut value = Arc::try_unwrap(item(id, 1)).expect("single owner");
        value.kind = ItemKind::Marker;
        value.status = ItemStatus::Marker;
        value.marker = Some(projection::MarkerKind::Interrupted);
        value.heading = "Interrupted".into();
        Arc::new(value)
    }

    fn plain_marker(id: &str) -> Arc<TranscriptItem> {
        let mut value = Arc::try_unwrap(item(id, 1)).expect("single owner");
        value.kind = ItemKind::Marker;
        value.status = ItemStatus::Marker;
        Arc::new(value)
    }

    fn background_result(id: &str) -> Arc<TranscriptItem> {
        let mut value = Arc::try_unwrap(item(id, 1)).expect("single owner");
        value.kind = ItemKind::System;
        value.status = ItemStatus::None;
        value.marker = Some(projection::MarkerKind::BackgroundResult);
        value.body = "Background agent scout finished.".into();
        Arc::new(value)
    }

    fn plain_system(id: &str) -> Arc<TranscriptItem> {
        let mut value = Arc::try_unwrap(item(id, 1)).expect("single owner");
        value.kind = ItemKind::System;
        value.status = ItemStatus::None;
        Arc::new(value)
    }

    fn reasoning(id: &str) -> Arc<TranscriptItem> {
        let mut value = Arc::try_unwrap(item(id, 1)).expect("single owner");
        value.kind = ItemKind::Reasoning;
        Arc::new(value)
    }

    fn conversation(key: SessionKey, items: Vec<Arc<TranscriptItem>>) -> ActiveConversation {
        ActiveConversation {
            target: OperationTarget::new(
                key.clone(),
                identity::BindingRevision::INITIAL,
                identity::ConnectionEpoch::INITIAL,
            ),
            key,
            items: items.into(),
            older_available: false,
            usage: Default::default(),
            responses: std::sync::Arc::default(),
            requires_reconciliation: false,
        }
    }

    fn kinds(state: &TranscriptState) -> Vec<PresentationKind> {
        (0..state.ids().len())
            .filter_map(|index| state.row(index).map(|row| row.kind))
            .collect()
    }

    #[test]
    fn a_session_switch_resets_rows_expansion_and_inspector() {
        let first = session("ses_a");
        let second = session("ses_b");
        let mut state = TranscriptState::new();
        let plan = state.apply(
            Some(&conversation(
                first,
                vec![item("msg_a", 1), item("msg_b", 1)],
            )),
            CallDetail::Grouped,
            &[],
        );
        assert_eq!(
            plan,
            ListPlan::Reset {
                len: 2,
                restore: true
            }
        );
        let row = TranscriptItemId::from_encoded("msg_a");
        state.toggle(&row);
        state.inspector_mut().select(row.clone());
        assert!(state.is_expanded(&row));

        let plan = state.apply(
            Some(&conversation(second, vec![item("msg_c", 1)])),
            CallDetail::Grouped,
            &[],
        );
        assert_eq!(
            plan,
            ListPlan::Reset {
                len: 1,
                restore: true
            }
        );
        assert!(!state.is_expanded(&row));
        assert!(state.inspector().selected().is_none());
    }

    #[test]
    fn appended_and_prepended_rows_report_the_splice_size() {
        let key = session("ses_a");
        let mut state = TranscriptState::new();
        state.apply(
            Some(&conversation(key.clone(), vec![item("msg_b", 1)])),
            CallDetail::Grouped,
            &[],
        );

        let plan = state.apply(
            Some(&conversation(
                key.clone(),
                vec![item("msg_b", 1), item("msg_c", 1)],
            )),
            CallDetail::Grouped,
            &[],
        );
        assert_eq!(plan, ListPlan::Append { count: 1 });

        let plan = state.apply(
            Some(&conversation(
                key,
                vec![item("msg_a", 1), item("msg_b", 1), item("msg_c", 1)],
            )),
            CallDetail::Grouped,
            &[],
        );
        assert_eq!(plan, ListPlan::Prepend { count: 1 });
        assert_eq!(state.ids().len(), 3);
    }

    #[test]
    fn a_streamed_delta_refreshes_only_the_changed_row() {
        let key = session("ses_a");
        let mut state = TranscriptState::new();
        state.apply(
            Some(&conversation(
                key.clone(),
                vec![item("msg_a", 1), item("msg_b", 1)],
            )),
            CallDetail::Grouped,
            &[],
        );

        let plan = state.apply(
            Some(&conversation(
                key.clone(),
                vec![item("msg_a", 1), item("msg_b", 2)],
            )),
            CallDetail::Grouped,
            &[],
        );
        assert_eq!(plan, ListPlan::Refresh { rows: vec![1] });
        assert_eq!(
            state.rows_rebuilt_last(),
            1,
            "a tail delta must not rebuild the stable prefix"
        );

        let plan = state.apply(
            Some(&conversation(key, vec![item("msg_a", 1), item("msg_b", 2)])),
            CallDetail::Grouped,
            &[],
        );
        assert_eq!(plan, ListPlan::None);
        assert_eq!(state.rows_rebuilt_last(), 0, "a no-op rebuilds no rows");
    }

    #[test]
    fn a_shrunk_transcript_removes_only_the_missing_row() {
        let key = session("ses_a");
        let mut state = TranscriptState::new();
        state.apply(
            Some(&conversation(
                key.clone(),
                vec![item("msg_a", 1), item("msg_b", 1)],
            )),
            CallDetail::Grouped,
            &[],
        );

        let plan = state.apply(
            Some(&conversation(key, vec![item("msg_b", 1)])),
            CallDetail::Grouped,
            &[],
        );
        assert_eq!(
            plan,
            ListPlan::Replace {
                start: 0,
                removed: 1,
                inserted: 0,
                refresh: Vec::new(),
            }
        );
    }

    #[test]
    fn a_middle_insertion_retains_and_refreshes_surrounding_rows() {
        let key = session("ses_a");
        let mut state = TranscriptState::new();
        state.apply(
            Some(&conversation(key.clone(), vec![item("a", 1), item("c", 1)])),
            CallDetail::Grouped,
            &[],
        );
        let plan = state.apply(
            Some(&conversation(
                key,
                vec![item("a", 2), item("b", 1), item("c", 2)],
            )),
            CallDetail::Grouped,
            &[],
        );
        assert_eq!(
            plan,
            ListPlan::Replace {
                start: 1,
                removed: 0,
                inserted: 1,
                refresh: vec![0, 2],
            }
        );
    }

    #[test]
    fn toggling_an_unknown_row_does_nothing() {
        let mut state = TranscriptState::new();
        assert_eq!(
            state.toggle(&TranscriptItemId::from_encoded("missing")),
            None
        );
    }

    #[test]
    fn a_late_inspection_cannot_replace_a_newer_selection() {
        let first = TranscriptItemId::from_encoded("first");
        let second = TranscriptItemId::from_encoded("second");
        let mut inspector = super::InspectorState::default();

        let generation = inspector.select(first.clone());
        assert!(inspector.is_current(&first, generation));
        let newer = inspector.select(second.clone());
        assert!(!inspector.is_current(&first, generation));
        assert!(inspector.is_current(&second, newer));

        inspector.complete(first.clone(), generation, "stale".into());
        assert!(inspector.text_for(&first).is_none());
        assert!(inspector.text_for(&second).is_none());
        inspector.fail(generation, "stale failure".into());
        assert!(inspector.error().is_none());
        inspector.complete(second.clone(), newer, "current".into());
        assert_eq!(inspector.text_for(&second), Some("current"));

        inspector.clear();
        assert!(!inspector.is_current(&first, generation));
        assert!(inspector.selected().is_none());
    }

    #[test]
    fn an_incremental_delta_after_a_buffered_marker_does_not_duplicate_it() {
        let key = session("ses_a");
        let sequence = |running: bool| {
            vec![
                group(
                    "g1",
                    vec![child(
                        "c1",
                        harness_api::ToolKind::Read,
                        "read",
                        ItemStatus::Completed,
                    )],
                ),
                reasoning("r1"),
                group(
                    "g2",
                    vec![child(
                        "c2",
                        harness_api::ToolKind::Search,
                        "grep",
                        if running {
                            ItemStatus::Running
                        } else {
                            ItemStatus::Completed
                        },
                    )],
                ),
                item("msg_t", 1),
            ]
        };
        let mut state = TranscriptState::new();
        state.apply(
            Some(&conversation(key.clone(), sequence(false))),
            CallDetail::Itemized,
            &[],
        );
        let mut fresh = TranscriptState::new();
        fresh.apply(
            Some(&conversation(key.clone(), sequence(false))),
            CallDetail::Itemized,
            &[],
        );
        assert_eq!(state.ids(), fresh.ids());

        state.apply(
            Some(&conversation(key.clone(), sequence(true))),
            CallDetail::Itemized,
            &[],
        );
        fresh.apply(
            Some(&conversation(key, sequence(true))),
            CallDetail::Itemized,
            &[],
        );
        assert_eq!(state.ids(), fresh.ids());
        let unique: HashSet<&PresentationId> = state.ids().iter().collect();
        assert_eq!(
            unique.len(),
            state.ids().len(),
            "duplicate presentation ids"
        );
    }

    #[test]
    fn a_single_unterminated_shell_line_is_not_complete() {
        assert!(super::shell_tail_lines("abc").is_empty());
        assert_eq!(super::shell_tail_lines("a\nb"), vec!["a".to_owned()]);
        assert_eq!(
            super::shell_tail_lines("a\nb\n"),
            vec!["a".to_owned(), "b".to_owned()]
        );
    }

    #[test]
    fn detailed_reasoning_between_tools_stays_between_their_bursts() {
        let first = group(
            "first",
            vec![child(
                "first/1",
                harness_api::ToolKind::Read,
                "read",
                ItemStatus::Completed,
            )],
        );
        let second = group(
            "second",
            vec![child(
                "second/1",
                harness_api::ToolKind::Read,
                "read",
                ItemStatus::Completed,
            )],
        );
        let active = conversation(
            session("reasoning_order"),
            vec![first, reasoning("thinking"), second],
        );
        let mut state = TranscriptState::new();
        state.apply(Some(&active), CallDetail::Itemized, &[]);
        assert_eq!(
            kinds(&state),
            [
                PresentationKind::Routine,
                PresentationKind::Content,
                PresentationKind::Routine,
            ],
            "reasoning is not hoisted above the first burst"
        );
    }

    #[test]
    fn hidden_reasoning_does_not_split_one_compact_investigation() {
        let key = session("ses_a");
        let mut state = TranscriptState::new();
        let plan = state.apply(
            Some(&conversation(
                key,
                vec![
                    group(
                        "g1",
                        vec![child(
                            "c1",
                            harness_api::ToolKind::Read,
                            "read",
                            ItemStatus::Completed,
                        )],
                    ),
                    reasoning("r1"),
                    group(
                        "g2",
                        vec![child(
                            "c2",
                            harness_api::ToolKind::Search,
                            "grep",
                            ItemStatus::Completed,
                        )],
                    ),
                ],
            )),
            CallDetail::Grouped,
            &[],
        );
        assert!(matches!(plan, ListPlan::Reset { len: 1, .. }));
        assert_eq!(kinds(&state), vec![PresentationKind::Routine]);
        let burst = state
            .row(0)
            .and_then(|row| row.burst.as_ref())
            .expect("burst");
        assert_eq!(burst.file_count, 1);
        assert_eq!(burst.files, vec!["c1"]);
    }

    #[test]
    fn a_mixed_group_partitions_reads_edits_and_failures_in_order() {
        let key = session("ses_a");
        let mut state = TranscriptState::new();
        state.apply(
            Some(&conversation(
                key,
                vec![group(
                    "g1",
                    vec![
                        child(
                            "r1",
                            harness_api::ToolKind::Read,
                            "read",
                            ItemStatus::Completed,
                        ),
                        child(
                            "r2",
                            harness_api::ToolKind::Read,
                            "read",
                            ItemStatus::Completed,
                        ),
                        edit("e1", "src/lib.rs", 3),
                        child(
                            "s1",
                            harness_api::ToolKind::Search,
                            "grep",
                            ItemStatus::Completed,
                        ),
                        child(
                            "x1",
                            harness_api::ToolKind::Shell,
                            "bash",
                            ItemStatus::Failed,
                        ),
                    ],
                )],
            )),
            CallDetail::Grouped,
            &[],
        );
        // Reads, the edit, the search and the failure share one Activity box.
        // Failure is an explicit live state inside it, not a second top-level
        // row that can disappear when the status settles.
        assert_eq!(kinds(&state), vec![PresentationKind::Routine]);
        let burst = state
            .row(0)
            .and_then(|row| row.burst.as_ref())
            .expect("burst");
        assert_eq!(burst.file_count, 2);
        assert_eq!(burst.files, vec!["r1", "r2"]);
        assert_eq!(burst.changes.len(), 1);
        assert_eq!(burst.changes[0].path.as_deref(), Some("src/lib.rs"));
        assert_eq!(burst.failures.len(), 1);
        assert!(burst.failures[0].id.as_str().ends_with("x1"));
        assert_eq!(state.row(0).map(|row| row.status), Some(ItemStatus::Failed));
        assert!(state.row(0).is_some_and(|row| row
            .sources
            .iter()
            .any(|source| source.as_str().ends_with("x1"))));
    }

    #[test]
    fn repeated_edits_never_fabricate_a_net_diff() {
        let key = session("ses_a");
        let mut state = TranscriptState::new();
        state.apply(
            Some(&conversation(
                key,
                vec![group(
                    "g1",
                    vec![
                        edit("e1", "src/lib.rs", 3),
                        edit("e2", "src/lib.rs", 2),
                        edit("e3", "ci.yml", 1),
                    ],
                )],
            )),
            CallDetail::Grouped,
            &[],
        );
        let row = state.row(0).expect("activity burst");
        assert_eq!(row.kind, PresentationKind::Routine);
        let burst = row.burst.as_ref().expect("burst");
        assert_eq!(burst.changes.len(), 3);
        let mut paths: Vec<&str> = burst
            .changes
            .iter()
            .map(|entry| entry.path.as_deref().unwrap_or(""))
            .collect();
        paths.sort_unstable();
        paths.dedup();
        assert_eq!(paths, vec!["ci.yml", "src/lib.rs"]);
        assert!(row.totals.is_none(), "repeated edits are not a net diff");
    }

    #[test]
    fn unique_edits_stay_in_one_activity_burst_with_bounded_diffs() {
        let key = session("ses_a");
        let mut state = TranscriptState::new();
        state.apply(
            Some(&conversation(
                key,
                vec![group(
                    "g1",
                    vec![edit("e1", "src/lib.rs", 3), edit("e2", "ci.yml", 1)],
                )],
            )),
            CallDetail::Grouped,
            &[],
        );
        let row = state.row(0).expect("activity burst");
        assert_eq!(row.kind, PresentationKind::Routine);
        let burst = row.burst.as_ref().expect("burst");
        assert_eq!(burst.changes.len(), 2);
        assert_eq!(burst.changes[0].counts.as_deref(), Some("+3 −1"));
        assert_eq!(burst.changes[1].counts.as_deref(), Some("+1 −1"));
        assert!(burst.changes.iter().all(|entry| entry.diff.is_some()));
        assert_eq!(row.changes.len(), 2, "the row carries its edit entries");
        assert_eq!(row.totals, Some((4, 2)), "unique patched edits sum");
    }

    #[test]
    fn a_growing_group_refreshes_one_row_instead_of_resetting() {
        let key = session("ses_a");
        let mut state = TranscriptState::new();
        state.apply(
            Some(&conversation(
                key.clone(),
                vec![
                    item("msg_a", 1),
                    group(
                        "g1",
                        vec![child(
                            "r1",
                            harness_api::ToolKind::Read,
                            "read",
                            ItemStatus::Completed,
                        )],
                    ),
                ],
            )),
            CallDetail::Grouped,
            &[],
        );
        let before = state.ids().to_vec();
        let plan = state.apply(
            Some(&conversation(
                key,
                vec![
                    item("msg_a", 1),
                    group(
                        "g1",
                        vec![
                            child(
                                "r1",
                                harness_api::ToolKind::Read,
                                "read",
                                ItemStatus::Completed,
                            ),
                            child(
                                "r2",
                                harness_api::ToolKind::Read,
                                "read",
                                ItemStatus::Completed,
                            ),
                        ],
                    ),
                ],
            )),
            CallDetail::Grouped,
            &[],
        );
        assert_eq!(plan, ListPlan::Refresh { rows: vec![1] });
        assert_eq!(
            state.ids(),
            before,
            "a new child never inserts a top-level row"
        );
        assert_eq!(state.ids().len(), 2);
        let burst = state
            .row(1)
            .and_then(|row| row.burst.as_ref())
            .expect("burst");
        assert_eq!(burst.file_count, 2);
        assert_eq!(burst.files, vec!["r1", "r2"]);
    }

    #[test]
    fn a_running_shell_keeps_identity_across_output_revisions() {
        let key = session("ses_a");
        let mut shell = Arc::try_unwrap(item("msg_shell", 1)).expect("single owner");
        shell.kind = ItemKind::Shell;
        shell.status = ItemStatus::Running;
        shell.heading = "cargo watch".into();
        shell.shell_id = Some("sh_watch".into());
        let shell_session = shell.session.clone();
        let shell = Arc::new(shell);
        let mut state = TranscriptState::new();
        state.apply(
            Some(&conversation(key.clone(), vec![shell.clone()])),
            CallDetail::Grouped,
            &[],
        );
        let id = state.ids()[0].clone();
        let first = state.row(0).map(|row| row.content_rev);
        assert!(state.is_expanded(&TranscriptItemId::from_encoded("msg_shell")));

        let plan = state.apply(
            Some(&conversation(key.clone(), vec![shell])),
            CallDetail::Grouped,
            &[runtime::ShellOutputView {
                session: shell_session,
                shell_id: "sh_watch".into(),
                tail: "one\ntwo\nthree\n".into(),
                cursor: 14,
                size: 14,
                truncated: false,
            }],
        );
        assert_eq!(state.ids()[0], id);
        assert!(matches!(plan, ListPlan::Refresh { .. }));
        assert_ne!(state.row(0).map(|row| row.content_rev), first);
        assert_eq!(
            state.row(0).map(|row| row.shell_tail.clone()),
            Some(vec!["one".into(), "two".into(), "three".into()])
        );

        // A manual collapse survives the next output poll.
        let shell_id = TranscriptItemId::from_encoded("msg_shell");
        state.toggle_expanded(&shell_id);
        assert!(!state.is_expanded(&shell_id));
        state.apply(
            Some(&conversation(
                key,
                vec![Arc::new(TranscriptItem {
                    level: None,
                    background: None,
                    id: shell_id.clone(),
                    session: session("ses_a"),
                    message: None,
                    item: row_item(),
                    kind: ItemKind::Shell,
                    heading: "cargo watch".into(),
                    body: String::new(),
                    status: ItemStatus::Running,
                    content_rev: 2,
                    truncated: false,
                    has_full_content: true,
                    shell_id: Some("sh_watch".into()),
                    model: None,
                    children: Vec::new(),
                    diffs: Vec::new(),
                    created_ms: None,
                    duration_ms: None,
                    exit_code: None,
                    shell_end: None,
                    marker: None,
                })],
            )),
            CallDetail::Grouped,
            &[],
        );
        assert!(!state.is_expanded(&shell_id));
    }

    #[test]
    fn live_output_changes_only_the_shell_row() {
        let key = session("ses_a");
        let mut shell = Arc::try_unwrap(item("msg_shell", 1)).expect("single owner");
        shell.kind = ItemKind::Shell;
        shell.status = ItemStatus::Running;
        shell.heading = "cargo watch".into();
        shell.shell_id = Some("sh_watch".into());
        let shell_session = shell.session.clone();
        let shell = Arc::new(shell);
        let mut state = TranscriptState::new();
        state.apply(
            Some(&conversation(
                key.clone(),
                vec![item("msg_a", 1), shell.clone()],
            )),
            CallDetail::Grouped,
            &[],
        );
        let plan = state.apply(
            Some(&conversation(key, vec![item("msg_a", 1), shell])),
            CallDetail::Grouped,
            &[runtime::ShellOutputView {
                session: shell_session,
                shell_id: "sh_watch".into(),
                tail: "line\n".into(),
                cursor: 5,
                size: 5,
                truncated: false,
            }],
        );
        assert_eq!(plan, ListPlan::Refresh { rows: vec![1] });
    }

    fn shell_item(id: &str, shell_id: &str) -> Arc<TranscriptItem> {
        let mut shell = Arc::try_unwrap(item(id, 1)).expect("single owner");
        shell.kind = ItemKind::Shell;
        shell.status = ItemStatus::Running;
        shell.heading = "cargo watch".into();
        shell.shell_id = Some(shell_id.to_owned());
        Arc::new(shell)
    }

    fn shell_view(
        session: &SessionKey,
        shell_id: &str,
        cursor: u64,
        tail: &str,
    ) -> runtime::ShellOutputView {
        runtime::ShellOutputView {
            session: session.clone(),
            shell_id: shell_id.to_owned(),
            tail: tail.to_owned(),
            cursor,
            size: cursor,
            truncated: false,
        }
    }

    #[test]
    fn shell_update_rebuilds_only_the_last_row_in_a_long_session() {
        let key = session("ses_a");
        let shell = shell_item("msg_shell", "sh_watch");
        let shell_session = shell.session.clone();
        let mut items: Vec<_> = (0..500)
            .map(|index| item(&format!("msg_{index}"), 1))
            .collect();
        items.push(shell.clone());
        let mut state = TranscriptState::new();
        state.apply(
            Some(&conversation(key.clone(), items.clone())),
            CallDetail::Grouped,
            &[],
        );
        let plan = state.apply(
            Some(&conversation(key.clone(), items)),
            CallDetail::Grouped,
            &[shell_view(&shell_session, "sh_watch", 10, "grew\n")],
        );
        assert_eq!(plan, ListPlan::Refresh { rows: vec![500] });
        assert_eq!(state.rows_rebuilt_last(), 1);
    }

    #[test]
    fn middle_shell_change_rebuilds_from_that_shell_onward_only() {
        let key = session("ses_a");
        let shell = shell_item("msg_shell", "sh_mid");
        let shell_session = shell.session.clone();
        let items = vec![item("msg_before", 1), shell.clone(), item("msg_after", 1)];
        let mut state = TranscriptState::new();
        state.apply(
            Some(&conversation(key.clone(), items.clone())),
            CallDetail::Grouped,
            &[],
        );
        let before = state.row(0).cloned();
        let shell_before = state.row(1).map(|row| row.content_rev);
        let plan = state.apply(
            Some(&conversation(key.clone(), items)),
            CallDetail::Grouped,
            &[shell_view(&shell_session, "sh_mid", 5, "mid\n")],
        );
        assert_eq!(plan, ListPlan::Refresh { rows: vec![1] });
        assert!(Arc::ptr_eq(
            before.as_ref().expect("row"),
            state.row(0).expect("row")
        ));
        assert_ne!(state.row(1).map(|row| row.content_rev), shell_before);
        assert_eq!(state.rows_rebuilt_last(), 2, "shell plus the row after it");
    }

    #[test]
    fn unchanged_shell_with_no_item_change_is_a_no_op() {
        let key = session("ses_a");
        let shell = shell_item("msg_shell", "sh_watch");
        let shell_session = shell.session.clone();
        let items = vec![item("msg_a", 1), shell];
        let mut state = TranscriptState::new();
        let views = vec![shell_view(&shell_session, "sh_watch", 5, "same\n")];
        state.apply(
            Some(&conversation(key.clone(), items.clone())),
            CallDetail::Grouped,
            &views,
        );
        let plan = state.apply(Some(&conversation(key, items)), CallDetail::Grouped, &views);
        assert_eq!(plan, ListPlan::None);
        assert_eq!(state.rows_rebuilt_last(), 0);
    }

    #[test]
    fn switching_detailed_still_forces_a_full_rebuild_with_shells_live() {
        let key = session("ses_a");
        let shell = shell_item("msg_shell", "sh_watch");
        let shell_session = shell.session.clone();
        let items = vec![item("msg_a", 1), shell];
        let mut state = TranscriptState::new();
        let views = vec![shell_view(&shell_session, "sh_watch", 5, "same\n")];
        state.apply(
            Some(&conversation(key.clone(), items.clone())),
            CallDetail::Grouped,
            &views,
        );
        state.apply(
            Some(&conversation(key, items)),
            CallDetail::Itemized,
            &views,
        );
        assert_eq!(state.rows_rebuilt_last(), 2);
    }

    /// Ignored benchmark: 200 shell-output updates against a 2,000-item
    /// session. Run with `--ignored --nocapture` and compare against the
    /// pre-A3 full-rebuild numbers recorded in the commit.
    #[test]
    #[ignore = "a measurement, not a check"]
    fn bench_shell_updates_2000_items() {
        let key = session("ses_a");
        let shell = shell_item("msg_shell", "sh_watch");
        let shell_session = shell.session.clone();
        let mut items: Vec<_> = (0..2_000)
            .map(|index| item(&format!("msg_{index}"), 1))
            .collect();
        items.push(shell);
        let mut state = TranscriptState::new();
        let started = std::time::Instant::now();
        for cursor in 1..=200u64 {
            let views = vec![shell_view(&shell_session, "sh_watch", cursor, "grew\n")];
            state.apply(
                Some(&conversation(key.clone(), items.clone())),
                CallDetail::Grouped,
                &views,
            );
        }
        eprintln!(
            "200 shell updates over 2,000 items: {:?} ({:?}/update, rebuilt_last={})",
            started.elapsed(),
            started.elapsed() / 200,
            state.rows_rebuilt_last()
        );
    }

    #[test]
    fn switching_verbosity_preserves_expansion_and_canonical_anchor() {
        let key = session("ses_a");
        let mut state = TranscriptState::new();
        state.apply(
            Some(&conversation(
                key.clone(),
                vec![item("msg_a", 1), reasoning("r1"), item("msg_b", 1)],
            )),
            CallDetail::Grouped,
            &[],
        );
        let anchor = state
            .canonical_for_row(1)
            .expect("compact content row anchor");
        let reason = TranscriptItemId::from_encoded("r1");
        // Reasoning is hidden in Compact, so explain why the canonical source
        // for row 1 is not reasoning; the anchor must still resolve after the
        // mode switch.
        assert_ne!(anchor, reason);
        let index_before = state.row_index_for(&anchor).expect("anchor row");

        let plan = state.apply(
            Some(&conversation(
                key.clone(),
                vec![item("msg_a", 1), reasoning("r1"), item("msg_b", 1)],
            )),
            CallDetail::Itemized,
            &[],
        );
        assert!(matches!(plan, ListPlan::Replace { .. }));
        assert_eq!(state.row_index_for(&anchor), Some(index_before + 1));
        assert_eq!(kinds(&state).len(), 3);

        let plan = state.apply(
            Some(&conversation(
                key.clone(),
                vec![item("msg_a", 1), reasoning("r1"), item("msg_b", 1)],
            )),
            CallDetail::Grouped,
            &[],
        );
        assert!(matches!(plan, ListPlan::Replace { .. }));
        assert_eq!(state.row_index_for(&anchor), Some(index_before));
    }

    #[test]
    fn reconciliation_reconstructs_identical_presentation_ids() {
        let session = projection::fixture_session();
        let mut store = conversations::ConversationStore::new(session.clone());
        store
            .apply_snapshot(
                store.snapshot_ticket(),
                projection::fixture_messages().expect("fixture"),
            )
            .expect("same session");
        let mut projected = projection::Projection::new(session.clone());
        projected.refresh(&store);
        let active = conversation(session, projected.items().to_vec());

        let mut first = TranscriptState::new();
        first.apply(Some(&active), CallDetail::Grouped, &[]);
        let mut second = TranscriptState::new();
        second.apply(Some(&active), CallDetail::Grouped, &[]);
        assert_eq!(first.ids(), second.ids());
        let first_revs: Vec<u64> = (0..first.ids().len())
            .filter_map(|index| first.row(index).map(|row| row.content_rev))
            .collect();
        let second_revs: Vec<u64> = (0..second.ids().len())
            .filter_map(|index| second.row(index).map(|row| row.content_rev))
            .collect();
        assert_eq!(first_revs, second_revs);
    }

    #[test]
    fn desktop_replays_the_shared_fixture_in_canonical_order() {
        let messages = projection::fixture_messages().expect("fixture decodes");
        let trace = projection::replay(messages, &[]).expect("canonical replay");
        assert_eq!(trace.shape, projection::expected_shape());
        assert!(projection::conformance_errors(&trace).is_empty());

        let faults = [
            projection::PlaybackFault::Duplicate { index: 2, times: 3 },
            projection::PlaybackFault::Reorder { from: 3, to: 0 },
        ];
        let repaired =
            projection::replay(projection::fixture_messages().expect("fixture"), &faults)
                .expect("reconciled replay");
        assert_eq!(repaired, trace);
    }

    fn with_kind(value: Arc<TranscriptItem>, kind: ItemKind) -> Arc<TranscriptItem> {
        let mut value = Arc::try_unwrap(value).expect("single owner");
        value.kind = kind;
        Arc::new(value)
    }

    /// One long turn: prose, reasoning, 8 tool children (reads, searches,
    /// shell/code, two edits, delegation and a failure), and a server shell.
    fn realistic_turn() -> Vec<Arc<TranscriptItem>> {
        vec![
            with_kind(item("u1", 1), ItemKind::UserText),
            reasoning("r1"),
            item("a1", 1),
            group(
                "g1",
                vec![
                    child(
                        "c1",
                        harness_api::ToolKind::Read,
                        "read",
                        ItemStatus::Completed,
                    ),
                    child(
                        "c2",
                        harness_api::ToolKind::Search,
                        "grep",
                        ItemStatus::Completed,
                    ),
                    child(
                        "c3",
                        harness_api::ToolKind::Shell,
                        "bash",
                        ItemStatus::Completed,
                    ),
                    child(
                        "c4",
                        harness_api::ToolKind::Code,
                        "execute",
                        ItemStatus::Completed,
                    ),
                    edit("e1", "src/app.rs", 16),
                    edit("e2", "crates/foo.rs", 4),
                    child(
                        "d1",
                        harness_api::ToolKind::Delegate,
                        "task",
                        ItemStatus::Completed,
                    ),
                    child(
                        "x1",
                        harness_api::ToolKind::Read,
                        "read",
                        ItemStatus::Failed,
                    ),
                ],
            ),
            with_kind(item("s1", 1), ItemKind::Shell),
        ]
    }

    fn project_turn(detailed: bool) -> TranscriptState {
        let mut state = TranscriptState::new();
        state.apply(
            Some(&conversation(session("ses_a"), realistic_turn())),
            call_detail(detailed),
            &[],
        );
        state
    }

    #[test]
    fn compact_reports_outcomes_without_reasoning_or_protocol_rows() {
        let state = project_turn(false);
        assert_eq!(
            kinds(&state),
            vec![
                PresentationKind::Content,
                PresentationKind::Content,
                PresentationKind::Routine,
                PresentationKind::Activity,
                PresentationKind::Routine,
                PresentationKind::Shell,
            ]
        );
        // Reasoning is absent, and it did not split the burst.
        assert!(state
            .row_index_for(&TranscriptItemId::from_encoded("r1"))
            .is_none());
        let burst = state
            .row(2)
            .and_then(|row| row.burst.as_ref())
            .expect("burst");
        assert_eq!(burst.file_count, 1);
        assert_eq!(burst.command_count, 2);
        assert_eq!(burst.changes.len(), 2);
        assert_eq!(burst.files, vec!["c1"]);
        // The delegate is its own boundary; the trailing failure stays inside
        // the next activity box instead of becoming a separate row.
        assert_eq!(state.row(3).map(|row| row.children.len()), Some(1));
        let trailing = state
            .row(4)
            .and_then(|row| row.burst.as_ref())
            .expect("trailing burst");
        assert_eq!(trailing.failures.len(), 1);
        assert_eq!(state.row(4).map(|row| row.status), Some(ItemStatus::Failed));
    }

    #[test]
    fn detailed_is_the_same_activity_box_with_ordered_children() {
        let state = project_turn(true);
        // Prose, reasoning, prose, Activity box, delegate, trailing box,
        // server shell. No tool child is a top-level row.
        assert_eq!(state.ids().len(), 7);
        let boxes: Vec<_> = (0..state.ids().len())
            .filter_map(|index| state.row(index))
            .filter(|row| row.kind == PresentationKind::Routine)
            .collect();
        assert_eq!(boxes.len(), 2);
        let row = boxes[0];
        assert_eq!(row.children.len(), 6);
        let expected = ["c1", "c2", "c3", "c4", "e1", "e2"];
        for (position, child) in row.children.iter().enumerate() {
            assert_eq!(child.id.as_str(), expected[position]);
            assert!(
                row.sources.iter().any(|source| source == &child.id),
                "child {} is a source of the box",
                child.id
            );
        }
        assert_eq!(boxes[1].children.len(), 1);
        assert_eq!(boxes[1].children[0].id.as_str(), "x1");
        // Delegation stays its own semantic row; reasoning stays subordinate.
        assert_eq!(
            kinds(&state)
                .into_iter()
                .filter(|kind| *kind == PresentationKind::Activity)
                .count(),
            1
        );
        assert!(state
            .row_index_for(&TranscriptItemId::from_encoded("r1"))
            .is_some());
    }

    #[test]
    fn running_work_stays_inside_the_box_and_completion_keeps_its_identity() {
        let key = session("ses_a");
        let mut state = TranscriptState::new();
        state.apply(
            Some(&conversation(
                key.clone(),
                vec![
                    item("msg_a", 1),
                    group(
                        "g1",
                        vec![
                            child(
                                "r1",
                                harness_api::ToolKind::Read,
                                "read",
                                ItemStatus::Completed,
                            ),
                            child(
                                "w1",
                                harness_api::ToolKind::Shell,
                                "bash",
                                ItemStatus::Running,
                            ),
                        ],
                    ),
                ],
            )),
            CallDetail::Grouped,
            &[],
        );
        let ids = state.ids().to_vec();
        let running_rev = state.row(1).map(|row| row.content_rev);
        let burst = state
            .row(1)
            .and_then(|row| row.burst.as_ref())
            .expect("burst");
        assert_eq!(burst.running.len(), 1);
        assert_eq!(burst.running[0].id.as_str(), "w1");
        assert_eq!(
            state.row(1).map(|row| row.status),
            Some(ItemStatus::Running)
        );

        let plan = state.apply(
            Some(&conversation(
                key,
                vec![
                    item("msg_a", 1),
                    group(
                        "g1",
                        vec![
                            child(
                                "r1",
                                harness_api::ToolKind::Read,
                                "read",
                                ItemStatus::Completed,
                            ),
                            child(
                                "w1",
                                harness_api::ToolKind::Shell,
                                "bash",
                                ItemStatus::Completed,
                            ),
                        ],
                    ),
                ],
            )),
            CallDetail::Grouped,
            &[],
        );
        assert_eq!(
            state.ids(),
            ids,
            "running to completed never changes the row set"
        );
        assert_eq!(plan, ListPlan::Refresh { rows: vec![1] });
        assert_ne!(state.row(1).map(|row| row.content_rev), running_rev);
        let burst = state
            .row(1)
            .and_then(|row| row.burst.as_ref())
            .expect("burst");
        assert!(burst.running.is_empty());
        assert_eq!(burst.command_count, 1);
    }

    #[test]
    fn an_assistant_reply_closes_the_burst_and_starts_the_next_one() {
        let key = session("ses_a");
        let mut state = TranscriptState::new();
        state.apply(
            Some(&conversation(
                key,
                vec![
                    item("msg_a", 1),
                    group(
                        "g1",
                        vec![child(
                            "c1",
                            harness_api::ToolKind::Read,
                            "read",
                            ItemStatus::Completed,
                        )],
                    ),
                    item("msg_b", 1),
                    group(
                        "g2",
                        vec![child(
                            "c2",
                            harness_api::ToolKind::Search,
                            "grep",
                            ItemStatus::Completed,
                        )],
                    ),
                ],
            )),
            CallDetail::Grouped,
            &[],
        );
        assert_eq!(
            kinds(&state),
            vec![
                PresentationKind::Content,
                PresentationKind::Routine,
                PresentationKind::Content,
                PresentationKind::Routine,
            ]
        );
        assert_eq!(
            state.row(1).map(|row| row.id.to_string()).as_deref(),
            Some("routine:c1")
        );
        assert_eq!(
            state.row(3).map(|row| row.id.to_string()).as_deref(),
            Some("routine:c2")
        );
    }

    #[test]
    fn switching_modes_changes_the_presentation_set_not_the_conversation() {
        let mut state = project_turn(false);
        let key = state.session().expect("projected session").clone();
        let compact_ids = state.ids().to_vec();
        let anchor = TranscriptItemId::from_encoded("a1");
        let anchor_before = state.row_index_for(&anchor).expect("compact anchor");

        let plan = state.apply(
            Some(&conversation(key.clone(), realistic_turn())),
            CallDetail::Itemized,
            &[],
        );
        assert!(matches!(plan, ListPlan::Replace { .. }));
        assert_ne!(
            state.ids(),
            compact_ids,
            "mode switch is a semantic row change"
        );
        assert_eq!(state.row_index_for(&anchor), Some(anchor_before + 1));

        state.apply(
            Some(&conversation(key, realistic_turn())),
            CallDetail::Grouped,
            &[],
        );
        assert_eq!(state.ids(), compact_ids, "Compact rows return unchanged");
        assert_eq!(state.row_index_for(&anchor), Some(anchor_before));
    }
    #[test]
    fn interruption_marker_shows_in_compact_and_detailed() {
        let key = session("ses_a");
        let items = vec![
            item("msg_a", 1),
            interrupted_marker("msg_interrupt"),
            item("msg_b", 1),
        ];
        let mut compact = TranscriptState::new();
        compact.apply(
            Some(&conversation(key.clone(), items.clone())),
            CallDetail::Grouped,
            &[],
        );
        assert_eq!(
            kinds(&compact),
            vec![
                PresentationKind::Content,
                PresentationKind::Content,
                PresentationKind::Content,
            ]
        );
        assert!(compact
            .row_index_for(&TranscriptItemId::from_encoded("msg_interrupt"))
            .is_some());

        let mut detailed_state = TranscriptState::new();
        detailed_state.apply(Some(&conversation(key, items)), CallDetail::Itemized, &[]);
        assert!(detailed_state
            .row_index_for(&TranscriptItemId::from_encoded("msg_interrupt"))
            .is_some());
    }

    #[test]
    fn background_result_shows_in_compact_and_other_system_markers_stay_detailed_only() {
        let key = session("ses_a");
        let items = vec![
            item("msg_a", 1),
            background_result("msg_bg"),
            item("msg_b", 1),
        ];
        let mut compact = TranscriptState::new();
        compact.apply(
            Some(&conversation(key.clone(), items.clone())),
            CallDetail::Grouped,
            &[],
        );
        assert!(compact
            .row_index_for(&TranscriptItemId::from_encoded("msg_bg"))
            .is_some());
        let mut detailed_state = TranscriptState::new();
        detailed_state.apply(
            Some(&conversation(key.clone(), items)),
            CallDetail::Itemized,
            &[],
        );
        assert!(detailed_state
            .row_index_for(&TranscriptItemId::from_encoded("msg_bg"))
            .is_some());

        // An ordinary System marker without the typed marker keeps
        // its detailed-only behavior exactly.
        let items = vec![
            item("msg_a", 1),
            plain_system("msg_plain_system"),
            item("msg_b", 1),
        ];
        let mut compact = TranscriptState::new();
        compact.apply(
            Some(&conversation(key.clone(), items.clone())),
            CallDetail::Grouped,
            &[],
        );
        assert!(compact
            .row_index_for(&TranscriptItemId::from_encoded("msg_plain_system"))
            .is_none());
        let mut detailed_state = TranscriptState::new();
        detailed_state.apply(Some(&conversation(key, items)), CallDetail::Itemized, &[]);
        assert!(detailed_state
            .row_index_for(&TranscriptItemId::from_encoded("msg_plain_system"))
            .is_some());
    }

    #[test]
    fn ordinary_markers_stay_detailed_only() {
        let key = session("ses_a");
        let items = vec![
            item("msg_a", 1),
            plain_marker("msg_plain"),
            item("msg_b", 1),
        ];
        let mut compact = TranscriptState::new();
        compact.apply(
            Some(&conversation(key.clone(), items.clone())),
            CallDetail::Grouped,
            &[],
        );
        assert!(compact
            .row_index_for(&TranscriptItemId::from_encoded("msg_plain"))
            .is_none());
        let mut detailed_state = TranscriptState::new();
        detailed_state.apply(Some(&conversation(key, items)), CallDetail::Itemized, &[]);
        assert!(detailed_state
            .row_index_for(&TranscriptItemId::from_encoded("msg_plain"))
            .is_some());
    }

    fn output_shell_item(id: &str, shell_id: &str, status: ItemStatus) -> Arc<TranscriptItem> {
        let mut shell = Arc::try_unwrap(item(id, 1)).expect("single owner");
        shell.kind = ItemKind::Shell;
        shell.status = status;
        shell.heading = format!("shell {shell_id}");
        shell.shell_id = Some(shell_id.to_owned());
        shell.body = "one\ntwo\nthree\n".into();
        Arc::new(shell)
    }

    fn long_session_with_shells() -> Vec<Arc<TranscriptItem>> {
        let mut items = Vec::with_capacity(2_000);
        let mut shells = 0usize;
        for index in 0..2_000 {
            if index % 6 == 0 && shells < 300 {
                items.push(output_shell_item(
                    &format!("msg_{index}"),
                    &format!("sh_{index}"),
                    ItemStatus::Running,
                ));
                shells += 1;
            } else {
                items.push(item(&format!("msg_{index}"), 1));
            }
        }
        assert_eq!(shells, 300);
        assert_eq!(
            items.last().map(|last| last.kind),
            Some(ItemKind::AssistantText)
        );
        items
    }

    #[test]
    #[ignore = "a measurement, not a check"]
    fn bench_transcript_updates_with_many_shells() {
        use std::time::Duration;
        use std::time::Instant;

        let key = session("ses_a");
        let items = long_session_with_shells();
        let mut state = TranscriptState::new();
        state.apply(
            Some(&conversation(key.clone(), items.clone())),
            CallDetail::Grouped,
            &[],
        );

        let last_index = items.len() - 1;
        let base_last = items[last_index].as_ref().clone();
        let mut text_elapsed = Duration::ZERO;
        for step in 1..=200u64 {
            let mut next_items = items.clone();
            let mut last = base_last.clone();
            last.body.push_str(&format!(" appending {step}"));
            last.content_rev = 1 + step;
            next_items[last_index] = Arc::new(last);
            let active = conversation(key.clone(), next_items);
            let started = Instant::now();
            state.apply(Some(&active), CallDetail::Grouped, &[]);
            text_elapsed += started.elapsed();
        }
        eprintln!(
            "last-item text update (2,000 items, 300 shells): {:.3} ms/update",
            text_elapsed.as_secs_f64() * 1000.0 / 200.0
        );
        assert_eq!(state.rows_rebuilt_last(), 1);

        let shell_position = 1_794;
        let shell_item = &items[shell_position];
        assert_eq!(shell_item.kind, ItemKind::Shell);
        let shell_id = shell_item.shell_id.clone().expect("shell id");
        let shell_session = shell_item.session.clone();
        let mut state = TranscriptState::new();
        let initial_views = vec![shell_view(&shell_session, &shell_id, 0, "")];
        state.apply(
            Some(&conversation(key.clone(), items.clone())),
            CallDetail::Grouped,
            &initial_views,
        );
        let mut shell_elapsed = Duration::ZERO;
        for cursor in 1..=200u64 {
            let views = vec![shell_view(
                &shell_session,
                &shell_id,
                cursor,
                &format!("line {cursor}\n"),
            )];
            let active = conversation(key.clone(), items.clone());
            let started = Instant::now();
            state.apply(Some(&active), CallDetail::Grouped, &views);
            shell_elapsed += started.elapsed();
        }
        eprintln!(
            "shell output update near end (2,000 items, 300 shells): {:.3} ms/update",
            shell_elapsed.as_secs_f64() * 1000.0 / 200.0
        );
        assert_eq!(state.rows_rebuilt_last(), 206);
    }

    struct IncrementalRng(u64);

    impl IncrementalRng {
        fn new(seed: u64) -> Self {
            Self(seed)
        }

        fn next(&mut self) -> u64 {
            let mut value = self.0;
            value ^= value >> 12;
            value ^= value << 25;
            value ^= value >> 27;
            self.0 = value;
            value.wrapping_mul(0x2545_f491_4f6c_dd1d)
        }

        fn below(&mut self, bound: usize) -> usize {
            (self.next() % bound as u64) as usize
        }
    }

    fn comparison_item(
        key: &SessionKey,
        id: &str,
        choice: usize,
        rng: &mut IncrementalRng,
    ) -> Arc<TranscriptItem> {
        let mut value = Arc::try_unwrap(item(id, 1)).expect("single owner");
        value.session = key.clone();
        match choice {
            0 => {
                value.kind = ItemKind::Shell;
                value.status = if rng.below(2) == 0 {
                    ItemStatus::Running
                } else {
                    ItemStatus::Completed
                };
                value.heading = format!("shell {id}");
                value.shell_id = Some(format!("sh_{}", rng.below(12)));
                value.body = "output\n".into();
            }
            1 => {
                value.kind = ItemKind::ToolGroup;
                value.status = ItemStatus::Completed;
                value.heading = "group".into();
                value.body.clear();
                let mut call = child(
                    &format!("{id}_child"),
                    harness_api::ToolKind::Delegate,
                    "task",
                    ItemStatus::Completed,
                );
                call.delegate = Some(harness_api::DelegateLaunch {
                    child_session: Some(format!("child_{}", rng.below(6))),
                    background: rng.below(2) == 0,
                });
                value.children = vec![call];
            }
            2 => {
                value.kind = ItemKind::System;
                value.status = ItemStatus::None;
                value.marker = Some(projection::MarkerKind::BackgroundResult);
                value.body = "Background agent scout finished.".into();
                value.background = Some(harness_api::BackgroundResult {
                    agent: "scout".into(),
                    session: Some(format!("child_{}", rng.below(6))),
                    outcome: comparison_outcome(rng),
                    summary: None,
                });
            }
            _ => {}
        }
        Arc::new(value)
    }

    fn comparison_outcome(rng: &mut IncrementalRng) -> harness_api::BackgroundOutcome {
        match rng.below(4) {
            0 => harness_api::BackgroundOutcome::Succeeded,
            1 => harness_api::BackgroundOutcome::Failed,
            2 => harness_api::BackgroundOutcome::Running,
            _ => harness_api::BackgroundOutcome::Cancelled,
        }
    }

    fn comparison_items(
        key: &SessionKey,
        count: usize,
        rng: &mut IncrementalRng,
        next_id: &mut usize,
    ) -> Vec<Arc<TranscriptItem>> {
        let mut items = Vec::with_capacity(count);
        for index in 0..count {
            let id = format!("msg_{}", *next_id);
            *next_id += 1;
            let choice = if index % 5 == 0 {
                0
            } else if index % 7 == 3 {
                1
            } else if index % 11 == 4 {
                2
            } else {
                3
            };
            items.push(comparison_item(key, &id, choice, rng));
        }
        items
    }

    fn presentation_snapshot(state: &TranscriptState) -> (usize, Vec<PresentationId>, Vec<String>) {
        let rows = (0..state.ids().len())
            .map(|index| format!("{:?}", state.row(index)))
            .collect();
        (state.running_shells(), state.ids().to_vec(), rows)
    }

    #[test]
    fn random_updates_match_a_full_rebuild() {
        let mut rng = IncrementalRng::new(0x5eed_1234_9876_abcd);
        let mut next_id = 0usize;
        let mut session_counter = 0usize;
        let mut key = session("ses_0");
        let mut items = comparison_items(&key, 80, &mut rng, &mut next_id);
        let mut views: Vec<runtime::ShellOutputView> = Vec::new();
        let mut state = TranscriptState::new();
        state.apply(
            Some(&conversation(key.clone(), items.clone())),
            CallDetail::Grouped,
            &views,
        );
        let mut counts = [0usize; 7];
        for step in 0..300 {
            let action = rng.below(7);
            counts[action] += 1;
            match action {
                0 => {
                    if items.is_empty() {
                        let id = format!("msg_{next_id}");
                        next_id += 1;
                        items.push(comparison_item(&key, &id, 2, &mut rng));
                    }
                    let last = items.len() - 1;
                    let mut value = items[last].as_ref().clone();
                    value.body.push_str(&format!(" tail {step}"));
                    value.content_rev = value.content_rev.wrapping_add(1);
                    items[last] = Arc::new(value);
                }
                1 => {
                    let id = format!("msg_{next_id}");
                    next_id += 1;
                    let choice = match rng.below(6) {
                        0 => 0,
                        1 => 0,
                        2 => 1,
                        3 => 1,
                        4 => 2,
                        _ => 3,
                    };
                    items.push(comparison_item(&key, &id, choice, &mut rng));
                }
                2 => {
                    let shells: Vec<usize> = items
                        .iter()
                        .enumerate()
                        .filter(|(_, value)| {
                            value.kind == ItemKind::Shell && value.shell_id.is_some()
                        })
                        .map(|(index, _)| index)
                        .collect();
                    if !shells.is_empty() {
                        let position = shells[rng.below(shells.len())];
                        let shell = &items[position];
                        let shell_id = shell.shell_id.clone().expect("filtered shell");
                        let shell_session = shell.session.clone();
                        let existing = views.iter().position(|view| {
                            view.session == shell_session && view.shell_id == shell_id
                        });
                        if rng.below(4) == 0 {
                            if let Some(found) = existing {
                                views.remove(found);
                            }
                        } else {
                            let cursor = existing.map_or(0, |index| views[index].cursor)
                                + 1
                                + rng.next() % 5;
                            let view = runtime::ShellOutputView {
                                session: shell_session,
                                shell_id,
                                tail: format!("output {cursor}\n"),
                                cursor,
                                size: cursor + rng.next() % 3,
                                truncated: rng.below(5) == 0,
                            };
                            if let Some(found) = existing {
                                views[found] = view;
                            } else {
                                views.push(view);
                            }
                        }
                    }
                }
                3 => {
                    let running: Vec<usize> = items
                        .iter()
                        .enumerate()
                        .filter(|(_, value)| {
                            value.kind == ItemKind::Shell && value.status == ItemStatus::Running
                        })
                        .map(|(index, _)| index)
                        .collect();
                    if !running.is_empty() {
                        let position = running[rng.below(running.len())];
                        let mut value = items[position].as_ref().clone();
                        value.status = ItemStatus::Completed;
                        value.content_rev = value.content_rev.wrapping_add(1);
                        if let Some(shell_id) = &value.shell_id {
                            if let Some(found) = views.iter().position(|view| {
                                view.session == value.session && &view.shell_id == shell_id
                            }) {
                                views.remove(found);
                            }
                        }
                        items[position] = Arc::new(value);
                    }
                }
                4 => {
                    if !items.is_empty() {
                        let position = rng.below(items.len());
                        let mut value = items[position].as_ref().clone();
                        value.body = format!("changed at {step}");
                        value.content_rev = value.content_rev.wrapping_add(7);
                        if let Some(result) = &mut value.background {
                            result.outcome = comparison_outcome(&mut rng);
                        }
                        items[position] = Arc::new(value);
                    }
                }
                5 => {
                    if items.len() > 4 {
                        let count = 1 + rng.below(3);
                        let keep = items.len().saturating_sub(count).max(1);
                        items.truncate(keep);
                    }
                }
                _ => {
                    session_counter += 1;
                    key = session(&format!("ses_{session_counter}"));
                    let count = 10 + rng.below(20);
                    items = comparison_items(&key, count, &mut rng, &mut next_id);
                    views.clear();
                }
            }
            let active = conversation(key.clone(), items.clone());
            state.apply(Some(&active), CallDetail::Grouped, &views);
            let mut fresh = TranscriptState::new();
            fresh.apply(Some(&active), CallDetail::Grouped, &views);
            assert_eq!(
                presentation_snapshot(&state),
                presentation_snapshot(&fresh),
                "update {step} (action {action}) diverged from a full rebuild"
            );
        }
        assert!(
            counts.iter().all(|count| *count > 0),
            "every update kind must be exercised: {counts:?}"
        );
    }
}
