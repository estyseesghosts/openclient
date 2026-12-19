//! Semantic transcript projection.
//!
//! This layer depends on canonical conversation state and on nothing
//! renderer-specific. It produces stable item identities, bounded inline
//! previews and a change set, so a renderer updates only affected rows.
//!
//! The root is declarations and reexports: semantic types live in `model`,
//! the projector in `projector`, and concern-specific helpers in their own
//! leaf modules.

mod conformance;
mod expansion;
mod inspection;
mod model;
mod navigation;
mod preview;
mod projector;
mod rows;
mod search;
mod todo;
mod tools;
mod viewport;

pub use conformance::conformance_errors;
pub use conformance::expected_shape;
pub use conformance::fixture_messages;
pub use conformance::fixture_session;
pub use conformance::replay;
pub use conformance::trace;
pub use conformance::ConformanceTrace;
pub use conformance::PlaybackFault;
pub use expansion::ExpansionSet;
pub use inspection::inspect_item;
pub use model::ChangeSet;
pub use model::ItemKind;
pub use model::ItemStatus;
pub use model::MarkerKind;
pub use model::ShellEnd;
pub use model::TranscriptItem;
pub use model::TranscriptItemId;
pub use model::INLINE_PREVIEW_CHARS;
pub use navigation::copy_message;
pub use navigation::copy_row_summary;
pub use navigation::next_user_prompt;
pub use navigation::previous_user_prompt;
pub use projector::assistant_text_id;
pub use projector::idle_marker_id;
pub use projector::shell_id_for_item;
pub use projector::Projection;
pub use responses::HistoryWindow;
pub use rows::Iter as RowIter;
pub use rows::TranscriptRows;
pub use rows::ROW_CHUNK;
pub use search::search_transcript;
pub use search::search_transcript_rows;
pub use search::SearchField;
pub use search::SearchHit;
pub use todo::TodoItem;
pub use todo::TodoStatus;
pub use tools::background_status;
pub use tools::sanitize_terminal_text;
pub use tools::summarize;
pub use tools::DiffLine;
pub use tools::DiffLineKind;
pub use tools::DiffPreview;
pub use tools::ToolCategory;
pub use tools::ToolChild;
pub use usage::ModelContextLimit;
pub use usage::Staleness;
pub use usage::TurnUsage;
pub use viewport::RowMetric;
pub use viewport::ScrollAnchor;
pub use viewport::ScrollMode;
pub use viewport::Viewport;
pub use viewport::ViewportConfig;
pub use viewport::ViewportStore;
pub use viewport::VirtualRows;

/// Usage figures read from canonical messages.
pub mod copy;
pub mod responses;
pub mod usage;
