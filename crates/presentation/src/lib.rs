//! Portable transcript presentation semantics.
//!
//! `projection` answers *what canonical semantic items exist*. This crate
//! answers *how a user-facing client groups those items into rows*: compact
//! routine summaries, change summaries, running work, shells and detailed
//! chronology. It owns stable presentation identities, content revisions,
//! expansion and inspector-selection state, and the semantic reconciliation
//! result (`ListPlan`).
//!
//! It deliberately has **no** GPUI, Silvestris or Makepad dependency. A
//! renderer keeps the framework list state, pixels, focus, mouse behaviour and
//! scroll handles; it translates a [`ListPlan`] into its own list operations.
//! Android and a future Margarita can consume the same rows without importing a
//! desktop toolkit.
//!
//! The module is an implementation detail of the crate: only the semantic API
//! is reexported here.

mod transcript;

pub use transcript::row_nodes;
pub use transcript::ActivityBurst;
pub use transcript::ActivityFailure;
pub use transcript::CallDetail;
pub use transcript::ChangeEntry;
pub use transcript::InspectedItem;
pub use transcript::InspectorState;
pub use transcript::ListPlan;
pub use transcript::PresentationId;
pub use transcript::PresentationKind;
pub use transcript::PresentationRow;
pub use transcript::RowNode;
pub use transcript::RunningActivity;
pub use transcript::TranscriptState;
