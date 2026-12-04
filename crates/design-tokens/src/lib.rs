//! Semantic design tokens and shared interaction contracts.
//!
//! Platform tables implement different visual values for the same meaning.
//! Desktop defaults to Aqua Light through Silvestris; Android defaults to Geist
//! Black through Makepad. Renderers must not invent ad-hoc colors, focus
//! orders, or back-stack semantics.

pub mod geist;
pub mod interaction;
pub mod theme;

pub use geist::Colors;
pub use geist::Metrics;
pub use geist::Rgba;
pub use geist::Theme;
pub use geist::GEIST_BLACK;
pub use interaction::AccessibilityRole;
pub use interaction::Command;
pub use interaction::FocusFlow;
pub use interaction::FocusScope;
pub use interaction::FocusTarget;
pub use interaction::NavigationStack;
pub use interaction::Screen;
pub use theme::from_slug;
pub use theme::theme;
pub use theme::Appearance;
pub use theme::Platform;
pub use theme::ThemeFamily;
pub use theme::ThemeId;
