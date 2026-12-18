//! The `style` gate: the syn-based rules in [`crate::style`].

use crate::error::TaskError;
use crate::project::Project;

/// Runs the style rules over `project`.
///
/// # Errors
///
/// Returns an error when any rule is broken or a file cannot be parsed.
pub(crate) fn style(project: &Project) -> Result<(), TaskError> {
    crate::style::check_project(project)
}
