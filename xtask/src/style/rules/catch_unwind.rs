//! `panic::catch_unwind` is not allowed in first-party code. A
//! defense-in-depth use at an entry point needs an
//! `xtask-allow(catch-unwind)` comment that says so.

use syn::Path;

/// The message reported for every use.
pub(crate) const MESSAGE: &str =
    "do not rely on `catch_unwind`; fix the panic or justify defense in depth";

/// Returns whether `path` ends in `catch_unwind`.
#[must_use]
pub(crate) fn is_catch_unwind_path(path: &Path) -> bool {
    path.segments
        .last()
        .is_some_and(|segment| segment.ident == "catch_unwind")
}
