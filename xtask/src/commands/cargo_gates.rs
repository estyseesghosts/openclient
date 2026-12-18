//! Gates that are a single cargo invocation each.

use crate::cargo::CargoInvocation;
use crate::error::TaskError;
use crate::project::Project;

/// Checks formatting of the workspace members with rustfmt. `--all` is
/// deliberately absent: it would also format path dependencies that live
/// in other repositories.
///
/// # Errors
///
/// Returns an error if any file is not rustfmt-clean.
pub(crate) fn fmt(project: &Project) -> Result<(), TaskError> {
    CargoInvocation::new(&["fmt", "--", "--check"]).run_in(project)
}

/// Runs clippy over every target with warnings denied.
///
/// # Errors
///
/// Returns an error if clippy reports any warning or error.
pub(crate) fn clippy(project: &Project) -> Result<(), TaskError> {
    CargoInvocation::new(&["clippy", "--workspace", "--all-targets", "--locked"])
        .args(&["--", "-D", "warnings"])
        .run_in(project)
}

/// Runs the test suite.
///
/// # Errors
///
/// Returns an error if any test fails or does not build.
pub(crate) fn test(project: &Project) -> Result<(), TaskError> {
    CargoInvocation::new(&["test", "--workspace", "--locked"])
        .excluding_test_skips(project)
        .run_in(project)
}

/// Builds rustdoc, private items included, with warnings denied.
///
/// # Errors
///
/// Returns an error on any rustdoc warning, such as a broken intra-doc
/// link.
pub(crate) fn doc(project: &Project) -> Result<(), TaskError> {
    CargoInvocation::new(&[
        "doc",
        "--workspace",
        "--no-deps",
        "--locked",
        "--document-private-items",
    ])
    .env("RUSTDOCFLAGS", "-D warnings")
    .run_in(project)
}
