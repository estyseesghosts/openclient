//! The Cargo workspaces this repository's gates run over.
//!
//! This file is the per-repository part of xtask: everything else is
//! shared verbatim between repositories.

use std::path::Path;
use std::path::PathBuf;

/// One Cargo workspace that the gates run in.
#[derive(Debug)]
pub(crate) struct Project {
    /// Name accepted by `--project`.
    pub(crate) name: &'static str,
    /// Workspace root, relative to the repository root.
    pub(crate) root: &'static str,
    /// Packages whose tests `cargo xtask test` skips, each with the
    /// reason, because the test binary cannot link or run on an ordinary
    /// host. Clippy and rustdoc still cover them.
    pub(crate) test_excluded_packages: &'static [ExcludedPackage],
    /// Directories, relative to `root`, that the style rules skip.
    pub(crate) style_skip_dirs: &'static [&'static str],
    /// Packages whose manifest cannot inherit `[workspace.lints]` and so
    /// must repeat the lint tables inline.
    pub(crate) inline_lint_packages: &'static [&'static str],
}

/// A package whose tests are not run, and why.
#[derive(Debug)]
pub(crate) struct ExcludedPackage {
    pub(crate) name: &'static str,
    pub(crate) reason: &'static str,
}

impl Project {
    /// Returns this project's workspace root as an absolute path.
    #[must_use]
    pub(crate) fn root_path(&self) -> PathBuf {
        repository_root().join(self.root)
    }
}

/// Every workspace in this repository, in the order gates run.
pub(crate) const PROJECTS: &[Project] = &[Project {
    name: "openclient",
    root: ".",
    test_excluded_packages: &[],
    style_skip_dirs: &[],
    inline_lint_packages: &[],
}];

/// Returns the repository root: the parent of the xtask package.
#[must_use]
pub(crate) fn repository_root() -> PathBuf {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    match manifest_dir.parent() {
        Some(parent) => parent.to_path_buf(),
        None => manifest_dir.to_path_buf(),
    }
}
