//! A temp path removed on drop, so a failing assert cannot leak it.

#![allow(dead_code)]

use std::ops::Deref;
use std::path::Path;
use std::path::PathBuf;

/// A filesystem path deleted when this guard drops.
///
/// Tests name the path with a fresh identity (see each call site) and
/// hand the guard to the code under test; the removal happens on every
/// exit path, including a panic from a failed assertion, instead of only
/// after the final assert on the success path.
pub struct TempFile {
    path: PathBuf,
}

impl TempFile {
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl AsRef<Path> for TempFile {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}

impl Deref for TempFile {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}
