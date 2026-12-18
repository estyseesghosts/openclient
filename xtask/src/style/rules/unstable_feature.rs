//! No unstable features: `#![feature(...)]` is never allowed.

use syn::spanned::Spanned;

use crate::style::rule::Rule;
use crate::style::source_file::SourceFile;

/// Reports every crate-level `#![feature(...)]`.
#[must_use]
pub(crate) fn check_unstable_feature(file: &SourceFile) -> Vec<(Rule, usize, String)> {
    let features = file
        .syntax
        .attrs
        .iter()
        .filter(|attr| attr.path().is_ident("feature"));
    features
        .map(|attr| {
            (
                Rule::UnstableFeature,
                attr.span().start().line,
                "unstable features are not allowed on this toolchain policy".to_owned(),
            )
        })
        .collect()
}
