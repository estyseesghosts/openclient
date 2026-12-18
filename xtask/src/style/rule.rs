//! The named style rules and their messages.

use std::fmt;

/// One style rule. The name is what `xtask-allow(...)` comments cite.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Rule {
    /// A `use` group imports from more than one module.
    UseGranularity,
    /// A glob import outside the allowed contexts.
    GlobImport,
    /// A module that declares submodules also defines items.
    NonLeafModule,
    /// `#[rustfmt::skip]` without a comment explaining why.
    RustfmtSkipReason,
    /// `#![feature(...)]`: unstable features are not allowed.
    UnstableFeature,
    /// A call to `catch_unwind` in first-party code.
    CatchUnwind,
    /// A non-private tuple struct with more than one field.
    TupleStruct,
    /// A non-private function with an unexplained `bool` parameter.
    BoolParameter,
    /// An `xtask-allow` comment without a reason.
    AllowComment,
}

impl Rule {
    /// Every rule, in report order.
    pub(crate) const ALL: [Self; 9] = [
        Self::UseGranularity,
        Self::GlobImport,
        Self::NonLeafModule,
        Self::RustfmtSkipReason,
        Self::UnstableFeature,
        Self::CatchUnwind,
        Self::TupleStruct,
        Self::BoolParameter,
        Self::AllowComment,
    ];

    /// Returns the rule's kebab-case name.
    #[must_use]
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::UseGranularity => "use-granularity",
            Self::GlobImport => "glob-import",
            Self::NonLeafModule => "non-leaf-module",
            Self::RustfmtSkipReason => "rustfmt-skip-reason",
            Self::UnstableFeature => "unstable-feature",
            Self::CatchUnwind => "catch-unwind",
            Self::TupleStruct => "tuple-struct",
            Self::BoolParameter => "bool-parameter",
            Self::AllowComment => "allow-comment",
        }
    }

    /// Returns the rule named `name`, if there is one.
    #[must_use]
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|rule| rule.name() == name)
    }
}

impl fmt::Display for Rule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}
