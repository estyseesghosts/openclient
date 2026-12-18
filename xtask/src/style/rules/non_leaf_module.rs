//! A module that declares submodules holds only module declarations,
//! `use` re-exports, and attributes. `fn main` may stay in a crate root.
//! A non-leaf module that keeps a small amount of "ties things together"
//! code, as the guide allows, says so with
//! `xtask-allow-file(non-leaf-module): reason`.

use syn::spanned::Spanned;
use syn::Item;

use crate::style::rule::Rule;
use crate::style::scope;
use crate::style::source_file::FileKind;
use crate::style::source_file::SourceFile;

/// Whether a module declares submodules other than test modules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ModuleShape {
    /// Declares no submodules besides tests: may define items.
    Leaf,
    /// Declares submodules: holds only declarations and re-exports.
    NonLeaf,
}

/// Returns whether `file` is a leaf or a non-leaf module.
#[must_use]
pub(crate) fn module_shape(file: &SourceFile) -> ModuleShape {
    let declares_submodule = file.syntax.items.iter().any(|item| match item {
        Item::Mod(module) => !scope::is_test_only(&module.attrs),
        _ => false,
    });
    if declares_submodule {
        ModuleShape::NonLeaf
    } else {
        ModuleShape::Leaf
    }
}

/// Reports the definitions in a non-leaf `file`, at the first one.
#[must_use]
pub(crate) fn check_non_leaf_module(file: &SourceFile) -> Vec<(Rule, usize, String)> {
    if file.kind == FileKind::Test || module_shape(file) == ModuleShape::Leaf {
        return Vec::new();
    }
    let mut definitions = file.syntax.items.iter().filter(|item| match item {
        Item::Mod(_) | Item::Use(_) | Item::ExternCrate(_) | Item::Macro(_) => false,
        Item::Fn(function) => !(file.kind == FileKind::CrateRoot && function.sig.ident == "main"),
        _ => true,
    });
    let Some(first) = definitions.next() else {
        return Vec::new();
    };
    let count = 1 + definitions.count();
    vec![(
        Rule::NonLeafModule,
        first.span().start().line,
        format!("this module declares submodules but also defines {count} item(s); move them into a leaf module"),
    )]
}
