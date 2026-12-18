//! No glob imports, except `use super::*` in inline modules (and in test
//! modules kept in their own file, which are inline modules moved out),
//! globs inside
//! function bodies (`use Enum::*`), and `pub use submodule::*` in
//! non-leaf modules. Anything else, such as a third-party prelude, needs
//! an `xtask-allow(glob-import)` comment with the reviewer's reason.

use syn::ItemUse;
use syn::UseTree;
use syn::Visibility;

use crate::style::rules::ModuleShape;
use crate::style::scope::Scope;

/// Returns a message if `item` is a glob import outside the exceptions.
#[must_use]
pub(crate) fn check(item: &ItemUse, scope: Scope, shape: ModuleShape) -> Option<String> {
    let segments = glob_paths(&item.tree, Vec::new());
    if segments.is_empty() {
        return None;
    }
    if scope.in_function_body {
        return None;
    }
    let is_public = !matches!(item.vis, Visibility::Inherited);
    if is_public && shape == ModuleShape::NonLeaf {
        return None;
    }
    let all_super = segments
        .iter()
        .all(|path| path.len() == 1 && path[0] == "super");
    if all_super && (scope.in_inline_module || scope.in_test) {
        return None;
    }
    Some("import the items by name instead of with a glob".to_owned())
}

/// Returns the module path of every glob in `tree`.
fn glob_paths(tree: &UseTree, prefix: Vec<String>) -> Vec<Vec<String>> {
    match tree {
        UseTree::Path(path) => {
            let mut next = prefix;
            next.push(path.ident.to_string());
            glob_paths(&path.tree, next)
        }
        UseTree::Group(group) => group
            .items
            .iter()
            .flat_map(|item| glob_paths(item, prefix.clone()))
            .collect(),
        UseTree::Glob(_) => vec![prefix],
        UseTree::Name(_) | UseTree::Rename(_) => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::check;
    use crate::style::rules::ModuleShape;
    use crate::style::scope::Scope;
    use syn::parse_quote;
    use syn::ItemUse;

    fn scope(in_function_body: bool, in_inline_module: bool) -> Scope {
        Scope {
            in_test: false,
            in_function_body,
            in_inline_module,
        }
    }

    #[test]
    fn the_guide_exceptions_pass() {
        let super_glob: ItemUse = parse_quote! { use super::*; };
        let reexport: ItemUse = parse_quote! { pub use parser::*; };
        let enum_glob: ItemUse = parse_quote! { use Shape::*; };
        assert!(check(&super_glob, scope(false, true), ModuleShape::Leaf).is_none());
        assert!(check(&reexport, scope(false, false), ModuleShape::NonLeaf).is_none());
        assert!(check(&enum_glob, scope(true, false), ModuleShape::Leaf).is_none());
    }

    #[test]
    fn other_globs_fail() {
        let prelude: ItemUse = parse_quote! { use ratatui::prelude::*; };
        let super_at_file_level: ItemUse = parse_quote! { use super::*; };
        let private_reexport: ItemUse = parse_quote! { use parser::*; };
        assert!(check(&prelude, scope(false, false), ModuleShape::Leaf).is_some());
        assert!(check(&super_at_file_level, scope(false, false), ModuleShape::Leaf).is_some());
        assert!(check(&private_reexport, scope(false, false), ModuleShape::NonLeaf).is_some());
    }
}
