//! A `use` statement imports items from one module: no `::` inside a
//! `{...}` group (rustfmt's `imports_granularity = Module`).

use syn::ItemUse;
use syn::UseTree;

/// Returns a message if `item` groups paths from different modules.
#[must_use]
pub(crate) fn check(item: &ItemUse) -> Option<String> {
    if has_path_inside_group(&item.tree, false) {
        Some("split this `use` so each statement imports from one module".to_owned())
    } else {
        None
    }
}

fn has_path_inside_group(tree: &UseTree, inside_group: bool) -> bool {
    match tree {
        UseTree::Path(path) => inside_group || has_path_inside_group(&path.tree, false),
        UseTree::Group(group) => group
            .items
            .iter()
            .any(|item| has_path_inside_group(item, true)),
        UseTree::Name(_) | UseTree::Rename(_) | UseTree::Glob(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::check;
    use syn::parse_quote;
    use syn::ItemUse;

    #[test]
    fn groups_of_one_module_pass_and_mixed_groups_fail() {
        let one_module: ItemUse = parse_quote! { use foo::bar::{Bar, Baz}; };
        let with_self: ItemUse = parse_quote! { use std::io::{self, Read}; };
        let mixed: ItemUse = parse_quote! { use foo::{Foo, bar::Bar}; };
        let nested: ItemUse = parse_quote! { use foo::{bar::{Bar, Baz}}; };
        assert!(check(&one_module).is_none());
        assert!(check(&with_self).is_none());
        assert!(check(&mixed).is_some());
        assert!(check(&nested).is_some());
    }
}
