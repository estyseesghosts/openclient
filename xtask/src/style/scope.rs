//! Where in a file an item sits: test code, a function body, or an inline
//! module. Several rules relax inside these scopes.

use proc_macro2::TokenTree;
use syn::Attribute;
use syn::Meta;

/// The enclosing context of the item being visited.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Scope {
    /// Inside `#[cfg(test)]` code, a `#[test]` function, or a test file.
    pub(crate) in_test: bool,
    /// Inside a function body.
    pub(crate) in_function_body: bool,
    /// Inside an inline `mod name { ... }`.
    pub(crate) in_inline_module: bool,
}

/// Returns whether `attrs` mark test-only code: `#[test]`, or a `cfg`
/// whose predicate mentions `test`.
#[must_use]
pub(crate) fn is_test_only(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|attr| {
        if attr.path().is_ident("test") {
            return true;
        }
        if !attr.path().is_ident("cfg") {
            return false;
        }
        match &attr.meta {
            Meta::List(list) => mentions_test(list.tokens.clone()),
            Meta::Path(_) | Meta::NameValue(_) => false,
        }
    })
}

fn mentions_test(tokens: proc_macro2::TokenStream) -> bool {
    for token in tokens {
        match token {
            TokenTree::Ident(ident) if ident == "test" => return true,
            TokenTree::Group(group) if mentions_test(group.stream()) => return true,
            TokenTree::Ident(_)
            | TokenTree::Group(_)
            | TokenTree::Punct(_)
            | TokenTree::Literal(_) => {}
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::is_test_only;
    use syn::parse_quote;
    use syn::ItemMod;

    #[test]
    fn cfg_test_and_nested_cfg_test_are_test_only() {
        let plain: ItemMod = parse_quote! { #[cfg(test)] mod tests {} };
        let nested: ItemMod = parse_quote! { #[cfg(all(test, unix))] mod tests {} };
        let other: ItemMod = parse_quote! { #[cfg(feature = "testing")] mod tests {} };
        assert!(is_test_only(&plain.attrs));
        assert!(is_test_only(&nested.attrs));
        assert!(
            !is_test_only(&other.attrs),
            "a feature string is not the `test` cfg"
        );
    }
}
