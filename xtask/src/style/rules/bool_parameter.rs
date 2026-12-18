//! Prefer an `enum` over a `bool` parameter whose meaning is not obvious
//! at the call site. Setters (`set_*`, `with_*`) and single-argument
//! functions are exempt: there the name already says what the flag means.

use syn::FnArg;
use syn::Signature;
use syn::Type;
use syn::Visibility;

/// Returns a message if a non-private `sig` takes an unexplained `bool`.
#[must_use]
pub(crate) fn check(vis: &Visibility, sig: &Signature) -> Option<String> {
    if matches!(vis, Visibility::Inherited) {
        return None;
    }
    let name = sig.ident.to_string();
    if name.starts_with("set_") || name.starts_with("with_") {
        return None;
    }
    let typed_arguments: Vec<&Type> = sig
        .inputs
        .iter()
        .filter_map(|input| match input {
            FnArg::Typed(typed) => Some(typed.ty.as_ref()),
            FnArg::Receiver(_) => None,
        })
        .collect();
    if typed_arguments.len() < 2 {
        return None;
    }
    let takes_bool = typed_arguments.iter().any(
        |ty| matches!(ty, Type::Path(path) if path.qself.is_none() && path.path.is_ident("bool")),
    );
    if takes_bool {
        Some(format!(
            "`{name}` takes a `bool`; use a two-variant enum that names the choice"
        ))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::check;
    use syn::parse_quote;
    use syn::ItemFn;

    #[test]
    fn public_multi_argument_bool_fails_and_exemptions_pass() {
        let flagged: ItemFn = parse_quote! { pub fn open(path: &str, create: bool) {} };
        let setter: ItemFn =
            parse_quote! { pub fn set_visible(&mut self, visible: bool, now: u64) {} };
        let single: ItemFn = parse_quote! { pub fn enable(on: bool) {} };
        let private: ItemFn = parse_quote! { fn open(path: &str, create: bool) {} };
        assert!(check(&flagged.vis, &flagged.sig).is_some());
        assert!(check(&setter.vis, &setter.sig).is_none());
        assert!(check(&single.vis, &single.sig).is_none());
        assert!(check(&private.vis, &private.sig).is_none());
    }
}
