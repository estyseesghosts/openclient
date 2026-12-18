//! Prefer named fields over tuple structs with more than one field;
//! newtypes (one field) are fine. Private tuple structs are local enough
//! to be exempt.

use syn::Fields;
use syn::ItemStruct;
use syn::Visibility;

/// Returns a message if `item` is a non-private multi-field tuple struct.
#[must_use]
pub(crate) fn check(item: &ItemStruct) -> Option<String> {
    let Fields::Unnamed(fields) = &item.fields else {
        return None;
    };
    if matches!(item.vis, Visibility::Inherited) || fields.unnamed.len() < 2 {
        return None;
    }
    Some(format!(
        "`{}` is a tuple struct with {} fields; give the fields names",
        item.ident,
        fields.unnamed.len()
    ))
}

#[cfg(test)]
mod tests {
    use super::check;
    use syn::parse_quote;
    use syn::ItemStruct;

    #[test]
    fn only_public_multi_field_tuple_structs_fail() {
        let pair: ItemStruct = parse_quote! { pub struct Span(usize, usize); };
        let newtype: ItemStruct = parse_quote! { pub struct UserId(u64); };
        let private: ItemStruct = parse_quote! { struct Span(usize, usize); };
        assert!(check(&pair).is_some());
        assert!(check(&newtype).is_none());
        assert!(check(&private).is_none());
    }
}
