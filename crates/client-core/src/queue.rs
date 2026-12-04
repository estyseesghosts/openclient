//! Queue selection resolution.
//!
//! A frontend keeps the selected inbox row as renderer state. The authoritative
//! inbox belongs to runtime, and the row can disappear between selection and an
//! action (steered or cancelled from another window). Resolving the selection
//! against the current inbox here keeps every frontend from inventing its own
//! stale-target rule.

/// Returns the selected inbox item only while the authoritative inbox still
/// contains it.
///
/// A selection that no longer resolves is dropped rather than retargeted: the
/// caller must never steer or cancel a different message than the one the
/// reader saw selected.
pub fn resolve_selected_item<'a, T>(
    selected: Option<&str>,
    inbox: &'a [T],
    id: impl Fn(&T) -> &str,
) -> Option<&'a T> {
    let selected = selected?;
    inbox.iter().find(|item| id(item) == selected)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Item {
        id: &'static str,
    }

    fn id(item: &Item) -> &str {
        item.id
    }

    #[test]
    fn a_missing_selection_never_retargets() {
        let inbox = [Item { id: "msg_new" }];

        assert!(resolve_selected_item(Some("msg_gone"), &inbox, id).is_none());
        assert!(resolve_selected_item(None, &inbox, id).is_none());
        assert_eq!(
            resolve_selected_item(Some("msg_new"), &inbox, id).map(|item| item.id),
            Some("msg_new")
        );
    }
}
