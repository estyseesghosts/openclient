//! Public-path smoke tests for the crate root's reexports.

#[test]
fn public_reexports_resolve() {
    let _ = std::any::type_name::<interactions::InteractionStore>();
    let _ = std::any::type_name::<interactions::PermissionKey>();
    let _ = std::any::type_name::<interactions::FormKey>();
    let _ = std::any::type_name::<interactions::PermissionReplyTicket>();
    let _ = std::any::type_name::<interactions::FormReplyTicket>();
    let _ = std::any::type_name::<interactions::FormEditorState>();
    let _ = std::any::type_name::<interactions::FormValue>();
    let _ = std::any::type_name::<interactions::InteractionError>();
}
