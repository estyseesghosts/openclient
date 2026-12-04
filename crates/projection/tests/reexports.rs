//! Public-path smoke tests for the crate root's reexports.

#[test]
fn public_reexports_resolve() {
    let _ = std::any::type_name::<projection::Projection>();
    let _ = std::any::type_name::<projection::TranscriptItem>();
    let _ = std::any::type_name::<projection::TranscriptItemId>();
    let _ = std::any::type_name::<projection::ItemKind>();
    let _ = std::any::type_name::<projection::ItemStatus>();
    let _ = std::any::type_name::<projection::ChangeSet>();
    let _ = std::any::type_name::<projection::SearchHit>();
    let _ = std::any::type_name::<projection::DiffPreview>();
    let _ = std::any::type_name::<projection::Viewport>();
    let _: usize = projection::INLINE_PREVIEW_CHARS;
}
