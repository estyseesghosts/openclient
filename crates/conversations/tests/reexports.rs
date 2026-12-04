//! Public-path smoke tests for the crate root's reexports.
//!
//! These use the external crate path (not `crate::`) so a reexport that stops
//! being public fails here, independently of the internal unit tests.

#[test]
fn public_reexports_resolve() {
    let _ = std::any::type_name::<conversations::ConversationStore>();
    let _ = std::any::type_name::<conversations::ConversationRevision>();
    let _ = std::any::type_name::<conversations::EventOutcome>();
    let _ = std::any::type_name::<conversations::SnapshotTicket>();
    let _ = std::any::type_name::<conversations::ConversationError>();
    let _: usize = conversations::MAX_PARTS_PER_MESSAGE;
    let _: usize = conversations::MAX_PART_GAP;
}
