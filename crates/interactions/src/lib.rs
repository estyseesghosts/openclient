//! First-class pending interactions with exact qualified ownership.
//!
//! A unified "needs input" inbox is an aggregation of these records, never a
//! global map keyed by the upstream request ID. Permissions and forms are
//! answered only through a ticket that captures the server, session, request,
//! connection epoch and observed binding revision.

mod error;
mod form_editor;
mod store;
mod validation;

pub use error::InteractionError;
pub use form_editor::{FormEditorKey, FormEditorState, FormSubmissionState, FormValue};
pub use store::{
    FormCancelTicket, FormKey, FormReplyTicket, Freshness, InteractionStore,
    LocationFormCancelTicket, LocationFormKey, LocationFormReplyTicket, PendingForm,
    PendingLocationForm, PendingPermission, PermissionKey, PermissionReplyTicket,
};
pub use validation::validate_form_answer;

#[cfg(test)]
mod tests;
