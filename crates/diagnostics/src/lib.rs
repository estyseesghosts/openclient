//! Secret-free diagnostics and settings export.
//!
//! Renderer and runtime layers must pass untrusted text through this crate
//! before writing a report or a backup. Nothing here contacts the network.

pub mod backup;
pub mod redaction;
pub mod report;

pub use backup::export_settings;
pub use backup::ServerSummary;
pub use backup::EXPORT_SCHEMA_VERSION;
pub use redaction::fingerprint;
pub use redaction::redact_json;
pub use redaction::redact_text;
pub use report::panic_report;
pub use report::DiagnosticReport;
