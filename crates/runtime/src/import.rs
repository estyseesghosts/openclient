//! Session import documents.
//!
//! Import is export in reverse. A server export document is read whole,
//! parsed into its neutral shape, and handed to one mutation that is never
//! retried automatically. Reading happens off the actor thread, and a read or
//! parse failure is a typed refusal before anything reaches the server.

use std::path::PathBuf;

use harness_api::SessionExportDocument;

/// Where a session import document comes from.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SessionImportSource {
    /// The document text itself.
    Document(String),
    /// A file holding the document.
    Path(PathBuf),
}

/// Reads and parses one server export document.
///
/// # Errors
///
/// Returns a reason when the file cannot be read or the text is not a server
/// export document.
pub async fn read_document(source: &SessionImportSource) -> Result<SessionExportDocument, String> {
    let text = match source {
        SessionImportSource::Document(text) => text.clone(),
        SessionImportSource::Path(path) => {
            let path = path.clone();
            tokio::task::spawn_blocking(move || std::fs::read_to_string(&path))
                .await
                .map_err(|error| format!("the import read task failed: {error}"))?
                .map_err(|error| format!("could not read the import document: {error}"))?
        }
    };
    serde_json::from_str(&text)
        .map_err(|error| format!("the import document is not a server export: {error}"))
}
