//! Validates the pinned OpenAPI snapshot and regenerates `operations.json`.

use std::env;
use std::fs;
use std::path::Path;
use std::path::PathBuf;
use std::process::ExitCode;

use sha2::Digest;
use sha2::Sha256;
use thiserror::Error;

#[derive(Debug, Error)]
enum InventoryError {
    #[error("io failure for {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid JSON in {path}: {source}")]
    Json {
        path: PathBuf,
        #[source]
        source: serde_json::Error,
    },
    #[error("{path} is not a JSON object")]
    NotAnObject { path: PathBuf },
    #[error("inventory is stale; regenerate with `cargo run -p openapi-inventory`")]
    Stale,
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), InventoryError> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .map_err(|source| InventoryError::Io {
            path: PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../.."),
            source,
        })?;
    let directory = root.join("fixtures/opencode-v2");
    let arguments: Vec<String> = env::args().skip(1).collect();
    let fixture_name = arguments
        .first()
        .filter(|argument| !argument.starts_with("--"))
        .cloned()
        .unwrap_or_else(|| "openapi.json".to_owned());
    let openapi_path = directory.join(&fixture_name);
    let inventory_path = directory.join("operations.json");
    let check = arguments.iter().any(|argument| argument == "--check");

    let bytes = fs::read(&openapi_path).map_err(|source| InventoryError::Io {
        path: openapi_path.clone(),
        source,
    })?;
    let digest: String = Sha256::digest(&bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let openapi: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|source| InventoryError::Json {
            path: openapi_path.clone(),
            source,
        })?;
    let paths = openapi
        .get("paths")
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| InventoryError::NotAnObject {
            path: openapi_path.clone(),
        })?;

    let mut operations = Vec::new();
    for (path, methods) in paths {
        let Some(methods) = methods.as_object() else {
            continue;
        };
        for (method, operation) in methods {
            let Some(id) = operation.get("operationId").and_then(|id| id.as_str()) else {
                continue;
            };
            operations.push(serde_json::json!({
                "operationId": id,
                "method": method.to_uppercase(),
                "path": path,
            }));
        }
    }
    operations.sort_by(|left, right| {
        left.get("operationId")
            .and_then(|id| id.as_str())
            .cmp(&right.get("operationId").and_then(|id| id.as_str()))
    });
    let inventory = serde_json::json!({
        "source": fixture_name,
        "sha256": digest,
        "count": operations.len(),
        "operations": operations,
    });
    let rendered = format!(
        "{}\n",
        serde_json::to_string_pretty(&inventory).expect("inventory is serializable")
    );

    if check {
        let existing = fs::read_to_string(&inventory_path).unwrap_or_default();
        if normalize(&existing) != normalize(&rendered) {
            return Err(InventoryError::Stale);
        }
        println!(
            "ok: {digest}  {} operations  {}",
            inventory["count"],
            inventory_path.display()
        );
    } else {
        fs::write(&inventory_path, &rendered).map_err(|source| InventoryError::Io {
            path: inventory_path.clone(),
            source,
        })?;
        println!(
            "wrote {digest}  {} operations  {}",
            inventory["count"],
            inventory_path.display()
        );
    }
    Ok(())
}

fn normalize(value: &str) -> String {
    value.replace("\r\n", "\n").trim().to_string()
}

#[allow(dead_code)]
fn assert_path_is_absolute(path: &Path) {
    assert!(path.is_absolute(), "fixture path must be absolute");
}
