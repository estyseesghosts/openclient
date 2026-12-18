//! Validates the pinned OpenAPI snapshot and regenerates `operations.json`.

use std::collections::HashSet;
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
    #[error("fixture name {0:?} must be a plain file name without path separators")]
    InvalidFixtureName(String),
    #[error("unexpected argument {0:?}: expected at most one fixture name and --check")]
    UnexpectedArgument(String),
    #[error("operation {method} {path} has no operationId")]
    MissingOperationId { method: String, path: String },
    #[error("duplicate operationId {0:?}")]
    DuplicateOperationId(String),
    #[error("path {path} is not an object of operations")]
    InvalidPathItem { path: String },
    #[error("spec declares webhooks, which this inventory does not cover; update openapi-inventory before relying on the operation count")]
    UnsupportedWebhooks,
    #[error(
        "path {path} is a $ref with no inline operations, which this inventory does not resolve"
    )]
    UnsupportedPathRef { path: String },
}

struct Cli {
    fixture_name: String,
    check: bool,
}

/// Parses at most one fixture name plus `--check`. Anything else is an
/// error rather than being silently ignored.
fn parse_args(arguments: &[String]) -> Result<Cli, InventoryError> {
    let mut fixture_name: Option<String> = None;
    let mut check = false;
    for argument in arguments {
        if argument == "--check" && !check {
            check = true;
        } else if argument.starts_with('-') || fixture_name.is_some() {
            return Err(InventoryError::UnexpectedArgument(argument.clone()));
        } else {
            validate_fixture_name(argument)?;
            fixture_name = Some(argument.clone());
        }
    }
    Ok(Cli {
        fixture_name: fixture_name.unwrap_or_else(|| "openapi.json".to_owned()),
        check,
    })
}

/// A fixture name must name a file inside the fixtures directory, never a
/// path that escapes it, and never `operations.json`: that is the inventory
/// this tool writes, so accepting it as the fixture would let write mode
/// overwrite the fixture with its own output.
fn validate_fixture_name(name: &str) -> Result<(), InventoryError> {
    let invalid = name.is_empty()
        || name == "."
        || name == ".."
        || name == "operations.json"
        || name.contains('/')
        || name.contains('\\')
        || Path::new(name).is_absolute();
    if invalid {
        return Err(InventoryError::InvalidFixtureName(name.to_owned()));
    }
    Ok(())
}

/// Webhook operations carry no path entry, so an inventory built only from
/// `paths` would undercount them without any signal. Refuse loudly instead.
fn assert_no_webhooks(openapi: &serde_json::Value) -> Result<(), InventoryError> {
    match openapi.get("webhooks") {
        None | Some(serde_json::Value::Null) => Ok(()),
        Some(serde_json::Value::Object(map)) if map.is_empty() => Ok(()),
        Some(serde_json::Value::Array(items)) if items.is_empty() => Ok(()),
        Some(_) => Err(InventoryError::UnsupportedWebhooks),
    }
}

/// Collects one inventory row per operation. An operation without a usable
/// `operationId` fails the run instead of being skipped, so `--check` can
/// never bless an undercount, and a repeated `operationId` fails loudly too,
/// so `--check` can never bless duplicates.
fn collect_operations(
    paths: &serde_json::Map<String, serde_json::Value>,
) -> Result<Vec<serde_json::Value>, InventoryError> {
    // Keys a path item may carry besides operations themselves.
    const NON_OPERATION_KEYS: [&str; 5] =
        ["parameters", "summary", "description", "servers", "$ref"];
    let mut operations = Vec::new();
    let mut seen_ids = HashSet::new();
    for (path, methods) in paths {
        let Some(methods) = methods.as_object() else {
            return Err(InventoryError::InvalidPathItem { path: path.clone() });
        };
        // OC-08#15: a lone-$ref path item resolves to operations we
        // never counted; refuse loudly like the webhooks case.
        if methods.contains_key("$ref")
            && !methods
                .keys()
                .any(|key| !NON_OPERATION_KEYS.contains(&key.as_str()))
        {
            return Err(InventoryError::UnsupportedPathRef { path: path.clone() });
        }
        for (method, operation) in methods {
            if NON_OPERATION_KEYS.contains(&method.as_str()) {
                continue;
            }
            let id = operation
                .get("operationId")
                .and_then(serde_json::Value::as_str)
                .filter(|id| !id.trim().is_empty())
                .ok_or_else(|| InventoryError::MissingOperationId {
                    method: method.to_uppercase(),
                    path: path.clone(),
                })?;
            if !seen_ids.insert(id.to_owned()) {
                return Err(InventoryError::DuplicateOperationId(id.to_owned()));
            }
            operations.push(serde_json::json!({
                "operationId": id,
                "method": method.to_uppercase(),
                "path": path,
            }));
        }
    }
    operations.sort_by(|left, right| {
        left.get("operationId")
            .and_then(serde_json::Value::as_str)
            .cmp(&right.get("operationId").and_then(serde_json::Value::as_str))
    });
    Ok(operations)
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
    let cli = parse_args(&arguments)?;
    let fixture_name = cli.fixture_name;
    let openapi_path = directory.join(&fixture_name);
    let inventory_path = directory.join("operations.json");
    let check = cli.check;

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

    assert_no_webhooks(&openapi)?;
    let operations = collect_operations(paths)?;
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
        let existing = read_existing_inventory(&inventory_path)?.unwrap_or_default();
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

/// Reads the existing inventory for `--check` (OC-08#14): a missing
/// file means stale, but any other io failure is reported as itself
/// instead of masquerading as staleness.
fn read_existing_inventory(path: &Path) -> Result<Option<String>, InventoryError> {
    match fs::read_to_string(path) {
        Ok(contents) => Ok(Some(contents)),
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(source) => Err(InventoryError::Io {
            path: path.to_owned(),
            source,
        }),
    }
}

fn normalize(value: &str) -> String {
    value.replace("\r\n", "\n").trim().to_string()
}

#[cfg(test)]
mod tests {
    use super::{assert_no_webhooks, collect_operations, parse_args, read_existing_inventory};

    fn paths(value: &serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
        value.as_object().expect("paths object").clone()
    }

    #[test]
    fn an_operation_without_an_id_fails_loudly() {
        let result = collect_operations(&paths(&serde_json::json!({
            "/thing": { "get": { "responses": {} } }
        })));
        assert!(
            matches!(
                result,
                Err(super::InventoryError::MissingOperationId { .. })
            ),
            "an id-less operation must not be skipped: {result:?}"
        );
    }

    #[test]
    fn a_blank_operation_id_fails_loudly() {
        let result = collect_operations(&paths(&serde_json::json!({
            "/thing": { "post": { "operationId": "  " } }
        })));
        assert!(matches!(
            result,
            Err(super::InventoryError::MissingOperationId { .. })
        ));
    }

    #[test]
    fn duplicate_operation_ids_fail_loudly() {
        let result = collect_operations(&paths(&serde_json::json!({
            "/a": { "get": { "operationId": "thing.get" } },
            "/b": { "post": { "operationId": "thing.get" } }
        })));
        assert!(
            matches!(result, Err(super::InventoryError::DuplicateOperationId(_))),
            "duplicate ids must not be blessed: {result:?}"
        );
    }

    #[test]
    fn the_inventory_file_cannot_be_the_fixture() {
        let arguments = vec!["operations.json".to_owned()];
        assert!(matches!(
            parse_args(&arguments),
            Err(super::InventoryError::InvalidFixtureName(_))
        ));
        let arguments = vec!["--check".to_owned(), "operations.json".to_owned()];
        assert!(matches!(
            parse_args(&arguments),
            Err(super::InventoryError::InvalidFixtureName(_))
        ));
    }

    #[test]
    fn path_level_keys_are_not_operations() {
        let operations = collect_operations(&paths(&serde_json::json!({
            "/thing": {
                "parameters": [],
                "get": { "operationId": "thing.get" }
            }
        })))
        .expect("operations collect");
        assert_eq!(operations.len(), 1);
        assert_eq!(operations[0]["operationId"], "thing.get");
    }

    #[test]
    fn declared_webhooks_fail_loudly() {
        let spec = serde_json::json!({
            "paths": {},
            "webhooks": { "ping": { "post": { "operationId": "ping" } } }
        });
        assert!(matches!(
            assert_no_webhooks(&spec),
            Err(super::InventoryError::UnsupportedWebhooks)
        ));
        let without = serde_json::json!({ "paths": {} });
        assert!(assert_no_webhooks(&without).is_ok());
    }

    #[test]
    fn fixture_names_cannot_escape_the_fixtures_directory() {
        for name in [
            "../openapi.json",
            "sub/openapi.json",
            "sub\\openapi.json",
            "..",
            "",
        ] {
            let arguments = vec![name.to_owned()];
            assert!(
                matches!(
                    parse_args(&arguments),
                    Err(super::InventoryError::InvalidFixtureName(_))
                ),
                "{name:?} must be rejected"
            );
        }
    }

    #[test]
    fn surplus_and_unknown_arguments_are_rejected() {
        let surplus = vec!["openapi.json".to_owned(), "other.json".to_owned()];
        assert!(matches!(
            parse_args(&surplus),
            Err(super::InventoryError::UnexpectedArgument(_))
        ));
        let unknown = vec!["--wat".to_owned()];
        assert!(matches!(
            parse_args(&unknown),
            Err(super::InventoryError::UnexpectedArgument(_))
        ));
        let repeated_check = vec!["--check".to_owned(), "--check".to_owned()];
        assert!(matches!(
            parse_args(&repeated_check),
            Err(super::InventoryError::UnexpectedArgument(_))
        ));
    }

    #[test]
    fn plain_names_and_check_parse_as_before() {
        let cli = parse_args(&[]).expect("defaults apply");
        assert_eq!(cli.fixture_name, "openapi.json");
        assert!(!cli.check);

        let cli = parse_args(&["--check".to_owned(), "openapi-v2.3.0.json".to_owned()])
            .expect("fixture and check parse");
        assert_eq!(cli.fixture_name, "openapi-v2.3.0.json");
        assert!(cli.check);
    }

    #[test]
    fn a_ref_only_path_item_fails_loudly() {
        let result = collect_operations(&paths(&serde_json::json!({
            "/thing": { "$ref": "#/components/pathItems/Thing" }
        })));
        assert!(
            matches!(
                result,
                Err(super::InventoryError::UnsupportedPathRef { .. })
            ),
            "a $ref-only path item must not undercount: {result:?}"
        );
        let operations = collect_operations(&paths(&serde_json::json!({
            "/thing": {
                "$ref": "#/components/pathItems/Thing",
                "get": { "operationId": "thing.get" }
            }
        })))
        .expect("inline operations collect");
        assert_eq!(operations.len(), 1);
    }

    #[test]
    fn a_missing_inventory_is_stale_but_an_unreadable_one_is_io() {
        let directory =
            std::env::temp_dir().join(format!("openapi-inventory-test-{}", std::process::id()));
        std::fs::create_dir_all(&directory).expect("test directory");
        let missing = directory.join("absent.json");
        assert_eq!(
            read_existing_inventory(&missing).expect("missing reads as none"),
            None
        );
        let error = read_existing_inventory(&directory).expect_err("a directory is an io error");
        assert!(
            matches!(error, super::InventoryError::Io { .. }),
            "{error:?}"
        );
        drop(std::fs::remove_dir_all(&directory));
    }
}
