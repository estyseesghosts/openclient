use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::process::Command;

use serde_json::Value;

const PORTABLE_PACKAGES: &[&str] = &[
    "client-core",
    "runtime",
    "projection",
    "conversations",
    "presentation",
    "transport",
    "protocol-v2",
    "identity",
    "interactions",
    "profiles",
    "local-service",
    "storage-redb",
    "backend-codex",
];

const RENDERER_PACKAGES: &[&str] = &[
    "sandcat-desktop",
    "sandcat-android",
    "gpui",
    "gpui_windows",
    "gpui_platform",
    "silvestris",
    "makepad-widgets",
    "ratatui",
    "crossterm",
];

fn metadata(manifest_path: Option<&std::path::Path>) -> Value {
    let mut command = Command::new(std::env::var_os("CARGO").expect("CARGO executable path"));
    command.args([
        "metadata",
        "--format-version",
        "1",
        "--all-features",
        "--locked",
    ]);
    if let Some(manifest_path) = manifest_path {
        command.arg("--manifest-path").arg(manifest_path);
    }
    let output = command.output().expect("cargo metadata must start");
    assert!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("cargo metadata must be valid JSON")
}

fn resolved_graph(metadata: &Value) -> (BTreeMap<String, String>, BTreeMap<String, Vec<String>>) {
    let packages = metadata["packages"]
        .as_array()
        .expect("metadata packages array");
    let names_by_id = packages
        .iter()
        .filter_map(|package| {
            Some((
                package["id"].as_str()?.to_owned(),
                package["name"].as_str()?.to_owned(),
            ))
        })
        .collect::<BTreeMap<_, _>>();
    let graph = metadata["resolve"]["nodes"]
        .as_array()
        .expect("resolved dependency nodes")
        .iter()
        .map(|node| {
            let id = node["id"].as_str().expect("node package id").to_owned();
            let dependencies = node["deps"]
                .as_array()
                .expect("node dependency array")
                .iter()
                .filter_map(|dependency| dependency["pkg"].as_str().map(str::to_owned))
                .collect::<Vec<_>>();
            (id, dependencies)
        })
        .collect::<BTreeMap<_, _>>();
    (names_by_id, graph)
}

fn reaches_renderer(
    start: &str,
    names_by_id: &BTreeMap<String, String>,
    graph: &BTreeMap<String, Vec<String>>,
) -> Option<String> {
    let mut pending = VecDeque::from([start.to_owned()]);
    let mut visited = BTreeSet::new();
    while let Some(id) = pending.pop_front() {
        if !visited.insert(id.clone()) {
            continue;
        }
        let name = names_by_id
            .get(&id)
            .unwrap_or_else(|| panic!("package id {id} is missing from Cargo metadata names"));
        if RENDERER_PACKAGES.contains(&name.as_str()) {
            return Some(name.clone());
        }
        pending.extend(graph.get(&id).into_iter().flatten().cloned());
    }
    None
}

#[test]
fn portable_packages_have_no_resolved_renderer_dependency_path() {
    let metadata = metadata(None);
    let (names_by_id, graph) = resolved_graph(&metadata);
    for portable in PORTABLE_PACKAGES {
        let package_id = names_by_id
            .iter()
            .find_map(|(id, name)| (name == portable).then_some(id.as_str()))
            .unwrap_or_else(|| panic!("portable package {portable} missing from Cargo metadata"));
        assert_eq!(
            reaches_renderer(package_id, &names_by_id, &graph),
            None,
            "portable package {portable} reaches a renderer dependency"
        );
    }
}

/// The domain crates and the supervisor speak only the neutral contracts. The
/// profiles crate is OpenCode's pairing and discovery service and is not listed.
#[test]
fn neutral_crates_have_no_direct_provider_dependency() {
    let metadata = metadata(None);
    let packages = metadata["packages"].as_array().expect("metadata packages");
    for neutral in [
        "identity",
        "harness-api",
        "conversations",
        "projection",
        "presentation",
        "runtime",
        "client-core",
        "interactions",
        "storage-redb",
    ] {
        let package = packages
            .iter()
            .find(|package| package["name"] == neutral)
            .unwrap_or_else(|| panic!("{neutral} missing from Cargo metadata"));
        let provider: Vec<&str> = package["dependencies"]
            .as_array()
            .expect("package dependencies")
            .iter()
            // Dev dependencies decode recorded wire fixtures.
            .filter(|dependency| dependency["kind"] != "dev")
            .filter_map(|dependency| dependency["name"].as_str())
            .filter(|name| {
                [
                    "protocol-v2",
                    "transport",
                    "backend-opencode",
                    "backend-codex",
                ]
                .contains(name)
            })
            .collect();
        assert!(provider.is_empty(), "{neutral} depends on {provider:?}");
    }
}

/// OpenClient application and state crates speak the neutral contracts. The
/// wire DTOs and transport belong to the adapter boundary, not these packages.
#[test]
fn openclient_application_packages_have_no_production_wire_dependency() {
    let metadata = metadata(None);
    for package_name in ["client-core", "interactions", "sandcat-cli"] {
        let package = metadata["packages"]
            .as_array()
            .expect("metadata packages")
            .iter()
            .find(|package| package["name"] == package_name)
            .unwrap_or_else(|| panic!("{package_name} missing from Cargo metadata"));
        let wire: Vec<&str> = package["dependencies"]
            .as_array()
            .expect("package dependencies")
            .iter()
            // Optional dependencies count too: a feature enabling one would
            // still pull the production wire crate into this package.
            .filter(|dependency| dependency["kind"] != "dev")
            .filter_map(|dependency| dependency["name"].as_str())
            .filter(|name| {
                [
                    "protocol-v2",
                    "backend-opencode",
                    "backend-codex",
                    "transport",
                ]
                .contains(name)
            })
            .collect();
        assert!(
            wire.is_empty(),
            "{package_name} has production wire dependencies {wire:?}"
        );
    }
}

/// No core package may reach a renderer, whichever frontend would use it.
#[test]
fn core_packages_never_depend_on_a_renderer() {
    let metadata = metadata(None);
    let (names_by_id, graph) = resolved_graph(&metadata);
    for member in metadata["workspace_members"]
        .as_array()
        .expect("workspace members")
        .iter()
        .filter_map(Value::as_str)
    {
        assert_eq!(
            reaches_renderer(member, &names_by_id, &graph),
            None,
            "core package {member} reaches a renderer dependency"
        );
    }
}

#[test]
fn shared_crates_build_from_a_separate_cargo_consumer() {
    let temp = tempfile::tempdir().expect("temporary external consumer directory");
    let project = temp.path().join("external-reader");
    std::fs::create_dir_all(project.join("src")).expect("create external consumer");

    let workspace_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("OpenClient workspace root");
    let client_core = workspace_root.join("crates/client-core");
    let runtime = workspace_root.join("crates/runtime");
    let identity = workspace_root.join("crates/identity");
    let manifest = format!(
        "[package]\nname = \"external-reader\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\nclient-core = {{ path = {:?} }}\nruntime = {{ path = {:?} }}\nidentity = {{ path = {:?} }}\n",
        client_core.display().to_string(),
        runtime.display().to_string(),
        identity.display().to_string(),
    );
    std::fs::write(project.join("Cargo.toml"), manifest).expect("write external manifest");
    std::fs::write(
        project.join("src/main.rs"),
        "use identity::ServerId;\nuse runtime::ServerRegistry;\n\n#[tokio::main]\nasync fn main() {\n    let server = ServerId::new();\n    let runtime = tokio::runtime::Handle::current();\n    let directory = tempfile::tempdir().expect(\"storage directory\");\n    let registry = ServerRegistry::new(directory.path().join(\"external.redb\"), Default::default(), runtime).expect(\"registry\");\n    assert!(registry.servers().next().is_none());\n    assert_ne!(server, ServerId::new());\n    registry.shutdown().await.expect(\"shutdown\");\n}\n",
    )
    .expect("write external consumer");
    let cargo_toml = std::fs::read_to_string(project.join("Cargo.toml")).expect("manifest");
    let cargo_toml = format!("{cargo_toml}tokio = {{ version = \"1\", features = [\"macros\", \"rt-multi-thread\"] }}\ntempfile = \"3\"\n");
    std::fs::write(project.join("Cargo.toml"), cargo_toml).expect("add external runtime deps");

    let output = Command::new(std::env::var_os("CARGO").expect("CARGO executable path"))
        .args([
            "run",
            "--manifest-path",
            project
                .join("Cargo.toml")
                .to_str()
                .expect("manifest path is UTF-8"),
            "--offline",
        ])
        .env("CARGO_TARGET_DIR", temp.path().join("target"))
        .output()
        .expect("external cargo consumer must start");
    assert!(
        output.status.success(),
        "external consumer failed to build or run:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
