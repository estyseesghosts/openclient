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
        let name = names_by_id.get(&id)?;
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

/// Frontends and the client state they share speak the neutral contracts. The
/// wire DTOs and transport reach them only through fixtures: dev dependencies, or the
/// desktop's optional capture evidence.
#[test]
fn frontends_have_no_wire_dto_dependency() {
    let repository_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
    for (workspace, frontend) in [
        ("core", "client-core"),
        ("core", "interactions"),
        ("core", "sandcat-cli"),
        ("sandcat", "sandcat-desktop"),
        ("sandcat", "sandcat-android"),
        ("margarita", "margarita"),
    ] {
        let metadata = metadata(Some(&repository_root.join(workspace).join("Cargo.toml")));
        let package = metadata["packages"]
            .as_array()
            .expect("metadata packages")
            .iter()
            .find(|package| package["name"] == frontend)
            .unwrap_or_else(|| panic!("{frontend} missing from Cargo metadata"));
        let wire: Vec<&str> = package["dependencies"]
            .as_array()
            .expect("package dependencies")
            .iter()
            .filter(|dependency| dependency["kind"] != "dev" && dependency["optional"] != true)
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
        assert!(wire.is_empty(), "{frontend} depends on {wire:?}");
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
fn desktop_does_not_depend_on_terminal_renderers() {
    let core_consumer = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let repository_root = core_consumer.join("../../..");
    let sandcat_manifest = repository_root.join("sandcat/Cargo.toml");
    let metadata = metadata(Some(&sandcat_manifest));
    let packages = metadata["packages"].as_array().expect("metadata packages");
    let desktop_id = packages
        .iter()
        .find(|package| package["name"] == "sandcat-desktop")
        .and_then(|package| package["id"].as_str())
        .expect("desktop package in metadata");
    let (names_by_id, graph) = resolved_graph(&metadata);
    let desktop_name = names_by_id.get(desktop_id).expect("desktop package name");
    assert_eq!(desktop_name, "sandcat-desktop");
    let terminal_packages = ["ratatui", "crossterm"];
    for terminal in terminal_packages {
        assert!(
            !graph_reaches_name(desktop_id, terminal, &names_by_id, &graph),
            "desktop dependency graph reaches {terminal}"
        );
    }
}

#[test]
fn future_marg_rs_must_not_depend_on_gui_packages() {
    let metadata = metadata(None);
    let (names_by_id, graph) = resolved_graph(&metadata);
    let Some(package_id) = names_by_id
        .iter()
        .find_map(|(id, name)| (name == "marg-rs").then_some(id.as_str()))
    else {
        return;
    };
    assert_eq!(
        reaches_renderer(package_id, &names_by_id, &graph),
        None,
        "marg-rs reaches a desktop or terminal renderer package"
    );
}

#[test]
fn shared_crates_build_from_a_separate_cargo_consumer() {
    let temp = tempfile::tempdir().expect("temporary external consumer directory");
    let project = temp.path().join("external-reader");
    std::fs::create_dir_all(project.join("src")).expect("create external consumer");

    let repository_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let client_core = repository_root.join("core/crates/client-core");
    let runtime = repository_root.join("core/crates/runtime");
    let identity = repository_root.join("core/crates/identity");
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
        .env("CARGO_TARGET_DIR", repository_root.join("core/target"))
        .output()
        .expect("external cargo consumer must start");
    assert!(
        output.status.success(),
        "external consumer failed to build or run:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn graph_reaches_name(
    start: &str,
    wanted: &str,
    names_by_id: &BTreeMap<String, String>,
    graph: &BTreeMap<String, Vec<String>>,
) -> bool {
    let mut pending = VecDeque::from([start.to_owned()]);
    let mut visited = BTreeSet::new();
    while let Some(id) = pending.pop_front() {
        if !visited.insert(id.clone()) {
            continue;
        }
        if names_by_id.get(&id).is_some_and(|name| name == wanted) {
            return true;
        }
        pending.extend(graph.get(&id).into_iter().flatten().cloned());
    }
    false
}
