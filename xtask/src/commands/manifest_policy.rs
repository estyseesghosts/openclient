//! Manifest policy: every member inherits the workspace lints, and
//! `cargo deny` passes where the project configures it.

use std::fs;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;

use serde_json::Value;

use crate::cargo::CargoInvocation;
use crate::error::TaskError;
use crate::project::Project;

/// Checks manifest policy, then runs `cargo deny check` when the project
/// has a `deny.toml`.
///
/// # Errors
///
/// Returns [`TaskError::ManifestPolicy`] when a member manifest does not
/// opt into the workspace lints, and propagates `cargo metadata` and
/// `cargo deny` failures.
pub(crate) fn deps(project: &Project) -> Result<(), TaskError> {
    let manifests = member_manifests(project)?;
    let mut violations = 0;
    for (package, manifest) in &manifests {
        let text = fs::read_to_string(manifest).map_err(|source| TaskError::Read {
            path: manifest.clone(),
            source,
        })?;
        let inherits = inherits_workspace_lints(&text);
        let inline_allowed = project.inline_lint_packages.contains(&package.as_str());
        let compliant = if inline_allowed {
            has_inline_lints(&text)
        } else {
            inherits
        };
        if !compliant {
            violations += 1;
            let expected = if inline_allowed {
                "inline `[lints.rust]` and `[lints.clippy]` tables"
            } else {
                "`[lints]` with `workspace = true`"
            };
            println!(
                "{}: package `{package}` needs {expected}",
                manifest.display()
            );
        }
    }
    if violations > 0 {
        return Err(TaskError::ManifestPolicy { count: violations });
    }
    if project.root_path().join("deny.toml").is_file() {
        CargoInvocation::new(&["deny", "check"]).run_in(project)?;
    }
    Ok(())
}

/// Returns `(package name, manifest path)` for every workspace member.
fn member_manifests(project: &Project) -> Result<Vec<(String, PathBuf)>, TaskError> {
    let command = "cargo metadata --format-version 1 --no-deps --locked";
    let output = Command::new("cargo")
        .args(["metadata", "--format-version", "1", "--no-deps", "--locked"])
        .current_dir(project.root_path())
        .output()
        .map_err(|source| TaskError::Spawn {
            command: command.to_owned(),
            source,
        })?;
    if !output.status.success() {
        return Err(TaskError::Failed {
            command: command.to_owned(),
            status: output.status,
        });
    }
    let metadata: Value = serde_json::from_slice(&output.stdout)
        .map_err(|error| TaskError::Metadata(error.to_string()))?;
    let Some(packages) = metadata.get("packages").and_then(Value::as_array) else {
        return Err(TaskError::Metadata("no `packages` array".to_owned()));
    };
    let mut manifests = Vec::with_capacity(packages.len());
    for package in packages {
        let name = package.get("name").and_then(Value::as_str);
        let manifest = package.get("manifest_path").and_then(Value::as_str);
        let (Some(name), Some(manifest)) = (name, manifest) else {
            return Err(TaskError::Metadata(
                "package without name or manifest_path".to_owned(),
            ));
        };
        manifests.push((name.to_owned(), Path::new(manifest).to_path_buf()));
    }
    Ok(manifests)
}

/// Returns whether `manifest` has a `[lints]` table with `workspace = true`.
fn inherits_workspace_lints(manifest: &str) -> bool {
    let mut in_lints = false;
    for line in manifest.lines() {
        let line = line.trim();
        if line.starts_with('[') {
            in_lints = line == "[lints]";
        } else if in_lints && line.replace(' ', "") == "workspace=true" {
            return true;
        }
    }
    false
}

/// Returns whether `manifest` defines its own rust and clippy lint tables.
fn has_inline_lints(manifest: &str) -> bool {
    let has_table = |header: &str| manifest.lines().any(|line| line.trim() == header);
    has_table("[lints.rust]") && has_table("[lints.clippy]")
}

#[cfg(test)]
mod tests {
    use super::has_inline_lints;
    use super::inherits_workspace_lints;

    #[test]
    fn workspace_lint_inheritance_is_detected_only_inside_the_lints_table() {
        assert!(inherits_workspace_lints(
            "[package]\nname = \"a\"\n\n[lints]\nworkspace = true\n"
        ));
        assert!(!inherits_workspace_lints("[package]\nworkspace = true\n"));
        assert!(!inherits_workspace_lints("[package]\nname = \"a\"\n"));
    }

    #[test]
    fn inline_lints_need_both_tables() {
        assert!(has_inline_lints(
            "[lints.rust]\na = \"deny\"\n[lints.clippy]\nb = \"deny\"\n"
        ));
        assert!(!has_inline_lints("[lints.rust]\na = \"deny\"\n"));
    }
}
