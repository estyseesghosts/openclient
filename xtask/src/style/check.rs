//! Runs every style rule over a project's source files.

use std::path::Path;

use syn::visit::Visit;
use walkdir::DirEntry;
use walkdir::WalkDir;

use crate::error::TaskError;
use crate::project::Project;
use crate::style::rule::Rule;
use crate::style::rules;
use crate::style::source_file::SourceFile;
use crate::style::violation::Violation;

/// Directory names never scanned, wherever they appear.
const SKIPPED_DIRECTORY_NAMES: [&str; 5] = ["target", ".git", ".jj", "node_modules", "vendor"];

/// Checks every `.rs` file under `project` and prints each violation.
///
/// # Errors
///
/// Returns [`TaskError::StyleViolations`] when any rule is broken, and
/// read or parse errors for files that cannot be checked.
pub(crate) fn check_project(project: &Project) -> Result<(), TaskError> {
    let root = project.root_path();
    println!(
        "xtask [{}]: style rules over {}",
        project.name,
        root.display()
    );
    let mut violations = Vec::new();
    let entries = WalkDir::new(&root)
        .sort_by_file_name()
        .into_iter()
        .filter_entry(|entry| !is_skipped(entry, &root, project));
    for entry in entries {
        let entry = entry.map_err(|error| TaskError::Read {
            path: error.path().map(Path::to_path_buf).unwrap_or_default(),
            source: error.into(),
        })?;
        let is_rust_file = entry.file_type().is_file()
            && entry
                .path()
                .extension()
                .is_some_and(|extension| extension == "rs");
        if is_rust_file {
            let file = SourceFile::load(entry.path())?;
            violations.extend(check_file(&file, &root));
        }
    }
    for violation in &violations {
        println!("{violation}");
    }
    if violations.is_empty() {
        Ok(())
    } else {
        Err(TaskError::StyleViolations {
            count: violations.len(),
        })
    }
}

fn is_skipped(entry: &DirEntry, root: &Path, project: &Project) -> bool {
    if !entry.file_type().is_dir() {
        return false;
    }
    let name = entry.file_name().to_string_lossy();
    if SKIPPED_DIRECTORY_NAMES.contains(&name.as_ref()) {
        return true;
    }
    let relative = entry.path().strip_prefix(root).unwrap_or(entry.path());
    project
        .style_skip_dirs
        .iter()
        .any(|skipped| relative == Path::new(skipped))
}

/// Returns the unsuppressed violations in `file`, with paths relative to
/// `root`.
fn check_file(file: &SourceFile, root: &Path) -> Vec<Violation> {
    let mut visitor = rules::StyleVisitor::new(file);
    visitor.visit_file(&file.syntax);
    let mut findings = visitor.findings;
    findings.extend(rules::check_non_leaf_module(file));
    findings.extend(rules::check_rustfmt_skip_reason(file));
    findings.extend(rules::check_unstable_feature(file));
    for line in &file.malformed_allow_lines {
        findings.push((
            Rule::AllowComment,
            *line,
            "write `xtask-allow(<rule>): <reason>` with a known rule and a reason".to_owned(),
        ));
    }
    let relative = file.path.strip_prefix(root).unwrap_or(&file.path);
    let mut violations: Vec<Violation> = findings
        .into_iter()
        .filter(|(rule, line, _)| *rule == Rule::AllowComment || !file.is_allowed(*rule, *line))
        .map(|(rule, line, message)| Violation {
            path: relative.to_path_buf(),
            line,
            rule,
            message,
        })
        .collect();
    violations.sort_by_key(|violation| violation.line);
    violations
}
