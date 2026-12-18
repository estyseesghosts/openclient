//! A parsed source file and the `xtask-allow` comments inside it.
//!
//! An allow comment names a rule and gives a reason:
//!
//! ```text
//! // xtask-allow(bool-parameter): mirrors the platform API's flag.
//! pub fn open(path: &Path, create: bool) -> File { ... }
//! ```
//!
//! It covers the next item: every line from the comment through the
//! first line after it that is not blank, a comment, or an attribute.
//! `xtask-allow-file(rule): reason` covers the whole file.

use std::fs;
use std::path::Path;
use std::path::PathBuf;

use crate::error::TaskError;
use crate::style::rule::Rule;

/// One parsed Rust source file.
#[derive(Debug)]
pub(crate) struct SourceFile {
    pub(crate) path: PathBuf,
    pub(crate) text: String,
    pub(crate) syntax: syn::File,
    pub(crate) kind: FileKind,
    allows: Vec<Allow>,
    /// Lines of malformed allow comments, reported as violations.
    pub(crate) malformed_allow_lines: Vec<usize>,
}

/// What role a file plays in its crate, judged from its path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileKind {
    /// Integration tests, benchmarks, or a dedicated test module file.
    Test,
    /// `main.rs`, `lib.rs`, `build.rs`, or a file under `src/bin/`.
    CrateRoot,
    /// Any other module file.
    Module,
}

#[derive(Debug, Clone, Copy)]
struct Allow {
    rule: Rule,
    /// First and last covered line; `None` covers the whole file.
    lines: Option<(usize, usize)>,
}

impl SourceFile {
    /// Reads and parses the file at `path`.
    ///
    /// # Errors
    ///
    /// Returns [`TaskError::Read`] or [`TaskError::Parse`].
    pub(crate) fn load(path: &Path) -> Result<Self, TaskError> {
        let text = fs::read_to_string(path).map_err(|source| TaskError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        let syntax = syn::parse_file(&text).map_err(|source| TaskError::Parse {
            path: path.to_path_buf(),
            source,
        })?;
        let (allows, malformed_allow_lines) = parse_allows(&text);
        Ok(Self {
            path: path.to_path_buf(),
            kind: classify(path),
            text,
            syntax,
            allows,
            malformed_allow_lines,
        })
    }

    /// Returns whether an allow comment covers `rule` at `line`.
    #[must_use]
    pub(crate) fn is_allowed(&self, rule: Rule, line: usize) -> bool {
        self.allows.iter().any(|allow| {
            allow.rule == rule
                && match allow.lines {
                    None => true,
                    Some((first, last)) => (first..=last).contains(&line),
                }
        })
    }
}

fn classify(path: &Path) -> FileKind {
    let components: Vec<&str> = path
        .components()
        .filter_map(|component| component.as_os_str().to_str())
        .collect();
    let in_test_dir = components
        .iter()
        .any(|component| matches!(*component, "tests" | "benches"));
    let stem = path
        .file_stem()
        .and_then(|stem| stem.to_str())
        .unwrap_or_default();
    if in_test_dir || stem == "tests" || stem.ends_with("_tests") || stem.ends_with("_test") {
        return FileKind::Test;
    }
    let in_bin_dir = components.windows(2).any(|pair| pair == ["src", "bin"]);
    if in_bin_dir || matches!(stem, "main" | "lib" | "build") {
        return FileKind::CrateRoot;
    }
    FileKind::Module
}

/// Returns the parsed allows and the line numbers of malformed ones.
fn parse_allows(text: &str) -> (Vec<Allow>, Vec<usize>) {
    let lines: Vec<&str> = text.lines().collect();
    let mut allows = Vec::new();
    let mut malformed = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        let line_number = index + 1;
        let Some(comment) = line.trim_start().strip_prefix("//") else {
            continue;
        };
        let comment = comment.trim_start();
        let (file_wide, rest) = if let Some(rest) = comment.strip_prefix("xtask-allow-file(") {
            (true, rest)
        } else if let Some(rest) = comment.strip_prefix("xtask-allow(") {
            (false, rest)
        } else {
            continue;
        };
        let Some((name, reason)) = rest.split_once("):") else {
            malformed.push(line_number);
            continue;
        };
        let (Some(rule), false) = (Rule::from_name(name.trim()), reason.trim().is_empty()) else {
            malformed.push(line_number);
            continue;
        };
        let covered = if file_wide {
            None
        } else {
            Some((line_number, covered_through(&lines, index)))
        };
        allows.push(Allow {
            rule,
            lines: covered,
        });
    }
    (allows, malformed)
}

/// Returns the 1-based number of the first code line after `index`.
fn covered_through(lines: &[&str], index: usize) -> usize {
    for (offset, line) in lines.iter().enumerate().skip(index + 1) {
        let trimmed = line.trim_start();
        let is_preamble =
            trimmed.is_empty() || trimmed.starts_with("//") || trimmed.starts_with("#[");
        if !is_preamble {
            return offset + 1;
        }
    }
    lines.len()
}

#[cfg(test)]
mod tests {
    use super::classify;
    use super::parse_allows;
    use super::FileKind;
    use crate::style::rule::Rule;
    use std::path::Path;

    #[test]
    fn an_allow_covers_through_its_attributes_to_the_item() {
        let text = "// xtask-allow(bool-parameter): mirrors libc.\n#[inline]\npub fn f(a: u8, b: bool) {}\n";
        let (allows, malformed) = parse_allows(text);
        assert!(malformed.is_empty());
        assert_eq!(allows.len(), 1);
        assert_eq!(allows[0].rule, Rule::BoolParameter);
        assert_eq!(allows[0].lines, Some((1, 3)));
    }

    #[test]
    fn an_allow_without_a_reason_or_rule_is_malformed() {
        let text =
            "// xtask-allow(bool-parameter):\n// xtask-allow(no-such-rule): why\nfn f() {}\n";
        let (allows, malformed) = parse_allows(text);
        assert!(allows.is_empty());
        assert_eq!(malformed, vec![1, 2]);
    }

    #[test]
    fn files_are_classified_by_path() {
        assert_eq!(classify(Path::new("crates/a/tests/it.rs")), FileKind::Test);
        assert_eq!(
            classify(Path::new("crates/a/src/parser_tests.rs")),
            FileKind::Test
        );
        assert_eq!(
            classify(Path::new("crates/a/src/lib.rs")),
            FileKind::CrateRoot
        );
        assert_eq!(
            classify(Path::new("crates/a/src/bin/tool.rs")),
            FileKind::CrateRoot
        );
        assert_eq!(
            classify(Path::new("crates/a/src/parser.rs")),
            FileKind::Module
        );
    }
}
