//! `#[rustfmt::skip]` is only for manual alignment or generated code, and
//! a `//` comment directly above the attribute must say which.

use crate::style::rule::Rule;
use crate::style::source_file::SourceFile;

/// Reports every `rustfmt::skip` attribute without a reason comment.
#[must_use]
pub(crate) fn check_rustfmt_skip_reason(file: &SourceFile) -> Vec<(Rule, usize, String)> {
    let lines: Vec<&str> = file.text.lines().collect();
    let mut findings = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        let trimmed = line.trim_start();
        let is_skip =
            trimmed.starts_with("#[rustfmt::skip") || trimmed.starts_with("#![rustfmt::skip");
        if !is_skip {
            continue;
        }
        let preceding = lines[..index]
            .iter()
            .rev()
            .map(|line| line.trim_start())
            .find(|line| !line.starts_with("#["));
        if !preceding.is_some_and(is_reason_comment) {
            findings.push((
                Rule::RustfmtSkipReason,
                index + 1,
                "add a `//` comment above saying why formatting is skipped (alignment or generated code)".to_owned(),
            ));
        }
    }
    findings
}

fn is_reason_comment(line: &str) -> bool {
    line.starts_with("//") && !line.starts_with("///") && !line.starts_with("//!")
}
