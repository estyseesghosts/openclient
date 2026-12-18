//! Style rules from the Rust style guide that rustfmt and clippy cannot
//! express on stable, checked by parsing every source file with `syn`.

mod check;
mod rule;
mod rules;
mod scope;
mod source_file;
mod violation;

pub(crate) use check::check_project;
