//! Repository task runner, invoked as `cargo xtask <command>`.
//!
//! Each command runs one quality gate (formatting, lints, tests,
//! documentation, manifest policy, or the style rules that clippy cannot
//! express) and exits non-zero when the gate fails. `cargo xtask help`
//! lists them.

mod cargo;
mod cli;
mod commands;
mod error;
mod project;
mod style;

use std::process::ExitCode;

fn main() -> ExitCode {
    cli::run(std::env::args().skip(1))
}
