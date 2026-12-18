//! Command-line parsing and dispatch.

use std::process::ExitCode;

use crate::commands;
use crate::error::TaskError;
use crate::project::Project;
use crate::project::PROJECTS;

const USAGE: &str = "\
usage: cargo xtask <command> [--project <name>]

commands:
  fmt      rustfmt --check on workspace members
  clippy   clippy on all targets, warnings denied
  test     the test suite
  doc      rustdoc with private items, warnings denied
  deps     manifest lint policy, plus cargo deny when deny.toml exists
  style    style-guide rules that rustfmt and clippy cannot express
  check    fmt, style, clippy, doc, deps
  ci       check, then test
  help     this message

--project limits the run to one workspace (default: all of them).";

/// A gate, or a sequence of gates, to run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Task {
    Fmt,
    Clippy,
    Test,
    Doc,
    Deps,
    Style,
    Check,
    Ci,
    Help,
}

type Gate = fn(&Project) -> Result<(), TaskError>;

impl Task {
    fn parse(name: &str) -> Option<Self> {
        let task = match name {
            "fmt" => Self::Fmt,
            "clippy" => Self::Clippy,
            "test" => Self::Test,
            "doc" => Self::Doc,
            "deps" => Self::Deps,
            "style" => Self::Style,
            "check" => Self::Check,
            "ci" => Self::Ci,
            "help" | "--help" | "-h" => Self::Help,
            _ => return None,
        };
        Some(task)
    }

    /// Returns the gates this task runs, in order.
    fn gates(self) -> Vec<Gate> {
        let check: [Gate; 5] = [
            commands::fmt,
            commands::style,
            commands::clippy,
            commands::doc,
            commands::deps,
        ];
        match self {
            Self::Fmt => vec![commands::fmt],
            Self::Clippy => vec![commands::clippy],
            Self::Test => vec![commands::test],
            Self::Doc => vec![commands::doc],
            Self::Deps => vec![commands::deps],
            Self::Style => vec![commands::style],
            Self::Check => check.to_vec(),
            Self::Ci => {
                let mut gates = check.to_vec();
                gates.push(commands::test);
                gates
            }
            Self::Help => Vec::new(),
        }
    }
}

/// Parses `args` (without the program name), runs the task, and returns
/// the process exit code.
pub(crate) fn run(args: impl Iterator<Item = String>) -> ExitCode {
    match parse_and_run(args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("xtask: {error}");
            ExitCode::FAILURE
        }
    }
}

fn parse_and_run(mut args: impl Iterator<Item = String>) -> Result<(), TaskError> {
    let Some(task_name) = args.next() else {
        println!("{USAGE}");
        return Ok(());
    };
    let Some(task) = Task::parse(&task_name) else {
        return Err(TaskError::Usage(format!(
            "unknown command `{task_name}`\n\n{USAGE}"
        )));
    };
    if task == Task::Help {
        println!("{USAGE}");
        return Ok(());
    }
    let projects = select_projects(args)?;
    for project in projects {
        for gate in task.gates() {
            gate(project)?;
        }
    }
    Ok(())
}

fn select_projects(
    mut args: impl Iterator<Item = String>,
) -> Result<Vec<&'static Project>, TaskError> {
    let mut selected: Option<String> = None;
    while let Some(arg) = args.next() {
        if arg != "--project" {
            return Err(TaskError::Usage(format!(
                "unexpected argument `{arg}`\n\n{USAGE}"
            )));
        }
        let Some(name) = args.next() else {
            return Err(TaskError::Usage("`--project` needs a name".to_owned()));
        };
        selected = Some(name);
    }
    let Some(name) = selected.filter(|name| name != "all") else {
        return Ok(PROJECTS.iter().collect());
    };
    match PROJECTS.iter().find(|project| project.name == name) {
        Some(project) => Ok(vec![project]),
        None => {
            let known: Vec<&str> = PROJECTS.iter().map(|project| project.name).collect();
            Err(TaskError::Usage(format!(
                "unknown project `{name}`; known: {}",
                known.join(", ")
            )))
        }
    }
}
