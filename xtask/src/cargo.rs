//! Runs cargo subcommands in a project's workspace root.

use std::env;
use std::ffi::OsString;
use std::process::Command;

use crate::error::TaskError;
use crate::project::Project;

/// A cargo invocation: its arguments and any extra environment.
#[derive(Debug, Default)]
pub(crate) struct CargoInvocation {
    args: Vec<String>,
    env: Vec<(String, String)>,
}

impl CargoInvocation {
    /// Starts an invocation of `cargo <args...>`.
    #[must_use]
    pub(crate) fn new(args: &[&str]) -> Self {
        Self {
            args: args.iter().map(|arg| (*arg).to_owned()).collect(),
            env: Vec::new(),
        }
    }

    /// Adds `--exclude <name>` for every package of `project` whose tests
    /// are skipped.
    #[must_use]
    pub(crate) fn excluding_test_skips(mut self, project: &Project) -> Self {
        for package in project.test_excluded_packages {
            println!(
                "xtask [{}]: skipping tests of `{}`: {}",
                project.name, package.name, package.reason
            );
            self.args.push("--exclude".to_owned());
            self.args.push(package.name.to_owned());
        }
        self
    }

    /// Appends arguments after the ones already given.
    #[must_use]
    pub(crate) fn args(mut self, args: &[&str]) -> Self {
        self.args.extend(args.iter().map(|arg| (*arg).to_owned()));
        self
    }

    /// Sets an environment variable for the child process.
    #[must_use]
    pub(crate) fn env(mut self, key: &str, value: &str) -> Self {
        self.env.push((key.to_owned(), value.to_owned()));
        self
    }

    /// Runs the invocation in `project`'s root, echoing it first.
    ///
    /// # Errors
    ///
    /// Returns [`TaskError::Spawn`] if cargo cannot be started and
    /// [`TaskError::Failed`] if it exits unsuccessfully.
    pub(crate) fn run_in(&self, project: &Project) -> Result<(), TaskError> {
        let display = self.display();
        println!("xtask [{}]: {display}", project.name);
        let cargo: OsString = env::var_os("CARGO").unwrap_or_else(|| OsString::from("cargo"));
        let status = Command::new(cargo)
            .args(&self.args)
            .envs(self.env.iter().map(|(key, value)| (key, value)))
            .current_dir(project.root_path())
            .status()
            .map_err(|source| TaskError::Spawn {
                command: display.clone(),
                source,
            })?;
        if status.success() {
            Ok(())
        } else {
            Err(TaskError::Failed {
                command: display,
                status,
            })
        }
    }

    fn display(&self) -> String {
        let mut text = String::new();
        for (key, value) in &self.env {
            text.push_str(&format!("{key}={value} "));
        }
        text.push_str("cargo ");
        text.push_str(&self.args.join(" "));
        text
    }
}
