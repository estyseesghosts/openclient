//! Command-line grammar. Everything is checked before anything is contacted.

/// Which session the prompt goes to.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) enum Target {
    /// A new session.
    #[default]
    New,
    /// The most recently updated session of the location.
    Continue,
    /// A named session.
    Resume(String),
}

/// Parsed options.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Options {
    pub(crate) target: Target,
    pub(crate) prompt: String,
    pub(crate) print: bool,
    pub(crate) json: bool,
    pub(crate) local: bool,
    pub(crate) remote: Option<String>,
    pub(crate) cwd: Option<String>,
    pub(crate) provider: Option<String>,
    pub(crate) model: Option<String>,
    pub(crate) variant: Option<String>,
    pub(crate) agent: Option<String>,
    /// May start the local service when none is running (`--start-server`).
    /// The default, and `--no-start-server`, never start a process.
    pub(crate) start_server: bool,
}

pub(crate) const HELP: &str = "\
sandcat-cli [options] <prompt>

  --continue             send to the latest session in the directory
  --resume <id>          send to that session
  --local                use the local service (default)
  --start-server         start the local service if it is not running
  --no-start-server      never start a process (the default)
  --remote <name>        use a paired server by name, address or id
  --cwd <directory>      directory on the server
  --provider <id>        with --model
  --model <id>           model, or provider/model
  --variant <id>         with a model
  --agent <id>
  --print                wait for this prompt's answer and print it
  --json                 with --print, print a JSON record

Without --print the prompt is submitted and the session id printed.
SANDCAT_SERVER_URL and SANDCAT_SERVER_PASSWORD select a server directly.";

/// Parses arguments after the program name. `Ok(None)` asks for help.
pub(crate) fn parse(args: impl IntoIterator<Item = String>) -> Result<Option<Options>, String> {
    let mut options = Options::default();
    let mut words = Vec::new();
    let mut start: Option<bool> = None;
    let mut args = args.into_iter().peekable();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => return Ok(None),
            "--continue" => set_target(&mut options, Target::Continue)?,
            "--resume" => {
                // The next word, when there is one and it is not a flag, is
                // the id the user named. Sniffing for a `ses_` prefix here
                // would quietly turn any other id into prompt text and send
                // the prompt to the latest session instead. With no word
                // before the next flag (or the end), `--resume` alone
                // continues the latest session.
                let id = match args.peek() {
                    Some(next) if !next.is_empty() && !next.starts_with('-') => {
                        let next = args.next().unwrap_or_default();
                        Some(
                            identity::SessionId::try_new(&next)
                                .map_err(|error| format!("--resume needs a session id: {error}"))?
                                .into_string(),
                        )
                    }
                    _ => None,
                };
                set_target(&mut options, id.map_or(Target::Continue, Target::Resume))?;
            }
            "--print" => {
                if options.print {
                    return Err("--print given twice".into());
                }
                options.print = true;
            }
            "--json" => {
                if options.json {
                    return Err("--json given twice".into());
                }
                options.json = true;
            }
            "--local" => {
                if options.local {
                    return Err("--local given twice".into());
                }
                options.local = true;
            }
            "--start-server" | "--no-start-server" => {
                let wanted = arg == "--start-server";
                if start.is_some_and(|previous| previous != wanted) {
                    return Err("--start-server and --no-start-server exclude each other".into());
                }
                start = Some(wanted);
            }
            "--remote" => set_value(
                &mut options.remote,
                value(&mut args, "--remote")?,
                "--remote",
            )?,
            "--cwd" => set_value(&mut options.cwd, value(&mut args, "--cwd")?, "--cwd")?,
            "--provider" => set_value(
                &mut options.provider,
                value(&mut args, "--provider")?,
                "--provider",
            )?,
            "--model" => set_value(&mut options.model, value(&mut args, "--model")?, "--model")?,
            "--variant" => set_value(
                &mut options.variant,
                value(&mut args, "--variant")?,
                "--variant",
            )?,
            "--agent" => set_value(&mut options.agent, value(&mut args, "--agent")?, "--agent")?,
            "--" => words.extend(args.by_ref()),
            flag if flag.starts_with('-') => return Err(format!("unknown option {flag}")),
            _ => words.push(arg),
        }
    }
    options.prompt = words.join(" ");
    options.start_server = start == Some(true);
    if options.start_server && options.remote.is_some() {
        return Err("--start-server applies only to the local service".into());
    }
    if options.prompt.trim().is_empty() {
        return Err("a prompt is required".into());
    }
    if options.local && options.remote.is_some() {
        return Err("--local and --remote exclude each other".into());
    }
    if options.json && !options.print {
        return Err("--json needs --print".into());
    }
    if let Some(model) = options.model.clone() {
        if let (None, Some((provider, model))) = (&options.provider, model.split_once('/')) {
            // OC-08#10: `/m`, `p/` and `p/m/n` are not provider/model.
            if provider.is_empty() || model.is_empty() || model.contains('/') {
                return Err("--model must be provider/model with both parts set".into());
            }
            options.provider = Some(provider.to_owned());
            options.model = Some(model.to_owned());
        }
    }
    if options.model.is_some() != options.provider.is_some() {
        return Err("a model needs both a provider and a model id".into());
    }
    if options.variant.is_some() && options.model.is_none() {
        return Err("--variant needs --model".into());
    }
    Ok(Some(options))
}

fn set_target(options: &mut Options, target: Target) -> Result<(), String> {
    if options.target != Target::New {
        return Err("--continue and --resume exclude each other".into());
    }
    options.target = target;
    Ok(())
}

/// Sets a value option, rejecting a second occurrence instead of silently
/// keeping the last one.
fn set_value(slot: &mut Option<String>, value: String, name: &str) -> Result<(), String> {
    if slot.is_some() {
        return Err(format!("{name} given twice"));
    }
    *slot = Some(value);
    Ok(())
}

fn value(args: &mut impl Iterator<Item = String>, name: &str) -> Result<String, String> {
    args.next()
        .filter(|value| !value.starts_with("--") && !value.is_empty())
        .ok_or_else(|| format!("{name} needs a value"))
}

#[cfg(test)]
mod tests {
    use super::parse;
    use super::Target;

    fn of(line: &str) -> Result<Option<super::Options>, String> {
        parse(line.split_whitespace().map(str::to_owned))
    }

    #[test]
    fn grammar_is_checked_before_any_network_use() {
        let options = of("--resume ses_1 --model p/m --print say hi")
            .expect("valid")
            .expect("run");
        assert_eq!(options.target, Target::Resume("ses_1".into()));
        assert_eq!(options.provider.as_deref(), Some("p"));
        assert_eq!(options.prompt, "say hi");
        for bad in [
            "",
            "--continue --resume x hi",
            "--local --remote a hi",
            "--json hi",
            "--model m hi",
            "--model /m hi",
            "--model p/ hi",
            "--model / hi",
            "--model p/m/n hi",
            "--variant high hi",
            "--cwd --print hi",
            "--nope hi",
            "--start-server --no-start-server hi",
            "--start-server --remote a hi",
            "--remote a --remote b hi",
            "--cwd a --cwd b hi",
            "--provider p --provider q --model p/m hi",
            "--model p/m --model p/n hi",
            "--variant a --variant b --model p/m hi",
            "--agent a --agent b hi",
            "--local --local hi",
            "--print --print hi",
            "--print --json --json hi",
        ] {
            assert!(of(bad).is_err(), "{bad}");
        }
        assert_eq!(of("--help"), Ok(None));
    }

    #[test]
    fn starting_a_server_is_opt_in() {
        assert!(!of("hi").expect("valid").expect("run").start_server);
        assert!(
            !of("--no-start-server hi")
                .expect("valid")
                .expect("run")
                .start_server
        );
        assert!(
            of("--start-server hi")
                .expect("valid")
                .expect("run")
                .start_server
        );
    }

    #[test]
    fn resume_without_an_id_continues_the_latest_session() {
        let options = of("--resume --print say hi").expect("valid").expect("run");
        assert_eq!(options.target, Target::Continue);
        assert_eq!(options.prompt, "say hi");
    }

    #[test]
    fn resume_consumes_any_named_id_not_just_ses_prefixed_ones() {
        // Regression (audit #235): an id without the ses_ prefix used to be
        // left in the prompt while the latest session was chosen instead.
        let options = of("--resume native-42 say hi")
            .expect("valid")
            .expect("run");
        assert_eq!(options.target, Target::Resume("native-42".into()));
        assert_eq!(options.prompt, "say hi");
        let options = of("--resume ses_1 say hi").expect("valid").expect("run");
        assert_eq!(options.target, Target::Resume("ses_1".into()));
        assert_eq!(options.prompt, "say hi");
    }
}
