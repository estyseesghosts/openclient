//! Classifying submitted composer text, and the commands offered while typing.
//!
//! A command is recognised only when `/` or `!` is the very first character,
//! so slashes in prose and pasted code stay prose. This differs on
//! purpose from crate::side_question, which trims leading whitespace
//! before looking for /btw: the composer classifier protects pasted
//! prose, the side-question interceptor runs on an already-trimmed
//! draft, and each keeps the rule its caller relies on. Local commands win over
//! server commands of the same name; `/server <name>` reaches the server one.
//! `//` sends a literal leading slash. Text that looks like a command but
//! cannot run is [`ComposerIntent::Invalid`], never a model prompt.

use std::fmt;

use harness_api::CommandInfo;
use runtime::Capabilities;
use runtime::Capability;
use runtime::Feature;

use crate::local_command::ArgumentError;
use crate::local_command::LocalCommand;
use crate::local_command::LocalInvocation;

/// The explicit escape to a server command that a local one shadows.
const SERVER_ESCAPE: &str = "server";
/// What harnesses without server commands call the session list.
const RESUME_ALIAS: &str = "resume";

/// What is known about the server's commands for the conversation's location.
#[derive(Clone, Copy, Debug)]
pub enum CommandCatalog<'a> {
    /// Read from the current connection for this location.
    Current(&'a [CommandInfo]),
    /// Not loaded, from an earlier connection, or for another location.
    Unavailable,
}

/// Whether the composer holds attachments or mentions.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ComposerAttachments {
    /// The composer holds attachments or mentions.
    Attached,
    /// The composer holds neither.
    Absent,
}

/// The facts classification depends on.
#[derive(Clone, Copy, Debug)]
pub struct IntentContext<'a> {
    /// Whether a conversation is selected.
    pub has_session: bool,
    /// Whether the server connection is ready.
    pub connected: bool,
    /// Whether the composer holds attachments or mentions.
    pub has_attachments: bool,
    /// The server commands.
    pub catalog: CommandCatalog<'a>,
    /// What the connected harness offers; `None` while that is unknown.
    pub capabilities: Option<Capabilities>,
}

impl IntentContext<'_> {
    fn lacks(&self, feature: Feature) -> bool {
        self.capabilities
            .is_some_and(|known| known.state(feature) == Capability::Unsupported)
    }
}

/// What submitting the composer would do.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ComposerIntent {
    /// A message to the model.
    Prompt(String),
    /// A command this client carries out.
    LocalCommand(LocalInvocation),
    /// A command the server advertises.
    ServerCommand {
        /// Name from the catalog.
        name: String,
        /// Argument text, otherwise as written.
        arguments: String,
    },
    /// A shell command to run in the session.
    ShellCommand(String),
    /// A command that must not run; the draft is kept.
    Invalid(CommandError),
}

/// Why command text cannot run.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CommandError {
    /// `/` with no name.
    MissingName,
    /// `!` with no command.
    EmptyShell,
    /// Neither a local nor an advertised server command.
    Unknown(String),
    /// The server's commands are not known, so the name cannot be checked.
    CatalogUnavailable(String),
    /// A local command's arguments are wrong.
    Arguments {
        /// The command.
        command: LocalCommand,
        /// What is wrong.
        error: ArgumentError,
    },
    /// The command needs a conversation.
    NeedsSession(String),
    /// The command needs a ready connection.
    NotConnected(String),
    /// The command cannot carry attachments or mentions.
    AttachmentsNotAllowed(String),
    /// The connected harness does not offer this.
    Unsupported(String),
}

impl fmt::Display for CommandError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingName => formatter.write_str("Type a command name after /."),
            Self::EmptyShell => formatter.write_str("Type a shell command after !."),
            Self::Unknown(name) => write!(
                formatter,
                "/{name} is not a command. Start with // to send it as a message."
            ),
            Self::CatalogUnavailable(name) => write!(
                formatter,
                "/{name} cannot be checked until the server's commands are loaded."
            ),
            Self::Arguments { command, error } => {
                let name = command.name();
                let hint = command.arguments().hint().unwrap_or_default();
                match error {
                    ArgumentError::Unexpected => write!(formatter, "/{name} takes no arguments."),
                    ArgumentError::Missing | ArgumentError::Malformed => {
                        write!(formatter, "Usage: /{name} {hint}")
                    }
                }
            }
            Self::NeedsSession(name) => write!(formatter, "Open a session to use {name}."),
            Self::NotConnected(name) => {
                write!(formatter, "{name} needs a ready server connection.")
            }
            Self::AttachmentsNotAllowed(name) => write!(
                formatter,
                "{name} cannot send attachments. Remove them first."
            ),
            Self::Unsupported(name) => {
                write!(formatter, "{name} is not available on this server.")
            }
        }
    }
}

impl std::error::Error for CommandError {}

/// Classifies composer text as submitted.
#[must_use]
pub fn classify(text: &str, context: IntentContext<'_>) -> ComposerIntent {
    if let Some(command) = text.strip_prefix('!') {
        return shell(command.trim(), context);
    }
    let Some(rest) = text.strip_prefix('/') else {
        return ComposerIntent::Prompt(text.to_owned());
    };
    if rest.starts_with('/') {
        return ComposerIntent::Prompt(rest.to_owned());
    }
    let (name, arguments) = split_name(rest);
    if name.is_empty() {
        return ComposerIntent::Invalid(CommandError::MissingName);
    }
    if name == SERVER_ESCAPE {
        let (inner, inner_arguments) = split_name(arguments);
        if inner.is_empty() {
            return ComposerIntent::Invalid(CommandError::MissingName);
        }
        return server(inner, inner_arguments, context);
    }
    match LocalCommand::from_name(name) {
        Some(command) => local(command, arguments, context),
        // Offered only where no server command can be shadowed.
        None if name == RESUME_ALIAS && context.lacks(Feature::Commands) => {
            local(LocalCommand::Sessions, arguments, context)
        }
        None => server(name, arguments, context),
    }
}

fn split_name(text: &str) -> (&str, &str) {
    match text.split_once(char::is_whitespace) {
        Some((name, arguments)) => (name, arguments.trim()),
        None => (text, ""),
    }
}

fn shell(command: &str, context: IntentContext<'_>) -> ComposerIntent {
    let named = || "A shell command".to_owned();
    let error = if command.is_empty() {
        CommandError::EmptyShell
    } else if context.lacks(Feature::Shell) {
        CommandError::Unsupported(named())
    } else if !context.has_session {
        CommandError::NeedsSession(named())
    } else if !context.connected {
        CommandError::NotConnected(named())
    } else if context.has_attachments {
        CommandError::AttachmentsNotAllowed(named())
    } else {
        return ComposerIntent::ShellCommand(command.to_owned());
    };
    ComposerIntent::Invalid(error)
}

fn local(command: LocalCommand, arguments: &str, context: IntentContext<'_>) -> ComposerIntent {
    let named = || format!("/{}", command.name());
    let invocation = match LocalInvocation::parse(command, arguments) {
        Ok(invocation) => invocation,
        Err(error) => {
            return ComposerIntent::Invalid(CommandError::Arguments { command, error });
        }
    };
    let unsupported = command
        .feature()
        .is_some_and(|feature| context.lacks(feature));
    let error = if unsupported {
        CommandError::Unsupported(named())
    } else if command.needs_session() && !context.has_session {
        CommandError::NeedsSession(named())
    } else if command.needs_connection() && !context.connected {
        CommandError::NotConnected(named())
    } else if context.has_attachments && command != LocalCommand::Steer {
        CommandError::AttachmentsNotAllowed(named())
    } else {
        return ComposerIntent::LocalCommand(invocation);
    };
    ComposerIntent::Invalid(error)
}

fn server(name: &str, arguments: &str, context: IntentContext<'_>) -> ComposerIntent {
    let named = || format!("/{name}");
    let error = if context.lacks(Feature::Commands) {
        CommandError::Unsupported(named())
    } else if !context.has_session {
        CommandError::NeedsSession(named())
    } else if !context.connected {
        CommandError::NotConnected(named())
    } else {
        match context.catalog {
            CommandCatalog::Unavailable => CommandError::CatalogUnavailable(name.to_owned()),
            CommandCatalog::Current(commands) => {
                if commands.iter().any(|command| command.name == name) {
                    return ComposerIntent::ServerCommand {
                        name: name.to_owned(),
                        arguments: arguments.to_owned(),
                    };
                }
                CommandError::Unknown(name.to_owned())
            }
        }
    };
    ComposerIntent::Invalid(error)
}

/// Who carries out a suggested command.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommandSource {
    /// This client.
    Local,
    /// The server.
    Server,
    /// An `@agent` mention.
    Agent,
    /// An `@` file or folder on the session's server.
    File,
}

/// One command offered to the reader.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommandSuggestion {
    /// Name without the slash.
    pub name: String,
    /// What to put in the composer to select it.
    pub insertion: String,
    /// One-line purpose.
    pub description: String,
    /// Argument hint, when it takes arguments.
    pub hint: Option<&'static str>,
    /// Who runs it.
    pub source: CommandSource,
}

/// [`commands`] without the ones the connected harness cannot carry out.
#[must_use]
pub fn supported_commands(
    catalog: CommandCatalog<'_>,
    capabilities: Capabilities,
) -> Vec<CommandSuggestion> {
    let lacks = |feature| capabilities.state(feature) == Capability::Unsupported;
    commands(catalog)
        .into_iter()
        .filter(|suggestion| match suggestion.source {
            CommandSource::Server => !lacks(Feature::Commands),
            CommandSource::Local => LocalCommand::from_name(&suggestion.name)
                .and_then(LocalCommand::feature)
                .is_none_or(|feature| !lacks(feature)),
            CommandSource::Agent | CommandSource::File => true,
        })
        .collect()
}

/// Every command, local first. A server command shadowed by a local one is
/// offered through the `/server` escape.
#[must_use]
pub fn commands(catalog: CommandCatalog<'_>) -> Vec<CommandSuggestion> {
    let local = LocalCommand::ALL.into_iter().map(|command| {
        let space = if command.arguments().hint().is_some() {
            " "
        } else {
            ""
        };
        CommandSuggestion {
            name: command.name().to_owned(),
            insertion: format!("/{}{space}", command.name()),
            description: command.description().to_owned(),
            hint: command.arguments().hint(),
            source: CommandSource::Local,
        }
    });
    let advertised = match catalog {
        CommandCatalog::Current(commands) => commands,
        CommandCatalog::Unavailable => &[],
    };
    let server = advertised.iter().map(|command| {
        let shadowed =
            command.name == SERVER_ESCAPE || LocalCommand::from_name(&command.name).is_some();
        let insertion = if shadowed {
            format!("/{SERVER_ESCAPE} {}", command.name)
        } else {
            format!("/{}", command.name)
        };
        CommandSuggestion {
            name: command.name.clone(),
            insertion,
            description: command
                .description
                .clone()
                .unwrap_or_else(|| "Server command".to_owned()),
            hint: None,
            source: CommandSource::Server,
        }
    });
    local.chain(server).collect()
}

/// The commands to offer for the composer text as typed so far: only while the
/// text is a single unfinished command name.
#[must_use]
pub fn suggestions(text: &str, catalog: CommandCatalog<'_>) -> Vec<CommandSuggestion> {
    let Some(prefix) = text.strip_prefix('/') else {
        return Vec::new();
    };
    if prefix.starts_with('/') || prefix.contains(char::is_whitespace) {
        return Vec::new();
    }
    let mut found = commands(catalog);
    found.retain(|command| command.name.starts_with(prefix));
    found
}

#[cfg(test)]
mod tests {
    use harness_api::CommandInfo;

    use super::classify;
    use super::suggestions;
    use super::CommandCatalog;
    use super::CommandError;
    use super::ComposerIntent;
    use super::IntentContext;
    use crate::local_command::ArgumentError;
    use crate::local_command::LocalCommand;
    use crate::local_command::LocalInvocation;

    fn catalog() -> Vec<CommandInfo> {
        ["goal", "compact", "review"]
            .into_iter()
            .map(|name| CommandInfo {
                name: name.into(),
                description: None,
            })
            .collect()
    }

    fn ready(commands: &[CommandInfo]) -> IntentContext<'_> {
        IntentContext {
            has_session: true,
            connected: true,
            has_attachments: false,
            capabilities: None,
            catalog: CommandCatalog::Current(commands),
        }
    }

    fn server(name: &str, arguments: &str) -> ComposerIntent {
        ComposerIntent::ServerCommand {
            name: name.into(),
            arguments: arguments.into(),
        }
    }

    #[test]
    fn prose_code_and_escapes_stay_prompts() {
        let commands = catalog();
        for text in [
            "plain",
            "see /compact in the docs",
            " /compact",
            "```\n/compact\n```",
            "line\n!ls",
        ] {
            assert_eq!(
                classify(text, ready(&commands)),
                ComposerIntent::Prompt(text.into()),
                "{text:?}"
            );
        }
        assert_eq!(
            classify("//compact now", ready(&commands)),
            ComposerIntent::Prompt("/compact now".into())
        );
    }

    #[test]
    fn local_wins_and_the_escape_reaches_the_server() {
        let commands = catalog();
        let context = ready(&commands);
        assert_eq!(
            classify("/compact", context),
            ComposerIntent::LocalCommand(LocalInvocation::Compact)
        );
        assert_eq!(
            classify("/server compact now", context),
            server("compact", "now")
        );
        assert_eq!(classify("/goal pause", context), server("goal", "pause"));
        assert_eq!(
            classify("/review a  \"b  c\"\nünï", context),
            server("review", "a  \"b  c\"\nünï")
        );
    }

    #[test]
    fn anything_that_cannot_run_is_invalid_rather_than_prompted() {
        let commands = catalog();
        let context = ready(&commands);
        let invalid = |text, context| match classify(text, context) {
            ComposerIntent::Invalid(error) => error,
            other => panic!("{text:?} became {other:?}"),
        };
        assert_eq!(invalid("/", context), CommandError::MissingName);
        assert_eq!(invalid("/server", context), CommandError::MissingName);
        assert_eq!(invalid("! ", context), CommandError::EmptyShell);
        assert_eq!(
            invalid("/usr/bin", context),
            CommandError::Unknown("usr/bin".into())
        );
        assert_eq!(
            invalid("/compact extra", context),
            CommandError::Arguments {
                command: LocalCommand::Compact,
                error: ArgumentError::Unexpected,
            }
        );
        let stale = IntentContext {
            catalog: CommandCatalog::Unavailable,
            ..context
        };
        assert_eq!(
            invalid("/goal", stale),
            CommandError::CatalogUnavailable("goal".into())
        );
        let offline = IntentContext {
            connected: false,
            ..context
        };
        assert_eq!(
            invalid("/goal", offline),
            CommandError::NotConnected("/goal".into())
        );
        assert_eq!(
            invalid("/compact", offline),
            CommandError::NotConnected("/compact".into())
        );
        let no_session = IntentContext {
            has_session: false,
            ..context
        };
        assert_eq!(
            invalid("/usage", no_session),
            CommandError::NeedsSession("/usage".into())
        );
        assert_eq!(
            classify("/status", no_session),
            ComposerIntent::LocalCommand(LocalInvocation::Status)
        );
        let attached = IntentContext {
            has_attachments: true,
            ..context
        };
        assert_eq!(
            invalid("/compact", attached),
            CommandError::AttachmentsNotAllowed("/compact".into())
        );
        assert_eq!(classify("/review", attached), server("review", ""));
    }

    #[test]
    fn suggestions_stop_once_the_name_is_finished() {
        let commands = catalog();
        let catalog = CommandCatalog::Current(&commands);
        let names: Vec<_> = suggestions("/co", catalog)
            .into_iter()
            .map(|command| command.insertion)
            .collect();
        assert_eq!(names, ["/compact", "/copy ", "/server compact"]);
        assert!(suggestions("/compact ", catalog).is_empty());
        assert!(suggestions("hello /co", catalog).is_empty());
        assert!(suggestions("//co", catalog).is_empty());
    }

    #[test]
    fn commands_a_harness_lacks_are_refused_not_sent() {
        // Capabilities that declare nothing stand for a minimal harness.
        let context = IntentContext {
            capabilities: Some(runtime::Capabilities::default()),
            catalog: CommandCatalog::Unavailable,
            ..ready(&[])
        };
        for text in [
            "/revert",
            "/rewind",
            "/queue",
            "/diff",
            "/goal ship it",
            "!ls",
        ] {
            assert!(
                matches!(
                    classify(text, context),
                    ComposerIntent::Invalid(CommandError::Unsupported(_))
                ),
                "{text}"
            );
        }
        assert_eq!(
            classify("/resume", context),
            ComposerIntent::LocalCommand(LocalInvocation::Sessions)
        );
        // Steering into the running turn survives without an inbox.
        assert_eq!(
            classify("/steer keep going", context),
            ComposerIntent::LocalCommand(LocalInvocation::Steer("keep going".into()))
        );
        // The supported list hides what this harness cannot carry out.
        let offered: Vec<String> = super::supported_commands(
            CommandCatalog::Unavailable,
            runtime::Capabilities::default(),
        )
        .into_iter()
        .map(|suggestion| suggestion.name)
        .collect();
        for hidden in ["rewind", "revert", "queue", "effort"] {
            assert!(!offered.iter().any(|name| name == hidden), "{hidden}");
        }
        // Server commands are hidden too when the harness lacks them.
        let server_catalog = catalog();
        let offered_with_server: Vec<String> = super::supported_commands(
            CommandCatalog::Current(&server_catalog),
            runtime::Capabilities::default(),
        )
        .into_iter()
        .map(|suggestion| suggestion.name)
        .collect();
        assert!(
            !offered_with_server.iter().any(|name| name == "review"),
            "a server command must not be offered without the commands feature"
        );
        assert!(offered.iter().any(|name| name == "steer"));
        assert_eq!(
            classify("//revert", context),
            ComposerIntent::Prompt("/revert".into())
        );
    }
}
