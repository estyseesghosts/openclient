//! The slash commands Sandcat clients handle themselves, and their arguments.
//!
//! The vocabulary is closed: a name that is not listed here belongs to the
//! server or to nobody. `/goal` is deliberately absent, because it is a native
//! OpenCode command.

use harness_api::GoalModel;
use harness_api::ModelInfo;
use runtime::Feature;

/// One client-owned command.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LocalCommand {
    /// Compact the session context.
    Compact,
    /// Show connection and session details.
    Status,
    /// Show token and cost figures.
    Usage,
    /// Browse earlier prompts.
    Rewind,
    /// Revert file changes after review.
    Revert,
    /// Edit local acceptance criteria.
    Criteria,
    /// Edit the local plan.
    Plan,
    /// Browse prompt history.
    History,
    /// List commands.
    Help,
    /// Start a session.
    New,
    /// Show the session overview.
    Sessions,
    /// Fork the session.
    Fork,
    /// Rename the session.
    Rename,
    /// Stop the running turn.
    Interrupt,
    /// Show queued messages.
    Queue,
    /// Send text into the running turn.
    Steer,
    /// Switch agent.
    Agent,
    /// Switch model.
    Model,
    /// Switch model variant.
    Effort,
    /// Toggle detailed transcript.
    Transcript,
    /// Copy the last response.
    Copy,
    /// Show changed files.
    Diff,
    /// Save the transcript.
    Export,
}

/// How a command's argument text is treated.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Arguments {
    /// Nothing may follow the name.
    None,
    /// Something may follow the name.
    Optional(&'static str),
    /// Something must follow the name.
    Required(&'static str),
}

impl Arguments {
    /// The usage hint, when the command takes arguments.
    #[must_use]
    pub const fn hint(self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::Optional(hint) | Self::Required(hint) => Some(hint),
        }
    }
}

impl LocalCommand {
    /// Every command, in the order a list presents them.
    pub const ALL: [Self; 23] = [
        Self::Compact,
        Self::Status,
        Self::Usage,
        Self::Rewind,
        Self::Revert,
        Self::Criteria,
        Self::Plan,
        Self::History,
        Self::Help,
        Self::New,
        Self::Sessions,
        Self::Fork,
        Self::Rename,
        Self::Interrupt,
        Self::Queue,
        Self::Steer,
        Self::Agent,
        Self::Model,
        Self::Effort,
        Self::Transcript,
        Self::Copy,
        Self::Diff,
        Self::Export,
    ];

    /// Looks up a command by its name without the slash.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|command| command.name() == name)
    }

    /// The name without the slash.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Compact => "compact",
            Self::Status => "status",
            Self::Usage => "usage",
            Self::Rewind => "rewind",
            Self::Revert => "revert",
            Self::Criteria => "criteria",
            Self::Plan => "plan",
            Self::History => "history",
            Self::Help => "help",
            Self::New => "new",
            Self::Sessions => "sessions",
            Self::Fork => "fork",
            Self::Rename => "rename",
            Self::Interrupt => "interrupt",
            Self::Queue => "queue",
            Self::Steer => "steer",
            Self::Agent => "agent",
            Self::Model => "model",
            Self::Effort => "effort",
            Self::Transcript => "transcript",
            Self::Copy => "copy",
            Self::Diff => "diff",
            Self::Export => "export",
        }
    }

    /// One line saying what the command does.
    #[must_use]
    pub const fn description(self) -> &'static str {
        match self {
            Self::Compact => "Compact this session's context",
            Self::Status => "Show connection and session details",
            Self::Usage => "Show token and cost usage",
            Self::Rewind => "Browse earlier prompts and their file changes",
            Self::Revert => "Review and revert file changes",
            Self::Criteria => "Edit acceptance criteria kept on this device",
            Self::Plan => "Edit the plan kept on this device",
            Self::History => "Search earlier prompts",
            Self::Help => "List commands",
            Self::New => "Start a new session",
            Self::Sessions => "Show the session overview",
            Self::Fork => "Fork this session",
            Self::Rename => "Rename this session",
            Self::Interrupt => "Stop the running turn",
            Self::Queue => "Show queued messages",
            Self::Steer => "Send into the running turn",
            Self::Agent => "Switch agent",
            Self::Model => "Switch model",
            Self::Effort => "Switch model variant",
            Self::Transcript => "Toggle detailed transcript",
            Self::Copy => "Copy the last response",
            Self::Diff => "Show changed files",
            Self::Export => "Save the transcript to a file",
        }
    }

    /// What may follow the name.
    #[must_use]
    pub const fn arguments(self) -> Arguments {
        match self {
            Self::Criteria => Arguments::Optional("[criterion; criterion]"),
            Self::Plan => Arguments::Optional("[propose|adopt|accept|reject|clear|steps]"),
            Self::Rename => Arguments::Required("<title>"),
            Self::Steer => Arguments::Required("<text>"),
            Self::Agent => Arguments::Optional("[agent]"),
            Self::Model => Arguments::Optional("[provider/model#variant]"),
            Self::Effort => Arguments::Required("<variant>"),
            Self::Copy => Arguments::Optional("[last]"),
            _ => Arguments::None,
        }
    }

    /// Whether the command acts on one conversation.
    #[must_use]
    pub const fn needs_session(self) -> bool {
        !matches!(self, Self::Status | Self::Help | Self::New | Self::Sessions)
    }

    /// The harness feature the command cannot work without.
    #[must_use]
    pub const fn feature(self) -> Option<Feature> {
        match self {
            Self::Compact => Some(Feature::Compaction),
            // Both work on staged workspace rollback.
            Self::Rewind | Self::Revert => Some(Feature::Rewind),
            Self::Fork => Some(Feature::Fork),
            Self::Rename => Some(Feature::SessionEditing),
            Self::Queue => Some(Feature::Inbox),
            Self::Agent => Some(Feature::AgentSelection),
            Self::Model | Self::Effort => Some(Feature::ModelSelection),
            Self::Diff => Some(Feature::Diff),
            _ => None,
        }
    }

    /// Whether this command is offered under the given visibility facts.
    /// `/effort` needs a model variant somewhere in the catalog,
    /// `/queue` needs a durable inbox, and `/rewind`/`/revert` need
    /// staged rewind. `/steer` is offered without an inbox: sending
    /// into the running turn is exactly what a harness with nowhere to
    /// park a draft does instead of queueing. The native `/goal`
    /// surface is not a local command; see [`goal_visible`].
    #[must_use]
    pub const fn is_visible(self, visibility: CommandVisibility) -> bool {
        match self {
            Self::Effort => visibility.has_model_variants,
            Self::Queue => visibility.has_inbox,
            Self::Rewind | Self::Revert => visibility.has_rewind,
            _ => true,
        }
    }

    /// Whether the command reads from or writes to the server, and so cannot
    /// run while the connection is not ready.
    #[must_use]
    pub const fn needs_connection(self) -> bool {
        matches!(
            self,
            Self::Compact
                | Self::Rewind
                | Self::Revert
                | Self::New
                | Self::Fork
                | Self::Rename
                | Self::Interrupt
                | Self::Steer
                | Self::Agent
                | Self::Model
                | Self::Effort
                | Self::Diff
                | Self::Export
        )
    }
}

/// The harness facts that decide which local commands are offered.
///
/// The default is the conservative reading: no native goal model, no
/// model variants, no durable inbox and no staged rewind, so
/// `/effort`, `/queue`, `/rewind`, `/revert` and the native goal
/// surface all hide until a harness reports otherwise.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CommandVisibility {
    /// How the harness measures a native goal.
    pub goal_model: GoalModel,
    /// Whether the model catalog offers at least one variant.
    pub has_model_variants: bool,
    /// Whether the harness has a durable server inbox.
    pub has_inbox: bool,
    /// Whether the harness offers staged rewind.
    pub has_rewind: bool,
}

impl CommandVisibility {
    /// Every local command offered under these facts, in list order.
    #[must_use]
    pub fn visible(self) -> Vec<LocalCommand> {
        let mut offered = Vec::new();
        for command in LocalCommand::ALL {
            if command.is_visible(self) {
                offered.push(command);
            }
        }
        offered
    }

    /// Whether the native goal surface may be shown under these facts.
    #[must_use]
    pub const fn goal_visible(self) -> bool {
        goal_visible(self.goal_model)
    }
}

/// Whether the server's native goal command may be shown for a harness
/// with this goal model. `/goal` is deliberately not a local command (it
/// belongs to the server catalog); this is the gate that hides it when
/// the harness reports no native goal.
#[must_use]
pub const fn goal_visible(model: GoalModel) -> bool {
    model.is_supported()
}

/// Whether a model catalog offers at least one variant on any model.
/// An empty catalog has none, so `/effort` hides until variants load.
#[must_use]
pub fn catalog_has_variants(models: &[ModelInfo]) -> bool {
    models.iter().any(|model| !model.variants.is_empty())
}

/// A model named on the command line.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelChoice {
    /// Provider identity.
    pub provider: String,
    /// Model identity within the provider, which may itself contain slashes.
    pub model: String,
    /// Optional variant after `#`.
    pub variant: Option<String>,
}

impl ModelChoice {
    fn parse(text: &str) -> Option<Self> {
        let (reference, variant) = match text.split_once('#') {
            Some((reference, variant)) => (reference, Some(variant)),
            None => (text, None),
        };
        let (provider, model) = reference.split_once('/')?;
        let blank = |part: &str| part.is_empty() || part.contains(char::is_whitespace);
        if blank(provider)
            || blank(model)
            || variant.is_some_and(|part| blank(part) || part.contains('#'))
        {
            return None;
        }
        Some(Self {
            provider: provider.to_owned(),
            model: model.to_owned(),
            variant: variant.map(str::to_owned),
        })
    }
}

/// What `/plan` was asked to do.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PlanRequest {
    /// Show the plan.
    Show,
    /// Ask the agent for a proposal through a normal prompt.
    Propose,
    /// Take the last response as a proposal.
    Adopt,
    /// Accept the proposed plan.
    Accept,
    /// Reject the proposed plan.
    Reject,
    /// Remove the plan.
    Clear,
    /// Replace the plan with these steps.
    Set(String),
}

/// A local command with validated arguments.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LocalInvocation {
    /// `/compact`
    Compact,
    /// `/status`
    Status,
    /// `/usage`
    Usage,
    /// `/rewind`
    Rewind,
    /// `/revert`
    Revert,
    /// `/criteria`, with the new criteria when given.
    Criteria(Option<String>),
    /// `/plan`
    Plan(PlanRequest),
    /// `/history`
    History,
    /// `/help`
    Help,
    /// `/new`
    New,
    /// `/sessions`
    Sessions,
    /// `/fork`
    Fork,
    /// `/rename <title>`
    Rename(String),
    /// `/interrupt`
    Interrupt,
    /// `/queue`
    Queue,
    /// `/steer <text>`
    Steer(String),
    /// `/agent`, naming one or asking to choose.
    Agent(Option<String>),
    /// `/model`, naming one or asking to choose.
    Model(Option<ModelChoice>),
    /// `/effort <variant>`
    Effort(String),
    /// `/transcript`
    Transcript,
    /// `/copy`
    CopyLastResponse,
    /// `/diff`
    Diff,
    /// `/export`
    Export,
}

/// Why a local command's arguments were refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArgumentError {
    /// The command takes none.
    Unexpected,
    /// The command needs one.
    Missing,
    /// The text does not have the expected form.
    Malformed,
}

impl LocalInvocation {
    /// Validates `arguments`, already trimmed, for `command`.
    ///
    /// # Errors
    ///
    /// Returns [`ArgumentError`] when the text does not fit the command.
    pub fn parse(command: LocalCommand, arguments: &str) -> Result<Self, ArgumentError> {
        let given = (!arguments.is_empty()).then(|| arguments.to_owned());
        match command.arguments() {
            Arguments::None if given.is_some() => return Err(ArgumentError::Unexpected),
            Arguments::Required(_) if given.is_none() => return Err(ArgumentError::Missing),
            _ => {}
        }
        let text = arguments.to_owned();
        Ok(match command {
            LocalCommand::Compact => Self::Compact,
            LocalCommand::Status => Self::Status,
            LocalCommand::Usage => Self::Usage,
            LocalCommand::Rewind => Self::Rewind,
            LocalCommand::Revert => Self::Revert,
            LocalCommand::Criteria => Self::Criteria(given),
            LocalCommand::Plan => Self::Plan(match arguments {
                "" => PlanRequest::Show,
                "propose" => PlanRequest::Propose,
                "adopt" => PlanRequest::Adopt,
                "accept" => PlanRequest::Accept,
                "reject" => PlanRequest::Reject,
                "clear" => PlanRequest::Clear,
                _ => PlanRequest::Set(text),
            }),
            LocalCommand::History => Self::History,
            LocalCommand::Help => Self::Help,
            LocalCommand::New => Self::New,
            LocalCommand::Sessions => Self::Sessions,
            LocalCommand::Fork => Self::Fork,
            LocalCommand::Rename => Self::Rename(text),
            LocalCommand::Interrupt => Self::Interrupt,
            LocalCommand::Queue => Self::Queue,
            LocalCommand::Steer => Self::Steer(text),
            LocalCommand::Agent => Self::Agent(given),
            LocalCommand::Model => Self::Model(match given {
                Some(text) => Some(ModelChoice::parse(&text).ok_or(ArgumentError::Malformed)?),
                None => None,
            }),
            LocalCommand::Effort => Self::Effort(text),
            LocalCommand::Transcript => Self::Transcript,
            LocalCommand::Copy => match arguments {
                "" | "last" => Self::CopyLastResponse,
                _ => return Err(ArgumentError::Malformed),
            },
            LocalCommand::Diff => Self::Diff,
            LocalCommand::Export => Self::Export,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::ArgumentError;
    use super::LocalCommand;
    use super::LocalInvocation;
    use super::ModelChoice;

    #[test]
    fn every_name_is_unique_and_goal_is_never_local() {
        for command in LocalCommand::ALL {
            assert_eq!(LocalCommand::from_name(command.name()), Some(command));
        }
        assert_eq!(LocalCommand::from_name("goal"), None);
        assert_eq!(LocalCommand::from_name("server"), None);
    }

    #[test]
    fn effort_queue_and_rewind_hide_without_variants_inbox_or_rewind() {
        use harness_api::GoalModel;
        use harness_api::ModelInfo;
        use harness_api::ModelVariant;

        use super::catalog_has_variants;
        use super::goal_visible;
        use super::CommandVisibility;

        let hidden = CommandVisibility::default();
        assert!(!LocalCommand::Effort.is_visible(hidden));
        assert!(!LocalCommand::Queue.is_visible(hidden));
        assert!(!LocalCommand::Rewind.is_visible(hidden));
        assert!(!LocalCommand::Revert.is_visible(hidden));
        assert!(LocalCommand::Steer.is_visible(hidden));
        assert!(!hidden.goal_visible());
        assert!(!goal_visible(GoalModel::None));

        let bare = [ModelInfo {
            provider_id: "p".into(),
            id: "m".into(),
            name: None,
            kind: None,
            enabled: true,
            variants: Vec::new(),
            limit: None,
        }];
        assert!(!catalog_has_variants(&bare));
        assert!(!catalog_has_variants(&[]));

        let mut varianted = bare.clone();
        varianted[0].variants = vec![ModelVariant { id: "high".into() }];
        assert!(catalog_has_variants(&varianted));

        let shown = CommandVisibility {
            goal_model: GoalModel::Tokens,
            has_model_variants: true,
            has_inbox: true,
            has_rewind: true,
        };
        assert!(LocalCommand::Effort.is_visible(shown));
        assert!(LocalCommand::Queue.is_visible(shown));
        assert!(LocalCommand::Rewind.is_visible(shown));
        assert!(LocalCommand::Revert.is_visible(shown));
        assert!(shown.goal_visible());
        let offered = shown.visible();
        assert!(offered.contains(&LocalCommand::Effort));
        assert!(offered.contains(&LocalCommand::Queue));
        assert!(!hidden.visible().contains(&LocalCommand::Effort));
        assert!(!hidden.visible().contains(&LocalCommand::Queue));
        assert!(!hidden.visible().contains(&LocalCommand::Rewind));
        assert!(!hidden.visible().contains(&LocalCommand::Revert));
        // Steering survives without an inbox; queueing does not.
        assert!(hidden.visible().contains(&LocalCommand::Steer));
    }

    #[test]
    fn gated_commands_name_their_feature() {
        use runtime::Feature;

        assert_eq!(LocalCommand::Queue.feature(), Some(Feature::Inbox));
        assert_eq!(LocalCommand::Rewind.feature(), Some(Feature::Rewind));
        assert_eq!(LocalCommand::Revert.feature(), Some(Feature::Rewind));
        assert_eq!(
            LocalCommand::Effort.feature(),
            Some(Feature::ModelSelection)
        );
        // Steering into the running turn needs no durable inbox.
        assert_eq!(LocalCommand::Steer.feature(), None);
    }

    #[test]
    fn arguments_are_checked_per_command() {
        let parse = LocalInvocation::parse;
        assert_eq!(
            parse(LocalCommand::Compact, "extra"),
            Err(ArgumentError::Unexpected)
        );
        assert_eq!(parse(LocalCommand::Rename, ""), Err(ArgumentError::Missing));
        assert_eq!(
            parse(LocalCommand::Rename, "\"two  spaces\" – ünï"),
            Ok(LocalInvocation::Rename("\"two  spaces\" – ünï".into()))
        );
        assert_eq!(
            parse(LocalCommand::Model, "openrouter/meta/llama#high"),
            Ok(LocalInvocation::Model(Some(ModelChoice {
                provider: "openrouter".into(),
                model: "meta/llama".into(),
                variant: Some("high".into()),
            })))
        );
        for malformed in ["llama", "/llama", "a/", "a/b#", "a/b c", "a/b#c#d"] {
            assert_eq!(
                parse(LocalCommand::Model, malformed),
                Err(ArgumentError::Malformed),
                "{malformed}"
            );
        }
    }
}
