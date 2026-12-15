//! Translation of prompt attachments, delivery, goals, diffs and rewinds.

use harness_api as domain;
use protocol_v2 as wire;

/// Translates a reported delivery mode.
#[must_use]
pub const fn delivery(value: wire::Delivery) -> domain::Delivery {
    match value {
        wire::Delivery::Steer => domain::Delivery::Steer,
        // A future delivery mode is non-steerable: it waits like a queued
        // prompt rather than delivering immediately.
        wire::Delivery::Queue | wire::Delivery::Unknown => domain::Delivery::Queue,
    }
}

/// The wire form of a delivery mode.
#[must_use]
pub const fn wire_delivery(value: domain::Delivery) -> wire::Delivery {
    match value {
        domain::Delivery::Steer => wire::Delivery::Steer,
        domain::Delivery::Queue => wire::Delivery::Queue,
    }
}

/// Translates one changed file.
#[must_use]
pub fn file_diff(value: &wire::FileDiff) -> domain::FileDiff {
    domain::FileDiff {
        file: value.file.clone(),
        patch: value.patch.clone(),
        additions: value.additions,
        deletions: value.deletions,
        status: match value.status {
            wire::FileStatus::Added => domain::FileStatus::Added,
            wire::FileStatus::Deleted => domain::FileStatus::Deleted,
            wire::FileStatus::Modified => domain::FileStatus::Modified,
            wire::FileStatus::Unknown => domain::FileStatus::Unknown,
        },
        more: value.more,
    }
}

/// Translates a goal state.
#[must_use]
pub fn goal_state(value: &wire::GoalState) -> domain::GoalState {
    domain::GoalState {
        id: value.id.clone(),
        objective: value.objective.clone(),
        status: match value.status {
            wire::GoalStatus::Active => domain::GoalStatus::Active,
            wire::GoalStatus::Paused => domain::GoalStatus::Paused,
            wire::GoalStatus::Complete => domain::GoalStatus::Complete,
            wire::GoalStatus::Unknown => domain::GoalStatus::Unknown,
        },
        reason: value.reason.clone(),
        rounds: value.rounds,
        max_rounds: value.max_rounds,
    }
}

/// Translates a staged rewind whose files mode was chosen by the
/// caller at stage time. The wire state carries no mode, so the
/// stage-time choice is the only honest source for it: a
/// conversation-only stage must never be reported back as a
/// restore the user did not ask for.
#[must_use]
pub fn revert_state_with_mode(
    value: &wire::RevertState,
    files_mode: domain::RewindFiles,
) -> domain::RevertState {
    domain::RevertState {
        message_id: value.message_id.clone(),
        snapshot: value.snapshot.clone(),
        files: value.files.iter().map(file_diff).collect(),
        files_mode,
    }
}

/// Translates a staged rewind read back from the server, where no
/// mode was recorded. The wire state has no mode field, so the
/// staged choice is unknowable here; report the conservative
/// conversation-only mode rather than claiming files will be
/// restored. Callers that staged the rewind use
/// [`revert_state_with_mode`] with the choice they sent.
#[must_use]
pub fn revert_state(value: &wire::RevertState) -> domain::RevertState {
    revert_state_with_mode(value, domain::RewindFiles::ConversationOnly)
}

fn wire_mention(value: &domain::PromptMention) -> wire::PromptMention {
    wire::PromptMention {
        start: value.start,
        end: value.end,
        text: value.text.clone(),
    }
}

/// The wire form of a file attachment.
#[must_use]
pub fn wire_file_attachment(value: &domain::PromptFileAttachment) -> wire::PromptFileAttachment {
    wire::PromptFileAttachment {
        uri: value.uri.clone(),
        source: value.source.as_ref().map(|source| match source {
            domain::PromptFileSource::Inline => wire::PromptFileSource::Inline,
            domain::PromptFileSource::Uri { uri } => {
                wire::PromptFileSource::Uri { uri: uri.clone() }
            }
        }),
        name: value.name.clone(),
        description: value.description.clone(),
        mention: value.mention.as_ref().map(wire_mention),
    }
}

/// The wire form of an agent mention.
#[must_use]
pub fn wire_agent_attachment(value: &domain::PromptAgentAttachment) -> wire::PromptAgentAttachment {
    wire::PromptAgentAttachment {
        name: value.name.clone(),
        mention: value.mention.as_ref().map(wire_mention),
    }
}

/// Translates a pending prompt.
#[must_use]
pub fn inbox_user(value: &wire::InboxUser) -> domain::InboxUser {
    domain::InboxUser {
        id: value.id.clone(),
        session_id: value.session_id.clone(),
        time: domain::InboxTime {
            created: value.time.created,
        },
        payload: domain::InboxUserPayload {
            text: value.payload.text.clone(),
            files: value
                .payload
                .files
                .iter()
                .map(|file| domain::InboxFile {
                    name: file
                        .get("name")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_owned),
                })
                .collect(),
        },
        delivery: delivery(value.delivery),
    }
}

/// Translates a queued compaction.
#[must_use]
pub fn inbox_compaction(value: &wire::InboxCompaction) -> domain::InboxCompaction {
    domain::InboxCompaction {
        id: value.id.clone(),
        session_id: value.session_id.clone(),
        time: domain::InboxTime {
            created: value.time.created,
        },
        delivery: delivery(value.delivery),
    }
}

/// Translates a session's last outcome.
#[must_use]
pub const fn session_outcome(value: wire::SessionOutcome) -> domain::SessionOutcome {
    match value {
        wire::SessionOutcome::Succeeded => domain::SessionOutcome::Succeeded,
        wire::SessionOutcome::Failed => domain::SessionOutcome::Failed,
        wire::SessionOutcome::Interrupted => domain::SessionOutcome::Interrupted,
        wire::SessionOutcome::Unknown => domain::SessionOutcome::Unknown,
    }
}

/// Translates retained shell output.
#[must_use]
pub fn shell_output(value: wire::ShellOutput) -> domain::ShellOutput {
    domain::ShellOutput {
        text: value.output,
        cursor: value.cursor,
        size: value.size,
        truncated: value.truncated,
    }
}

#[cfg(test)]
mod tests {
    use super::revert_state;
    use super::revert_state_with_mode;
    use harness_api::RewindFiles;
    use protocol_v2::RevertState;

    fn wire() -> RevertState {
        RevertState {
            message_id: identity::MessageId::try_new("msg_1").expect("message id"),
            snapshot: Some("snap_1".to_owned()),
            files: Vec::new(),
        }
    }

    #[test]
    fn stage_time_mode_is_reported_not_guessed_restore() {
        assert_eq!(
            revert_state_with_mode(&wire(), RewindFiles::ConversationOnly).files_mode,
            RewindFiles::ConversationOnly,
            "a conversation-only stage must not come back claiming restore"
        );
        assert_eq!(
            revert_state_with_mode(&wire(), RewindFiles::Restore).files_mode,
            RewindFiles::Restore
        );
        assert_eq!(
            revert_state(&wire()).files_mode,
            RewindFiles::ConversationOnly,
            "an unrecorded mode is never claimed as a restore"
        );
    }
}
