//! Translation of prompt attachments, delivery, goals, diffs and rewinds.

use std::collections::BTreeMap;

use harness_api as domain;
use protocol_v2 as wire;
use serde_json::Value;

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

/// Translates a usage limits answer into the neutral report.
///
/// The location is captured on the report. A Go window becomes a meter named
/// for its window; a Console budget becomes a `budget` meter carrying its
/// amounts in `extra`, because a budget reports money, not a percentage.
#[must_use]
pub(crate) fn usage_report(value: wire::UsageLimits, location: &str) -> domain::UsageReport {
    let workspace = value.workspace;
    let mut account = domain::UsageAccount {
        id: workspace.as_ref().map(|workspace| workspace.id.clone()),
        name: workspace
            .as_ref()
            .and_then(|workspace| workspace.name.clone()),
        usage_url: workspace
            .as_ref()
            .map(|workspace| workspace.usage_url.clone()),
        meters: Vec::new(),
        extra: workspace
            .map(|workspace| workspace.extra)
            .unwrap_or_default(),
    };
    if let Some(go) = value.go {
        account.meters.push(go_meter("rolling", go.rolling));
        account.meters.push(go_meter("weekly", go.weekly));
        account.meters.push(go_meter("monthly", go.monthly));
        account.extra.extend(go.extra);
    }
    for budget in value.budgets {
        account.meters.push(budget_meter(&budget));
    }
    domain::UsageReport {
        location: Some(location.to_owned()),
        accounts: vec![account],
        extra: value.extra,
    }
}

fn go_meter(kind: &str, meter: wire::UsageMeter) -> domain::UsageMeter {
    domain::UsageMeter {
        kind: kind.to_owned(),
        label: None,
        window_minutes: None,
        used_percent: Some(meter.percent),
        limited: Some(meter.limited),
        resets_at: Some(meter.resets_at / 1000.0),
        extra: meter.extra,
    }
}

fn budget_meter(budget: &wire::UsageBudget) -> domain::UsageMeter {
    let id = budget.id.clone();
    let resets_at = Some(budget.resets_at / 1000.0);
    let mut extra: BTreeMap<String, Value> = match serde_json::to_value(budget) {
        Ok(Value::Object(fields)) => fields.into_iter().collect(),
        _ => BTreeMap::new(),
    };
    // The label carries the identifier and resets_at carries the reset instant.
    extra.remove("id");
    extra.remove("resetsAt");
    domain::UsageMeter {
        kind: "budget".to_owned(),
        label: Some(id),
        window_minutes: None,
        used_percent: None,
        limited: None,
        resets_at,
        extra,
    }
}

/// Typed file changes a tool reported in its metadata (`metadata.files`).
///
/// Only the server's own entries count. An entry that does not decode as a
/// changed file is dropped rather than repaired, and missing `files` means
/// the tool reported no changes. Nothing is derived from edit input.
#[must_use]
pub(crate) fn tool_changes(metadata: &Value) -> Vec<domain::FileDiff> {
    metadata
        .get("files")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(file_change)
        .collect()
}

/// Decodes one `metadata.files` entry. OpenCode omits `patch` for a file it
/// reports by counts alone, and omits counts where it does not know them.
/// Such an entry is kept rather than dropped: a missing patch is the empty
/// "no hunks" state, and missing counts are zero. A missing status already
/// decodes as `Unknown`. Only an entry without a `file` path yields `None`.
pub(crate) fn file_change(entry: &Value) -> Option<domain::FileDiff> {
    let mut entry = entry.clone();
    if let Some(object) = entry.as_object_mut() {
        object
            .entry("patch")
            .or_insert_with(|| Value::String(String::new()));
        object
            .entry("additions")
            .or_insert_with(|| Value::from(0u64));
        object
            .entry("deletions")
            .or_insert_with(|| Value::from(0u64));
    }
    serde_json::from_value::<domain::FileDiff>(entry).ok()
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

/// Translates one saved permission rule.
///
/// The pinned saved-rule schema carries no effect. It stays absent here and
/// projects to `PermissionEffect::Unspecified`, never to `Allow`.
#[must_use]
pub(crate) fn saved_permission_rule(value: wire::SavedPermission) -> domain::SavedPermissionRule {
    domain::SavedPermissionRule::new(
        value.id,
        value.project_id,
        value.action,
        value.resource,
        None,
        value.time.created,
        value.time.updated,
    )
}

/// Projects a saved-rule list onto the ordered neutral ruleset.
#[must_use]
pub(crate) fn permission_ruleset(saved: Vec<wire::SavedPermission>) -> domain::PermissionRuleset {
    saved
        .into_iter()
        .map(|value| saved_permission_rule(value).into_rule())
        .collect()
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

/// Translates one server shell inventory record.
#[must_use]
pub(crate) fn shell_record(value: wire::ShellInfo) -> domain::ShellRecord {
    domain::ShellRecord {
        id: value.id,
        status: match value.status {
            wire::ShellStatus::Running => domain::ShellStatus::Running,
            wire::ShellStatus::Exited => domain::ShellStatus::Exited,
            wire::ShellStatus::Timeout => domain::ShellStatus::Timeout,
            wire::ShellStatus::Killed => domain::ShellStatus::Killed,
            wire::ShellStatus::Unknown => domain::ShellStatus::Unknown,
        },
        command: value.command,
        cwd: value.cwd,
        exit: value.exit,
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

#[cfg(test)]
mod tool_change_tests {
    use serde_json::json;

    use super::tool_changes;

    #[test]
    fn an_edit_payload_fills_one_typed_change_with_its_patch() {
        let metadata = json!({"files": [{
            "file": "src/lib.rs",
            "patch": "@@ -1,1 +1,1 @@\n-old\n+new\n",
            "status": "modified",
            "additions": 1,
            "deletions": 1
        }]});
        let changes = tool_changes(&metadata);
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].file, "src/lib.rs");
        assert_eq!(changes[0].patch, "@@ -1,1 +1,1 @@\n-old\n+new\n");
        assert_eq!(changes[0].additions, 1);
        assert_eq!(changes[0].deletions, 1);
        assert_eq!(changes[0].status, harness_api::FileStatus::Modified);
    }

    #[test]
    fn a_write_payload_fills_an_added_change() {
        let metadata = json!({"files": [{
            "file": "notes.md",
            "patch": "@@ -0,0 +1 @@\n+hello\n",
            "status": "added",
            "additions": 1,
            "deletions": 0
        }]});
        let changes = tool_changes(&metadata);
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].file, "notes.md");
        assert_eq!(changes[0].status, harness_api::FileStatus::Added);
    }

    #[test]
    fn missing_files_and_malformed_entries_yield_no_guessed_change() {
        assert!(tool_changes(&json!({"diff": "@@ -1 +1 @@"})).is_empty());
        // No file path: nothing to attribute, so no change.
        let unnamed = json!({"files": [{"patch": "x", "additions": 1, "deletions": 0}]});
        assert!(tool_changes(&unnamed).is_empty());
    }

    #[test]
    fn an_entry_without_counts_keeps_zero_counts_and_unknown_status() {
        let metadata = json!({"files": [{"file": "a.rs", "patch": "x"}]});
        let changes = tool_changes(&metadata);
        assert_eq!(changes.len(), 1, "no drop without counts");
        assert_eq!((changes[0].additions, changes[0].deletions), (0, 0));
        assert_eq!(changes[0].patch, "x");
        assert_eq!(changes[0].status, harness_api::FileStatus::Unknown);
    }

    #[test]
    fn a_missing_status_decodes_as_unknown_not_modified() {
        let metadata = json!({"files": [{
            "file": "a.rs", "patch": "", "additions": 0, "deletions": 0
        }]});
        assert_eq!(
            tool_changes(&metadata)[0].status,
            harness_api::FileStatus::Unknown
        );
    }
}
