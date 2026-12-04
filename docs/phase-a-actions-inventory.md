# Phase A: action and snapshot inventory

This A1 inventory records existing public surfaces, not completed migration or
proof of supported behavior. Source paths are relative to `core/`. Destinations
refer to `../../docs/codex-refactor/phase-a-decoupling.md`; exact future API
names have not been chosen. The [review standard](https://github.com/estyseesghosts/style-guides/blob/e20629c942d3d29ce5301bb417f07da60ff344ca/README.md),
[Rust guide](https://github.com/estyseesghosts/style-guides/blob/e20629c942d3d29ce5301bb417f07da60ff344ca/rust-style-guide.md),
and [Google Rust guide](https://google.github.io/styleguide/rust/) govern the migration.

## Runtime commands

`crates/runtime/src/commands.rs:558` defines `ServerCommand`. The supervisor
owns dispatch and publishes snapshots; oneshot results below identify caller
settlement, not proof of server completion. `OperationTarget` captures the
session and binding for the relevant commands.

| Commands | Input and output | Destination |
| --- | --- | --- |
| ReplaceConnection, Refresh, OpenSession, SubscribeSession, Shutdown | connection spec or qualified session; subscription returns a leased watch receiver or `SessionViewError` | Registration and per-server supervisor (A5–A6). |
| CreateSession, RenameSession, ArchiveSession, DeleteSession, ForkSession | location/epoch or captured target, attributes and optional message boundary; creation or mutation outcome | Neutral session capability; adapter translates native calls (A2, A5–A6). |
| SendPrompt, RunCommand, SideQuestion | target plus typed draft, command attachments/delivery, or question; submission, command or side-question outcome | Neutral prompt and admission semantics with native delivery retained in adapter (A2, A5–A6). |
| LoadInbox, UpdateInboxDelivery, CancelInbox | target and, for mutations, message ID and delivery; inbox or mutation outcome | Optional native inbox capability with authoritative settlement (A5–A6). |
| MarkViewed, Compact, Interrupt, Revert | target plus idle transition or staged-revert action; typed outcome except fire-and-forget Interrupt | Capability-specific commands and state (A5–A6). |
| Shell, RemoveShell, ReadShellOutput, BackgroundTools, CancelJob | target and command, shell/job ID or cursor; command, output, cancellation or `Result` outcome | Shell/job capabilities and OpenCode-specific steer policy (A5–A6). |
| ReplyPermission, ReplyForm, CancelForm, ReplyLocationForm, CancelLocationForm | qualified request and session or location target, plus decision/answer; interaction reply outcome | Qualified neutral interaction and adapter translation (A4–A6). |
| LoadOlderHistory, RefreshSessionHistory, InspectItem, SessionDiff, ExportSession | target and cursor/row/range or local destination; history, scheduling, inspection, diff or export outcome | Canonical conversation/projection and optional inspection capabilities (A3–A6). |
| DefaultModel, FindFiles, LoadCatalogs, SwitchAgent, SwitchModel | location or captured target and selection/query; model, file results, catalog snapshot publication or `Result` | Neutral catalog and selection contracts, adapter owns wire values (A2, A5–A6). |
| SessionParent, ListChildren, ListChildrenAt, InterruptChild | qualified session or captured target; parent/children result or interruption result | Preserve bounded ancestry and target qualification in supervisor (A5–A6). |

`crates/client-core/src/coordinator/session_operations.rs:38` provides prepared
named-command, compaction, shell, revert, read-receipt, job-cancel, inbox,
creation and session mutation actions; `portable_actions.rs:61` and following
dispatch prepared operations and return typed outcomes. Preserve capture and
settlement when replacing their current provider-bearing types (A6).

## Snapshot fields

`crates/runtime/src/snapshot.rs:409` defines `SessionViewSnapshot`: `key`,
`resource`, `target`, `items`, `history_loaded`, `older_available`, `usage`,
`responses`, `requires_reconciliation`, `jobs`, `revision`, and
`transcript_revision`. Preserve qualified ownership, lease behavior and
independent revisions; conversation records move to neutral types (A3, A6).

`ServerSnapshot` at `snapshot.rs:521` contains:

| Fields | Intended ownership |
| --- | --- |
| `server`, `epoch`, `status`, `version`, `server_now_ms`, `last_error` | Per-server connection and diagnostics (A5–A6). |
| `sessions`, `resources`, `active`, `revert_phase`, `jobs`, `goal`, `compaction` | Neutral session, conversation and capability state, preserving separate native semantics (A2–A6). |
| `models`, `agents`, `commands`, `mcp_servers`, `location_catalogs`, `capabilities` | Location-scoped neutral catalogs and capability evidence (A2, A5–A6). |
| `inbox`, `permissions`, `forms`, `location_forms`, `shell_outputs` | Qualified pending requests and bounded session/location capability state (A4–A6). |
| `transcript_revision`, `sessions_revision`, `resources_revision`, `interactions_revision`, `inbox_revision`, `catalog_revision`, `shell_output_revision`, `connection_revision`, `publication_revision` | Preserve independently scoped invalidation and publication ordering (A3, A6). |

The snapshot still exposes protocol and transport types directly; this table
does not assert neutrality. `core/docs/client-core-api.md` inventories further
portable decisions, including drafts, selection, model choice and navigation.

## Outstanding A1 evidence

This grouping does not enumerate all individual public methods, nested snapshot
fields, cache records, renderer call sites or fixtures, nor prove their current
behavior. The broader action-to-consumer mapping and per-operation input/output
audit remain required, together with race tests, benchmark measurements and
platform evidence described in `phase-a-behavior-baseline.md`.

## Renderer call sites

Every non-test frontend file that names `runtime` or `client_core` by path,
with the first segment it names. Generated by searching the sources after
extraction; method calls on imported values are not listed. Paths are from
the repository root.

| File | Names |
| --- | --- |
| `core/apps/cli/src/connect.rs` | `ConnectionSpec`, `ResidencyBudget`, `SupervisorConfig` |
| `core/apps/cli/src/main.rs` | `ClientCoordinator`, `ComposerAction`, `ConnectionStatus`, `CreateSessionOutcome`, `ServerCommand`, `ServerHandle`, `ServerSnapshot`, `SessionPreference`, `SubmissionOutcome`, `TurnObserver`, `TurnState`, `resolve_session_choice`, `spawn` |
| `margarita/src/app.rs` | `CommandOutcome`, `ConnectionStatus`, `CreateSessionOutcome`, `DiffOutcome`, `DiffTicket`, `FormView`, `InteractionReplyOutcome`, `JobsState`, `NavigationIntent`, `OperationOutcome`, `PermissionView`, `PromptHistory`, `ServerSnapshot`, `SessionActivity`, `SessionMutationOutcome`, `SubmissionOutcome`, `draft_recovery`, `file_reference` |
| `margarita/src/app/draw.rs` | `ConnectionStatus`, `PermissionView`, `SessionActivity`, `SessionSummary` |
| `margarita/src/app/operations.rs` | `CommandOutcome`, `ComposerAction`, `ComposerIntent`, `ConnectionStatus`, `CreateSessionOutcome`, `DiffOutcome`, `HistoryOutcome`, `InteractionReplyOutcome`, `JobInfo`, `LocalInvocation`, `OperationOutcome`, `ServerSnapshot`, `SessionMutation`, `SessionMutationOutcome`, `SubmissionOutcome`, `file_reference`, `resolve_composer_action` |
| `margarita/src/app/queue.rs` | `ConnectionStatus`, `InboxMutationOutcome`, `QueueMutation`, `ServerSnapshot`, `resolve_selected_item` |
| `margarita/src/catalog.rs` | `LocationCatalog`, `ServerSnapshot` |
| `margarita/src/changes.rs` | `DiffOutcome`, `DiffRange`, `DiffReview`, `DiffTicket` |
| `margarita/src/completion.rs` | `LocalCommand`, `file_reference`, `mention_token`, `mentionable_agents` |
| `margarita/src/draft_store.rs` | `draft_recovery` |
| `margarita/src/export.rs` | `ExportOutcome`, `ServerHandle`, `export` |
| `margarita/src/goal.rs` | `NativeGoalState` |
| `margarita/src/jobs.rs` | `JobInfo`, `JobsState`, `ShellOutputView` |
| `margarita/src/main.rs` | `Handle`, `ServerLocality` |
| `margarita/src/print.rs` | `ComposerAction`, `ConnectionStatus`, `CreateSessionOutcome`, `ServerSnapshot`, `SubmissionOutcome`, `TurnObserver`, `TurnState` |
| `margarita/src/question.rs` | `FormView` |
| `margarita/src/service.rs` | `ClientCoordinator`, `ComposerAction`, `ConnectionSpec`, `ConnectionStatus`, `Handle`, `PromptSettlement`, `ResidencyBudget`, `RetiredPrompt`, `ServerCommand`, `ServerLocality`, `ServerRegistry`, `ServerSnapshot`, `SessionSelection`, `SubmissionOutcome`, `SupervisorConfig` |
| `margarita/src/session_overview.rs` | `ExecutionResult`, `OverviewCoordinator`, `OverviewFreshness`, `OverviewProject`, `OverviewSession`, `ServerLocality`, `SessionSelection` |
| `margarita/src/startup.rs` | `ServerLocality` |
| `margarita/src/transcript.rs` | `ActiveConversation`, `ShellOutputView` |
| `sandcat/apps/android/src/main.rs` | `AdmissionState`, `DiffReview`, `DraftDisposition`, `Notice`, `NoticeKind`, `SessionIndex`, `SubmissionId`, `SubmissionOutcome`, `resolve_composer_action`, `resolve_selected_item` |
| `sandcat/apps/desktop/src/app.rs` | `ActionBlocked`, `ActionScope`, `ActiveConversation`, `ClientCoordinator`, `ConnectionStatus`, `CopyLastResponse`, `CreateSessionOutcome`, `FamilyCache`, `HistoryOutcome`, `HistoryRefreshOutcome`, `InboxMutationOutcome`, `InspectionOutcome`, `InteractionReplyOutcome`, `InteractionReplyStale`, `NavigationIntent`, `OverviewInput`, `PermissionView`, `PreparedFormCancel`, `PreparedFormReply`, `PreparedLocationFormCancel`, `PreparedLocationFormReply`, `PromptHistory`, `QueueMutation`, `RewindReview`, `Runtime`, `RuntimeError`, `ServerCommand`, `ServerHandle`, `ServerLocality`, `ServerSnapshot`, `SessionActionTarget`, `SessionActivity`, `SessionMutation`, `SessionMutationOutcome`, `SessionOverview`, `SessionPreference`, `SessionSelection`, `SessionSummary`, `SessionViewSnapshot`, `ShellOutputView`, `SubmissionOutcome`, `action_scope`, `background_settlement`, `command_catalog`, `command_list`, `last_response_for_copy`, `model_choice`, `ready_action_target`, `resolve_selected_item`, `resolve_session_choice` |
| `sandcat/apps/desktop/src/app/capture.rs` | `GoalPlan`, `PlanEdit`, `PromptHistory`, `ServerSnapshot` |
| `sandcat/apps/desktop/src/app/changes_workflow.rs` | `DiffOutcome`, `DiffTicket`, `RuntimeError` |
| `sandcat/apps/desktop/src/app/command_workflow.rs` | `CommandOutcome`, `CommandSource`, `CommandSuggestion`, `ComposerIntent`, `LocalInvocation`, `ModelChoice`, `PlanRequest`, `command_catalog`, `command_suggestions`, `file_reference`, `mention_token`, `mentionable_agents` |
| `sandcat/apps/desktop/src/app/compaction_workflow.rs` | `CommandOutcome`, `CompactionPhase`, `ServerSnapshot` |
| `sandcat/apps/desktop/src/app/composer_workflow.rs` | `CommandOutcome`, `FinishedSubmission`, `PromptSettlement`, `SubmissionOutcome`, `command_draft_disposition`, `draft_recovery` |
| `sandcat/apps/desktop/src/app/defaults_workflow.rs` | `SessionPreference`, `model_choice` |
| `sandcat/apps/desktop/src/app/export_workflow.rs` | `ExportFormat`, `ExportOutcome` |
| `sandcat/apps/desktop/src/app/history_workflow.rs` | `CommandSource`, `CommandSuggestion`, `PromptHistory`, `draft_recovery` |
| `sandcat/apps/desktop/src/app/plan_workflow.rs` | `CopyLastResponse`, `GoalPlan`, `PlanEdit`, `PlanRequest`, `TaskStatus`, `parse_steps` |
| `sandcat/apps/desktop/src/app/rewind_workflow.rs` | `Boundary`, `CommandOutcome`, `DiffOutcome`, `PreparedRevert`, `RevertPhase`, `RewindPreview`, `RewindReview`, `ServerCommand`, `StageConfirmation` |
| `sandcat/apps/desktop/src/app/status_tab.rs` | `CommandCatalog`, `ConnectionStatus`, `ContextReading`, `InboxState`, `JobsState`, `NativeGoalState`, `ServerSnapshot`, `SessionActivity`, `SessionSummary`, `command_catalog`, `usage_snapshot` |
| `sandcat/apps/desktop/src/app/usage_card.rs` | `ServerCommand`, `usage_snapshot` |
| `sandcat/apps/desktop/src/attachment.rs` | `attachment` |
| `sandcat/apps/desktop/src/bin/capture.rs` | `ServerSnapshot` |
| `sandcat/apps/desktop/src/bootstrap.rs` | `Builder`, `ConnectionSpec`, `Handle`, `Runtime`, `ServerHandle`, `ServerSnapshot`, `SupervisorConfig`, `model_choice`, `spawn` |
| `sandcat/apps/desktop/src/changes.rs` | `DiffOutcome`, `DiffReview`, `DiffTicket`, `RuntimeError` |
| `sandcat/apps/desktop/src/commands.rs` | `ServerSnapshot` |
| `sandcat/apps/desktop/src/composer.rs` | `DraftDisposition` |
| `sandcat/apps/desktop/src/composer_action.rs` | `ComposerAction`, `resolve_composer_action` |
| `sandcat/apps/desktop/src/composer_suggestions.rs` | `CommandCatalog`, `CommandSource`, `CommandSuggestion`, `command_suggestions`, `mention_token` |
| `sandcat/apps/desktop/src/connection_surface.rs` | `ConnectionStatus`, `ServerSnapshot` |
| `sandcat/apps/desktop/src/context.rs` | `ActiveConversation` |
| `sandcat/apps/desktop/src/evidence.rs` | `ActiveConversation`, `Capabilities`, `ConnectionStatus`, `ExecutionResult`, `FormView`, `PermissionView`, `ServerSnapshot`, `SessionActivity`, `SessionSummary`, `ShellOutputView` |
| `sandcat/apps/desktop/src/forms.rs` | `InteractionReplyOutcome`, `RuntimeError`, `ServerSnapshot` |
| `sandcat/apps/desktop/src/inspector.rs` | `ChildrenOutcome`, `RuntimeError`, `ServerSnapshot`, `SessionIndex`, `SessionSummary` |
| `sandcat/apps/desktop/src/lifecycle.rs` | `Builder`, `Runtime`, `ServerCommand`, `ServerHandle` |
| `sandcat/apps/desktop/src/markdown_image.rs` | `Builder`, `Runtime` |
| `sandcat/apps/desktop/src/profile.rs` | `ConnectionSpec`, `ResidencyBudget`, `SupervisorConfig` |
| `sandcat/apps/desktop/src/queue.rs` | `ServerSnapshot` |
| `sandcat/apps/desktop/src/sheets.rs` | `StageConfirmation` |
| `sandcat/apps/desktop/src/sidebar.rs` | `OverviewFreshness`, `OverviewProject`, `ServerLocality`, `ServerSnapshot`, `SessionOverview` |
| `sandcat/apps/desktop/src/theme.rs` | `Handle` |
| `sandcat/apps/desktop/src/transcript_surface.rs` | `ServerSnapshot` |
| `sandcat/apps/desktop/src/usage_view.rs` | `ContextReading`, `UsageSnapshot` |

## Fixtures

`fixtures/opencode-v2/`: `PIN.json`, `openapi.json`, `openapi-v2.4.3.json`,
`openapi-v2.3.0.json`, `operations.json`,
`schema-delta-v2.3.0-to-v2.4.3.json`, `history-parity.json` and
`history-parity.golden.txt`. `tools/fake-server` is the behavior fixture.
