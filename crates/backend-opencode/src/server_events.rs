//! Translation of one OpenCode SSE envelope into the neutral event stream.

use harness_api::ContentUpdateError;
use harness_api::Delivery;
use harness_api::ExecutionPhase;
use harness_api::ServerChange;
use harness_api::ServerEvent;
use harness_api::SessionStatus;
use identity::MessageId;
use identity::ServerId;
use identity::SessionId;
use protocol_v2::DecodedEvent;
use protocol_v2::EventEnvelope;

use crate::conversation::translate_decoded_event;
use crate::conversation::ToolTracking;
use crate::interactions::form_info;
use crate::interactions::permission_request;
use crate::session_values::goal_state;
use crate::session_values::revert_state;

/// Builds a ServerEvent through its validating constructor; a
/// session mismatch (an adapter bug, never trusted wire data alone)
/// degrades to the bare change with no content, so the supervisor
/// re-reads instead of applying mismatched content.
fn checked_server_event(
    created: Option<f64>,
    change: harness_api::ServerChange,
    content: Option<harness_api::ContentUpdate>,
) -> harness_api::ServerEvent {
    match harness_api::ServerEvent::new(created, change.clone(), content) {
        Ok(event) => event,
        Err(_) => harness_api::ServerEvent::new(created, change, None)
            .expect("a content-less event cannot mismatch"),
    }
}

/// Builds a ContentUpdate through its validating constructor; a
/// session mismatch degrades the event to a translation error, which
/// the supervisor answers with a history re-read (OC-13#13).
fn checked_content_update(
    session: identity::SessionId,
    message: identity::MessageId,
    streamed: bool,
    event: Result<Option<harness_api::ConversationEvent>, harness_api::ContentUpdateError>,
) -> harness_api::ContentUpdate {
    let delivery = if streamed {
        harness_api::PartDelivery::Streamed
    } else {
        harness_api::PartDelivery::Complete
    };
    match harness_api::ContentUpdate::new(session.clone(), message.clone(), delivery, event) {
        Ok(update) => update,
        Err(_) => harness_api::ContentUpdate::new(
            session,
            message,
            delivery,
            Err(harness_api::ContentUpdateError::new(
                "translated content belonged to another session",
            )),
        )
        .expect("an error event cannot mismatch"),
    }
}

/// The owner OpenCode names on forms that belong to a location.
const LOCATION_OWNER: &str = "global";

/// One event that could not be decoded into the pinned envelope shape.
pub(crate) fn undecodable_event(message: String) -> ServerEvent {
    checked_server_event(None, ServerChange::Undecodable(message), None)
}

/// Translates one envelope with a fresh, stateless translator. A
/// payload that does not match the pinned schema becomes
/// [`ServerChange::Undecodable`] rather than a partial mutation.
///
/// One envelope can carry more than one transcript change (an
/// execute call's own settle alongside its derived children), so
/// this yields one [`ServerEvent`] per change, in application
/// order: the first carries the envelope's own server change, the
/// rest are plain content updates.
///
/// **Stateless — no live execute children.** Each call builds a new
/// translator that has learned no tool names, and live child
/// derivation is gated on the target being an `execute` call, so
/// this free function never emits `ToolChildrenReplaced` for live
/// events. Hold a [`ServerEventTranslator`] for a live stream
/// instead; history parts are unaffected (they derive from the
/// part's own name).
#[must_use]
pub fn server_event(server: ServerId, envelope: &EventEnvelope) -> Vec<ServerEvent> {
    ServerEventTranslator::new().server_event(server, envelope)
}

/// Stateful translator for one event stream. It remembers each tool
/// target's name from its input-started event so metadata-bearing
/// events are only expanded into children for execute targets; the
/// stateless free function above learns nothing and so never
/// derives children. Names and emitted diagnostics are swept when
/// a session goes idle and evicted per target on settle, so
/// targets abandoned by a disconnect leave nothing behind.
#[derive(Default)]
pub struct ServerEventTranslator {
    tracking: ToolTracking,
}

impl std::fmt::Debug for ServerEventTranslator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerEventTranslator")
            .finish_non_exhaustive()
    }
}

impl ServerEventTranslator {
    /// A translator that has learned no tool names yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Seeds a running tool target name learned from a history refetch,
    /// for streams that attached after the naming event.
    pub(crate) fn seed_tool_name(&mut self, session: &str, message: &str, tool: &str, name: &str) {
        self.tracking.seed(session, message, tool, name);
    }

    /// Whether this stream has already heard the target tool name.
    pub(crate) fn knows_tool_name(&self, session: &str, message: &str, tool: &str) -> bool {
        self.tracking.knows(session, message, tool)
    }

    /// Translates one envelope, learning tool names as they arrive.
    #[must_use]
    pub fn server_event(&mut self, server: ServerId, envelope: &EventEnvelope) -> Vec<ServerEvent> {
        let created = envelope.created;
        let decoded = match envelope.decode() {
            Ok(decoded) => decoded,
            Err(error) => {
                return vec![checked_server_event(
                    created,
                    ServerChange::Undecodable(error.to_string()),
                    None,
                )];
            }
        };
        let streamed = matches!(
            decoded,
            DecodedEvent::TextDelta { .. }
                | DecodedEvent::ReasoningDelta { .. }
                | DecodedEvent::ToolInputDelta { .. }
        );
        let target =
            content_target(&decoded).map(|(session, message)| (session.clone(), message.clone()));
        let translated = translate_decoded_event(server, envelope, &decoded, &mut self.tracking)
            .map_err(|error| error.to_string());
        let server_change = change(decoded);
        let Some((session, message)) = target else {
            return vec![checked_server_event(created, server_change, None)];
        };
        match translated {
            Err(error) => vec![checked_server_event(
                created,
                server_change,
                Some(checked_content_update(
                    session,
                    message,
                    streamed,
                    Err(ContentUpdateError::new(error)),
                )),
            )],
            Ok(events) if events.is_empty() => vec![checked_server_event(
                created,
                server_change,
                Some(checked_content_update(session, message, streamed, Ok(None))),
            )],
            Ok(events) => events
                .into_iter()
                .enumerate()
                .map(|(index, event)| {
                    checked_server_event(
                        created,
                        if index == 0 {
                            server_change.clone()
                        } else {
                            ServerChange::Other
                        },
                        Some(checked_content_update(
                            session.clone(),
                            message.clone(),
                            streamed,
                            Ok(Some(event)),
                        )),
                    )
                })
                .collect(),
        }
    }
} // impl ServerEventTranslator

fn content_target(event: &DecodedEvent) -> Option<(&SessionId, &MessageId)> {
    match event {
        DecodedEvent::TextStarted {
            session_id,
            message_id,
            ..
        }
        | DecodedEvent::TextDelta {
            session_id,
            message_id,
            ..
        }
        | DecodedEvent::TextEnded {
            session_id,
            message_id,
            ..
        }
        | DecodedEvent::ReasoningStarted {
            session_id,
            message_id,
            ..
        }
        | DecodedEvent::ReasoningDelta {
            session_id,
            message_id,
            ..
        }
        | DecodedEvent::ReasoningEnded {
            session_id,
            message_id,
            ..
        }
        | DecodedEvent::ToolInputStarted {
            session_id,
            message_id,
            ..
        }
        | DecodedEvent::ToolInputDelta {
            session_id,
            message_id,
            ..
        }
        | DecodedEvent::ToolInputEnded {
            session_id,
            message_id,
            ..
        }
        | DecodedEvent::ToolCalled {
            session_id,
            message_id,
            ..
        }
        | DecodedEvent::ToolProgress {
            session_id,
            message_id,
            ..
        }
        | DecodedEvent::ToolSucceeded {
            session_id,
            message_id,
            ..
        }
        | DecodedEvent::ToolFailed {
            session_id,
            message_id,
            ..
        } => Some((session_id, message_id)),
        _ => None,
    }
}

fn change(event: DecodedEvent) -> ServerChange {
    match event {
        DecodedEvent::PermissionAsked { request } => {
            ServerChange::PermissionAsked(permission_request(&request))
        }
        DecodedEvent::PermissionReplied {
            session_id,
            request_id,
            ..
        } => ServerChange::PermissionReplied {
            session: session_id,
            request: request_id,
        },
        DecodedEvent::FormCreated { form } if form.session_id.as_str() == LOCATION_OWNER => {
            ServerChange::LocationFormsChanged { created: true }
        }
        DecodedEvent::FormCreated { form } => ServerChange::FormCreated(form_info(&form)),
        DecodedEvent::FormReplied { session_id, .. }
        | DecodedEvent::FormCancelled { session_id, .. }
            if session_id.as_str() == LOCATION_OWNER =>
        {
            ServerChange::LocationFormsChanged { created: false }
        }
        DecodedEvent::FormReplied {
            session_id,
            form_id,
            ..
        } => ServerChange::FormReplied {
            session: session_id,
            form: form_id,
        },
        DecodedEvent::FormCancelled {
            session_id,
            form_id,
        } => ServerChange::FormCancelled {
            session: session_id,
            form: form_id,
        },
        DecodedEvent::InboxEnqueued { session_id, .. } => ServerChange::InboxEnqueued {
            session: session_id,
        },
        DecodedEvent::InboxDelivered {
            session_id,
            inbox_id,
        } => ServerChange::InboxDelivered {
            session: session_id,
            input: inbox_id,
        },
        DecodedEvent::InboxCancelled {
            session_id,
            inbox_id,
        } => ServerChange::InboxCancelled {
            session: session_id,
            input: inbox_id,
        },
        DecodedEvent::InboxDeliveryChanged {
            session_id,
            inbox_id,
            delivery,
        } => ServerChange::InboxDeliveryChanged {
            session: session_id,
            input: inbox_id,
            delivery: match delivery.as_str() {
                "steer" => Some(Delivery::Steer),
                "queue" => Some(Delivery::Queue),
                _ => None,
            },
        },
        DecodedEvent::RevertStaged {
            session_id, revert, ..
        } => ServerChange::RevertStaged {
            session: session_id,
            revert: revert_state(&revert),
        },
        DecodedEvent::RevertCleared { session_id, .. } => ServerChange::RevertCleared {
            session: session_id,
        },
        DecodedEvent::RevertCommitted { session_id, .. } => ServerChange::RevertCommitted {
            session: session_id,
        },
        DecodedEvent::ShellStarted { session_id, .. }
        | DecodedEvent::ShellEnded { session_id, .. } => ServerChange::ShellChanged {
            session: session_id,
        },
        DecodedEvent::GoalChanged { session_id, goal } => ServerChange::GoalChanged {
            session: session_id,
            goal: goal.as_ref().map(goal_state),
        },
        DecodedEvent::CompactionStarted {
            session_id,
            input_id,
            ..
        } => ServerChange::CompactionStarted {
            session: session_id,
            input: input_id,
        },
        DecodedEvent::CompactionEnded { session_id, .. } => ServerChange::CompactionEnded {
            session: session_id,
        },
        DecodedEvent::CompactionFailed {
            session_id,
            error,
            input_id,
            ..
        } => ServerChange::CompactionFailed {
            session: session_id,
            reason: error.message,
            input: input_id,
        },
        DecodedEvent::SessionStatus { session_id, status } => ServerChange::SessionStatus {
            session: session_id,
            status: session_status(status),
        },
        DecodedEvent::SessionExecution { session_id, phase } => ServerChange::SessionExecution {
            session: session_id,
            phase: execution_phase(phase),
        },
        DecodedEvent::SessionCreated { .. } => ServerChange::SessionCreated,
        DecodedEvent::SessionMoved {
            session_id,
            project_id,
            location,
            ..
        } => ServerChange::SessionMoved {
            session: session_id,
            project: project_id,
            directory: location.directory.as_str().to_owned(),
        },
        DecodedEvent::SessionDeleted { session_id } => ServerChange::SessionDeleted {
            session: session_id,
        },
        DecodedEvent::SessionArchived { session_id } => ServerChange::SessionArchived {
            session: session_id,
            archived: true,
        },
        DecodedEvent::SessionUnarchived { session_id } => ServerChange::SessionArchived {
            session: session_id,
            archived: false,
        },
        DecodedEvent::SessionRenamed { session_id, title } => ServerChange::SessionRenamed {
            session: session_id,
            title,
        },
        DecodedEvent::SessionIdle { session_id } => ServerChange::SessionIdle {
            session: session_id,
        },
        DecodedEvent::ToolCalled { session_id, .. } => ServerChange::ToolCalled {
            session: session_id,
        },
        DecodedEvent::ToolSucceeded { session_id, .. }
        | DecodedEvent::ToolFailed { session_id, .. } => ServerChange::ToolFinished {
            session: session_id,
        },
        // Pinned agent/model switches made elsewhere: re-reading the
        // session list is how the new selection reaches the snapshot.
        DecodedEvent::AgentSelected { .. } | DecodedEvent::ModelSelected { .. } => {
            ServerChange::Reload
        }
        DecodedEvent::RetryScheduled {
            session_id,
            attempt,
            at,
            error,
            ..
        } => ServerChange::SessionStatus {
            session: session_id,
            status: SessionStatus::Retry {
                attempt,
                message: error.message,
                next_ms: at,
            },
        },
        DecodedEvent::StepStarted { session_id, .. } => ServerChange::SessionExecution {
            session: session_id,
            phase: ExecutionPhase::Started,
        },
        DecodedEvent::StepEnded {
            session_id, finish, ..
        } => ServerChange::SessionExecution {
            session: session_id,
            phase: if finish == "error" {
                ExecutionPhase::Failed
            } else {
                ExecutionPhase::Succeeded
            },
        },
        DecodedEvent::StepFailed { session_id, .. } => ServerChange::SessionExecution {
            session: session_id,
            phase: ExecutionPhase::Failed,
        },
        DecodedEvent::StepStreamed { session_id, .. }
        | DecodedEvent::StepFirstToken { session_id, .. } => ServerChange::SessionStatus {
            session: session_id,
            status: SessionStatus::Busy,
        },
        // Lifetime counters carry their whole value, so the typed change
        // replaces the previous reading without a session re-read.
        DecodedEvent::UsageUpdated {
            session_id,
            cost,
            tokens,
        } => ServerChange::UsageUpdated {
            session: session_id,
            cost,
            tokens: crate::conversation::usage(&tokens),
        },
        // Only this message's canonical content changed; re-read it alone.
        DecodedEvent::MessageContentUpdated {
            session_id,
            message_id,
        } => ServerChange::MessageStale {
            session: session_id,
            message: message_id,
        },
        // A durable tool call saved at start changes only that session's
        // messages, so only its transcript is refreshed.
        DecodedEvent::SessionChanged { session_id, kind } if kind == "session.tool.durable" => {
            ServerChange::SessionMessagesStale {
                session: session_id,
            }
        }
        // Pinned session-scoped changes applied elsewhere (fork,
        // synthetic message, permissions, ...): reload re-reads the
        // session so they appear live rather than on the next refresh.
        DecodedEvent::SessionChanged { .. } => ServerChange::Reload,
        // Compaction summary text is progress only; the committed result
        // arrives as its own ended event.
        DecodedEvent::CompactionDelta { session_id, text } => ServerChange::CompactionProgress {
            session: session_id,
            text,
        },
        DecodedEvent::LocationShutdown | DecodedEvent::FilesystemChanged => ServerChange::Reload,
        // A catalog event is scoped by kind, never a bare reload: the
        // runtime re-reads only the affected per-location catalog.
        DecodedEvent::CatalogChanged { kind, server } => ServerChange::CatalogChanged {
            kind: catalog_change_kind(kind),
            server,
        },
        DecodedEvent::Ignored { .. } => ServerChange::Other,
        DecodedEvent::Unknown { kind } => ServerChange::Unknown(kind),
        // Stream-only events: the transcript translator owns their content, and
        // session-level state does not change.
        DecodedEvent::ReasoningDelta { .. }
        | DecodedEvent::ReasoningEnded { .. }
        | DecodedEvent::ReasoningStarted { .. }
        | DecodedEvent::TextDelta { .. }
        | DecodedEvent::TextEnded { .. }
        | DecodedEvent::TextStarted { .. }
        | DecodedEvent::ToolInputDelta { .. }
        | DecodedEvent::ToolInputEnded { .. }
        | DecodedEvent::ToolInputStarted { .. }
        | DecodedEvent::ToolProgress { .. }
        | DecodedEvent::ServerConnected => ServerChange::Other,
    }
}

fn catalog_change_kind(kind: protocol_v2::CatalogChangeKind) -> harness_api::CatalogChangeKind {
    match kind {
        protocol_v2::CatalogChangeKind::Models => harness_api::CatalogChangeKind::Models,
        protocol_v2::CatalogChangeKind::Agents => harness_api::CatalogChangeKind::Agents,
        protocol_v2::CatalogChangeKind::Commands => harness_api::CatalogChangeKind::Commands,
        protocol_v2::CatalogChangeKind::Mcp => harness_api::CatalogChangeKind::Mcp,
        protocol_v2::CatalogChangeKind::Skills => harness_api::CatalogChangeKind::Skills,
        protocol_v2::CatalogChangeKind::Other(kind) => harness_api::CatalogChangeKind::Other(kind),
    }
}

/// Translates a reported session status.
#[must_use]
pub fn session_status(status: protocol_v2::SessionStatus) -> SessionStatus {
    match status {
        protocol_v2::SessionStatus::Idle => SessionStatus::Idle,
        protocol_v2::SessionStatus::Busy => SessionStatus::Busy,
        protocol_v2::SessionStatus::Retry {
            attempt,
            message,
            next,
            ..
        } => SessionStatus::Retry {
            attempt,
            message,
            next_ms: next,
        },
        protocol_v2::SessionStatus::Unknown => SessionStatus::Unknown,
    }
}

const fn execution_phase(phase: protocol_v2::ExecutionPhase) -> ExecutionPhase {
    match phase {
        protocol_v2::ExecutionPhase::Started => ExecutionPhase::Started,
        protocol_v2::ExecutionPhase::Succeeded => ExecutionPhase::Succeeded,
        protocol_v2::ExecutionPhase::Failed => ExecutionPhase::Failed,
        protocol_v2::ExecutionPhase::Interrupted => ExecutionPhase::Interrupted,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn feed(
        translator: &mut ServerEventTranslator,
        server: ServerId,
        id: &str,
        kind: &str,
        data: &serde_json::Value,
    ) -> Vec<ServerEvent> {
        let envelope: EventEnvelope =
            serde_json::from_value(json!({"id": id, "type": kind, "data": data})).unwrap();
        translator.server_event(server, &envelope)
    }

    fn has_change(
        events: &[ServerEvent],
        predicate: fn(&harness_api::ConversationChange) -> bool,
    ) -> bool {
        events.iter().any(|event| {
            event
                .content
                .as_ref()
                .and_then(|content| content.event.as_ref().ok())
                .and_then(|maybe| maybe.as_ref())
                .map(|translated| translated.change())
                .filter(|change| predicate(change))
                .is_some()
        })
    }

    fn has_children(events: &[ServerEvent]) -> bool {
        has_change(events, |change| {
            matches!(
                change,
                harness_api::ConversationChange::ToolChildrenReplaced { .. }
            )
        })
    }

    #[test]
    fn settle_paths_gate_and_evict_and_unknown_names_drop_children() {
        let server = ServerId::new();
        let mut translator = ServerEventTranslator::new();
        let shaped = json!({"toolCalls": [{"tool": "read", "status": "completed", "input": {"path": "a.rs"}}]});

        // Unknown name: an execute-shaped progress before any
        // input-started learns nothing and derives nothing.
        let events = feed(
            &mut translator,
            server,
            "evt_unknown",
            "session.tool.progress",
            &json!({"sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_1", "metadata": shaped.clone()}),
        );
        assert!(
            !has_children(&events),
            "unknown-name target derives nothing"
        );

        // A bash target's success stays gated even though its final
        // envelope metadata is execute-shaped.
        feed(
            &mut translator,
            server,
            "evt_bash_started",
            "session.tool.input.started",
            &json!({"sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_bash", "name": "bash"}),
        );
        let events = feed(
            &mut translator,
            server,
            "evt_bash_done",
            "session.tool.success",
            &json!({"sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_bash", "content": [{"type": "text", "text": "ok"}], "executed": true, "metadata": shaped.clone()}),
        );
        assert!(
            !has_children(&events),
            "non-execute success derives nothing"
        );

        // An execute target's failure derives its final children...
        feed(
            &mut translator,
            server,
            "evt_exec_started",
            "session.tool.input.started",
            &json!({"sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_1", "name": "execute"}),
        );
        let events = feed(
            &mut translator,
            server,
            "evt_exec_failed",
            "session.tool.failed",
            &json!({"sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_1", "error": {"type": "failure", "message": "bad"}, "content": [], "executed": true, "metadata": shaped.clone()}),
        );
        assert!(has_children(&events), "execute failure derives children");

        // ...and evicts its name, so a later progress for the same
        // target (now unknown again) derives nothing.
        let events = feed(
            &mut translator,
            server,
            "evt_exec_late",
            "session.tool.progress",
            &json!({"sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_1", "metadata": shaped}),
        );
        assert!(!has_children(&events), "settled target name was evicted");
    }

    #[test]
    fn session_idle_sweeps_abandoned_tool_names() {
        let server = ServerId::new();
        let mut translator = ServerEventTranslator::new();
        feed(
            &mut translator,
            server,
            "evt_started",
            "session.tool.input.started",
            &json!({"sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_1", "name": "execute"}),
        );
        // The tool never settles; the session simply goes idle.
        feed(
            &mut translator,
            server,
            "evt_idle",
            "session.idle",
            &json!({"sessionID": "ses_test"}),
        );
        let events = feed(
            &mut translator,
            server,
            "evt_after_idle",
            "session.tool.progress",
            &json!({
                "sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_1",
                "metadata": {"toolCalls": [{"tool": "read", "status": "completed"}]}
            }),
        );
        assert!(
            !has_children(&events),
            "an abandoned target leaves nothing behind to derive from"
        );
    }

    #[test]
    fn repeated_bad_metadata_does_not_repeat_diagnostics() {
        let server = ServerId::new();
        let mut translator = ServerEventTranslator::new();
        feed(
            &mut translator,
            server,
            "evt_started",
            "session.tool.input.started",
            &json!({"sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_1", "name": "execute"}),
        );
        let bad = json!({"toolCalls": {"tool": "bash"}});
        let has_diagnostic = |events: &[ServerEvent]| {
            has_change(events, |change| {
                matches!(change, harness_api::ConversationChange::Diagnostic(_))
            })
        };
        let first = feed(
            &mut translator,
            server,
            "evt_bad_1",
            "session.tool.progress",
            &json!({"sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_1", "metadata": bad.clone()}),
        );
        assert!(has_diagnostic(&first));
        let second = feed(
            &mut translator,
            server,
            "evt_bad_2",
            "session.tool.progress",
            &json!({"sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_1", "metadata": bad}),
        );
        assert!(
            !has_diagnostic(&second),
            "the same bad metadata does not re-emit its diagnostic"
        );
    }

    #[test]
    fn execute_shaped_metadata_only_derives_children_for_execute_targets() {
        let server = ServerId::new();
        let mut translator = ServerEventTranslator::new();
        let feed = |translator: &mut ServerEventTranslator,
                    id: &str,
                    kind: &str,
                    data: serde_json::Value| {
            let envelope: EventEnvelope =
                serde_json::from_value(json!({"id": id, "type": kind, "data": data})).unwrap();
            translator.server_event(server, &envelope)
        };
        let has_children = |events: &[ServerEvent]| {
            events.iter().any(|event| {
                matches!(
                    event
                        .content
                        .as_ref()
                        .and_then(|content| content.event.as_ref().ok())
                        .and_then(|maybe| maybe.as_ref())
                        .map(|translated| translated.change()),
                    Some(harness_api::ConversationChange::ToolChildrenReplaced { .. })
                )
            })
        };
        let shaped = json!({"toolCalls": [{"tool": "bash", "status": "completed", "input": {"command": "x"}}]});

        // A bash target with execute-shaped metadata keeps only its
        // own progress change; no children are installed for it.
        feed(
            &mut translator,
            "evt_bash_started",
            "session.tool.input.started",
            json!({"sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_bash", "name": "bash"}),
        );
        let bash_events = feed(
            &mut translator,
            "evt_bash_progress",
            "session.tool.progress",
            json!({"sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_bash", "metadata": shaped.clone()}),
        );
        assert!(!has_children(&bash_events), "non-execute target untouched");

        // The same metadata on an execute target derives children.
        feed(
            &mut translator,
            "evt_exec_started",
            "session.tool.input.started",
            json!({"sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_1", "name": "execute"}),
        );
        let exec_events = feed(
            &mut translator,
            "evt_exec_progress",
            "session.tool.progress",
            json!({"sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_1", "metadata": shaped}),
        );
        assert!(
            has_children(&exec_events),
            "execute target derives children"
        );
    }

    #[test]
    fn unknown_event_has_no_fabricated_content_or_payload_in_diagnostic() {
        let envelope = EventEnvelope {
            id: "event_1".to_owned(),
            created: None,
            kind: "future.event".to_owned(),
            location: None,
            durable: None,
            metadata: None,
            data: json!({"secret": "private content"}),
        };
        let events = server_event(ServerId::new(), &envelope);
        assert_eq!(events.len(), 1);
        let event = &events[0];
        assert!(matches!(&event.change, ServerChange::Unknown(_kind)));
        assert!(event.content.is_none());
        assert!(!format!("{event:?}").contains("private content"));
    }
}

#[cfg(test)]
mod audit_regressions {
    use super::*;
    use serde_json::json;

    fn feed_one(
        translator: &mut ServerEventTranslator,
        kind: &str,
        data: &serde_json::Value,
    ) -> ServerEvent {
        let envelope: EventEnvelope =
            serde_json::from_value(json!({"id": "evt_audit", "type": kind, "data": data})).unwrap();
        let mut events = translator.server_event(ServerId::new(), &envelope);
        assert_eq!(events.len(), 1, "{kind} yields one server event");
        events.remove(0)
    }

    fn fresh() -> ServerEventTranslator {
        ServerEventTranslator::new()
    }

    #[test]
    fn pinned_agent_model_retry_and_step_events_are_mapped() {
        let mut t = fresh();
        let event = feed_one(
            &mut t,
            "session.agent.selected",
            &json!({"sessionID": "ses_1", "agent": "plan"}),
        );
        assert_eq!(
            event.change,
            ServerChange::Reload,
            "agent switch elsewhere refreshes"
        );
        let event = feed_one(
            &mut t,
            "session.model.selected",
            &json!({"sessionID": "ses_1", "model": {"id": "m1", "providerID": "p1"}}),
        );
        assert_eq!(
            event.change,
            ServerChange::Reload,
            "model switch elsewhere refreshes"
        );
        let event = feed_one(
            &mut t,
            "session.retry.scheduled",
            &json!({"sessionID": "ses_1", "assistantMessageID": "msg_1", "attempt": 2, "at": 456, "error": {"type": "provider", "message": "busy"}}),
        );
        assert!(
            matches!(event.change, ServerChange::SessionStatus { status: SessionStatus::Retry { attempt: 2, ref message, next_ms: 456 }, .. } if message == "busy"),
            "got {:?}",
            event.change
        );
        let event = feed_one(
            &mut t,
            "session.step.started",
            &json!({"sessionID": "ses_1", "assistantMessageID": "msg_1", "agent": "build", "model": {"id": "m1", "providerID": "p1"}, "started": 1}),
        );
        assert!(matches!(
            event.change,
            ServerChange::SessionExecution {
                phase: ExecutionPhase::Started,
                ..
            }
        ));
        let event = feed_one(
            &mut t,
            "session.step.ended",
            &json!({"sessionID": "ses_1", "assistantMessageID": "msg_1", "finish": "stop", "cost": 0.5, "tokens": {"input": 1, "output": 2, "reasoning": 0, "cache": {"read": 0, "write": 0}}}),
        );
        assert!(matches!(
            event.change,
            ServerChange::SessionExecution {
                phase: ExecutionPhase::Succeeded,
                ..
            }
        ));
        let event = feed_one(
            &mut t,
            "session.step.failed",
            &json!({"sessionID": "ses_1", "assistantMessageID": "msg_1", "error": {"type": "provider", "message": "nope"}}),
        );
        assert!(matches!(
            event.change,
            ServerChange::SessionExecution {
                phase: ExecutionPhase::Failed,
                ..
            }
        ));
        let event = feed_one(
            &mut t,
            "session.step.streamed",
            &json!({"sessionID": "ses_1", "assistantMessageID": "msg_1"}),
        );
        assert!(matches!(
            event.change,
            ServerChange::SessionStatus {
                status: SessionStatus::Busy,
                ..
            }
        ));
    }

    #[test]
    fn usage_compaction_and_content_updates_map_to_targeted_changes() {
        let mut t = fresh();
        let event = feed_one(
            &mut t,
            "session.usage.updated",
            &json!({"sessionID": "ses_1", "cost": 1.5, "tokens": {"input": 10, "output": 5, "reasoning": 1, "cache": {"read": 2, "write": 0}}}),
        );
        let ServerChange::UsageUpdated {
            session,
            cost,
            tokens,
        } = &event.change
        else {
            panic!("usage must map to UsageUpdated, got {:?}", event.change)
        };
        assert_eq!(session.as_str(), "ses_1");
        assert_eq!(*cost, 1.5);
        assert_eq!(
            (tokens.input, tokens.output, tokens.reasoning),
            (10.0, 5.0, 1.0)
        );
        assert_eq!((tokens.cache_read, tokens.cache_write), (2.0, 0.0));
        let event = feed_one(
            &mut t,
            "session.compaction.delta",
            &json!({"sessionID": "ses_1", "text": "summary so far"}),
        );
        assert_eq!(
            event.change,
            ServerChange::CompactionProgress {
                session: identity::SessionId::try_new("ses_1").expect("test id is valid"),
                text: "summary so far".to_owned(),
            }
        );
        let event = feed_one(
            &mut t,
            "session.message.content.updated",
            &json!({"sessionID": "ses_1", "messageID": "msg_1", "content": []}),
        );
        assert_eq!(
            event.change,
            ServerChange::MessageStale {
                session: identity::SessionId::try_new("ses_1").expect("test id is valid"),
                message: identity::MessageId::try_new("msg_1").expect("test id is valid"),
            }
        );
    }

    #[test]
    fn pinned_session_scoped_changes_trigger_reload() {
        let mut t = fresh();
        for kind in ["session.forked", "session.synthetic", "session.permissions"] {
            let event = feed_one(&mut t, kind, &json!({"sessionID": "ses_1"}));
            assert_eq!(
                event.change,
                ServerChange::Reload,
                "{kind} must reload its session instead of decoding to Unknown"
            );
        }
        let event = feed_one(
            &mut t,
            "session.tool.durable",
            &json!({"sessionID": "ses_1"}),
        );
        assert_eq!(
            event.change,
            ServerChange::SessionMessagesStale {
                session: identity::SessionId::try_new("ses_1").expect("test id is valid"),
            },
            "a durable tool call refreshes only that session's messages"
        );
    }

    #[test]
    fn catalog_events_map_to_scoped_catalog_changes() {
        let mut t = fresh();
        for (kind, expected) in [
            ("model.updated", harness_api::CatalogChangeKind::Models),
            (
                "models-dev.refreshed",
                harness_api::CatalogChangeKind::Models,
            ),
            ("agent.updated", harness_api::CatalogChangeKind::Agents),
            ("command.updated", harness_api::CatalogChangeKind::Commands),
            (
                "provider.updated",
                harness_api::CatalogChangeKind::Other("provider.updated".into()),
            ),
            (
                "project.updated",
                harness_api::CatalogChangeKind::Other("project.updated".into()),
            ),
            (
                "experimental.job.updated",
                harness_api::CatalogChangeKind::Other("experimental.job.updated".into()),
            ),
            ("skill.updated", harness_api::CatalogChangeKind::Skills),
            (
                "config.updated",
                harness_api::CatalogChangeKind::Other("config.updated".into()),
            ),
            (
                "credential.updated",
                harness_api::CatalogChangeKind::Other("credential.updated".into()),
            ),
            (
                "worktree.updated",
                harness_api::CatalogChangeKind::Other("worktree.updated".into()),
            ),
            (
                "worktree.resolved",
                harness_api::CatalogChangeKind::Other("worktree.resolved".into()),
            ),
            (
                "vcs.branch.updated",
                harness_api::CatalogChangeKind::Other("vcs.branch.updated".into()),
            ),
        ] {
            let event = feed_one(&mut t, kind, &json!({}));
            assert_eq!(
                event.change,
                ServerChange::CatalogChanged {
                    kind: expected,
                    server: None,
                },
                "{kind} must not fall through to Unknown or a bare Reload"
            );
        }
        for (kind, server) in [
            ("mcp.status.changed", "mcp_a"),
            ("mcp.resources.changed", "mcp_b"),
        ] {
            let event = feed_one(&mut t, kind, &json!({"server": server}));
            assert_eq!(
                event.change,
                ServerChange::CatalogChanged {
                    kind: harness_api::CatalogChangeKind::Mcp,
                    server: Some(server.into()),
                },
                "{kind} keeps its server name"
            );
        }
        // No named server and no session: retained as Unknown, never
        // fabricated into McpServerChanged.
        let event = feed_one(&mut t, "mcp.status.changed", &json!({}));
        assert_eq!(
            event.change,
            ServerChange::Unknown("mcp.status.changed".into())
        );
    }

    #[test]
    fn known_ignored_kinds_map_to_no_change_while_truly_unknown_is_reported() {
        let mut t = fresh();
        for kind in [
            "credential.switched",
            "integration.updated",
            "reference.updated",
            "plugin.updated",
            "pty.created",
            "pty.updated",
            "pty.exited",
            "pty.deleted",
            "persistent-pty.added",
            "persistent-pty.removed",
            "persistent-pty.updated",
            "shell.created",
            "shell.exited",
            "shell.deleted",
            "websearch.updated",
            "experimental.push.updated",
            "artifact.updated",
            "tui.prompt.append",
            "tui.command.execute",
            "tui.toast.show",
            "tui.session.select",
            "installation.updated",
            "installation.update-available",
            "experimental.mcp.event",
        ] {
            let event = feed_one(&mut t, kind, &json!({}));
            assert_eq!(
                event.change,
                ServerChange::Other,
                "{kind} is a known no-op, not an unknown diagnostic"
            );
        }
        let event = feed_one(&mut t, "mcp.status.changed", &json!({}));
        assert_eq!(
            event.change,
            ServerChange::Unknown("mcp.status.changed".into()),
            "a truly unknown payload is still reported"
        );
    }

    #[test]
    fn seeded_execute_name_derives_children_without_input_started() {
        let mut t = fresh();
        t.seed_tool_name("ses_test", "msg_1", "call_1", "execute");
        let envelope: EventEnvelope = serde_json::from_value(json!({
            "id": "evt_seeded", "type": "session.tool.progress",
            "data": {"sessionID": "ses_test", "assistantMessageID": "msg_1", "id": "call_1",
                     "metadata": {"toolCalls": [{"tool": "read", "status": "completed", "input": {"path": "a.rs"}}]}}
        })).unwrap();
        let events = t.server_event(ServerId::new(), &envelope);
        let has_children = events.iter().any(|event| {
            matches!(
                event
                    .content
                    .as_ref()
                    .and_then(|c| c.event.as_ref().ok())
                    .and_then(|m| m.as_ref())
                    .map(|tr| tr.change()),
                Some(harness_api::ConversationChange::ToolChildrenReplaced { .. })
            )
        });
        assert!(
            has_children,
            "a name seeded from a history refetch derives children"
        );
    }
}
